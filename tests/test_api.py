import threading
import time
from datetime import datetime, timedelta, timezone

import duckdb
import pytest
from botocore.exceptions import ClientError
from fastapi.testclient import TestClient
from typer.testing import CliRunner

import emrscope.api.app as api
import emrscope.api.charts as charts
import emrscope.cli as cli
from emrscope.auth import AuthError
from emrscope.api.charts import chart_data
from emrscope.model import Platform, Run, RunRef, RunSummary
from emrscope.parse.loader import load_event_log
from emrscope.parse.reader import discover_event_log_files
from emrscope.results import save_result
from tests.helpers.eventlog import EventLogBuilder, TaskSpec
from tests.test_results import make_result

T0 = datetime(2026, 12, 15, 10, 0, tzinfo=timezone.utc)
PREF = RunRef(Platform.PROVISIONED, "j-ABC", "s-XYZ")
SREF = RunRef(Platform.SERVERLESS, "00app", "00run")
BASE = "http://127.0.0.1"
JSON = {"Content-Type": "application/json"}


def client_error(code, op="DescribeCluster"):
    return ClientError({"Error": {"Code": code, "Message": f"{code} happened"}}, op)


class Fake:
    def __init__(self, runs=(), fail=None):
        self.runs, self.fail = list(runs), fail
        self.listed = []

    def list_runs(self, since, name_regex):
        self.listed.append((since, name_regex))
        if self.fail is not None:
            raise self.fail
        return list(self.runs)

    def describe(self, ref):
        if self.fail is not None:
            raise self.fail
        return Run(ref=ref, name="producer", state="COMPLETED",
                   started_at=T0, ended_at=T0 + timedelta(minutes=5))

    def download_event_log(self, run, dest):
        return None

    def download_driver_logs(self, run, dest):
        return []

    def metrics(self, run):
        return {}


@pytest.fixture
def env(tmp_path, monkeypatch):
    monkeypatch.setenv("EMRSCOPE_HOME", str(tmp_path / "home"))
    monkeypatch.chdir(tmp_path)
    state = {Platform.PROVISIONED: Fake([RunSummary(PREF, "producer", "COMPLETED", T0)]),
             Platform.SERVERLESS: Fake([RunSummary(SREF, "consumer", "SUCCESS",
                                                   T0 + timedelta(hours=1))]),
             "sessions": []}

    def make_session(profile, region):
        state["sessions"].append((profile, region))
        return object()

    monkeypatch.setattr(api, "make_session", make_session)
    monkeypatch.setattr(api, "collector_for", lambda platform, session: state[platform])
    monkeypatch.setattr(api, "_profiles", lambda: (["dca", "other"], "eu-central-1"))
    state["root"] = tmp_path / "cache"
    state["client"] = TestClient(api.create_app(state["root"], web_dir=tmp_path / "noweb"),
                                 base_url=BASE)
    return state


def wait_job(client, job_id, timeout=10.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        body = client.get(f"/api/jobs/{job_id}").json()
        if body["status"] != "running":
            return body
        time.sleep(0.02)
    raise AssertionError("job did not finish")


# ---- brief tests -------------------------------------------------------------
def test_runs_marks_analysed(env):
    save_result(make_result(PREF), env["root"] / PREF.key)
    r = env["client"].get("/api/runs", params={"profile": "dca", "since": "2d"})
    assert r.status_code == 200
    runs = r.json()
    assert [x["ref"] for x in runs] == ["00app/00run", "j-ABC/s-XYZ"]  # newest first
    analysed = runs[1]
    assert analysed["analysed"] is True and analysed["run_key"] == PREF.key
    assert analysed["counts"] == {"critical": 1, "warning": 2, "info": 0}
    assert analysed["platform"] == "provisioned" and analysed["name"] == "producer"
    assert analysed["started_at"] == T0.isoformat()
    assert runs[0]["analysed"] is False and runs[0]["counts"] is None
    assert env["sessions"] == [("dca", None)]
    since, _ = env[Platform.SERVERLESS].listed[0]
    assert timedelta(days=2) - timedelta(minutes=1) < datetime.now(timezone.utc) - since \
        < timedelta(days=2) + timedelta(minutes=1)


def test_results_detail_404_and_200(env):
    c = env["client"]
    r = c.get(f"/api/results/{PREF.key}")
    assert r.status_code == 404 and "error" in r.json()
    save_result(make_result(PREF), env["root"] / PREF.key)
    r = c.get(f"/api/results/{PREF.key}")
    assert r.status_code == 200
    body = r.json()
    assert body["result"]["run_key"] == PREF.key and body["charts"] == {}
    listed = c.get("/api/results").json()
    assert [x["run_key"] for x in listed] == [PREF.key]


def test_analyze_job_lifecycle(env):
    c = env["client"]
    r = c.post("/api/analyze", json={"ref": "j-ABC/s-XYZ", "profile": "dca",
                                     "region": "eu-west-1", "refresh": False})
    assert r.status_code == 200
    job = wait_job(c, r.json()["job_id"])
    assert job["status"] == "done", job
    assert job["run_key"] == PREF.key and job["error"] is None and job["hint"] is None
    assert any("Describing" in p for p in job["progress"])
    assert env["sessions"] == [("dca", "eu-west-1")]
    detail = c.get(f"/api/results/{job['run_key']}")
    assert detail.status_code == 200
    assert detail.json()["result"]["run"]["name"] == "producer"
    assert (env["root"] / PREF.key / "result.json").is_file()


def test_duplicate_analyze_returns_same_job(env, monkeypatch):
    release = threading.Event()
    calls = []

    def slow(ref, collector, config, cache_dir, refresh=False, progress=lambda s: None):
        calls.append(ref)
        progress("working")
        release.wait(10)
        save_result(make_result(ref), cache_dir)

    monkeypatch.setattr(api, "run_analysis", slow)
    c = env["client"]
    body = {"ref": "j-ABC/s-XYZ", "profile": "dca"}
    first = c.post("/api/analyze", json=body).json()["job_id"]
    second = c.post("/api/analyze", json={**body, "ref": " j-ABC/s-XYZ "}).json()["job_id"]
    other = c.post("/api/analyze", json={**body, "profile": "other"}).json()["job_id"]
    assert first == second and other != first
    release.set()
    assert wait_job(c, first)["status"] == "done"
    assert wait_job(c, other)["status"] == "done"
    again = c.post("/api/analyze", json=body).json()["job_id"]
    assert again != first  # a finished job is not reused
    assert wait_job(c, again)["status"] == "done"
    assert len(calls) == 3


def test_auth_error_is_401_with_hint(env):
    env[Platform.PROVISIONED].fail = client_error("ExpiredToken", "ListClusters")
    c = env["client"]
    r = c.get("/api/runs", params={"profile": "dca", "platform": "provisioned"})
    assert r.status_code == 401
    assert r.json()["hint"] == "aws sso login --profile dca"
    assert r.json()["kind"] == "expired" and "expired" in r.json()["error"]
    r = c.get("/api/runs", params={"platform": "provisioned"})
    assert r.status_code == 401 and r.json()["hint"] == "aws sso login"
    # inside a job: status error with the same hint and kind
    job_id = c.post("/api/analyze", json={"ref": "j-ABC/s-XYZ", "profile": "dca"}).json()["job_id"]
    job = wait_job(c, job_id)
    assert job["status"] == "error" and job["hint"] == "aws sso login --profile dca"
    assert job["kind"] == "expired"
    assert "expired" in job["error"] and job["run_key"] is None


def test_access_denied_is_403_not_login(env):
    env[Platform.PROVISIONED].fail = client_error("AccessDeniedException", "ListClusters")
    c = env["client"]
    r = c.get("/api/runs", params={"profile": "dca", "platform": "provisioned"})
    assert r.status_code == 403
    assert r.json()["kind"] == "denied" and r.json()["hint"] == "emrscope iam-policy"
    assert "ListClusters" in r.json()["error"]
    job_id = c.post("/api/analyze", json={"ref": "j-ABC/s-XYZ", "profile": "dca"}).json()["job_id"]
    job = wait_job(c, job_id)
    assert job["status"] == "error" and job["kind"] == "denied"
    assert job["hint"] == "emrscope iam-policy"


@pytest.mark.parametrize("kind,profile,status,hint", [
    ("no_credentials", None, 401, "aws configure sso"),
    ("profile_missing", "dca", 401, "aws configure sso --profile dca"),
])
def test_setup_auth_errors_hint_configure(env, monkeypatch, kind, profile, status, hint):
    def failing(p, region):
        raise AuthError("setup problem", kind=kind)

    monkeypatch.setattr(api, "make_session", failing)
    params = {"platform": "provisioned", **({"profile": profile} if profile else {})}
    r = env["client"].get("/api/runs", params=params)
    assert r.status_code == status
    assert r.json() == {"error": "setup problem", "hint": hint, "kind": kind}


def build_db(cache_dir, n_tasks=1200):
    tasks = [TaskSpec(executor_id=str(i % 3 + 1), launch_ms=i * 7, duration_ms=100 + i % 50,
                      shuffle_read_bytes=i * 10) for i in range(n_tasks)]
    b = (EventLogBuilder().executor("1", 4, 0).executor("2", 4, 0, removed_ms=6000)
         .executor("3", 4, 100, removed_ms=9000)
         .stage(0, tasks[:600]).stage(1, tasks[600:], attempt=0, failure_reason="boom")
         .stage(1, tasks[600:900], attempt=1)
         .stage(2, [TaskSpec(launch_ms=9000, duration_ms=10)])
         .end(10_000))
    src = b.write(cache_dir / "eventlog")
    load_event_log(discover_event_log_files(src), cache_dir / "events.duckdb")


def test_chart_data_from_builder_log(tmp_path):
    assert chart_data(tmp_path) == {}
    build_db(tmp_path)
    data = chart_data(tmp_path)
    assert set(data) == {"stages", "executor_timeline", "task_distribution", "concurrency"}
    assert [(s["stage_id"], s["attempt"]) for s in data["stages"]] == [(0, 0), (1, 1), (2, 0)]
    assert data["stages"][1]["num_tasks"] == 300
    assert set(data["stages"][0]) == {"stage_id", "attempt", "name", "submit_ms",
                                      "complete_ms", "num_tasks"}
    assert data["executor_timeline"] == [{"t_ms": 0, "executors": 2},
                                         {"t_ms": 100, "executors": 3},
                                         {"t_ms": 6000, "executors": 2},
                                         {"t_ms": 9000, "executors": 1}]
    dist = data["task_distribution"]
    assert len(dist) == 3 and dist[0]["stage_id"] == 0
    assert set(dist[0]["quantiles"]) == {"p0", "p25", "p50", "p75", "p95", "p100"}
    assert dist[0]["quantiles"]["p0"] == 100 and dist[0]["quantiles"]["p100"] == 149
    assert dist[0]["shuffle_read"] == {"p50": 2990, "p100": 5990}
    conc = data["concurrency"]
    assert 0 < len(conc) <= 500
    assert [p["t_ms"] for p in conc] == sorted(p["t_ms"] for p in conc)
    con = duckdb.connect(str(tmp_path / "events.duckdb"), read_only=True)
    instants, peak = con.execute(f"{charts._RUNNING} select count(*), max(running) from s"
                                 ).fetchone()
    con.close()
    assert instants > 500  # the downsampling path ran
    assert max(p["running_tasks"] for p in conc) == peak  # and kept the peak
    assert chart_data(tmp_path) == data  # deterministic


def test_server_binds_localhost():
    cfg = cli._server_config(8765)
    assert cfg.host == "127.0.0.1" and cfg.port == 8765


# ---- ruling tests -------------------------------------------------------------
def test_analyze_requires_json_content_type(env):
    r = env["client"].post("/api/analyze", content='{"ref": "j-ABC/s-XYZ"}',
                           headers={"Content-Type": "text/plain"})
    assert r.status_code == 415
    r = env["client"].post("/api/analyze", data={"ref": "j-ABC/s-XYZ"})
    assert r.status_code == 415


def test_foreign_host_rejected(env):
    r = env["client"].get("/api/results", headers={"Host": "evil.example.com"})
    assert r.status_code == 400
    assert env["client"].get("/api/results", headers={"Host": "localhost:8765"}).status_code \
        == 200


def test_no_cors_headers(env):
    r = env["client"].get("/api/results", headers={"Origin": "http://evil.example.com"})
    assert "access-control-allow-origin" not in r.headers


def test_results_path_traversal_404(env):
    root = env["root"]
    root.mkdir(parents=True)
    save_result(make_result(PREF), root.parent)  # result.json one level above the root
    c = env["client"]
    for path in ("/api/results/%2E%2E", "/api/results/..%2Fhome", "/api/results/%2E",
                 "/api/results/..%2F..%2Fetc%2Fpasswd", "/api/results/a%20b"):
        r = c.get(path)
        assert r.status_code == 404, path
        assert r.headers["content-type"].startswith("application/json"), path


@pytest.mark.parametrize("body,needle", [
    ({"ref": "nonsense"}, "Unrecognised run reference"),
    ({"ref": "j-ABC/s-XYZ", "profile": "nope"}, "nope"),
    ({"ref": "j-ABC/s-XYZ", "aws_access_key_id": "AKIA0000000000000000"}, "aws_access_key_id"),
    ({"ref": "j-ABC/s-XYZ", "region": "eu west"}, "region"),
    ({"profile": "dca"}, "ref"),
])
def test_analyze_bad_input_400(env, body, needle):
    r = env["client"].post("/api/analyze", json=body)
    assert r.status_code == 400 and needle in r.json()["error"]
    assert "AKIA0000000000000000" not in r.text


def test_runs_bad_input_400(env):
    c = env["client"]
    for params in ({"since": "7w"}, {"since": "0d"}, {"since": "1000000d"},
                   {"since": "99999999999999999999h"}, {"profile": "nope"},
                   {"name": "("}, {"platform": "mainframe"}):
        r = c.get("/api/runs", params=params)
        assert r.status_code == 400, params
        assert r.json()["error"], params
    assert env["sessions"] == []


def test_profiles(env):
    assert env["client"].get("/api/profiles").json() == {
        "profiles": ["dca", "other"], "default_region": "eu-central-1"}


def test_unknown_job_404(env):
    assert env["client"].get("/api/jobs/nope").status_code == 404


def test_ui_not_built_message(env):
    r = env["client"].get("/")
    assert r.status_code == 200 and "UI not built" in r.text and "make ui-build" in r.text
    assert env["client"].get("/api/results").status_code == 200


def test_spa_fallback_and_unknown_api_404(env, tmp_path):
    web = tmp_path / "web"
    (web / "assets").mkdir(parents=True)
    (web / "index.html").write_text("<html>spa</html>")
    (web / "assets" / "app.js").write_text("console.log(1)")
    (tmp_path / "secret.txt").write_text("outside")
    c = TestClient(api.create_app(env["root"], web_dir=web), base_url=BASE)
    assert c.get("/").text == "<html>spa</html>"
    assert c.get("/assets/app.js").text == "console.log(1)"
    assert c.get("/runs/j-ABC__s-XYZ").text == "<html>spa</html>"
    assert "outside" not in c.get("/%2E%2E/secret.txt").text
    for method, path in (("GET", "/api/nope"), ("GET", "/api"), ("POST", "/api/nope/deeper")):
        r = c.request(method, path)
        assert r.status_code == 404, path
        assert r.headers["content-type"].startswith("application/json"), path
        assert "spa" not in r.text


def test_ui_command_no_browser(monkeypatch):
    served, opened = [], []

    class FakeServer:
        def __init__(self, config):
            self.config = config

        def run(self):
            served.append(self.config.host)

    import uvicorn
    monkeypatch.setattr(uvicorn, "Server", FakeServer)
    monkeypatch.setattr(cli.webbrowser, "open", opened.append)
    result = CliRunner().invoke(cli.app, ["ui", "--no-browser", "--port", "9999"])
    assert result.exit_code == 0, result.output
    assert served == ["127.0.0.1"] and opened == []
    assert "http://127.0.0.1:9999" in result.output


def test_open_when_ready_opens_browser(monkeypatch):
    opened = []
    monkeypatch.setattr(cli.webbrowser, "open", opened.append)

    class Started:
        started, should_exit = True, False

    cli._open_when_ready(Started(), "http://127.0.0.1:1/")
    assert opened == ["http://127.0.0.1:1/"]
