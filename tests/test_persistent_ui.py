import copy
import gzip
import json
import logging
import threading
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest
import requests
from botocore.exceptions import ClientError

import emrscope.collect.persistent_ui as pui
import emrscope.collect.provisioned as prov
from emrscope.analyze import analyze
from emrscope.auth import AuthError
from emrscope.collect.persistent_ui import fetch_event_log_via_persistent_ui
from emrscope.collect.provisioned import ProvisionedCollector
from emrscope.collect.s3util import Cancelled
from emrscope.config import Config
from emrscope.model import EventLogSource, Platform, Run, RunRef
from tests.helpers.eventlog import EventLogBuilder, TaskSpec
from tests.helpers.fakeaws import FakeClient, FakeS3
from tests.helpers.fakehttp import (PRESIGNED_TOKEN, PRESIGNED_URL, FakeHttp, FakeResponse,
                                    make_zip, shs_routes)

APP = "application_1797386019755_0001"
ARN = "arn:aws:elasticmapreduce:eu-central-1:111122223333:cluster/j-TEST"
FIX = Path(__file__).parent / "fixtures" / "aws"
EVENTS = b'{"Event":"SparkListenerLogStart","Spark Version":"3.5.6"}\n'
ATTACHED = {"PersistentAppUI": {"PersistentAppUIStatus": "ATTACHED"}}
STARTING = {"PersistentAppUI": {"PersistentAppUIStatus": "STARTING"}}


def emr(status=(ATTACHED,), **override):
    responses = {
        "create_persistent_app_ui": {"PersistentAppUIId": "pui-1"},
        "describe_persistent_app_ui": list(status),
        "get_persistent_app_ui_presigned_url": {"PresignedURL": PRESIGNED_URL},
    }
    responses.update(override)
    return FakeClient(responses)


def client_error(code, op="CreatePersistentAppUI", message="boom"):
    return ClientError({"Error": {"Code": code, "Message": message}}, op)


def fetch(emr_client, http, dest, **kw):
    kw.setdefault("sleep", lambda s: None)
    return fetch_event_log_via_persistent_ui(emr_client, http, ARN, kw.pop("app_id", APP),
                                             dest, **kw)


# ---- the brief's three tests -------------------------------------------------
def test_happy_path_unzips_and_returns_the_event_log(tmp_path):
    fake_emr = emr()
    http = FakeHttp(shs_routes(APP, make_zip({APP: EVENTS})))
    steps, notes = [], []
    path = fetch(fake_emr, http, tmp_path / "eventlog", progress=steps.append, notes=notes)
    assert path == tmp_path / "eventlog" / APP
    assert path.read_bytes() == EVENTS
    assert sorted(p.name for p in (tmp_path / "eventlog").iterdir()) == [APP]  # zip deleted
    assert notes == []
    assert fake_emr.calls[0] == ("create_persistent_app_ui", {"TargetResourceArn": ARN})
    assert ("get_persistent_app_ui_presigned_url",
            {"PersistentAppUIId": "pui-1", "PersistentAppUIType": "SHS"}) in fake_emr.calls
    assert [p for p, _ in http.calls] == ["/shs/", "/shs/api/v1/applications",
                                          f"/shs/api/v1/applications/{APP}/logs"]
    assert all(kw.get("timeout") for _, kw in http.calls)
    assert http.calls[-1][1].get("stream") is True
    assert steps[0] == "Creating the persistent application UI"
    assert "Extracting event log" in steps


def test_status_never_attached_returns_none_within_the_timeout(tmp_path):
    now = [0.0]
    slept = []

    def sleep(s):
        slept.append(s)
        now[0] += s

    fake_emr = emr(status=[STARTING] * 1000)
    http = FakeHttp({})
    notes = []
    path = fetch(fake_emr, http, tmp_path, timeout_s=30, sleep=sleep, clock=lambda: now[0],
                 notes=notes)
    assert path is None
    assert sum(slept) <= 30 and now[0] <= 30
    assert len([c for c in fake_emr.calls if c[0] == "describe_persistent_app_ui"]) <= 30
    assert http.calls == []
    assert notes and notes[0].startswith("persistent UI fallback failed: ")
    assert "did not attach within 30 s" in notes[0] and "STARTING" in notes[0]


@pytest.mark.parametrize("path", ["/shs/", "/shs/api/v1/applications",
                                  f"/shs/api/v1/applications/{APP}/logs"])
def test_http_403_returns_none(tmp_path, path):
    routes = shs_routes(APP, make_zip({APP: EVENTS}))
    routes[path] = FakeResponse(403, b"Forbidden", content_type="text/plain")
    notes = []
    assert fetch(emr(), FakeHttp(routes), tmp_path / "ev", notes=notes) is None
    assert notes and "HTTP 403" in notes[0]
    assert not (tmp_path / "ev").exists() or list((tmp_path / "ev").iterdir()) == []


# ---- further failure modes ---------------------------------------------------
def test_app_id_missing_from_the_list_returns_none_with_a_note(tmp_path, caplog):
    http = FakeHttp(shs_routes(APP, make_zip({APP: EVENTS}), listed=["application_9_0009"]))
    notes = []
    with caplog.at_level(logging.WARNING):
        assert fetch(emr(), http, tmp_path, notes=notes) is None
    assert notes == [f"persistent UI fallback failed: {APP} is not in the persistent "
                     "application UI's application list"]
    assert notes[0] in caplog.text
    assert not any(p.endswith("/logs") for p, _ in http.calls)


def test_zip_slip_member_is_rejected(tmp_path):
    dest = tmp_path / "cache" / "eventlog"
    z = make_zip({"../../escaped": b"evil", "/abs/escaped": b"evil", APP: EVENTS})
    path = fetch(emr(), FakeHttp(shs_routes(APP, z)), dest)
    assert path == dest / APP and path.read_bytes() == EVENTS
    assert not (tmp_path / "escaped").exists() and not (tmp_path / "cache" / "escaped").exists()
    assert not Path("/abs/escaped").exists()
    assert sorted(p.name for p in dest.iterdir()) == [APP]


def test_zip_with_only_unsafe_members_returns_none(tmp_path):
    notes = []
    z = make_zip({"../escaped": b"evil"})
    assert fetch(emr(), FakeHttp(shs_routes(APP, z)), tmp_path / "ev", notes=notes) is None
    assert not (tmp_path / "escaped").exists()
    assert notes and "no event log" in notes[0]


def test_uncompressed_size_cap(tmp_path, monkeypatch):
    monkeypatch.setattr(pui, "MAX_UNCOMPRESSED_BYTES", 1000)
    notes = []
    z = make_zip({APP: b"x" * 5000})  # compresses to far less than 1000 bytes
    assert len(z) < 1000
    assert fetch(emr(), FakeHttp(shs_routes(APP, z)), tmp_path / "ev", notes=notes) is None
    assert notes and "limit" in notes[0]
    assert list((tmp_path / "ev").iterdir()) == []


def test_declared_size_over_the_cap_extracts_nothing(tmp_path, monkeypatch):
    monkeypatch.setattr(pui, "MAX_UNCOMPRESSED_BYTES", 1000)
    z = make_zip({APP: b"x" * 600, f"{APP}_2": b"y" * 600})  # 1200 B declared in total
    opened = []
    real_open = pui.zipfile.ZipFile.open

    def spy(self, name, *a, **kw):
        opened.append(name)
        return real_open(self, name, *a, **kw)

    monkeypatch.setattr(pui.zipfile.ZipFile, "open", spy)
    assert fetch(emr(), FakeHttp(shs_routes(APP, z)), tmp_path / "ev") is None
    assert opened == []


def test_assumed_20_gib_cap():
    assert pui.MAX_UNCOMPRESSED_BYTES == 20 * 2**30


def test_not_a_zip_returns_none(tmp_path):
    notes = []
    routes = shs_routes(APP, b"<html>not a zip</html>")
    assert fetch(emr(), FakeHttp(routes), tmp_path / "ev", notes=notes) is None
    assert notes == ["persistent UI fallback failed: the downloaded event log is not a valid "
                     "zip archive"]
    assert list((tmp_path / "ev").iterdir()) == []


@pytest.mark.parametrize("op,name", [
    ("create_persistent_app_ui", "CreatePersistentAppUI"),
    ("describe_persistent_app_ui", "DescribePersistentAppUI"),
    ("get_persistent_app_ui_presigned_url", "GetPersistentAppUIPresignedURL"),
])
@pytest.mark.parametrize("code", ["AccessDeniedException", "AccessDenied"])
def test_access_denied_on_a_persistent_ui_call_returns_none_with_a_note(tmp_path, op, name, code):
    fake = emr(**{op: client_error(code, op=name)})
    http, notes = FakeHttp(shs_routes(APP, b"")), []
    assert fetch(fake, http, tmp_path, profile="dev", notes=notes) is None
    assert notes == [f"persistent UI fallback failed: access denied for {name} "
                     "(see `emrscope iam-policy`)"]
    if op != "get_persistent_app_ui_presigned_url":
        assert http.calls == []


@pytest.mark.parametrize("op,name", [
    ("create_persistent_app_ui", "CreatePersistentAppUI"),
    ("describe_persistent_app_ui", "DescribePersistentAppUI"),
    ("get_persistent_app_ui_presigned_url", "GetPersistentAppUIPresignedURL"),
])
def test_expired_credentials_on_a_persistent_ui_call_propagate(tmp_path, op, name):
    fake = emr(**{op: client_error("ExpiredTokenException", op=name)})
    with pytest.raises(AuthError) as e:
        fetch(fake, FakeHttp(shs_routes(APP, b"")), tmp_path, profile="dev")
    assert e.value.kind == "expired" and "aws sso login --profile dev" in str(e.value)


def test_no_credentials_propagate(tmp_path):
    from botocore.exceptions import NoCredentialsError

    with pytest.raises(AuthError) as e:
        fetch(emr(create_persistent_app_ui=NoCredentialsError()), FakeHttp({}), tmp_path)
    assert e.value.kind == "no_credentials"


def test_other_emr_error_returns_none_with_its_code(tmp_path):
    msg = "PersistentAppUI cannot be created for jobs that started 30 or more days ago."
    fake = emr(create_persistent_app_ui=client_error("ValidationException", message=msg))
    notes = []
    assert fetch(fake, FakeHttp({}), tmp_path, notes=notes) is None
    assert notes == [f"persistent UI fallback failed: CreatePersistentAppUI: "
                     f"ValidationException: {msg}"]


def test_invalid_app_id_makes_no_calls(tmp_path):
    fake, notes = emr(), []
    assert fetch(fake, FakeHttp({}), tmp_path, app_id="../x", notes=notes) is None
    assert fake.calls == [] and notes


def test_presigned_url_never_in_notes_progress_or_logs(tmp_path, caplog):
    leak = requests.ConnectionError(f"Max retries exceeded with url: {PRESIGNED_URL}")
    routes = shs_routes(APP, make_zip({APP: EVENTS}))
    routes["/shs/api/v1/applications"] = leak
    notes, steps = [], []
    with caplog.at_level(logging.DEBUG):
        assert fetch(emr(), FakeHttp(routes), tmp_path, notes=notes,
                     progress=steps.append) is None
        ok = fetch(emr(), FakeHttp(shs_routes(APP, make_zip({APP: EVENTS}))),
                   tmp_path / "ok", notes=notes, progress=steps.append)
    assert ok is not None
    assert notes == ["persistent UI fallback failed: HTTP request to the persistent "
                     "application UI failed (ConnectionError)"]
    text = caplog.text + "\n".join(notes + steps)
    assert PRESIGNED_TOKEN not in text and "authToken" not in text
    assert "emrappui" not in text


def test_non_https_presigned_url_is_refused(tmp_path):
    fake = emr(get_persistent_app_ui_presigned_url={"PresignedURL": "http://x/shs/?t=1"})
    http, notes = FakeHttp({}), []
    assert fetch(fake, http, tmp_path, notes=notes) is None
    assert http.calls == [] and "unexpected presigned URL" in notes[0]


def test_cancel_during_download_raises_and_cleans_up(tmp_path, monkeypatch):
    monkeypatch.setattr(pui, "_CHUNK", 16)
    cancel = threading.Event()
    steps = []

    def progress(msg):
        steps.append(msg)
        if msg.startswith("Downloading event log"):
            cancel.set()

    z = make_zip({APP: EVENTS * 50})
    with pytest.raises(Cancelled):
        fetch(emr(), FakeHttp(shs_routes(APP, z)), tmp_path / "ev", progress=progress,
              cancel=cancel)
    assert list((tmp_path / "ev").iterdir()) == []


def test_rolling_dir_and_newest_attempt_are_picked(tmp_path):
    z = make_zip({f"eventlog_v2_{APP}/events_1_{APP}": EVENTS,
                  f"eventlog_v2_{APP}/appstatus_{APP}": b""})
    path = fetch(emr(), FakeHttp(shs_routes(APP, z)), tmp_path / "a")
    assert path == tmp_path / "a" / f"eventlog_v2_{APP}" and path.is_dir()
    z = make_zip({f"{APP}_1": EVENTS, f"{APP}_2": EVENTS})
    assert fetch(emr(), FakeHttp(shs_routes(APP, z)), tmp_path / "b") == tmp_path / "b" / f"{APP}_2"


def test_stale_files_in_dest_are_removed(tmp_path):
    dest = tmp_path / "ev"
    dest.mkdir()
    (dest / "old_file").write_text("x")
    assert fetch(emr(), FakeHttp(shs_routes(APP, make_zip({APP: EVENTS}))), dest) == dest / APP
    assert sorted(p.name for p in dest.iterdir()) == [APP]


def test_deterministic(tmp_path):
    out = []
    for d in ("a", "b"):
        steps = []
        z = make_zip({APP: EVENTS * 3})
        p = fetch(emr(), FakeHttp(shs_routes(APP, z)), tmp_path / d, progress=steps.append)
        out.append((p.name, p.read_bytes(), steps))
    assert out[0] == out[1]


# ---- the collector and analyze() ----------------------------------------------
def test_persistent_ui_is_enabled():
    assert prov.PERSISTENT_UI_ENABLED is True


def _cluster(ended: datetime):
    cluster = json.loads((FIX / "emr_describe_cluster.json").read_text())
    cluster["Cluster"]["Status"]["Timeline"]["EndDateTime"] = ended.isoformat()
    cluster["Cluster"]["ClusterArn"] = ARN
    return cluster


def _collector(http, ended=None, emr_extra=None):
    ended = ended or datetime.now(timezone.utc) - timedelta(days=1)
    base = "emr/logs/DataClassifierRwd/j-TEST/steps/s-TEST/"
    s3 = FakeS3({
        base + "stderr.gz": gzip.compress(f"INFO Client: Submitted application {APP}\n".encode()),
        base + "stdout.gz": gzip.compress(b"hello\n"),
        base + "controller.gz": gzip.compress(b"INFO step started\n"),
    })
    responses = {
        "describe_cluster": _cluster(ended),
        "list_steps": json.loads((FIX / "emr_list_steps.json").read_text()),
        "get_managed_scaling_policy": {},
        "create_persistent_app_ui": {"PersistentAppUIId": "pui-1"},
        "describe_persistent_app_ui": [ATTACHED],
        "get_persistent_app_ui_presigned_url": {"PresignedURL": PRESIGNED_URL},
    }
    responses.update(emr_extra or {})
    cw = FakeClient({"get_metric_data": {"MetricDataResults": []}})
    sessions = []

    def factory():
        sessions.append(http)
        return http

    c = ProvisionedCollector(None, clients={"emr": FakeClient(responses), "s3": s3,
                                            "cloudwatch": cw}, http_factory=factory)
    return c, sessions


def _event_log_zip():
    tasks = [TaskSpec(launch_ms=i * 10, result_size=11 * 2**20) for i in range(201)]
    builder = (EventLogBuilder(app_id=APP)
               .conf({"spark.executor.instances": "1", "spark.executor.cores": "4",
                      "spark.dynamicAllocation.enabled": "false"})
               .executor("1", 4, 0).stage(0, tasks))
    return builder


def test_analyze_end_to_end_through_the_persistent_ui(tmp_path):
    src = _event_log_zip().write(tmp_path / "src")
    http = FakeHttp(shs_routes(APP, make_zip({APP: src.read_bytes()})))
    collector, sessions = _collector(http)
    ref = RunRef(Platform.PROVISIONED, "j-TEST", "s-TEST")
    steps = []
    res = analyze(ref, collector, Config(), tmp_path / "cache", progress=steps.append)
    assert res.run.event_log.kind == "persistent_ui"
    assert res.run.event_log.uris == [ARN] and res.run.event_log.app_id == APP
    assert res.deep and res.event_log is not None and res.unsupported_reason is None
    assert {"F002", "R006"} <= {f.rule_id for f in res.findings}
    assert not any("unavailable" in n for n in res.notes), res.notes
    assert sessions == [http] and http.closed
    order = ["Describing", "Downloading event log", "Creating the persistent application UI",
             "Waiting for the persistent application UI to attach",
             "Opening the persistent application UI",
             "Listing applications in the persistent application UI",
             "Downloading event log from the persistent application UI",
             "Extracting event log", "Loading event log", "Running rules"]
    idx = [next(i for i, s in enumerate(steps) if s.startswith(p)) for p in order]
    assert idx == sorted(idx), steps
    assert PRESIGNED_TOKEN not in "\n".join(steps + res.notes)
    assert not (tmp_path / "cache" / "eventlog" / f"{APP}.zip").exists()

    # A second analysis reuses the cached load and creates no new UI.
    collector2, sessions2 = _collector(FakeHttp({}))
    res2 = analyze(ref, collector2, Config(), tmp_path / "cache")
    assert res2.deep and sessions2 == []


def test_analyze_note_when_the_persistent_ui_fails(tmp_path):
    routes = shs_routes(APP, b"")
    routes["/shs/"] = FakeResponse(403)
    collector, _ = _collector(FakeHttp(routes))
    res = analyze(RunRef(Platform.PROVISIONED, "j-TEST", "s-TEST"), collector, Config(),
                  tmp_path)
    assert not res.deep
    assert ("event log unavailable: persistent UI fallback failed: signing in to the "
            "persistent application UI returned HTTP 403") in res.notes
    deep = [n for n in res.notes if n.startswith("deep analysis unavailable: ")]
    assert deep and "spark.eventLog.dir=s3://" in deep[0]


def test_analyze_is_reduced_when_create_persistent_app_ui_is_denied(tmp_path):
    http = FakeHttp({})
    collector, _ = _collector(http, emr_extra={
        "create_persistent_app_ui": client_error("AccessDeniedException")})
    res = analyze(RunRef(Platform.PROVISIONED, "j-TEST", "s-TEST"), collector, Config(),
                  tmp_path)
    assert not res.deep and res.event_log is None
    assert res.findings  # the reduced (config and log) rules still ran
    assert ("event log unavailable: persistent UI fallback failed: access denied for "
            "CreatePersistentAppUI (see `emrscope iam-policy`)") in res.notes
    deep = [n for n in res.notes if n.startswith("deep analysis unavailable: ")]
    assert deep and "spark.eventLog.dir=s3://" in deep[0]
    assert http.calls == []


def test_analyze_expired_credentials_from_the_persistent_ui_propagate(tmp_path):
    collector, _ = _collector(FakeHttp({}), emr_extra={
        "create_persistent_app_ui": client_error("ExpiredTokenException")})
    with pytest.raises(AuthError) as e:
        analyze(RunRef(Platform.PROVISIONED, "j-TEST", "s-TEST"), collector, Config(), tmp_path)
    assert e.value.kind == "expired"


_PUI_OPS = {"create_persistent_app_ui", "describe_persistent_app_ui",
            "get_persistent_app_ui_presigned_url"}


def test_s3_copy_wins_over_the_persistent_ui(tmp_path):
    """The DCA S3-copy lookup (log_locations) runs first: with no copy the source is the
    persistent UI; once emr/sparklogs/<app> exists it is S3, and no persistent-UI call
    or HTTP session happens."""
    import boto3
    from moto import mock_aws

    app = "application_1_0001"
    bucket = "dsqa-euc1-intdev-astack-dca-data-s3"
    arn = "arn:aws:elasticmapreduce:eu-central-1:923082245323:cluster/j-TEST"
    cluster = _cluster(datetime.now(timezone.utc) - timedelta(days=1))
    cluster["Cluster"].pop("LogUri")
    cluster["Cluster"]["ClusterArn"] = arn
    assert prov.PERSISTENT_UI_ENABLED
    with mock_aws():
        s3 = boto3.client("s3", region_name="us-east-1")
        s3.create_bucket(Bucket=bucket)
        s3.put_object(Bucket=bucket, Key="emr/logs/DataClassifierRwd/j-TEST/steps/s-TEST/stderr.gz",
                      Body=gzip.compress(f"Submitted {app}".encode()))

        def collector():
            fake_emr = FakeClient({
                "describe_cluster": cluster,
                "list_steps": json.loads((FIX / "emr_list_steps.json").read_text()),
                "get_managed_scaling_policy": {},
                "create_persistent_app_ui": {"PersistentAppUIId": "pui-1"},
                "describe_persistent_app_ui": [ATTACHED],
                "get_persistent_app_ui_presigned_url": {"PresignedURL": PRESIGNED_URL}})
            sessions = []
            c = ProvisionedCollector(None, clients={"emr": fake_emr, "s3": s3, "cloudwatch": None},
                                     http_factory=lambda: sessions.append(1) or FakeHttp({}))
            return c, fake_emr, sessions

        c, _, _ = collector()
        run = c.describe(RunRef(Platform.PROVISIONED, "j-TEST", "s-TEST"))
        assert run.event_log == EventLogSource("persistent_ui", [arn], app)

        s3.put_object(Bucket=bucket, Key=f"emr/sparklogs/{app}", Body=EVENTS)
        c, fake_emr, sessions = collector()
        run = c.describe(RunRef(Platform.PROVISIONED, "j-TEST", "s-TEST"))
        assert run.event_log == EventLogSource("s3", [f"s3://{bucket}/emr/sparklogs/{app}"], app)
        path = c.download_event_log(run, tmp_path / "ev")
        assert path == tmp_path / "ev" / app and path.read_bytes() == EVENTS
        assert not _PUI_OPS & {op for op, _ in fake_emr.calls}
        assert sessions == []


def test_collector_passes_the_spike_timeout(tmp_path, monkeypatch):
    seen = {}

    def fake_fetch(emr_client, http, cluster_arn, app_id, dest, timeout_s=180, **kw):
        seen.update(arn=cluster_arn, app=app_id, timeout=timeout_s, **kw)
        return None

    monkeypatch.setattr(prov, "fetch_event_log_via_persistent_ui", fake_fetch)
    http = FakeHttp({})
    c, _ = _collector(http)
    run = Run(ref=RunRef(Platform.PROVISIONED, "j-TEST", "s-TEST"), name="n", state="FAILED",
              event_log=EventLogSource("persistent_ui", [ARN], APP))
    assert c.download_event_log(copy.deepcopy(run), tmp_path) is None
    assert seen["arn"] == ARN and seen["app"] == APP and seen["timeout"] == 120
    assert http.closed


def test_doctor_and_help_text_mention_the_30_day_fallback_and_recommend_s3():
    from typer.testing import CliRunner

    from emrscope import cli
    from emrscope.doctor import EVENT_LOG_FIX, PERSISTENT_UI_FIX, run_doctor

    run = Run(ref=RunRef(Platform.PROVISIONED, "j-A", "s-B"), name="n", state="FAILED",
              declared_conf={"spark.eventLog.dir": "hdfs:///var/log/spark/apps"},
              details={"cluster_ended_at": None})
    ev = next(c for c in run_doctor(run) if c.name == "event logs on S3")
    assert not ev.ok and ev.fix == EVENT_LOG_FIX
    assert "persistent application UI for about 30 days" in ev.message
    assert "S3 event logs are still recommended" in ev.message
    assert "about 30 days" in PERSISTENT_UI_FIX and EVENT_LOG_FIX in PERSISTENT_UI_FIX
    out = " ".join(CliRunner().invoke(cli.app, ["iam-policy", "--help"]).stdout.split())
    assert "within about 30 days" in out and "S3 is still recommended" in out
