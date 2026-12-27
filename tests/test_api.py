import base64
import json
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
from emrscope.api.charts import chart_data
from emrscope.auth import AuthError, CallerIdentity
from emrscope.collect.s3util import Cancelled
from emrscope.model import Platform, Run, RunRef, RunSummary
from emrscope.parse.loader import load_event_log
from emrscope.parse.reader import discover_event_log_files
from emrscope.results import save_result
from tests.helpers.envconfig import write_config
from tests.helpers.eventlog import EventLogBuilder, TaskSpec
from tests.test_results import make_result

T0 = datetime(2026, 12, 15, 10, 0, tzinfo=timezone.utc)
PREF = RunRef(Platform.PROVISIONED, "j-ABC", "s-XYZ")
SREF = RunRef(Platform.SERVERLESS, "00app", "00run")
BASE = "http://127.0.0.1"
JSON = {"Content-Type": "application/json"}
API_HEADERS = {"X-Emrscope": "1"}  # every dashboard request sends it (finding #14)


def client_error(code, op="DescribeCluster"):
    return ClientError({"Error": {"Code": code, "Message": f"{code} happened"}}, op)


class Fake:
    def __init__(self, runs=(), fail=None):
        self.runs, self.fail = list(runs), fail
        self.listed = []
        self.windows = []

    def list_runs(self, since, name_regex, *, window=None):
        self.listed.append((since, name_regex))
        if window:
            self.windows.append((since, window.before))
        if self.fail is not None:
            raise self.fail
        if window:
            return [r for r in self.runs if since <= r.started_at < window.before]
        return list(self.runs)

    def describe(self, ref):
        if self.fail is not None:
            raise self.fail
        return Run(ref=ref, name="producer", state="COMPLETED",
                   started_at=T0, ended_at=T0 + timedelta(minutes=5))

    def download_event_log(self, run, dest, **kw):
        return None

    def download_driver_logs(self, run, dest):
        return []

    def metrics(self, run):
        return {}


@pytest.fixture(autouse=True)
def source_config(tmp_path, monkeypatch):
    """The same synthetic config, at the EMRSCOPE_HOME the env fixture uses."""
    write_config(tmp_path / "home")
    monkeypatch.setenv("EMRSCOPE_HOME", str(tmp_path / "home"))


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
    monkeypatch.setattr(api, "_profiles", lambda: (["app", "other"], "eu-central-1"))
    state["root"] = tmp_path / "cache"
    state["client"] = TestClient(api.create_app(state["root"], web_dir=tmp_path / "noweb"),
                                 base_url=BASE, headers=API_HEADERS)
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
def test_list_steps_throttled(env):
    env[Platform.PROVISIONED].fail = client_error("ThrottlingException", "ListSteps")
    response = env["client"].get("/api/runs")
    assert response.status_code == 429
    assert "ListSteps" in response.json()["error"]


def test_temporary_access_is_required_after_disconnect(env, monkeypatch):
    from emrscope.auth import CallerIdentity

    client = env["client"]
    monkeypatch.setattr(api, "verify", lambda session: CallerIdentity("900000000003", "mock"))
    fields = dict(aws_access_key_id="test", aws_secret_access_key="dummy", aws_session_token="fake")
    assert client.post("/api/connect", json={"aws_access_key_id": "test"}).status_code == 400
    response = client.post("/api/connect", json=fields)
    assert set(response.json()) == {"connection", "account", "regions"}
    assert response.json()["regions"] == ["us-west-2"]
    headers = {"X-EMRScope-Connection": response.json()["connection"]}
    other = dict(fields, aws_session_token="another")
    second = client.post("/api/connect", json=other).json()
    other_headers = {"X-EMRScope-Connection": second["connection"]}
    calls = []
    monkeypatch.setattr(api.boto3, "Session", lambda **kwargs: calls.append(kwargs) or object())
    assert client.get("/api/runs", headers=headers).status_code == 200
    job = client.post("/api/analyze", headers=headers, json={"ref": str(PREF)}).json()
    assert wait_job(client, job["job_id"])["status"] == "done"
    assert calls == [dict(fields, region_name=None)] * 2
    assert client.delete("/api/connect", headers=headers).status_code == 200
    assert client.get("/api/runs", headers=headers).status_code == 401
    assert client.get("/api/runs", headers=other_headers).status_code == 200
    assert calls[-1] == dict(other, region_name=None)
    assert env["sessions"] == []


def test_experiment_preview_uses_selected_qa_step_without_writes(env, monkeypatch):
    from emrscope.auth import CallerIdentity
    from tests.helpers.fakeaws import FakeClient

    bucket = "qa-usw2-stg-app-resources-s3"
    jar = f"s3://{bucket}/code/spark/app-classifier.jar"
    args = ["/usr/bin/spark-submit", "--class", "com.example.classifier.Main",
            "--conf", "spark.executor.cores=4", "--conf", "spark.extra=private", jar,
            "--env", "qa-usw2-stg", "--start_date=2026-12-16", "--unknown", "private"]
    aws = FakeClient({
        "describe_step": {"Step": {"Config": {"Args": args}, "Status": {
            "State": "COMPLETED", "Timeline": {"StartDateTime": T0}}}},
        "describe_cluster": {"Cluster": {"ReleaseLabel": "emr-7.2.0", "Status": {"Timeline": {
            "CreationDateTime": T0, "EndDateTime": T0 + timedelta(minutes=30)}}}},
        "list_instance_groups": [{"InstanceGroups": [{"InstanceGroupType": "CORE",
            "InstanceType": "m5.xlarge", "Market": "ON_DEMAND", "RequestedInstanceCount": 4}]}],
        "head_object": {"LastModified": T0 + timedelta(days=1), "VersionId": "v2"},
    })
    monkeypatch.setattr(api.TemporaryAccess, "session", lambda self, region: region)

    def client_for(session, service):
        assert session == "us-west-2" and service in ("emr", "s3")
        return aws

    monkeypatch.setattr("emrscope.api.experiment.make_client", client_for)
    client = env["client"]
    path = save_result(make_result(PREF), env["root"] / PREF.key)
    original = path.read_bytes()
    params = {"analysed_at": json.loads(original)["analysed_at"], "region": "us-west-2"}
    url = f"/api/results/{PREF.key}/experiment-preview"
    fields = dict(aws_access_key_id="test", aws_secret_access_key="dummy", aws_session_token="fake")
    assert client.get(url, params=params).status_code == 401
    def connect_as(account):
        monkeypatch.setattr(api, "verify", lambda session: CallerIdentity(account, "mock"))
        connection = client.post("/api/connect", json=fields).json()["connection"]
        return {"X-EMRScope-Connection": connection}

    assert client.get(url, params=params, headers=connect_as("900000000003")).status_code == 422
    assert [op for op, _ in aws.calls] == ["describe_step"]
    aws.calls.clear()
    headers = connect_as("900000000001")
    assert client.get(url, params={**params, "analysed_at": "old"}, headers=headers).status_code == 409
    assert not aws.calls
    response = client.get(url, params=params, headers=headers)
    assert response.status_code == 200 and "private" not in response.text
    plan = response.json()
    assert plan["submission"]["parameters"]["--start_date"] == "2026-12-16"
    assert plan["submission"]["spark_overrides"] == {"spark.executor.cores": "4"}
    assert plan["cluster"]["hours"] == .5
    assert any("changed" in w for w in plan["warnings"])
    baseline, candidate = plan["runs"]
    assert not plan["controlled"] and "output" not in candidate
    assert len({jar, baseline["jar"], candidate["jar"]}) == 3
    assert [name for name, _ in aws.calls] == [
        "describe_step", "describe_cluster", "list_instance_groups", "head_object"]
    assert aws.calls[0][1] == {"ClusterId": PREF.container_id, "StepId": PREF.run_id}
    assert aws.calls[-1][1]["Bucket"] == bucket and original == path.read_bytes()
    args[args.index("--env") + 1] = "qa-usw2"
    assert client.get(url, params=params, headers=headers).status_code == 422
    assert aws.calls[-1][0] == "describe_step"


@pytest.mark.parametrize("replace", [True, False])
@pytest.mark.parametrize("controlled", [True, False])
def test_approved_experiment_on_original_or_replacement_cluster(env, monkeypatch, replace, controlled):
    import hashlib
    import io
    from types import SimpleNamespace
    from unittest.mock import Mock

    import botocore.session

    from emrscope.auth import CallerIdentity
    from emrscope.config import emrscope_home
    from tests.helpers.fakeaws import FakeClient

    environment, region, account, artifact = (("qa-usw2", "us-west-2", "900000000001", "classifier")
                                               if controlled else ("prod-euc1", "eu-central-1", "900000000002", "producer"))
    repo = f"app-{artifact}"
    uri = f"s3://{environment}-app-resources-s3/code/spark/{repo}.jar"
    args = ["spark-submit", "--class", f"com.example.{artifact}.Main", uri, "--env", environment,
            "--start_date", "2026-12-16", "--end_date", "2026-12-17"]
    if not controlled:
        args += ["--extra-option", "value with spaces", "--context", "existing"]
    cluster = {"Id": PREF.container_id, "ReleaseLabel": "emr-7.2.0", "ServiceRole": "EMRRole",
               "Ec2InstanceAttributes": {"Ec2SubnetId": "subnet-123", "IamInstanceProfile": "Profile"},
               "Applications": [{"Name": "Spark"}], "Status": {"State": "TERMINATED" if replace else "WAITING"}}
    aws = FakeClient({
        "describe_step": {"Step": {"Config": {"Jar": "command-runner.jar", "Args": args}, "Status": {
            "State": "COMPLETED", "Timeline": {"StartDateTime": T0, "EndDateTime": T0 + timedelta(seconds=60)}}}},
        "describe_cluster": {"Cluster": cluster},
        "list_instance_groups": [{"InstanceGroups": [{"InstanceGroupType": role, "InstanceType": "m5.xlarge",
                                "Market": "ON_DEMAND", "RequestedInstanceCount": 1} for role in ("MASTER", "CORE")]}],
        "list_bootstrap_actions": [{"BootstrapActions": [{"Name": "setup", "ScriptPath": "s3://qa/setup.sh"}]}],
        "get_managed_scaling_policy": {}, "head_object": {"LastModified": T0, "ETag": "original"},
        "get_object": {"Body": io.BytesIO(b"original")}, "copy_object": {}, "put_object": {},
        "add_job_flow_steps": {"StepIds": ["s-A", "s-B", "s-C"] if controlled else ["s-A"]},
        "run_job_flow": {"JobFlowId": "j-NEW"},
    })
    aws.meta = SimpleNamespace(service_model=botocore.session.get_session().get_service_model("emr"))
    staged = {"baseline": "v1", "candidate": "v1"}

    def inventory(**kwargs):
        prefix = kwargs["Prefix"]
        variant = prefix.rstrip("/").split("-")[-1]
        return [{"Contents": [{"Key": prefix + "input/data", "Size": 12, "ETag": staged[variant]}]}]

    paginator = aws.get_paginator
    aws.get_paginator = lambda op: SimpleNamespace(paginate=inventory) if op == "list_objects_v2" else paginator(op)
    session = SimpleNamespace(client=lambda *args, **kwargs: aws)
    monkeypatch.setattr(api.TemporaryAccess, "session", lambda *_: session)
    monkeypatch.setattr(api, "verify", lambda _: CallerIdentity(account, "mock"))
    monkeypatch.setattr(api.replay.threading, "Timer", Mock())
    tag = "a" * 40
    file = f"src/main/scala/com/example/{artifact}/Main.scala"
    branch = {"name": "release/3.0.0", "commit": {"sha": tag}}
    monkeypatch.setattr(api, "_github", lambda repo, path, **kw:
                        [[branch]] if path.startswith("branches?") else {"sha": tag})
    monkeypatch.setattr(api, "_tree_files", lambda *_: {"Main.scala": [{"path": file, "mode": "100644", "sha": tag}]})
    monkeypatch.setattr(api, "_blob_text", lambda *_: "df.count()\ndf.write.save()\n")
    monkeypatch.setattr(api, "_source_context", lambda *_: {"frames": [
        {"path": file, "code": "df.count()", "start_line": 1, "end_line": 1}]})
    monkeypatch.setattr(api, "local_context", lambda *a, **kw: {"top_stage_attempts": [{"stage_id": 1}]})
    monkeypatch.setattr(api, "inference", lambda *a, **kw: {"usage": [], "answer": json.dumps({
        "diagnosis": "extra count", "rationale": "avoid scanning twice", "risk": "check audit",
        "path": file, "before": "df.count()", "after": ""})})

    def build(change, destination, main, *, local, progress):
        assert local and main == args[2] and change["repo"] == repo and change["branch"] == branch["name"]
        assert [patch["content"] for patch in change["files"]] == ["df.write.save()\n"]
        progress("Compiling sources")
        snapshot = client.get(url + "/build-progress", headers=headers).json()
        assert snapshot["progress"]["state"] == "running" and snapshot["checksum"] is None
        assert snapshot["progress"]["lines"][-1].endswith("Compiling sources")
        destination.write_bytes(b"jar")
        return hashlib.sha256(b"jar").hexdigest()

    monkeypatch.setattr(api.optimise, "build", build)
    publish = Mock(return_value="https://github.com/example/pull/1")
    monkeypatch.setattr(api.optimise, "publish", publish)
    monkeypatch.setattr(api._Jobs, "submit", lambda *_: "test")
    saved = json.loads(save_result(make_result(PREF), env["root"] / PREF.key).read_text())
    client = env["client"]
    connection = client.post("/api/connect", json=dict(aws_access_key_id="test", aws_secret_access_key="dummy",
                                                      aws_session_token="fake")).json()["connection"]
    url = f"/api/results/{PREF.key}/experiments"
    headers = {"X-EMRScope-Connection": connection}
    body = {"stage_id": 1, "analysed_at": saved["analysed_at"],
            "source": {"repo": repo, "name": branch["name"], "sha": tag, "commit_source": "branch"}}
    assert client.post(url, headers=headers, json=body).status_code == 400
    headers["X-EMRScope-Experiment"] = "confirm-source"
    proposal = client.post(url, headers=headers, json=body).json()
    assert proposal["branch"] == "release/3.0.0" and proposal["repo"] == repo and proposal["build_sha"] == tag
    assert not aws.calls
    url += "/" + proposal["id"]

    def action(name, **extra):
        headers["X-EMRScope-Experiment"] = "confirm-" + name
        if name in ("prepare", "launch"):
            extra.setdefault("controlled", controlled)
        if name == "launch":
            extra.setdefault("safe_replay", True)
            extra.setdefault("production", environment)
        return client.post(url + "/" + name, headers=headers, json={"digest": proposal["digest"], **extra})

    assert action("build", digest="other").status_code == 400
    assert action("build").status_code == 422
    assert action("build", builder="local", region=region).status_code == 200
    if not controlled:
        runner = aws.responses["describe_step"]["Step"]["Config"]
        runner.update(Jar="s3://example/original.jar", MainClass="example.Runner",
                      Properties={"custom": "private-value"})
    if controlled:
        assert action("prepare", minutes=30).status_code == 422
        config = emrscope_home() / "replays" / f"{PREF.key}.json"
        config.parent.mkdir(parents=True, exist_ok=True)
        config.write_text(json.dumps({"environment": "qa-usw2", "snapshot": "frozen",
                                      "root": "s3://qa-test/func-test/emrscope-one",
                                      "baseline_sha256": hashlib.sha256(b"original").hexdigest(),
                                      "datasets": {"data": "parquet"}, "isolated": True}))
    plan = action("prepare", minutes=30).json()
    assert plan["cluster"]["region"] == region
    assert action("launch", minutes=30, approval=plan["approval"], safe_replay=False).status_code == 409
    if replace:
        branch["commit"]["sha"] = "b" * 40
        assert action("launch", minutes=30, approval=plan["approval"]).status_code == 409
        branch["commit"]["sha"] = tag
    if controlled:
        staged["candidate"] = "v2"
        assert action("launch", minutes=30, approval=plan["approval"]).status_code == 422
        staged["baseline"] = "v2"
        assert action("launch", minutes=30, approval=plan["approval"]).status_code == 409
        staged.update(baseline="v1", candidate="v1")
    else:
        assert plan["production"] and plan["submission"]["hidden_arguments"]
        assert not plan["blockers"] and not plan["warnings"]
        assert "runner properties" in plan["omitted_runner_fields"] and "private-value" not in json.dumps(plan)
        refused = action("launch", minutes=30, approval=plan["approval"])
        assert refused.status_code == 409 and "direct Spark" in refused.text
        assert action("launch", minutes=30, approval=plan["approval"], direct_submit=True,
                      production=None).status_code == 409
        runner["Properties"]["custom"] = "changed"
        assert action("launch", minutes=30, approval=plan["approval"], direct_submit=True).status_code == 409
        runner["Properties"]["custom"] = "private-value"
    assert action("launch", minutes=31, approval=plan["approval"]).status_code == 409
    assert not any(op in ("copy_object", "run_job_flow", "add_job_flow_steps") for op, _ in aws.calls)
    response = action("launch", minutes=30, approval=plan["approval"], direct_submit=not controlled)
    assert response.status_code == 200, response.text
    assert action("launch", minutes=30, approval=plan["approval"]).status_code == 409
    assert action("publish", baseline_cost=2, candidate_cost=1).status_code == 409
    [(op, request)] = [(op, req) for op, req in aws.calls if op in ("run_job_flow", "add_job_flow_steps")]
    if replace:
        assert op == "run_job_flow" and request["Instances"]["KeepJobFlowAliveWhenNoSteps"] is False
        assert request["BootstrapActions"][0]["ScriptBootstrapAction"]["Path"] == "s3://qa/setup.sh"
    else:
        assert op == "add_job_flow_steps" and request["JobFlowId"] == PREF.container_id
    if not controlled:
        assert len(request["Steps"]) == 1
        hadoop = request["Steps"][0]["HadoopJarStep"]
        assert set(hadoop) == {"Jar", "Args"} and hadoop["Jar"] == "command-runner.jar"
        submitted = hadoop["Args"]
        candidate = plan["runs"][1]["jar"]
        assert submitted[-len(args):] == [candidate if arg == uri else arg for arg in args]
        assert [p["Key"] for op, p in aws.calls if op in ("copy_object", "put_object")] == [
            f"emrscope/experiments/{proposal['id']}/{variant}/{repo}.jar" for variant in ("baseline", "candidate")]
    for run, step in zip(plan["runs"] if controlled else [], request["Steps"]):
        submitted = step["HadoopJarStep"]["Args"]
        assert run["jar"] in submitted and uri not in submitted and "2026-12-16" in submitted
        assert submitted[-1] == "func/emrscope-one-" + run["variant"]
        assert run["output"] == "s3://qa-test/func-test/" + submitted[-1].split("/")[1] + "/"
    steps = [{"Name": s["Name"], "Id": f"s-{i}", "Status": {"State": "COMPLETED", "Timeline": {
        "StartDateTime": T0, "EndDateTime": T0 + timedelta(seconds=60 - 15 * i if controlled else 45)}}}
             for i, s in enumerate(request["Steps"])]
    aws.responses["list_steps"] = {"Steps": steps[::-1]}
    steps[-1]["Status"]["State"] = "FAILED"
    assert action("status").json()["status"] == "failed"
    assert action("publish", baseline_cost=2, candidate_cost=1).status_code == 409
    steps[-1]["Status"]["State"] = "COMPLETED"
    if replace:
        cluster["Status"]["State"] = "TERMINATING"
        waiting = action("status").json()
        assert waiting["analysis"][1] == "pending" and waiting["waiting_for_logs"]
        cluster["Status"]["State"] = "TERMINATED"
    comparison = action("status").json()
    assert comparison["candidate_s"] == 45 and comparison["baseline_s"] == 60
    verified = {}
    if not controlled:
        assert comparison["status"] == "completed" and comparison["run_keys"][0] == PREF.key
        verified = {"inputs_verified": True, "outputs_verified": True}
    assert action("publish", outcome="rejected", **verified).status_code == 409
    assert action("review", outcome="refine", notes="private note", baseline_cost=2).status_code == 200
    if replace and not controlled:
        collection = url.rsplit("/", 1)[0]
        record = client.get(collection, headers=headers).json()["records"][0]
        assert record["diff"] == proposal["diff"] and record["review"]["outcome"] == "refine"
        assert "private-value" not in json.dumps(record)
        feedback = {**body, "evidence_ids": [proposal["id"]]}
        assert client.post(collection, headers={**headers, "X-EMRScope-Experiment": "confirm-source"},
                           json=feedback).status_code == 400
        headers["X-EMRScope-Experiment"] = "confirm-source-history"
        ask = Mock(wraps=api.inference)
        monkeypatch.setattr(api, "inference", ask)
        duplicate = client.post(collection, headers=headers, json=feedback).json()
        assert "id" not in duplicate and "already tried" in duplicate["diagnosis"]
        evidence = ask.call_args.args[0]["previous_attempt"]
        assert evidence[0]["validation"]["outcome"] == "refine" and "private note" not in json.dumps(evidence)
        branch["commit"]["sha"] = "b" * 40
        wrong_pin = {**feedback, "source": {**body["source"], "sha": "b" * 40}}
        assert client.post(collection, headers=headers, json=wrong_pin).status_code == 409
        ask.assert_called_once()
        branch["commit"]["sha"] = tag
        ask.return_value = {"answer": json.dumps({"diagnosis": "cache", "rationale": "reuse",
                            "risk": "memory", "path": file, "before": "df.count()", "after": "df.cache().count()"}),
                            "usage": []}
        child = client.post(collection, headers=headers, json=feedback).json()
        assert child["parents"] == [proposal["id"]] and child["id"] != proposal["id"]
    if replace and not controlled:
        with TestClient(api.create_app(env["root"]), base_url=BASE, headers=API_HEADERS) as reopened:
            connection = reopened.post("/api/connect", json={
                "aws_access_key_id": "test", "aws_secret_access_key": "dummy", "aws_session_token": "fake"
            }).json()["connection"]
            auth = {"X-EMRScope-Connection": connection, "X-EMRScope-Experiment": "confirm-publish"}
            assert reopened.post(url + "/publish", headers=auth, json={"digest": proposal["digest"]}).status_code == 200
            assert publish.call_args.args[0]["files"][0]["content"] == "df.write.save()\n"
            assert publish.call_args.args[1]["baseline_cost"] is None
    else:
        assert action("publish", baseline_cost=1, candidate_cost=2, **verified).status_code == 200
        assert action("publish", baseline_cost=1, candidate_cost=2, **verified).status_code == 200
    publish.assert_called_once()
    receipt = env["root"] / PREF.key / f"experiment-{proposal['id']}.json"
    assert "df.count()" not in receipt.read_text()
    receipt.unlink()
    (receipt.parent / "result.json").unlink()
    with TestClient(api.create_app(env["root"]), base_url=BASE, headers=API_HEADERS) as restarted:
        headers["X-EMRScope-Connection"] = restarted.post("/api/connect", json={
            "aws_access_key_id": "test", "aws_secret_access_key": "dummy", "aws_session_token": "fake"
        }).json()["connection"]
        restored = restarted.get(url, headers=headers).json()
        assert restored["monitor_only"] and restored["comparison"]["candidate_s"] == 45
        assert restored["diff"] == proposal["diff"] and restored["review"]["notes"] == "private note"
        assert restarted.get("/api/experiments", headers=headers).json() == [PREF.key]
        assert restarted.post(url + "/publish", headers=headers, json={"digest": proposal["digest"]}).status_code == 409


def test_replay_cost_uses_instance_overlap_and_serverless_billed_usage():
    from unittest.mock import Mock
    from tests.helpers.fakeaws import FakeClient

    def product(usage, unit, price):
        return json.dumps({"product": {"attributes": {"usagetype": "USW2-" + usage}},
                           "terms": {"OnDemand": {"term": {"priceDimensions": {"rate": {
                               "unit": unit, "pricePerUnit": {"USD": str(price)}}}}}}})

    def prices(ServiceCode, Filters):
        fields = {f["Field"]: f["Value"] for f in Filters}
        assert fields["regionCode"] == "us-west-2"
        if "instanceType" in fields:
            return [{"PriceList": [product("BoxUsage:m5.xlarge", "Hrs", .192 if ServiceCode == "AmazonEC2" else .048)]}]
        return [{"PriceList": [product("EMR-SERVERLESS-ARM-vCPUHours", "vCPU-Hours", .04),
                               product("EMR-SERVERLESS-ARM-MemoryGBHours", "GB-Hours", .005),
                               product("EMR-SERVERLESS-StorageGBHours", "GB-Hours", .001)]}]

    def step(hour):
        return {"Step": {"Status": {"Timeline": {"StartDateTime": T0 + timedelta(hours=hour),
                                                 "EndDateTime": T0 + timedelta(hours=hour + 1)}}}}

    pricing = Mock()
    pricing.get_paginator.return_value.paginate.side_effect = prices
    emr = FakeClient({"describe_step": [step(0), step(1)], "list_instances": [
        {"Instances": [{"InstanceType": "m5.xlarge", "Status": {"Timeline": {"CreationDateTime": T0}}}]},
        {"Instances": [{"InstanceType": "m5.xlarge", "Status": {"Timeline": {
            "CreationDateTime": T0, "EndDateTime": T0 + timedelta(minutes=30)}}}]}]})
    session = Mock()
    session.client.side_effect = lambda service, **kw: pricing if service == "pricing" else emr
    cluster = {"region": "us-west-2", "capacity": [{"count": 2, "types": "m5.xlarge"}]}
    api.cost.preview(session, cluster)
    assert cluster["hourly_usd"] == .48
    result = api.cost.estimate(session, "us-west-2", {"mode": "reuse"},
                               {"run_keys": ["j-A__s-B", "j-A__s-C"]}, [])
    assert result["baseline"] == .36 and result["candidate"] == .24
    usage = {"billed_vCPUHour": 1, "billed_memoryGBHour": 2, "billed_storageGBHour": 0, "total_vCPUHour": 50}
    result = api.cost.estimate(session, "us-west-2", {"mode": "serverless", "architecture": "ARM64"},
                               {"metrics": [usage, {**usage, "billed_storageGBHour": 2}]}, [])
    assert result["baseline"] == .05 and result["candidate"] == .052


def test_serverless_experiment_reuses_application_and_compares_aws_usage(env, monkeypatch):
    import hashlib
    from types import SimpleNamespace
    from unittest.mock import Mock

    from botocore.session import get_session
    from emrscope.auth import CallerIdentity
    from tests.helpers.fakeaws import FakeClient

    account = "900000000001"
    repo = "app-producer"
    jar = f"s3://qa-usw2-stg-app-resources-s3/code/spark/{repo}.jar"
    driver = {"entryPoint": jar, "entryPointArguments": ["--env", "qa-usw2-stg", "--custom", "private value"],
              "sparkSubmitParameters": '--class example.Main --conf spark.executor.cores=2 --name "Producer job"'}
    job = {"applicationId": "00app", "jobRunId": "00run", "state": "SUCCESS", "mode": "BATCH",
           "createdAt": T0, "executionRole": f"arn:aws:iam::{account}:role/example",
           "releaseLabel": "emr-7.3.0", "jobDriver": {"sparkSubmit": driver},
           "configurationOverrides": {"applicationConfiguration": [
               {"classification": "spark-defaults", "properties": {"spark.sql.shuffle.partitions": "42"}}]},
           "executionIamPolicy": {"policy": '{"Statement":[]}'}, "executionTimeoutMinutes": 20,
           "retryPolicy": {"maxAttempts": 3}, "totalExecutionDurationSeconds": 90,
           "billedResourceUtilization": {"vCPUHour": 1.25, "storageGBHour": 0}}
    app = {"applicationId": "00app", "state": "STOPPED", "type": "Spark", "releaseLabel": job["releaseLabel"],
           "autoStartConfiguration": {"enabled": True}}
    aws = FakeClient({"get_job_run": {"jobRun": job}, "get_application": {"application": app},
                      "head_object": {"LastModified": T0, "ETag": "original"},
                      "copy_object": {}, "put_object": {}, "cancel_job_run": {},
                      "start_job_run": {"applicationId": "00app", "jobRunId": "00new"}})
    aws.meta = SimpleNamespace(service_model=get_session().get_service_model("emr-serverless"))

    def client_for(service, **kw):
        assert service in {"emr-serverless", "s3", "pricing"}
        return aws

    monkeypatch.setattr(api.TemporaryAccess, "session", lambda *_: SimpleNamespace(client=client_for))
    monkeypatch.setattr(api, "verify", lambda _: CallerIdentity(account, "mock"))
    timer, publish, analyse = Mock(), Mock(return_value="https://github.com/example/pull/1"), Mock(return_value="job")
    monkeypatch.setattr(api.replay.threading, "Timer", timer)
    monkeypatch.setattr(api.optimise, "publish", publish)
    monkeypatch.setattr(api._Jobs, "submit", analyse)
    sha = "a" * 40
    path = "src/main/scala/example/Main.scala"
    monkeypatch.setattr(api, "_github", lambda *a, **kw: [[{"name": "main", "commit": {"sha": sha}}]])
    monkeypatch.setattr(api, "_tree_files", lambda *_: {"Main.scala": [{"path": path, "mode": "100644"}]})
    monkeypatch.setattr(api, "_blob_text", lambda *_: "df.count()\ndf.write.save()\n")
    monkeypatch.setattr(api, "_source_context", lambda *_: {"frames": [
        {"path": path, "code": "df.count()", "start_line": 1, "end_line": 1}]})
    monkeypatch.setattr(api, "local_context", lambda *a, **kw: {"top_stage_attempts": [{"stage_id": 1}]})
    monkeypatch.setattr(api, "inference", lambda *a, **kw: {"usage": [], "answer": json.dumps({
        "diagnosis": "extra count", "rationale": "avoid scan", "risk": "check counts",
        "path": path, "before": "df.count()", "after": ""})})

    def build(change, destination, main, *, local, progress):
        assert main == "example.Main" and local
        destination.write_bytes(b"candidate")
        return hashlib.sha256(b"candidate").hexdigest()

    monkeypatch.setattr(api.optimise, "build", build)
    result = make_result(SREF)
    result.run.state = "SUCCESS"
    saved = json.loads(save_result(result, env["root"] / SREF.key).read_text())
    client = env["client"]
    connection = client.post("/api/connect", json=dict(aws_access_key_id="test", aws_secret_access_key="dummy",
                                                      aws_session_token="fake")).json()["connection"]
    headers = {"X-EMRScope-Connection": connection, "X-EMRScope-Experiment": "confirm-source"}
    url = f"/api/results/{SREF.key}/experiments"
    proposal = client.post(url, headers=headers, json={"stage_id": 1, "analysed_at": saved["analysed_at"],
        "source": {"repo": repo, "name": "main", "sha": sha, "commit_source": "branch"}}).json()
    url += "/" + proposal["id"]

    def action(name, **fields):
        headers["X-EMRScope-Experiment"] = "confirm-" + name
        return client.post(url + "/" + name, headers=headers, json={"digest": proposal["digest"], **fields})

    job["mode"] = "STREAMING"
    assert action("build", builder="local", region="us-west-2").status_code == 422
    assert client.get(url + "/build-progress", headers=headers).json()["progress"]["state"] == "failed"
    job["mode"] = "BATCH"
    assert action("build", builder="local", region="us-west-2").status_code == 200
    assert client.get(url + "/build-progress", headers=headers).json()["progress"]["state"] == "succeeded"
    assert action("prepare", minutes=30, controlled=True).status_code == 422
    app["autoStartConfiguration"]["enabled"] = False
    assert action("prepare", minutes=30).json()["blockers"]
    app["autoStartConfiguration"]["enabled"] = True
    plan = action("prepare", minutes=30).json()
    assert plan["mode"] == "serverless" and "private value" not in json.dumps(plan)
    approval = {"minutes": 30, "approval": plan["approval"], "safe_replay": True}
    driver["entryPointArguments"][-1] = "changed"
    assert action("launch", **approval).status_code == 409
    driver["entryPointArguments"][-1] = "private value"
    assert not any(op in {"copy_object", "put_object", "start_job_run"} for op, _ in aws.calls)
    assert action("launch", **approval).json()["job_id"] == "00new"
    assert action("launch", **approval).status_code == 409
    [request] = [p for op, p in aws.calls if op == "start_job_run"]
    assert request["applicationId"] == "00app" and request["clientToken"] == proposal["id"]
    assert request["executionRoleArn"] == job["executionRole"] and request["retryPolicy"] == {"maxAttempts": 1}
    assert request["executionTimeoutMinutes"] == 20 and request["executionIamPolicy"] == job["executionIamPolicy"]
    assert request["configurationOverrides"] == job["configurationOverrides"]
    assert request["jobDriver"]["sparkSubmit"] == {**driver, "entryPoint": plan["runs"][1]["jar"]}
    assert driver["entryPoint"] == jar
    candidate = {"applicationId": "00app", "jobRunId": "00new", "state": "QUEUED"}
    aws.responses["get_job_run"] = {"jobRun": candidate}
    assert action("status").json()["status"] == "running"
    timer.call_args.args[1]()
    assert aws.calls[-1] == ("cancel_job_run", {"applicationId": "00app", "jobRunId": "00new"})
    candidate["state"] = "CANCELLED"
    assert action("status").json()["status"] == "failed"
    candidate.update(state="SUCCESS", totalExecutionDurationSeconds=100, queuedDurationMilliseconds=120,
                     billedResourceUtilization={"vCPUHour": 1})
    comparison = action("status").json()
    assert comparison["run_keys"] == [SREF.key, "00app__00new"]
    assert comparison["baseline_s"] == 90 and comparison["candidate_s"] == 100
    assert comparison["metrics"] == [{"billed_vCPUHour": 1.25, "billed_storageGBHour": 0},
                                     {"billed_vCPUHour": 1, "queued_ms": 120}]
    assert analyse.call_args.args[0] == RunRef(Platform.SERVERLESS, "00app", "00new")
    assert "error" in comparison["cost_estimate"]
    assert action("publish").status_code == 200
    assert not publish.call_args.args[1]["outputs_verified"]
    assert publish.call_args.args[1]["job_id"] == "00new"
    assert "private value" not in (env["root"] / SREF.key / f"experiment-{proposal['id']}.json").read_text()


def test_import_partial_receipt_retry_spark_only_and_delete(env, monkeypatch):
    from unittest.mock import Mock
    from emrscope.auth import CallerIdentity

    root, client = env["root"], env["client"]
    trial_id, account, key = "a" * 32, "123456789012", "j-NEW__s-NEW"
    stage = {"stage_id": 56, "name": "save at Writer.scala:20", "tasks": 100,
             "app_frames": [{"file": "Writer.scala", "method": "write", "line": 20}]}
    for report_key, stages in [(PREF.key, [stage]), (key, [])]:
        folder = root / report_key
        folder.mkdir(parents=True)
        report = {"run_key": report_key, "summaries": {"health": {"tasks": 100}, "stages": stages} if stages else {}}
        (folder / "result.json").write_text(json.dumps(report))
    comparison = {"status": "completed", "run_keys": [PREF.key, key], "analysis": ["ready", "partial"],
                  "metrics": [{"tasks": 100}, None], "cluster_id": "j-NEW", "baseline_s": 80, "candidate_s": 60}
    receipt = root / PREF.key / f"experiment-{trial_id}.json"
    receipt.write_text(json.dumps({"id": trial_id, "stage_id": 56, "digest": "reviewed", "account": account,
        "run_key": PREF.key, "run": {"historical": {"key": PREF.key}}, "comparison": comparison,
        "analyses": {key: "stale-process-id"}}))
    monkeypatch.setattr(api.TemporaryAccess, "session", lambda *_: object())
    monkeypatch.setattr(api, "verify", lambda _: CallerIdentity(account, "mock"))
    submit = Mock(return_value="fresh")
    monkeypatch.setattr(api._Jobs, "submit", submit)
    connection = client.post("/api/connect", json=dict(aws_access_key_id="test", aws_secret_access_key="dummy",
                                                      aws_session_token="fake")).json()["connection"]
    headers = {"X-EMRScope-Connection": connection}
    url = f"/api/results/{PREF.key}/experiments"

    def action(name):
        return client.post(f"{url}/{trial_id}/{name}", json={"digest": "reviewed"},
                           headers={**headers, "X-EMRScope-Experiment": f"confirm-{name}"}).json()

    assert client.get(url).status_code == 401
    assert not api.history.records(root, "999999999999")
    [legacy] = client.get(url, headers=headers).json()["records"]
    assert legacy["legacy"] and "diff" not in legacy
    assert client.get(f"/api/results/{key}/experiments", headers=headers).json()["origins"] == [
        {"id": trial_id, "run_key": PREF.key}]
    assert action("status")["analysis"][1] == "partial"
    submit.assert_not_called()
    assert action("refresh")["analysis"][1] == "pending"
    assert submit.call_args.args[0].key == key and submit.call_args.args[3] is True
    changed = {**stage, "stage_id": 9, "tasks": 5, "name": "save at Writer.scala:21",
               "app_frames": [{"file": "Writer.scala", "method": "write", "line": 21}]}
    report = {"run_key": key, "summaries": {"health": {"tasks": 5}, "stages": [changed]}}
    (root / key / "result.json").write_text(json.dumps(report))
    result = action("status")
    assert result["analysis"] == ["ready", "ready"] and result["metrics"][1]["tasks"] == 5
    assert result["stage_impact"]["metrics"]["stage_id"] == 9
    report["summaries"]["stages"].append(stage)
    assert api.history.match_stage(root, api.history.snapshot(root, report, 56), report)["confidence"] == "ambiguous"
    submit.assert_called_once()
    assert action("delete")["deleted"] and not receipt.exists()
    assert not client.get(url, headers=headers).json()["records"]


def test_replay_requires_reconstructible_fleet_and_keeps_volume_configuration():
    from botocore.session import get_session
    from botocore.validate import validate_parameters

    from emrscope.api.experiment import replacement
    from tests.helpers.fakeaws import FakeClient

    aws = FakeClient({"list_bootstrap_actions": [{}], "get_managed_scaling_policy": {}})
    cluster = {"Id": "j-old", "ReleaseLabel": "emr-7.2.0", "ServiceRole": "EMRRole",
               "Ec2InstanceAttributes": {"Ec2SubnetId": "subnet-123", "IamInstanceProfile": "Profile"},
               "Applications": [{"Name": "Spark"}]}
    fleets = [{"InstanceFleetType": role, "TargetOnDemandCapacity": 1,
               "InstanceTypeSpecifications": [{"InstanceType": "m5.xlarge", "WeightedCapacity": 1,
                   "EbsBlockDevices": [{"VolumeSpecification": {"VolumeType": "gp3", "SizeInGB": 100}}]}]}
              for role in ("MASTER", "CORE")]
    plan = replacement(aws, cluster, [], fleets)
    validate_parameters({"Name": "test", **plan}, get_session().get_service_model("emr")
                        .operation_model("RunJobFlow").input_shape)
    config = plan["Instances"]["InstanceFleets"][1]["InstanceTypeConfigs"][0]["EbsConfiguration"]
    assert config["EbsBlockDeviceConfigs"][0]["VolumeSpecification"]["SizeInGB"] == 100
    with pytest.raises(ValueError, match="primary"):
        replacement(aws, cluster, [], fleets[1:])
    del cluster["Ec2InstanceAttributes"]["Ec2SubnetId"]
    with pytest.raises(ValueError, match="subnet"):
        replacement(aws, cluster, [], fleets)


def test_tiny_task_review_after_copilot_abstains(env, monkeypatch):
    from emrscope.auth import CallerIdentity

    code = ("def write(df: DataFrame): Unit = {\n"
            "  val result = df\n"
            "    .repartition(keys.map(col): _*)\n"
            "  result.write.save()\n}\n")
    result = make_result(PREF)
    result.deep = True
    result.effective_conf = {"spark.default.parallelism": "20"}
    result.summaries = {"stages": [{"stage_id": 56, "attempt": 0, "name": "save at Writer.scala:4"}]}
    directory = env["root"] / PREF.key
    saved = json.loads(save_result(result, directory).read_text())
    saved["findings"] = [{"rule_id": "S004", "stage_id": 56, "evidence": {"tasks": 200, "median_ms": 1}}]
    (directory / "result.json").write_text(json.dumps(saved))
    log = EventLogBuilder().stage(56, [TaskSpec(duration_ms=1, input_bytes=50, shuffle_write_bytes=1)
                                      for _ in range(200)], sql_id=278)
    log.stage(58, [TaskSpec(launch_ms=10, shuffle_read_bytes=200)], sql_id=278)
    log.sql(278, [("Union", ""), ("Exchange", "Exchange hashpartitioning(k,1000), REPARTITION_BY_COL")],
            start_ms=0, end_ms=1100)
    src = log.end(1100).write(directory / "eventlog")
    load_event_log(discover_event_log_files(src), directory / "events.duckdb")

    sha = "a" * 40
    monkeypatch.setattr(api.TemporaryAccess, "session", lambda *_: None)
    monkeypatch.setattr(api, "verify", lambda _: CallerIdentity("900000000001", "mock"))
    monkeypatch.setattr(api, "_github", lambda *a, **kw: [[{"name": "main", "commit": {"sha": sha}}]])
    monkeypatch.setattr(api, "_tree_files", lambda *_: {"Writer.scala": [
        {"path": "src/main/scala/example/Writer.scala", "mode": "100644", "sha": sha}]})
    monkeypatch.setattr(api, "_blob_text", lambda *_: code)
    monkeypatch.setattr(api, "inference", lambda *a, **kw: {
        "usage": [], "answer": '{"diagnosis":"Attribution uncertain."}'})
    client = env["client"]
    connection = client.post("/api/connect", json=dict(aws_access_key_id="test", aws_secret_access_key="dummy",
                                                      aws_session_token="fake")).json()["connection"]

    def propose():
        response = client.post(f"/api/results/{PREF.key}/experiments",
                               headers={"X-EMRScope-Connection": connection, "X-EMRScope-Experiment": "confirm-source"},
                               json={"stage_id": 56, "analysed_at": saved["analysed_at"],
                                     "source": {"repo": "app-merger", "name": "main", "sha": sha,
                                                "commit_source": "branch"}})
        assert response.status_code == 200, response.text
        return response.json()

    proposal = propose()
    assert proposal["local_experiment"] and proposal["diagnosis"] == "Attribution uncertain."
    assert "+    .coalesce(df.sparkSession.sparkContext.defaultParallelism)" in proposal["diff"]
    assert "-    .repartition" not in proposal["diff"]
    with duckdb.connect(str(directory / "events.duckdb")) as con:
        con.execute("update tasks set shuffle_read_bytes = 199 where stage_id = 58")
    assert "diff" not in propose()


@pytest.mark.parametrize("ref", [PREF, SREF])
def test_execution_ranking_and_selected_multifile_patch(env, monkeypatch, ref):
    import io
    import tarfile
    from unittest.mock import Mock
    from emrscope.auth import CallerIdentity

    sha, repo = "a" * 40, "app-producer"
    main = "module/src/main/scala/example/Main.scala"
    helper = "module/src/main/java/example/Read.java"
    sources = {main: 'def main(args: Array[String]) = {\n  Read.count()\n  Read.save()\n}\n',
               helper: 'void save() {\n  data.count();\n  data.write();\n}\n\n\nString password = "privatevalue";\n'}

    def archive(args, **kwargs):
        assert args[-1].endswith(f"/{repo}/tarball/{sha}")
        with tarfile.open(fileobj=kwargs["stdout"], mode="w:gz") as tar:
            for path, text in {**sources, "src/test/scala/Test.scala": "excludedtest"}.items():
                item = tarfile.TarInfo("repo/" + path)
                item.size = len(text.encode())
                tar.addfile(item, io.BytesIO(text.encode()))

    monkeypatch.setattr(api.optimise.subprocess, "run", archive)
    monkeypatch.setattr(api.TemporaryAccess, "session", lambda *_: object())
    monkeypatch.setattr(api, "verify", lambda _: CallerIdentity("123456789012", "mock"))
    monkeypatch.setattr(api, "_github", lambda *a, **kw: [[{"name": "main", "commit": {"sha": sha}}]])
    monkeypatch.setattr(api, "_tree_files", lambda *_: {api.Path(path).name: [{"path": path, "mode": "100644"}]
                                                       for path in sources})
    monkeypatch.setattr(api, "_blob_text", lambda _, item: sources[item["path"]])
    stages = [{"stage_id": i, "job_id": i, "name": "save at Main.scala:3", "tasks": 10, "duration_ms": 123}
              for i in (1, 2)]
    path = save_result(make_result(ref), env["root"] / ref.key)
    report = json.loads(path.read_text())
    report.update(deep=True, summaries={"health": {"tasks": 20}, "stages": stages,
                                        "jobs": [{"job_id": 2, "duration_ms": 130, "stage_ids": [2]}]})
    path.write_text(json.dumps(report))
    options = [{"title": f"Remove action {i}", "evidence": "123 ms in save", "impact": "avoid scan",
                "risk": "audit", "confidence": "medium", "stage_ids": [i], "paths": [p]}
               for i, p in enumerate(sources, 1)]
    edits = [{"path": main, "before": "  Read.count()", "after": ""},
             {"path": helper, "before": "  data.count();", "after": ""}]
    invalid = [{**options[0], "title": "Unknown stage", "stage_ids": [1, 999]},
               {**options[1], "title": "Unknown file", "paths": [helper, "Read.java"]}]
    respond = Mock(return_value={"usage": [], "answer": json.dumps({"diagnosis": "Repeated actions",
                                                                   "recommendations": invalid + options})})
    monkeypatch.setattr(api, "inference", respond)
    client = env["client"]
    connection = client.post("/api/connect", json=dict(aws_access_key_id="test", aws_secret_access_key="dummy",
                                                      aws_session_token="fake")).json()["connection"]
    url = f"/api/results/{ref.key}/experiments"
    headers = {"X-EMRScope-Connection": connection, "X-EMRScope-Experiment": "confirm-source"}
    body = {"scope": "execution", "analysed_at": report["analysed_at"],
            "source": {"repo": repo, "sha": sha, "name": "main", "commit_source": "branch"}}
    assert client.post(url, headers=headers, json=body).status_code == 400
    headers["X-EMRScope-Experiment"] = "confirm-execution"
    ranking = client.post(url, headers=headers, json=body).json()
    assert ranking["recommendations"] == options and "diff" not in ranking
    assert "999" in ranking["ranking_warning"] and "Unknown file" in ranking["ranking_warning"]
    assert respond.call_args.args[0]["ranking_targets"] == {"stage_ids": [1, 2], "paths": sorted(sources)}
    context = respond.call_args.args[0]["workload"]
    assert context["repeated_sites"][0]["jobs"] == 2 and context["coverage"]["shared_files"] == 2
    assert context["longest_jobs"][0]["slowest_stages"] == [2]
    assert "privatevalue" not in json.dumps(context) and "excludedtest" not in json.dumps(context)
    assert not client.get(url, headers=headers).json()["records"]
    body.update(analysis_id=ranking["analysis_id"], selected=[0])
    assert client.post(url, headers=headers, json={**body, "model": "changed"}).status_code == 409
    assert client.post(url, headers=headers, json={**body, "selected": [2]}).status_code == 400
    respond.assert_called_once()
    patch = {"diagnosis": "extra scans", "rationale": "avoid repeated actions", "risk": "audit counts"}
    respond.return_value = {"usage": [], "answer": json.dumps({**patch, "edits": edits})}
    assert client.post(url, headers=headers, json=body).status_code == 422
    body.update(selected=[0, 1])
    response = client.post(url, headers=headers, json=body)
    assert response.status_code == 200, response.text
    proposal = response.json()
    assert respond.call_args.args[0]["selected_opportunities"] == options
    assert proposal["stage_ids"] == [1, 2] and proposal["diff"].count("--- a/") == 2
    [record] = client.get(url, headers=headers).json()["records"]
    assert record["recommendations"] == options and record["scope"] == "execution"
    assert "privatevalue" not in json.dumps(record) and record["digest"] == proposal["digest"]
    respond.return_value = {"usage": [], "answer": json.dumps({"diagnosis": "No match", "recommendations": invalid})}
    response = client.post(url, headers=headers, json={k: v for k, v in body.items() if k not in ("analysis_id", "selected")})
    assert response.status_code == 422 and "999" in response.text and "specific stage" in response.text


def test_proposal_abstention_and_review_boundaries():
    assert not api.optimise.parse_edit('{"diagnosis":"insufficient evidence"}').path
    file = "src/main/scala/example/Test.scala"
    frames = [{"path": file, "code": "df.count()", "start_line": 1, "end_line": 1}]
    edit = api.optimise.Edit(path=file, before="df.count()", after="", diagnosis="extra count",
                             rationale="unneeded", risk="counts")
    with pytest.raises(ValueError, match="not unique"):
        api.optimise.reviewed_change(edit, frames, "df.count()\ndf.count()\n", "base")
    with pytest.raises(ValueError, match="outside"):
        api.optimise.reviewed_change(edit, frames, "other()\ndf.count()\n", "base")
    with pytest.raises(ValueError, match="outside"):
        api.optimise.reviewed_change(edit, [{**frames[0], "code": "***"}], "df.count()\n", "base")
    with pytest.raises(ValueError, match="branch moved"):
        api.optimise.publish({"repo": "app-merger", "branch": "main", "base": "old", "digest": "test"}, {},
                             lambda *a, **kw: {"object": {"sha": "new"}})


def test_replay_requires_direct_synchronous_classifier_submit():
    from emrscope.api.experiment import _submission
    from emrscope.config import load_config

    envs = load_config().environments_for("900000000001", "us-west-2")

    jar = "s3://qa-usw2-app-resources-s3/code/spark/app-classifier.jar"
    with pytest.raises(ValueError, match="direct spark-submit"):
        _submission(["bash", "-c", "spark-submit", "--class", "example.Main", jar], envs)
    for extra in (["other.jar"], ["--conf", "spark.yarn.submit.waitAppCompletion=false"]):
        with pytest.raises(ValueError, match="Spark"):
            _submission(["spark-submit", "--class", "com.example.classifier.Main", *extra, jar,
                         "--env", "qa-usw2"], envs)


def test_live_maven_output_reports_only_recognized_milestones():
    import sys

    messages = []
    script = """
import sys
print('[INFO] Downloading from private: https://example.com/private')
print('[INFO] --- scala-maven-plugin:4.9.2:compile (default) @ private ---')
print('[ERROR] arbitrary private text', file=sys.stderr)
print('Tests run: 3, Failures: 1, Errors: 0, Skipped: 0 - in private')
sys.exit(1)
"""
    with pytest.raises(ValueError, match="exited with code 1"):
        api.optimise._maven([sys.executable, "-c", script], messages.append)
    assert "Compiling sources" in messages and any("Failures: 1" in line for line in messages)
    assert "private" not in str(messages)


@pytest.mark.parametrize("local", [True, False])
def test_experiment_build_and_draft_use_selected_branch(tmp_path, monkeypatch, local):
    import io
    import tarfile
    import zipfile
    from types import SimpleNamespace

    path = "src/main/scala/example/Test.scala"
    code = "df.count()\ndf.save()\n"
    edit = api.optimise.Edit(path=path, before="df.count()", after="", diagnosis="extra count",
                             rationale="unneeded", risk="counts")
    frames = [{"path": path, "code": code, "start_line": 1, "end_line": 2}]
    second = "module/src/main/java/example/Read.java"
    other = "data.count();\ndata.save();\n"
    remove = api.optimise.Replacement(path=second, before="data.count();", after="")
    frames.append({"path": second, "code": other, "start_line": 1, "end_line": 2})
    files = {path: code, second: other}
    with pytest.raises(ValueError, match="overlap"):
        api.optimise.reviewed_changes([edit, remove, remove], frames, files, "target")
    change = api.optimise.reviewed_changes([edit, remove], frames, files, "target")
    change = api.optimise.bind_change(change, "app-merger", "release/3.0.0")
    assert api.optimise.restore_change(change, files) == change
    with pytest.raises(ValueError, match="reviewed change"):
        api.optimise.restore_change({**change, "digest": "changed"}, files)
    posted = {}

    def command(args, **kw):
        if args[:3] == ["docker", "image", "inspect"]:
            return
        if args[0] in ("docker", "mvn"):
            if local:
                assert args == ["mvn", "-B", "clean", "verify"]
                work = kw["cwd"]
            else:
                assert "--network=none" in args and args[-3:] == ["-o", "clean", "verify"]
                work = api.Path(args[args.index("-v") + 1].removesuffix(":/project"))
            assert (work / path).read_text() == "df.save()\n"
            assert (work / second).read_text() == "data.save();\n"
            reports = work / "target/surefire-reports"
            reports.mkdir(parents=True)
            (reports / "TEST-suite.xml").write_text("<testsuite><testcase/></testsuite>")
            with zipfile.ZipFile(work / "target/app.jar", "w") as jar:
                jar.writestr("example/Main.class", b"class")
        elif "POST" in args:
            endpoint = args[args.index("POST") + 1].split("app-merger/")[1]
            posted[endpoint] = json.loads(kw["input"])
            return SimpleNamespace(stdout=json.dumps({"sha": endpoint, "html_url": "https://github.com/test"}))
        else:
            assert args[-1].endswith("/app-merger/tarball/target")
            with tarfile.open(fileobj=kw["stdout"], mode="w:gz") as archive:
                for name, text in files.items():
                    item = tarfile.TarInfo("repo/" + name)
                    item.size = len(text)
                    archive.addfile(item, io.BytesIO(text.encode()))

    monkeypatch.setattr(api.optimise.subprocess, "run", command)
    monkeypatch.setattr(api.optimise, "_maven", lambda args, progress, **kw: command(args, **kw))
    messages = []
    checksum = api.optimise.build(change, tmp_path / "candidate.jar", "example.Main", local=local,
                                  progress=messages.append)
    assert "SHA-256" in messages[-1]
    base = {"sha": "target", "commit": {"tree": {"sha": "base-tree"}}}
    api.optimise.publish(change, {"stage": 1, "baseline_s": 2, "candidate_s": 1, "status": "completed",
                                  "baseline_cost": 2, "candidate_cost": 1, "checksum": checksum},
                         lambda repo, path, **kw: {"commits/target": base,
                            "git/ref/heads/release/3.0.0": {"object": {"sha": "target"}}}.get(path))
    assert posted["git/commits"]["parents"] == ["target"]
    assert {f["path"]: f["content"] for f in posted["git/trees"]["tree"]} == {
        path: "df.save()\n", second: "data.save();\n"}
    assert posted["pulls"]["draft"] and posted["pulls"]["base"] == "release/3.0.0"
    assert posted["pulls"]["head"].startswith("feature/emrscope-")
    assert "Equivalent outputs: not verified" in posted["pulls"]["body"]
    assert "$2 (reviewer)" in posted["pulls"]["body"]
    assert checksum in posted["pulls"]["body"]


def test_runs_marks_analysed(env):
    save_result(make_result(PREF), env["root"] / PREF.key)
    r = env["client"].get("/api/runs", params={"profile": "app", "since": "2d"})
    assert r.status_code == 200
    runs = r.json()
    assert [x["ref"] for x in runs] == ["00app/00run", "j-ABC/s-XYZ"]  # newest first
    analysed = runs[1]
    assert analysed["analysed"] is True and analysed["run_key"] == PREF.key
    assert analysed["counts"] == {"critical": 1, "warning": 2, "info": 0}
    assert analysed["platform"] == "provisioned" and analysed["name"] == "producer"
    assert analysed["started_at"] == T0.isoformat()
    assert runs[0]["analysed"] is False and runs[0]["counts"] is None
    assert env["sessions"] == [("app", None)]
    since, _ = env[Platform.SERVERLESS].listed[0]
    assert timedelta(days=2) - timedelta(minutes=1) < datetime.now(timezone.utc) - since \
        < timedelta(days=2) + timedelta(minutes=1)


@pytest.fixture
def discovery(env, monkeypatch):
    class Clock:
        @staticmethod
        def now(tz):
            return env["now"]

    env["now"] = T0 + timedelta(days=1)
    env["identity"] = CallerIdentity("111", "role")
    monkeypatch.setattr(api, "datetime", Clock)
    monkeypatch.setattr(api, "verify", lambda session: env["identity"])
    return env


@pytest.mark.parametrize("since,hours", [("1h", 1), ("1d", 24), ("49h", 49), ("7d", 168)])
def test_windowed_runs_are_contiguous_and_on_demand(discovery, since, hours):
    client = discovery["client"]
    params = {"window": True, "since": since}
    before = discovery["now"]
    remaining = hours
    while remaining:
        response = client.get("/api/runs", params=params)
        after = before - timedelta(hours=min(24, remaining))
        for platform in Platform:
            assert discovery[platform].windows == [(after, before)]
            discovery[platform].windows.clear()
        if hours == remaining and hours >= 24:
            assert [r["ref"] for r in response.json()] == [str(SREF), str(PREF)]
        else:
            assert response.json() == []
        discovery["now"] += timedelta(hours=2)
        before = after
        remaining -= min(24, remaining)
        if remaining:
            params["older"] = response.headers["X-EMRScope-Older"]
        else:
            assert api.OLDER_HEADER not in response.headers


def test_older_creations_include_newer_starts_before_snapshot(discovery):
    from emrscope.collect.provisioned import ProvisionedCollector
    from emrscope.collect.serverless import ServerlessCollector
    from tests.helpers.fakeaws import FakeClient, ListingEmr

    created = T0 - timedelta(hours=6)
    started = T0 + timedelta(hours=2)
    steps = [{"Id": "s-late", "Status": {"Timeline": {"StartDateTime": started}}}]
    emr = ListingEmr(steps={"j-old": [{"Steps": steps}]})
    jobs = FakeClient({
        "list_applications": [{"applications": [{"id": "app"}]}],
        "list_job_runs": [{"jobRuns": [
            {"id": "late", "createdAt": created, "startedAt": started},
            {"id": "future", "createdAt": created, "startedAt": discovery["now"]}]}],
    })
    discovery[Platform.PROVISIONED] = ProvisionedCollector(None, clients={"emr": emr})
    discovery[Platform.SERVERLESS] = ServerlessCollector(None, clients={"emr-serverless": jobs})
    client = discovery["client"]
    url = "/api/runs?window=true&since=7d"
    first = client.get(url)
    assert first.json() == []
    emr.created = [{"Id": "j-old", "Status": {"State": "TERMINATED"}}]
    discovery["now"] += timedelta(hours=1)
    second = client.get(url + "&older=" + first.headers[api.OLDER_HEADER])
    assert [r["ref"] for r in second.json()] == ["app/late", "j-old/s-late"]


def test_snapshot_replays_discovery_not_saved_flags_and_refreshes(discovery):
    client = discovery["client"]
    p = discovery[Platform.PROVISIONED]
    p.runs[0].cluster_name = "shared"
    params = {"window": True, "since": "2d"}
    first = client.get("/api/runs", params=params)
    cursor = first.headers[api.OLDER_HEADER]
    assert first.json()[1]["cluster_name"] == "shared"
    assert not first.json()[1]["analysed"]
    save_result(make_result(PREF), discovery["root"] / PREF.key)
    p.runs.clear()
    cached = client.get("/api/runs", params=params)
    assert cached.json()[1]["analysed"] and cached.headers[api.OLDER_HEADER] == cursor
    assert len(p.listed) == 1
    for _ in range(2):
        older = client.get("/api/runs", params=dict(params, older=cursor, refresh=True))
        assert older.json() == [] and api.OLDER_HEADER not in older.headers
    assert len(p.listed) == 2
    fresh = client.get("/api/runs", params=dict(params, refresh=True))
    assert fresh.headers[api.OLDER_HEADER] != cursor
    assert [r["ref"] for r in fresh.json()] == [str(SREF)] and len(p.listed) == 3


def test_snapshot_and_cursor_scope(discovery):
    client = discovery["client"]
    params = dict(window=True, profile="app", region="us-east-1", since="7d")
    cursor = client.get("/api/runs", params=params).headers[api.OLDER_HEADER]
    discovery[Platform.PROVISIONED].runs.clear()
    discovery[Platform.SERVERLESS].runs.clear()
    for changes in (dict(profile="other"), dict(region="us-west-2"), dict(name="job"),
                    dict(platform="serverless"), dict(since="30d"), {}):
        if not changes:
            discovery["identity"] = CallerIdentity("222", "role")
        changed = {**params, **changes}
        assert client.get("/api/runs", params=dict(changed, older=cursor)).status_code == 400
        assert client.get("/api/runs", params=changed).json() == []
    for bad in (dict(window=False, older=cursor), dict(window=True, older="bad")):
        assert client.get("/api/runs", params=bad).status_code == 400


def test_same_account_connections_never_share_snapshots(discovery, monkeypatch):
    monkeypatch.setattr(api.TemporaryAccess, "session", lambda self, region: object())
    client = discovery["client"]
    fields = dict(aws_access_key_id="test", aws_secret_access_key="dummy", aws_session_token="fake")
    a, b = [{"X-EMRScope-Connection": client.post("/api/connect", json=fields).json()["connection"]}
            for _ in range(2)]
    url = "/api/runs?window=true"
    cursor = client.get(url, headers=a).headers[api.OLDER_HEADER]
    assert client.get(url + "&older=" + cursor, headers=b).status_code == 400
    discovery[Platform.PROVISIONED].runs.clear()
    assert len(client.get(url, headers=b).json()) == 1
    assert len(client.get(url, headers=a).json()) == 2
    client.delete("/api/connect", headers=a)
    assert client.get(url, headers=a).status_code == 401


def test_window_expiry_rejects_old_cursor_and_restarts(discovery, monkeypatch):
    from types import SimpleNamespace

    client = discovery["client"]
    url = "/api/runs?window=true"
    cursor = client.get(url).headers[api.OLDER_HEADER]
    monkeypatch.setattr(api, "time", SimpleNamespace(monotonic=lambda: time.monotonic() + 601))
    assert client.get(url + "&older=" + cursor).status_code == 400
    assert client.get(url).headers[api.OLDER_HEADER] != cursor
    assert len(discovery[Platform.PROVISIONED].listed) == 2


def test_window_retries_partial_failure_and_preserves_fatal_errors(discovery):
    client = discovery["client"]
    s = discovery[Platform.SERVERLESS]
    s.fail = client_error("InternalServerError")
    url = "/api/runs?window=true"
    partial = client.get(url)
    assert [r["ref"] for r in partial.json()] == [str(PREF)]
    assert "serverless" in partial.headers[api.WARNINGS_HEADER]
    s.fail = None
    recovered = client.get(url)
    assert len(recovered.json()) == 2 and api.WARNINGS_HEADER not in recovered.headers
    assert len(discovery[Platform.PROVISIONED].listed) == 1
    older = url + "&older=" + partial.headers[api.OLDER_HEADER]
    s.fail = client_error("ThrottlingException")
    assert client.get(older).status_code == 429
    s.fail = client_error("ExpiredToken")
    assert client.get(older).status_code == 401


def test_diagnosis_only_sends_selected_evidence_on_request(env, monkeypatch):
    sent = []
    report = {"run": {"name": "private", "state": "FAILED"}, "findings": [
        {"rule_id": "F001", "evidence": {"pattern_id": "JAVA_OOM", "count": 2,
                                         "first_line": "private", "source": "private"}}]}
    monkeypatch.setattr(api, "load_result", lambda *_: report)
    monkeypatch.setattr(api, "inference", lambda summary, **kw: sent.append(summary) or
                        {"answer": "Check heap", "usage": [{"model": "test-model"}]})
    url = f"/api/results/{PREF.key}/diagnosis"
    headers = {"X-EMRScope-AI": "confirm"}
    assert env["client"].post(url).status_code == 400
    preview = env["client"].get(f"/api/results/{PREF.key}/evidence").json()
    assert not sent
    assert env["client"].post(url, headers=headers).json() == {
        "diagnosis": "Check heap", "usage": [{"model": "test-model"}], "evidence": preview}
    report["findings"] = []
    assert env["client"].post(url, headers=headers).status_code == 422
    assert sent == [{"state": "FAILED", "complete_event_log": False,
                     "signals": [{"signal": "Java out of memory", "count": 2}]}]
    report["run"]["details"] = {"driver_streams": {
        "controller": {"last_exit_code": 137, "message": "private",
                       "stack_excerpts": ["ERROR example"],
                       "last_exception_chain": ["PrivateException", "IOException"]}}}
    assert env["client"].post(url, headers=headers).status_code == 200
    assert sent[-1]["driver_logs"] == {
        "controller": {"last_exit_code": 137, "last_exception_chain": ["other", "IOException"]}}
    assert "stack_excerpts" not in sent[-1]
    assert env["client"].post(url, headers={"X-EMRScope-AI": "confirm-traces"}).status_code == 200
    assert sent[-1]["stack_excerpts"] == {"driver.controller": ["ERROR example"]}


def test_reduced_copilot_preserves_driver_limit_without_log_text():
    signals = [{"rule_id": "C006", "evidence": {"default_parallelism": 4}}] * 31
    signals.append({"rule_id": "F001", "evidence": {
        "pattern_id": "MAX_RESULT_SIZE", "first_line": (
            "private: Total size of serialized results of 201 tasks (2.1 GiB) is bigger than "
            "spark.driver.maxResultSize (2.0 GiB) private")}})
    summary = api.evidence({"run": {"state": "FAILED"}, "findings": signals})
    first = summary["signals"][0]
    assert first["contributing_tasks"] == 201
    assert first["serialized_results"] == "2.1 GiB" and first["observed_driver_limit"] == "2.0 GiB"
    assert summary["signals"][1]["default_parallelism"] == 4
    assert summary["omitted_findings"] == 2 and "private" not in str(summary)


def test_copilot_local_evidence(env, monkeypatch):
    sent = []
    monkeypatch.setattr(api, "inference", lambda payload, **kw: sent.append(payload) or {"answer": "ok", "usage": []})
    old = make_result(RunRef(Platform.PROVISIONED, "j-ABC", "s-OLD"))
    old.run.started_at = T0
    old.run.ended_at = T0 + timedelta(seconds=50)
    save_result(old, env["root"] / old.run.ref.key)
    result = make_result(PREF)
    result.deep = True
    result.run.started_at = T0 + timedelta(days=1)
    result.run.ended_at = result.run.started_at + timedelta(seconds=80)
    result.effective_conf = {"spark.executor.memory": "2g", "spark.app.name": "private"}
    directory = env["root"] / PREF.key
    save_result(result, directory)
    src = (EventLogBuilder().stage(0, [TaskSpec(launch_ms=0, duration_ms=42)])
           .sql(1, [("SortMergeJoin", "private")], 0, 50).end(60).write(directory / "eventlog"))
    load_event_log(discover_event_log_files(src), directory / "events.duckdb")
    response = env["client"].post(f"/api/results/{PREF.key}/diagnosis",
                                  headers={"X-EMRScope-AI": "confirm"})
    assert response.status_code == 200
    assert sent[0]["prior_median_elapsed_s"] == 50
    assert sent[0]["spark_settings"] == {"executor.memory_mb": 2048}
    assert sent[0]["initial_sql_operators"] == {"SortMergeJoin": 1}
    assert sent[0]["top_stage_attempts"][0]["tasks"] == 1
    assert "private" not in str(sent)


def test_execution_chat_prioritises_requested_stage_and_checks_consent(env, monkeypatch):
    sent = []
    monkeypatch.setattr(api, "inference", lambda payload, **kw: sent.append(payload) or {"answer": "ok", "usage": []})
    result = make_result(PREF)
    result.deep = True
    directory = env["root"] / PREF.key
    saved = json.loads(save_result(result, directory).read_text())
    log = EventLogBuilder().executor("1", 4, 0)
    for i in range(24):
        log.stage(i, [TaskSpec(duration_ms=500)])
    log.stage(42, [TaskSpec(duration_ms=15)], name="private")
    src = log.end(600).write(directory / "eventlog")
    load_event_log(discover_event_log_files(src), directory / "events.duckdb")
    url = f"/api/results/{PREF.key}/chat"
    headers = {"X-EMRScope-AI": "confirm"}
    body = {"analysed_at": saved["analysed_at"], "question": "How can I fix it?",
            "history": [{"question": "Why stage #42?", "answer": "Check skew", "traces": False}]}
    client = env["client"]
    preview = client.post(url + "?preview=true", json=body).json()
    assert preview["stage_attempt_count"] == 25
    assert preview["top_stage_attempts"][0]["stage_id"] == 42
    assert preview["stage_task_samples"][0]["run_ms"] == 15
    assert preview["executor_sample"][0]["tasks"] == 25
    assert "private" not in str(preview)
    assert client.post(url, json=body).status_code == 400
    assert client.post(url, json=dict(body, traces=True), headers=headers).status_code == 400
    assert client.post(url, json=dict(body, analysed_at="old"), headers=headers).status_code == 409
    assert client.post(url, json=dict(body, question=" "), headers=headers).status_code == 400
    assert not sent
    assert client.post(url, json=body, headers=headers).status_code == 200
    assert sent == [preview]


def test_chat_source_uses_pinned_blob_and_only_shares_operation_hints(env, monkeypatch):
    result = make_result(PREF)
    result.deep = True
    result.summaries = {"stages": [{"stage_id": 0, "attempt": 0, "name": "save at Private.scala:6",
                                    "shuffle_read_bytes": 123, "shuffle_write_bytes": 456}]}
    directory = env["root"] / PREF.key
    saved = json.loads(save_result(result, directory).read_text())
    log = EventLogBuilder().stage(0, [TaskSpec(shuffle_read_bytes=123, shuffle_write_bytes=456)])
    log.sql(7, [("Exchange", "private"), ("SortMergeJoin", "private")], 0, 800)
    log.sql(8, [("Window", "private")], 0, 800)
    for ev in log.events():
        if ev["Event"] == "SparkListenerStageSubmitted":
            ev["Properties"]["spark.sql.execution.id"] = "7"
    src = log.end(800).write(directory / "eventlog")
    load_event_log(discover_event_log_files(src), directory / "events.duckdb")
    code = (b'\n// private.repartition(12)\nval note = "df.groupBy()"\n'
            b'val df = private.join(other, "key")\n  .distinct()\ndf.write.save()\ndf.orderBy("key")\n')
    commit, blob = "a" * 40, "b" * 40
    item = {"type": "blob", "path": "src/Private.scala", "size": len(code), "sha": blob}
    paths, sent = [], []

    def github(repo, path):
        paths.append(path)
        return {f"git/trees/{commit}?recursive=1": {"tree": [item], "truncated": False},
                f"git/blobs/{blob}": {"sha": blob, "encoding": "base64",
                                      "content": base64.encodebytes(code).decode()}}[path]

    monkeypatch.setattr(api, "_github", github)
    monkeypatch.setattr(api, "inference", lambda payload, **kw: sent.append(payload) or {"answer": "ok", "usage": []})
    body = {"analysed_at": saved["analysed_at"], "question": "Which line caused this shuffle?",
            "source": {"repo": "app-private", "sha": commit, "stage_id": 0}}
    url, client = f"/api/results/{PREF.key}/chat", env["client"]
    assert client.post(url, json=body, headers={"X-EMRScope-AI": "confirm"}).status_code == 400
    assert not paths
    preview = client.post(url + "?preview=true", json=body).json()
    assert not sent
    assert preview["stage_source"]["nearby_candidates"] == [
        {"line": 4, "operation": "join"}, {"line": 5, "operation": "distinct"}]
    assert preview["stage_source"]["call_site_line"] == 6
    assert preview["stage_sql_executions"] == [{"stage_id": 0, "attempt_id": 0, "execution_id": 7,
                                               "initial_execution_operators": ["Exchange", "SortMergeJoin"]}]
    assert preview["top_stage_attempts"][0]["shuffle_write_bytes"] == 456
    # Task 20: under source consent the pinned commit and the enclosing code are shared;
    # nothing else in the evidence carries the private names.
    assert preview["stage_source"]["commit_sha"] == commit
    assert preview["stage_source"]["frames"][0]["code"] == code.decode().removesuffix("\n")
    rest = {k: v for k, v in preview.items() if k != "stage_source"}
    assert "private" not in str(rest).lower() and commit not in str(rest)
    headers = {"X-EMRScope-AI": "confirm-source"}
    assert client.post(url, json=body, headers=headers).status_code == 200
    assert sent == [preview]
    assert client.post(url, json=dict(body, question="Stage #1?"), headers=headers).status_code == 422
    item["size"] = 1024 ** 2
    assert client.post(url, json=body, headers=headers).status_code == 422
    assert paths[-1].startswith("git/trees/") and len(sent) == 1


def test_chat_reduced_serverless_only_sends_measured_resource_usage(env, monkeypatch):
    result = make_result(SREF)
    result.run.details = {"billed": {"vCPUHour": 0.2, "account": "private"},
                          "total": {"memoryGBHour": 0, "storageGBHour": None}}
    result.findings = []
    saved = json.loads(save_result(result, env["root"] / SREF.key).read_text())
    monkeypatch.setattr(api, "inference", lambda payload, **kw: {"answer": "ok", "usage": []})
    response = env["client"].post(f"/api/results/{SREF.key}/chat",
                                  headers={"X-EMRScope-AI": "confirm"},
                                  json={"question": "Cost?", "analysed_at": saved["analysed_at"]})
    assert response.status_code == 200
    payload = response.json()["evidence"]
    assert payload["serverless_billed"] == {"vCPUHour": 0.2}
    assert payload["serverless_total"] == {"memoryGBHour": 0}


def test_source_links_pin_branch_and_skip_ambiguous_sites(env, monkeypatch):
    sha = "a" * 40
    pages = [[{"name": "main", "commit": {"sha": "b" * 40}}],
             [{"name": "release/qa", "commit": {"sha": sha}}]]
    tree = {"truncated": False, "tree": [
        {"type": "blob", "path": p} for p in
        ("src/main scala/Classifier.scala", "a/Shared.java", "b/Shared.java")]}
    commands = []

    def github(command, **kwargs):
        commands.append(command)
        return api.subprocess.CompletedProcess(command, 0, json.dumps(pages if "--paginate" in command else tree))

    monkeypatch.setattr(api.subprocess, "run", github)
    report = {"summaries": {"stages": [
        {"stage_id": 0, "name": "collect at Classifier.scala:42"},
        {"stage_id": 1, "name": "save at Shared.java:18"},
        {"stage_id": 2, "name": "count at SparkContext.scala:999"}]}}
    monkeypatch.setattr(api, "load_result", lambda *_: report)
    client = env["client"]
    assert client.get("/api/source/bad+repo/branches").status_code == 400
    assert not commands
    branches = client.get("/api/source/app-classifier/branches").json()
    assert branches[1] == {"name": "release/qa", "sha": sha}
    url = f"/api/results/{PREF.key}/source/app-classifier/"
    assert client.get(url + "main").status_code == 400
    assert client.get(url + sha).json() == {
        "0": f"https://github.com/example-org/app-classifier/blob/{sha}/src/main%20scala/Classifier.scala#L42"}
    assert commands[-1][-1].endswith(f"/git/trees/{sha}?recursive=1")
    tree["truncated"] = True
    assert client.get(url + sha).status_code == 502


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
    r = c.post("/api/analyze", json={"ref": "j-ABC/s-XYZ", "profile": "app",
                                     "region": "eu-west-1", "refresh": False})
    assert r.status_code == 200
    job = wait_job(c, r.json()["job_id"])
    assert job["status"] == "done", job
    assert job["run_key"] == PREF.key and job["error"] is None and job["hint"] is None
    assert any("Describing" in p for p in job["progress"])
    assert env["sessions"] == [("app", "eu-west-1")]
    detail = c.get(f"/api/results/{job['run_key']}")
    assert detail.status_code == 200
    assert detail.json()["result"]["run"]["name"] == "producer"
    assert (env["root"] / PREF.key / "result.json").is_file()


def test_duplicate_analyze_returns_same_job(env, monkeypatch):
    release = threading.Event()
    calls = []

    def slow(ref, collector, config, cache_dir, refresh=False, progress=lambda s: None,
             cancel=None):
        calls.append(ref)
        progress("working")
        release.wait(10)
        save_result(make_result(ref), cache_dir)

    monkeypatch.setattr(api, "run_analysis", slow)
    c = env["client"]
    body = {"ref": "j-ABC/s-XYZ", "profile": "app"}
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
    r = c.get("/api/runs", params={"profile": "app", "platform": "provisioned"})
    assert r.status_code == 401
    assert r.json()["hint"] == "aws sso login --profile app"
    assert r.json()["kind"] == "expired" and "expired" in r.json()["error"]
    r = c.get("/api/runs", params={"platform": "provisioned"})
    assert r.status_code == 401 and r.json()["hint"] == "aws sso login"
    # inside a job: status error with the same hint and kind
    job_id = c.post("/api/analyze", json={"ref": "j-ABC/s-XYZ", "profile": "app"}).json()["job_id"]
    job = wait_job(c, job_id)
    assert job["status"] == "error" and job["hint"] == "aws sso login --profile app"
    assert job["kind"] == "expired"
    assert "expired" in job["error"] and job["run_key"] is None


def test_access_denied_is_403_not_login(env):
    env[Platform.PROVISIONED].fail = client_error("AccessDeniedException", "ListClusters")
    c = env["client"]
    r = c.get("/api/runs", params={"profile": "app", "platform": "provisioned"})
    assert r.status_code == 403
    assert r.json()["kind"] == "denied" and r.json()["hint"] == "emrscope iam-policy"
    assert "ListClusters" in r.json()["error"]
    job_id = c.post("/api/analyze", json={"ref": "j-ABC/s-XYZ", "profile": "app"}).json()["job_id"]
    job = wait_job(c, job_id)
    assert job["status"] == "error" and job["kind"] == "denied"
    assert job["hint"] == "emrscope iam-policy"


@pytest.mark.parametrize("kind,profile,status,hint", [
    ("no_credentials", None, 401, "aws configure sso"),
    ("profile_missing", "app", 401, "aws configure sso --profile app"),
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
    ({"profile": "app"}, "ref"),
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
        "profiles": ["app", "other"], "default_region": "eu-central-1"}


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
    c = TestClient(api.create_app(env["root"], web_dir=web), base_url=BASE,
                   headers=API_HEADERS)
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


# ---- final-review fixes --------------------------------------------------------
@pytest.mark.parametrize("method,path", [
    ("GET", "/api/runs"), ("GET", "/api/profiles"), ("GET", "/api/results"),
    ("POST", "/api/analyze"), ("POST", f"/api/results/{PREF.key}/diagnosis"),
    ("POST", "/api/connect"), ("GET", "/api/jobs/x"), ("GET", "/api/nope"), ("GET", "/api"),
])
def test_api_requires_the_emrscope_header(env, method, path):
    # A foreign page (<img src=...>, a simple form) cannot add a custom header, so it can
    # no longer make the dashboard list AWS runs with the user's credentials.
    c = TestClient(api.create_app(env["root"], web_dir=env["root"] / "noweb"), base_url=BASE)
    for headers in ({}, {"X-Emrscope": "0"}):
        r = c.request(method, path, headers=headers)
        assert r.status_code == 403, (path, headers)
        assert "X-Emrscope" in r.json()["error"] and r.json()["kind"] is None
    assert env[Platform.PROVISIONED].listed == [] and env["sessions"] == []


def test_header_gate_leaves_the_spa_and_host_check_alone(env, tmp_path):
    c = TestClient(api.create_app(env["root"], web_dir=tmp_path / "noweb"), base_url=BASE)
    assert c.get("/").status_code == 200  # the SPA itself needs no header
    assert c.get("/api/results", headers={"Host": "evil.example.com"}).status_code == 400
    assert c.get("/api/results", headers=API_HEADERS).status_code == 200


def test_one_platform_failing_does_not_hide_the_other(env):
    env[Platform.SERVERLESS].fail = client_error("InternalServerError", "ListApplications")
    r = env["client"].get("/api/runs")
    assert r.status_code == 200
    assert [x["ref"] for x in r.json()] == [str(PREF)]
    warnings = json.loads(r.headers["X-Emrscope-Warnings"])
    assert len(warnings) == 1 and warnings[0].startswith("serverless runs unavailable: ")
    assert "ListApplications" in warnings[0]
    ok = env["client"].get("/api/runs", params={"platform": "provisioned"})
    assert "X-Emrscope-Warnings" not in ok.headers


def test_all_platforms_failing_is_still_an_error(env):
    env[Platform.SERVERLESS].fail = client_error("InternalServerError", "ListApplications")
    env[Platform.PROVISIONED].fail = client_error("InternalServerError", "ListClusters")
    assert env["client"].get("/api/runs").status_code == 502


def test_auth_failure_on_one_platform_fails_the_listing(env):
    env[Platform.SERVERLESS].fail = client_error("ExpiredToken", "ListApplications")
    r = env["client"].get("/api/runs", params={"profile": "app"})
    assert r.status_code == 401 and r.json()["kind"] == "expired"


def test_shutdown_cancels_a_running_analysis(env, monkeypatch):
    started, finished = threading.Event(), threading.Event()
    seen = {}

    def blocking(ref, collector, config, cache_dir, refresh=False, progress=lambda s: None,
                 cancel=None):
        started.set()
        seen["cancelled"] = cancel.wait(10)
        finished.set()
        raise Cancelled("analysis cancelled")

    monkeypatch.setattr(api, "run_analysis", blocking)
    app = api.create_app(env["root"], web_dir=env["root"] / "noweb")
    with TestClient(app, base_url=BASE, headers=API_HEADERS) as c:  # runs the lifespan
        c.post("/api/analyze", json={"ref": str(PREF)})
        assert started.wait(5)
        t0 = time.monotonic()
    assert finished.wait(5) and seen["cancelled"] is True
    assert time.monotonic() - t0 < 5


def test_cancelled_job_reports_shutdown(env, monkeypatch):
    def cancelled(*a, **kw):
        raise Cancelled("x")

    monkeypatch.setattr(api, "run_analysis", cancelled)
    c = env["client"]
    job = wait_job(c, c.post("/api/analyze", json={"ref": str(PREF)}).json()["job_id"])
    assert job["status"] == "error" and "shutting down" in job["error"]


# ---- source-aware diagnosis (task 20) -------------------------------------------
def test_deployed_route_peels_annotated_tag_and_404s(env, monkeypatch):
    report = {"run": {"name": "Classifier", "tags": {"app_version": "2.5.0"}},
              "event_log": {"app_name": "DataClassified-2.5.0"}}
    monkeypatch.setattr(api, "load_result", lambda *_: report)
    real_github = api._github
    tag, commit = "c" * 40, "d" * 40
    refs = {"git/ref/tags/v2.5.0": {"ref": "refs/tags/v2.5.0",
                                     "object": {"sha": tag, "type": "tag"}},
            f"git/tags/{tag}": {"sha": tag, "object": {"sha": commit, "type": "commit"}},
            "git/ref/tags/2.4.0": {"object": {"sha": commit, "type": "commit"}}}
    calls = []

    def github(repo, path, **kwargs):
        calls.append(path)
        if path in refs:
            return refs[path]
        if kwargs.get("missing_ok"):
            return None
        raise api.ApiError(502, "unexpected")

    monkeypatch.setattr(api, "_github", github)
    client = env["client"]
    url = f"/api/results/{PREF.key}/source/app-classifier/deployed"
    assert client.get(url).json() == {"version": "2.5.0", "version_source": "app_version",
                                      "tag": "v2.5.0", "sha": commit}
    assert calls == ["git/ref/tags/v2.5.0", f"git/tags/{tag}"]
    # A lightweight tag without the v prefix, versioned by the Spark app name.
    report["run"]["tags"] = {}
    report["event_log"]["app_name"] = "DataClassified-2.4.0"
    assert client.get(url).json() == {"version": "2.4.0", "version_source": "app_name",
                                      "tag": "2.4.0", "sha": commit}
    report["event_log"]["app_name"] = "DataClassified-2.6.0"
    response = client.get(url)
    assert response.status_code == 404
    assert response.json()["error"] == "No tag v2.6.0 in app-classifier"
    report["event_log"], report["run"]["name"] = None, "Classifier"
    assert client.get(url).status_code == 404

    # The real wrapper: a gh 404 is "missing", any other failure stays an error.
    def run(command, **kwargs):
        raise api.subprocess.CalledProcessError(1, command, output=b'{"status":"404"}',
                                                stderr=b"gh: Not Found (HTTP 404)")

    monkeypatch.setattr(api.subprocess, "run", run)
    assert real_github("app-classifier", "git/ref/tags/v1.0.0", missing_ok=True) is None
    with pytest.raises(api.ApiError):
        real_github("app-classifier", "git/ref/tags/v1.0.0")


STACK_241 = """\
org.apache.spark.sql.DataFrameWriter.save(DataFrameWriter.scala:244)
com.example.classifier.logic.IOOperations$.sinkDF(IOOperations.scala:21)
com.example.classifier.logic.ClassifyData$.$anonfun$processGenericData$13(ClassifyData.scala:307)
scala.runtime.java8.JFunction0$mcV$sp.apply(JFunction0$mcV$sp.java:23)
scala.util.Try$.apply(Try.scala:213)
com.example.classifier.logic.ClassifyData$.$anonfun$processGenericData$12(ClassifyData.scala:307)
scala.collection.immutable.List.foreach(List.scala:431)
com.example.classifier.logic.ClassifyData$.processGenericData(ClassifyData.scala:299)
com.example.classifier.Main$.performEntityProcessing(Main.scala:149)
com.example.classifier.Main$.main(Main.scala:77)
com.example.classifier.Main.main(Main.scala)
java.base/jdk.internal.reflect.NativeMethodAccessorImpl.invoke0(Native Method)
org.apache.spark.deploy.SparkSubmit.doSubmit(SparkSubmit.scala:92)"""

IO_CODE = ("package com.example.classifier.logic\nobject IOOperations {\n" + "  // pad\n" * 15
           + "  def sinkDF(df: DataFrame, path: String): Unit = {\n"
           + '    val password = "hunter2"\n    df.write.mode("overwrite")\n'
           + "      .save(path)\n  }\n}\n")
CLASSIFY_CODE = ("object ClassifyData {\n" + "  // pad\n" * 288
                 + "  def processGenericData(spark: SparkSession): Unit = {\n"
                 + "    val a = 1\n" * 8 + "    entities.foreach { e =>\n"
                 + "      val b = 2\n" * 7 + "      Try(IOOperations.sinkDF(df.join(x, \"k\"), e))\n"
                 + "    }\n  }\n}\n")


def _source_run(env, monkeypatch):
    """A saved deep result for stage 241 with its call stack, SQL paths and a fake GitHub."""
    from emrscope.api.source import app_frames

    result = make_result(PREF)
    result.deep = True
    result.run.tags = {"app_version": "2.5.0"}
    result.summaries = {"stages": [{
        "stage_id": 241, "attempt": 0, "name": "save at IOOperations.scala:21",
        "app_frames": app_frames(STACK_241), "shuffle_read_bytes": 0, "shuffle_write_bytes": 0}]}
    directory = env["root"] / PREF.key
    saved = json.loads(save_result(result, directory).read_text())
    log = EventLogBuilder().stage(241, [TaskSpec()], name="save at IOOperations.scala:21",
                                  details=STACK_241, sql_id=3)
    log.sql(3, [("Execute InsertIntoHadoopFsRelationCommand",
                 "Execute InsertIntoHadoopFsRelationCommand s3://out/batch, false, JSON, "
                 "[path=s3://out/batch/], Overwrite"),
                ("Scan json ", "FileScan json [a#1] Location: InMemoryFileIndex(1 paths)[s3://in/fhir]")],
            0, 800)
    load_event_log(discover_event_log_files(log.end(800).write(directory / "eventlog")),
                   directory / "events.duckdb")
    commit, tag = "a" * 40, "e" * 40
    blobs = {"1" * 40: IO_CODE, "2" * 40: CLASSIFY_CODE, "3" * 40: "x", "4" * 40: "y"}
    tree = {"truncated": False, "tree": [
        {"type": "blob", "path": p, "size": len(blobs[s].encode()), "sha": s} for p, s in (
            ("src/main/scala/IOOperations.scala", "1" * 40),
            ("src/main/scala/ClassifyData.scala", "2" * 40),
            ("a/Main.scala", "3" * 40), ("b/Main.scala", "4" * 40))]}
    paths = []

    def github(repo, path, **kwargs):
        paths.append(path)
        if path == f"git/trees/{commit}?recursive=1":
            return tree
        if path == "git/ref/tags/v2.5.0":
            return {"object": {"sha": tag, "type": "tag"}}
        if path == f"git/tags/{tag}":
            return {"object": {"sha": commit, "type": "commit"}}
        sha = path.removeprefix("git/blobs/")
        return {"sha": sha, "encoding": "base64",
                "content": base64.encodebytes(blobs[sha].encode()).decode()}

    sent = []
    monkeypatch.setattr(api, "_github", github)
    monkeypatch.setattr(api, "inference", lambda payload, **kw: sent.append(payload) or {"answer": "ok", "usage": []})
    body = {"analysed_at": saved["analysed_at"], "question": "Why is stage 241 slow?",
            "source": {"repo": "app-classifier", "sha": commit, "stage_id": 241}}
    return directory, body, paths, sent


def test_chat_source_sends_frames_code_redacted(env, monkeypatch):
    directory, body, paths, sent = _source_run(env, monkeypatch)
    before = {p.name: p.read_bytes() for p in directory.iterdir() if p.is_file()}
    url, client = f"/api/results/{PREF.key}/chat", env["client"]
    preview = client.post(url + "?preview=true", json=body).json()
    source = preview["stage_source"]
    assert (source["stage_id"], source["attempt"], source["commit_sha"]) == (241, 0, "a" * 40)
    assert source["commit_source"] == "branch" and source["deployment_verified"] is False
    assert source["call_site_line"] == 21
    io, classify, repeat = source["frames"]  # Main.scala is ambiguous in this tree
    assert (io["file"], io["path"], io["line"], io["method"]) == (
        "IOOperations.scala", "src/main/scala/IOOperations.scala", 21, "sinkDF")
    assert (io["start_line"], io["end_line"], io["truncated"]) == (18, 22, False)
    assert io["code"].startswith("  def sinkDF(") and ".save(path)" in io["code"]
    assert "hunter2" not in str(preview) and 'password = "***"' in io["code"]
    assert (classify["line"], classify["start_line"], classify["end_line"]) == (307, 290, 309)
    assert classify["nearby_candidates"] == [{"line": 307, "operation": "join"}]
    assert repeat["line"] == 299 and "code" not in repeat
    assert repeat["code_omitted"] == "shown in an earlier frame"
    assert preview["stage_io_paths"] == [{"stage_id": 241, "reads": ["s3://in/fhir"],
                                          "writes": ["s3://out/batch"], "read_prefixes": [],
                                          "write_prefixes": [], "scope": "sql_execution",
                                          "truncated": False}]
    assert "hint" not in source
    headers = {"X-EMRScope-AI": "confirm-source"}
    assert client.post(url, json=body, headers=headers).status_code == 200
    assert sent == [preview]
    # The deployed tag pin is verified against the run's version tag.
    tagged = dict(body, source=dict(body["source"], commit_source="version_tag"))
    assert client.post(url, json=tagged, headers=headers).status_code == 200
    assert sent[-1]["stage_source"]["deployment_verified"] is True
    assert sent[-1]["stage_source"]["commit_source"] == "version_tag"
    wrong = dict(body, source=dict(body["source"], commit_source="version_tag", sha="f" * 40))
    assert client.post(url, json=wrong, headers=headers).status_code == 409
    # Code is fetched per request and never saved.
    after = {p.name: p.read_bytes() for p in directory.iterdir() if p.is_file()}
    assert after == before
    assert not any(b"sinkDF(df" in data for data in after.values())


def test_chat_without_source_consent_sends_no_code(env, monkeypatch):
    directory, body, paths, sent = _source_run(env, monkeypatch)
    url, client = f"/api/results/{PREF.key}/chat", env["client"]
    assert client.post(url, json=body, headers={"X-EMRScope-AI": "confirm"}).status_code == 400
    plain = {k: v for k, v in body.items() if k != "source"}
    assert client.post(url, json=plain, headers={"X-EMRScope-AI": "confirm"}).status_code == 200
    assert not paths
    (payload,) = sent
    assert "stage_source" not in payload and '"code"' not in json.dumps(payload)
    assert "sinkDF(" not in json.dumps(payload)
    assert payload["stage_io_paths"][0]["writes"] == ["s3://out/batch"]


def test_chat_source_hints_refresh_for_a_cache_from_an_older_loader(env, monkeypatch):
    import duckdb

    directory, body, _, _ = _source_run(env, monkeypatch)
    con = duckdb.connect(str(directory / "events.duckdb"))
    try:
        con.execute("drop table stage_sql")
        con.execute("alter table stages drop column call_stack")
    finally:
        con.close()
    preview = env["client"].post(f"/api/results/{PREF.key}/chat?preview=true", json=body).json()
    hint = "Re-analyse with Refresh to see the call stack and S3 paths"
    assert preview["stage_source"]["hint"] == hint
    assert preview["stage_io_paths"][0]["hint"] == hint


def test_copilot_prompt_says_io_prefixes_are_not_real_paths():
    import inspect
    import re

    from emrscope.api import diagnosis

    text = re.sub(r'"\s+"', "", inspect.getsource(diagnosis.build_prompt))  # join adjacent literals
    assert "read_prefixes and write_prefixes" in text and "not real paths" in text


@pytest.mark.parametrize("route, reply", [
    ("branches", [[{"name": "main"}]]),  # no commit
    ("branches", [[{"name": "main", "commit": None}]]),
    ("branches", {"message": "rate limited"}),  # not pages
    ("branches", [{"name": "main"}]),  # a page that is not a list
    ("tree", {"tree": []}),  # no truncated flag
    ("tree", {"truncated": False}),  # no tree
    ("tree", {"truncated": False, "tree": [{"path": "a/B.scala"}]}),  # no type
    ("tree", ["not", "a", "tree"]),
    ("files", {"truncated": False, "tree": [{"type": "blob"}]}),  # no path
])
def test_unexpected_github_json_is_a_502(env, monkeypatch, route, reply):
    sha = "a" * 40
    monkeypatch.setattr(api.subprocess, "run", lambda command, **kw: api.subprocess.CompletedProcess(
        command, 0, json.dumps(reply).encode()))
    report = {"summaries": {"stages": [{"stage_id": 0, "name": "collect at B.scala:42"}]}}
    monkeypatch.setattr(api, "load_result", lambda *_: report)
    url = {"branches": "/api/source/app-classifier/branches",
           "tree": f"/api/results/{PREF.key}/source/app-classifier/{sha}",
           "files": f"/api/results/{PREF.key}/source/app-classifier/{sha}/files"}[route]
    response = env["client"].get(url)
    assert response.status_code == 502
    assert response.json()["error"] == "Unexpected GitHub response"


@pytest.mark.parametrize("path, reply", [
    ("git/blobs/", ["list"]),  # every blob (one odd blob only omits that frame's code)
    ("git/blobs/", {"sha": "1" * 40, "encoding": "base64", "content": 7}),
    ("git/ref/tags/v2.5.0", ["list"]),
    ("git/ref/tags/v2.5.0", {"object": "e" * 40}),
    ("git/tags/" + "e" * 40, ["list"]),
])
def test_unexpected_github_json_in_source_chat_is_a_502(env, monkeypatch, path, reply):
    _, body, _, _ = _source_run(env, monkeypatch)
    github = api._github

    def odd(repo, p, **kwargs):
        return reply if p.startswith(path) else github(repo, p, **kwargs)

    monkeypatch.setattr(api, "_github", odd)
    body = dict(body, source=dict(body["source"], commit_source="version_tag", sha="a" * 40))
    response = env["client"].post(f"/api/results/{PREF.key}/chat?preview=true", json=body)
    assert response.status_code == 502
    assert response.json()["error"] == "Unexpected GitHub response"


def test_old_gh_without_slurp_says_to_upgrade(monkeypatch):
    def run(command, **kwargs):
        raise api.subprocess.CalledProcessError(1, command,
                                                stderr=b"unknown flag: --slurp\n\nUsage: gh api")

    monkeypatch.setattr(api.subprocess, "run", run)
    with pytest.raises(api.ApiError) as raised:
        api._github("app-classifier", "branches?per_page=100", paginate=True)
    assert raised.value.status == 502
    assert raised.value.error == "Upgrade the GitHub CLI (gh 2.48+ needed)"


def test_source_reads_need_a_configured_owner(tmp_path, monkeypatch):
    (tmp_path / "home" / "config.yaml").write_text("source: {}\n")
    with pytest.raises(api.ApiError) as raised:
        api._github("app-classifier", "branches?per_page=100")
    assert raised.value.status == 400
    assert "source.owner" in raised.value.error


def test_publish_refused_unless_pull_requests_enabled(tmp_path):
    (tmp_path / "home" / "config.yaml").write_text("source:\n  owner: example-org\n")
    with pytest.raises(ValueError, match="source.pull_requests"):
        api.optimise.publish({"repo": "app-classifier", "branch": "main"}, {}, lambda *a, **k: None)


def test_settings_reports_configuration_without_account_details(env):
    body = env["client"].get("/api/settings").json()
    assert body["source_owner"] == "example-org" and body["repo_template"] == "{name}"
    assert "us-west-2" in body["regions"] and body["fixture_regions"] == ["us-west-2"]
    assert "900000000001" not in str(body) and "s3://" not in str(body)


def test_repository_search_stays_inside_the_configured_owner(env, monkeypatch):
    seen = []

    def run(command, **kwargs):
        seen.append(command)
        items = [{"name": "etl-jobs", "owner": {"login": "Example-Org"}},
                 {"name": "leak", "owner": {"login": "someone-else"}}]
        return api.subprocess.CompletedProcess(command, 0, json.dumps({"items": items}))

    monkeypatch.setattr(api.subprocess, "run", run)
    assert env["client"].get("/api/source/search", params={"q": "etl"}).json() == ["etl-jobs"]
    assert "q=etl in:name user:example-org fork:true" in seen[0]
    for query in ("etl user:other", "a b", "", "x" * 101):
        assert env["client"].get("/api/source/search", params={"q": query}).status_code == 400
    assert len(seen) == 1


@pytest.mark.parametrize("stderr, message", [
    (b"gh: Bad credentials (HTTP 401)", "gh auth login"),
    (b"gh: Resource protected by SAML (HTTP 403)", "SAML SSO"),
])
def test_github_auth_failures_say_what_to_do(monkeypatch, stderr, message):
    def run(command, **kwargs):
        raise api.subprocess.CalledProcessError(1, command, stderr=stderr)

    monkeypatch.setattr(api.subprocess, "run", run)
    with pytest.raises(api.ApiError) as raised:
        api._github("app-classifier", "branches")
    assert message in raised.value.error


@pytest.mark.parametrize("repo", [".", ".."])
def test_dot_repository_names_never_reach_github(env, monkeypatch, repo):
    monkeypatch.setattr(api.subprocess, "run", lambda *a, **kw: pytest.fail("gh must not run"))
    with pytest.raises(api.ApiError):
        api._github(repo, "branches")
