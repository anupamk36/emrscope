import copy
import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

import boto3
import pytest
from botocore.exceptions import ClientError
from moto import mock_aws

from emrscope.collect.base import RunWindow, collector_for
from emrscope.collect.serverless import ServerlessCollector
from emrscope.model import Platform, RunRef
from tests.helpers.fakeaws import FakeClient
from tests.helpers.fakehttp import FakeHttp, FakeResponse, PRESIGNED_TOKEN, PRESIGNED_URL, make_zip, shs_routes

FIX = Path(__file__).parent / "fixtures" / "aws"
REF = RunRef(Platform.SERVERLESS, "APP", "RUN")


def _load(name):
    return json.loads((FIX / name).read_text())


def _collector(job=None, s3=None):
    job = job or _load("serverless_get_job_run.json")
    emr = FakeClient({"get_job_run": job, "get_application": _load("serverless_get_application.json")})
    return ServerlessCollector(None, clients={"emr-serverless": emr, "s3": s3})


def test_serverless_describe():
    run = _collector().describe(REF)
    assert run.declared_conf["spark.executor.instances"] == "1"
    assert run.details["billed"]["vCPUHour"] == 1.301
    assert run.event_log.uris[0].endswith("applications/APP/jobs/RUN/sparklogs/")
    assert run.driver_log_uris[0].endswith("jobs/RUN/SPARK_DRIVER/stderr.gz")
    assert run.started_at.tzinfo is not None
    assert run.details["auto_stop"]["idleTimeoutMinutes"] == 15


@pytest.mark.parametrize(("landing", "mount"), [
    ("/shs/", "/shs"),
    ("/", "/shs"),
    ("/shs/", ""),
    ("/proxy/spark/history/spark-RUN/jobs/", "/proxy/spark"),
])
def test_serverless_managed_only_download(tmp_path, monkeypatch, landing, mount):
    job = _load("serverless_get_job_run.json")
    del job["jobRun"]["configurationOverrides"]["monitoringConfiguration"]
    job["jobRun"].update(startedAt=datetime.now(timezone.utc), attempt=2)
    c = _collector(job)
    c._emr.responses["get_dashboard_for_job_run"] = {"url": PRESIGNED_URL}
    page = FakeResponse()
    page.url = f"https://example.invalid{landing}?token={PRESIGNED_TOKEN}"
    http = FakeHttp({
        "/shs/": page,
        f"{mount}/api/v1/applications": FakeResponse(json_data=[{"id": "spark-RUN"}]),
        f"{mount}/api/v1/applications/spark-RUN/logs": FakeResponse(body=make_zip({"spark-RUN": b"events"})),
    })
    monkeypatch.setattr("emrscope.collect.persistent_ui.requests.Session", lambda: http)
    run = c.describe(REF)
    assert run.event_log.kind == "persistent_ui" and run.driver_log_uris == []
    assert c.download_event_log(run, tmp_path).read_bytes() == b"events"
    assert c._emr.calls[-1] == ("get_dashboard_for_job_run", {
        "applicationId": "APP", "jobRunId": "RUN", "attempt": 2})
    assert http.closed and PRESIGNED_TOKEN not in str(run)


def test_serverless_does_not_retry_denied_application_list(tmp_path, monkeypatch):
    job = _load("serverless_get_job_run.json")
    del job["jobRun"]["configurationOverrides"]["monitoringConfiguration"]
    job["jobRun"]["startedAt"] = datetime.now(timezone.utc)
    c = _collector(job)
    c._emr.responses["get_dashboard_for_job_run"] = {"url": PRESIGNED_URL}
    http = FakeHttp({"/shs/": FakeResponse(), "/shs/api/v1/applications": FakeResponse(403)})
    monkeypatch.setattr("emrscope.collect.persistent_ui.requests.Session", lambda: http)
    run = c.describe(REF)
    assert c.download_event_log(run, tmp_path) is None
    assert "HTTP 403" in run.details["event_log_note"]
    assert len(http.calls) == 2


def test_managed_history_not_requested_outside_retention():
    job = _load("serverless_get_job_run.json")
    del job["jobRun"]["configurationOverrides"]["monitoringConfiguration"]
    job["jobRun"]["startedAt"] = datetime.now(timezone.utc) - timedelta(days=31)
    run = _collector(job).describe(REF)
    assert run.event_log is None and "30-day" in run.details["dashboard_unavailable"]


def test_loguri_without_trailing_slash():
    job = _load("serverless_get_job_run.json")
    job["jobRun"]["configurationOverrides"]["monitoringConfiguration"]["s3MonitoringConfiguration"]["logUri"] = "s3://bkt/l"
    run = _collector(job).describe(REF)
    assert run.event_log.uris[0] == "s3://bkt/l/applications/APP/jobs/RUN/sparklogs/"


def test_list_runs():
    emr = FakeClient({
        "list_applications": [{"applications": [{"id": "APP", "name": "Producer-app"}]}],
        "list_job_runs": [{"jobRuns": [
            {"id": "R1", "name": "Producer", "state": "SUCCESS", "createdAt": datetime(2026, 12, 1, tzinfo=timezone.utc)},
            {"id": "R2", "state": "FAILED", "createdAt": datetime(2026, 12, 2)}]}],
    })
    c = ServerlessCollector(None, clients={"emr-serverless": emr, "s3": None})
    got = c.list_runs(datetime(2026, 11, 1, tzinfo=timezone.utc), "^Producer$")
    assert [r.ref.run_id for r in got] == ["R1"]
    got = c.list_runs(datetime(2026, 11, 1, tzinfo=timezone.utc), "^Producer-app$")
    assert [(r.name, r.application_name) for r in got] == [
        ("Producer", "Producer-app"), ("Producer-app", "Producer-app")]


def test_window_bounds_jobs_and_reuses_applications():
    now = datetime(2026, 12, 3, tzinfo=timezone.utc)
    day = timedelta(days=1)
    emr = FakeClient({
        "list_applications": [{"applications": [{"id": "APP", "name": "etl"}]}],
        "list_job_runs": [{"jobRuns": [{"id": str(i), "createdAt": now - i * day}]}
                          for i in range(3)],
    })
    collector = ServerlessCollector(None, clients={"emr-serverless": emr})
    window = RunWindow(now)
    for i in (1, 2):
        runs = collector.list_runs(now - i * day, "etl", window=window)
        assert [r.ref.run_id for r in runs] == [str(i)]
        assert emr.calls[-1] == ("list_job_runs", {"applicationId": "APP",
            "createdAtAfter": now - i * day, "createdAtBefore": window.before})
        window.before -= day
    assert len(emr.calls) == 3


def test_collector_for_serverless():
    assert isinstance(collector_for(Platform.SERVERLESS, boto3.Session(region_name="us-east-1")), ServerlessCollector)


@mock_aws
def test_serverless_locates_legacy_run_in_shared_region():
    job = _load("serverless_get_job_run.json")
    del job["jobRun"]["configurationOverrides"]["monitoringConfiguration"]
    job["jobRun"]["arn"] = "arn:aws:emr-serverless:us-west-2:923082245323:/applications/APP/jobruns/RUN"
    s3 = boto3.client("s3", region_name="us-east-1")
    bucket = "dsqa-usw2-vnv-astack-dca-logs-s3"
    s3.create_bucket(Bucket=bucket)
    prefix = "emr-serverless/Producer/"
    s3.put_object(Bucket=bucket, Key=prefix + "applications/APP/jobs/RUN/SPARK_DRIVER/stderr.gz",
                  Body=b"x")
    run = _collector(job, s3).describe(REF)
    assert run.log_uri == f"s3://{bucket}/{prefix}"


@pytest.mark.parametrize("subdir", ["", "attempts/1/"])
@mock_aws
def test_serverless_download_event_log(tmp_path, subdir):
    s3 = boto3.client("s3", region_name="us-east-1")
    s3.create_bucket(Bucket="bkt")
    base = f"emr-serverless/logs/Producer/applications/APP/jobs/RUN/{subdir}sparklogs/"
    for k in ("eventlog_v2_RUN/events_1_RUN", "eventlog_v2_RUN/events_2_RUN", "eventlog_v2_RUN/events_3_RUN",
              "eventlog_v2_RUN/appstatus_RUN"):
        s3.put_object(Bucket="bkt", Key=base + k, Body=b"{}")
    job = _load("serverless_get_job_run.json")
    job["jobRun"]["attempt"] = 1
    c = _collector(job, s3)
    run = c.describe(REF)
    out = c.download_event_log(run, tmp_path)
    assert run.event_log.uris == [f"s3://bkt/{base}"]
    assert out.is_dir() and out.name == "eventlog_v2_RUN"
    assert sorted(p.name for p in out.iterdir()) == ["events_1_RUN", "events_2_RUN", "events_3_RUN"]


@mock_aws
def test_download_event_log_empty_and_driver_logs(tmp_path, monkeypatch):
    s3 = boto3.client("s3", region_name="us-east-1")
    s3.create_bucket(Bucket="bkt")
    job = _load("serverless_get_job_run.json")
    job["jobRun"]["startedAt"] = datetime.now(timezone.utc)
    c = _collector(job, s3)
    c._emr.responses["get_dashboard_for_job_run"] = {"url": PRESIGNED_URL}
    http = FakeHttp(shs_routes("RUN", b"", listed=["one", "two"]))
    monkeypatch.setattr("emrscope.collect.persistent_ui.requests.Session", lambda: http)
    run = c.describe(REF)
    assert c.download_event_log(run, tmp_path) is None
    assert "no unambiguous Spark application" in run.details["event_log_note"]
    assert PRESIGNED_TOKEN not in str(run)
    s3.put_object(Bucket="bkt", Key="emr-serverless/logs/Producer/applications/APP/jobs/RUN/SPARK_DRIVER/stderr.gz", Body=b"x")
    got = c.download_driver_logs(run, tmp_path / "d")
    assert len(got) == 1 and got[0].name == "stderr.gz"


def _driver_run():
    return _collector().describe(REF)


_KEYS = [f"emr-serverless/logs/Producer/applications/APP/jobs/RUN/SPARK_DRIVER/{n}.gz" for n in ("stderr", "stdout")]


class _S3:
    """Minimal fake S3: get_object raises per-key errors or returns one byte."""

    def __init__(self, errors):
        self.errors = errors

    def get_object(self, Bucket, Key):
        if Key in self.errors:
            raise self.errors[Key]
        import io
        return {"Body": io.BytesIO(b"x"), "ContentLength": 1}


def test_expired_token_names_profile(tmp_path):
    from types import SimpleNamespace

    from emrscope.auth import AuthError

    err = ClientError({"Error": {"Code": "ExpiredToken"}}, "GetObject")
    emr = FakeClient({"get_job_run": _load("serverless_get_job_run.json"),
                      "get_application": _load("serverless_get_application.json")})
    c = ServerlessCollector(SimpleNamespace(profile_name="dca"),
                            clients={"emr-serverless": emr, "s3": _S3(dict.fromkeys(_KEYS, err))})
    with pytest.raises(AuthError) as e:
        c.download_driver_logs(c.describe(REF), tmp_path)
    assert "aws sso login --profile dca" in str(e.value)


def test_driver_log_404_skips_one(tmp_path):
    nf = ClientError({"Error": {"Code": "NoSuchKey"}}, "GetObject")
    c = _collector(s3=_S3({"emr-serverless/logs/Producer/applications/APP/jobs/RUN/SPARK_DRIVER/stderr.gz": nf}))
    got = c.download_driver_logs(c.describe(REF), tmp_path)
    assert [p.name for p in got] == ["stdout.gz"]


def _collector_with(job, app):
    emr = FakeClient({"get_job_run": job, "get_application": app})
    return ServerlessCollector(None, clients={"emr-serverless": emr, "s3": None})


def _mp(enabled):
    return {"managedPersistenceMonitoringConfiguration": {"enabled": enabled}}


def test_managed_persistence_from_job_run():
    job, app = _load("serverless_get_job_run.json"), _load("serverless_get_application.json")
    job["jobRun"]["configurationOverrides"]["monitoringConfiguration"].update(_mp(False))
    app["application"]["monitoringConfiguration"] = _mp(True)
    assert _collector_with(job, app).describe(REF).details["managed_persistence"] is False


def test_managed_persistence_from_application_only():
    job, app = _load("serverless_get_job_run.json"), _load("serverless_get_application.json")
    app["application"]["monitoringConfiguration"] = _mp(False)
    assert _collector_with(job, app).describe(REF).details["managed_persistence"] is False


def test_managed_persistence_absent_is_none():
    run = _collector().describe(REF)
    assert run.details["managed_persistence"] is None


def test_log_uri_from_application_only():
    job, app = _load("serverless_get_job_run.json"), _load("serverless_get_application.json")
    del job["jobRun"]["configurationOverrides"]["monitoringConfiguration"]
    app["application"]["monitoringConfiguration"] = {
        "s3MonitoringConfiguration": {"logUri": "s3://appbkt/logs"}}
    run = _collector_with(job, app).describe(REF)
    assert run.log_uri == "s3://appbkt/logs/"
    assert run.event_log.uris == ["s3://appbkt/logs/applications/APP/jobs/RUN/sparklogs/"]
    assert run.driver_log_uris[0] == "s3://appbkt/logs/applications/APP/jobs/RUN/SPARK_DRIVER/stderr.gz"


def test_job_run_log_uri_wins_over_application():
    job, app = _load("serverless_get_job_run.json"), _load("serverless_get_application.json")
    app["application"]["monitoringConfiguration"] = {
        "s3MonitoringConfiguration": {"logUri": "s3://appbkt/logs/"}}
    assert _collector_with(job, app).describe(REF).log_uri == "s3://bkt/emr-serverless/logs/Producer/"


def test_serverless_event_log_keys_cannot_escape_dest(tmp_path, caplog):
    from tests.helpers.fakeaws import FakeS3

    base = "emr-serverless/logs/Producer/applications/APP/jobs/RUN/sparklogs/"
    s3 = FakeS3({base + "eventlog_v2_RUN/events_1_RUN": b"{}",
                 base + "../../../../../../../../events_evil": b"x",       # '..' segments
                 base + "/events_abs": b"x",                               # prefix//x
                 base + "eventlog_v2_RUN//events_2_RUN": b"x"})            # empty segment
    dest = tmp_path / "cache" / "eventlog"
    with caplog.at_level("WARNING"):
        out = _collector(s3=s3).download_event_log(_collector().describe(REF), dest)
    assert out == dest / "eventlog_v2_RUN"
    files = sorted(p.relative_to(tmp_path).as_posix() for p in tmp_path.rglob("*") if p.is_file())
    assert files == ["cache/eventlog/eventlog_v2_RUN/events_1_RUN"]
    assert caplog.text.count("Skipping S3 key") == 3
    assert not Path("/events_abs").exists()


def test_serverless_event_log_expired_get_is_auth_error(tmp_path):
    from emrscope.auth import AuthError
    from tests.helpers.fakeaws import FakeS3

    key = "emr-serverless/logs/Producer/applications/APP/jobs/RUN/sparklogs/eventlog_v2_RUN/events_1_RUN"
    err = ClientError({"Error": {"Code": "ExpiredToken"},
                       "ResponseMetadata": {"HTTPStatusCode": 400}}, "GetObject")
    c = _collector(s3=FakeS3({key: b"x"}, errors={key: err}))
    with pytest.raises(AuthError):
        c.download_event_log(c.describe(REF), tmp_path)
