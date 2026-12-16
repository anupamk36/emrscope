import copy
import json
from pathlib import Path

import boto3
import pytest
from botocore.exceptions import ClientError
from moto import mock_aws

from emrscope.collect.base import collector_for
from emrscope.collect.serverless import ServerlessCollector
from emrscope.model import Platform, RunRef
from tests.helpers.fakeaws import FakeClient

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


def test_serverless_no_monitoring_uri_means_no_event_log():
    job = _load("serverless_get_job_run.json")
    del job["jobRun"]["configurationOverrides"]["monitoringConfiguration"]
    run = _collector(job).describe(REF)
    assert run.event_log is None and run.driver_log_uris == []


def test_loguri_without_trailing_slash():
    job = _load("serverless_get_job_run.json")
    job["jobRun"]["configurationOverrides"]["monitoringConfiguration"]["s3MonitoringConfiguration"]["logUri"] = "s3://bkt/l"
    run = _collector(job).describe(REF)
    assert run.event_log.uris[0] == "s3://bkt/l/applications/APP/jobs/RUN/sparklogs/"


def test_list_runs():
    from datetime import datetime, timezone
    emr = FakeClient({
        "list_applications": [{"applications": [{"id": "APP", "name": "Producer-app"}]}],
        "list_job_runs": [{"jobRuns": [
            {"id": "R1", "name": "Producer", "state": "SUCCESS", "createdAt": datetime(2026, 12, 1, tzinfo=timezone.utc)},
            {"id": "R2", "state": "FAILED", "createdAt": datetime(2026, 12, 2)}]}],
    })
    c = ServerlessCollector(None, clients={"emr-serverless": emr, "s3": None})
    got = c.list_runs(datetime(2026, 11, 1, tzinfo=timezone.utc), "^Producer$")
    assert [r.ref.run_id for r in got] == ["R1"]


def test_collector_for_serverless():
    assert isinstance(collector_for(Platform.SERVERLESS, boto3.Session(region_name="us-east-1")), ServerlessCollector)


@mock_aws
def test_serverless_download_event_log(tmp_path):
    s3 = boto3.client("s3", region_name="us-east-1")
    s3.create_bucket(Bucket="bkt")
    base = "emr-serverless/logs/Producer/applications/APP/jobs/RUN/sparklogs/"
    for k in ("eventlog_v2_RUN/events_1_RUN", "eventlog_v2_RUN/events_2_RUN", "eventlog_v2_RUN/events_3_RUN",
              "eventlog_v2_RUN/appstatus_RUN"):
        s3.put_object(Bucket="bkt", Key=base + k, Body=b"{}")
    out = _collector(s3=s3).download_event_log(_collector().describe(REF), tmp_path)
    assert out.is_dir() and out.name == "eventlog_v2_RUN"
    assert sorted(p.name for p in out.iterdir()) == ["events_1_RUN", "events_2_RUN", "events_3_RUN"]


@mock_aws
def test_download_event_log_empty_and_driver_logs(tmp_path):
    s3 = boto3.client("s3", region_name="us-east-1")
    s3.create_bucket(Bucket="bkt")
    c = _collector(s3=s3)
    run = c.describe(REF)
    assert c.download_event_log(run, tmp_path) is None
    s3.put_object(Bucket="bkt", Key="emr-serverless/logs/Producer/applications/APP/jobs/RUN/SPARK_DRIVER/stderr.gz", Body=b"x")
    got = c.download_driver_logs(run, tmp_path / "d")
    assert len(got) == 1 and got[0].name == "stderr.gz"


def _driver_run():
    return _collector().describe(REF)


_KEYS = [f"emr-serverless/logs/Producer/applications/APP/jobs/RUN/SPARK_DRIVER/{n}.gz" for n in ("stderr", "stdout")]


class _S3:
    """Minimal fake S3: download_file raises per-key errors or writes bytes."""

    def __init__(self, errors):
        self.errors = errors

    def download_file(self, bucket, key, dest):
        if key in self.errors:
            raise self.errors[key]
        Path(dest).write_bytes(b"x")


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
    nf = ClientError({"Error": {"Code": "404"}}, "HeadObject")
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
