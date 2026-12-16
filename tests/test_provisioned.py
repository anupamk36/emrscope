import gzip
import json
from datetime import datetime, timezone
from pathlib import Path

import boto3
import pytest
from botocore.exceptions import ClientError
from moto import mock_aws

import emrscope.collect.provisioned as prov
from emrscope.collect.base import collector_for
from emrscope.collect.provisioned import ProvisionedCollector
from emrscope.model import Platform, RunRef
from tests.helpers.fakeaws import FakeClient

FIX = Path(__file__).parent / "fixtures" / "aws"
REF = RunRef(Platform.PROVISIONED, "j-TEST", "s-TEST")


def _load(name):
    return json.loads((FIX / name).read_text())


def _collector(s3=None, cluster=None, cw=None, scaling=None, profile=None):
    emr = FakeClient({
        "get_managed_scaling_policy": {} if scaling is None else scaling,
        "describe_cluster": cluster or _load("emr_describe_cluster.json"),
        "list_steps": _load("emr_list_steps.json"),
    })
    class _S:
        profile_name = profile
    return ProvisionedCollector(_S() if profile else None, clients={"emr": emr, "s3": s3, "cloudwatch": cw})


def _s3_with_stderr(body: bytes | None, extra_keys=()):
    s3 = boto3.client("s3", region_name="us-east-1")
    s3.create_bucket(Bucket="bkt")
    if body is not None:
        s3.put_object(Bucket="bkt", Key="emr/logs/DataClassifierRwd/j-TEST/steps/s-TEST/stderr.gz",
                      Body=gzip.compress(body))
    for k in extra_keys:
        s3.put_object(Bucket="bkt", Key=k, Body=b"x")
    return s3


def test_describe_merges_conf_and_tags():
    with mock_aws():
        run = _collector(_s3_with_stderr(None)).describe(REF)
    assert run.release_label == "emr-7.13.0"
    assert run.declared_conf["spark.executor.memory"] == "20g"
    assert run.declared_conf["spark.driver.maxResultSize"] == "2g"
    assert run.tags["ris_dp_component"] == "DataClassifier"
    assert run.state == "FAILED" and run.state_reason == "Exit code 1"
    assert run.started_at.tzinfo is not None
    assert run.log_uri == "s3://bkt/emr/logs/DataClassifierRwd/"
    assert run.driver_log_uris == [
        "s3://bkt/emr/logs/DataClassifierRwd/j-TEST/steps/s-TEST/stderr.gz",
        "s3://bkt/emr/logs/DataClassifierRwd/j-TEST/steps/s-TEST/stdout.gz"]
    d = run.details
    assert d["instance_collection"] == "INSTANCE_GROUP"
    assert d["instance_groups"][1]["instance_type"] == "r8g.xlarge"
    assert d["instance_groups"][1]["market"] == "ON_DEMAND"
    assert d["managed_scaling"] is False
    assert d["step_concurrency"] == 1
    assert d["normalized_instance_hours"] == 16
    assert d["cluster_ended_at"].tzinfo is not None


def test_yarn_app_id_from_step_stderr():
    with mock_aws():
        s3 = _s3_with_stderr(b"INFO Client: Submitted application application_1797386019755_0001\n")
        run = _collector(s3).describe(REF)
    assert run.yarn_app_id == "application_1797386019755_0001"


def test_yarn_app_id_falls_back_to_containers_prefix():
    with mock_aws():
        s3 = _s3_with_stderr(None, ["emr/logs/DataClassifierRwd/j-TEST/containers/application_1_0002/container_1/stderr.gz"])
        run = _collector(s3).describe(REF)
    assert run.yarn_app_id == "application_1_0002"


def test_yarn_app_id_none_when_nothing_found():
    with mock_aws():
        run = _collector(_s3_with_stderr(None)).describe(REF)
    assert run.yarn_app_id is None


def test_no_s3_eventlog_dir_and_no_persistent_ui_means_none(monkeypatch):
    monkeypatch.setattr(prov, "PERSISTENT_UI_ENABLED", False)
    with mock_aws():
        run = _collector(_s3_with_stderr(b"application_1_0001")).describe(REF)
    assert run.event_log is None


def test_persistent_ui_source_when_enabled(monkeypatch, tmp_path):
    monkeypatch.setattr(prov, "PERSISTENT_UI_ENABLED", True)
    cluster = _load("emr_describe_cluster.json")
    now = datetime.now(timezone.utc).isoformat()
    cluster["Cluster"]["Status"]["Timeline"]["EndDateTime"] = now
    with mock_aws():
        c = _collector(_s3_with_stderr(b"application_1_0001"), cluster=cluster)
        run = c.describe(REF)
    assert run.event_log.kind == "persistent_ui"
    assert run.event_log.uris == ["arn:aws:elasticmapreduce:eu-west-1:111122223333:cluster/j-TEST"]
    assert run.event_log.app_id == "application_1_0001"
    with pytest.raises(NotImplementedError, match="pending spike"):
        c.download_event_log(run, tmp_path)


def test_persistent_ui_skipped_when_cluster_old(monkeypatch):
    monkeypatch.setattr(prov, "PERSISTENT_UI_ENABLED", True)
    with mock_aws():  # fixture cluster ended 2026-12-10; make "now" far later
        monkeypatch.setattr(prov, "_now", lambda: datetime(2027, 3, 1, tzinfo=timezone.utc))
        run = _collector(_s3_with_stderr(b"application_1_0001")).describe(REF)
    assert run.event_log is None


def test_s3_eventlog_dir_located():
    cluster = _load("emr_describe_cluster.json")
    cluster["Cluster"]["Configurations"][0]["Properties"]["spark.eventLog.dir"] = "s3://bkt/sparklogs"
    with mock_aws():
        run = _collector(_s3_with_stderr(b"application_1_0001"), cluster=cluster).describe(REF)
    assert run.event_log.kind == "s3"
    assert run.event_log.uris == ["s3://bkt/sparklogs/application_1_0001"]


def test_download_event_log_single_object_and_rolling(tmp_path):
    cluster = _load("emr_describe_cluster.json")
    cluster["Cluster"]["Configurations"][0]["Properties"]["spark.eventLog.dir"] = "s3://bkt/sparklogs"
    with mock_aws():
        s3 = _s3_with_stderr(b"application_1_0001", ["sparklogs/application_1_0001"])
        c = _collector(s3, cluster=cluster)
        run = c.describe(REF)
        p = c.download_event_log(run, tmp_path / "a")
        assert p.name == "application_1_0001" and p.read_bytes() == b"x"
    with mock_aws():
        s3 = _s3_with_stderr(b"application_1_0001", [
            "sparklogs/eventlog_v2_application_1_0001/events_1_application_1_0001",
            "sparklogs/eventlog_v2_application_1_0001/appstatus_application_1_0001"])
        c = _collector(s3, cluster=cluster)
        run = c.describe(REF)
        p = c.download_event_log(run, tmp_path / "b")
        assert p.name == "eventlog_v2_application_1_0001" and p.is_dir()
        assert (p / "events_1_application_1_0001").exists()
    with mock_aws():
        c = _collector(_s3_with_stderr(b"application_1_0001"), cluster=cluster)
        assert c.download_event_log(c.describe(REF), tmp_path / "c") is None


def test_download_driver_logs(tmp_path):
    with mock_aws():
        c = _collector(_s3_with_stderr(b"application_1_0001"))
        paths = c.download_driver_logs(c.describe(REF), tmp_path)
    assert [p.name for p in paths] == ["stderr.gz"]


def test_metrics_returns_series():
    cw = FakeClient({"get_metric_data": {"MetricDataResults": [
        {"Id": "pending", "Timestamps": [datetime(2026, 12, 10, 8, 20, tzinfo=timezone.utc), datetime(2026, 12, 10, 8, 15, tzinfo=timezone.utc)], "Values": [3.0, 1.0]},
        {"Id": "mem", "Timestamps": [], "Values": []}]}})
    with mock_aws():
        c = _collector(_s3_with_stderr(None), cw=cw)
        run = c.describe(REF)
    out = c.metrics(run)
    assert out == {"ContainerPending": [1.0, 3.0], "YARNMemoryAvailablePercentage": []}
    kw = cw.calls[0][1]
    assert kw["StartTime"] == datetime(2026, 12, 10, 8, 7, tzinfo=timezone.utc)
    assert kw["EndTime"] == datetime(2026, 12, 10, 9, 25, tzinfo=timezone.utc)


def test_metrics_access_denied_returns_empty(caplog):
    err = ClientError({"Error": {"Code": "AccessDenied", "Message": "no"}}, "GetMetricData")
    cw = FakeClient({"get_metric_data": err})
    with mock_aws():
        c = _collector(_s3_with_stderr(None), cw=cw)
        run = c.describe(REF)
    with caplog.at_level("WARNING"):
        assert c.metrics(run) == {}
    assert "AccessDenied" in caplog.text or "denied" in caplog.text.lower()


def test_list_runs_one_summary_per_step():
    emr = FakeClient({
        "list_clusters": [{"Clusters": [
            {"Id": "j-TEST", "Name": "DataClassifierRwd"},
            {"Id": "j-OTHER", "Name": "Unrelated"}]}],
        "list_steps": _load("emr_list_steps.json") | {},
    })
    emr.responses["list_steps"] = [_load("emr_list_steps.json")]
    c = ProvisionedCollector(None, clients={"emr": emr, "s3": None, "cloudwatch": None})
    runs = c.list_runs(datetime(2026, 12, 1, tzinfo=timezone.utc), "Classifier")
    assert [str(r.ref) for r in runs] == ["j-TEST/s-TEST"]
    assert runs[0].state == "FAILED" and runs[0].name == "DataClassifierRwd"
    assert emr.calls[0][1]["CreatedAfter"] == datetime(2026, 12, 1, tzinfo=timezone.utc)


def test_collector_for_provisioned():
    class S:
        profile_name = None

        def client(self, name):
            return FakeClient({})
    assert isinstance(collector_for(Platform.PROVISIONED, S()), ProvisionedCollector)


def test_managed_scaling_true():
    pol = {"ManagedScalingPolicy": {"ComputeLimits": {"UnitType": "Instances", "MinimumCapacityUnits": 1, "MaximumCapacityUnits": 4}}}
    with mock_aws():
        run = _collector(_s3_with_stderr(None), scaling=pol).describe(REF)
    assert run.details["managed_scaling"] is True


def test_managed_scaling_access_denied_is_unknown(caplog):
    err = ClientError({"Error": {"Code": "AccessDeniedException", "Message": "no"}}, "GetManagedScalingPolicy")
    with mock_aws(), caplog.at_level("WARNING"):
        run = _collector(_s3_with_stderr(None), scaling=err).describe(REF)
    assert run.details["managed_scaling"] is None
    assert "managed scaling unknown" in caplog.text


@pytest.mark.parametrize("op", ["get_object", "list_objects_v2"])
def test_expired_token_on_s3_raises_autherror(op):
    from emrscope.auth import AuthError

    def expired(op_name):
        return ClientError({"Error": {"Code": "ExpiredToken", "Message": "x"}}, op_name)

    class Pag:
        def paginate(self, **k):
            raise expired("ListObjectsV2")

    class BoomS3:
        def get_object(self, **k):
            if op == "get_object":
                raise expired("GetObject")
            raise ClientError({"Error": {"Code": "NoSuchKey", "Message": "x"}}, "GetObject")

        def get_paginator(self, name):
            return Pag()

    c = _collector(BoomS3(), profile="dca")
    with pytest.raises(AuthError, match="dca"):
        c.describe(REF)


def test_eventlog_dir_s3_without_app_id_notes(caplog):
    cluster = _load("emr_describe_cluster.json")
    cluster["Cluster"]["Configurations"][0]["Properties"]["spark.eventLog.dir"] = "s3a://bkt/sparklogs"
    with mock_aws(), caplog.at_level("WARNING"):
        run = _collector(_s3_with_stderr(None), cluster=cluster).describe(REF)
    assert run.event_log is None
    assert "could not be determined" in run.details["event_log_note"]
    assert "could not be determined" in caplog.text


def test_eventlog_dir_scheme_normalised():
    cluster = _load("emr_describe_cluster.json")
    cluster["Cluster"]["Configurations"][0]["Properties"]["spark.eventLog.dir"] = "s3a://bkt/sparklogs"
    with mock_aws():
        run = _collector(_s3_with_stderr(b"application_1_0001"), cluster=cluster).describe(REF)
    assert run.event_log.uris == ["s3://bkt/sparklogs/application_1_0001"]
