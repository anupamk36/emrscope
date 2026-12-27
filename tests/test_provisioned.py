import gzip
import json
from datetime import datetime, timezone
from pathlib import Path

import boto3
import pytest
from botocore.exceptions import ClientError
from moto import mock_aws

import emrscope.collect.provisioned as prov
from emrscope.collect.base import RunWindow, collector_for
from emrscope.collect.provisioned import ProvisionedCollector
from emrscope.model import Platform, RunRef
from tests.helpers.fakeaws import FakeClient, FakeS3, ListingEmr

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
        s3.put_object(Bucket="bkt", Key="emr/logs/ClassifierBatch/j-TEST/steps/s-TEST/stderr.gz",
                      Body=gzip.compress(body))
    for k in extra_keys:
        s3.put_object(Bucket="bkt", Key=k, Body=b"x")
    return s3


@mock_aws
def test_find_step_archive_and_exact_spark_copy(monkeypatch):
    # Without an S3 copy the run would fall back to the persistent UI; this test is about S3.
    monkeypatch.setattr(prov, "PERSISTENT_UI_ENABLED", False)
    cluster = _load("emr_describe_cluster.json")
    cluster["Cluster"].pop("LogUri")
    cluster["Cluster"]["ClusterArn"] = "arn:aws:elasticmapreduce:eu-central-1:900000000001:cluster/j-TEST"
    bucket = "qa-euc1-int-app-data-s3"
    s3 = boto3.client("s3", region_name="us-east-1")
    s3.create_bucket(Bucket=bucket)
    s3.put_object(Bucket=bucket, Key="emr/logs/ClassifierBatch/j-TEST/steps/s-TEST/stderr.gz",
                  Body=gzip.compress(b"Submitted application_1_0001"))
    s3.put_object(Bucket=bucket, Key="emr/sparklogs/application_1_00012", Body=b"x")
    collector = _collector(s3, cluster=cluster)
    run = collector.describe(REF)
    assert run.log_uri == f"s3://{bucket}/emr/logs/ClassifierBatch/"
    assert run.event_log is None
    s3.put_object(Bucket=bucket, Key="emr/sparklogs/application_1_0001", Body=b"x")
    assert collector.describe(REF).event_log.uris == [f"s3://{bucket}/emr/sparklogs/application_1_0001"]


def test_describe_merges_conf_and_tags():
    with mock_aws():
        run = _collector(_s3_with_stderr(None)).describe(REF)
    assert run.release_label == "emr-7.13.0"
    assert run.declared_conf["spark.executor.memory"] == "20g"
    assert run.declared_conf["spark.driver.maxResultSize"] == "2g"
    assert run.tags["app_component"] == "Classifier"
    assert run.state == "FAILED" and run.state_reason == "Exit code 1"
    assert run.started_at.tzinfo is not None
    assert run.log_uri == "s3://bkt/emr/logs/ClassifierBatch/"
    assert run.driver_log_uris == [
        "s3://bkt/emr/logs/ClassifierBatch/j-TEST/steps/s-TEST/stderr.gz",
        "s3://bkt/emr/logs/ClassifierBatch/j-TEST/steps/s-TEST/stdout.gz",
        "s3://bkt/emr/logs/ClassifierBatch/j-TEST/steps/s-TEST/controller.gz"]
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
        s3 = _s3_with_stderr(None, ["emr/logs/ClassifierBatch/j-TEST/containers/application_1_0002/container_1/stderr.gz"])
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
    seen = {}

    def fake_fetch(emr, http, arn, app, dest, **kw):
        seen.update(arn=arn, app=app, dest=dest)
        return dest / app

    monkeypatch.setattr(prov, "fetch_event_log_via_persistent_ui", fake_fetch)
    c._http_factory = lambda: type("H", (), {"close": lambda self: None})()
    assert c.download_event_log(run, tmp_path) == tmp_path / "application_1_0001"
    assert seen == {"arn": run.event_log.uris[0], "app": "application_1_0001", "dest": tmp_path}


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
    other = _load("emr_list_steps.json")
    other["Steps"][0].update(Id="s-OTHER", Name="nightly-load")
    emr = ListingEmr(
        created=[{"Id": "j-TEST", "Name": "ClassifierBatch"},
                 {"Id": "j-OTHER", "Name": "Unrelated"}],
        steps={"j-TEST": [_load("emr_list_steps.json")], "j-OTHER": [other]})
    c = ProvisionedCollector(None, clients={"emr": emr, "s3": None, "cloudwatch": None})
    runs = c.list_runs(datetime(2026, 12, 1, tzinfo=timezone.utc), "Classifier")
    assert [str(r.ref) for r in runs] == ["j-TEST/s-TEST"]
    assert runs[0].state == "FAILED" and runs[0].name == "ClassifierBatch"
    assert emr.calls[0] == ("list_clusters",
                            {"CreatedAfter": datetime(2026, 12, 1, tzinfo=timezone.utc)})


def test_collector_for_provisioned():
    class S:
        profile_name = None

        def client(self, name, config=None):
            if name == "emr":
                assert config.retries["mode"] == "adaptive"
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

    c = _collector(BoomS3(), profile="app")
    with pytest.raises(AuthError, match="app"):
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


# ---- final-review fixes --------------------------------------------------------
def _step(sid, name, created, started=None, state="COMPLETED"):
    tl = {"CreationDateTime": created.isoformat()}
    if started:
        tl["StartDateTime"] = started.isoformat()
    return {"Id": sid, "Name": name, "Status": {"State": state, "Timeline": tl}}


def _t(day, hour=0):
    return datetime(2026, 12, day, hour, tzinfo=timezone.utc)


def test_list_runs_includes_steps_on_a_long_running_shared_cluster():
    # Created in November, still WAITING: only its steps started since `since` are listed.
    steps = [_step("s-NEW", "ClassifierBatch", _t(15, 7), _t(15, 7)),
             _step("s-OLD", "ClassifierBatch", _t(10, 7), _t(10, 7))]
    emr = ListingEmr(created=[], active=[{"Id": "j-SHARED", "Name": "shared-etl"}],
                     steps={"j-SHARED": [{"Steps": steps}]})
    c = ProvisionedCollector(None, clients={"emr": emr, "s3": None, "cloudwatch": None})
    runs = c.list_runs(_t(14), "Classifier")  # matches the step name, not the cluster name
    assert [str(r.ref) for r in runs] == ["j-SHARED/s-NEW"]
    assert runs[0].name == "ClassifierBatch" and runs[0].started_at == _t(15, 7)
    assert ("list_clusters", {"ClusterStates": ["RUNNING", "WAITING"]}) in emr.calls


def test_list_runs_dedupes_clusters_and_matches_cluster_name():
    cluster = {"Id": "j-A", "Name": "Classifier-cluster"}
    emr = ListingEmr(created=[cluster], active=[cluster],
                     steps={"j-A": [{"Steps": [_step("s-1", "step", _t(15), _t(15))]}]})
    c = ProvisionedCollector(None, clients={"emr": emr, "s3": None, "cloudwatch": None})
    assert [str(r.ref) for r in c.list_runs(_t(14), "Classifier")] == ["j-A/s-1"]


def test_list_steps_stops_paging_at_steps_older_than_since():
    pages = [{"Steps": [_step("s-3", "a", _t(15), _t(15)), _step("s-2", "a", _t(13), _t(13))]},
             {"Steps": [_step("s-1", "a", _t(12), _t(12))]},
             {"Steps": [_step("s-0", "a", _t(11), _t(11))]}]
    emr = ListingEmr(active=[{"Id": "j-A", "Name": "x"}], steps={"j-A": pages})
    c = ProvisionedCollector(None, clients={"emr": emr, "s3": None, "cloudwatch": None})
    assert [r.ref.run_id for r in c.list_runs(_t(14), None)] == ["s-3"]
    assert emr.step_pages == [("j-A", 0)]  # pages 2 and 3 were never requested


def test_window_resumes_shared_steps_and_keeps_page_overflow():
    pages = [{"Steps": [_step("s-future", "x", _t(16)), _step("s-new", "x", _t(15)),
                        _step("s-middle", "x", _t(13, 12))]},
             {"Steps": [_step("s-old", "x", _t(13))]}]
    emr = ListingEmr(active=[{"Id": "j-A", "Name": "shared"}], steps={"j-A": pages})
    collector = ProvisionedCollector(None, clients={"emr": emr})
    window = RunWindow(_t(16))
    for day, expected in [(15, ["s-new"]), (14, []), (13, ["s-middle", "s-old"])]:
        runs = collector.list_runs(_t(day), "shared", window=window)
        assert [r.ref.run_id for r in runs] == expected
        assert all(r.cluster_name == "shared" and r.name == "x" for r in runs)
        assert ("list_clusters", {"CreatedAfter": _t(day), "CreatedBefore": _t(day + 1)}) in emr.calls
        window.before = _t(day)
    assert emr.step_pages == [("j-A", 0), ("j-A", 1)]
    assert ("list_steps", {"ClusterId": "j-A", "Marker": "1"}) in emr.calls
    assert sum("ClusterStates" in args for _, args in emr.calls) == 1


def _ev_run(app="application_1_0001", base="sparklogs"):
    from emrscope.model import EventLogSource, Run
    return Run(ref=REF, name="x", state="COMPLETED",
               event_log=EventLogSource("s3", [f"s3://bkt/{base}/{app}"], app))


def _prov(s3):
    return ProvisionedCollector(None, clients={"emr": FakeClient({}), "s3": s3, "cloudwatch": None})


def test_rolling_event_log_keys_cannot_escape_dest(tmp_path):
    good = "sparklogs/eventlog_v2_application_1_0001/events_1_application_1_0001"
    s3 = FakeS3({good: b"{}",
                 "sparklogs/eventlog_v2_application_1_0001/../../../../evil": b"x",
                 "sparklogs/eventlog_v2_application_1_0001//events_2_x": b"x",
                 "sparklogs/eventlog_v2_application_1_0001/appstatus_application_1_0001": b"x"})
    dest = tmp_path / "cache" / "eventlog"
    out = _prov(s3).download_event_log(_ev_run(), dest)
    assert sorted(p.relative_to(dest).as_posix() for p in dest.rglob("*") if p.is_file()) == [
        "eventlog_v2_application_1_0001/events_1_application_1_0001"]
    assert out == dest / "eventlog_v2_application_1_0001"
    assert not (tmp_path / "evil").exists() and not list(tmp_path.rglob("evil"))


@pytest.mark.parametrize("keys,expected", [
    (["application_1_0001.lz4"], "application_1_0001.lz4"),
    (["application_1_0001_1.zstd", "application_1_0001_2.zstd.inprogress"],
     "application_1_0001_2.zstd.inprogress"),  # the latest attempt wins
    (["application_1_0001_2.gz.inprogress", "application_1_0001_2.gz"],
     "application_1_0001_2.gz"),  # same attempt: the finished log wins
    (["application_1_00012", "application_1_0001.snappy"], "application_1_0001.snappy"),
    (["eventlog_v2_application_1_0001/events_1_application_1_0001",
      "eventlog_v2_application_1_0001_2/events_1_application_1_0001_2.zstd"],
     "eventlog_v2_application_1_0001_2"),
])
def test_event_log_locator_accepts_attempts_and_codecs(tmp_path, keys, expected):
    s3 = FakeS3({f"sparklogs/{k}": b"{}\n" for k in keys})
    out = _prov(s3).download_event_log(_ev_run(), tmp_path)
    assert out == tmp_path / expected and out.exists()


def test_event_log_locator_ignores_other_apps(tmp_path):
    s3 = FakeS3({"sparklogs/application_1_00012": b"x",
                 "sparklogs/eventlog_v2_application_1_00012/events_1_x": b"x"})
    assert _prov(s3).download_event_log(_ev_run(), tmp_path) is None


def test_redownload_keeps_matching_files_and_drops_stale(tmp_path):
    key = "sparklogs/eventlog_v2_application_1_0001/events_1_application_1_0001"
    s3 = FakeS3({key: b"{}\n"})
    c = _prov(s3)
    out = c.download_event_log(_ev_run(), tmp_path)
    (tmp_path / "application_1_0001_old_attempt").write_bytes(b"stale")
    assert c.download_event_log(_ev_run(), tmp_path) == out
    assert s3.gets == [key]  # size matched: not fetched again
    assert not (tmp_path / "application_1_0001_old_attempt").exists()


def test_event_log_download_reports_progress(tmp_path):
    s3 = FakeS3({f"sparklogs/eventlog_v2_application_1_0001/events_{i}_a": b"x" * 10
                 for i in (1, 2)})
    seen = []
    _prov(s3).download_event_log(_ev_run(), tmp_path, progress=seen.append)
    assert seen[-1] == "Downloading event log 2/2 (0.0 MB)" and len(seen) == 2


def test_expired_token_on_event_log_get_is_auth_error(tmp_path):
    from emrscope.auth import AuthError

    key = "sparklogs/application_1_0001"
    err = ClientError({"Error": {"Code": "ExpiredToken", "Message": "x"},
                       "ResponseMetadata": {"HTTPStatusCode": 400}}, "GetObject")
    with pytest.raises(AuthError) as e:
        _prov(FakeS3({key: b"x"}, errors={key: err})).download_event_log(_ev_run(), tmp_path)
    assert e.value.kind == "expired"


def test_expired_token_on_controller_log_is_not_swallowed(tmp_path):
    from emrscope.auth import AuthError

    with mock_aws():
        run = _collector(_s3_with_stderr(None)).describe(REF)
    keys = {u.split("bkt/", 1)[1]: b"x" for u in run.driver_log_uris}
    controller = next(k for k in keys if k.endswith("controller.gz"))
    expired = ClientError({"Error": {"Code": "ExpiredToken"}}, "GetObject")
    denied = ClientError({"Error": {"Code": "AccessDenied"}}, "GetObject")
    c = _prov(FakeS3(keys, errors={controller: denied}))
    assert len(c.download_driver_logs(run, tmp_path / "a")) == 2  # the user's degrade
    assert run.details["controller_read_error"] is True
    c = _prov(FakeS3(keys, errors={controller: expired}))
    with pytest.raises(AuthError):
        c.download_driver_logs(run, tmp_path / "b")


def test_executor_log_summary_maps_expired_token():
    from emrscope.auth import AuthError

    with mock_aws():
        run = _collector(_s3_with_stderr(b"application_1_0001")).describe(REF)

    class Expired:
        def get_paginator(self, op):
            class P:
                def paginate(self, **kw):
                    raise ClientError({"Error": {"Code": "ExpiredToken"}}, "ListObjectsV2")
            return P()

    with pytest.raises(AuthError):
        _prov(Expired()).executor_log_summary(run)


def test_no_configured_environment_means_no_fallback_locations(tmp_path, monkeypatch):
    from emrscope.collect.log_locations import _roots

    monkeypatch.setenv("EMRSCOPE_HOME", str(tmp_path / "empty"))
    monkeypatch.chdir(tmp_path)
    arn = "arn:aws:elasticmapreduce:us-west-2:900000000001:cluster/j-TEST"
    assert list(_roots(arn, False)) == [] and list(_roots(arn, True)) == []
