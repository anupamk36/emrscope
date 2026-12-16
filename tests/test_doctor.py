from datetime import datetime, timedelta, timezone

from emrscope.doctor import EVENT_LOG_FIX, Check, run_doctor
from emrscope.model import EventLogSource, Platform, Run, RunRef

NOW = datetime(2026, 12, 16, tzinfo=timezone.utc)
PROV = RunRef(Platform.PROVISIONED, "j-ABC", "s-XYZ")
SLS = RunRef(Platform.SERVERLESS, "APP", "RUN")


def by_name(checks):
    assert all(isinstance(c, Check) for c in checks)
    return {c.name: c for c in checks}


def prov(conf=None, log_uri="s3://bkt/logs/", ended=None, event_log=None):
    return Run(ref=PROV, name="n", state="COMPLETED", declared_conf=conf or {},
               log_uri=log_uri, event_log=event_log,
               details={"cluster_ended_at": ended})


def test_doctor_provisioned_without_s3_eventlog():
    c = by_name(run_doctor(prov({"spark.eventLog.dir": "hdfs:///var/log/spark/apps"}), now=NOW))
    ev = c["event logs on S3"]
    assert not ev.ok
    assert ev.fix == ("Add to spark-defaults: spark.eventLog.dir=s3://<your-log-bucket>/sparklogs/ "
                      "and spark.history.fs.logDirectory=s3://<your-log-bucket>/sparklogs/")
    assert ev.fix == EVENT_LOG_FIX
    assert c["LogUri set"].ok and c["persistent UI window"].ok


def test_doctor_provisioned_check_order_and_all_ok():
    checks = run_doctor(prov({"spark.eventLog.dir": "s3a://bkt/sparklogs/"},
                             ended=NOW - timedelta(days=3)), now=NOW)
    assert [c.name for c in checks] == ["LogUri set", "event logs on S3", "persistent UI window"]
    assert all(c.ok and c.fix is None for c in checks)


def test_doctor_event_log_source_s3_counts_as_ok():
    run = prov(event_log=EventLogSource("s3", ["s3://b/x"], "application_1_1"))
    assert by_name(run_doctor(run, now=NOW))["event logs on S3"].ok


def test_doctor_provisioned_missing_loguri_and_old_cluster():
    c = by_name(run_doctor(prov(log_uri=None, ended=NOW - timedelta(days=31)), now=NOW))
    assert not c["LogUri set"].ok and c["LogUri set"].fix
    assert not c["persistent UI window"].ok and c["persistent UI window"].fix


def sls(log_uri="s3://bkt/l/", persistence=None):
    return Run(ref=SLS, name="n", state="SUCCESS", log_uri=log_uri,
               details={"managed_persistence": persistence})


def test_doctor_serverless_checks():
    c = by_name(run_doctor(sls()))
    assert list(c) == ["S3 monitoring logUri set", "managed persistence enabled"]
    assert c["S3 monitoring logUri set"].ok
    mp = c["managed persistence enabled"]
    assert mp.ok and mp.message == "not reported (AWS default: enabled)" and mp.fix is None
    assert by_name(run_doctor(sls(persistence=True)))["managed persistence enabled"].ok


def test_doctor_serverless_failures():
    c = by_name(run_doctor(sls(log_uri=None, persistence=False)))
    lu = c["S3 monitoring logUri set"]
    assert not lu.ok
    assert lu.fix == ("Set monitoringConfiguration.s3MonitoringConfiguration.logUri on the job "
                      "run or application")
    mp = c["managed persistence enabled"]
    assert not mp.ok
    assert "monitoringConfiguration.managedPersistenceMonitoringConfiguration.enabled=true" in mp.fix
