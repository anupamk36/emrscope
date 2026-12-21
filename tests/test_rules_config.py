import json
from pathlib import Path

from emrscope.collect.serverless import ServerlessCollector
from emrscope.config import DEFAULT_THRESHOLDS
from emrscope.model import Platform, Run, RunRef
from emrscope.rules import base
from emrscope.rules.base import AnalysisContext, Severity, run_rules
from tests.helpers.eventlog import EventLogBuilder, TaskSpec
from tests.helpers.fakeaws import FakeClient
from tests.rules_helpers import ctx_from

FIX = Path(__file__).parent / "fixtures" / "aws"
PROV = Run(ref=RunRef(Platform.PROVISIONED, "j-T", "s-T"), name="t", state="COMPLETED")

# A conf on which no config rule fires.
CLEAN = {"spark.serializer": "org.apache.spark.serializer.KryoSerializer"}


def nodb(conf, run=PROV):
    """AnalysisContext without a DuckDB connection (reduced mode)."""
    return AnalysisContext(run=run, conf={**CLEAN, **conf}, db=None, log_matches=[],
                           metrics={}, thresholds=dict(DEFAULT_THRESHOLDS))


def ids(ctx):
    findings, errors = run_rules(ctx)
    assert errors == []
    return {f.rule_id: f for f in findings}


def test_clean_conf_without_db_has_no_findings():
    assert ids(nodb({})) == {}


def test_c001_too_many_cores():
    f = ids(nodb({"spark.executor.cores": "8"}))["C001"]
    assert f.severity == Severity.WARNING and f.category == "config"
    assert f.config_changes == {"spark.executor.cores": "5"}
    assert "C001" not in ids(nodb({"spark.executor.cores": "5"}))


def test_c002_low_overhead():
    f = ids(nodb({"spark.executor.memory": "20g", "spark.executor.memoryOverhead": "1g"}))["C002"]
    assert f.severity == Severity.WARNING
    assert f.config_changes == {"spark.executor.memoryOverhead": "2048m"}
    # 384 MiB floor applies to small executors.
    assert "C002" in ids(nodb({"spark.executor.memory": "2g", "spark.executor.memoryOverhead": "300"}))


def test_c002_quiet_when_sufficient_or_unset():
    assert "C002" not in ids(nodb({"spark.executor.memory": "20g", "spark.executor.memoryOverhead": "2g"}))
    assert "C002" not in ids(nodb({"spark.executor.memory": "20g"}))


def test_c003_aqe_disabled():
    f = ids(nodb({"spark.sql.adaptive.enabled": "false"}))["C003"]
    assert f.severity == Severity.WARNING
    assert f.config_changes == {"spark.sql.adaptive.enabled": "true"}
    assert "C003" not in ids(nodb({"spark.sql.adaptive.enabled": "true"}))
    assert "C003" not in ids(nodb({}))


def test_c004_java_serializer():
    ctx = nodb({})
    del ctx.conf["spark.serializer"]
    f = ids(ctx)["C004"]
    assert f.severity == Severity.INFO
    assert f.config_changes == {"spark.serializer": "org.apache.spark.serializer.KryoSerializer"}
    assert "C004" in ids(nodb({"spark.serializer": "org.apache.spark.serializer.JavaSerializer"}))
    assert "C004" not in ids(nodb({}))


def test_c005_dynamic_allocation_off():
    f = ids(nodb({"spark.dynamicAllocation.enabled": "false", "spark.executor.instances": "3"}))["C005"]
    assert f.severity == Severity.INFO
    assert "C005" not in ids(nodb({"spark.dynamicAllocation.enabled": "false"}))
    assert "C005" not in ids(nodb({"spark.dynamicAllocation.enabled": "true", "spark.executor.instances": "3"}))


def test_c005_suppressed_when_r006_fires(tmp_path, monkeypatch):
    b = EventLogBuilder().executor("1", 4, 0, 600_000).stage(3, [TaskSpec(duration_ms=5000)] * 201).end(600_000)
    ctx = ctx_from(b, tmp_path, conf={"spark.dynamicAllocation.enabled": "false",
                                      "spark.executor.instances": "1", "spark.executor.cores": "4"})
    got = ids(ctx)
    assert "R006" in got and "C005" not in got
    monkeypatch.setattr(base, "SUPPRESSES", {})
    assert "C005" in ids(ctx)


def test_c006_real_config_fires():
    f = ids(nodb({"spark.default.parallelism": "8", "spark.executor.instances": "1",
                  "spark.executor.cores": "4"}))["C006"]
    assert f.severity == Severity.WARNING
    assert f.config_changes == {"spark.default.parallelism": "16"}


def test_c006_recommends_three_times_total_cores():
    f = ids(nodb({"spark.default.parallelism": "20", "spark.executor.instances": "4",
                  "spark.executor.cores": "4"}))["C006"]
    assert f.config_changes == {"spark.default.parallelism": "48"}


def test_c006_fires_when_low_and_instances_unset():
    assert "C006" in ids(nodb({"spark.default.parallelism": "8"}))
    assert "C006" not in ids(nodb({"spark.default.parallelism": "9"}))


def test_c006_quiet():
    assert "C006" not in ids(nodb({"spark.default.parallelism": "9", "spark.executor.instances": "1",
                                   "spark.executor.cores": "4"}))
    assert "C006" not in ids(nodb({"spark.executor.instances": "1", "spark.executor.cores": "4"}))


def _serverless_run(app_override=None):
    app = json.loads((FIX / "serverless_get_application.json").read_text())
    if app_override:
        app["application"].update(app_override)
    emr = FakeClient({"get_job_run": json.loads((FIX / "serverless_get_job_run.json").read_text()),
                      "get_application": app})
    return ServerlessCollector(None, clients={"emr-serverless": emr, "s3": None}).describe(
        RunRef(Platform.SERVERLESS, "APP", "RUN"))


def test_c007_serverless_preinit_idle():
    run = _serverless_run()
    assert run.ref.platform == Platform.SERVERLESS
    f = ids(nodb({}, run=run))["C007"]
    assert f.severity == Severity.INFO and f.category == "config"
    assert "idleTimeout" in f.recommendation


def test_c007_quiet_short_idle_no_preinit_or_provisioned():
    run = _serverless_run({"autoStopConfiguration": {"enabled": True, "idleTimeoutMinutes": 5}})
    assert "C007" not in ids(nodb({}, run=run))
    run = _serverless_run({"initialCapacity": {"Driver": {"workerCount": 0}}})
    assert "C007" not in ids(nodb({}, run=run))
    run = _serverless_run()
    del run.details["initial_capacity"]
    assert "C007" not in ids(nodb({}, run=run))
    assert "C007" not in ids(nodb({}))


def test_c007_auto_stop_disabled_says_so():
    run = _serverless_run({"autoStopConfiguration": {"enabled": False, "idleTimeoutMinutes": 15}})
    f = ids(nodb({}, run=run))["C007"]
    assert "auto-stop is disabled" in f.detail and "auto-stops after" not in f.detail
    assert f.evidence["auto_stop_enabled"] is False
    run = _serverless_run({"autoStopConfiguration": {"enabled": False}})  # no timeout at all
    assert "auto-stop is disabled" in ids(nodb({}, run=run))["C007"].detail


def test_c004_evidence_names_the_default_serializer():
    f = ids(nodb({"spark.serializer": ""}))["C004"]
    assert f.evidence == {"serializer": "unset (default JavaSerializer)"}
