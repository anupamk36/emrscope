from emrscope.rules import base
from emrscope.rules.base import Finding, Severity, run_rules
from tests.helpers.eventlog import EventLogBuilder, TaskSpec
from tests.rules_helpers import ctx_from

GB = 2**30


def ids(ctx):
    return {x.rule_id: x for x in run_rules(ctx)[0]}


def test_r006_fires_on_real_config_shape(tmp_path):
    b = EventLogBuilder().executor("1", 4, 0, 600_000).stage(3, [TaskSpec(duration_ms=5000)] * 201).end(600_000)
    ctx = ctx_from(b, tmp_path, conf={"spark.dynamicAllocation.enabled": "false", "spark.executor.instances": "1", "spark.executor.cores": "4"})
    f = [x for x in run_rules(ctx)[0] if x.rule_id == "R006"]
    assert f and f[0].severity == Severity.CRITICAL and "201" in f[0].detail
    assert f[0].config_changes["spark.dynamicAllocation.enabled"] == "true"
    assert f[0].config_changes["spark.executor.instances"] == "26"


def test_r006_quiet_with_dynamic_allocation(tmp_path):
    b = EventLogBuilder().executor("1", 4, 0, 600_000).stage(3, [TaskSpec()] * 201).end(600_000)
    ctx = ctx_from(b, tmp_path, conf={"spark.dynamicAllocation.enabled": "true", "spark.executor.instances": "1", "spark.executor.cores": "4"})
    assert "R006" not in ids(ctx)


def test_r001_overprovisioned(tmp_path):
    b = EventLogBuilder().executor("1", 4, 0).stage(0, [TaskSpec()]).stage_executor_metrics("1", 0, jvm_heap=4 * GB, jvm_offheap=0).end(1)
    ctx = ctx_from(b, tmp_path, conf={"spark.executor.memory": "20g"})
    f = ids(ctx)["R001"]
    assert f.severity == Severity.WARNING and f.config_changes["spark.executor.memory"] == "6g"


def test_r001_quiet_when_well_sized_or_no_peaks(tmp_path):
    b = EventLogBuilder().executor("1", 4, 0).stage(0, [TaskSpec()]).stage_executor_metrics("1", 0, jvm_heap=8 * GB, jvm_offheap=0).end(1)
    assert "R001" not in ids(ctx_from(b, tmp_path, conf={"spark.executor.memory": "10g"}))
    b2 = EventLogBuilder().executor("1", 4, 0).stage(0, [TaskSpec()]).end(1)
    assert "R001" not in ids(ctx_from(b2, tmp_path / "x", conf={"spark.executor.memory": "10g"}))


def test_r002_spill_and_pressure(tmp_path):
    b = EventLogBuilder().executor("1", 4, 0).stage(0, [TaskSpec(disk_spill=12345)]).end(1)
    f = ids(ctx_from(b, tmp_path))["R002"]
    assert f.evidence["disk_spill_bytes"] == 12345
    b2 = EventLogBuilder().executor("1", 4, 0).stage(0, [TaskSpec()]).stage_executor_metrics("1", 0, jvm_heap=int(9.5 * GB), jvm_offheap=0).end(1)
    assert "R002" in ids(ctx_from(b2, tmp_path / "y", conf={"spark.executor.memory": "10g"}))


def test_r002_quiet(tmp_path):
    b = EventLogBuilder().executor("1", 4, 0).stage(0, [TaskSpec()]).stage_executor_metrics("1", 0, jvm_heap=5 * GB, jvm_offheap=0).end(1)
    assert "R002" not in ids(ctx_from(b, tmp_path, conf={"spark.executor.memory": "10g"}))


def test_r003_low_cpu(tmp_path):
    b = EventLogBuilder().executor("1", 4, 0).stage(0, [TaskSpec(duration_ms=1000, cpu_ms=100)] * 5).end(1)
    assert "R003" in ids(ctx_from(b, tmp_path))
    b2 = EventLogBuilder().executor("1", 4, 0).stage(0, [TaskSpec(duration_ms=1000, cpu_ms=900)] * 5).end(1)
    assert "R003" not in ids(ctx_from(b2, tmp_path / "y"))


def test_rules_skip_when_cpu_missing(tmp_path):
    b = EventLogBuilder().executor("1", 4, 0).stage(0, [TaskSpec(cpu_ms=-1)] * 5).end(1)
    findings, errors = run_rules(ctx_from(b, tmp_path))
    assert not errors and not [x for x in findings if x.rule_id == "R003"]


def test_r004_idle_slots(tmp_path):
    b = EventLogBuilder().executor("1", 4, 0, 600_000).stage(0, [TaskSpec(duration_ms=1000)]).end(600_000)
    assert "R004" in ids(ctx_from(b, tmp_path))
    busy = EventLogBuilder().executor("1", 1, 0, 600_000).stage(0, [TaskSpec(duration_ms=590_000)]).end(600_000)
    assert "R004" not in ids(ctx_from(busy, tmp_path / "b"))
    short = EventLogBuilder().executor("1", 4, 0, 10_000).stage(0, [TaskSpec(duration_ms=10)]).end(10_000)
    assert "R004" not in ids(ctx_from(short, tmp_path / "s"))


def test_r005_high_gc(tmp_path):
    b = EventLogBuilder().executor("1", 4, 0).stage(0, [TaskSpec(duration_ms=1000, gc_ms=300)] * 3).end(1)
    assert "R005" in ids(ctx_from(b, tmp_path))
    b2 = EventLogBuilder().executor("1", 4, 0).stage(0, [TaskSpec(duration_ms=1000, gc_ms=10)] * 3).end(1)
    assert "R005" not in ids(ctx_from(b2, tmp_path / "y"))


def test_conf_helpers_lenient(tmp_path):
    b = EventLogBuilder().executor("1", 4, 0).end(1)
    ctx = ctx_from(b, tmp_path, conf={"a": "TRUE", "b": "x", "c": "7", "d": "zz"})
    assert ctx.conf_bool("a", False) is True and ctx.conf_bool("b", True) is True
    assert ctx.conf_int("c", 1) == 7 and ctx.conf_int("d", 1) == 1
    assert ctx.conf_mem_mb("missing", 512) == 512 and ctx.conf_mem_mb("d", 512) == 512


def test_needs_db_skipped_without_db(tmp_path):
    b = EventLogBuilder().executor("1", 4, 0).end(1)
    ctx = ctx_from(b, tmp_path)
    ctx.db = None
    findings, errors = run_rules(ctx)
    no_db = {s.id for s in base.REGISTRY if not s.needs_db}
    assert errors == [] and {f.rule_id for f in findings} <= no_db


def test_failing_rule_does_not_stop_others(tmp_path, monkeypatch):
    monkeypatch.setattr(base, "REGISTRY", list(base.REGISTRY))

    @base.rule("RXXX", "test")
    def boom(ctx):
        raise ValueError("kaput")

    b = EventLogBuilder().executor("1", 4, 0).stage(0, [TaskSpec(gc_ms=500)] * 3).end(1)
    findings, errors = run_rules(ctx_from(b, tmp_path))
    assert "RXXX: ValueError: kaput" in errors
    assert any(x.rule_id == "R005" for x in findings)


def test_sorting():
    fs = [Finding("R2", "c", Severity.INFO, "", "", ""), Finding("R9", "c", Severity.CRITICAL, "", "", ""),
          Finding("R1", "c", Severity.INFO, "", "", "")]
    assert [f.rule_id for f in base._sorted(fs)] == ["R9", "R1", "R2"]
