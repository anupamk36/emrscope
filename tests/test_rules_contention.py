from emrscope.config import DEFAULT_THRESHOLDS
from emrscope.model import Platform, Run, RunRef
from emrscope.rules.base import AnalysisContext, Severity, run_rules
from tests.helpers.eventlog import EventLogBuilder, TaskSpec
from tests.rules_helpers import ctx_from

PROV = Run(ref=RunRef(Platform.PROVISIONED, "j-T", "s-T"), name="t", state="COMPLETED")
STATIC_10 = {"spark.dynamicAllocation.enabled": "false", "spark.executor.instances": "10"}


def by_id(ctx, rid):
    findings, errors = run_rules(ctx)
    assert errors == []
    return [x for x in findings if x.rule_id == rid]


def test_k001_executor_startup_delay(tmp_path):
    b = EventLogBuilder().executor("1", 4, 200_000).stage(0, [TaskSpec(launch_ms=200_000)]).end(300_000)
    f = by_id(ctx_from(b, tmp_path), "K001")
    assert len(f) == 1 and f[0].severity == Severity.WARNING and f[0].category == "contention"
    assert f[0].evidence["startup_delay_ms"] == 200_000


def test_k001_quiet_for_fast_start_or_no_executors(tmp_path):
    b = EventLogBuilder().executor("1", 4, 10_000).stage(0, [TaskSpec()]).end(300_000)
    assert by_id(ctx_from(b, tmp_path / "a"), "K001") == []
    assert by_id(ctx_from(EventLogBuilder().end(300_000), tmp_path / "b"), "K001") == []


def _two_executors(b):
    return b.executor("1", 4, 0).executor("2", 4, 0)


def test_k002_static_allocation_below_requested(tmp_path):
    b = _two_executors(EventLogBuilder()).stage(3, [TaskSpec()] * 100).end(1)
    f = by_id(ctx_from(b, tmp_path, conf=STATIC_10), "K002")
    assert len(f) == 1 and f[0].severity == Severity.WARNING and f[0].category == "contention"
    assert f[0].stage_id == 3
    assert f[0].evidence["requested"] == 10 and f[0].evidence["max_concurrent_executors"] == 2
    assert f[0].evidence["slots"] == 8


def test_k002_dynamic_allocation_ceiling_is_not_demand(tmp_path):
    b = _two_executors(EventLogBuilder()).stage(3, [TaskSpec()] * 100).end(1)
    conf = {"spark.dynamicAllocation.enabled": "true", "spark.dynamicAllocation.maxExecutors": "10"}
    assert by_id(ctx_from(b, tmp_path / "a", conf=conf), "K002") == []
    conf = {"spark.dynamicAllocation.enabled": "true", "spark.executor.instances": "10"}
    assert by_id(ctx_from(b, tmp_path / "b", conf=conf), "K002") == []


def test_k002_sweep_counts_concurrent_not_total(tmp_path):
    # 10 executors, but each is removed exactly when the next is added: 1 at a time.
    b = EventLogBuilder()
    for i in range(10):
        b.executor(str(i), 4, i * 100, (i + 1) * 100)
    b.stage(0, [TaskSpec()] * 100).end(2000)
    f = by_id(ctx_from(b, tmp_path, conf=STATIC_10), "K002")
    assert len(f) == 1 and f[0].evidence["max_concurrent_executors"] == 1


def test_k002_quiet_when_requested_met_or_no_queued_stage(tmp_path):
    b = EventLogBuilder()
    for i in range(10):
        b.executor(str(i), 4, 0)
    b.stage(0, [TaskSpec()] * 100).end(1)
    assert by_id(ctx_from(b, tmp_path / "a", conf=STATIC_10), "K002") == []
    small = _two_executors(EventLogBuilder()).stage(0, [TaskSpec()] * 8).end(1)
    assert by_id(ctx_from(small, tmp_path / "b", conf=STATIC_10), "K002") == []
    bad = {"spark.dynamicAllocation.enabled": "false", "spark.executor.instances": "lots"}
    big = _two_executors(EventLogBuilder()).stage(0, [TaskSpec()] * 100).end(1)
    assert by_id(ctx_from(big, tmp_path / "c", conf=bad), "K002") == []


def nodb(metrics):
    return AnalysisContext(run=PROV, conf={}, db=None, log_matches=[], metrics=metrics,
                           thresholds=dict(DEFAULT_THRESHOLDS))


def test_k003_yarn_pending_containers_without_db():
    f = by_id(nodb({"ContainerPending": [0, 3, 5]}), "K003")
    assert len(f) == 1 and f[0].severity == Severity.INFO and f[0].confidence == "possible"
    assert "Other applications" in f[0].detail and f[0].evidence["pending_datapoints"] == 2


def test_k003_quiet():
    assert by_id(nodb({"ContainerPending": [0, 0, 1]}), "K003") == []
    assert by_id(nodb({}), "K003") == []


def test_db_contention_rules_quiet_on_empty_log(tmp_path):
    ctx = ctx_from(EventLogBuilder(), tmp_path, conf=STATIC_10)
    assert by_id(ctx, "K001") == [] and by_id(ctx, "K002") == []
