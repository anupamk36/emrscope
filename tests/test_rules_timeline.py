from emrscope.rules.base import Severity, run_rules
from emrscope.rules.timeline import _busy_ms
from tests.helpers.eventlog import EventLogBuilder, TaskSpec
from tests.rules_helpers import ctx_from

APP = 600_000  # 10 minutes


def by_id(ctx, rid):
    findings, errors = run_rules(ctx)
    assert errors == []
    return [x for x in findings if x.rule_id == rid]


def test_busy_ms_merges_overlaps_and_handles_zero_end():
    assert _busy_ms([(0, 10), (5, 20), (30, 40)]) == 30
    assert _busy_ms([(-5, 0), (3, 4)]) == 6  # cur_e == 0 must still count (ruling 3)
    assert _busy_ms([]) == 0


def test_t001_fires_when_tasks_busy_2_of_10_minutes(tmp_path):
    tasks = [TaskSpec(launch_ms=0, duration_ms=60_000), TaskSpec(launch_ms=30_000, duration_ms=90_000)]
    b = EventLogBuilder().executor("1", 4, 0).stage(0, tasks).end(APP)
    f = by_id(ctx_from(b, tmp_path), "T001")
    assert len(f) == 1 and f[0].severity == Severity.WARNING and f[0].category == "timeline"
    assert f[0].evidence["busy_ms"] == 120_000 and f[0].evidence["window_ms"] == APP
    assert abs(f[0].evidence["idle_fraction"] - 0.8) < 1e-9
    assert "collect()" in f[0].recommendation


def test_t001_quiet_when_busy_9_of_10_minutes(tmp_path):
    b = EventLogBuilder().executor("1", 4, 0).stage(0, [TaskSpec(duration_ms=540_000)]).end(APP)
    assert by_id(ctx_from(b, tmp_path), "T001") == []


def test_t001_window_starts_at_first_executor(tmp_path):
    # Idle 58% of the app, but only 17% of [first executor, end].
    b = (EventLogBuilder().executor("1", 4, 300_000)
         .stage(0, [TaskSpec(launch_ms=300_000, duration_ms=250_000)]).end(APP))
    assert by_id(ctx_from(b, tmp_path), "T001") == []


def test_t001_quiet_for_short_app_or_missing_data(tmp_path):
    short = EventLogBuilder().executor("1", 4, 0).stage(0, [TaskSpec(duration_ms=10)]).end(60_000)
    assert by_id(ctx_from(short, tmp_path / "s"), "T001") == []
    no_exec = EventLogBuilder().stage(0, [TaskSpec(duration_ms=10)]).end(APP)
    assert by_id(ctx_from(no_exec, tmp_path / "e"), "T001") == []
    no_tasks = EventLogBuilder().executor("1", 4, 0).end(APP)
    assert by_id(ctx_from(no_tasks, tmp_path / "t"), "T001") == []


def test_t002_retries_with_top3_reasons(tmp_path):
    first = ([TaskSpec(failed=True, reason="FetchFailed")] * 3
             + [TaskSpec(failed=True, reason="ExecutorLostFailure")] * 2
             + [TaskSpec(failed=True, reason="ExceptionFailure")] * 2
             + [TaskSpec(failed=True, reason="TaskKilled")])
    b = (EventLogBuilder().executor("1", 4, 0)
         .stage(2, first, failure_reason="FetchFailed")
         .stage(2, [TaskSpec()] * 8, attempt=1).end(APP))
    f = by_id(ctx_from(b, tmp_path), "T002")
    assert len(f) == 1 and f[0].severity == Severity.WARNING and f[0].category == "timeline"
    ev = f[0].evidence
    assert ev["retried_stages"] == 1 and ev["failed_tasks"] == 8
    # FetchFailed: 3 tasks + 1 stage; ties broken by reason text.
    assert ev["top_reasons"] == [
        {"reason": "FetchFailed", "count": 4},
        {"reason": "ExceptionFailure", "count": 2},
        {"reason": "ExecutorLostFailure", "count": 2},
    ]


def test_t002_fires_on_failed_tasks_without_stage_retry(tmp_path):
    b = EventLogBuilder().stage(0, [TaskSpec(failed=True)] + [TaskSpec()] * 3).end(1)
    f = by_id(ctx_from(b, tmp_path), "T002")
    assert len(f) == 1 and f[0].evidence["failed_tasks"] == 1
    assert f[0].evidence["retried_stages"] == 0


def test_t002_redacts_reasons(tmp_path):
    b = (EventLogBuilder().stage(0, [TaskSpec()], failure_reason="boom token=abc123 for a@b.com")
         .stage(0, [TaskSpec()], attempt=1).end(1))
    reason = by_id(ctx_from(b, tmp_path), "T002")[0].evidence["top_reasons"][0]["reason"]
    assert "abc123" not in reason and "a@b.com" not in reason


def test_t002_quiet_on_clean_run(tmp_path):
    b = EventLogBuilder().stage(0, [TaskSpec()] * 4).end(1)
    assert by_id(ctx_from(b, tmp_path), "T002") == []


def test_timeline_rules_quiet_on_empty_log(tmp_path):
    ctx = ctx_from(EventLogBuilder(), tmp_path)
    assert by_id(ctx, "T001") == [] and by_id(ctx, "T002") == []
