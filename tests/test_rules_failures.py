from emrscope.config import DEFAULT_THRESHOLDS
from emrscope.model import Platform, Run, RunRef
from emrscope.parse.logscan import PATTERNS, LogMatch
from emrscope.rules.base import AnalysisContext, Severity, run_rules
from emrscope.rules.failures import PRIORITY, RECOMMENDATIONS
from tests.helpers.eventlog import EventLogBuilder, TaskSpec
from tests.rules_helpers import ctx_from

MB = 2**20
PROV = Run(ref=RunRef(Platform.PROVISIONED, "j-T", "s-T"), name="t", state="COMPLETED")


def nodb(matches, conf=None):
    return AnalysisContext(run=PROV, conf=conf or {}, db=None, log_matches=list(matches),
                           metrics={}, thresholds=dict(DEFAULT_THRESHOLDS))


def by_id(ctx, rid):
    findings, errors = run_rules(ctx)
    assert errors == []
    return [x for x in findings if x.rule_id == rid]


def m(pid, line="line", source="stderr", count=1):
    return LogMatch(pid, count, line, source)


def test_f001_max_result_size_beats_stage_failure_without_db():
    ctx = nodb([m("STAGE_FAILURE"), m("MAX_RESULT_SIZE", "bigger than spark.driver.maxResultSize")],
               {"spark.driver.maxResultSize": "2g"})
    f = by_id(ctx, "F001")
    assert len(f) == 1 and f[0].evidence["pattern_id"] == "MAX_RESULT_SIZE"
    assert f[0].severity == Severity.CRITICAL and f[0].category == "failure"
    assert "2g" in f[0].recommendation


def test_f001_max_result_size_default_value():
    f = by_id(nodb([m("MAX_RESULT_SIZE")]), "F001")
    assert "default 1g" in f[0].recommendation


def test_f001_stage_failure_alone_gives_generic_finding():
    f = by_id(nodb([m("STAGE_FAILURE", "Job aborted due to stage failure")]), "F001")
    assert len(f) == 1 and f[0].evidence["pattern_id"] == "STAGE_FAILURE"
    assert "aborted" in f[0].title.lower()


def test_f001_one_finding_per_pattern_in_priority_order():
    ctx = nodb([m("S3_SLOWDOWN"), m("JAVA_OOM"), m("STAGE_FAILURE"), m("FETCH_FAILED"),
                m("MAX_RESULT_SIZE")])
    got = [x.evidence["pattern_id"] for x in by_id(ctx, "F001")]
    assert got == ["MAX_RESULT_SIZE", "JAVA_OOM", "FETCH_FAILED", "S3_SLOWDOWN"]


def test_f001_sums_counts_across_sources_and_redacts_first_line():
    ctx = nodb([m("JAVA_OOM", "OOM secret=hunter2 AKIAABCDEFGHIJKLMNOP", "b.log", 2),
                m("JAVA_OOM", "other", "a.log", 3)])
    f = by_id(ctx, "F001")
    assert len(f) == 1 and f[0].evidence["count"] == 5
    assert f[0].evidence["source"] == "a.log" and f[0].evidence["first_line"] == "other"
    ctx = nodb([m("JAVA_OOM", "OOM secret=hunter2 AKIAABCDEFGHIJKLMNOP")])
    line = by_id(ctx, "F001")[0].evidence["first_line"]
    assert "hunter2" not in line and "AKIA" not in line


def test_f001_every_pattern_has_a_recommendation():
    assert set(PRIORITY) | {"STAGE_FAILURE"} == set(PATTERNS)
    assert set(RECOMMENDATIONS) == set(PATTERNS)
    for pid in PATTERNS:
        assert by_id(nodb([m(pid)]), "F001")[0].recommendation


def test_f001_quiet_without_matches():
    assert by_id(nodb([]), "F001") == []


def test_f002_large_results_to_driver(tmp_path):
    b = EventLogBuilder().stage(5, [TaskSpec(result_size=11 * MB)] * 201).end(1)
    f = by_id(ctx_from(b, tmp_path), "F002")
    assert len(f) == 1 and f[0].stage_id == 5 and f[0].severity == Severity.WARNING
    assert f[0].category == "failure" and f[0].evidence["result_bytes"] == 201 * 11 * MB


def test_f002_quiet_for_small_results(tmp_path):
    b = EventLogBuilder().stage(5, [TaskSpec(result_size=1 * MB)] * 201).end(1)
    assert by_id(ctx_from(b, tmp_path), "F002") == []


def test_f002_quiet_on_empty_log(tmp_path):
    assert by_id(ctx_from(EventLogBuilder(), tmp_path), "F002") == []
