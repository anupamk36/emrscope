from emrscope.rules.base import Severity, run_rules
from tests.helpers.eventlog import EventLogBuilder, TaskSpec
from tests.rules_helpers import ctx_from

MB = 2**20
GB = 2**30


def by_id(ctx, rid):
    return [x for x in run_rules(ctx)[0] if x.rule_id == rid]


def test_s001_fires_with_stage_id(tmp_path):
    tasks = [TaskSpec(duration_ms=1000)] * 20 + [TaskSpec(duration_ms=120_000)]
    b = EventLogBuilder().stage(4, tasks).end(1)
    f = by_id(ctx_from(b, tmp_path), "S001")
    assert len(f) == 1 and f[0].stage_id == 4 and f[0].severity == Severity.WARNING
    assert f[0].category == "skew"
    assert f[0].evidence["max_ms"] == 120_000 and f[0].evidence["median_ms"] == 1000
    assert f[0].evidence["stragglers"] == 1 and f[0].evidence["tasks"] == 21


def test_s001_quiet_below_min_ms(tmp_path):
    tasks = [TaskSpec(duration_ms=1000)] * 20 + [TaskSpec(duration_ms=30_000)]
    b = EventLogBuilder().stage(4, tasks).end(1)
    assert by_id(ctx_from(b, tmp_path), "S001") == []


def test_s001_ignores_failed_tasks(tmp_path):
    tasks = [TaskSpec(duration_ms=1000)] * 20 + [TaskSpec(duration_ms=120_000, failed=True)]
    b = EventLogBuilder().stage(4, tasks).end(1)
    assert by_id(ctx_from(b, tmp_path), "S001") == []


def test_s001_top5_cap(tmp_path):
    b = EventLogBuilder()
    for sid in range(8):
        b.stage(sid, [TaskSpec(duration_ms=1000)] * 20 + [TaskSpec(duration_ms=100_000 + sid * 10_000)])
    f = by_id(ctx_from(b.end(1), tmp_path), "S001")
    assert len(f) == 5
    assert {x.stage_id for x in f} == {3, 4, 5, 6, 7}


def test_s002_shuffle_read_skew(tmp_path):
    tasks = [TaskSpec(shuffle_read_bytes=10 * MB)] * 20 + [TaskSpec(shuffle_read_bytes=1 * GB)]
    b = EventLogBuilder().stage(2, tasks).end(1)
    f = by_id(ctx_from(b, tmp_path), "S002")
    assert len(f) == 1 and f[0].stage_id == 2
    small = [TaskSpec(shuffle_read_bytes=1 * MB)] * 20 + [TaskSpec(shuffle_read_bytes=100 * MB)]
    b2 = EventLogBuilder().stage(2, small).end(1)
    assert by_id(ctx_from(b2, tmp_path / "x"), "S002") == []


def test_s003_oversized_partitions(tmp_path):
    tasks = [TaskSpec(shuffle_read_bytes=1 * GB)] * 10
    b = EventLogBuilder().stage(1, tasks).end(1)
    f = by_id(ctx_from(b, tmp_path), "S003")
    assert len(f) == 1 and f[0].stage_id == 1
    assert f[0].config_changes == {"spark.sql.shuffle.partitions": str(10 * GB // (128 * MB))}


def test_s003_input_dominated_recommends_max_partition_bytes(tmp_path):
    tasks = [TaskSpec(input_bytes=1 * GB, shuffle_read_bytes=10 * MB)] * 10
    b = EventLogBuilder().stage(3, tasks).end(1)
    f = by_id(ctx_from(b, tmp_path), "S003")
    assert len(f) == 1 and f[0].stage_id == 3
    assert f[0].config_changes == {"spark.sql.files.maxPartitionBytes": "134217728"}
    assert "input splits are too large" in f[0].detail + f[0].recommendation


def test_s003_shuffle_dominated_recommends_shuffle_partitions(tmp_path):
    tasks = [TaskSpec(input_bytes=10 * MB, shuffle_read_bytes=1 * GB)] * 4
    b = EventLogBuilder().stage(5, tasks).end(1)
    f = by_id(ctx_from(b, tmp_path), "S003")
    assert len(f) == 1 and f[0].stage_id == 5
    total = 4 * (GB + 10 * MB)
    assert f[0].config_changes == {"spark.sql.shuffle.partitions": str(-(-total // (128 * MB)))}


def test_s004_tiny_tasks(tmp_path):
    b = EventLogBuilder().stage(0, [TaskSpec(duration_ms=50)] * 300).end(1)
    f = by_id(ctx_from(b, tmp_path), "S004")
    assert len(f) == 1 and f[0].severity == Severity.INFO and f[0].stage_id == 0
    b2 = EventLogBuilder().stage(0, [TaskSpec(duration_ms=50)] * 100).end(1)
    assert by_id(ctx_from(b2, tmp_path / "x"), "S004") == []


def test_s005_spill(tmp_path):
    tasks = [TaskSpec(memory_spill=2 * MB, disk_spill=MB)] * 3 + [TaskSpec()]
    b = EventLogBuilder().stage(6, tasks).stage(7, [TaskSpec()]).end(1)
    f = by_id(ctx_from(b, tmp_path), "S005")
    assert len(f) == 1 and f[0].stage_id == 6
    assert f[0].evidence["disk_spill_bytes"] == 3 * MB
    assert f[0].evidence["memory_spill_bytes"] == 6 * MB


def _s006_builder(shuffle_bytes=1024):
    return EventLogBuilder().stage(0, [TaskSpec(shuffle_read_bytes=shuffle_bytes)] * 200).end(1)


def test_s006_fires_with_aqe_off(tmp_path):
    f = by_id(ctx_from(_s006_builder(), tmp_path, conf={"spark.sql.adaptive.enabled": "false"}), "S006")
    assert len(f) == 1 and f[0].severity == Severity.INFO


def test_s006_quiet_with_aqe_on_or_custom_partitions_or_good_size(tmp_path):
    assert by_id(ctx_from(_s006_builder(), tmp_path / "a", conf={"spark.sql.adaptive.enabled": "true"}), "S006") == []
    assert by_id(ctx_from(_s006_builder(), tmp_path / "b", conf={
        "spark.sql.adaptive.enabled": "false", "spark.sql.shuffle.partitions": "400"}), "S006") == []
    assert by_id(ctx_from(_s006_builder(100 * MB), tmp_path / "c", conf={
        "spark.sql.adaptive.enabled": "false"}), "S006") == []


def test_s006_quiet_for_200_task_scan_stage_without_shuffle_read(tmp_path):
    conf = {"spark.sql.adaptive.enabled": "false"}
    scan = EventLogBuilder().stage(0, [TaskSpec(input_bytes=MB)] * 200).end(1)
    assert by_id(ctx_from(scan, tmp_path / "a", conf=conf), "S006") == []
    # Shuffle read metrics absent entirely -> NULL shuffle_read_bytes.
    b = EventLogBuilder().stage(0, [TaskSpec()] * 200).end(1)
    for ev in b._events:
        if ev["Event"] == "SparkListenerTaskEnd":
            del ev["Task Metrics"]["Shuffle Read Metrics"]
    ctx = ctx_from(b, tmp_path / "b", conf=conf)
    assert ctx.db.execute(
        "select count(*) from tasks where shuffle_read_bytes is null").fetchall() == [(200,)]
    assert by_id(ctx, "S006") == []


def test_s007_small_output_files(tmp_path):
    b = EventLogBuilder().stage(9, [TaskSpec(output_bytes=MB)] * 60).end(1)
    f = by_id(ctx_from(b, tmp_path), "S007")
    assert len(f) == 1 and f[0].stage_id == 9 and f[0].severity == Severity.WARNING
    b2 = EventLogBuilder().stage(9, [TaskSpec(output_bytes=MB)] * 10).end(1)
    assert by_id(ctx_from(b2, tmp_path / "x"), "S007") == []


def test_quiet_on_empty_tables(tmp_path):
    ctx = ctx_from(EventLogBuilder().end(1), tmp_path)
    assert [x for x in run_rules(ctx)[0] if x.rule_id.startswith("S0")] == []


def test_s004_coalesce_change_only_when_aqe_on_and_coalescing_off(tmp_path):
    b = EventLogBuilder().stage(0, [TaskSpec(duration_ms=50)] * 300).end(1)
    key = "spark.sql.adaptive.coalescePartitions.enabled"
    cases = [({}, {}), ({key: "false"}, {key: "true"}),
             ({"spark.sql.adaptive.enabled": "false"}, {}),
             ({"spark.sql.adaptive.enabled": "false", key: "false"}, {})]
    for i, (conf, changes) in enumerate(cases):
        (f,) = by_id(ctx_from(b, tmp_path / str(i), conf=conf), "S004")
        assert f.config_changes == changes, conf
    (f,) = by_id(ctx_from(b, tmp_path / "x", conf={"spark.sql.adaptive.enabled": "false"}), "S004")
    assert "spark.sql.adaptive.enabled=true" in f.recommendation
