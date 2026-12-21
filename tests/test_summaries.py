import json

from emrscope.analyze import analyze
from emrscope.config import Config
from emrscope.parse.loader import load_event_log, open_db
from emrscope.parse.reader import discover_event_log_files
from emrscope.rules.resource import high_gc, idle_slots, low_cpu_efficiency
from emrscope.rules.timeline import driver_bound
from emrscope.summaries import MAX_JOB_STAGE_IDS, MAX_ROWS, summaries
from tests.helpers.eventlog import EventLogBuilder, TaskSpec
from tests.rules_helpers import ctx_from
from tests.test_analyze import REF, FakeCollector, make_run, real_shape

MB = 2**20


def two_job_builder():
    """2 executors, 2 jobs, 3 stages; stage 1 has one task 10x the median."""
    s0 = [TaskSpec(executor_id=str(i % 2 + 1), launch_ms=1000, duration_ms=1000, cpu_ms=300,
                   gc_ms=200, input_bytes=10 * MB, memory_spill=MB, disk_spill=2 * MB)
          for i in range(10)]
    s1 = [TaskSpec(executor_id=str(i % 2 + 1), launch_ms=3000, duration_ms=1000, cpu_ms=300,
                   gc_ms=200, shuffle_read_bytes=MB, result_size=1000) for i in range(9)]
    s1.append(TaskSpec(executor_id="1", launch_ms=3000, duration_ms=10_000, cpu_ms=3000,
                       gc_ms=2000, shuffle_read_bytes=20 * MB, result_size=1000))
    s2 = [TaskSpec(executor_id="1", launch_ms=400_000, duration_ms=500, cpu_ms=150,
                   gc_ms=100, shuffle_write_bytes=MB, failed=i == 0) for i in range(5)]
    return (EventLogBuilder()
            .conf({"spark.executor.memory": "4g", "spark.executor.cores": "4"})
            .executor("1", 4, 100).executor("2", 4, 200, removed_ms=9000, reason="idle")
            .stage_executor_metrics("1", 0, 3 * 2**30, 0)
            .job(0, [0, 1], 900, 13_100)
            .stage(0, s0, name="scan at a.py:1").stage(1, s1, name="join at a.py:2")
            .job(1, [2], 399_900, 400_600, succeeded=False)
            .stage(2, s2, name="save at a.py:3")
            .end(410_000))


def load(builder, tmp_path):
    src = builder.write(tmp_path / "log")
    res = load_event_log(discover_event_log_files(src), tmp_path / "events.duckdb")
    return open_db(res.db_path)


def test_summaries_from_builder_log(tmp_path):
    con = load(two_job_builder(), tmp_path)
    try:
        s = summaries(con)
    finally:
        con.close()
    h = s["health"]
    assert (h["jobs"], h["stages"], h["tasks"], h["failed_tasks"], h["executors_peak"]) \
        == (2, 3, 25, 1, 2)
    assert h["duration_ms"] == 410_000
    assert (h["memory_spill_bytes"], h["disk_spill_bytes"]) == (10 * MB, 20 * MB)
    assert "spill_bytes" not in h
    assert h["input_bytes"] == 100 * MB and h["shuffle_read_bytes"] == 29 * MB

    assert [j["job_id"] for j in s["jobs"]] == [0, 1]
    j0, j1 = s["jobs"]
    assert j0["stage_ids"] == [0, 1] and j1["stage_ids"] == [2]
    assert (j0["stage_count"], j0["stage_ids_truncated"]) == (2, False)
    assert (j0["tasks"], j0["failed_tasks"], j0["succeeded"]) == (20, 0, True)
    assert (j1["tasks"], j1["failed_tasks"], j1["succeeded"]) == (5, 1, False)
    assert j0["duration_ms"] == 12_200

    assert [st["stage_id"] for st in s["stages"]] == [0, 1, 2]
    st0, st1, st2 = s["stages"]
    assert st0["name"] == "scan at a.py:1" and st0["attempt"] == 0
    assert [st["job_id"] for st in s["stages"]] == [0, 0, 1]
    assert (st0["tasks"], st0["input_bytes"]) == (10, 100 * MB)
    assert (st0["memory_spill_bytes"], st0["disk_spill_bytes"]) == (10 * MB, 20 * MB)
    assert st0["gc_ratio"] == 0.2 and st0["skew_ratio"] == 1.0
    assert (st1["median_task_ms"], st1["max_task_ms"], st1["skew_ratio"]) == (1000, 10_000, 10.0)
    assert st1["duration_ms"] == 10_000 and st1["shuffle_read_bytes"] == 29 * MB
    assert (st2["tasks"], st2["failed_tasks"], st2["shuffle_write_bytes"]) == (5, 1, 5 * MB)

    ex = {e["executor_id"]: e for e in s["executors"]}
    assert list(ex) == ["1", "2"]
    assert (ex["1"]["tasks"], ex["2"]["tasks"]) == (16, 9)
    assert ex["2"]["removed_reason"] == "idle" and ex["2"]["host"] == "host-2"
    assert ex["1"]["jvm_heap_peak"] == 3 * 2**30 and ex["2"]["jvm_heap_peak"] is None
    assert ex["1"]["executor_memory_mb"] == 4096 and ex["1"]["cores"] == 4
    assert ex["1"]["failed_tasks"] == 1 and ex["2"]["task_ms"] == 9 * 1000
    assert not s["stages_truncated"] and not s["executors_truncated"]

    # The tiles use the rules' own formulas, so they match the findings' evidence.
    ctx = ctx_from(two_job_builder(), tmp_path / "rules")
    (r003,) = low_cpu_efficiency(ctx)
    assert h["cpu_efficiency"] == r003.evidence["cpu_efficiency"]
    (r005,) = high_gc(ctx)
    assert h["gc_ratio"] == r005.evidence["gc_ratio"]
    (r004,) = idle_slots(ctx)
    assert h["slot_utilisation"] == r004.evidence["slot_utilisation"]
    # Driver-only gaps add up to T001's idle time.
    (t001,) = driver_bound(ctx)
    tl = s["timeline"]
    idle = sum(g["end_ms"] - g["start_ms"] for g in tl["idle_gaps"])
    assert idle == t001.evidence["window_ms"] - t001.evidence["busy_ms"]
    assert tl["idle_gaps"][0] == {"start_ms": 100, "end_ms": 1000}
    ctx.db.close()


def test_summaries_deterministic_and_capped(tmp_path):
    n = MAX_ROWS + 5
    b = EventLogBuilder()
    for i in range(n):
        b.executor(str(i), 1, i)
    for i in range(n):
        b.stage(i, [TaskSpec(executor_id=str(i), launch_ms=10 * i, duration_ms=1 + i % 7)])
    b.end(30_000)
    con = load(b, tmp_path)
    try:
        first, second = summaries(con), summaries(con)
    finally:
        con.close()
    assert first == second
    assert json.dumps(first) == json.dumps(second)  # JSON-safe and in the same order
    assert len(first["stages"]) == MAX_ROWS and first["stages_truncated"] is True
    assert len(first["executors"]) == MAX_ROWS and first["executors_truncated"] is True
    ids = [st["stage_id"] for st in first["stages"]]
    assert ids == sorted(ids)
    assert first["health"]["stages"] == n  # the health tiles count every stage
    # A fresh load of the same log gives the same summaries.
    con = load(b, tmp_path / "again")
    try:
        assert summaries(con) == first
    finally:
        con.close()


def test_job_stages_loaded(tmp_path):
    b = (EventLogBuilder().executor("1", 2, 0)
         .job(0, [0, 1], 0, 10).job(1, [1, 2, 3], 20, 30)
         .stage(0, [TaskSpec()]).stage(2, [TaskSpec()]))
    con = load(b, tmp_path)
    try:
        rows = con.execute("select job_id, stage_id from job_stages order by all").fetchall()
    finally:
        con.close()
    assert rows == [(0, 0), (0, 1), (1, 1), (1, 2), (1, 3)]


def test_analyze_saves_summaries(tmp_path):
    result = analyze(REF, FakeCollector(make_run(), two_job_builder()), Config(),
                     tmp_path / "c")
    assert result.summaries["health"]["tasks"] == 25
    saved = json.loads((tmp_path / "c" / "result.json").read_text())
    assert saved["summaries"]["stages"][1]["skew_ratio"] == 10.0


def test_reduced_analysis_has_empty_summaries(tmp_path):
    result = analyze(REF, FakeCollector(make_run(event_log=False)), Config(), tmp_path / "c")
    assert result.summaries == {}
    saved = json.loads((tmp_path / "c" / "result.json").read_text())
    assert saved["summaries"] == {}


def test_bucketed_concurrency_holds_zero_through_driver_only_gaps(tmp_path):
    # Two busy waves with a long idle gap: the downsampled running-task series must be 0
    # across the gap (the bucket's last instant is kept), matching the shaded idle gap.
    from emrscope.api.charts import MAX_POINTS, chart_data

    tasks = [TaskSpec(launch_ms=i * 3, duration_ms=50 + i % 7) for i in range(400)]
    later = [TaskSpec(launch_ms=200_000 + i * 3, duration_ms=50 + i % 7) for i in range(400)]
    b = EventLogBuilder().executor("1", 4, 0).stage(0, tasks).stage(1, later).end(210_000)
    con = load(b, tmp_path)
    try:
        gaps = summaries(con)["timeline"]["idle_gaps"]
    finally:
        con.close()
    conc = chart_data(tmp_path)["concurrency"]
    assert len(conc) <= MAX_POINTS
    gap = max(gaps, key=lambda g: g["end_ms"] - g["start_ms"])
    held = [p for p in conc if p["t_ms"] <= gap["start_ms"]][-1]  # value through the gap
    assert held["running_tasks"] == 0


def test_summaries_from_a_cache_loaded_before_job_stages(tmp_path):
    import duckdb

    load(two_job_builder(), tmp_path).close()
    con = duckdb.connect(str(tmp_path / "events.duckdb"))
    try:
        con.execute("drop table job_stages")
        s = summaries(con)
    finally:
        con.close()
    assert [j["stage_ids"] for j in s["jobs"]] == [[], []]
    assert [(j["stage_count"], j["stage_ids_truncated"]) for j in s["jobs"]] == [(0, False)] * 2
    assert [st["job_id"] for st in s["stages"]] == [None, None, None]
    assert len(s["stages"]) == 3 and s["health"]["tasks"] == 25


def test_job_stage_ids_capped(tmp_path):
    # JobStart lists every ancestor stage (skipped ones too), so a late job can list many.
    n = MAX_JOB_STAGE_IDS + 7
    b = (EventLogBuilder().executor("1", 2, 0)
         .job(0, [0], 0, 10).stage(0, [TaskSpec()])
         .job(1, list(range(n - 1, -1, -1)), 20, 30).stage(n - 1, [TaskSpec(launch_ms=20)])
         .end(40))
    con = load(b, tmp_path)
    try:
        j0, j1 = summaries(con)["jobs"]
    finally:
        con.close()
    assert j1["stage_ids"] == list(range(MAX_JOB_STAGE_IDS))  # the lowest ids, in order
    assert (j1["stage_count"], j1["stage_ids_truncated"]) == (n, True)
    assert (j0["stage_ids"], j0["stage_count"], j0["stage_ids_truncated"]) == ([0], 1, False)
    # Stage 0 still belongs to job 0, and job 1 owns the one stage it ran.
    assert (j0["tasks"], j1["tasks"]) == (1, 1)


def test_unsupported_runs_save_no_summaries(tmp_path):
    streaming = real_shape().raw({"Event": "org.apache.spark.sql.streaming."
                                           "StreamingQueryListener$QueryStartedEvent",
                                  "id": "q", "runId": "r", "name": None})
    for name, builder in (("streaming", streaming), ("spark2", real_shape(spark_version="2.4.8"))):
        cache = tmp_path / name
        result = analyze(REF, FakeCollector(make_run(), builder), Config(), cache)
        assert result.unsupported_reason and not result.deep
        assert result.summaries == {}
        assert json.loads((cache / "result.json").read_text())["summaries"] == {}


def test_stage_rows_carry_capped_app_frames(tmp_path):
    stack = "\n".join([
        "org.apache.spark.sql.Dataset.count(Dataset.scala:3)",
        *(f"com.acme.Job$.$anonfun$step{i}$1(Job.scala:{i})" for i in range(1, 11))])
    con = load(EventLogBuilder().stage(0, [TaskSpec()], name="count at Job.scala:1",
                                       details=stack).end(10), tmp_path)
    try:
        (stage,) = summaries(con)["stages"]
    finally:
        con.close()
    assert [f["line"] for f in stage["app_frames"]] == list(range(1, 9))
    assert stage["app_frames"][0] == {"file": "Job.scala", "line": 1, "method": "step1",
                                      "class": "com.acme.Job"}
    assert stage["name"] == "count at Job.scala:1"
