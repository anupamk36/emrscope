from emrscope.parse.loader import load_event_log, open_db
from emrscope.parse.reader import discover_event_log_files
from tests.helpers.eventlog import EventLogBuilder, TaskSpec


def _load(tmp_path, b, **kw):
    p = b.write(tmp_path / "log")
    return load_event_log(discover_event_log_files(p), tmp_path / "e.duckdb", **kw)


def test_core_tables(tmp_path):
    b = (EventLogBuilder(app_name="DataClassifier").conf({"spark.executor.cores": "4"})
         .executor("1", 4, 1000).stage(0, [TaskSpec(duration_ms=2000, shuffle_read_bytes=10)] * 3)
         .stage_executor_metrics("1", 0, jvm_heap=3 * 2**30, jvm_offheap=2**28).end(10_000))
    r = _load(tmp_path, b)
    db = open_db(r.db_path)
    assert r.complete and r.app_name == "DataClassifier" and r.spark_version == "3.5.1"
    assert db.execute("select count(*) from tasks").fetchone()[0] == 3
    assert db.execute("select value from env_config where key='spark.executor.cores'").fetchone()[0] == "4"
    assert db.execute("select jvm_heap_peak from executor_peaks").fetchone()[0] == 3 * 2**30


def test_many_batches_preserve_rows(tmp_path):
    b = EventLogBuilder().executor("1", 4, 0).stage(0, [TaskSpec()] * 25_000).end(1)
    r = _load(tmp_path, b, batch_size=1_000)
    assert open_db(r.db_path).execute("select count(*) from tasks").fetchone()[0] == 25_000


def test_missing_cpu_time_is_null(tmp_path):
    r = _load(tmp_path, EventLogBuilder().executor("1", 4, 0).stage(0, [TaskSpec(cpu_ms=-1)]).end(1))
    assert open_db(r.db_path).execute("select cpu_ns from tasks").fetchone()[0] is None


def test_unknown_events_counted(tmp_path):
    r = _load(tmp_path, EventLogBuilder().raw({"Event": "com.vendor.Custom"}).end(1))
    assert r.unknown_events == 1


def test_incomplete_without_app_end(tmp_path):
    r = _load(tmp_path, EventLogBuilder().executor("1", 4, 0))
    assert r.complete is False


def test_streaming_detected(tmp_path):
    r = _load(tmp_path, EventLogBuilder().raw({"Event": "org.apache.spark.sql.streaming.StreamingQueryListener$QueryStartedEvent"}).end(1))
    assert r.is_streaming


def test_sql_plan_nodes_flattened(tmp_path):
    b = EventLogBuilder().sql(1, [("SortMergeJoin", "SortMergeJoin [id]"), ("FileScan parquet", "FileScan parquet PushedFilters: []")], 0, 5).end(9)
    names = [r[0] for r in open_db(_load(tmp_path, b).db_path).execute("select node_name from sql_plan_nodes").fetchall()]
    assert names == ["SortMergeJoin", "FileScan parquet"]


def test_executor_removal_jobs_stages(tmp_path):
    b = (EventLogBuilder().executor("1", 4, 100, removed_ms=900, reason="gone")
         .stage(0, [TaskSpec()], failure_reason="boom").job(0, [0], 5, 50, succeeded=False).end(1000))
    db = open_db(_load(tmp_path, b).db_path)
    assert db.execute("select removed_ms, removed_reason, cores from executors").fetchone() == (900, "gone", 4)
    assert db.execute("select succeeded from jobs").fetchone()[0] is False
    assert db.execute("select failure_reason, complete_ms from stages").fetchone() == ("boom", 1000)


def test_incomplete_stage_row_kept_without_completion(tmp_path):
    b = EventLogBuilder()
    b._events.append({"Event": "SparkListenerStageSubmitted",
                      "Stage Info": {"Stage ID": 3, "Stage Attempt ID": 0, "Stage Name": "s",
                                     "Number of Tasks": 2, "Submission Time": 7}})
    b.end(1)
    db = open_db(_load(tmp_path, b).db_path)
    assert db.execute("select num_tasks, submit_ms, complete_ms from stages").fetchone() == (2, 7, None)


def test_stale_tmp_removed_and_no_tmp_left(tmp_path):
    (tmp_path / "e.duckdb.tmp").write_text("junk")
    r = _load(tmp_path, EventLogBuilder().end(1))
    assert r.db_path.exists() and not (tmp_path / "e.duckdb.tmp").exists()


def _task_end(**over):
    ev = {"Event": "SparkListenerTaskEnd", "Stage ID": 0, "Stage Attempt ID": 0,
          "Task End Reason": {"Reason": "Success"},
          "Task Info": {"Task ID": 1, "Index": 0, "Attempt": 0, "Launch Time": 5,
                        "Executor ID": "1", "Finish Time": 15, "Failed": False, "Killed": False},
          "Task Metrics": {"Executor Run Time": 10, "Executor CPU Time": 7_000_000,
                           "JVM GC Time": 3, "Input Metrics": {"Bytes Read": 99},
                           "Disk Bytes Spilled": 42,
                           "Shuffle Read Metrics": {"Remote Bytes Read": 100,
                                                    "Local Bytes Read": 23, "Fetch Wait Time": 4}}}
    ev.update(over)
    return ev


def test_task_columns_and_shuffle_sum(tmp_path):
    db = open_db(_load(tmp_path, EventLogBuilder().raw(_task_end()).end(1)).db_path)
    row = db.execute("select run_ms, cpu_ns, gc_ms, input_bytes, disk_spill, failed, end_reason, "
                     "shuffle_read_bytes, shuffle_fetch_wait_ms, launch_ms, finish_ms from tasks").fetchone()
    assert row == (10, 7_000_000, 3, 99, 42, False, "Success", 123, 4, 5, 15)


def test_peak_is_max_across_sources(tmp_path):
    b = (EventLogBuilder().stage_executor_metrics("1", 0, jvm_heap=100, jvm_offheap=900)
         .raw(_task_end(**{"Task Executor Metrics": {"JVMHeapMemory": 500, "JVMOffHeapMemory": 50}}))
         .stage_executor_metrics("1", 1, jvm_heap=200, jvm_offheap=10).end(1))
    row = open_db(_load(tmp_path, b).db_path).execute(
        "select jvm_heap_peak, jvm_offheap_peak from executor_peaks").fetchall()
    assert row == [(500, 900)]


def test_plan_tree_three_levels_depth_first(tmp_path):
    def n(name, kids=()):
        return {"nodeName": name, "simpleString": name, "children": list(kids)}
    plan = n("A", [n("B", [n("C")]), n("D")])
    b = EventLogBuilder().raw({"Event": "org.apache.spark.sql.execution.ui.SparkListenerSQLExecutionStart",
                               "executionId": 1, "description": "d", "sparkPlanInfo": plan, "time": 0}).end(1)
    names = [r[0] for r in open_db(_load(tmp_path, b).db_path).execute(
        "select node_name from sql_plan_nodes").fetchall()]
    assert names == ["A", "B", "C", "D"]


def test_bad_types_do_not_abort_load(tmp_path):
    ev = _task_end()
    ev["Task Metrics"]["Executor Run Time"] = "12"
    ev["Task Metrics"]["JVM GC Time"] = 3.0
    ev["Task Metrics"]["Result Size"] = {"weird": 1}
    ev["Task Info"]["Failed"] = 1
    db = open_db(_load(tmp_path, EventLogBuilder().raw(ev).end(1)).db_path)
    assert db.execute("select run_ms, gc_ms, result_size, failed from tasks").fetchone() == (12, 3, None, True)


def test_truncated_gz_is_incomplete_but_keeps_rows(tmp_path):
    b = EventLogBuilder().executor("1", 4, 0).stage(0, [TaskSpec()] * 50).end(1)
    p = b.write(tmp_path / "log", compression="gz")
    data = p.read_bytes()
    p.write_bytes(data[: int(len(data) * 0.8)])
    r = load_event_log([p], tmp_path / "e.duckdb")
    assert r.complete is False
    n = open_db(r.db_path).execute("select count(*) from tasks").fetchone()[0]
    assert 0 < n < 50


def test_inprogress_with_app_end_is_incomplete(tmp_path):
    p = EventLogBuilder().end(1).write(tmp_path / "log")
    q = p.with_name(p.name + ".inprogress")
    p.rename(q)
    assert load_event_log([q], tmp_path / "e.duckdb").complete is False


def test_half_line_counts_malformed(tmp_path):
    p = EventLogBuilder().end(1).write(tmp_path / "log")
    with open(p, "ab") as f:
        f.write(b'{"Event": "SparkListenerJobS')
    r = load_event_log([p], tmp_path / "e.duckdb")
    assert r.malformed_lines == 1 and r.complete is True


def test_crash_leaves_no_db_or_tmp(tmp_path, monkeypatch):
    import emrscope.parse.loader as L

    def boom(*a, **k):
        raise RuntimeError("boom")
    monkeypatch.setattr(L, "_flush", boom)
    import pytest
    with pytest.raises(RuntimeError):
        _load(tmp_path, EventLogBuilder().raw(_task_end()).end(1))
    assert not (tmp_path / "e.duckdb").exists() and not (tmp_path / "e.duckdb.tmp").exists()


def test_string_numerics_become_null_or_sum(tmp_path):
    ev = _task_end()
    ev["Task Metrics"]["Executor CPU Time"] = "abc"
    ev["Task Metrics"]["Shuffle Read Metrics"]["Remote Bytes Read"] = "5"
    ev["Task Executor Metrics"] = {"JVMHeapMemory": "oops", "JVMOffHeapMemory": 7}
    b = (EventLogBuilder().stage_executor_metrics("1", 0, jvm_heap=100, jvm_offheap=1)
         .raw(ev).end(1))
    db = open_db(_load(tmp_path, b).db_path)
    assert db.execute("select cpu_ns, shuffle_read_bytes from tasks").fetchone() == (None, 28)
    assert db.execute("select jvm_heap_peak, jvm_offheap_peak from executor_peaks").fetchone() == (100, 7)


def test_bad_id_event_skipped_and_counted(tmp_path):
    ev = _task_end(**{"Stage ID": [1]})
    ev2 = _task_end()
    ev2["Task Info"] = {**ev2["Task Info"], "Executor ID": ["x"]}
    b = (EventLogBuilder().raw({"Event": "SparkListenerJobStart", "Job ID": [1]})
         .raw(ev2).raw(_task_end()).end(1))
    r = _load(tmp_path, b)
    assert r.bad_events == 2 and r.complete
    assert open_db(r.db_path).execute("select count(*) from tasks").fetchone()[0] == 1


def test_false_strings_are_false(tmp_path):
    ev = _task_end()
    ev["Task Info"] = {**ev["Task Info"], "Failed": "false", "Killed": "0"}
    db = open_db(_load(tmp_path, EventLogBuilder().raw(ev).end(1)).db_path)
    assert db.execute("select failed, killed from tasks").fetchone() == (False, False)


def test_rejected_batch_drops_only_bad_rows_and_never_retries_per_event(tmp_path, monkeypatch):
    import emrscope.parse.loader as loader

    real, calls = loader._insert, []

    def insert(con, table, rows):
        calls.append(len(rows))
        if table == "tasks" and any(r[3] == 7 for r in rows):  # task index 7 is "bad"
            raise ValueError("arrow rejected a value")
        real(con, table, rows)

    monkeypatch.setattr(loader, "_insert", insert)
    b = EventLogBuilder().executor("1", 4, 0).stage(0, [TaskSpec()] * 100).end(1)
    r = _load(tmp_path, b, batch_size=10)
    db = open_db(r.db_path)
    assert r.bad_rows == 1 and r.bad_events == 0 and r.complete
    assert db.execute("select count(*) from tasks").fetchone()[0] == 99
    task_calls = len(calls) - 7  # the seven small tables insert once each
    assert task_calls <= 10 + 2 * 4 + 1  # ten batches, one bisected (log2 10 ~ 4 levels)


def test_loader_keeps_stage_call_stack(tmp_path):
    import duckdb

    from emrscope.summaries import summaries

    stack = "org.apache.spark.rdd.RDD.count(RDD.scala:1)\ncom.acme.Job$.run(Job.scala:7)"
    long = "\n".join(f"com.acme.Deep.f{i}(Deep.scala:{i})" for i in range(1, 2000))
    b = (EventLogBuilder().executor("1", 4, 0)
         .stage(0, [TaskSpec()], name="count at Job.scala:7", details=stack)
         .stage(1, [TaskSpec()], name="save at Old.scala:3")
         .stage(2, [TaskSpec()], name="deep at Deep.scala:1", details=long)
         .stage(3, [TaskSpec()], name="late at Late.scala:4", details=stack))
    for ev in b.events():  # stage 3 reports Details only when it completes
        if ev["Event"] == "SparkListenerStageSubmitted" and ev["Stage Info"]["Stage ID"] == 3:
            ev["Stage Info"]["Details"] = ""
    r = _load(tmp_path, b.end(10))
    db = open_db(r.db_path)
    rows = dict(db.execute("select stage_id, call_stack from stages").fetchall())
    assert rows[0] == stack and rows[1] is None and rows[3] == stack
    assert len(rows[2]) <= 16 * 1024 and rows[2].endswith(")")  # cut at a whole frame
    assert long.startswith(rows[2])
    stages = {s["stage_id"]: s for s in summaries(db)["stages"]}
    db.close()
    assert stages[0]["app_frames"] == [
        {"file": "Job.scala", "line": 7, "method": "run", "class": "com.acme.Job"}]
    assert stages[0]["name"] == "count at Job.scala:7"
    assert len(stages[2]["app_frames"]) == 8
    # A cache loaded before call_stack existed falls back to the stage-name call site.
    con = duckdb.connect(str(r.db_path))
    try:
        con.execute("alter table stages drop column call_stack")
        old = {s["stage_id"]: s for s in summaries(con)["stages"]}
    finally:
        con.close()
    assert old[0]["app_frames"] == [{"file": "Job.scala", "line": 7, "method": None, "class": None}]
    assert old[1]["app_frames"] == [{"file": "Old.scala", "line": 3, "method": None, "class": None}]
