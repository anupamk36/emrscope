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


def test_incomplete_stage_row_and_truncated(tmp_path):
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
