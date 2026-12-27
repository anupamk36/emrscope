import pytest
from fastapi.testclient import TestClient

import emrscope.api.app as api
from emrscope.analyze import DB_NAME
from emrscope.model import Platform, RunRef
from emrscope.parse.loader import load_event_log
from emrscope.parse.reader import discover_event_log_files
from emrscope.results import save_result
from tests.helpers.eventlog import EventLogBuilder, TaskSpec
from tests.test_results import make_result

REF = RunRef(Platform.PROVISIONED, "j-ABC", "s-XYZ")
HEADERS = {"X-Emrscope": "1"}
REFRESH_HINT = "Re-analyse with Refresh to see the call stack and S3 paths"
N_TASKS = 5000
# run_ms cycles through 1..997 ms, plus one slow task per thousand.
RUN_MS = [1 + (i * 7) % 997 + (5000 + i if i % 1000 == 999 else 0) for i in range(N_TASKS)]


@pytest.fixture
def client(tmp_path, monkeypatch):
    monkeypatch.setenv("EMRSCOPE_HOME", str(tmp_path / "home"))
    root = tmp_path / "cache"
    root.mkdir()
    c = TestClient(api.create_app(root, web_dir=tmp_path / "noweb"),
                   base_url="http://127.0.0.1", headers=HEADERS)
    return c, root


def build_cache(cache_dir):
    tasks = [TaskSpec(executor_id=str(i % 2 + 1), launch_ms=i, duration_ms=RUN_MS[i],
                      input_bytes=i * 100, shuffle_read_bytes=i, disk_spill=i % 3,
                      failed=i == 4999)
             for i in range(N_TASKS)]
    b = (EventLogBuilder().executor("1", 4, 0).executor("2", 4, 0)
         .stage(0, [TaskSpec()], name="first")
         .stage(7, tasks[:10], name="big", attempt=0, failure_reason="boom user@example.com")
         .stage(7, tasks, name="big", attempt=1)
         .end(20_000))
    src = b.write(cache_dir / "eventlog")
    load_event_log(discover_event_log_files(src), cache_dir / DB_NAME)
    save_result(make_result(REF), cache_dir)


def test_drilldown_histogram_scatter_slowest(client):
    c, root = client
    build_cache(root / REF.key)
    r = c.get(f"/api/results/{REF.key}/stages/7")
    assert r.status_code == 200, r.text
    body = r.json()
    assert body["stage"] == {"stage_id": 7, "attempt": 1, "name": "big", "tasks": N_TASKS}
    first, latest = body["attempts"]
    assert first == {"attempt": 0, "status": "failed", "failure_reason": "boom ***@***",
                     "tasks": 10, "failed_tasks": 0, "duration_ms": 9 + RUN_MS[9]}
    assert latest["attempt"] == 1 and latest["status"] == "succeeded"
    assert latest["tasks"] == N_TASKS and latest["failed_tasks"] == 1
    assert body["retry_overhead_ms"] == first["duration_ms"]

    bins = body["histogram"]["bins"]
    assert len(bins) == 30
    assert sum(b["count"] for b in bins) == N_TASKS  # the latest attempt only
    assert bins[0]["lo"] == 1 and bins[-1]["hi"] == max(RUN_MS)
    assert all(a["hi"] == b["lo"] for a, b in zip(bins, bins[1:]))

    scatter = body["scatter"]
    assert scatter["sampled"] is True
    assert 0 < len(scatter["points"]) <= 2000
    assert set(scatter["points"][0]) == {"run_ms", "input_or_shuffle_bytes"}
    p0 = scatter["points"][0]  # task 0 of attempt 1 is sampled first (every k-th by task_id)
    assert p0 == {"run_ms": 1, "input_or_shuffle_bytes": 0}

    slow = body["slowest"]
    assert len(slow) == 20
    keys = [(-t["run_ms"], t["task_id"]) for t in slow]
    assert keys == sorted(keys)
    assert slow[0]["run_ms"] == max(RUN_MS)
    assert set(slow[0]) == {"task_id", "index", "attempt", "executor_id", "host", "run_ms",
                            "gc_ms", "input_bytes", "shuffle_read_bytes",
                            "shuffle_write_bytes", "memory_spill_bytes", "disk_spill_bytes",
                            "failed", "end_reason"}
    assert slow[0]["host"] == f"host-{slow[0]['executor_id']}"
    assert slow[0]["failed"] is True and slow[0]["end_reason"] == "ExceptionFailure"
    # Deterministic.
    assert c.get(f"/api/results/{REF.key}/stages/7").json() == body


def test_drilldown_small_stage_is_not_sampled(client):
    c, root = client
    build_cache(root / REF.key)
    body = c.get(f"/api/results/{REF.key}/stages/0").json()
    assert len(body["attempts"]) == 1 and body["retry_overhead_ms"] == 0
    assert body["scatter"]["sampled"] is False and len(body["scatter"]["points"]) == 1
    assert len(body["histogram"]["bins"]) == 30
    assert sum(b["count"] for b in body["histogram"]["bins"]) == 1


def test_drilldown_404_without_cache(client):
    c, root = client
    save_result(make_result(REF), root / REF.key)  # a result, but no events.duckdb
    r = c.get(f"/api/results/{REF.key}/stages/7")
    assert r.status_code == 404
    assert r.json() == {"error": "Re-analyse to see task detail", "hint": None, "kind": None}


def test_drilldown_unknown_stage_404(client):
    c, root = client
    build_cache(root / REF.key)
    r = c.get(f"/api/results/{REF.key}/stages/99")
    assert r.status_code == 404 and r.json()["error"]


def test_drilldown_traversal_404(client):
    c, root = client
    build_cache(root.parent)  # an events.duckdb one level above the cache root
    for key in ("%2E%2E", "..%2Fhome", "%2E", "a%20b"):
        r = c.get(f"/api/results/{key}/stages/7")
        assert r.status_code == 404, key
        assert r.headers["content-type"].startswith("application/json"), key


def test_drilldown_needs_header_and_local_host(client):
    c, root = client
    build_cache(root / REF.key)
    url = f"/api/results/{REF.key}/stages/7"
    assert c.get(url, headers={"X-Emrscope": ""}).status_code == 403
    assert c.get(url, headers={"Host": "evil.example.com"}).status_code == 400


FORMATTED_PLAN = """\
== Physical Plan ==
Execute InsertIntoHadoopFsRelationCommand (3)
+- WriteFiles (2)
   +- Scan json  (1)


(1) Scan json
Output [1]: [a#1]
Batched: false
Location: InMemoryFileIndex [s3://landing/fhir]
ReadSchema: struct<a:string>

(3) Execute InsertIntoHadoopFsRelationCommand
Input [1]: [a#1]
Arguments: s3://classified/batch, false, JSON, [path=s3://classified/batch/], Overwrite, [a]
"""


def test_stage_io_paths_reads_writes_capped(client, tmp_path):
    import duckdb

    from emrscope.api.drilldown import stage_io_paths

    scans = [("Scan parquet ", f"FileScan parquet [a#1] Batched: true, Format: Parquet, "
              f"Location: InMemoryFileIndex(1 paths)[s3a://in/p{i:02}], ReadSchema: struct<a:int>")
             for i in range(25)]
    nodes = [("Execute InsertIntoHadoopFsRelationCommand",
              "Execute InsertIntoHadoopFsRelationCommand s3://out/x, false, Parquet, "
              "[path=s3://out/x/], Overwrite, [a]"),
             ("Execute SaveIntoDataSourceCommand",
              "Execute SaveIntoDataSourceCommand org.acme.Sink, Map(path -> hdfs:///tmp/y), Append"),
             ("Exchange", "Exchange hashpartitioning(a#1, 200)"), *scans]
    stack = "org.apache.spark.sql.DataFrameWriter.save(DataFrameWriter.scala:244)\n" \
            "com.acme.IO$.sink(IO.scala:21)"
    b = (EventLogBuilder().executor("1", 4, 0)
         .stage(0, [TaskSpec()], name="save at IO.scala:21", details=stack, sql_id=5)
         .stage(1, [TaskSpec()], name="load at IO.scala:9", sql_id=6)
         .stage(2, [TaskSpec()], name="count at IO.scala:3")
         .sql(5, nodes, 0, 10).sql(6, [("Scan json ", "FileScan json")], 0, 10)
         .sql(7, [("Scan json ", "FileScan json Location: InMemoryFileIndex[s3://other/z]")], 0, 10))
    for ev in b.events():
        if ev.get("executionId") == 6 and "physicalPlanDescription" in ev:
            ev["physicalPlanDescription"] = FORMATTED_PLAN
    c, root = client
    cache = root / REF.key
    load_event_log(discover_event_log_files(b.end(20).write(cache / "eventlog")), cache / DB_NAME)
    save_result(make_result(REF), cache)
    con = duckdb.connect(str(cache / DB_NAME), read_only=True)
    try:
        paths = stage_io_paths(con, 0)
        assert paths["scope"] == "sql_execution" and paths["truncated"] is True
        assert paths["reads"] == [f"s3a://in/p{i:02}" for i in range(20)]
        assert paths["writes"] == ["hdfs:///tmp/y", "s3://out/x"]
        # Formatted plans: the section header says what an Arguments line is.
        assert stage_io_paths(con, 1) == {"reads": ["s3://landing/fhir"],
                                          "writes": ["s3://classified/batch"],
                                          "read_prefixes": [], "write_prefixes": [],
                                          "scope": "sql_execution", "truncated": False}
        # No SQL execution: nothing, and nothing from other executions.
        assert stage_io_paths(con, 2) == {"reads": [], "writes": [], "read_prefixes": [],
                                          "write_prefixes": [], "scope": "sql_execution",
                                          "truncated": False}
    finally:
        con.close()
    body = c.get(f"/api/results/{REF.key}/stages/0").json()
    assert body["io_paths"]["writes"] == ["hdfs:///tmp/y", "s3://out/x"]
    assert body["app_frames"] == [{"file": "IO.scala", "line": 21, "method": "sink",
                                   "class": "com.acme.IO"}]
    # A cache from before stage_sql and call_stack still answers.
    con = duckdb.connect(str(cache / DB_NAME))
    try:
        con.execute("drop table stage_sql")
        con.execute("alter table stages drop column call_stack")
    finally:
        con.close()
    body = c.get(f"/api/results/{REF.key}/stages/0").json()
    assert body["io_paths"] == {"reads": [], "writes": [], "read_prefixes": [],
                                "write_prefixes": [], "scope": "sql_execution",
                                "truncated": False, "hint": REFRESH_HINT}
    assert body["app_frames"] == [{"file": "IO.scala", "line": 21, "method": None, "class": None}]


# ---- final fix 2 -------------------------------------------------------------------------


def _io_cache(cache, nodes, stack=""):
    b = (EventLogBuilder().executor("1", 4, 0)
         .stage(0, [TaskSpec()], name="save at IO.scala:21", details=stack, sql_id=5)
         .sql(5, nodes, 0, 10))
    load_event_log(discover_event_log_files(b.end(20).write(cache / "eventlog")), cache / DB_NAME)
    save_result(make_result(REF), cache)


def _paths(cache):
    import duckdb

    from emrscope.api.drilldown import stage_io_paths

    con = duckdb.connect(str(cache / DB_NAME), read_only=True)
    try:
        return stage_io_paths(con, 0)
    finally:
        con.close()


def test_stage_io_paths_reports_spark_shortened_paths_as_prefixes(client):
    c, root = client
    cache = root / REF.key
    _io_cache(cache, [
        ("Execute InsertIntoHadoopFsRelationCommand",
         ("Execute InsertIntoHadoopFsRelationCommand s3://out/batch/classified/entity=pati..., "
          "false, JSON, [path=s3://out/batch/classified/entity=pati...], Overwrite")),
        ("Scan parquet ", ("FileScan parquet [a#1] Batched: true, Format: Parquet, "
                           "Location: InMemoryFileIndex(1 paths)[s3://bucket/data/year=2026/mon...], "
                           "ReadSchema: struct<a:int>")),
        ("Scan parquet ", ("FileScan parquet [b#2] Location: InMemoryFileIndex(2 paths)"
                           "[s3://full/a, s3://full/b...]")),
        # A prefix of a path that is also listed in full adds nothing.
        ("Scan json ", "FileScan json Location: InMemoryFileIndex[s3://full/...]"),
    ])
    paths = _paths(cache)
    assert paths["reads"] == ["s3://full/a"]
    assert paths["read_prefixes"] == ["s3://bucket/data/year=2026/mon", "s3://full/b"]
    assert paths["writes"] == [] and paths["write_prefixes"] == ["s3://out/batch/classified/entity=pati"]
    assert not any(p.endswith("...") for k in ("reads", "writes", "read_prefixes",
                                               "write_prefixes") for p in paths[k])
    body = c.get(f"/api/results/{REF.key}/stages/0").json()
    assert body["io_paths"]["read_prefixes"] == paths["read_prefixes"]


def test_stage_io_paths_are_redacted(client):
    _, root = client
    cache = root / REF.key
    _io_cache(cache, [
        ("Scan json ", ("FileScan json Location: InMemoryFileIndex"
                        "[s3a://AKIAIOSFODNN7EXAMPLE:hunter2@bucket/in, s3a://u:pw@b/long...]")),
    ])
    paths = _paths(cache)
    assert "hunter2" not in str(paths) and "AKIAIOSFODNN7EXAMPLE" not in str(paths)
    assert ":pw@" not in str(paths)
    assert paths["reads"] == ["s3a://***@bucket/in"] and paths["read_prefixes"] == ["s3a://***@b/long"]


def test_drilldown_hints_refresh_for_a_cache_from_an_older_loader(client):
    import duckdb

    c, root = client
    cache = root / REF.key
    _io_cache(cache, [("Execute InsertIntoHadoopFsRelationCommand",
                       "Execute InsertIntoHadoopFsRelationCommand s3://out/x, false, Parquet")],
              stack="com.acme.IO$.sink(IO.scala:21)")
    body = c.get(f"/api/results/{REF.key}/stages/0").json()
    assert "source_hint" not in body and "hint" not in body["io_paths"]
    con = duckdb.connect(str(cache / DB_NAME))
    try:
        con.execute("drop table stage_sql")
        con.execute("alter table stages drop column call_stack")
    finally:
        con.close()
    body = c.get(f"/api/results/{REF.key}/stages/0").json()
    assert body["source_hint"] == REFRESH_HINT
    assert body["io_paths"]["hint"] == REFRESH_HINT
    assert body["app_frames"] == [{"file": "IO.scala", "line": 21, "method": None, "class": None}]


@pytest.mark.parametrize("n", [1, 3])
def test_drilldown_histogram_puts_a_zero_spread_stage_in_the_first_bin(client, n):
    c, root = client
    cache = root / REF.key
    b = EventLogBuilder().executor("1", 4, 0).stage(
        0, [TaskSpec(duration_ms=501) for _ in range(n)], name="one").end(2000)
    load_event_log(discover_event_log_files(b.write(cache / "eventlog")), cache / DB_NAME)
    save_result(make_result(REF), cache)
    bins = c.get(f"/api/results/{REF.key}/stages/0").json()["histogram"]["bins"]
    assert len(bins) == 30
    assert bins[0]["count"] == n and bins[0]["lo"] == 501
    assert all(b["count"] == 0 for b in bins[1:])
