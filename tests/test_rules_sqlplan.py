from emrscope.rules.base import Severity, run_rules
from tests.helpers.eventlog import EventLogBuilder
from tests.rules_helpers import ctx_from

PUSHED = ("FileScan parquet db.events[id#1,ts#2] Batched: true, DataFilters: [isnotnull(id#1)], "
          "Format: Parquet, Location: InMemoryFileIndex(1 paths)[s3://bkt/events], "
          "PartitionFilters: [isnotnull(dt#3)], PushedFilters: [IsNotNull(id)], ReadSchema: struct<id:int>")
NO_PUSH = ("FileScan parquet db.events[id#1,ts#2] Batched: true, DataFilters: [], "
           "Format: Parquet, Location: InMemoryFileIndex(1 paths)[s3://bkt/events], "
           "PartitionFilters: [], PushedFilters: [], ReadSchema: struct<id:int>")


def ids(tmp_path, nodes, conf=None):
    b = EventLogBuilder().sql(1, nodes, 0, 5).end(9)
    findings, errors = run_rules(ctx_from(b, tmp_path, conf=conf))
    assert errors == []
    return {f.rule_id: f for f in findings}


def test_q001_cartesian(tmp_path):
    f = ids(tmp_path, [("Project", "Project [id]"), ("CartesianProduct", "CartesianProduct")])["Q001"]
    assert f.severity == Severity.CRITICAL and f.category == "sql"
    assert "Q001" in ids(tmp_path / "b", [("BroadcastNestedLoopJoin", "BroadcastNestedLoopJoin BuildRight")])


def test_q001_quiet(tmp_path):
    assert "Q001" not in ids(tmp_path, [("BroadcastHashJoin", "BroadcastHashJoin [id]")])


def test_q002_smj_without_aqe(tmp_path):
    nodes = [("SortMergeJoin", "SortMergeJoin [id], [id], Inner")]
    f = ids(tmp_path, nodes, {"spark.sql.adaptive.enabled": "false"})["Q002"]
    assert f.severity == Severity.INFO
    assert "spark.sql.autoBroadcastJoinThreshold" in f.recommendation
    assert "Q002" not in ids(tmp_path / "b", nodes, {"spark.sql.adaptive.enabled": "true"})
    assert "Q002" not in ids(tmp_path / "c", [("BroadcastHashJoin", "BroadcastHashJoin [id]")],
                             {"spark.sql.adaptive.enabled": "false"})


def test_q003_scan_without_pushdown(tmp_path):
    f = ids(tmp_path, [("Scan parquet db.events", NO_PUSH)])["Q003"]
    assert f.severity == Severity.WARNING
    frag = f.evidence["scan"]
    assert "db.events" in frag and len(frag) <= 200


def test_q003_evidence_truncated(tmp_path):
    long = NO_PUSH.replace("s3://bkt/events", "s3://bkt/" + "x" * 400)
    f = ids(tmp_path, [("Scan parquet db.events", long)])["Q003"]
    assert len(f.evidence["scan"]) <= 200


def test_q003_quiet(tmp_path):
    assert "Q003" not in ids(tmp_path, [("Scan parquet db.events", PUSHED)])
    # Case-sensitive: lowercase "filescan" is not a FileScan node.
    assert "Q003" not in ids(tmp_path / "b", [("x", NO_PUSH.replace("FileScan", "filescan"))])


def test_q004_row_based_format(tmp_path):
    f = ids(tmp_path, [("Scan csv", "FileScan csv [a#1] Batched: false, PushedFilters: [IsNotNull(a)]")])["Q004"]
    assert f.severity == Severity.INFO
    assert "Q004" in ids(tmp_path / "j", [("Scan json", "FileScan json [a#1]")])
    assert "Q004" in ids(tmp_path / "t", [("Scan text", "FileScan text [value#1]")])


def test_q004_quiet(tmp_path):
    assert "Q004" not in ids(tmp_path, [("Scan parquet db.events", PUSHED)])


def _scan(table, schema="struct<id:int>"):
    return (f"FileScan parquet {table}[id#1] Batched: true, DataFilters: [], Format: Parquet, "
            f"Location: InMemoryFileIndex(1 paths)[s3://bkt/{table}], PartitionFilters: [], "
            f"PushedFilters: [], ReadSchema: {schema}")


def test_q003_dedup_and_cap_are_deterministic(tmp_path):
    # One execution, 6 distinct unfiltered scans plus a duplicate db.t3 fragment, inserted
    # out of order. Ties on execution_id are broken by simple_string, so the first 5
    # distinct fragments in that order survive and db.t5 is cut by the cap.
    nodes = [("Scan parquet db.t5", _scan("db.t5")),
             ("Scan parquet db.t3", _scan("db.t3", "struct<id:int,x:int>")),
             ("Scan parquet db.t1", _scan("db.t1")),
             ("Scan parquet db.t4", _scan("db.t4")),
             ("Scan parquet db.t0", _scan("db.t0")),
             ("Scan parquet db.t3", _scan("db.t3")),
             ("Scan parquet db.t2", _scan("db.t2"))]
    b = EventLogBuilder().sql(1, nodes, 0, 5).end(9)
    findings, errors = run_rules(ctx_from(b, tmp_path))
    assert errors == []
    got = [(f.evidence["execution_id"], f.evidence["scan"]) for f in findings if f.rule_id == "Q003"]
    assert got == [(1, f"db.t{i} InMemoryFileIndex(1 paths)[s3://bkt/db.t{i}]") for i in range(5)]
