"""SQL-plan rules Q001-Q004 over sql_plan_nodes."""
from __future__ import annotations

import re

from .base import AnalysisContext, Finding, Severity, rule

CAP = 5
EVIDENCE_MAX = 200

_SCAN = "(strpos(node_name, 'FileScan') > 0 or strpos(simple_string, 'FileScan') > 0)"
_TABLE = re.compile(r"FileScan\s+\S+\s+([^\[\s,]+)")
_LOCATION = re.compile(r"Location:\s*([^,]+)")


def _rows(ctx: AnalysisContext, sql: str, params: list | None = None) -> list[tuple]:
    return ctx.db.execute(sql, params or []).fetchall()


def _fragment(s: str) -> str:
    parts = []
    if m := _TABLE.search(s):
        parts.append(m.group(1))
    if m := _LOCATION.search(s):
        parts.append(m.group(1).strip())
    return (" ".join(parts) or s)[:EVIDENCE_MAX]


@rule("Q001", "sql")
def cartesian_join(ctx):
    rows = _rows(ctx, """
        select node_name, list(distinct execution_id order by execution_id) from sql_plan_nodes
        where node_name in ('CartesianProduct', 'BroadcastNestedLoopJoin')
        group by node_name order by node_name""")
    return [Finding(
        "Q001", "sql", Severity.CRITICAL, "Cartesian join",
        f"{name} in SQL execution(s) {', '.join(map(str, execs))}; every row on one side "
        "is compared with every row on the other.",
        "Add an equi-join condition, or make sure one side is tiny and broadcast.",
        evidence={"node": name, "execution_ids": [int(e) for e in execs]})
        for name, execs in rows]


@rule("Q002", "sql")
def smj_without_aqe(ctx):
    if str(ctx.conf.get("spark.sql.adaptive.enabled", "")).strip().lower() != "false":
        return []
    rows = _rows(ctx, """
        select list(distinct execution_id order by execution_id) from sql_plan_nodes
        where node_name = 'SortMergeJoin' having count(*) > 0""")
    if not rows:
        return []
    execs = [int(e) for e in rows[0][0]]
    return [Finding(
        "Q002", "sql", Severity.INFO, "Sort-merge join without AQE",
        f"SortMergeJoin in SQL execution(s) {', '.join(map(str, execs))} with AQE disabled, "
        "so small join sides cannot be converted to broadcast at runtime.",
        "Enable AQE (spark.sql.adaptive.enabled=true) so small sides convert to broadcast "
        "at runtime, or raise spark.sql.autoBroadcastJoinThreshold.",
        evidence={"execution_ids": execs},
        config_changes={"spark.sql.adaptive.enabled": "true"})]


@rule("Q003", "sql")
def scan_without_pushdown(ctx):
    rows = _rows(ctx, f"""
        select execution_id, simple_string from sql_plan_nodes
        where {_SCAN} and strpos(simple_string, 'PushedFilters: []') > 0
          and strpos(simple_string, 'PartitionFilters: []') > 0
        order by execution_id, simple_string, node_name""")  # total order: dedup/cap stable
    out, seen = [], set()
    for eid, s in rows:
        frag = _fragment(s)
        if frag in seen:
            continue
        seen.add(frag)
        out.append(Finding(
            "Q003", "sql", Severity.WARNING, "File scan without filter pushdown",
            f"SQL execution {eid} scans {frag} with no pushed or partition filters, so "
            "every file is read in full.",
            "Filter on partition columns and on columns the file format can push down "
            "(e.g. Parquet min/max), or partition the table on common filter columns.",
            evidence={"execution_id": int(eid), "scan": frag}))
        if len(out) >= CAP:
            break
    return out


@rule("Q004", "sql")
def row_based_format(ctx):
    rows = _rows(ctx, f"""
        select fmt, count(*), list(distinct execution_id order by execution_id) from (
          select execution_id,
                 regexp_extract(simple_string, 'FileScan (csv|json|text)\\b', 1) fmt
          from sql_plan_nodes where {_SCAN})
        where fmt <> '' group by fmt order by fmt""")
    return [Finding(
        "Q004", "sql", Severity.INFO, "Row-based input format",
        f"{n} scan(s) read {fmt.upper()} (SQL execution(s) {', '.join(map(str, execs))}); "
        "row-based formats cannot prune columns or skip row groups.",
        "Convert hot inputs to a columnar format such as Parquet or ORC.",
        evidence={"format": fmt, "scans": int(n), "execution_ids": [int(e) for e in execs]})
        for fmt, n, execs in rows]
