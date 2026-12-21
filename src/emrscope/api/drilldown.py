"""Attempt history and latest-attempt task detail from a run's cached events.duckdb.

DuckDB limits task detail to 30 bins, MAX_POINTS sampled points and the SLOWEST tasks.
The stage's application call chain and the storage paths of its SQL execution come along;
neither is stored in result.json.
"""
from __future__ import annotations

import re
from pathlib import Path

from emrscope.analyze import DB_NAME
from emrscope.api.source import stage_frames
from emrscope.parse.loader import open_db
from emrscope.redact import redact_text
from emrscope.rules.metrics import LATEST_STAGE_ATTEMPTS, json_number
from emrscope.summaries import _has_column, call_stacks

BINS = 30
MAX_POINTS = 2000
SLOWEST = 20
MAX_IO_PATHS = 20  # per list
MAX_IO_EXECUTIONS = 5  # SQL executions read per stage (normally one)
# For a cache loaded before stage_sql and stages.call_stack existed (analyze.py rebuilds it
# from the local event log on the next analysis, or a Refresh downloads it again).
REFRESH_HINT = "Re-analyse with Refresh to see the call stack and S3 paths"
# Spark shortens long scan metadata (spark.sql.maxMetadataStringLength, default 100) and
# ends it with "...": such a URI is only a prefix of the real path.
_SHORTENED = "..."

_URI = r"""(?:s3a?|s3n|hdfs|file)://[^\s,\]\)\}'"]+"""
_WRITE = re.compile(r"InsertIntoHadoopFsRelationCommand|SaveIntoDataSourceCommand|WriteFiles|"
                    r"CreateDataSourceTableAsSelectCommand|AppendData|OverwriteByExpression")
_READ = re.compile(r"Scan\b|Location:|InMemoryFileIndex")
_PATH_OPTION = re.compile(r"\bpath\s*(?:=|->)")  # a writer's path option, outside any scan
# Formatted plans ("(3) Execute InsertIntoHadoopFsRelationCommand") describe each node in a
# section; an "Arguments:" line inside it is classified by the section header.
_SECTION = r"^\(\d+\) "

_PLAN_NODES = """
select node_name, simple_string from sql_plan_nodes
where list_contains($ids, execution_id) and regexp_matches(simple_string, $uri)
order by execution_id, node_name, simple_string
"""
# Only the lines of these executions' plan text that hold a URI reach Python, each with the
# header of the formatted-plan section it sits in.
_PLAN_LINES = """
with lines as (
  select execution_id, unnest(range(len(parts))) n, unnest(parts) line
  from (select execution_id, string_split(physical_plan, chr(10)) parts
        from sql_executions where list_contains($ids, execution_id)
          and physical_plan is not null)),
tagged as (
  select execution_id, n, line,
         last_value(case when regexp_matches(line, $section) then line end ignore nulls)
           over (partition by execution_id order by n
                 rows between unbounded preceding and current row) header
  from lines)
select line, header from tagged where regexp_matches(line, $uri)
order by execution_id, n
"""

# The latest attempt of one stage (the same choice as api/charts.py and summaries.py).
_STAGE = f"select stage_id, attempt_id, name from ({LATEST_STAGE_ATTEMPTS}) where stage_id = ?"

_ATTEMPTS = """
select attempt_id, submit_ms, complete_ms, failure_reason,
       coalesce(task_count, 0), coalesce(failed_count, 0)
from stages left join (
    select stage_attempt, count(*) task_count, count(*) filter (where failed) failed_count
    from tasks where stage_id = $sid group by stage_attempt
) t on t.stage_attempt is not distinct from stages.attempt_id
where stage_id = $sid order by attempt_id nulls first
"""

_TASKS = "from tasks where stage_id = $sid and stage_attempt = $att"

_HISTOGRAM = f"""
with t as (select run_ms {_TASKS} and run_ms is not null),
r as (select min(run_ms) lo, max(run_ms) hi, count(*) n from t),
w as (select lo, hi, (hi - lo) / {BINS} width, n from r),
-- A stage whose tasks all ran equally long (width 0) has them all in the first bin.
b as (select case when w.width > 0
                  then least(cast(floor((t.run_ms - w.lo) / w.width) as bigint), {BINS - 1})
                  else 0 end bin
      from t, w)
select g.i, w.lo + g.i * coalesce(nullif(w.width, 0), 1.0 / {BINS}),
       case when g.i = {BINS - 1} and w.width > 0 then w.hi
            else w.lo + (g.i + 1) * coalesce(nullif(w.width, 0), 1.0 / {BINS}) end,
       count(b.bin)
from w, range({BINS}) g(i) left join b on b.bin = g.i
where w.n > 0
group by g.i, w.lo, w.hi, w.width
order by g.i
"""

# Every k-th task by task_id, k chosen so at most MAX_POINTS remain.
_SCATTER = f"""
with t as (select task_id, run_ms,
                  coalesce(input_bytes, 0) + coalesce(shuffle_read_bytes, 0) bytes,
                  row_number() over (order by task_id) - 1 rn,
                  count(*) over () n
           {_TASKS} and run_ms is not null)
select run_ms, bytes from t
where rn % greatest(cast(ceil(n / {MAX_POINTS}) as bigint), 1) = 0
order by task_id
"""

_SLOWEST = f"""
select t.task_id, t.task_index, t.attempt, t.executor_id, e.host, t.run_ms, t.gc_ms,
       t.input_bytes, t.shuffle_read_bytes, t.shuffle_write_bytes,
       t.memory_spill, t.disk_spill, coalesce(t.failed, false),
       t.end_reason
from tasks t left join executors e on e.executor_id = t.executor_id
where t.stage_id = $sid and t.stage_attempt = $att
order by t.run_ms desc nulls last, t.task_id
limit {SLOWEST}
"""


def _norm(uri: str) -> str:
    stripped = uri.rstrip("/")
    return uri if stripped.endswith((":/", ":")) else stripped


def source_data_missing(con) -> bool:
    """The cache predates stage_sql or stages.call_stack (REFRESH_HINT applies)."""
    tables = {t for (t,) in con.execute("show tables").fetchall()}
    return "stage_sql" not in tables or not _has_column(con, "stages", "call_stack")


def _split_prefixes(uris: set[str]) -> tuple[list[str], list[str]]:
    """(full paths, prefixes of paths Spark shortened with "..."), each sorted. A prefix of a
    path that is listed in full adds nothing and is left out."""
    full = sorted(u for u in uris if not u.endswith(_SHORTENED))
    prefixes = {u[:-len(_SHORTENED)] for u in uris if u.endswith(_SHORTENED)}
    prefixes = {p for p in prefixes if not p.endswith("://")
                and not any(f.startswith(p) for f in full)}
    return full, sorted(prefixes)


def stage_io_paths(con, stage_id: int) -> dict:
    """Storage URIs read and written by the SQL execution(s) of a stage, from their plan
    nodes and plan text: redacted, deduplicated, sorted, at most MAX_IO_PATHS per list. The
    scope is the whole execution: the stage may touch only some of them. URIs Spark
    shortened ("...") are listed apart, as read_prefixes and write_prefixes."""
    out = {"reads": [], "writes": [], "read_prefixes": [], "write_prefixes": [],
           "scope": "sql_execution", "truncated": False}
    tables = {t for (t,) in con.execute("show tables").fetchall()}
    if "stage_sql" not in tables:
        out["hint"] = REFRESH_HINT
    if not {"stage_sql", "sql_plan_nodes", "sql_executions"} <= tables:
        return out
    ids = [int(x) for (x,) in con.execute(
        "select distinct execution_id from stage_sql where stage_id = ? "
        "and execution_id is not null order by execution_id limit ?",
        [stage_id, MAX_IO_EXECUTIONS]).fetchall()]
    if not ids:
        return out
    reads: set[str] = set()
    writes: set[str] = set()
    texts = [(f"{name or ''} {text}", text) for name, text in
             con.execute(_PLAN_NODES, {"ids": ids, "uri": _URI}).fetchall()]
    texts += [(f"{header or ''} {line}", line) for line, header in
              con.execute(_PLAN_LINES, {"ids": ids, "uri": _URI, "section": _SECTION}).fetchall()]
    for kind, text in texts:
        uris = {_norm(redact_text(u)) for u in re.findall(_URI, text)}
        if _WRITE.search(kind):
            writes |= uris
        elif _READ.search(kind):
            reads |= uris
        elif _PATH_OPTION.search(kind):
            writes |= uris
    lists = dict(zip(("reads", "read_prefixes"), _split_prefixes(reads)))
    lists.update(zip(("writes", "write_prefixes"), _split_prefixes(writes)))
    for key, values in lists.items():
        out[key] = values[:MAX_IO_PATHS]
    out["truncated"] = any(len(v) > MAX_IO_PATHS for v in lists.values())
    return out


class NoCache(Exception):
    """The run's events.duckdb is gone."""


class UnknownStage(Exception):
    """The stage id is not in the run's event log."""


def stage_detail(cache_dir: Path, stage_id: int) -> dict:
    """All recorded attempts; histogram, scatter and slowest tasks for the latest only."""
    db = Path(cache_dir) / DB_NAME
    if not db.is_file():
        raise NoCache()
    con = open_db(db)
    try:
        row = con.execute(_STAGE, [stage_id]).fetchone()
        if row is None:
            raise UnknownStage()
        sid, att, name = row
        attempts = []
        for aid, start, end, reason, tasks, failed in con.execute(
                _ATTEMPTS, {"sid": sid}).fetchall():
            duration = end - start if start is not None and end is not None and end >= start else None
            attempts.append({
                "attempt": aid, "duration_ms": duration, "tasks": tasks, "failed_tasks": failed,
                "status": "failed" if reason else "incomplete" if end is None else "succeeded",
                "failure_reason": redact_text(reason) if reason else None,
            })
        previous = [a["duration_ms"] for a in attempts if a["attempt"] != att]
        p = {"sid": sid, "att": att}
        (n,) = con.execute(f"select count(*) {_TASKS}", p).fetchone()
        bins = [{"lo": json_number(lo), "hi": json_number(hi), "count": int(c)}
                for _, lo, hi, c in con.execute(_HISTOGRAM, p).fetchall()]
        points = [{"run_ms": int(r), "input_or_shuffle_bytes": int(b)}
                  for r, b in con.execute(_SCATTER, p).fetchall()]
        (with_run,) = con.execute(f"select count(*) {_TASKS} and run_ms is not null",
                                  p).fetchone()
        slowest = [{"task_id": int(tid), "index": idx, "attempt": a, "executor_id": eid,
                    "host": host, "run_ms": run, "gc_ms": gc, "input_bytes": inp,
                    "shuffle_read_bytes": sread, "shuffle_write_bytes": swrite,
                    "memory_spill_bytes": memory, "disk_spill_bytes": disk, "failed": bool(failed),
                    "end_reason": None if reason is None else redact_text(reason)}
                   for (tid, idx, a, eid, host, run, gc, inp, sread, swrite, memory, disk, failed,
                        reason) in con.execute(_SLOWEST, p).fetchall()]
        frames = stage_frames(call_stacks(con, [int(sid)]).get(int(sid)), name)
        io_paths = stage_io_paths(con, int(sid))
        hint = {"source_hint": REFRESH_HINT} if source_data_missing(con) else {}
    finally:
        con.close()
    return {**hint, "stage": {"stage_id": int(sid), "attempt": att,
                      "name": None if name is None else redact_text(name), "tasks": int(n)},
            "attempts": attempts,
            "retry_overhead_ms": None if None in previous else sum(previous),
            "histogram": {"bins": bins},
            "scatter": {"points": points, "sampled": len(points) < with_run},
            "slowest": slowest,
            "app_frames": frames, "io_paths": io_paths}
