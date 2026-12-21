"""Load Spark event logs into a DuckDB file."""
from __future__ import annotations

import os
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path

import duckdb
import pyarrow as pa

from .reader import EventStream
from .schema import ARROW_SCHEMAS, COLUMN_NAMES, DDL

MAX_CALL_STACK = 16 * 1024  # characters of a stage's Details (call stack) kept
# The layout of the tables load_event_log writes. Bump it whenever a table or column is added
# or changes meaning: analyze.py rebuilds a cached events.duckdb with another (or no)
# version from the event-log files already on disk. 2: stage_sql and stages.call_stack.
SCHEMA_VERSION = 2

_SQL_START = "SparkListenerSQLExecutionStart"
_SQL_END = "SparkListenerSQLExecutionEnd"


@dataclass
class LoadResult:
    db_path: Path
    app_id: str | None
    app_name: str | None
    spark_version: str | None
    complete: bool
    is_streaming: bool
    event_count: int
    unknown_events: int
    malformed_lines: int
    bad_events: int = 0
    bad_rows: int = 0  # rows dropped because DuckDB/Arrow rejected them at insert time
    # SCHEMA_VERSION of the loader that wrote db_path; None for caches written before it.
    schema_version: int | None = None


def open_db(db_path: Path) -> duckdb.DuckDBPyConnection:
    return duckdb.connect(str(db_path), read_only=True)


def _to_int(v):
    if v is None or isinstance(v, bool):
        return None if v is None else int(v)
    if isinstance(v, int):
        return v if -(2**63) <= v < 2**63 else None
    if isinstance(v, float):
        return int(v) if v == v and abs(v) < 2**63 else None
    if isinstance(v, str):
        try:
            return _to_int(float(v) if any(c in v for c in ".eE") else int(v))
        except ValueError:
            return None
    return None


def _to_str(v):
    return None if v is None else v if isinstance(v, str) else str(v)


def _to_bool(v):
    if v is None:
        return None
    if isinstance(v, str):
        low = v.strip().lower()
        if low in ("false", "0", "no", ""):
            return False
        return True
    return bool(v)


def _req_id(v):
    """Hashable integer ID; anything else rejects the event."""
    i = _to_int(v)
    if i is None:
        raise ValueError(f"bad id {v!r}")
    return i


def _exec_id(v):
    if v is None or isinstance(v, (list, dict)):
        raise TypeError("bad executor id")
    return str(v)


def _coerce(value, arrow_type):
    if pa.types.is_integer(arrow_type):
        return _to_int(value)
    if pa.types.is_boolean(arrow_type):
        return _to_bool(value)
    return _to_str(value)


_INSERT_ERRORS = (duckdb.Error, pa.ArrowException, TypeError, ValueError, OverflowError)


def _insert(con, table: str, rows: list[tuple]) -> None:
    schema = ARROW_SCHEMAS[table]
    types = [f.type for f in schema]
    cols = list(zip(*[tuple(_coerce(v, t) for v, t in zip(r, types)) for r in rows]))
    batch_tbl = pa.table(  # noqa: F841 - referenced by DuckDB replacement scan
        {n: pa.array(c, type=schema.field(n).type) for n, c in zip(schema.names, cols)},
        schema=schema,
    )
    con.execute(f"INSERT INTO {table} SELECT * FROM batch_tbl")


def _insert_good(con, table: str, rows: list[tuple]) -> int:
    """Insert rows; if the batch is rejected, bisect it so only the offending rows are
    dropped. Returns the number of dropped rows. Each INSERT is atomic, so a failed half
    leaves nothing behind."""
    try:
        _insert(con, table, rows)
        return 0
    except _INSERT_ERRORS:
        if len(rows) == 1:
            return 1
    mid = len(rows) // 2
    return _insert_good(con, table, rows[:mid]) + _insert_good(con, table, rows[mid:])


def _flush(con, table: str, rows: list[tuple]) -> int:
    """Insert and always clear the buffer; returns the number of rows dropped."""
    if not rows:
        return 0
    try:
        return _insert_good(con, table, rows)
    finally:
        rows.clear()


def _call_stack(details) -> str | None:
    """Stage Info "Details", at most MAX_CALL_STACK characters, cut at a whole line."""
    if not isinstance(details, str) or not details.strip():
        return None
    if len(details) <= MAX_CALL_STACK:
        return details
    cut = details[:MAX_CALL_STACK]
    return cut[:cut.rfind("\n")] if "\n" in cut else cut


def _get(d, *keys):
    for k in keys:
        if not isinstance(d, dict):
            return None
        d = d.get(k)
    return d


def _walk_plan(node, out: list[tuple[str, str]]) -> None:
    if not isinstance(node, dict):
        return
    out.append((node.get("nodeName"), node.get("simpleString")))
    for c in node.get("children") or []:
        _walk_plan(c, out)


def _bump_peak(peaks: dict, exec_id, metrics) -> None:
    if exec_id is None or not isinstance(metrics, dict):
        return
    cur = peaks.setdefault(_exec_id(exec_id), [None, None])
    for i, key in enumerate(("JVMHeapMemory", "JVMOffHeapMemory")):
        v = _to_int(metrics.get(key))
        if v is not None and (cur[i] is None or v > cur[i]):
            cur[i] = v


def load_event_log(paths: Sequence[Path], db_path: Path, batch_size: int = 50_000) -> LoadResult:
    db_path = Path(db_path)
    tmp = db_path.with_name(db_path.name + ".tmp")
    for stale in (tmp, tmp.with_name(tmp.name + ".wal")):
        if stale.exists():
            stale.unlink()

    stream = EventStream(paths)
    app: dict = {}
    env: dict[str, str] = {}
    executors: dict[str, dict] = {}
    jobs: dict[int, dict] = {}
    job_stages: dict[int, list[int]] = {}
    stages: dict[tuple, dict] = {}
    sql_exec: dict[int, dict] = {}
    plan_nodes: list[tuple] = []
    peaks: dict[str, list] = {}
    task_rows: list[tuple] = []
    event_count = unknown = bad_events = bad_rows = 0
    app_end_seen = is_streaming = False

    con = duckdb.connect(str(tmp))
    try:
        for ddl in DDL:
            con.execute(ddl)

        for ev in stream:
            event_count += 1
            name = ev.get("Event")
            if not isinstance(name, str):
                unknown += 1
                continue
            if "StreamingQueryListener" in name:
                is_streaming = True
            short = name.rsplit(".", 1)[-1]

            try:
                if short == "SparkListenerLogStart":
                    app["spark_version"] = ev.get("Spark Version")
                elif short == "SparkListenerApplicationStart":
                    app.update(app_id=ev.get("App ID"), app_name=ev.get("App Name"),
                               user_name=ev.get("User"), start_ms=ev.get("Timestamp"))
                elif short == "SparkListenerApplicationEnd":
                    app["end_ms"] = ev.get("Timestamp")
                    app_end_seen = True
                elif short == "SparkListenerEnvironmentUpdate":
                    for k, v in (ev.get("Spark Properties") or {}).items():
                        env[k] = v
                elif short == "SparkListenerExecutorAdded":
                    eid = _exec_id(ev.get("Executor ID"))
                    info = ev.get("Executor Info") or {}
                    executors[eid] = dict(host=info.get("Host"), cores=info.get("Total Cores"),
                                          added_ms=ev.get("Timestamp"), removed_ms=None,
                                          removed_reason=None)
                elif short == "SparkListenerExecutorRemoved":
                    eid = _exec_id(ev.get("Executor ID"))
                    e = executors.setdefault(eid, dict(host=None, cores=None, added_ms=None))
                    e["removed_ms"] = ev.get("Timestamp")
                    e["removed_reason"] = ev.get("Removed Reason")
                elif short == "SparkListenerJobStart":
                    jid = _req_id(ev.get("Job ID"))
                    sids = ev.get("Stage IDs")
                    sids = [_to_int(x) for x in sids] if isinstance(sids, list) else []
                    jobs[jid] = dict(submit_ms=ev.get("Submission Time"), end_ms=None,
                                     succeeded=None)
                    job_stages[jid] = sorted({x for x in sids if x is not None})
                elif short == "SparkListenerJobEnd":
                    j = jobs.setdefault(_req_id(ev.get("Job ID")), dict(submit_ms=None))
                    j["end_ms"] = ev.get("Completion Time")
                    res = _get(ev, "Job Result", "Result")
                    j["succeeded"] = None if res is None else res == "JobSucceeded"
                elif short in ("SparkListenerStageSubmitted", "SparkListenerStageCompleted"):
                    si = ev.get("Stage Info") or {}
                    key = (_req_id(si.get("Stage ID")), _to_int(si.get("Stage Attempt ID")))
                    s = stages.setdefault(key, dict(name=None, num_tasks=None, submit_ms=None,
                                                    complete_ms=None, failure_reason=None,
                                                    call_stack=None))
                    s["name"] = si.get("Stage Name", s["name"])
                    s["call_stack"] = s["call_stack"] or _call_stack(si.get("Details"))
                    if short.endswith("Submitted"):
                        s["sql_id"] = _to_int(_get(ev, "Properties", "spark.sql.execution.id"))
                    s["num_tasks"] = si.get("Number of Tasks", s["num_tasks"])
                    s["submit_ms"] = si.get("Submission Time", s["submit_ms"])
                    if short.endswith("Completed"):
                        s["complete_ms"] = si.get("Completion Time")
                        s["failure_reason"] = si.get("Failure Reason")
                elif short == "SparkListenerTaskEnd":
                    ti = ev.get("Task Info") or {}
                    tm = ev.get("Task Metrics") or {}
                    sr = tm.get("Shuffle Read Metrics") or {}
                    remote, local = _to_int(sr.get("Remote Bytes Read")), _to_int(sr.get("Local Bytes Read"))
                    sread = None if remote is None and local is None else (remote or 0) + (local or 0)
                    cpu = _to_int(tm.get("Executor CPU Time"))
                    task_rows.append((
                        ev.get("Stage ID"), ev.get("Stage Attempt ID"), ti.get("Task ID"),
                        ti.get("Index"), ti.get("Attempt"),
                        None if ti.get("Executor ID") is None else _exec_id(ti.get("Executor ID")),
                        ti.get("Launch Time"), ti.get("Finish Time"),
                        ti.get("Failed"), ti.get("Killed"),
                        _get(ev, "Task End Reason", "Reason"),
                        tm.get("Executor Run Time"),
                        cpu if cpu is not None and cpu >= 0 else None,
                        tm.get("JVM GC Time"), tm.get("Result Size"),
                        _get(tm, "Input Metrics", "Bytes Read"),
                        _get(tm, "Output Metrics", "Bytes Written"),
                        sread, sr.get("Fetch Wait Time"),
                        _get(tm, "Shuffle Write Metrics", "Shuffle Bytes Written"),
                        tm.get("Memory Bytes Spilled"), tm.get("Disk Bytes Spilled"),
                        tm.get("Peak Execution Memory"),
                    ))
                    _bump_peak(peaks, ti.get("Executor ID"), ev.get("Task Executor Metrics"))
                elif short == "SparkListenerStageExecutorMetrics":
                    _bump_peak(peaks, ev.get("Executor ID"), ev.get("Executor Metrics"))
                elif short == _SQL_START:
                    xid = _req_id(ev.get("executionId"))
                    sql_exec[xid] = dict(description=ev.get("description"), start_ms=ev.get("time"),
                                         end_ms=None, physical_plan=ev.get("physicalPlanDescription"))
                    nodes: list[tuple] = []
                    _walk_plan(ev.get("sparkPlanInfo"), nodes)
                    plan_nodes.extend((xid, n, s) for n, s in nodes)
                elif short == _SQL_END:
                    x = sql_exec.setdefault(_req_id(ev.get("executionId")), dict(
                        description=None, start_ms=None, physical_plan=None))
                    x["end_ms"] = ev.get("time")
                elif short in ("SparkListenerTaskStart", "SparkListenerBlockManagerAdded",
                               "SparkListenerBlockManagerRemoved", "SparkListenerExecutorMetricsUpdate",
                               "SparkListenerUnpersistRDD", "SparkListenerResourceProfileAdded",
                               "SparkListenerExecutorBlacklisted", "SparkListenerExecutorExcluded",
                               "SparkListenerExecutorUnblacklisted", "SparkListenerExecutorUnexcluded",
                               "SparkListenerNodeBlacklisted", "SparkListenerNodeExcluded",
                               "SparkListenerNodeUnblacklisted", "SparkListenerNodeUnexcluded",
                               "SparkListenerSpeculativeTaskSubmitted", "SparkListenerTaskGettingResult"):
                    pass  # known, deliberately not stored
                else:
                    unknown += 1
            except (TypeError, ValueError, KeyError, AttributeError):
                bad_events += 1
            # Outside the per-event try: a rejected batch must not count as a bad event
            # or stay in the buffer to be retried with every following event.
            if len(task_rows) >= batch_size:
                bad_rows += _flush(con, "tasks", task_rows)

        bad_rows += _flush(con, "tasks", task_rows)
        small = {
            "app": [tuple(app.get(c) for c in COLUMN_NAMES["app"])] if app else [],
            "env_config": list(env.items()),
            "executors": [(k, e.get("host"), e.get("cores"), e.get("added_ms"),
                           e.get("removed_ms"), e.get("removed_reason"))
                          for k, e in executors.items()],
            "jobs": [(k, j.get("submit_ms"), j.get("end_ms"), j.get("succeeded"))
                     for k, j in jobs.items()],
            "job_stages": [(j, sid) for j, sids in job_stages.items() for sid in sids],
            "stage_sql": [(sid, att, s["sql_id"]) for (sid, att), s in stages.items()
                          if s.get("sql_id") is not None],
            "stages": [(k[0], k[1], s["name"], s["num_tasks"], s["submit_ms"],
                        s["complete_ms"], s["failure_reason"], s["call_stack"])
                       for k, s in stages.items()],
            "executor_peaks": [(k, v[0], v[1]) for k, v in peaks.items()],
            "sql_executions": [(k, x.get("description"), x.get("start_ms"), x.get("end_ms"),
                                x.get("physical_plan")) for k, x in sql_exec.items()],
            "sql_plan_nodes": plan_nodes,
        }
        for table, rows in small.items():
            bad_rows += _flush(con, table, rows)
        con.close()
        os.replace(tmp, db_path)
    except BaseException:
        try:
            con.close()
        finally:
            if tmp.exists():
                tmp.unlink()
        raise

    return LoadResult(
        db_path=db_path, app_id=app.get("app_id"), app_name=app.get("app_name"),
        spark_version=app.get("spark_version"),
        complete=app_end_seen and not stream.in_progress and not stream.truncated,
        is_streaming=is_streaming, event_count=event_count, unknown_events=unknown,
        malformed_lines=stream.malformed_lines, bad_events=bad_events, bad_rows=bad_rows,
        schema_version=SCHEMA_VERSION,
    )
