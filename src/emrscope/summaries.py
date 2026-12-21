"""Small summary tables saved with each result: run health, jobs, stages, executors and
driver-only gaps. They feed the dashboard's tiles, timeline, tabs and finding charts, so the
report still draws after the per-run event cache is gone.

Every query has a full `order by`, so the same event log always gives the same output. The
health ratios call the same functions as rules R003, R004 and R005 (rules/metrics.py), so
tiles match findings.
"""
from __future__ import annotations

from emrscope.api.source import stage_frames
from emrscope.redact import redact_text
from emrscope.rules.metrics import (
    LATEST_STAGE_ATTEMPTS,
    app_window,
    cpu_efficiency,
    cpu_ratio,
    gc_ratio,
    json_number,
    slot_utilisation,
)
from emrscope.units import parse_memory_mb

MAX_ROWS = 2000  # stage and executor (and job) rows kept; a cut list sets <name>_truncated
MAX_GAPS = 500  # driver-only gaps kept (the longest), ordered by start
# Stage ids kept per job. A job's JobStart lists every ancestor stage, skipped ones too, so
# the lists grow with the job count; stage_count and stage_ids_truncated say what was cut.
MAX_JOB_STAGE_IDS = 100

# The job that ran each stage. A stage listed by several jobs ran in the first of them
# (later jobs skip it). Caches loaded before job_stages existed have no owners.
_OWNER = "select stage_id, min(job_id) job_id from job_stages group by stage_id"
_NO_OWNER = "select null::bigint stage_id, null::bigint job_id where false"

_STAGES = f"""
with l as ({LATEST_STAGE_ATTEMPTS}),
o as ({{owner}}),
t as (
  select t.stage_id,
         count(*) n,
         count(*) filter (where coalesce(t.failed, false)) failed,
         coalesce(sum(t.input_bytes), 0) inp,
         coalesce(sum(t.output_bytes), 0) outp,
         coalesce(sum(t.shuffle_read_bytes), 0) sread,
         coalesce(sum(t.shuffle_write_bytes), 0) swrite,
         sum(t.memory_spill) mem_spill, sum(t.disk_spill) disk_spill,
         coalesce(sum(t.result_size), 0) res,
         sum(t.gc_ms) gc, sum(t.run_ms) run,
         sum(t.cpu_ns) filter (where t.cpu_ns is not null) cpu,
         sum(t.run_ms) filter (where t.cpu_ns is not null) cpu_run,
         -- Successful tasks only, as the skew rules (S001) measure them.
         median(t.run_ms) filter (where not coalesce(t.failed, false)
                                    and not coalesce(t.killed, false)) med,
         max(t.run_ms) filter (where not coalesce(t.failed, false)
                                 and not coalesce(t.killed, false)) mx
  from tasks t join l on t.stage_id = l.stage_id and t.stage_attempt = l.attempt_id
  group by t.stage_id)
select l.stage_id, l.attempt_id, l.name, o.job_id, l.submit_ms, l.complete_ms,
       l.complete_ms - l.submit_ms dur,
       coalesce(t.n, 0), coalesce(t.failed, 0), coalesce(t.inp, 0), coalesce(t.outp, 0),
       coalesce(t.sread, 0), coalesce(t.swrite, 0), t.mem_spill, t.disk_spill, coalesce(t.res, 0),
       t.gc, t.run, t.cpu, t.cpu_run, t.med, t.mx
from l left join t on t.stage_id = l.stage_id left join o on o.stage_id = l.stage_id
order by dur desc nulls last, l.stage_id
"""

# Jobs: a stage's tasks count towards the job that ran it (_OWNER). Each job keeps its
# lowest MAX_JOB_STAGE_IDS stage ids; only those lists, never all job_stages rows, reach Python.
_JOBS = f"""
with owner as ({_OWNER}),
t as (select o.job_id, count(*) n, count(*) filter (where coalesce(t.failed, false)) failed
      from tasks t join owner o on o.stage_id = t.stage_id group by o.job_id),
s as (select job_id, list_slice(list(stage_id order by stage_id), 1, {MAX_JOB_STAGE_IDS}) ids,
             count(*) n
      from job_stages group by job_id)
select j.job_id, j.submit_ms, j.end_ms, j.end_ms - j.submit_ms, j.succeeded,
       coalesce(t.n, 0), coalesce(t.failed, 0), coalesce(s.ids, []), coalesce(s.n, 0)
from jobs j left join t on t.job_id = j.job_id left join s on s.job_id = j.job_id
order by j.job_id
limit {MAX_ROWS + 1}
"""
_JOBS_NO_STAGES = f"""
select job_id, submit_ms, end_ms, end_ms - submit_ms, succeeded, 0, 0, [], 0
from jobs order by job_id limit {MAX_ROWS + 1}
"""

_EXECUTORS = """
with ids as (select executor_id from executors
             union select executor_id from tasks where executor_id is not null),
t as (select executor_id, count(*) n, count(*) filter (where coalesce(failed, false)) failed,
             coalesce(sum(run_ms), 0) run, coalesce(sum(gc_ms), 0) gc,
             sum(cpu_ns) filter (where cpu_ns is not null) cpu,
             sum(run_ms) filter (where cpu_ns is not null) cpu_run,
             coalesce(sum(shuffle_read_bytes), 0) sread,
             coalesce(sum(shuffle_write_bytes), 0) swrite
      from tasks where executor_id is not null group by executor_id),
p as (select executor_id, max(jvm_heap_peak) heap from executor_peaks group by executor_id)
select ids.executor_id, e.host, e.cores, e.added_ms, e.removed_ms, e.removed_reason,
       coalesce(t.n, 0), coalesce(t.failed, 0), coalesce(t.run, 0), coalesce(t.gc, 0),
       t.cpu, t.cpu_run, coalesce(t.sread, 0), coalesce(t.swrite, 0), p.heap
from ids left join t using (executor_id) left join p using (executor_id)
     left join executors e using (executor_id)
order by coalesce(t.run, 0) desc, try_cast(ids.executor_id as bigint) nulls last,
         ids.executor_id
"""

# Gaps in the union of task run intervals within [window_start, end] (T001's window).
_GAPS = """
with iv as (
  select greatest(launch_ms, $1) s, least(finish_ms, $2) e from tasks
  where launch_ms is not null and finish_ms is not null and finish_ms > $1 and launch_ms < $2),
o as (select s, max(e) over (order by s, e rows between unbounded preceding and 1 preceding)
             prev from iv),
g as (select coalesce(prev, $1) gs, s ge from o where s > coalesce(prev, $1)
      union all
      select max(e), $2 from iv having max(e) < $2)
select gs, ge from g order by gs
"""


def _one(con, sql: str, params: list | None = None):
    return con.execute(sql, params or []).fetchone()


def _ratio(num, den) -> float | None:
    return None if num is None or not den else num / den


def _text(v) -> str | None:
    """Free text from the log (stage names, removal reasons), redacted like notes are."""
    return None if v is None else redact_text(str(v))


def _int(v) -> int | None:
    return None if v is None else int(v)


def _conf(con, conf: dict | None) -> dict:
    out = dict(con.execute("select key, value from env_config order by key").fetchall())
    out.update(conf or {})
    return out


def _app_window(con) -> tuple[int | None, int | None]:
    start, end = app_window(con)  # R004 and T001's window
    return _int(start), _int(end)


def _executors_peak(con) -> int:
    """K002's peak: a +1/-1 sweep where removals at the same instant apply first."""
    v = _one(con, """
        with ev as (select added_ms t, 1 d from executors where added_ms is not null
                    union all
                    select removed_ms, -1 from executors
                    where added_ms is not null and removed_ms is not null)
        select max(c) from (select sum(d) over (order by t, d rows between unbounded
                                                preceding and current row) c from ev)""")[0]
    return max(int(v or 0), 0)


def _health(con, conf: dict, start, end) -> dict:
    n, failed, memory, disk, sread, inp, swrite, outp = _one(con, """
        select count(*), count(*) filter (where coalesce(failed, false)),
               sum(memory_spill), sum(disk_spill),
               coalesce(sum(shuffle_read_bytes), 0), coalesce(sum(input_bytes), 0),
               sum(shuffle_write_bytes), sum(output_bytes)
        from tasks""")
    slots = None if start is None or end is None else slot_utilisation(con, conf, end)
    gc = gc_ratio(con)
    return {
        "duration_ms": None if start is None or end is None else end - start,
        "jobs": int(_one(con, "select count(*) from jobs")[0]),
        "stages": int(_one(con, "select count(distinct stage_id) from stages")[0]),
        "tasks": int(n), "failed_tasks": int(failed),
        "executors_peak": _executors_peak(con),
        "cpu_efficiency": cpu_efficiency(con),
        "slot_utilisation": None if slots is None else slots[0],
        "gc_ratio": None if gc is None else gc[0],
        "memory_spill_bytes": _int(memory), "disk_spill_bytes": _int(disk),
        "shuffle_read_bytes": int(sread), "input_bytes": int(inp),
        "shuffle_write_bytes": _int(swrite), "output_bytes": _int(outp),
    }


def _has_table(con, name: str) -> bool:
    return bool(_one(con, "select count(*) from information_schema.tables "
                          "where table_name = ?", [name])[0])


def _has_column(con, table: str, column: str) -> bool:
    return bool(_one(con, "select count(*) from information_schema.columns "
                          "where table_name = ? and column_name = ?", [table, column])[0])


def call_stacks(con, stage_ids: list[int]) -> dict[int, str]:
    """The call stack of each listed stage (its latest attempt that has one). Empty for a
    cache loaded before stages.call_stack existed."""
    if not stage_ids or not _has_column(con, "stages", "call_stack"):
        return {}
    rows = con.execute("""
        select stage_id, arg_max(call_stack, attempt_id) from stages
        where call_stack is not null and list_contains(?, stage_id)
        group by stage_id order by stage_id""", [stage_ids]).fetchall()
    return {int(sid): stack for sid, stack in rows}


def _add_frames(con, stages: list[dict]) -> None:
    """Each stage's application frames (api/source.py app_frames), or the call site in its
    name. Only the kept stages' stacks are read."""
    stacks = call_stacks(con, [s["stage_id"] for s in stages])
    for stage in stages:
        stage["app_frames"] = stage_frames(stacks.get(stage["stage_id"]), stage["name"])


def _jobs(con, has_job_stages: bool) -> list[dict]:
    """Up to MAX_ROWS + 1 jobs, so the caller can tell the list was cut."""
    rows = con.execute(_JOBS if has_job_stages else _JOBS_NO_STAGES).fetchall()
    return [{"job_id": int(j), "submit_ms": _int(sub), "end_ms": _int(end),
             "duration_ms": _int(dur), "succeeded": ok,
             "stage_ids": [int(x) for x in ids], "stage_count": int(count),
             "stage_ids_truncated": int(count) > len(ids),
             "tasks": int(n), "failed_tasks": int(f)}
            for j, sub, end, dur, ok, n, f, ids, count in rows]


def _stages(con, has_job_stages: bool) -> list[dict]:
    out = []
    sql = _STAGES.format(owner=_OWNER if has_job_stages else _NO_OWNER)
    for (sid, att, name, job, sub, comp, dur, n, failed, inp, outp, sread, swrite, memory, disk, res,
         gc, run, cpu, cpu_run, med, mx) in con.execute(sql).fetchall():
        out.append({
            "stage_id": int(sid), "attempt": _int(att), "name": _text(name),
            "job_id": _int(job),
            "submit_ms": _int(sub), "complete_ms": _int(comp), "duration_ms": _int(dur),
            "tasks": int(n), "failed_tasks": int(failed),
            "input_bytes": int(inp), "output_bytes": int(outp),
            "shuffle_read_bytes": int(sread), "shuffle_write_bytes": int(swrite),
            "memory_spill_bytes": _int(memory), "disk_spill_bytes": _int(disk),
            "result_bytes": int(res),
            "gc_ratio": _ratio(gc, run), "cpu_efficiency": cpu_ratio(cpu, cpu_run),
            "median_task_ms": json_number(med), "max_task_ms": _int(mx),
            "skew_ratio": None if not med or mx is None else mx / med,
        })
    return out


def _executors(con, memory_mb: int | None) -> list[dict]:
    return [{"executor_id": eid, "host": host, "cores": _int(cores), "added_ms": _int(added),
             "removed_ms": _int(removed), "removed_reason": _text(reason), "tasks": int(n),
             "failed_tasks": int(failed), "task_ms": int(run), "gc_ms": int(gc),
             "cpu_efficiency": cpu_ratio(cpu, cpu_run), "shuffle_read_bytes": int(sread),
             "shuffle_write_bytes": int(swrite), "jvm_heap_peak": _int(heap),
             "executor_memory_mb": memory_mb}
            for (eid, host, cores, added, removed, reason, n, failed, run, gc, cpu, cpu_run,
                 sread, swrite, heap) in con.execute(_EXECUTORS).fetchall()]


def _capped(rows: list[dict], key) -> tuple[list[dict], bool]:
    """Rows arrive most important first; keep MAX_ROWS of them, then order by key."""
    return sorted(rows[:MAX_ROWS], key=key), len(rows) > MAX_ROWS


def _exec_order(e: dict):
    eid = e["executor_id"]
    return (0, int(eid), eid) if eid.isdigit() else (1, 0, eid)


def _timeline(con, start, end) -> dict:
    first = _int(_one(con, "select min(added_ms) from executors")[0])
    gaps: list[dict] = []
    if first is not None and end is not None and end > first:
        rows = con.execute(_GAPS, [first, end]).fetchall()
        if not rows and not _one(con, "select count(*) from tasks where launch_ms < ? "
                                      "and finish_ms > ?", [end, first])[0]:
            rows = [(first, end)]  # no task ran in the window at all
        gaps = [{"start_ms": int(s), "end_ms": int(e)} for s, e in rows]
    kept = sorted(gaps, key=lambda g: (g["start_ms"] - g["end_ms"], g["start_ms"]))[:MAX_GAPS]
    return {"start_ms": start, "end_ms": end, "window_start_ms": first,
            "idle_gaps": sorted(kept, key=lambda g: g["start_ms"]),
            "idle_gaps_truncated": len(gaps) > MAX_GAPS}


def summaries(con, conf: dict | None = None) -> dict:
    """Summary tables for one run's event-log DB. conf (the effective config) supplies the
    default executor cores for slot utilisation, as R004 reads it; env_config otherwise."""
    merged = _conf(con, conf)
    start, end = _app_window(con)
    try:
        memory_mb = parse_memory_mb(str(merged["spark.executor.memory"]).strip())
    except (KeyError, ValueError, TypeError):
        memory_mb = None
    has_job_stages = _has_table(con, "job_stages")  # absent from caches loaded before it
    jobs = _jobs(con, has_job_stages)
    stages, stages_cut = _capped(_stages(con, has_job_stages), lambda s: s["stage_id"])
    _add_frames(con, stages)
    executors, executors_cut = _capped(_executors(con, memory_mb), _exec_order)
    return {
        "health": _health(con, merged, start, end),
        "jobs": jobs[:MAX_ROWS], "jobs_truncated": len(jobs) > MAX_ROWS,
        "stages": stages, "stages_truncated": stages_cut,
        "executors": executors, "executors_truncated": executors_cut,
        "timeline": _timeline(con, start, end),
    }
