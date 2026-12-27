"""Run-wide measures shared by the rules and the dashboard, so a health tile and the finding
that fires on it are the same number by construction (R003, R004, R005, T001), and the
"latest stage attempt" means the same thing in the rules, chart data, summaries and the
stage drill-down."""
from __future__ import annotations

from collections.abc import Mapping

# The latest attempt of each stage: highest attempt id, then the latest completion.
LATEST_STAGE_ATTEMPTS = """
select stage_id, attempt_id, name, submit_ms, complete_ms, num_tasks from (
  select *, row_number() over (
    partition by stage_id
    order by attempt_id desc, complete_ms desc nulls last, submit_ms desc nulls last) as rn
  from stages)
where rn = 1
"""


def conf_int(conf: Mapping[str, str], key: str, default: int) -> int:
    try:
        return int(str(conf[key]).strip())
    except (KeyError, ValueError):
        return default


def app_window(db) -> tuple[int | None, int | None]:
    """Application start and end; the end falls back to the last task finish."""
    # Aggregates always return one row, so an empty app table gives (None, None).
    start, end = db.execute("select min(start_ms), max(end_ms) from app").fetchone()
    if end is None:
        end = db.execute("select max(finish_ms) from tasks").fetchone()[0]
    return start, end


def cpu_ratio(cpu_ns, run_ms) -> float | None:
    """CPU time (ns) over run time (ms), or None without both."""
    return None if cpu_ns is None or not run_ms else (cpu_ns / 1e6) / run_ms


def cpu_efficiency(db) -> float | None:
    """R003: executor CPU time over run time, for tasks that report CPU time."""
    return cpu_ratio(*db.execute(
        "select sum(cpu_ns), sum(run_ms) from tasks where cpu_ns is not null").fetchone())


def gc_ratio(db) -> tuple[float, int, int] | None:
    """R005: (GC time over run time, GC ms, run ms) across all tasks."""
    gc, run = db.execute("select sum(gc_ms), sum(run_ms) from tasks").fetchone()
    if gc is None or not run:
        return None
    return gc / run, gc, run


def slot_utilisation(db, conf: Mapping[str, str], end: int) -> tuple[float, int, int] | None:
    """R004: (busy task time over available executor core time, busy ms, available ms).
    Executors without a core count use spark.executor.cores; a missing removal is `end`."""
    default_cores = conf_int(conf, "spark.executor.cores", 1)
    busy = db.execute("select coalesce(sum(finish_ms - launch_ms), 0) from tasks").fetchone()[0]
    avail = db.execute(
        "select coalesce(sum(coalesce(cores, ?) * (coalesce(removed_ms, ?) - added_ms)), 0) "
        "from executors", [default_cores, end]).fetchone()[0]
    if not avail or avail <= 0:
        return None
    return busy / avail, busy, avail


def json_number(v) -> int | float | None:
    """A DuckDB number for JSON: whole values (medians come back as floats) as ints."""
    if v is None:
        return None
    f = float(v)
    return int(f) if f.is_integer() else f
