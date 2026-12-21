"""Chart series for the report page, read from a run's cached events.duckdb."""
from __future__ import annotations

from pathlib import Path

from emrscope.analyze import DB_NAME
from emrscope.parse.loader import open_db
from emrscope.rules.metrics import LATEST_STAGE_ATTEMPTS

MAX_POINTS = 500
_TOP_STAGES = 5
_QUANTILES = (("p0", 0.0), ("p25", 0.25), ("p50", 0.5), ("p75", 0.75), ("p95", 0.95),
              ("p100", 1.0))

_STAGES = f"{LATEST_STAGE_ATTEMPTS} order by stage_id, attempt_id"

_EXECUTOR_TIMELINE = """
with ev as (
  select added_ms as t, 1 as d from executors
  where added_ms is not null and executor_id <> 'driver'
  union all
  select removed_ms, -1 from executors
  where removed_ms is not null and added_ms is not null and executor_id <> 'driver'),
g as (select t, sum(d) as d from ev group by t)
select t, sum(d) over (order by t rows between unbounded preceding and current row)
from g order by t
"""

_LONGEST_STAGES = f"""
select stage_id, attempt_id from ({LATEST_STAGE_ATTEMPTS})
where submit_ms is not null and complete_ms is not null
order by complete_ms - submit_ms desc, stage_id
limit {_TOP_STAGES}
"""

_QS = ", ".join(str(q) for _, q in _QUANTILES)
_DISTRIBUTION = f"""
select count(*), quantile_disc(run_ms, [{_QS}]),
       quantile_disc(shuffle_read_bytes, [0.5, 1.0])
from tasks
where stage_id = ? and stage_attempt = ? and run_ms is not null
  and coalesce(failed, false) = false and coalesce(killed, false) = false
"""

# Running tasks over time: +1 at launch, -1 at finish, summed per instant.
_RUNNING = """
with ev as (
  select launch_ms as t, 1 as d from tasks
  where launch_ms is not null and finish_ms is not null and finish_ms >= launch_ms
  union all
  select finish_ms, -1 from tasks
  where launch_ms is not null and finish_ms is not null and finish_ms >= launch_ms),
g as (select t, sum(d) as d from ev group by t),
s as (select t, sum(d) over (order by t rows between unbounded preceding and current row)
             as running from g)
"""

_CONCURRENCY_ALL = f"{_RUNNING} select t, running from s order by t"

# More than MAX_POINTS instants: split the span into MAX_POINTS / 2 equal time buckets and
# keep, per bucket, the earliest instant at the bucket's peak, so spikes survive
# downsampling, and the bucket's last instant, so the step line holds the true value (often
# 0 after a stage ends) until the next bucket instead of the peak.
_CONCURRENCY_BUCKETED = f"""{_RUNNING},
b as (select t, running,
             ((t - min(t) over ()) * {MAX_POINTS // 2}) // (max(t) over () - min(t) over () + 1)
               as bucket
      from s),
p as (select bucket, t, running, max(running) over (partition by bucket) as peak,
             max(t) over (partition by bucket) as last_t from b),
k as (select min(t) t from p where running = peak group by bucket
      union
      select t from p where t = last_t)
select k.t, s.running from k join s using (t) order by 1
"""


def _stages(con) -> list[dict]:
    rows = con.execute(_STAGES).fetchall()
    return [{"stage_id": s, "attempt": a, "name": n, "submit_ms": sub, "complete_ms": comp,
             "num_tasks": nt} for s, a, n, sub, comp, nt in rows]


def _executor_timeline(con) -> list[dict]:
    return [{"t_ms": t, "executors": int(n)}
            for t, n in con.execute(_EXECUTOR_TIMELINE).fetchall()]


def _task_distribution(con) -> list[dict]:
    out = []
    for stage_id, attempt in con.execute(_LONGEST_STAGES).fetchall():
        n, run_q, shuffle_q = con.execute(_DISTRIBUTION, [stage_id, attempt]).fetchone()
        run_q = run_q or [None] * len(_QUANTILES)
        shuffle_q = shuffle_q or [None, None]
        out.append({"stage_id": stage_id, "attempt": attempt, "tasks": n,
                    "quantiles": {k: v for (k, _), v in zip(_QUANTILES, run_q)},
                    "shuffle_read": {"p50": shuffle_q[0], "p100": shuffle_q[1]}})
    return out


def _concurrency(con) -> list[dict]:
    (n,) = con.execute(f"{_RUNNING} select count(*) from s").fetchone()
    sql = _CONCURRENCY_ALL if n <= MAX_POINTS else _CONCURRENCY_BUCKETED
    return [{"t_ms": t, "running_tasks": int(r)} for t, r in con.execute(sql).fetchall()]


def chart_data(cache_dir: Path) -> dict:
    """Stage, executor, task and concurrency series; {} without a cached event log."""
    db = Path(cache_dir) / DB_NAME
    if not db.is_file():
        return {}
    con = open_db(db)
    try:
        return {"stages": _stages(con), "executor_timeline": _executor_timeline(con),
                "task_distribution": _task_distribution(con),
                "concurrency": _concurrency(con)}
    finally:
        con.close()
