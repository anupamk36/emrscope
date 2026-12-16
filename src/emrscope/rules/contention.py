"""Contention rules K001-K003."""
from __future__ import annotations

from ..units import fmt_duration
from .base import AnalysisContext, Finding, Severity, rule


def _one(ctx: AnalysisContext, sql: str, params: list | None = None):
    return ctx.db.execute(sql, params or []).fetchone()


def _max_concurrent(events: list[tuple[int, int]]) -> int:
    """Peak of a +1/-1 sweep; at equal timestamps removals (-1) apply first."""
    cur = peak = 0
    for _, delta in sorted(events):
        cur += delta
        peak = max(peak, cur)
    return peak


@rule("K001", "contention")
def executor_startup_delay(ctx):
    start = _one(ctx, "select min(start_ms) from app")[0]
    first = _one(ctx, "select min(added_ms) from executors")[0]
    if start is None or first is None:
        return []
    delay = first - start
    if delay <= ctx.thresholds["executor_startup_delay_ms"]:
        return []
    return [Finding(
        "K001", "contention", Severity.WARNING, "Slow executor startup",
        f"The first executor joined {fmt_duration(delay)} after the application started; "
        "the job could not run any tasks until then.",
        "Check YARN queue capacity and cluster scaling (managed-scaling minimums, instance "
        "availability); on EMR Serverless, pre-initialise capacity for the job.",
        evidence={"startup_delay_ms": int(delay)})]


@rule("K002", "contention")
def executors_below_requested(ctx):
    if ctx.conf_bool("spark.dynamicAllocation.enabled", False):
        key = "spark.dynamicAllocation.maxExecutors"
    else:
        key = "spark.executor.instances"
    requested = ctx.conf_int(key, 0)
    if requested <= 0:
        return []
    rows = ctx.db.execute(
        "select added_ms, removed_ms from executors where added_ms is not null "
        "order by added_ms, removed_ms").fetchall()
    if not rows:
        return []
    events = [(a, 1) for a, _ in rows] + [(r, -1) for _, r in rows if r is not None]
    peak = _max_concurrent(events)
    if peak >= requested:
        return []
    cores = _one(ctx, "select max(cores) from executors")[0]
    cores = max(int(cores), 1) if cores else max(ctx.conf_int("spark.executor.cores", 1), 1)
    slots = peak * cores
    row = _one(ctx, """
        select stage_id, num_tasks from stages where num_tasks > ?
        order by num_tasks desc, stage_id, attempt_id limit 1""", [slots])
    if row is None:
        return []
    sid, n = int(row[0]), int(row[1])
    return [Finding(
        "K002", "contention", Severity.WARNING, "Fewer executors than requested",
        f"The job requested {requested} executor(s) ({key}) but at most {peak} ran at once "
        f"({slots} slots), while stage {sid} had {n} tasks to run.",
        "The cluster could not supply the requested executors; this is capacity contention "
        "(YARN queue limits, cluster size or managed-scaling maximum), not job "
        f"inefficiency. Raise those limits, or lower {key} to what the cluster can provide.",
        evidence={"requested": requested, "max_concurrent_executors": peak,
                  "slots": slots, "stage_tasks": n},
        stage_id=sid)]


@rule("K003", "contention", needs_db=False)
def yarn_pending_containers(ctx):
    values = [v for v in ctx.metrics.get("ContainerPending") or []
              if isinstance(v, (int, float)) and v > 0]
    if len(values) < 2:
        return []
    return [Finding(
        "K003", "contention", Severity.WARNING, "YARN containers pending",
        f"YARN reported pending containers in {len(values)} datapoint(s) (peak "
        f"{max(values):g}); the job waited on YARN capacity, which is cluster contention, "
        "not job inefficiency.",
        "Give the queue more capacity, scale the cluster out (raise the managed-scaling "
        "maximum), or schedule the job away from peak load.",
        evidence={"pending_datapoints": len(values), "peak_pending": float(max(values))})]
