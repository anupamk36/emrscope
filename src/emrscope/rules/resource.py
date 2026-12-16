"""Resource rules R001-R006."""
from __future__ import annotations

from math import ceil

from ..units import fmt_bytes
from .base import AnalysisContext, Finding, Severity, rule

MB = 2**20


def _one(ctx: AnalysisContext, sql: str):
    return ctx.db.execute(sql).fetchone()


def _exec_mem_mb(ctx: AnalysisContext) -> int:
    return ctx.conf_mem_mb("spark.executor.memory", 1024)


def _peak_bytes(ctx: AnalysisContext) -> int | None:
    v = _one(ctx, "select max(jvm_heap_peak) from executor_peaks")[0]
    return None if v is None else int(v)


def _cores(ctx: AnalysisContext) -> int:
    c = ctx.conf_int("spark.executor.cores", 1)
    v = _one(ctx, "select max(cores) from executors")[0]
    return max(int(v), 1) if v else max(c, 1)


@rule("R001", "resource")
def memory_overprovisioned(ctx):
    peak = _peak_bytes(ctx)
    if peak is None:
        return []
    mem = _exec_mem_mb(ctx)
    ratio = (peak / MB) / mem
    if ratio >= ctx.thresholds["mem_util_low"]:
        return []
    target = f"{ceil(peak / MB * 1.3 / 1024)}g"
    return [Finding(
        "R001", "resource", Severity.WARNING, "Executor memory over-provisioned",
        f"Peak JVM heap was {fmt_bytes(peak)} of {mem} MB executor memory "
        f"({ratio:.0%} utilisation).",
        f"Reduce spark.executor.memory to about {target}.",
        evidence={"peak_heap_bytes": peak, "executor_memory_mb": mem, "ratio": ratio},
        config_changes={"spark.executor.memory": target})]


@rule("R002", "resource")
def memory_pressure(ctx):
    peak = _peak_bytes(ctx)
    mem = _exec_mem_mb(ctx)
    ratio = None if peak is None else (peak / MB) / mem
    spill = int(_one(ctx, "select coalesce(sum(disk_spill), 0) from tasks")[0])
    high = ratio is not None and ratio > ctx.thresholds["mem_util_high"]
    if not high and spill <= 0:
        return []
    parts = []
    if high:
        parts.append(f"peak JVM heap used {ratio:.0%} of executor memory")
    if spill > 0:
        parts.append(f"{fmt_bytes(spill)} spilled to disk")
    return [Finding(
        "R002", "resource", Severity.WARNING, "Memory pressure",
        "Executors show memory pressure: " + " and ".join(parts) + ".",
        "Increase spark.executor.memory or spark.sql.shuffle.partitions, or reduce "
        "per-task data volume.",
        evidence={"disk_spill_bytes": spill, "peak_heap_bytes": peak,
                  "executor_memory_mb": mem, "ratio": ratio})]


@rule("R003", "resource")
def low_cpu_efficiency(ctx):
    cpu, run = _one(ctx, "select sum(cpu_ns), sum(run_ms) from tasks where cpu_ns is not null")
    if cpu is None or not run:
        return []
    eff = (cpu / 1e6) / run
    if eff >= ctx.thresholds["cpu_eff_low"]:
        return []
    return [Finding(
        "R003", "resource", Severity.WARNING, "Low CPU efficiency",
        f"Tasks spent only {eff:.0%} of their run time on CPU; the rest was waiting "
        "(I/O, shuffle fetch, or contention).",
        "Check for slow storage or shuffle reads; consider fewer cores per executor.",
        evidence={"cpu_efficiency": eff})]


@rule("R004", "resource")
def idle_slots(ctx):
    start, end = _one(ctx, "select start_ms, end_ms from app")
    if end is None:
        end = _one(ctx, "select max(finish_ms) from tasks")[0]
    if start is None or end is None or end - start < ctx.thresholds["min_app_duration_ms"]:
        return []
    default_cores = ctx.conf_int("spark.executor.cores", 1)
    busy = _one(ctx, "select coalesce(sum(finish_ms - launch_ms), 0) from tasks")[0]
    avail = ctx.db.execute(
        "select coalesce(sum(coalesce(cores, ?) * (coalesce(removed_ms, ?) - added_ms)), 0) "
        "from executors", [default_cores, end]).fetchone()[0]
    if not avail or avail <= 0:
        return []
    util = busy / avail
    if util >= ctx.thresholds["slot_util_low"]:
        return []
    return [Finding(
        "R004", "resource", Severity.WARNING, "Idle executor slots",
        f"Only {util:.0%} of available executor core-time ran tasks.",
        "Enable dynamic allocation or reduce executor count/cores.",
        evidence={"slot_utilisation": util, "busy_ms": int(busy), "available_ms": int(avail)})]


@rule("R005", "resource")
def high_gc(ctx):
    gc, run = _one(ctx, "select sum(gc_ms), sum(run_ms) from tasks")
    if gc is None or not run:
        return []
    ratio = gc / run
    if ratio <= ctx.thresholds["gc_ratio_high"]:
        return []
    return [Finding(
        "R005", "resource", Severity.WARNING, "High garbage-collection time",
        f"GC consumed {ratio:.0%} of task run time.",
        "Increase executor memory, reduce cores per executor, or reduce object churn.",
        evidence={"gc_ratio": ratio, "gc_ms": int(gc), "run_ms": int(run)})]


@rule("R006", "resource")
def under_parallelism(ctx):
    if ctx.conf_bool("spark.dynamicAllocation.enabled", False):
        return []
    instances = ctx.conf_int("spark.executor.instances", 2)
    if instances > ctx.thresholds["static_executors_max"]:
        return []
    cores = _cores(ctx)
    slots = instances * cores
    row = _one(ctx, "select stage_id, num_tasks from stages order by num_tasks desc limit 1")
    if row is None or row[1] is None:
        return []
    stage_id, n = int(row[0]), int(row[1])
    if n <= ctx.thresholds["queued_task_factor"] * slots:
        return []
    target = min(ceil(n / (cores * 2)), 50)
    return [Finding(
        "R006", "resource", Severity.CRITICAL, "Under-parallelised static allocation",
        f"Dynamic allocation is off with {instances} executor(s) ({slots} slots), but stage "
        f"{stage_id} has {n} tasks, so most tasks queue.",
        "Enable dynamic allocation or raise spark.executor.instances.",
        evidence={"instances": instances, "total_slots": slots, "max_stage_tasks": n},
        config_changes={"spark.dynamicAllocation.enabled": "true",
                        "spark.executor.instances": str(target)},
        stage_id=stage_id)]
