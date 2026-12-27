"""Resource rules R001-R006."""
from __future__ import annotations

import re
from math import ceil

from ..model import Platform
from ..units import fmt_bytes
from .base import AnalysisContext, Finding, Severity, rule
from .metrics import app_window, cpu_efficiency, gc_ratio, slot_utilisation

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
                  "executor_memory_mb": mem, "ratio": ratio},
        confidence="likely" if high and spill > 0 else "possible")]


@rule("R003", "resource")
def low_cpu_efficiency(ctx):
    eff = cpu_efficiency(ctx.db)
    if eff is None or eff >= ctx.thresholds["cpu_eff_low"]:
        return []
    return [Finding(
        "R003", "resource", Severity.WARNING, "Low CPU efficiency",
        f"Tasks spent only {eff:.0%} of their run time on CPU; the rest was waiting "
        "(I/O, shuffle fetch, or contention).",
        "Check for slow storage or shuffle reads; consider fewer cores per executor.",
        evidence={"cpu_efficiency": eff})]


@rule("R004", "resource")
def idle_slots(ctx):
    start, end = app_window(ctx.db)
    if start is None or end is None or end - start < ctx.thresholds["min_app_duration_ms"]:
        return []
    slots = slot_utilisation(ctx.db, ctx.conf, end)
    if slots is None:
        return []
    util, busy, avail = slots
    if util >= ctx.thresholds["slot_util_low"]:
        return []
    return [Finding(
        "R004", "resource", Severity.WARNING, "Idle executor slots",
        f"Only {util:.0%} of available executor core-time ran tasks.",
        "Enable dynamic allocation or reduce executor count/cores.",
        evidence={"slot_utilisation": util, "busy_ms": int(busy), "available_ms": int(avail)})]


@rule("R005", "resource")
def high_gc(ctx):
    measured = gc_ratio(ctx.db)
    if measured is None:
        return []
    ratio, gc, run = measured
    if ratio <= ctx.thresholds["gc_ratio_high"]:
        return []
    return [Finding(
        "R005", "resource", Severity.WARNING, "High garbage-collection time",
        f"GC consumed {ratio:.0%} of task run time.",
        "Increase executor memory, reduce cores per executor, or reduce object churn.",
        evidence={"gc_ratio": ratio, "gc_ms": int(gc), "run_ms": int(run)})]


def _serverless_max_executors(ctx: AnalysisContext, cores: int) -> int | None:
    """Executors that fit the Serverless application's maximumCapacity cpu, if known."""
    run = ctx.run
    if run is None or run.ref.platform != Platform.SERVERLESS:
        return None
    cpu = ((run.details or {}).get("maximum_capacity") or {}).get("cpu")
    m = re.match(r"\s*(\d+(?:\.\d+)?)", str(cpu or ""))
    if not m:
        return None
    return max(int(float(m[1]) // cores), 1)


@rule("R006", "resource")
def under_parallelism(ctx):
    if ctx.conf_bool("spark.dynamicAllocation.enabled", False):
        return []
    instances = ctx.conf_int("spark.executor.instances", 2)
    if instances > ctx.thresholds["static_executors_max"]:
        return []
    cores = _cores(ctx)
    slots = instances * cores
    row = _one(ctx, "select stage_id, num_tasks from stages "
                    "order by num_tasks desc nulls last, stage_id limit 1")
    if row is None or row[1] is None:
        return []
    stage_id, n = int(row[0]), int(row[1])
    if n <= ctx.thresholds["queued_task_factor"] * slots:
        return []
    wanted = min(ceil(n / (cores * 2)), 50)
    cap = _serverless_max_executors(ctx, cores)
    target = wanted if cap is None else min(wanted, cap)
    rec = f"Enable dynamic allocation with spark.dynamicAllocation.maxExecutors={target}"
    if target < wanted:
        rec += (f" (the application's maximumCapacity fits {cap} executor(s) of {cores} "
                f"cores; raise maximumCapacity to allow up to {wanted})")
    evidence = {"instances": instances, "total_slots": slots, "max_stage_tasks": n,
                "executor_cores": cores}
    if cap is not None:
        evidence["max_capacity_executors"] = cap
    return [Finding(
        "R006", "resource", Severity.CRITICAL, "Under-parallelised static allocation",
        f"Dynamic allocation is off with {instances} executor(s) ({slots} slots), but stage "
        f"{stage_id} has {n} tasks, so most tasks queue.",
        rec + ".",
        evidence=evidence,
        config_changes={"spark.dynamicAllocation.enabled": "true",
                        "spark.dynamicAllocation.maxExecutors": str(target)},
        stage_id=stage_id)]
