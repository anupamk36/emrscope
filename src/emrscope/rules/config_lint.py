"""Config-lint rules C001-C007. They read only ctx.conf / ctx.run, so they run without a DB."""
from __future__ import annotations

from math import ceil

from ..model import Platform
from .base import AnalysisContext, Finding, Severity, rule

KRYO = "org.apache.spark.serializer.KryoSerializer"


def _set(ctx: AnalysisContext, key: str) -> bool:
    return str(ctx.conf.get(key, "")).strip() != ""


@rule("C001", "config", needs_db=False)
def too_many_executor_cores(ctx):
    cores = ctx.conf_int("spark.executor.cores", 0)
    cap = int(ctx.thresholds["executor_cores_max"])
    if cores <= cap:
        return []
    return [Finding(
        "C001", "config", Severity.WARNING, "Too many cores per executor",
        f"spark.executor.cores is {cores}; more than {cap} concurrent tasks per executor "
        "tends to hurt S3/HDFS I/O throughput and increases GC pressure.",
        f"Use at most {cap} cores per executor and add executors instead.",
        evidence={"executor_cores": cores, "max": cap},
        config_changes={"spark.executor.cores": str(cap)})]


@rule("C002", "config", needs_db=False)
def low_memory_overhead(ctx):
    if not _set(ctx, "spark.executor.memoryOverhead"):
        return []
    overhead = ctx.conf_mem_mb("spark.executor.memoryOverhead", -1)
    if overhead < 0:
        return []
    mem = ctx.conf_mem_mb("spark.executor.memory", 1024)
    floor = max(384, ceil(ctx.thresholds["overhead_min_fraction"] * mem))
    if overhead >= floor:
        return []
    return [Finding(
        "C002", "config", Severity.WARNING, "Low executor memory overhead",
        f"spark.executor.memoryOverhead is {overhead} MB, below the recommended {floor} MB "
        f"for {mem} MB executors; off-heap usage may get containers killed.",
        f"Raise spark.executor.memoryOverhead to at least {floor}m.",
        evidence={"memory_overhead_mb": overhead, "executor_memory_mb": mem,
                  "recommended_mb": floor},
        config_changes={"spark.executor.memoryOverhead": f"{floor}m"})]


@rule("C003", "config", needs_db=False)
def aqe_disabled(ctx):
    if str(ctx.conf.get("spark.sql.adaptive.enabled", "")).strip().lower() != "false":
        return []
    return [Finding(
        "C003", "config", Severity.WARNING, "Adaptive query execution disabled",
        "spark.sql.adaptive.enabled is false, so Spark cannot coalesce shuffle partitions, "
        "split skewed joins, or switch to broadcast joins at runtime.",
        "Enable AQE (spark.sql.adaptive.enabled=true).",
        config_changes={"spark.sql.adaptive.enabled": "true"})]


@rule("C004", "config", needs_db=False)
def java_serializer(ctx):
    ser = str(ctx.conf.get("spark.serializer", "")).strip()
    if ser and "JavaSerializer" not in ser:
        return []
    return [Finding(
        "C004", "config", Severity.INFO, "Java serializer in use",
        f"spark.serializer is {ser or 'unset (defaults to JavaSerializer)'}; Java "
        "serialization is slower and larger than Kryo for RDD shuffles and caching.",
        "Use Kryo (spark.serializer=org.apache.spark.serializer.KryoSerializer).",
        evidence={"serializer": ser or "unset (default JavaSerializer)"},
        config_changes={"spark.serializer": KRYO})]


@rule("C005", "config", needs_db=False)
def dynamic_allocation_off(ctx):
    if str(ctx.conf.get("spark.dynamicAllocation.enabled", "")).strip().lower() != "false":
        return []
    if not _set(ctx, "spark.executor.instances"):
        return []
    instances = ctx.conf_int("spark.executor.instances", 0)
    return [Finding(
        "C005", "config", Severity.INFO, "Dynamic allocation disabled",
        f"Dynamic allocation is off with a fixed {instances} executor(s); the executor "
        "count cannot follow the workload.",
        "Enable dynamic allocation (spark.dynamicAllocation.enabled=true) unless a fixed "
        "executor count is required.",
        evidence={"instances": instances},
        config_changes={"spark.dynamicAllocation.enabled": "true"})]


@rule("C006", "config", needs_db=False)
def low_default_parallelism(ctx):
    if not _set(ctx, "spark.default.parallelism"):
        return []
    par = ctx.conf_int("spark.default.parallelism", -1)
    if par < 0:
        return []
    cores = max(ctx.conf_int("spark.executor.cores", 1), 1)
    if _set(ctx, "spark.executor.instances"):
        instances = ctx.conf_int("spark.executor.instances", 1)
        total = instances * cores
        if par > 2 * total:
            return []
        why = (f"spark.default.parallelism is {par}, at most 2x the {total} total executor "
               f"cores ({instances} x {cores})")
    else:
        if par > 8:
            return []
        total = None
        why = f"spark.default.parallelism is {par} with spark.executor.instances unset"
    target = max(16, 3 * total) if total else 16
    return [Finding(
        "C006", "config", Severity.WARNING, "Low default parallelism",
        why + "; RDD operations will run too few tasks to use the cluster.",
        f"Set spark.default.parallelism to about 3x total cores ({target}).",
        evidence={"default_parallelism": par, "total_cores": total, "executor_cores": cores},
        config_changes={"spark.default.parallelism": str(target)})]


@rule("C007", "config", needs_db=False)
def serverless_preinit_idle(ctx):
    run = ctx.run
    if run is None or run.ref.platform != Platform.SERVERLESS:
        return []
    details = run.details or {}
    cap = details.get("initial_capacity") or {}
    stop = details.get("auto_stop") or {}
    workers = {k: int((v or {}).get("workerCount") or 0) for k, v in cap.items()}
    if not any(n > 0 for n in workers.values()):
        return []
    listed = ", ".join(f"{k}: {n}" for k, n in workers.items())
    if stop.get("enabled") is False:
        return [Finding(
            "C007", "config", Severity.INFO, "Pre-initialised Serverless capacity left idle",
            f"The application pre-initialises workers ({listed}) and auto-stop is disabled, "
            "so pre-initialised workers are billed until the application is stopped.",
            "Enable autoStopConfiguration (for batch schedules with a short "
            "idleTimeoutMinutes) or drop pre-initialised capacity.",
            evidence={"initial_workers": workers, "auto_stop_enabled": False})]
    idle = stop.get("idleTimeoutMinutes")
    if idle is None or idle < 15:
        return []
    return [Finding(
        "C007", "config", Severity.INFO, "Pre-initialised Serverless capacity left idle",
        f"The application pre-initialises workers ({listed}) "
        f"and auto-stops only after {idle} idle minutes; pre-initialised workers are billed "
        "while the application is started.",
        "For batch schedules, lower autoStopConfiguration idleTimeoutMinutes or drop "
        "pre-initialised capacity.",
        evidence={"initial_workers": workers, "idle_timeout_minutes": idle})]
