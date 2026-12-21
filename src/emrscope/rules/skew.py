"""Skew and partitioning rules S001-S007."""
from __future__ import annotations

from math import ceil

from ..units import fmt_bytes
from .base import AnalysisContext, Finding, Severity, rule

MB = 2**20
CAP = 5

# Successful tasks of the latest attempt of each stage.
_OK = """
ok as (
  select t.* from tasks t
  join (select stage_id, max(stage_attempt) a from tasks group by stage_id) l
    on t.stage_id = l.stage_id and t.stage_attempt = l.a
  where coalesce(t.failed, false) = false and coalesce(t.killed, false) = false
)"""


def _q(ctx: AnalysisContext, body: str, params: list | None = None) -> list[tuple]:
    """Run `body` (a select over the CTE `ok`) and return rows."""
    return ctx.db.execute(f"with {_OK} {body}", params or []).fetchall()


def _skew(ctx, rid, title, col, min_tasks, min_max, unit, rec) -> list[Finding]:
    ratio_t = ctx.thresholds["skew_ratio"]
    rows = _q(ctx, f"""
        select stage_id, count(*) n, max({col}) mx, median({col}) med,
               quantile_cont({col}, 0.95) p95,
               count(*) filter (where {col} > 3 * median_v) strag, ratio from (
          select *, median({col}) over (partition by stage_id) median_v,
                 max({col}) over (partition by stage_id)
                   / greatest(median({col}) over (partition by stage_id), 1) ratio
          from ok where {col} is not null)
        group by stage_id, ratio
        having count(*) >= ? and max({col}) > ? and ratio > ?
        order by ratio desc, stage_id limit {CAP}""", [min_tasks, min_max, ratio_t])
    out = []
    fmt = fmt_bytes if unit == "bytes" else (lambda v: f"{v / 1000:.1f}s")
    for sid, n, mx, med, p95, strag, ratio in rows:
        out.append(Finding(
            rid, "skew", Severity.WARNING, title,
            f"Stage {sid}: max {fmt(mx)} vs median {fmt(med)} across {n} tasks "
            f"({ratio:.1f}x); {strag} straggler task(s) exceed 3x the median.",
            rec,
            evidence={"max": int(mx), "median": float(med), "p95": float(p95),
                      "stragglers": int(strag), "tasks": int(n), "ratio": float(ratio),
                      **({"max_ms": int(mx), "median_ms": float(med), "p95_ms": float(p95)}
                         if unit == "ms" else
                         {"max_bytes": int(mx), "median_bytes": float(med),
                          "p95_bytes": float(p95)})},
            stage_id=int(sid)))
    return out


@rule("S001", "skew")
def task_duration_skew(ctx):
    return _skew(ctx, "S001", "Task duration skew", "run_ms",
                 ctx.thresholds["skew_min_tasks"], ctx.thresholds["skew_min_ms"], "ms",
                 "Enable AQE skew join (spark.sql.adaptive.skewJoin.enabled=true), salt hot "
                 "keys, or repartition on a higher-cardinality key.")


@rule("S002", "skew")
def shuffle_read_skew(ctx):
    return _skew(ctx, "S002", "Shuffle read skew", "shuffle_read_bytes",
                 ctx.thresholds["skew_min_tasks"], ctx.thresholds["shuffle_skew_min_bytes"],
                 "bytes",
                 "Enable AQE skew join (spark.sql.adaptive.skewJoin.enabled=true), salt hot "
                 "keys, or repartition on a higher-cardinality key.")


@rule("S003", "skew")
def oversized_partitions(ctx):
    rows = _q(ctx, f"""
        select stage_id, count(*) n, median(b) med, sum(b) total, sum(i) inp, sum(s) shuf
        from (
          select stage_id, coalesce(input_bytes, 0) i, coalesce(shuffle_read_bytes, 0) s,
                 coalesce(input_bytes, 0) + coalesce(shuffle_read_bytes, 0) b
          from ok) group by stage_id
        having median(b) > ? order by med desc, stage_id limit {CAP}""",
        [ctx.thresholds["partition_bytes_high"]])
    out = []
    for sid, n, med, total, inp, shuf in rows:
        evidence = {"median_bytes": float(med), "stage_total_bytes": int(total),
                    "input_bytes": int(inp), "shuffle_read_bytes": int(shuf),
                    "tasks": int(n)}
        if inp >= shuf:
            # Scan stage: task count follows input splits, not shuffle partitions.
            detail = (f"Stage {sid}: median task processes {fmt_bytes(med)} across {n} "
                      "tasks; input splits are too large, which risks spill and long tasks.")
            rec = ("Lower spark.sql.files.maxPartitionBytes to 128 MiB (134217728) so the "
                   "scan is split into more, smaller tasks.")
            changes = {"spark.sql.files.maxPartitionBytes": str(128 * MB)}
        else:
            target = ceil(total / (128 * MB))
            detail = (f"Stage {sid}: median task processes {fmt_bytes(med)} across {n} "
                      "tasks, which risks spill and long tasks.")
            rec = (f"Increase spark.sql.shuffle.partitions to about {target} "
                   "(roughly 128 MiB per partition) or enable AQE coalescing/splitting.")
            changes = {"spark.sql.shuffle.partitions": str(target)}
        out.append(Finding("S003", "skew", Severity.WARNING, "Oversized partitions",
                           detail, rec, evidence=evidence, config_changes=changes,
                           stage_id=int(sid)))
    return out


@rule("S004", "skew")
def tiny_tasks(ctx):
    rows = _q(ctx, f"""
        select stage_id, count(*) n, median(run_ms) med from ok where run_ms is not null
        group by stage_id having count(*) >= ? and median(run_ms) < ?
        order by n desc, stage_id limit {CAP}""",
        [ctx.thresholds["tiny_task_min_tasks"], ctx.thresholds["tiny_task_ms"]])
    if not rows:
        return []
    aqe_on = str(ctx.conf.get("spark.sql.adaptive.enabled", "")).strip().lower() != "false"
    coalesce = "spark.sql.adaptive.coalescePartitions.enabled"
    coalesce_off = str(ctx.conf.get(coalesce, "")).strip().lower() == "false"
    changes: dict[str, str] = {}
    if aqe_on and coalesce_off:
        rec = f"Use fewer partitions or re-enable AQE coalescing ({coalesce}=true)."
        changes = {coalesce: "true"}
    elif aqe_on:
        # AQE already coalesces shuffle partitions, so these are scan or RDD stages.
        rec = ("Use fewer partitions: AQE coalescing is already on, so raise "
               "spark.sql.files.maxPartitionBytes for scans or coalesce() the RDD.")
    else:
        rec = ("Use fewer partitions or enable AQE (spark.sql.adaptive.enabled=true), "
               "which coalesces small shuffle partitions.")
    return [Finding(
        "S004", "skew", Severity.INFO, "Tiny tasks",
        f"Stage {sid}: {n} tasks with a median run time of {med:.0f} ms; scheduling "
        "overhead likely dominates.",
        rec,
        evidence={"tasks": int(n), "median_ms": float(med)},
        config_changes=dict(changes),
        stage_id=int(sid)) for sid, n, med in rows]


@rule("S005", "skew")
def spill(ctx):
    rows = _q(ctx, f"""
        select stage_id, sum(coalesce(disk_spill, 0)) d, sum(coalesce(memory_spill, 0)) m
        from ok group by stage_id having sum(coalesce(disk_spill, 0)) > 0
        order by d desc, stage_id limit {CAP}""")
    return [Finding(
        "S005", "skew", Severity.WARNING, "Spill to disk",
        f"Stage {sid} spilled {fmt_bytes(d)} to disk ({fmt_bytes(m)} in memory).",
        "Increase spark.sql.shuffle.partitions or executor memory so each task's data "
        "fits in memory.",
        evidence={"disk_spill_bytes": int(d), "memory_spill_bytes": int(m)},
        stage_id=int(sid), confidence="confirmed") for sid, d, m in rows]


@rule("S006", "skew")
def default_shuffle_partitions(ctx):
    if str(ctx.conf.get("spark.sql.shuffle.partitions", "200")).strip() != "200":
        return []
    if str(ctx.conf.get("spark.sql.adaptive.enabled", "")).strip().lower() != "false":
        return []
    lo, hi = ctx.thresholds["partition_bytes_low"], ctx.thresholds["partition_bytes_high"]
    rows = _q(ctx, """
        select stage_id, median(shuffle_read_bytes) med from ok
        where shuffle_read_bytes is not null
        group by stage_id having count(*) = 200 and sum(shuffle_read_bytes) > 0
           and (median(shuffle_read_bytes) < ? or median(shuffle_read_bytes) > ?)
        order by stage_id limit 1""", [lo, hi])
    if not rows:
        return []
    sid, med = rows[0]
    return [Finding(
        "S006", "skew", Severity.INFO, "Default shuffle partitions",
        f"spark.sql.shuffle.partitions is the default 200 with AQE off, and stage {sid} "
        f"has 200 tasks reading a median of {fmt_bytes(med)} each.",
        "Size spark.sql.shuffle.partitions to the data (about 128 MiB per partition) or "
        "enable AQE (spark.sql.adaptive.enabled=true).",
        evidence={"median_shuffle_read_bytes": float(med), "tasks": 200},
        stage_id=int(sid))]


@rule("S007", "skew")
def small_output_files(ctx):
    rows = _q(ctx, f"""
        select stage_id, count(*) n, median(output_bytes) med from ok
        where output_bytes > 0 group by stage_id
        having count(*) >= ? and median(output_bytes) < ?
        order by med, stage_id limit {CAP}""",
        [ctx.thresholds["small_file_min_tasks"], ctx.thresholds["small_file_bytes"]])
    return [Finding(
        "S007", "skew", Severity.WARNING, "Small output files",
        f"Stage {sid}: {n} tasks wrote a median of {fmt_bytes(med)} each, producing "
        "many small files.",
        "coalesce/repartition before the write, set spark.sql.files.maxRecordsPerFile, "
        "or tune AQE spark.sql.adaptive.advisoryPartitionSizeInBytes.",
        evidence={"tasks": int(n), "median_output_bytes": float(med)},
        stage_id=int(sid)) for sid, n, med in rows]
