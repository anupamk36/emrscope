"""Failure rules F001-F002."""
from __future__ import annotations

from ..parse.logscan import LogMatch
from ..redact import redact_text
from ..units import fmt_bytes
from .base import AnalysisContext, Finding, Severity, rule

CAP = 5

# Most specific cause first. STAGE_FAILURE is reported only when none of these matched.
PRIORITY = ["MAX_RESULT_SIZE", "JAVA_OOM", "CONTAINER_MEMORY_KILLED", "NO_SPACE",
            "GC_OVERHEAD", "FETCH_FAILED", "EXECUTOR_LOST", "S3_SLOWDOWN"]

TITLES = {
    "MAX_RESULT_SIZE": "Driver result size limit exceeded",
    "JAVA_OOM": "Java out of memory",
    "CONTAINER_MEMORY_KILLED": "Container killed for exceeding memory",
    "NO_SPACE": "No space left on device",
    "GC_OVERHEAD": "GC overhead limit exceeded",
    "FETCH_FAILED": "Shuffle fetch failed",
    "EXECUTOR_LOST": "Executors lost",
    "S3_SLOWDOWN": "S3 request throttling",
    "STAGE_FAILURE": "Job aborted due to stage failure",
}

RECOMMENDATIONS = {
    "MAX_RESULT_SIZE": (
        "The driver collected more than spark.driver.maxResultSize (current: {value}). "
        "Avoid collect()/toPandas()/large broadcast of results; write results to S3 instead. "
        "Raising the limit only moves the failure to driver OOM."),
    "JAVA_OOM": (
        "A JVM ran out of heap (java.lang.OutOfMemoryError). On executors, raise "
        "spark.executor.memory or spark.sql.shuffle.partitions so each task holds less data; "
        "on the driver, avoid collect()/toPandas() and raise spark.driver.memory."),
    "CONTAINER_MEMORY_KILLED": (
        "YARN killed a container for exceeding its memory limit, so off-heap and native "
        "memory outgrew the overhead allowance. Raise spark.executor.memoryOverhead (for "
        "example to 15-20% of spark.executor.memory) or lower spark.executor.cores so fewer "
        "tasks share each container."),
    "NO_SPACE": (
        "A node ran out of local disk, usually from shuffle or spill files. Add or enlarge "
        "the EBS volumes on core and task nodes, raise spark.sql.shuffle.partitions to cut "
        "per-task spill, and fix any skew that piles data onto one node."),
    "GC_OVERHEAD": (
        "A JVM spent nearly all its time in garbage collection. Raise spark.executor.memory, "
        "lower spark.executor.cores so fewer tasks share the heap, or cache and broadcast "
        "less data."),
    "FETCH_FAILED": (
        "Tasks could not fetch shuffle blocks, usually because the executor that wrote them "
        "was lost or overloaded. Fix the executor loss first, keep the external shuffle "
        "service on (spark.shuffle.service.enabled=true), and consider raising "
        "spark.shuffle.io.maxRetries."),
    "EXECUTOR_LOST": (
        "Executors were lost mid-job, commonly from container memory kills, node "
        "decommissioning or Spot interruptions. Check the YARN and node logs for the cause: "
        "for memory, raise spark.executor.memoryOverhead; for Spot, run core nodes On-Demand "
        "or enable spark.decommission.enabled=true."),
    "S3_SLOWDOWN": (
        "S3 throttled requests (503 Slow Down) because too many requests hit the same "
        "prefix. Spread data across more prefixes, write fewer and larger files, and raise "
        "fs.s3.maxRetries so throttled EMRFS requests back off and retry."),
    "STAGE_FAILURE": (
        "A stage failed repeatedly and Spark aborted the job, but the logs did not match a "
        "more specific cause. Read the stack trace around the first matching line and the "
        "failed tasks' end reasons to find the root cause."),
}


def _max_result_size(ctx: AnalysisContext) -> str:
    return str(ctx.conf.get("spark.driver.maxResultSize", "")).strip() or "default 1g"


def _finding(ctx: AnalysisContext, pid: str, matches: list[LogMatch]) -> Finding:
    matches = sorted(matches, key=lambda m: (m.source, m.first_line))
    count = sum(m.count for m in matches)
    first = matches[0]
    rec = RECOMMENDATIONS[pid]
    if pid == "MAX_RESULT_SIZE":
        rec = rec.format(value=_max_result_size(ctx))
    return Finding(
        "F001", "failure", Severity.CRITICAL, TITLES[pid],
        f"The logs matched {pid} {count} time(s), e.g. in {first.source}.",
        rec,
        evidence={"pattern_id": pid, "count": count, "source": first.source,
                  "first_line": redact_text(first.first_line)},
        confidence="unknown" if pid == "STAGE_FAILURE" else "possible")


@rule("F001", "failure", needs_db=False)
def failure_root_cause(ctx):
    by_pid: dict[str, list[LogMatch]] = {}
    for m in ctx.log_matches:
        by_pid.setdefault(m.pattern_id, []).append(m)
    out = [_finding(ctx, pid, by_pid[pid]) for pid in PRIORITY if pid in by_pid]
    if not out and "STAGE_FAILURE" in by_pid:
        out.append(_finding(ctx, "STAGE_FAILURE", by_pid["STAGE_FAILURE"]))
    return out


@rule("F002", "failure")
def large_results_to_driver(ctx):
    rows = ctx.db.execute(f"""
        select stage_id, count(*) n, sum(result_size) total from tasks
        where result_size is not null group by stage_id having sum(result_size) > ?
        order by total desc, stage_id limit {CAP}""",
        [ctx.thresholds["result_size_high_bytes"]]).fetchall()
    return [Finding(
        "F002", "failure", Severity.WARNING, "Large results sent to the driver",
        f"Stage {sid}: {n} tasks returned {fmt_bytes(total)} of results to the driver; "
        "this risks hitting spark.driver.maxResultSize or driver OOM.",
        "Avoid collect()/toPandas() or large driver-side results; aggregate on executors "
        "or write results to S3 instead.",
        evidence={"result_bytes": int(total), "tasks": int(n)},
        stage_id=int(sid)) for sid, n, total in rows]
