"""Timeline rules T001-T002."""
from __future__ import annotations

from collections.abc import Iterable

from ..redact import redact_text
from ..units import fmt_duration
from .base import AnalysisContext, Finding, Severity, rule

REASON_MAX = 200


def _one(ctx: AnalysisContext, sql: str, params: list | None = None):
    return ctx.db.execute(sql, params or []).fetchone()


def _busy_ms(intervals_sorted: Iterable[tuple[int, int]]) -> int:
    """Total length of the union of (start, end) intervals sorted by start."""
    busy, cur_s, cur_e = 0, None, None
    for s, e in intervals_sorted:
        if cur_e is None or s > cur_e:
            if cur_e is not None:
                busy += cur_e - cur_s
            cur_s, cur_e = s, e
        else:
            cur_e = max(cur_e, e)
    if cur_e is not None:
        busy += cur_e - cur_s
    return busy


def _headline(reason: str) -> str:
    """First non-blank line of a (possibly multi-line) reason, redacted and capped."""
    line = next((ln for ln in reason.splitlines() if ln.strip()), reason)
    return redact_text(line.strip())[:REASON_MAX]


@rule("T001", "timeline")
def driver_bound(ctx):
    start, end = _one(ctx, "select min(start_ms), max(end_ms) from app")
    if end is None:
        end = _one(ctx, "select max(finish_ms) from tasks")[0]
    if start is None or end is None or end - start < ctx.thresholds["min_app_duration_ms"]:
        return []
    first = _one(ctx, "select min(added_ms) from executors")[0]
    if first is None or end <= first:
        return []
    rows = ctx.db.execute("""
        select greatest(launch_ms, ?) s, least(finish_ms, ?) e from tasks
        where launch_ms is not null and finish_ms is not null
          and finish_ms > ? and launch_ms < ?
        order by s, e""", [first, end, first, end]).fetchall()
    if not rows:
        return []
    window = end - first
    busy = _busy_ms(rows)
    idle = 1 - busy / window
    if idle <= ctx.thresholds["driver_idle_fraction"]:
        return []
    return [Finding(
        "T001", "timeline", Severity.WARNING, "Driver-bound time",
        f"No task was running for {idle:.0%} of the time between the first executor "
        f"joining and the application ending ({fmt_duration(window - busy)} of "
        f"{fmt_duration(window)}); the driver was working alone.",
        "Look for collect(), toPandas(), driver-side loops, or large file listings, and "
        "move the work to executors.",
        evidence={"idle_fraction": idle, "busy_ms": int(busy), "window_ms": int(window)})]


@rule("T002", "timeline")
def retries(ctx):
    retried = _one(ctx, "select count(distinct stage_id) from stages where attempt_id > 0")[0]
    failed = _one(ctx, "select count(*) from tasks where failed")[0]
    if not retried and not failed:
        return []
    top = ctx.db.execute("""
        select reason, count(*) n from (
          select end_reason reason from tasks where failed and end_reason is not null
          union all
          select failure_reason from stages where failure_reason is not null)
        group by reason order by n desc, reason limit 3""").fetchall()
    reasons = [{"reason": _headline(r), "count": int(n)} for r, n in top]
    return [Finding(
        "T002", "timeline", Severity.WARNING, "Stage retries and task failures",
        f"{retried} stage(s) were retried and {failed} task(s) failed; retries re-run "
        "completed work and lengthen the run.",
        "Fix the root cause behind the top failure reasons (often memory pressure, lost "
        "executors or shuffle fetch failures) rather than relying on retries.",
        evidence={"retried_stages": int(retried), "failed_tasks": int(failed),
                  "top_reasons": reasons})]
