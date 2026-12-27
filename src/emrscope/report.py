"""Terminal (rich) and JSON rendering of an AnalysisResult."""
from __future__ import annotations

import dataclasses
import json
from datetime import date, datetime
from enum import Enum
from pathlib import Path
from typing import TYPE_CHECKING

from rich.console import Console
from rich.panel import Panel
from rich.table import Table
from rich.text import Text

from emrscope.rules.base import _SEV_ORDER, Finding, Severity
from emrscope.units import fmt_duration

if TYPE_CHECKING:
    from emrscope.analyze import AnalysisResult

_SEV_STYLE = {Severity.CRITICAL: "bold red", Severity.WARNING: "yellow", Severity.INFO: "cyan"}
_EVIDENCE_ITEMS = 3


_DA = "spark.dynamicAllocation.enabled"
_MAX_EXECUTORS = "spark.dynamicAllocation.maxExecutors"
_INSTANCES = "spark.executor.instances"
_PARALLELISM = "spark.default.parallelism"


def merged_config_changes(findings: list[Finding]) -> dict[str, str]:
    """Merge config_changes so the most severe finding wins a key conflict, then
    reconcile the block so it is consistent as a whole.

    Findings are applied from least to most severe; equal severities are applied in the
    given (run_rules) order, so the later one wins among equals.
    """
    order = sorted(range(len(findings)), key=lambda i: -_SEV_ORDER[findings[i].severity])
    out: dict[str, str] = {}
    for i in order:
        out.update(findings[i].config_changes)
    return _reconcile(out, [findings[i] for i in reversed(order)])


def _reconcile(out: dict[str, str], by_severity: list[Finding]) -> dict[str, str]:
    """With dynamic allocation on, a fixed spark.executor.instances contradicts it, so it
    is dropped. spark.default.parallelism is recomputed (3x total cores, at least 16)
    from the recommended executor count, not the current one."""
    if out.get(_DA, "").strip().lower() == "true":
        out.pop(_INSTANCES, None)
    executors = out.get(_MAX_EXECUTORS) or out.get(_INSTANCES)
    if _PARALLELISM in out and executors:
        cores = out.get("spark.executor.cores") or next(
            (f.evidence["executor_cores"] for f in by_severity
             if f.evidence.get("executor_cores")), None)
        try:
            n, c = int(executors), int(cores)
        except (TypeError, ValueError):
            return out
        out[_PARALLELISM] = str(max(16, 3 * n * c))
    return out


def _duration(result: AnalysisResult) -> str:
    r = result.run
    if r.started_at is None or r.ended_at is None:
        return "unknown"
    return fmt_duration(int((r.ended_at - r.started_at).total_seconds() * 1000))


def _header(result: AnalysisResult, console: Console) -> None:
    r = result.run
    grid = Table.grid(padding=(0, 2))
    grid.add_column(style="bold")
    grid.add_column()
    spark = (result.event_log.spark_version if result.event_log else None) or "unknown"
    rows = [("Run", str(r.ref)), ("Platform", r.ref.platform.value), ("Name", r.name),
            ("State", r.state), ("Duration", _duration(result)), ("Spark version", spark),
            ("Analysis", "deep" if result.deep else "reduced")]
    if r.release_label:
        rows.insert(5, ("Release", r.release_label))
    for k, v in rows:
        grid.add_row(k, Text(str(v)))
    console.print(Panel(grid, title=Text(f"emrscope {r.ref}"), expand=False))


def _notes(result: AnalysisResult, console: Console) -> None:
    if result.unsupported_reason:
        console.print(Panel(Text(result.unsupported_reason), title="Unsupported run",
                            style="yellow", expand=False))
    for n in result.notes:
        console.print(Text(f"note: {n}", style="yellow"))
    for e in result.rule_errors:
        console.print(Text(f"rule error: {e}", style="red"))


def _root_cause(result: AnalysisResult, console: Console) -> None:
    failures = [f for f in result.findings if f.rule_id == "F001"]
    if not failures or result.run.state != "FAILED":
        return
    console.rule("Failure evidence")
    for f in failures:
        console.print(Text(f"[{f.rule_id}] {f.title}", style=_SEV_STYLE[f.severity]))
        console.print(Text(f.detail))
        console.print(Text(f"Fix: {f.recommendation}", style="green"))


def _evidence(f: Finding) -> str:
    return ", ".join(f"{k}={v}" for k, v in list(f.evidence.items())[:_EVIDENCE_ITEMS])


def _findings(result: AnalysisResult, console: Console) -> None:
    console.rule("Findings")
    if not result.findings:
        console.print("No findings.")
        return
    t = Table(show_lines=False)
    for col in ("Severity", "Rule", "Confidence", "Title", "Stage", "Key evidence"):
        t.add_column(col)
    for f in result.findings:
        t.add_row(Text(f.severity.value, style=_SEV_STYLE[f.severity]), Text(f.rule_id),
                  Text(f.confidence), Text(f.title), Text("-" if f.stage_id is None else str(f.stage_id)),
                  Text(_evidence(f)))
    console.print(t)


def _config(result: AnalysisResult, console: Console) -> None:
    changes = merged_config_changes(result.findings)
    if not changes:
        return
    console.rule("Recommended config changes")
    body = "\n".join(f"{k}={v}" for k, v in sorted(changes.items()))
    console.print(Panel(Text(body), title="spark-defaults", expand=False))


def render(result: AnalysisResult, console: Console) -> None:
    _header(result, console)
    _notes(result, console)
    _root_cause(result, console)
    _findings(result, console)
    _config(result, console)


def _default(o):
    if isinstance(o, (datetime, date)):
        return o.isoformat()
    if isinstance(o, Path):
        return str(o)
    if isinstance(o, Enum):
        return o.value
    raise TypeError(f"not JSON serialisable: {type(o).__name__}")


def to_json(result: AnalysisResult) -> str:
    """The result as JSON, plus the merged config_changes (the same block as result.json)."""
    data = {**dataclasses.asdict(result),
            "config_changes": merged_config_changes(result.findings)}
    return json.dumps(data, indent=2, default=_default)
