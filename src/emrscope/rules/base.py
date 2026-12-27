"""Rule framework: findings, analysis context, registry and runner."""
from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, field
from enum import StrEnum
from typing import Any, Literal

import duckdb

from ..model import Run
from ..parse.logscan import LogMatch
from ..units import parse_memory_mb
from .metrics import conf_int


class Severity(StrEnum):
    CRITICAL = "critical"
    WARNING = "warning"
    INFO = "info"


_SEV_ORDER = {Severity.CRITICAL: 0, Severity.WARNING: 1, Severity.INFO: 2}


@dataclass
class Finding:
    rule_id: str
    category: str
    severity: Severity
    title: str
    detail: str
    recommendation: str
    evidence: dict[str, Any] = field(default_factory=dict)
    config_changes: dict[str, str] = field(default_factory=dict)
    stage_id: int | None = None
    # Confidence in the finding, not a guarantee that the recommendation will work.
    confidence: Literal["confirmed", "likely", "possible", "unknown"] = "possible"


@dataclass
class AnalysisContext:
    run: Run
    conf: dict[str, str]
    db: duckdb.DuckDBPyConnection | None
    log_matches: list[LogMatch]
    metrics: dict[str, list[float]]
    thresholds: dict[str, float]

    def conf_int(self, key: str, default: int) -> int:
        return conf_int(self.conf, key, default)

    def conf_bool(self, key: str, default: bool) -> bool:
        v = str(self.conf.get(key, "")).strip().lower()
        return True if v == "true" else False if v == "false" else default

    def conf_mem_mb(self, key: str, default_mb: int) -> int:
        try:
            return parse_memory_mb(str(self.conf[key]).strip())
        except (KeyError, ValueError, TypeError):
            return default_mb


RuleFn = Callable[[AnalysisContext], list[Finding]]


@dataclass
class RuleSpec:
    id: str
    category: str
    needs_db: bool
    fn: RuleFn


REGISTRY: list[RuleSpec] = []

# When the key rule fires, the listed rules are dropped as redundant.
SUPPRESSES: dict[str, set[str]] = {"R006": {"C005"}}


def rule(id: str, category: str, needs_db: bool = True) -> Callable[[RuleFn], RuleFn]:
    def deco(fn: RuleFn) -> RuleFn:
        REGISTRY.append(RuleSpec(id, category, needs_db, fn))
        return fn
    return deco


def _sorted(findings: list[Finding]) -> list[Finding]:
    return sorted(findings, key=lambda f: (_SEV_ORDER[f.severity], f.rule_id))


def run_rules(ctx: AnalysisContext) -> tuple[list[Finding], list[str]]:
    import emrscope.rules  # noqa: F401  (ensures all rule modules are registered)

    findings: list[Finding] = []
    errors: list[str] = []
    for spec in list(REGISTRY):
        if spec.needs_db and ctx.db is None:
            continue
        try:
            findings.extend(spec.fn(ctx))
        except Exception as e:  # noqa: BLE001 - one bad rule must not stop the rest
            errors.append(f"{spec.id}: {type(e).__name__}: {e}")
    fired = {f.rule_id for f in findings}
    drop = set().union(*(SUPPRESSES[r] for r in fired if r in SUPPRESSES))
    findings = [f for f in findings if f.rule_id not in drop]
    return _sorted(findings), errors
