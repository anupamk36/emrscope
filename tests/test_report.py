import json
from datetime import datetime, timezone
from pathlib import Path

from rich.console import Console

from emrscope.analyze import AnalysisResult
from emrscope.model import Platform, Run, RunRef
from emrscope.parse.loader import LoadResult
from emrscope.parse.logscan import LogMatch
from emrscope.report import merged_config_changes, render, to_json
from emrscope.rules.base import Finding, Severity

T0 = datetime(2026, 12, 1, 10, 0, tzinfo=timezone.utc)


def f(rid, sev, changes=None, category="config", stage=None, evidence=None):
    return Finding(rid, category, sev, f"title {rid}", f"detail {rid}", f"rec {rid}",
                   evidence=evidence or {}, config_changes=changes or {}, stage_id=stage)


def result(**kw):
    run = Run(ref=RunRef(Platform.PROVISIONED, "j-ABC", "s-XYZ"), name="producer [nightly]",
              state="FAILED", started_at=T0, ended_at=T0.replace(minute=20),
              details={"cluster_started_at": T0})
    findings = [
        f("F001", Severity.CRITICAL, category="failure",
          evidence={"pattern_id": "MAX_RESULT_SIZE", "count": 1}),
        f("R006", Severity.CRITICAL, {"spark.dynamicAllocation.enabled": "true",
                                      "spark.executor.instances": "50"},
          category="resource", stage=0, evidence={"max_stage_tasks": 201}),
        f("C006", Severity.WARNING, {"spark.default.parallelism": "16"}),
    ]
    base = dict(run=run, findings=findings,
                log_matches=[LogMatch("MAX_RESULT_SIZE", 1, "bigger than ...", "/c/stderr")],
                deep=True,
                event_log=LoadResult(Path("/c/events.duckdb"), "application_1_0001", "app",
                                     "3.5.1", False, False, 10, 0, 0),
                notes=["event log incomplete"], rule_errors=[], unsupported_reason=None,
                effective_conf={"spark.executor.cores": "4"})
    base.update(kw)
    return AnalysisResult(**base)


def text(res):
    console = Console(record=True, width=160)
    render(res, console)
    return console.export_text()


def test_render_contains_sections():
    out = text(result())
    assert "Confidence" in out and "spark.dynamicAllocation.enabled" in out
    order = [out.index(s) for s in ("j-ABC/s-XYZ", "event log incomplete", "Failure evidence",
                                    "R006", "Recommended config changes")]
    assert order == sorted(order)
    assert "producer [nightly]" in out  # user text is not parsed as markup
    assert "3.5.1" in out and "deep" in out and "20m 0s" in out
    assert "spark.dynamicAllocation.enabled=true" in out and "spark-defaults" in out


def test_render_reduced_and_unsupported():
    out = text(result(deep=False, event_log=None, findings=[],
                      unsupported_reason="Structured Streaming is not supported",
                      notes=["deep analysis unavailable: do X"]))
    assert "reduced" in out and "Structured Streaming is not supported" in out
    assert "do X" in out and "Failure evidence" not in out
    assert "Recommended config changes" not in out


def test_to_json_roundtrip():
    data = json.loads(to_json(result()))
    assert data["findings"][0]["rule_id"] == "F001"
    assert data["findings"][0]["severity"] == "critical"
    assert data["run"]["started_at"] == "2026-12-01T10:00:00+00:00"
    assert data["run"]["ref"]["platform"] == "provisioned"
    assert data["event_log"]["db_path"] == "/c/events.duckdb"
    assert to_json(result()) == to_json(result())


def test_merged_config_changes_most_severe_wins():
    findings = [  # run_rules order: by severity, then rule id
        f("R006", Severity.CRITICAL, {"spark.executor.instances": "50", "a": "crit"}),
        f("C003", Severity.WARNING, {"spark.sql.adaptive.enabled": "true", "a": "warn"}),
        f("Q002", Severity.WARNING, {"spark.sql.adaptive.enabled": "true", "b": "q002"}),
        f("S004", Severity.WARNING, {"b": "s004"}),
        f("C004", Severity.INFO, {"a": "info", "c": "info"}),
    ]
    assert merged_config_changes(findings) == {
        "spark.executor.instances": "50", "a": "crit", "spark.sql.adaptive.enabled": "true",
        "b": "s004", "c": "info"}
    assert merged_config_changes([]) == {}


def test_merged_config_drops_instances_when_dynamic_allocation_is_on():
    findings = [
        f("R006", Severity.CRITICAL, {"spark.dynamicAllocation.enabled": "true",
                                      "spark.dynamicAllocation.maxExecutors": "10"},
          evidence={"executor_cores": 4}),
        f("C006", Severity.WARNING, {"spark.default.parallelism": "16"},
          evidence={"executor_cores": 4}),
        f("X999", Severity.INFO, {"spark.executor.instances": "50"}),
    ]
    assert merged_config_changes(findings) == {
        "spark.dynamicAllocation.enabled": "true", "spark.dynamicAllocation.maxExecutors": "10",
        "spark.default.parallelism": "120"}


def test_merged_config_parallelism_uses_recommended_cores():
    findings = [
        f("R006", Severity.CRITICAL, {"spark.dynamicAllocation.enabled": "true",
                                      "spark.dynamicAllocation.maxExecutors": "2"},
          evidence={"executor_cores": 8}),
        f("C001", Severity.WARNING, {"spark.executor.cores": "5"}),
        f("C006", Severity.WARNING, {"spark.default.parallelism": "16"}),
    ]
    assert merged_config_changes(findings)["spark.default.parallelism"] == "30"


def test_to_json_includes_the_merged_config_changes():
    data = json.loads(to_json(result()))
    assert data["config_changes"] == merged_config_changes(result().findings)
    assert data["config_changes"]
