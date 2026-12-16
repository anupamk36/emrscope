"""Analysis orchestrator: collect, parse, scan, run rules, return one result."""
from __future__ import annotations

import dataclasses
import json
import os
import shutil
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import TypeVar

from emrscope.auth import AuthError
from emrscope.collect.base import Collector
from emrscope.config import Config
from emrscope.doctor import EVENT_LOG_FIX, S3_MONITORING_FIX, run_doctor
from emrscope.model import Platform, Run, RunRef
from emrscope.parse.loader import LoadResult, load_event_log, open_db
from emrscope.parse.logscan import LogMatch, scan_logs
from emrscope.parse.reader import discover_event_log_files
from emrscope.redact import redact_conf, redact_text
from emrscope.results import save_result
from emrscope.rules.base import AnalysisContext, Finding, run_rules

T = TypeVar("T")
DB_NAME = "events.duckdb"
SIDECAR_NAME = "load_result.json"
_MAX_NOTE = 300


@dataclass
class AnalysisResult:
    run: Run
    findings: list[Finding]
    log_matches: list[LogMatch]
    deep: bool
    event_log: LoadResult | None
    notes: list[str]
    rule_errors: list[str]
    unsupported_reason: str | None
    effective_conf: dict[str, str]


class _Unavailable(Exception):
    """An optional step produced nothing; str() is the note text."""


def _optional(step: str, notes: list[str], fn: Callable[[], T]) -> T | None:
    """Run an optional step; any non-auth error becomes a redacted note."""
    try:
        return fn()
    except AuthError:
        raise
    except _Unavailable as e:
        notes.append(f"{step} unavailable: {redact_text(str(e))[:_MAX_NOTE]}")
    except Exception as e:  # noqa: BLE001 - optional steps degrade, they never abort
        first = (str(e).strip().splitlines() or [""])[0]
        msg = f"{type(e).__name__}: {first}" if first else type(e).__name__
        notes.append(f"{step} unavailable: {redact_text(msg)[:_MAX_NOTE]}")
    return None


def _read_sidecar(path: Path, db_path: Path) -> LoadResult:
    data = json.loads(path.read_text())
    data["db_path"] = db_path
    return LoadResult(**data)


def _write_sidecar(path: Path, res: LoadResult) -> None:
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(json.dumps({**dataclasses.asdict(res), "db_path": str(res.db_path)}))
    os.replace(tmp, path)


def _download_and_load(collector: Collector, run: Run, cache_dir: Path,
                       progress: Callable[[str], None]) -> LoadResult:
    db_path, sidecar = cache_dir / DB_NAME, cache_dir / SIDECAR_NAME
    sidecar.unlink(missing_ok=True)  # the pair is only reusable once both are rewritten
    dest = cache_dir / "eventlog"
    shutil.rmtree(dest, ignore_errors=True)
    progress("Downloading event log")
    src = collector.download_event_log(run, dest)
    if src is None:
        raise _Unavailable("no event log found at the expected location")
    files = discover_event_log_files(src)
    if not files:
        raise _Unavailable(f"no event log files in {src.name}")
    progress("Loading event log")
    tmp_db = cache_dir / (DB_NAME + ".tmp")
    res = load_event_log(files, tmp_db)
    os.replace(tmp_db, db_path)
    res = dataclasses.replace(res, db_path=db_path)
    _write_sidecar(sidecar, res)
    return res


def _event_log(collector: Collector, run: Run, cache_dir: Path, refresh: bool,
               notes: list[str], progress: Callable[[str], None]) -> LoadResult | None:
    if run.event_log is None:
        return None
    db_path, sidecar = cache_dir / DB_NAME, cache_dir / SIDECAR_NAME
    if not refresh and db_path.is_file() and sidecar.is_file():
        progress("Reusing cached event log")
        return _read_sidecar(sidecar, db_path)
    return _optional("event log", notes,
                     lambda: _download_and_load(collector, run, cache_dir, progress))


def _unsupported(load: LoadResult | None) -> str | None:
    if load is None:
        return None
    if load.is_streaming:
        return ("Structured Streaming applications are not supported; "
                "only config and log rules ran")
    v = load.spark_version
    if v is not None and not v.startswith("3."):
        return f"Spark {v} is not supported (Spark 3.x only); only config and log rules ran"
    return None


# The doctor check that locates the event log, and the fix to show when it passes but no
# log was found anyway. Other checks (LogUri, managed persistence) don't enable deep analysis.
_EVENT_LOG_CHECK = {Platform.PROVISIONED: ("event logs on S3", EVENT_LOG_FIX),
                    Platform.SERVERLESS: ("S3 monitoring logUri set", S3_MONITORING_FIX)}


def _reduced_fix(run: Run) -> str:
    name, fallback = _EVENT_LOG_CHECK[run.ref.platform]
    check = next(c for c in run_doctor(run) if c.name == name)
    return check.fix if not check.ok and check.fix else fallback


def analyze(ref: RunRef, collector: Collector, config: Config, cache_dir: Path,
            refresh: bool = False, progress: Callable[[str], None] = lambda s: None
            ) -> AnalysisResult:
    cache_dir = Path(cache_dir)
    cache_dir.mkdir(parents=True, exist_ok=True)
    notes: list[str] = []

    progress(f"Describing {ref}")
    run = collector.describe(ref)

    load = _event_log(collector, run, cache_dir, refresh, notes, progress)
    if load is None:
        notes.append(f"deep analysis unavailable: {_reduced_fix(run)}")
    elif not load.complete:
        notes.append("event log incomplete")
    unsupported = _unsupported(load)

    progress("Downloading driver logs")
    drivers = cache_dir / "driverlogs"
    shutil.rmtree(drivers, ignore_errors=True)
    paths = _optional("driver logs", notes,
                      lambda: collector.download_driver_logs(run, drivers)) or []
    progress("Scanning driver logs")
    log_matches = scan_logs(paths)

    progress("Fetching metrics")
    metrics = _optional("metrics", notes, lambda: collector.metrics(run)) or {}

    effective_conf = dict(run.declared_conf)
    con = open_db(load.db_path) if load is not None else None
    try:
        if con is not None:
            effective_conf.update(con.execute("select key, value from env_config").fetchall())
        deep = con is not None and unsupported is None
        progress("Running rules")
        ctx = AnalysisContext(run=run, conf=effective_conf, db=con if deep else None,
                              log_matches=log_matches, metrics=metrics,
                              thresholds=dict(config.thresholds))
        findings, errors = run_rules(ctx)
    finally:
        if con is not None:
            con.close()

    safe_run = dataclasses.replace(
        run, declared_conf=redact_conf(run.declared_conf),
        state_reason=None if run.state_reason is None else redact_text(run.state_reason))
    result = AnalysisResult(
        run=safe_run, findings=findings, log_matches=log_matches, deep=deep, event_log=load,
        notes=notes, rule_errors=[redact_text(e) for e in errors],
        unsupported_reason=unsupported, effective_conf=redact_conf(effective_conf))
    save_result(result, cache_dir)
    return result
