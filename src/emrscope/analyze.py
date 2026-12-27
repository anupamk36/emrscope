"""Analysis orchestrator: collect, parse, scan, run rules, return one result."""
from __future__ import annotations

import dataclasses
import json
import os
import re
import shutil
import threading
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import TypeVar

from emrscope.auth import AuthError
from emrscope.collect.base import Collector
from emrscope.collect.s3util import Cancelled
from emrscope.config import Config
from emrscope.doctor import EVENT_LOG_FIX, S3_MONITORING_FIX, run_doctor
from emrscope.model import Platform, Run, RunRef
from emrscope.parse.loader import SCHEMA_VERSION, LoadResult, load_event_log, open_db
from emrscope.parse.logscan import LogMatch, scan_logs
from emrscope.parse.reader import discover_event_log_files
from emrscope.redact import redact_conf, redact_text
from emrscope.results import save_result
from emrscope.rules.base import AnalysisContext, Finding, run_rules
from emrscope.summaries import summaries as run_summaries

T = TypeVar("T")
DB_NAME = "events.duckdb"
SIDECAR_NAME = "load_result.json"
_MAX_NOTE = 300
# Run states after which the event log can no longer grow (EMR steps and clusters,
# EMR Serverless job runs). A log cached incomplete before one of these is stale.
TERMINAL_STATES = {"COMPLETED", "CANCELLED", "FAILED", "INTERRUPTED", "TERMINATED",
                   "TERMINATED_WITH_ERRORS", "SUCCESS"}
_STATE_KEY = "run_state"
_SOURCE_KEY = "eventlog_src"
EVENTLOG_DIR = "eventlog"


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
    # Health, jobs, stages, executors and driver-only gaps for the dashboard (summaries.py);
    # {} without an event-log DB (reduced mode).
    summaries: dict = field(default_factory=dict)


class _Unavailable(Exception):
    """An optional step produced nothing; str() is the note text."""


class _NotFound(_Unavailable):
    """The event log is not at the location the collector derived."""


def _optional(step: str, notes: list[str], fn: Callable[[], T]) -> T | None:
    """Run an optional step; any error except auth or cancellation becomes a redacted note."""
    try:
        return fn()
    except (AuthError, Cancelled):
        raise
    except _Unavailable as e:
        notes.append(f"{step} unavailable: {redact_text(str(e))[:_MAX_NOTE]}")
    except Exception as e:  # noqa: BLE001 - optional steps degrade, they never abort
        first = (str(e).strip().splitlines() or [""])[0]
        msg = f"{type(e).__name__}: {first}" if first else type(e).__name__
        notes.append(f"{step} unavailable: {redact_text(msg)[:_MAX_NOTE]}")
    return None


@dataclass
class _Cached:
    """A cache's sidecar: the LoadResult, the run state when it was loaded, and where its
    event-log files are (relative to the cache dir; None for caches written before that)."""
    load: LoadResult
    state_at_load: str | None
    source: str | None


def _read_sidecar(path: Path, db_path: Path) -> _Cached:
    data = json.loads(path.read_text())
    state = data.pop(_STATE_KEY, None)
    source = data.pop(_SOURCE_KEY, None)
    data["db_path"] = db_path
    return _Cached(LoadResult(**data), state, source if isinstance(source, str) else None)


def _write_sidecar(path: Path, res: LoadResult, run_state: str | None,
                   source: str | None = None) -> None:
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(json.dumps({**dataclasses.asdict(res), "db_path": str(res.db_path),
                               _STATE_KEY: run_state, _SOURCE_KEY: source}))
    os.replace(tmp, path)


def _check_cancel(cancel: threading.Event | None) -> None:
    if cancel is not None and cancel.is_set():
        raise Cancelled("analysis cancelled")


class _OtherApp(Exception):
    """The local event-log files belong to another application than the cache."""


def _load_files(src: Path, cache_dir: Path, run_state: str | None,
                app_id: str | None = None) -> LoadResult:
    """Load the event log at src into cache_dir's events.duckdb and write the sidecar. With
    app_id, a log of another application raises _OtherApp and leaves the cache as it was."""
    db_path, sidecar = cache_dir / DB_NAME, cache_dir / SIDECAR_NAME
    files = discover_event_log_files(src)
    if not files:
        raise _NotFound(f"no event log files in {src.name}")
    tmp_db = cache_dir / (DB_NAME + ".tmp")
    res = load_event_log(files, tmp_db)
    if app_id is not None and res.app_id != app_id:
        tmp_db.unlink(missing_ok=True)
        raise _OtherApp(res.app_id)
    sidecar.unlink(missing_ok=True)  # invalidate the old pair only once its replacement is ready
    os.replace(tmp_db, db_path)
    res = dataclasses.replace(res, db_path=db_path)
    try:
        source = src.resolve().relative_to(cache_dir.resolve()).as_posix()
    except ValueError:
        source = None
    _write_sidecar(sidecar, res, run_state, source)
    return res


def _download_and_load(collector: Collector, run: Run, cache_dir: Path,
                       progress: Callable[[str], None],
                       cancel: threading.Event | None = None) -> LoadResult:
    # No rmtree: the collector keeps files whose size still matches the listing
    # (resumable downloads) and removes the rest.
    dest = cache_dir / EVENTLOG_DIR
    progress("Downloading event log")
    src = collector.download_event_log(run, dest, progress=progress, cancel=cancel)
    _check_cancel(cancel)
    if src is None:
        # A collector that knows why (a failed persistent-UI fallback) says so in the note.
        raise _NotFound(run.details.get("event_log_note")
                        or "no event log found at the expected location")
    progress("Loading event log")
    return _load_files(src, cache_dir, run.state)


def _local_event_log(cache_dir: Path, cached: _Cached) -> Path | None:
    """The event log the cache was loaded from, if its files are still in cache_dir: the
    recorded source, else (caches written before it was recorded) the one entry of the
    download dir named after the app, or its only entry."""
    root = cache_dir.resolve()
    if cached.source:
        src = (root / cached.source).resolve()
        if src.is_relative_to(root) and src != root and src.exists():
            return src
        return None
    dest = root / EVENTLOG_DIR
    if not dest.is_dir():
        return None
    managed = dest / "managed"  # where the Serverless dashboard fallback saves its copy
    entries = [p for p in dest.iterdir() if p != managed]
    if managed.is_dir():
        entries += list(managed.iterdir())
    app_id = cached.load.app_id
    named = [p for p in entries if app_id and app_id in p.name]
    if len(named) == 1:
        return named[0]
    return entries[0] if len(entries) == 1 else None


def _rebuild(cache_dir: Path, cached: _Cached, notes: list[str],
             progress: Callable[[str], None]) -> LoadResult | None:
    """Reload a cache written by another loader version from its local event-log files
    (no download). None when the files are gone or are not the cached application's."""
    try:
        src = _local_event_log(cache_dir, cached)
        if src is None or not discover_event_log_files(src):
            return None
    except OSError:
        return None
    progress("Rebuilding the event cache from the downloaded event log")

    def rebuild() -> LoadResult | None:
        try:
            return _load_files(src, cache_dir, cached.state_at_load, cached.load.app_id)
        except _OtherApp:
            return None  # not this run's files: the caller downloads the right log

    return _optional("cached event log rebuild", notes, rebuild)


def _current(cache_dir: Path, cached: _Cached, notes: list[str],
             progress: Callable[[str], None]) -> LoadResult | None:
    """The cached load when its schema is this loader's, else the local rebuild (or None)."""
    if cached.load.schema_version == SCHEMA_VERSION:
        return cached.load
    return _rebuild(cache_dir, cached, notes, progress)


def _stale(cached: LoadResult, state_at_load: str | None, run: Run) -> bool:
    """An incomplete log cached while the run was still going, and the run has ended."""
    return (not cached.complete and run.state in TERMINAL_STATES
            and state_at_load not in TERMINAL_STATES)


def _event_log(collector: Collector, run: Run, cache_dir: Path, refresh: bool,
               notes: list[str], progress: Callable[[str], None],
               cancel: threading.Event | None = None) -> tuple[LoadResult | None, bool]:
    """(load result, whether the log was missing rather than failing to load)."""
    db_path, sidecar = cache_dir / DB_NAME, cache_dir / SIDECAR_NAME
    fallback = None
    if db_path.is_file() and sidecar.is_file():
        cached = _optional("cached event log", notes, lambda: _read_sidecar(sidecar, db_path))
        if cached:
            if run.yarn_app_id and cached.load.app_id == run.yarn_app_id and cached.load.complete:
                fallback = cached
            if not refresh and run.event_log is not None and (
                    not run.yarn_app_id or cached.load.app_id == run.yarn_app_id):
                if not _stale(cached.load, cached.state_at_load, run):
                    current = _current(cache_dir, cached, notes, progress)
                    if current is not None:
                        if current is cached.load:
                            progress("Reusing cached event log")
                        return current, False
                    progress("The cached event log was loaded by an older emrscope and its "
                             "files are gone; downloading again")
                else:
                    progress("Cached event log is incomplete and the run has ended; "
                             "downloading again")
    missing = []

    def attempt() -> LoadResult:
        try:
            return _download_and_load(collector, run, cache_dir, progress, cancel)
        except _NotFound:
            missing.append(True)
            raise

    load = _optional("event log", notes, attempt) if run.event_log is not None else None
    if load is None and fallback and sidecar.is_file():
        notes.append("Remote event log unavailable; using the complete cached Spark event log "
                     "for this YARN application.")
        # An old-schema copy is rebuilt from its local files when they are still here.
        current = (_current(cache_dir, fallback, notes, progress)
                   if (cache_dir / SIDECAR_NAME).is_file() else None)
        return current or fallback.load, False
    return load, run.event_log is None or bool(missing)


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
# log was found anyway.
_EVENT_LOG_CHECK = {Platform.PROVISIONED: ("event logs on S3", EVENT_LOG_FIX),
                    Platform.SERVERLESS: ("S3 monitoring logUri set", S3_MONITORING_FIX)}


def _reduced_fix(run: Run, missing: bool = True) -> str:
    """The doctor's fix when its event-log check fails. When the check passes, the
    settings are already right, so say where no log was found (or that the one found
    could not be loaded) instead of repeating them."""
    name, fallback = _EVENT_LOG_CHECK[run.ref.platform]
    check = next(c for c in run_doctor(run) if c.name == name)
    if not check.ok and check.fix:
        return check.fix
    parts = []
    if run.event_log is not None and run.event_log.uris:
        where = run.event_log.uris[0]
        if not missing:
            parts.append(f"the event log under {where} could not be loaded (see the "
                         "event log note)")
        elif run.event_log.kind == "persistent_ui":
            parts.append(f"no event log found in the persistent application UI of {where}")
        else:
            parts.append(f"no event log found under {where}")
    if note := run.details.get("event_log_note"):
        parts.append(str(note))
    return redact_text("; ".join(parts)) if parts else fallback


def _public_sources(matches: list[LogMatch], uris: list[str]) -> list[LogMatch]:
    """LogMatch.source as the S3 URI the file came from (else its file name), never the
    local cache path, which contains the user's home directory."""
    by_name = {Path(u).name: u for u in uris}
    out = [dataclasses.replace(m, source=by_name.get(Path(m.source).name, Path(m.source).name))
           for m in matches]
    return sorted(out, key=lambda m: (m.pattern_id, m.source))


def _failure_ids(con, run: Run, matches: list[LogMatch]) -> set[str]:
    """Keep only identifiers, not raw failure messages, for log selection."""
    ids = set()
    reasons = [m.first_line for m in matches]
    if run.state == "FAILED" and run.state_reason:
        reasons.append(run.state_reason)
    if con is not None:
        ids.update(eid for eid, in con.execute(
            "select distinct executor_id from tasks where failed and executor_id is not null"
        ).fetchall())
        reasons.extend(reason for reason, in con.execute(
            "select failure_reason from stages where failure_reason is not null"
        ).fetchall())
        for eid, reason in con.execute(
            "select executor_id, removed_reason from executors where removed_reason is not null"
        ).fetchall():
            if eid in ids or re.search(
                r"(?i)\b(?:failed|failure|lost|oom|outofmemoryerror|exceeding memory|"
                r"heartbeat timed out|exit (?:status|code)[: ]+[-]?[1-9]\d*)\b", reason
            ):
                if eid:
                    ids.add(eid)
                reasons.append(reason)
    for reason in reasons:
        ids.update(re.findall(r"\bcontainer_(?:e\d+_)?\d+_\d+_\d+_\d+\b", reason))
        ids.update(re.findall(r"(?i)\b(?:lost executor|executorLostFailure \(executor) (\d+)\b",
                              reason))
    return ids


def analyze(ref: RunRef, collector: Collector, config: Config, cache_dir: Path,
            refresh: bool = False, progress: Callable[[str], None] = lambda s: None,
            cancel: threading.Event | None = None) -> AnalysisResult:
    """Analyse one run. cancel (set on dashboard shutdown) is checked between steps and
    between downloaded files; a set cancel raises Cancelled."""
    cache_dir = Path(cache_dir)
    cache_dir.mkdir(parents=True, exist_ok=True)
    notes: list[str] = []

    progress(f"Describing {ref}")
    run = collector.describe(ref)
    _check_cancel(cancel)

    load, missing = _event_log(collector, run, cache_dir, refresh, notes, progress, cancel)
    _check_cancel(cancel)
    if reason := run.details.get("s3_event_log_error"):
        notes.append(reason)
    if load is None:
        notes.append(f"deep analysis unavailable: {_reduced_fix(run, missing)}")
    elif not load.complete:
        notes.append("event log incomplete")
    if load is not None and load.bad_rows:
        notes.append(f"{load.bad_rows} event-log row(s) could not be stored and were skipped")
    unsupported = _unsupported(load)

    _check_cancel(cancel)
    progress("Downloading driver logs")
    drivers = cache_dir / "driverlogs"
    shutil.rmtree(drivers, ignore_errors=True)
    paths = _optional("driver logs", notes,
                      lambda: collector.download_driver_logs(run, drivers)) or []
    progress("Scanning driver logs")
    hdfs_apps: set[str] = set()
    streams = {uri.split("/")[-1].removesuffix(".gz"): {"files": 0}
               for uri in run.driver_log_uris}
    if run.details.get("controller_read_error"):
        streams["controller"] = {"read_errors": 1}
    log_matches = _public_sources(_optional(
        "driver log scan", notes,
        lambda: scan_logs(paths, hdfs_apps=hdfs_apps, stats=streams, ended_at=run.ended_at)
    ) or [], run.driver_log_uris)
    run.details["driver_streams"] = streams
    for name, stats in streams.items():
        if stats.get("read_errors"):
            notes.append(f"Could not fully read {name}.")
        if gap := stats.get("gap_before_end_s_assuming_utc"):
            notes.append(f"Last {name} timestamp is {gap}s before run end assuming UTC. "
                         "The log may be incomplete or logging may have stopped.")
    if load is None and run.yarn_app_id in hdfs_apps:
        notes.append("The driver confirms Spark wrote this application's event log to HDFS. "
                     "A separate copy is needed after cluster termination.")
    effective_conf = dict(run.declared_conf)
    con = open_db(load.db_path) if load is not None else None
    try:
        scan_executors = getattr(collector, "executor_log_summary", None)
        if scan_executors is not None:
            _check_cancel(cancel)
            progress("Scanning executor logs")
            failure_ids = _optional("executor failure evidence", notes,
                                    lambda: _failure_ids(con, run, log_matches)) or set()
            _check_cancel(cancel)
            run.details["container_logs"] = _optional(
                "executor logs", notes,
                lambda: scan_executors(run, cancel=cancel, failure_ids=failure_ids))

        _check_cancel(cancel)
        progress("Fetching metrics")
        metrics = _optional("metrics", notes, lambda: collector.metrics(run)) or {}

        if con is not None:
            effective_conf.update(con.execute("select key, value from env_config").fetchall())
        deep = con is not None and unsupported is None
        progress("Running rules")
        ctx = AnalysisContext(run=run, conf=effective_conf, db=con if deep else None,
                              log_matches=log_matches, metrics=metrics,
                              thresholds=dict(config.thresholds))
        findings, errors = run_rules(ctx)
        # Only deep runs get summaries: streaming and Spark 2 logs are outside what they model.
        summary = {} if not deep else _optional(
            "summaries", notes, lambda: run_summaries(con, effective_conf)) or {}
    finally:
        if con is not None:
            con.close()

    safe_run = dataclasses.replace(
        run, declared_conf=redact_conf(run.declared_conf),
        state_reason=None if run.state_reason is None else redact_text(run.state_reason))
    result = AnalysisResult(
        run=safe_run, findings=findings, log_matches=log_matches, deep=deep, event_log=load,
        notes=notes, rule_errors=[redact_text(e) for e in errors],
        unsupported_reason=unsupported, effective_conf=redact_conf(effective_conf),
        summaries=summary)
    save_result(result, cache_dir)
    return result
