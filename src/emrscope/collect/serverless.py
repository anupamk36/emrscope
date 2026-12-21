from __future__ import annotations

import re
from datetime import datetime, timedelta, timezone
from pathlib import Path

from botocore.exceptions import ClientError

from emrscope.auth import AuthError, aws_errors, make_client
from emrscope.collect.base import RunWindow
from emrscope.collect.log_locations import find_archive
from emrscope.collect.persistent_ui import fetch_serverless_event_log
from emrscope.collect.s3util import (S3File, download, download_all, executor_patterns,
                                     list_keys, parse_s3_uri, prune, safe_target)
from emrscope.collect.sparksubmit import parse_spark_submit_args
from emrscope.model import EventLogSource, Platform, Run, RunRef, RunSummary


def _aware(dt: datetime | None) -> datetime | None:
    if dt is not None and dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt


def _parse_dt(v) -> datetime | None:
    if v is None or isinstance(v, datetime):
        return _aware(v)
    return _aware(datetime.fromisoformat(str(v).replace("Z", "+00:00")))


def _monitoring(run_mon: dict, app_mon: dict, section: str, key: str):
    """A monitoring setting from the job run, falling back to the application's default."""
    for mon in (run_mon, app_mon):
        v = (mon.get(section) or {}).get(key)
        if v is not None and v != "":
            return v
    return None


class ServerlessCollector:
    def __init__(self, session, clients: dict | None = None):
        self._profile = getattr(session, "profile_name", None) if session is not None else None
        if clients is not None:
            self._emr = clients["emr-serverless"]
            self._s3 = clients.get("s3")
        else:
            self._emr = make_client(session, "emr-serverless")
            self._s3 = make_client(session, "s3")

    def list_runs(self, since: datetime, name_regex: str | None, *,
                  window: RunWindow | None = None) -> list[RunSummary]:
        pat = re.compile(name_regex) if name_regex else None
        out: list[RunSummary] = []
        with aws_errors(self._profile):
            apps = window.applications if window else None
            if apps is None:
                apps = [(a["id"], a.get("name"))
                        for p in self._emr.get_paginator("list_applications").paginate()
                        for a in p.get("applications", [])]
            bounds = {"createdAtAfter": since}
            if window:
                bounds["createdAtBefore"] = window.before
            for app_id, app_name in apps:
                matches_app = pat and app_name and pat.search(app_name)
                pages = self._emr.get_paginator("list_job_runs").paginate(
                    applicationId=app_id, **bounds)
                for page in pages:
                    for jr in page.get("jobRuns", []):
                        name = jr.get("name") or app_name or app_id
                        if pat and not matches_app and not pat.search(name):
                            continue
                        started = _parse_dt(jr.get("startedAt") or jr.get("createdAt"))
                        if window:
                            created = _parse_dt(jr.get("createdAt")) or started
                            if (created is None or not since <= created < window.before
                                    or started >= window.snapshot_at):
                                continue
                        out.append(RunSummary(
                            RunRef(Platform.SERVERLESS, app_id, jr["id"]), name,
                            jr.get("state", ""), started,
                            _parse_dt(jr.get("endedAt") or jr.get("updatedAt")),
                            application_name=app_name))
            if window:
                window.applications = apps
        return out

    def describe(self, ref: RunRef) -> Run:
        with aws_errors(self._profile):
            jr = self._emr.get_job_run(applicationId=ref.container_id, jobRunId=ref.run_id)["jobRun"]
            app = self._emr.get_application(applicationId=ref.container_id)["application"]
        overrides = jr.get("configurationOverrides") or {}
        conf: dict[str, str] = {}
        for c in overrides.get("applicationConfiguration", []) or []:
            if c.get("classification") == "spark-defaults":
                conf.update({k: str(v) for k, v in (c.get("properties") or {}).items()})
        params = (jr.get("jobDriver") or {}).get("sparkSubmit", {}).get("sparkSubmitParameters")
        if params:
            conf.update(parse_spark_submit_args(params))
        run_mon = overrides.get("monitoringConfiguration") or {}
        app_mon = app.get("monitoringConfiguration") or {}
        log_uri = _monitoring(run_mon, app_mon, "s3MonitoringConfiguration", "logUri")
        if not log_uri and self._s3 is not None:
            with aws_errors(self._profile):
                log_uri = find_archive(self._s3, jr.get("arn") or app.get("arn") or "",
                                       f"applications/{ref.container_id}/jobs/{ref.run_id}/",
                                       serverless=True)
        persistence = _monitoring(run_mon, app_mon, "managedPersistenceMonitoringConfiguration",
                                  "enabled")
        started = _parse_dt(jr.get("startedAt") or jr.get("createdAt"))
        ui_note = None
        if persistence is False:
            ui_note = "Serverless managed persistence is disabled"
        elif jr.get("state") not in {"SUCCESS", "FAILED", "CANCELLED", "CANCELED"}:
            ui_note = "Serverless Spark history is available only after the job ends"
        elif started and started <= datetime.now(timezone.utc) - timedelta(days=30):
            ui_note = "Serverless job is outside the 30-day managed storage window"
        event_log = None
        drivers: list[str] = []
        if log_uri:
            if not log_uri.endswith("/"):
                log_uri += "/"
            job = f"{log_uri}applications/{ref.container_id}/jobs/{ref.run_id}/"
            prefixes = [job + "sparklogs/"]
            if attempt := jr.get("attempt"):
                prefixes.insert(0, f"{job}attempts/{attempt}/sparklogs/")
            event_log = EventLogSource("s3", prefixes, ref.run_id)
            drivers = [job + "SPARK_DRIVER/stderr.gz", job + "SPARK_DRIVER/stdout.gz"]
        elif not ui_note:
            event_log = EventLogSource("persistent_ui", [], ref.run_id)
        return Run(
            ref=ref,
            name=jr.get("name") or app.get("name") or ref.container_id,
            state=jr.get("state", ""),
            state_reason=jr.get("stateDetails") or None,
            started_at=started,
            ended_at=_parse_dt(jr.get("endedAt") or jr.get("updatedAt")),
            release_label=jr.get("releaseLabel") or app.get("releaseLabel"),
            declared_conf=conf,
            tags=dict(jr.get("tags") or {}),
            details={
                "region": getattr(getattr(self._emr, "meta", None), "region_name", None),
                "billed": jr.get("billedResourceUtilization"),
                "total": jr.get("totalResourceUtilization"),
                "initial_capacity": app.get("initialCapacity"),
                "maximum_capacity": app.get("maximumCapacity"),
                "auto_stop": app.get("autoStopConfiguration"),
                "architecture": app.get("architecture"),
                "duration_s": jr.get("totalExecutionDurationSeconds"),
                "managed_persistence": persistence,
                "attempt": jr.get("attempt"),
                "dashboard_unavailable": ui_note,
            },
            log_uri=log_uri,
            event_log=event_log,
            driver_log_uris=drivers,
        )

    def download_event_log(self, run: Run, dest: Path, *, progress=None,
                           cancel=None) -> Path | None:
        if not run.event_log:
            return None
        if run.event_log.kind == "s3":
            try:
                for uri in run.event_log.uris:
                    path = self._s3_event_log(uri, dest, progress=progress, cancel=cancel)
                    if path is not None:
                        run.event_log.uris = [uri]
                        return path
            except (AuthError, ClientError) as exc:
                if run.details.get("dashboard_unavailable"):
                    raise
                if isinstance(exc, AuthError) and exc.kind != "denied":
                    raise
                run.details["s3_event_log_error"] = ("S3 event log access denied" if isinstance(exc, AuthError)
                                                     else "S3 event log retrieval failed")
        if reason := run.details.get("dashboard_unavailable"):
            run.details["event_log_note"] = reason
            return None
        path = fetch_serverless_event_log(self._emr, run, Path(dest) / "managed",
                                          progress=progress, cancel=cancel, profile=self._profile)
        if path is not None:
            run.event_log = EventLogSource("persistent_ui", [], run.ref.run_id)
        return path

    def _s3_event_log(self, uri: str, dest: Path, *, progress, cancel) -> Path | None:
        """Download the events_* files under the job's sparklogs/ prefix (keeping files
        already in dest with the listed size, removing anything else in dest)."""
        bucket, prefix = parse_s3_uri(uri)
        dest = Path(dest)
        files: list[S3File] = []
        with aws_errors(self._profile):
            for key, size in sorted(list_keys(self._s3, uri)):
                rel = key[len(prefix):]
                if not rel.split("/")[-1].startswith("events_"):
                    continue
                target = safe_target(dest, rel)
                if target is not None:
                    files.append(S3File(key, size, target))
            if not files:
                return None
            prune(dest, [f.target for f in files])
            download_all(self._s3, bucket, files, progress=progress, cancel=cancel)
        first = files[0].key[len(prefix):].split("/")
        if len(first) > 1 and first[0].startswith("eventlog_v2_"):
            return dest / first[0]
        return files[0].target

    def download_driver_logs(self, run: Run, dest: Path) -> list[Path]:
        out: list[Path] = []
        with aws_errors(self._profile):
            for uri in run.driver_log_uris:
                bucket, key = parse_s3_uri(uri)
                target = safe_target(Path(dest), Path(key).name)
                if target is None:
                    continue
                try:
                    out.append(download(self._s3, bucket, key, target))
                except ClientError as e:
                    if e.response.get("Error", {}).get("Code") in ("404", "NoSuchKey", "NotFound"):
                        continue
                    raise
        return out

    def executor_log_summary(self, run: Run, cancel=None, *, failure_ids=()) -> dict | None:
        if not run.log_uri:
            return None
        job = f"{run.log_uri}applications/{run.ref.container_id}/jobs/{run.ref.run_id}/"
        with aws_errors(self._profile):
            executors = {i for i in failure_ids if i.isdecimal()}
            return executor_patterns(self._s3, job + "SPARK_EXECUTOR/", cancel=cancel,
                                     priority_ids=executors)

    def metrics(self, run: Run) -> dict[str, list[float]]:
        return {}
