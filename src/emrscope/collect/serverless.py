from __future__ import annotations

import re
from datetime import datetime, timezone
from pathlib import Path

from botocore.exceptions import ClientError

from emrscope.auth import aws_errors
from emrscope.collect.s3util import download, list_keys, parse_s3_uri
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
            self._emr = session.client("emr-serverless")
            self._s3 = session.client("s3")

    def list_runs(self, since: datetime, name_regex: str | None) -> list[RunSummary]:
        pat = re.compile(name_regex) if name_regex else None
        out: list[RunSummary] = []
        with aws_errors(self._profile):
            apps = [a for p in self._emr.get_paginator("list_applications").paginate()
                    for a in p.get("applications", [])]
            for app in apps:
                pages = self._emr.get_paginator("list_job_runs").paginate(
                    applicationId=app["id"], createdAtAfter=since)
                for page in pages:
                    for jr in page.get("jobRuns", []):
                        name = jr.get("name") or app.get("name") or app["id"]
                        if pat and not pat.search(name):
                            continue
                        out.append(RunSummary(
                            RunRef(Platform.SERVERLESS, app["id"], jr["id"]), name,
                            jr.get("state", ""),
                            _parse_dt(jr.get("startedAt") or jr.get("createdAt")),
                            _parse_dt(jr.get("endedAt") or jr.get("updatedAt"))))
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
        persistence = _monitoring(run_mon, app_mon, "managedPersistenceMonitoringConfiguration",
                                  "enabled")
        event_log = None
        drivers: list[str] = []
        if log_uri:
            if not log_uri.endswith("/"):
                log_uri += "/"
            job = f"{log_uri}applications/{ref.container_id}/jobs/{ref.run_id}/"
            event_log = EventLogSource("s3", [job + "sparklogs/"], ref.run_id)
            drivers = [job + "SPARK_DRIVER/stderr.gz", job + "SPARK_DRIVER/stdout.gz"]
        return Run(
            ref=ref,
            name=jr.get("name") or app.get("name") or ref.container_id,
            state=jr.get("state", ""),
            state_reason=jr.get("stateDetails") or None,
            started_at=_parse_dt(jr.get("startedAt") or jr.get("createdAt")),
            ended_at=_parse_dt(jr.get("endedAt") or jr.get("updatedAt")),
            release_label=jr.get("releaseLabel") or app.get("releaseLabel"),
            declared_conf=conf,
            tags=dict(jr.get("tags") or {}),
            details={
                "billed": jr.get("billedResourceUtilization"),
                "total": jr.get("totalResourceUtilization"),
                "initial_capacity": app.get("initialCapacity"),
                "maximum_capacity": app.get("maximumCapacity"),
                "auto_stop": app.get("autoStopConfiguration"),
                "architecture": app.get("architecture"),
                "duration_s": jr.get("totalExecutionDurationSeconds"),
                "managed_persistence": persistence,
            },
            log_uri=log_uri,
            event_log=event_log,
            driver_log_uris=drivers,
        )

    def download_event_log(self, run: Run, dest: Path) -> Path | None:
        if not run.event_log or not run.event_log.uris:
            return None
        uri = run.event_log.uris[0]
        bucket, prefix = parse_s3_uri(uri)
        dest = Path(dest)
        got: list[tuple[str, Path]] = []
        with aws_errors(self._profile):
            for key, _size in list_keys(self._s3, uri):
                rel = key[len(prefix):]
                parts = rel.split("/")
                if not parts[-1].startswith("events_"):
                    continue
                got.append((rel, download(self._s3, bucket, key, dest / rel)))
        if not got:
            return None
        first = got[0][0].split("/")
        if len(first) > 1 and first[0].startswith("eventlog_v2_"):
            return dest / first[0]
        return got[0][1]

    def download_driver_logs(self, run: Run, dest: Path) -> list[Path]:
        out: list[Path] = []
        with aws_errors(self._profile):
            for uri in run.driver_log_uris:
                bucket, key = parse_s3_uri(uri)
                try:
                    out.append(download(self._s3, bucket, key, Path(dest) / Path(key).name))
                except ClientError as e:
                    if e.response.get("Error", {}).get("Code") in ("404", "NoSuchKey", "NotFound"):
                        continue
                    raise
        return out

    def metrics(self, run: Run) -> dict[str, list[float]]:
        return {}
