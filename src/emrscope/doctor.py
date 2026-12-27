"""Log-readiness checks: which logging settings a run needs for deep analysis."""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone

from emrscope.collect.provisioned import PERSISTENT_UI_MAX_AGE
from emrscope.model import Platform, Run

EVENT_LOG_FIX = (
    "Add to spark-defaults: spark.eventLog.dir=s3://<your-log-bucket>/sparklogs/ "
    "and spark.history.fs.logDirectory=s3://<your-log-bucket>/sparklogs/"
)
LOG_URI_FIX = "Set LogUri on the cluster (--log-uri s3://<your-log-bucket>/emr-logs/)"
PERSISTENT_UI_FIX = (
    "emrscope reads HDFS-only event logs through the EMR persistent application UI, which "
    "AWS serves only for about 30 days after the cluster ends; "
    "write event logs to S3 instead (" + EVENT_LOG_FIX + ")"
)
S3_MONITORING_FIX = (
    "Set monitoringConfiguration.s3MonitoringConfiguration.logUri on the job run or application"
)
MANAGED_PERSISTENCE_FIX = (
    "Set monitoringConfiguration.managedPersistenceMonitoringConfiguration.enabled=true "
    "on the job run or application"
)
_S3_SCHEMES = ("s3://", "s3a://", "s3n://")


@dataclass
class Check:
    name: str
    ok: bool
    message: str
    fix: str | None


def _check(name: str, ok: bool, good: str, bad: str, fix: str) -> Check:
    return Check(name, ok, good if ok else bad, None if ok else fix)


def _provisioned(run: Run, now: datetime) -> list[Check]:
    ev_dir = run.declared_conf.get("spark.eventLog.dir", "")
    s3_source = run.event_log is not None and run.event_log.kind == "s3"
    on_s3 = s3_source or ev_dir.startswith(_S3_SCHEMES)
    ended = run.details.get("cluster_ended_at")
    when = f"cluster ended {ended.isoformat()}" if ended else "cluster has not ended"
    return [
        _check("LogUri set", bool(run.log_uri), f"LogUri is {run.log_uri}",
               "The cluster has no LogUri, so step and driver logs are not kept on S3",
               LOG_URI_FIX),
        _check("event logs on S3", on_s3, f"spark.eventLog.dir is {ev_dir or 'on S3'}",
               f"spark.eventLog.dir is {ev_dir or 'unset'}; event logs stay on cluster HDFS "
               "and are lost when the cluster terminates (emrscope falls back to the "
               "persistent application UI for about 30 days after termination; S3 event "
               "logs are still recommended)", EVENT_LOG_FIX),
        _check("persistent UI window", ended is None or now - ended < PERSISTENT_UI_MAX_AGE,
               when, f"{when}, more than 30 days ago", PERSISTENT_UI_FIX),
    ]


def _serverless(run: Run) -> list[Check]:
    persistence = run.details.get("managed_persistence")
    mp_ok = persistence is not False
    return [
        _check("S3 monitoring logUri set", bool(run.log_uri), f"logUri is {run.log_uri}",
               "No S3 logUri, so event logs and driver logs are not kept on S3",
               S3_MONITORING_FIX),
        Check("managed persistence enabled", mp_ok,
              "not reported (AWS default: enabled)" if persistence is None
              else "enabled" if mp_ok else "managed persistence is disabled",
              None if mp_ok else MANAGED_PERSISTENCE_FIX),
    ]


def run_doctor(run: Run, now: datetime | None = None) -> list[Check]:
    if run.ref.platform == Platform.SERVERLESS:
        return _serverless(run)
    return _provisioned(run, now or datetime.now(timezone.utc))
