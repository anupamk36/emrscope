from __future__ import annotations

import gzip
import logging
import re
from datetime import datetime, timedelta, timezone
from pathlib import Path

from botocore.exceptions import ClientError

from emrscope.auth import aws_errors
from emrscope.collect.s3util import download, list_keys, parse_s3_uri
from emrscope.collect.sparksubmit import parse_spark_submit_args
from emrscope.model import EventLogSource, Platform, Run, RunRef, RunSummary

log = logging.getLogger(__name__)

# Persistent-UI event-log fallback is pending a spike; keep disabled until then.
PERSISTENT_UI_ENABLED = False
PERSISTENT_UI_MAX_AGE = timedelta(days=30)
METRIC_PAD = timedelta(minutes=5)
METRIC_IDS = {"pending": "ContainerPending", "mem": "YARNMemoryAvailablePercentage"}

_APP_RE = re.compile(rb"application_\d+_\d+")
_MISSING = ("404", "NoSuchKey", "NotFound")
_DENIED = ("AccessDenied", "AccessDeniedException", "UnauthorizedOperation")


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _aware(dt: datetime | None) -> datetime | None:
    if dt is not None and dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt


def _parse_dt(v) -> datetime | None:
    if v is None or isinstance(v, datetime):
        return _aware(v)
    return _aware(datetime.fromisoformat(str(v).replace("Z", "+00:00")))


def _norm_log_uri(uri: str | None) -> str | None:
    if not uri:
        return None
    for scheme in ("s3n://", "s3a://"):
        if uri.startswith(scheme):
            uri = "s3://" + uri[len(scheme):]
    if not uri.endswith("/"):
        uri += "/"
    return uri


def _norm_s3(uri: str) -> str:
    for scheme in ("s3n://", "s3a://"):
        if uri.startswith(scheme):
            return "s3://" + uri[len(scheme):]
    return uri


def _code(e: ClientError) -> str:
    return e.response.get("Error", {}).get("Code", "")


class ProvisionedCollector:
    def __init__(self, session, clients: dict | None = None):
        self._profile = getattr(session, "profile_name", None) if session is not None else None
        if clients is not None:
            self._emr = clients["emr"]
            self._s3 = clients.get("s3")
            self._cw = clients.get("cloudwatch")
        else:
            self._emr = session.client("emr")
            self._s3 = session.client("s3")
            self._cw = session.client("cloudwatch")

    # ---- listing -------------------------------------------------------
    def list_runs(self, since: datetime, name_regex: str | None) -> list[RunSummary]:
        pat = re.compile(name_regex) if name_regex else None
        out: list[RunSummary] = []
        with aws_errors(self._profile):
            clusters = [c for p in self._emr.get_paginator("list_clusters").paginate(CreatedAfter=since)
                        for c in p.get("Clusters", [])]
            for c in clusters:
                if pat and not pat.search(c.get("Name", "")):
                    continue
                pages = self._emr.get_paginator("list_steps").paginate(ClusterId=c["Id"])
                for page in pages:
                    for st in page.get("Steps", []):
                        tl = st.get("Status", {}).get("Timeline", {})
                        out.append(RunSummary(
                            RunRef(Platform.PROVISIONED, c["Id"], st["Id"]),
                            st.get("Name") or c.get("Name", ""),
                            st.get("Status", {}).get("State", ""),
                            _parse_dt(tl.get("StartDateTime") or tl.get("CreationDateTime")),
                            _parse_dt(tl.get("EndDateTime"))))
        return out

    # ---- describe ------------------------------------------------------
    def describe(self, ref: RunRef) -> Run:
        cid = ref.container_id
        step = None
        with aws_errors(self._profile):
            cl = self._emr.describe_cluster(ClusterId=cid)["Cluster"]
            if ref.run_id and ref.run_id.startswith("s-"):
                steps = self._emr.list_steps(ClusterId=cid, StepIds=[ref.run_id]).get("Steps", [])
                step = next((s for s in steps if s.get("Id") == ref.run_id), None)
            collection = cl.get("InstanceCollectionType")
            if collection == "INSTANCE_FLEET":
                groups = self._fleets(cid)
            else:
                groups = [self._group(g) for g in cl.get("InstanceGroups", [])]
            managed = self._managed_scaling(cid)

        conf: dict[str, str] = {}
        for c in cl.get("Configurations", []) or []:
            if c.get("Classification") == "spark-defaults":
                conf.update({k: str(v) for k, v in (c.get("Properties") or {}).items()})
        if step:
            conf.update(parse_spark_submit_args(step.get("Config", {}).get("Args", []) or []))

        ctl = cl.get("Status", {}).get("Timeline", {})
        c_start = _parse_dt(ctl.get("ReadyDateTime") or ctl.get("CreationDateTime"))
        c_end = _parse_dt(ctl.get("EndDateTime"))
        if step:
            st = step.get("Status", {})
            tl = st.get("Timeline", {})
            name = step.get("Name") or cl.get("Name", cid)
            state = st.get("State", "")
            fd = st.get("FailureDetails") or {}
            reason = fd.get("Message") or fd.get("Reason") or (st.get("StateChangeReason") or {}).get("Message")
            started = _parse_dt(tl.get("StartDateTime") or tl.get("CreationDateTime"))
            ended = _parse_dt(tl.get("EndDateTime"))
        else:
            cs = cl.get("Status", {})
            name = cl.get("Name", cid)
            state = cs.get("State", "")
            reason = (cs.get("StateChangeReason") or {}).get("Message")
            started, ended = c_start, c_end

        log_uri = _norm_log_uri(cl.get("LogUri"))
        drivers: list[str] = []
        yarn_app_id = ref.run_id if ref.run_id and ref.run_id.startswith("application_") else None
        with aws_errors(self._profile):
            if log_uri:
                if step:
                    base = f"{log_uri}{cid}/steps/{step['Id']}/"
                    drivers = [base + "stderr.gz", base + "stdout.gz"]
                    if not yarn_app_id:
                        yarn_app_id = self._app_id_from_stderr(base + "stderr.gz")
                if not yarn_app_id:
                    yarn_app_id = self._app_id_from_containers(f"{log_uri}{cid}/containers/")

        ev_dir = _norm_s3(conf.get("spark.eventLog.dir", ""))
        event_log = None
        notes: dict[str, str] = {}
        if ev_dir.startswith("s3") and yarn_app_id:
            event_log = EventLogSource("s3", [f"{ev_dir.rstrip('/')}/{yarn_app_id}"], yarn_app_id)
        elif (PERSISTENT_UI_ENABLED and yarn_app_id and cl.get("ClusterArn")
              and c_end and _now() - c_end < PERSISTENT_UI_MAX_AGE):
            event_log = EventLogSource("persistent_ui", [cl["ClusterArn"]], yarn_app_id)
        if ev_dir.startswith("s3://") and not yarn_app_id:
            note = "spark.eventLog.dir is on S3 but the YARN application id could not be determined"
            log.warning("%s (%s)", note, ref)
            notes["event_log_note"] = note

        return Run(
            ref=ref, name=name, state=state, state_reason=reason or None,
            started_at=started, ended_at=ended,
            release_label=cl.get("ReleaseLabel"),
            declared_conf=conf,
            tags={t["Key"]: t.get("Value", "") for t in cl.get("Tags", []) or []},
            details={
                "instance_groups": groups,
                "instance_collection": collection,
                "managed_scaling": managed,
                "step_concurrency": cl.get("StepConcurrencyLevel"),
                "normalized_instance_hours": cl.get("NormalizedInstanceHours"),
                "cluster_started_at": c_start,
                "cluster_ended_at": c_end,
                **notes,
            },
            log_uri=log_uri, event_log=event_log,
            driver_log_uris=drivers, yarn_app_id=yarn_app_id,
        )

    def _managed_scaling(self, cid: str) -> bool | None:
        try:
            resp = self._emr.get_managed_scaling_policy(ClusterId=cid)
        except ClientError as e:
            if _code(e) in _DENIED:
                log.warning("managed scaling unknown: AccessDenied for GetManagedScalingPolicy")
                return None
            raise
        return bool(resp.get("ManagedScalingPolicy"))

    @staticmethod
    def _group(g: dict) -> dict:
        return {"type": g.get("InstanceGroupType"), "instance_type": g.get("InstanceType"),
                "market": g.get("Market"),
                "count": g.get("RunningInstanceCount", g.get("RequestedInstanceCount"))}

    def _fleets(self, cid: str) -> list[dict]:
        out = []
        for page in self._emr.get_paginator("list_instance_fleets").paginate(ClusterId=cid):
            for f in page.get("InstanceFleets", []):
                specs = f.get("InstanceTypeSpecifications") or [{}]
                out.append({
                    "type": f.get("InstanceFleetType"),
                    "instance_type": ",".join(s.get("InstanceType", "") for s in specs),
                    "market": "ON_DEMAND" if f.get("ProvisionedOnDemandCapacity") else "SPOT",
                    "count": (f.get("ProvisionedOnDemandCapacity") or 0) + (f.get("ProvisionedSpotCapacity") or 0)})
        return out

    def _app_id_from_stderr(self, uri: str) -> str | None:
        """Stream stderr.gz and stop at the first application id; nothing hits disk."""
        bucket, key = parse_s3_uri(uri)
        try:
            body = self._s3.get_object(Bucket=bucket, Key=key)["Body"]
        except ClientError as e:
            if _code(e) in _MISSING:
                return None
            raise
        tail = b""
        try:
            with gzip.GzipFile(fileobj=body) as gz:
                while chunk := gz.read(64 * 1024):
                    buf = tail + chunk
                    m = _APP_RE.search(buf)
                    if m:
                        return m.group().decode()
                    tail = buf[-64:]
        except (OSError, EOFError):
            return None
        finally:
            try:
                body.close()
            except Exception:
                pass
        return None

    def _app_id_from_containers(self, uri: str) -> str | None:
        bucket, prefix = parse_s3_uri(uri)
        found: set[str] = set()
        for page in self._s3.get_paginator("list_objects_v2").paginate(
                Bucket=bucket, Prefix=prefix, Delimiter="/"):
            for cp in page.get("CommonPrefixes", []):
                name = cp["Prefix"][len(prefix):].strip("/")
                if re.fullmatch(r"application_\d+_\d+", name):
                    found.add(name)
        return found.pop() if len(found) == 1 else None

    # ---- downloads -----------------------------------------------------
    def download_event_log(self, run: Run, dest: Path) -> Path | None:
        if not run.event_log or not run.event_log.uris:
            return None
        if run.event_log.kind == "persistent_ui":
            raise NotImplementedError("persistent UI fallback pending spike")
        uri = run.event_log.uris[0]
        bucket, key = parse_s3_uri(uri)
        dest = Path(dest)
        with aws_errors(self._profile):
            if any(k == key for k, _ in list_keys(self._s3, uri)):
                return download(self._s3, bucket, key, dest / Path(key).name)
            parent, _, app = key.rpartition("/")
            rolling = f"s3://{bucket}/{parent + '/' if parent else ''}eventlog_v2_{run.event_log.app_id or app}/"
            _, rprefix = parse_s3_uri(rolling)
            got = [k for k, _ in list_keys(self._s3, rolling)]
            for k in got:
                download(self._s3, bucket, k, dest / rprefix.rstrip("/").rsplit("/", 1)[-1] / k[len(rprefix):])
        if not got:
            return None
        return dest / rprefix.rstrip("/").rsplit("/", 1)[-1]

    def download_driver_logs(self, run: Run, dest: Path) -> list[Path]:
        out: list[Path] = []
        with aws_errors(self._profile):
            for uri in run.driver_log_uris:
                bucket, key = parse_s3_uri(uri)
                try:
                    out.append(download(self._s3, bucket, key, Path(dest) / Path(key).name))
                except ClientError as e:
                    if _code(e) in _MISSING:
                        continue
                    raise
        return out

    # ---- metrics -------------------------------------------------------
    def metrics(self, run: Run) -> dict[str, list[float]]:
        start = run.started_at or run.details.get("cluster_started_at")
        end = run.ended_at or run.details.get("cluster_ended_at") or _now()
        if start is None:
            return {}
        queries = [{
            "Id": qid,
            "MetricStat": {"Metric": {"Namespace": "AWS/ElasticMapReduce", "MetricName": n,
                                      "Dimensions": [{"Name": "JobFlowId", "Value": run.ref.container_id}]},
                           "Period": 300, "Stat": "Average"},
        } for qid, n in METRIC_IDS.items()]
        with aws_errors(self._profile):
            try:
                resp = self._cw.get_metric_data(
                    MetricDataQueries=queries, StartTime=start - METRIC_PAD,
                    EndTime=end + METRIC_PAD)
            except ClientError as e:
                if _code(e) in _DENIED:
                    log.warning("CloudWatch metrics skipped: AccessDenied for GetMetricData")
                    return {}
                raise
        out: dict[str, list[float]] = {n: [] for n in METRIC_IDS.values()}
        for r in resp.get("MetricDataResults", []):
            name = METRIC_IDS.get(r.get("Id", ""))
            if name is None:
                continue
            pts = sorted(zip(r.get("Timestamps", []), r.get("Values", [])), key=lambda p: p[0])
            out[name] = [float(v) for _, v in pts]
        return out
