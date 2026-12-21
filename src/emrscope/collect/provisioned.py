from __future__ import annotations

import gzip
import logging
import re
import threading
import time
from collections.abc import Callable
from datetime import datetime, timedelta, timezone
from pathlib import Path

import requests
from botocore.exceptions import ClientError

from emrscope.auth import aws_errors, make_client
from emrscope.collect.base import RunWindow, StepCursor
from emrscope.collect.log_locations import find_archive, find_spark_copy
from emrscope.collect.persistent_ui import fetch_event_log_via_persistent_ui
from emrscope.collect.s3util import (S3File, download, download_all, executor_patterns,
                                     list_keys, parse_s3_uri, prune, safe_target)
from emrscope.collect.sparksubmit import parse_spark_submit_args
from emrscope.model import EventLogSource, Platform, Run, RunRef, RunSummary

log = logging.getLogger(__name__)

# Event logs kept only on cluster HDFS are read through the EMR persistent application UI
# (docs/spikes/persistent-ui.md), which AWS serves for about 30 days after termination.
PERSISTENT_UI_ENABLED = True
PERSISTENT_UI_MAX_AGE = timedelta(days=30)
# The spike's UI took 24.5 s to attach; give up after 120 s.
PERSISTENT_UI_ATTACH_TIMEOUT_S = 120
METRIC_PAD = timedelta(minutes=5)
METRIC_IDS = {"pending": "ContainerPending", "mem": "YARNMemoryAvailablePercentage"}

_APP_RE = re.compile(rb"application_\d+_\d+")
# Clusters listed regardless of creation date: a long-running shared cluster keeps
# getting new steps long after it was created.
_ACTIVE_CLUSTER_STATES = ["RUNNING", "WAITING"]
_CODEC = r"(?:\.(?:lz4|zstd|zst|gz|snappy))?"
_MISSING = ("404", "NoSuchKey", "NotFound")
_DENIED = ("AccessDenied", "AccessDeniedException", "UnauthorizedOperation")
# Expired credentials must reach aws_errors() even on the optional controller log, so
# they end the run with a re-login message instead of a quietly reduced report.
_EXPIRED = {"ExpiredToken", "ExpiredTokenException", "InvalidToken", "InvalidAccessKeyId",
            "TokenRefreshRequired", "400"}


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
    def __init__(self, session, clients: dict | None = None,
                 http_factory: Callable[[], requests.Session] = requests.Session):
        self._profile = getattr(session, "profile_name", None) if session is not None else None
        # A new HTTP session per persistent-UI download: its cookie jar holds that UI's sign-in.
        self._http_factory = http_factory
        if clients is not None:
            self._emr = clients["emr"]
            self._s3 = clients.get("s3")
            self._cw = clients.get("cloudwatch")
        else:
            self._emr = make_client(session, "emr")
            self._s3 = make_client(session, "s3")
            self._cw = make_client(session, "cloudwatch")

    # ---- listing -------------------------------------------------------
    def list_runs(self, since: datetime, name_regex: str | None, *,
                  window: RunWindow | None = None) -> list[RunSummary]:
        """Steps started since `since`: on clusters created since then, and on active
        clusters of any age. name_regex matches the step name or the cluster name."""
        pat = re.compile(name_regex) if name_regex else None
        since = _aware(since)
        out: list[RunSummary] = []
        with aws_errors(self._profile):
            bounds = {"CreatedAfter": since}
            if window:
                bounds["CreatedBefore"] = window.before
            filters = [bounds]
            if not window or window.steps is None:
                filters.append({"ClusterStates": _ACTIVE_CLUSTER_STATES})
            shared = dict(window.steps or {}) if window else {}
            clusters = {cid: cursor.name for cid, cursor in shared.items()}
            active = set(shared)
            for kw in filters:
                for page in self._emr.get_paginator("list_clusters").paginate(**kw):
                    for c in page.get("Clusters", []):
                        clusters.setdefault(c["Id"], c.get("Name") or "")
                        if "ClusterStates" in kw:
                            active.add(c["Id"])
            for cid, cname in clusters.items():
                cursor = self._steps_since(cid, cname, since, pat, shared.get(cid))
                pending = []
                for run in cursor.pending:
                    if window and (run.started_at is None or run.started_at >= window.snapshot_at):
                        continue
                    if run.started_at is not None and run.started_at < since:
                        pending.append(run)
                    else:
                        out.append(run)
                # Keep exhausted active clusters too: they may reappear by creation date.
                if window and (cursor.marker or pending or cid in active):
                    shared[cid] = StepCursor(cname, cursor.marker, pending, cursor.oldest)
            if window:
                window.steps = shared
        return out

    def _steps_since(self, cid: str, cname: str, since: datetime, pat,
                     cursor: StepCursor | None) -> StepCursor:
        """ListSteps has no date filter. Resume after the last page, keeping its
        older summaries (not the full step configurations) until their window."""
        if cursor and (not cursor.marker or (cursor.oldest and cursor.oldest < since)):
            return cursor
        runs = list(cursor.pending) if cursor else []
        cluster_match = pat is None or bool(pat.search(cname))
        kwargs = {"Marker": cursor.marker} if cursor else {}
        marker = oldest = None
        for page in self._emr.get_paginator("list_steps").paginate(ClusterId=cid, **kwargs):
            marker = page.get("Marker")
            for st in page.get("Steps", []):
                status = st.get("Status", {})
                tl = status.get("Timeline", {})
                created = _parse_dt(tl.get("CreationDateTime"))
                if created and (oldest is None or created < oldest):
                    oldest = created
                sname = st.get("Name") or ""
                if not cluster_match and not pat.search(sname):
                    continue
                started = _parse_dt(tl.get("StartDateTime")) or created
                runs.append(RunSummary(
                    RunRef(Platform.PROVISIONED, cid, st["Id"]), sname or cname,
                    status.get("State", ""), started, _parse_dt(tl.get("EndDateTime")),
                    cluster_name=cname or None))
            if oldest and oldest < since:
                break
        return StepCursor(cname, marker, runs, oldest)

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
            if not log_uri and self._s3 is not None:
                relative = f"{cid}/steps/{step['Id']}/" if step else f"{cid}/"
                log_uri = find_archive(self._s3, cl.get("ClusterArn") or "", relative,
                                       serverless=False)
            if log_uri:
                if step:
                    base = f"{log_uri}{cid}/steps/{step['Id']}/"
                    drivers = [base + "stderr.gz", base + "stdout.gz", base + "controller.gz"]
                    if not yarn_app_id:
                        yarn_app_id = self._app_id_from_stderr(base + "stderr.gz")
                if not yarn_app_id:
                    yarn_app_id = self._app_id_from_containers(f"{log_uri}{cid}/containers/")

        ev_dir = _norm_s3(conf.get("spark.eventLog.dir", ""))
        if log_uri and yarn_app_id and not ev_dir.startswith("s3://"):
            with aws_errors(self._profile):
                ev_dir = find_spark_copy(self._s3, cl.get("ClusterArn") or "", log_uri,
                                         yarn_app_id) or ev_dir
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
                "region": getattr(getattr(self._emr, "meta", None), "region_name", None),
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
    def download_event_log(self, run: Run, dest: Path, *, progress=None,
                           cancel=None) -> Path | None:
        """Download the newest attempt of the app's event log: a single file
        `{dir}/{app_id}[_attempt][.codec][.inprogress]` or a rolling directory
        `{dir}/eventlog_v2_{app_id}[_attempt]/events_*`. Files already in dest with the
        listed size are kept; anything else in dest is removed."""
        if not run.event_log or not run.event_log.uris:
            return None
        if run.event_log.kind == "persistent_ui":
            return self._download_via_persistent_ui(run, Path(dest), progress, cancel)
        bucket, key = parse_s3_uri(run.event_log.uris[0])
        parent, _, name = key.rpartition("/")
        app = run.event_log.app_id or name
        base = f"{parent}/" if parent else ""
        dest = Path(dest)
        with aws_errors(self._profile):
            best = self._locate(bucket, base, app)
            if best is None:
                return None
            rel, objects = best
            files = []
            for k, size in objects:
                target = safe_target(dest, k[len(base):])
                if target is not None:
                    files.append(S3File(k, size, target))
            if not files:
                return None
            prune(dest, [f.target for f in files])
            download_all(self._s3, bucket, files, progress=progress, cancel=cancel)
        return dest / rel

    def _download_via_persistent_ui(self, run: Run, dest: Path, progress, cancel) -> Path | None:
        """The event log through the cluster's persistent UI; on failure None, with the
        reason in run.details["event_log_note"] (also when a persistent-UI permission is
        denied). Expired credentials and cancellation propagate."""
        notes: list[str] = []
        # Event.wait wakes as soon as cancel is set, so a cancel does not wait out a poll.
        sleep = cancel.wait if isinstance(cancel, threading.Event) else time.sleep
        http = self._http_factory()
        try:
            path = fetch_event_log_via_persistent_ui(
                self._emr, http, run.event_log.uris[0], run.event_log.app_id or "", dest,
                timeout_s=PERSISTENT_UI_ATTACH_TIMEOUT_S, progress=progress, cancel=cancel,
                notes=notes, profile=self._profile, sleep=sleep)
        finally:
            http.close()
        if path is None and notes:
            run.details["event_log_note"] = notes[-1]
        return path

    def _locate(self, bucket: str, base: str, app: str):
        """(path relative to base, [(key, size)]) of the newest event-log attempt, or None.

        Ranked by attempt number, then a finished log over an .inprogress one, then a
        single file over a rolling directory; ties break on the name, so it is stable.
        """
        single = re.compile(rf"^{re.escape(app)}(?:_(\d+))?{_CODEC}(\.inprogress)?$")
        rolling = re.compile(rf"^eventlog_v2_{re.escape(app)}(?:_(\d+))?$")
        candidates: list[tuple[tuple, str, list[tuple[str, int]]]] = []
        for k, size in list_keys(self._s3, f"s3://{bucket}/{base}{app}"):
            m = single.match(k[len(base):])
            if m:
                rank = (int(m[1] or 0), m[2] is None, 1, k)
                candidates.append((rank, k[len(base):], [(k, size)]))
        dirs: dict[str, list[tuple[str, int]]] = {}
        for k, size in list_keys(self._s3, f"s3://{bucket}/{base}eventlog_v2_{app}"):
            d, _, fname = k[len(base):].partition("/")
            if rolling.match(d) and fname.startswith("events_") and "/" not in fname:
                dirs.setdefault(d, []).append((k, size))
        for d, objects in dirs.items():
            rank = (int(rolling.match(d)[1] or 0), True, 0, d)
            candidates.append((rank, d, sorted(objects)))
        if not candidates:
            return None
        _, rel, objects = max(candidates, key=lambda c: c[0])
        return rel, objects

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
                    if _code(e) in _MISSING:
                        continue
                    if key.endswith("/controller.gz") and _code(e) not in _EXPIRED:
                        run.details["controller_read_error"] = True
                        continue
                    raise
        return out

    # ---- metrics -------------------------------------------------------
    def executor_log_summary(self, run: Run, cancel=None, *, failure_ids=()) -> dict | None:
        if not run.log_uri or not run.yarn_app_id:
            return None
        uri = f"{run.log_uri}{run.ref.container_id}/containers/{run.yarn_app_id}/"
        with aws_errors(self._profile):
            # Spark executor numbers are not YARN container sequence numbers.
            containers = {i for i in failure_ids if i.startswith("container_")}
            return executor_patterns(self._s3, uri, cancel=cancel, priority_ids=containers)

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
