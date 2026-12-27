"""Event-log fallback through the EMR persistent application UI.

When a cluster kept its Spark event logs on HDFS, they are gone once it terminates, but
AWS still serves them from the persistent application UI for about 30 days. The flow
(docs/spikes/persistent-ui.md): create a UI for the cluster, wait until it is ATTACHED,
get a presigned Spark History Server URL, sign in with one requests.Session (cookies),
check the application list, stream `/shs/api/v1/applications/<id>/logs` (a zip) to disk
and extract it.

The presigned URL is a short-lived credential: it is never logged, stored or put in a
note or progress message, and neither is the text of an HTTP exception (which can embed
the URL).
"""
from __future__ import annotations

import logging
import os
import re
import threading
import time
import zipfile
from collections.abc import Callable
from contextlib import closing, contextmanager
from pathlib import Path
from urllib.parse import urlsplit

import requests
from botocore.exceptions import BotoCoreError, ClientError

from emrscope.auth import AuthError, aws_errors
from emrscope.collect.s3util import Cancelled, prune, safe_target
from emrscope.model import Run
from emrscope.redact import redact_text

log = logging.getLogger(__name__)

ATTACHED = "ATTACHED"
POLL_INTERVAL_S = 5
# (connect, read): the logs endpoint can take a while before the first byte (50 s for
# a 13.7 MB zip in the spike), so the read timeout is generous.
HTTP_TIMEOUT = (30, 300)
MAX_UNCOMPRESSED_BYTES = 20 * 2**30
NOTE_PREFIX = "persistent UI fallback failed: "
_SHS_API = "/shs/api/v1"
_APP_ID = re.compile(r"application_\d+_\d+")
_CODEC = r"(?:\.(?:lz4|zstd|zst|gz|snappy))?"
_CHUNK = 1024 * 1024
_PROGRESS_STEP = 8 * 1024 * 1024
_MB = 1024 * 1024
_GIB = 2**30
_MAX_REASON = 300


class _Failed(Exception):
    """A failure whose str() is a safe, user-facing reason."""


class _MissingApplicationList(_Failed):
    """The dashboard does not serve Spark's application list at this mount."""


@contextmanager
def _emr_call(op: str, profile: str | None):
    """aws_errors for one persistent-UI EMR call. A missing permission only loses the
    fallback (the run is analysed reduced), like other optional features; expired or
    missing credentials still end the run with a re-login message."""
    try:
        with aws_errors(profile):
            yield
    except AuthError as e:
        if e.kind == "denied":
            raise _Failed(f"access denied for {op} (see `emrscope iam-policy`)") from None
        raise


def _check(cancel) -> None:
    if cancel is not None and cancel.is_set():
        raise Cancelled("download cancelled")


def fetch_event_log_via_persistent_ui(
        emr_client, http: requests.Session, cluster_arn: str, app_id: str, dest: Path,
        timeout_s: int = 180, *,
        progress: Callable[[str], None] | None = None,
        cancel: threading.Event | None = None,
        notes: list[str] | None = None,
        profile: str | None = None,
        sleep: Callable[[float], None] = time.sleep,
        clock: Callable[[], float] = time.monotonic) -> Path | None:
    """Download app_id's event log through the cluster's persistent UI into dest.

    Returns the extracted event-log file or rolling directory, or None on any HTTP or
    non-auth API failure, including an access denial for one of the persistent-UI calls
    (with a logging.warning and a note appended to notes). timeout_s bounds the wait for
    the UI to attach. Expired or missing AWS credentials raise AuthError; a set cancel
    raises Cancelled. Anything already in dest is removed
    before the download, and everything written is removed again on failure.
    """
    dest = Path(dest)
    report = progress or (lambda msg: None)
    writing = False
    try:
        if not _APP_ID.fullmatch(app_id or ""):
            raise _Failed("the YARN application id is not valid")
        ui_id = _attach(emr_client, cluster_arn, timeout_s, report, cancel, profile,
                        sleep, clock)
        base = _sign_in(emr_client, http, ui_id, report, profile)
        _check(cancel)
        api = base + _SHS_API
        if app_id not in _applications(http, api, report):
            raise _Failed(f"{app_id} is not in the persistent application UI's application list")
        _check(cancel)
        writing = True
        prune(dest, [])
        return _archive(http, api, app_id, dest, report, cancel)
    except (AuthError, Cancelled):
        if writing:
            prune(dest, [])
        raise
    except Exception as e:  # noqa: BLE001 - the fallback degrades, it never aborts
        reason = _reason(e)
    if writing:
        prune(dest, [])
    note = NOTE_PREFIX + redact_text(reason)[:_MAX_REASON]
    log.warning("%s", note)
    if notes is not None:
        notes.append(note)
    return None


def fetch_serverless_event_log(emr, run: Run, dest: Path, *, progress, cancel, profile) -> Path | None:
    """Get the job-scoped History Server rather than creating a cluster UI."""
    report = progress or (lambda msg: None)
    _check(cancel)
    report("Requesting the Serverless Spark History Server")
    params = {"applicationId": run.ref.container_id, "jobRunId": run.ref.run_id}
    writing = False
    completed = False
    if run.details.get("attempt"):
        params["attempt"] = run.details["attempt"]
    try:
        with _emr_call("GetDashboardForJobRun", profile):
            url = emr.get_dashboard_for_job_run(**params).get("url")
        if not url:
            raise _Failed("Serverless did not return a dashboard URL")
        with closing(requests.Session()) as http:
            landing = _open_ui(http, url, report)
            _check(cancel)
            api, ids = _serverless_applications(http, landing, report, cancel)
            # Spark can assign a different ID from the AWS job run. Never guess
            # between multiple Spark applications on a shared dashboard.
            app_id = run.ref.run_id
            if app_id not in ids and len(ids) == 1:
                app_id = next(iter(ids))
            if app_id not in ids or not re.fullmatch(r"[A-Za-z0-9_-]+", app_id):
                raise _Failed("no unambiguous Spark application for this Serverless job")
            _check(cancel)
            prune(dest, [])
            writing = True
            path = _archive(http, api, app_id, dest, report, cancel)
            completed = True
            return path
    except (AuthError, Cancelled):
        raise
    except (_Failed, ClientError, BotoCoreError, requests.RequestException, OSError,
            zipfile.BadZipFile) as exc:
        run.details["event_log_note"] = NOTE_PREFIX + redact_text(_reason(exc))[:_MAX_REASON]
        return None
    finally:
        if writing and not completed:
            prune(dest, [])


def _archive(http, api, app_id, dest, report, cancel) -> Path:
    zip_path = dest / f"{app_id}.zip"
    _download(http, f"{api}/applications/{app_id}/logs", zip_path, report, cancel)
    report("Extracting event log")
    names = _extract(zip_path, dest, cancel)
    zip_path.unlink()
    return _pick(dest, names, app_id)


def _reason(e: Exception) -> str:
    """A safe reason: never str() of an HTTP exception, which can carry the URL."""
    if isinstance(e, _Failed):
        return str(e)
    if isinstance(e, ClientError):
        err = e.response.get("Error", {})
        msg = (err.get("Message") or "").strip().splitlines()
        return ": ".join([e.operation_name, err.get("Code") or "error", *msg[:1]])
    if isinstance(e, requests.RequestException):
        return f"HTTP request to the persistent application UI failed ({type(e).__name__})"
    if isinstance(e, zipfile.BadZipFile):
        return "the downloaded event log is not a valid zip archive"
    if isinstance(e, BotoCoreError):
        return f"AWS request failed ({type(e).__name__})"
    if isinstance(e, OSError) and e.strerror:
        return f"{type(e).__name__}: {e.strerror}"
    return type(e).__name__


def _attach(emr, cluster_arn, timeout_s, report, cancel, profile, sleep, clock) -> str:
    """Create a fresh UI (free, auto-expiring) and poll until it is ATTACHED."""
    report("Creating the persistent application UI")
    with _emr_call("CreatePersistentAppUI", profile):
        ui_id = emr.create_persistent_app_ui(TargetResourceArn=cluster_arn)["PersistentAppUIId"]
    report("Waiting for the persistent application UI to attach")
    start = clock()
    while True:
        _check(cancel)
        with _emr_call("DescribePersistentAppUI", profile):
            ui = emr.describe_persistent_app_ui(PersistentAppUIId=ui_id).get("PersistentAppUI", {})
        status = ui.get("PersistentAppUIStatus")
        if status == ATTACHED:
            return ui_id
        elapsed = clock() - start
        if elapsed >= timeout_s:
            raise _Failed(f"the persistent application UI did not attach within {timeout_s} s "
                          f"(last status: {status or 'unknown'})")
        report(f"Waiting for the persistent application UI to attach ({int(elapsed)} s)")
        sleep(min(POLL_INTERVAL_S, timeout_s - elapsed))


def _sign_in(emr, http, ui_id, report, profile) -> str:
    """GET the presigned URL so the session holds the UI's cookies; return the base URL."""
    with _emr_call("GetPersistentAppUIPresignedURL", profile):
        url = emr.get_persistent_app_ui_presigned_url(
            PersistentAppUIId=ui_id, PersistentAppUIType="SHS")["PresignedURL"]
    _open_ui(http, url, report)
    parts = urlsplit(url)
    return f"{parts.scheme}://{parts.netloc}"


def _open_ui(http, url, report):
    parts = urlsplit(url)
    if parts.scheme != "https" or not parts.netloc:
        raise _Failed("EMR returned an unexpected presigned URL")
    report("Opening the persistent application UI")
    resp = http.get(url, timeout=HTTP_TIMEOUT, allow_redirects=True)
    try:
        if resp.status_code != 200:
            raise _Failed("signing in to the persistent application UI returned "
                          f"HTTP {resp.status_code}")
        landing = urlsplit(getattr(resp, "url", None) or url)
        if landing.scheme != "https" or not landing.hostname:
            raise _Failed("unexpected dashboard destination")
        return landing
    finally:
        resp.close()


def _serverless_applications(http, landing, report, cancel) -> tuple[str, set[str]]:
    # A job link can land at <mount>/history/<id>/jobs/, not at the REST root.
    origin = f"{landing.scheme}://{landing.netloc}"
    mount, history, _ = landing.path.partition("/history/")
    paths = []
    if history or mount.endswith("/"):
        paths.append(mount.rstrip("/") + "/api/v1")
    if landing.path.startswith("/shs/"):
        paths.append(_SHS_API)
    paths.extend(("/api/v1", _SHS_API))
    for path in dict.fromkeys(paths):
        _check(cancel)
        api = origin + path
        try:
            return api, _applications(http, api, report)
        except _MissingApplicationList:
            continue
    raise _Failed("Spark application list returned HTTP 404 at all dashboard API mounts; "
                  "the dashboard opened but did not expose Spark history there")


def _applications(http, api, report) -> set[str]:
    report("Listing applications in the persistent application UI")
    resp = http.get(f"{api}/applications", timeout=HTTP_TIMEOUT)
    try:
        if resp.status_code == 404:
            raise _MissingApplicationList("the application list returned HTTP 404")
        if resp.status_code != 200:
            raise _Failed(f"the application list returned HTTP {resp.status_code}")
        try:
            apps = resp.json()
        except ValueError:
            raise _Failed("the application list is not JSON") from None
    finally:
        resp.close()
    if not isinstance(apps, list):
        raise _Failed("the dashboard did not return an application list")
    return {a["id"] for a in apps if isinstance(a, dict) and isinstance(a.get("id"), str)}


def _download(http, url, zip_path: Path, report, cancel) -> None:
    """Stream the zip to zip_path (through a .part file), never into memory."""
    label = "Downloading event log from the persistent application UI"
    report(label)
    resp = http.get(url, timeout=HTTP_TIMEOUT, stream=True)
    try:
        if resp.status_code != 200:
            raise _Failed(f"the event-log download returned HTTP {resp.status_code}")
        zip_path.parent.mkdir(parents=True, exist_ok=True)
        part = zip_path.with_name(zip_path.name + ".part")
        got, next_report = 0, _PROGRESS_STEP
        with open(part, "wb") as fh:
            for chunk in resp.iter_content(chunk_size=_CHUNK):
                _check(cancel)
                fh.write(chunk)
                got += len(chunk)
                if got > MAX_UNCOMPRESSED_BYTES:
                    raise _Failed(_limit_reason())
                if got >= next_report:
                    report(f"{label} ({got / _MB:.1f} MB)")
                    next_report += _PROGRESS_STEP
        os.replace(part, zip_path)
        report(f"{label} ({got / _MB:.1f} MB, done)")
    finally:
        resp.close()


def _limit_reason() -> str:
    return (f"the event log is larger than the {MAX_UNCOMPRESSED_BYTES / _GIB:g} GiB "
            "uncompressed size limit")


def _extract(zip_path: Path, dest: Path, cancel) -> list[str]:
    """Extract regular members confined to dest (zip-slip safe), at most
    MAX_UNCOMPRESSED_BYTES in total; return the extracted member names in order."""
    names: list[str] = []
    with zipfile.ZipFile(zip_path) as zf:
        infos = sorted((i for i in zf.infolist() if not i.is_dir()), key=lambda i: i.filename)
        declared = sum(i.file_size for i in infos)
        if declared > MAX_UNCOMPRESSED_BYTES:
            raise _Failed(_limit_reason())
        budget = MAX_UNCOMPRESSED_BYTES
        for info in infos:
            target = safe_target(dest, info.filename)
            if target is None or target in (zip_path, zip_path.with_name(zip_path.name + ".part")):
                continue
            target.parent.mkdir(parents=True, exist_ok=True)
            with zf.open(info) as src, open(target, "wb") as out:
                while chunk := src.read(_CHUNK):
                    budget -= len(chunk)
                    if budget < 0:
                        raise _Failed(_limit_reason())
                    out.write(chunk)
                    _check(cancel)
            names.append(info.filename)
    return names


def _pick(dest: Path, names: list[str], app_id: str) -> Path:
    """The newest attempt among the extracted top-level entries: by attempt number, then
    a finished log over an .inprogress one, then a single file over a rolling directory,
    then the name. A lone entry with an unexpected name is used as it is."""
    single = re.compile(rf"^{re.escape(app_id)}(?:_(\d+))?{_CODEC}(\.inprogress)?$")
    rolling = re.compile(rf"^eventlog_v2_{re.escape(app_id)}(?:_(\d+))?$")
    files = {n for n in names if "/" not in n}
    dirs = {n.split("/", 1)[0] for n in names if "/" in n}
    ranked = []
    for n in files:
        if m := single.match(n):
            ranked.append(((int(m[1] or 0), m[2] is None, 1, n), n))
    for d in dirs:
        if m := rolling.match(d):
            ranked.append(((int(m[1] or 0), True, 0, d), d))
    if ranked:
        return dest / max(ranked)[1]
    if len(files | dirs) == 1:
        return dest / next(iter(files | dirs))
    raise _Failed(f"the downloaded archive has no event log for {app_id}")
