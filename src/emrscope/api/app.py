"""Local dashboard API: live run discovery, background analysis jobs, saved results.

Served by `emrscope ui` on 127.0.0.1 only. Credentials come only from the boto3 chain
(profiles, SSO); no endpoint accepts access keys.
"""
from __future__ import annotations

import re
import threading
import uuid
from collections import defaultdict
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager, contextmanager
from dataclasses import dataclass, field
from pathlib import Path
from typing import Literal

import boto3
import duckdb
from botocore.exceptions import BotoCoreError, ClientError, ProfileNotFound
from fastapi import FastAPI, Request
from fastapi.concurrency import run_in_threadpool
from fastapi.exceptions import RequestValidationError
from fastapi.responses import FileResponse, JSONResponse, PlainTextResponse
from pydantic import BaseModel, ConfigDict, ValidationError
from starlette.exceptions import HTTPException as StarletteHTTPException
from starlette.middleware.trustedhost import TrustedHostMiddleware

from emrscope.analyze import analyze as run_analysis
from emrscope.api.charts import chart_data
from emrscope.auth import AuthError, aws_errors, make_session
from emrscope.collect.base import collector_for
from emrscope.config import load_config
from emrscope.model import (Platform, RunRef, RunSummary, newest_first, parse_run_ref,
                            parse_since)
from emrscope.redact import redact_text
from emrscope.results import default_cache_root, list_results, load_result, run_dir

ALLOWED_HOSTS = ["localhost", "127.0.0.1"]
WEB_DIR = Path(__file__).resolve().parent.parent / "web"
NOT_BUILT = "UI not built — run `make ui-build`"
_REGION_RE = re.compile(r"^[a-z]{2}(-[a-z]+)+-\d+$")
_MAX_MSG = 300
_ALL_METHODS = ["GET", "POST", "PUT", "PATCH", "DELETE"]


class ApiError(Exception):
    """An error response: {"error", "hint", "kind"} with the given HTTP status."""

    def __init__(self, status: int, error: str, hint: str | None = None,
                 kind: str | None = None):
        super().__init__(error)
        self.status, self.error, self.hint, self.kind = status, error, hint, kind


def _error(status: int, error: str, hint: str | None = None,
           kind: str | None = None) -> JSONResponse:
    return JSONResponse({"error": error, "hint": hint, "kind": kind}, status_code=status)


def _one_line(e: BaseException) -> str:
    first = (str(e).strip().splitlines() or [""])[0]
    msg = f"{type(e).__name__}: {first}" if first else type(e).__name__
    return redact_text(msg)[:_MAX_MSG]


def _auth_status_hint(e: AuthError, profile: str | None) -> tuple[int, str]:
    """HTTP status and fix hint for an AuthError: 403 for a missing permission, else 401."""
    if e.kind == "denied":
        return 403, "emrscope iam-policy"
    if e.kind == "expired":
        return 401, f"aws sso login --profile {profile}" if profile else "aws sso login"
    if e.kind == "profile_missing" and profile:
        return 401, f"aws configure sso --profile {profile}"
    return 401, "aws configure sso"


def _auth_api_error(e: AuthError, profile: str | None) -> ApiError:
    status, hint = _auth_status_hint(e, profile)
    return ApiError(status, redact_text(str(e)), hint, e.kind)


@contextmanager
def _aws(profile: str | None) -> Iterator[None]:
    """AWS failures as API errors: AuthError 401/403 with a fix hint, other AWS errors 502."""
    try:
        with aws_errors(profile):
            yield
    except AuthError as e:
        raise _auth_api_error(e, profile) from None
    except (ClientError, BotoCoreError) as e:
        raise ApiError(502, _one_line(e)) from None


def _profiles() -> tuple[list[str], str | None]:
    """Configured AWS profile names and the default region."""
    try:
        session = boto3.Session()
    except ProfileNotFound as e:
        raise ApiError(400, f"{redact_text(str(e))[:_MAX_MSG]} (check AWS_PROFILE)") from None
    return list(session.available_profiles), session.region_name


def _check_profile(profile: str | None) -> None:
    if profile is not None and profile not in _profiles()[0]:
        raise ApiError(400, f"Unknown AWS profile {redact_text(profile)[:_MAX_MSG]!r}. "
                            "Configure it with: aws configure sso")


def _check_region(region: str | None) -> None:
    if region is not None and not _REGION_RE.match(region):
        raise ApiError(400, f"Invalid region {redact_text(region)[:_MAX_MSG]!r}; "
                            "expected for example eu-central-1")


def _validation_message(errors: list[dict]) -> str:
    """Field and message only: never echo the submitted values."""
    parts = []
    for err in errors:
        loc = [str(x) for x in err.get("loc", ()) if x not in ("body", "query", "path")]
        parts.append(f"{'.'.join(loc) or 'request'}: {err.get('msg', 'invalid')}")
    return "Invalid request: " + "; ".join(parts)


class AnalyzeBody(BaseModel):
    model_config = ConfigDict(extra="forbid")
    ref: str
    profile: str | None = None
    region: str | None = None
    refresh: bool = False


# ---- jobs ------------------------------------------------------------------
@dataclass
class _Job:
    job_id: str
    ref: str
    key: tuple[str, str | None, str | None]
    status: Literal["running", "done", "error"] = "running"
    progress: list[str] = field(default_factory=list)
    run_key: str | None = None
    error: str | None = None
    hint: str | None = None
    kind: str | None = None


class _Jobs:
    """In-memory analysis jobs run on a small thread pool."""

    def __init__(self, cache_root: Path):
        self._root = cache_root
        self._lock = threading.Lock()
        self._jobs: dict[str, _Job] = {}
        # Jobs for the same run with different profiles share a cache dir: run them in turn.
        self._dir_locks: defaultdict[str, threading.Lock] = defaultdict(threading.Lock)
        self._pool = ThreadPoolExecutor(max_workers=2, thread_name_prefix="emrscope-analyze")

    def submit(self, ref: RunRef, profile: str | None, region: str | None,
               refresh: bool) -> str:
        key = (ref.key, profile, region)
        with self._lock:
            for job in self._jobs.values():
                if job.key == key and job.status == "running":
                    return job.job_id
            job = _Job(job_id=uuid.uuid4().hex, ref=str(ref), key=key)
            self._jobs[job.job_id] = job
            self._pool.submit(self._run, job, ref, profile, region, refresh)
        return job.job_id

    def get(self, job_id: str) -> dict | None:
        with self._lock:
            job = self._jobs.get(job_id)
            if job is None:
                return None
            return {"job_id": job.job_id, "ref": job.ref, "status": job.status,
                    "progress": list(job.progress), "run_key": job.run_key,
                    "error": job.error, "hint": job.hint, "kind": job.kind}

    def _progress(self, job: _Job, msg: str) -> None:
        with self._lock:
            job.progress.append(redact_text(str(msg)))

    def _finish(self, job: _Job, status: Literal["done", "error"], run_key: str | None = None,
                error: str | None = None, hint: str | None = None,
                kind: str | None = None) -> None:
        with self._lock:
            job.status, job.run_key = status, run_key
            job.error, job.hint, job.kind = error, hint, kind

    def _run(self, job: _Job, ref: RunRef, profile: str | None, region: str | None,
             refresh: bool) -> None:
        cache_dir = self._root / ref.key
        try:
            with self._lock:
                dir_lock = self._dir_locks[ref.key]
            with dir_lock, aws_errors(profile):
                session = make_session(profile, region)
                run_analysis(ref, collector_for(ref.platform, session), load_config(),
                             cache_dir, refresh=refresh,
                             progress=lambda m: self._progress(job, m))
        except AuthError as e:
            err = _auth_api_error(e, profile)
            self._finish(job, "error", error=err.error, hint=err.hint, kind=err.kind)
        except Exception as e:  # noqa: BLE001 - a job reports its failure, it never raises
            self._finish(job, "error", error=_one_line(e))
        else:
            self._finish(job, "done", run_key=cache_dir.name)

    def shutdown(self) -> None:
        self._pool.shutdown(wait=False, cancel_futures=True)


# ---- serialisation -----------------------------------------------------------
def _iso(dt) -> str | None:
    return None if dt is None else dt.isoformat()


def _run_json(r: RunSummary, saved: dict | None) -> dict:
    return {"ref": str(r.ref), "run_key": r.ref.key, "platform": r.ref.platform.value,
            "name": r.name, "state": r.state, "started_at": _iso(r.started_at),
            "ended_at": _iso(r.ended_at), "analysed": saved is not None,
            "analysed_at": None if saved is None else saved["analysed_at"],
            "counts": None if saved is None else saved["counts"]}


# ---- app ---------------------------------------------------------------------
def create_app(cache_root: Path | None = None, web_dir: Path | None = None) -> FastAPI:
    root = Path(cache_root) if cache_root is not None else default_cache_root()
    web = Path(web_dir) if web_dir is not None else WEB_DIR
    jobs = _Jobs(root)

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        yield
        jobs.shutdown()

    app = FastAPI(title="emrscope", lifespan=lifespan, docs_url=None, redoc_url=None,
                  openapi_url=None)
    app.add_middleware(TrustedHostMiddleware, allowed_hosts=ALLOWED_HOSTS)

    @app.exception_handler(ApiError)
    async def _api_error(_req: Request, e: ApiError) -> JSONResponse:
        return _error(e.status, e.error, e.hint, e.kind)

    @app.exception_handler(AuthError)
    async def _auth_error(_req: Request, e: AuthError) -> JSONResponse:
        err = _auth_api_error(e, None)
        return _error(err.status, err.error, err.hint, err.kind)

    @app.exception_handler(RequestValidationError)
    async def _invalid(_req: Request, e: RequestValidationError) -> JSONResponse:
        return _error(400, _validation_message(list(e.errors())))

    @app.exception_handler(Exception)
    async def _unexpected(_req: Request, e: Exception) -> JSONResponse:
        return _error(500, _one_line(e))

    @app.exception_handler(StarletteHTTPException)
    async def _http_error(_req: Request, e: StarletteHTTPException) -> JSONResponse:
        resp = _error(e.status_code, str(e.detail))
        resp.headers.update(e.headers or {})
        return resp

    @app.get("/api/profiles")
    def profiles() -> dict:
        names, region = _profiles()
        return {"profiles": names, "default_region": region}

    @app.get("/api/runs")
    def runs(profile: str | None = None, region: str | None = None,
             platform: Literal["all", "provisioned", "serverless"] = "all",
             since: str = "7d", name: str | None = None) -> list[dict]:
        profile, region, name = profile or None, region or None, name or None
        _check_profile(profile)
        _check_region(region)
        try:
            since_dt = parse_since(since)
        except ValueError as e:
            raise ApiError(400, redact_text(str(e))[:_MAX_MSG]) from None
        if name is not None:
            try:
                re.compile(name)
            except re.error as e:
                raise ApiError(400, f"Invalid name regular expression: {e}") from None
        platforms = list(Platform) if platform == "all" else [Platform(platform)]
        with _aws(profile):
            session = make_session(profile, region)
            found = [r for p in platforms
                     for r in collector_for(p, session).list_runs(since_dt, name)]
        saved = {s["run_key"]: s for s in list_results(root)}
        return [_run_json(r, saved.get(r.ref.key)) for r in sorted(found, key=newest_first)]

    @app.get("/api/results")
    def results() -> list[dict]:
        return list_results(root)

    @app.get("/api/results/{run_key}")
    def result_detail(run_key: str) -> dict:
        cache_dir = run_dir(run_key, root)
        data = None if cache_dir is None else load_result(run_key, root)
        if data is None:
            raise ApiError(404, "No saved result for this run; analyse it first")
        try:
            charts = chart_data(cache_dir)
        except duckdb.Error:
            charts = {}  # a damaged event cache must not hide the saved report
        return {"result": data, "charts": charts}

    @app.post("/api/analyze")
    async def analyze(request: Request) -> dict:
        ctype = request.headers.get("content-type", "").split(";")[0].strip().lower()
        if ctype != "application/json":
            raise ApiError(415, "Content-Type must be application/json")
        try:
            body = AnalyzeBody.model_validate(await request.json())
        except ValidationError as e:
            raise ApiError(400, _validation_message(e.errors())) from None
        except ValueError:
            raise ApiError(400, "Request body is not valid JSON") from None
        try:
            ref = parse_run_ref(body.ref)
        except ValueError as e:
            raise ApiError(400, redact_text(str(e))[:_MAX_MSG]) from None
        profile, region = body.profile or None, body.region or None
        await run_in_threadpool(_check_profile, profile)
        _check_region(region)
        return {"job_id": jobs.submit(ref, profile, region, body.refresh)}

    @app.get("/api/jobs/{job_id}")
    def job_status(job_id: str) -> dict:
        job = jobs.get(job_id)
        if job is None:
            raise ApiError(404, "Unknown job")
        return job

    @app.api_route("/api/{rest:path}", methods=_ALL_METHODS, include_in_schema=False)
    def api_not_found(rest: str) -> None:
        raise ApiError(404, "Not found")

    @app.get("/{path:path}", include_in_schema=False)
    def spa(path: str):
        if path == "api":
            raise ApiError(404, "Not found")
        index = web / "index.html"
        if not index.is_file():
            return PlainTextResponse(NOT_BUILT)
        web_root = web.resolve()
        file = (web_root / path).resolve()
        if path and web_root in file.parents and file.is_file():
            return FileResponse(file)
        return FileResponse(index)

    return app
