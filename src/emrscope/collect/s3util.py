"""S3 helpers: listing, a path-confined parallel downloader, and executor-log scanning."""
from __future__ import annotations

import logging
import os
import threading
from collections.abc import Callable, Sequence
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from dataclasses import dataclass
from pathlib import Path
from tempfile import TemporaryDirectory

from emrscope.parse.logscan import STREAMS, scan_logs

log = logging.getLogger(__name__)

DOWNLOAD_WORKERS = 8
_CHUNK = 1024 * 1024
_PART = ".part"
# executor_patterns bounds: container logs are optional evidence, never a bulk download.
EXECUTOR_LOG_MAX_FILES = 20
EXECUTOR_LOG_MAX_BYTES = 64 * 1024 * 1024
_MB = 1024 * 1024


class Cancelled(Exception):
    """A download (or the analysis around it) was cancelled, for example on shutdown."""


def parse_s3_uri(uri: str) -> tuple[str, str]:
    for scheme in ("s3://", "s3n://", "s3a://"):
        if uri.startswith(scheme):
            bucket, _, key = uri[len(scheme):].partition("/")
            return bucket, key
    raise ValueError(f"Not an S3 URI: {uri!r}")


def list_keys(s3, uri: str) -> list[tuple[str, int]]:
    bucket, prefix = parse_s3_uri(uri)
    out: list[tuple[str, int]] = []
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix):
        for o in page.get("Contents", []):
            out.append((o["Key"], o["Size"]))
    return out


def safe_target(dest: Path, rel: str) -> Path | None:
    """dest/rel when it stays strictly inside dest, else None (and a warning).

    S3 keys are untrusted: a '..' segment, an empty segment ('a//b', a leading '/'),
    '.' or a NUL byte would let a key escape the cache directory or alias another file.
    """
    parts = rel.split("/")
    if not rel or "\x00" in rel or any(p in ("", ".", "..") for p in parts):
        log.warning("Skipping S3 key with an unsafe path: %r", rel[:200])
        return None
    root = Path(dest).resolve()
    if root not in (root.joinpath(*parts)).resolve().parents:
        log.warning("Skipping S3 key outside the download directory: %r", rel[:200])
        return None
    return Path(dest).joinpath(*parts)


class _AnySet:
    """is_set() is true once any of the events is set (an Event-like stop flag)."""

    def __init__(self, *events: threading.Event | None):
        self._events = [e for e in events if e is not None]

    def is_set(self) -> bool:
        return any(e.is_set() for e in self._events)


def _check(cancel) -> None:
    if cancel is not None and cancel.is_set():
        raise Cancelled("cancelled")


def download(s3, bucket: str, key: str, dest: Path, size: int | None = None,
             cancel: threading.Event | _AnySet | None = None) -> Path:
    """Stream s3://bucket/key to dest with GetObject (never HEAD) and return dest.

    A file already holding `size` bytes is kept without a request. With size unknown,
    the GET's ContentLength is compared first and the body is skipped on a match. GET
    errors carry the real S3 error code (ExpiredToken, AccessDenied, NoSuchKey), unlike
    bodiless HEAD errors. The body is written to dest.part and renamed when complete.
    """
    dest = Path(dest)
    have = dest.stat().st_size if dest.is_file() else None
    if size is not None and have == size:
        return dest
    _check(cancel)
    resp = s3.get_object(Bucket=bucket, Key=key)
    body = resp["Body"]
    try:
        if size is None and have is not None and resp.get("ContentLength") == have:
            return dest
        dest.parent.mkdir(parents=True, exist_ok=True)
        part = dest.with_name(dest.name + _PART)
        try:
            with open(part, "wb") as fh:
                while chunk := body.read(_CHUNK):
                    fh.write(chunk)
                    _check(cancel)
            os.replace(part, dest)
        except BaseException:
            part.unlink(missing_ok=True)
            raise
    finally:
        try:
            body.close()
        except Exception:  # noqa: BLE001 - closing a finished stream must not mask the result
            pass
    return dest


@dataclass(frozen=True)
class S3File:
    key: str
    size: int
    target: Path


def prune(root: Path, keep: Sequence[Path]) -> None:
    """Delete files under root that are not in keep (stale objects, partial downloads)."""
    root = Path(root)
    if not root.is_dir():
        return
    wanted = {os.path.abspath(p) for p in keep}
    for path in sorted(root.rglob("*"), key=lambda p: len(p.parts), reverse=True):
        if path.is_symlink() or path.is_file():
            if os.path.abspath(path) not in wanted:
                path.unlink()
        elif path.is_dir() and not any(path.iterdir()):
            path.rmdir()


def download_all(s3, bucket: str, files: Sequence[S3File], *,
                 progress: Callable[[str], None] | None = None,
                 cancel: threading.Event | None = None,
                 workers: int = DOWNLOAD_WORKERS, label: str = "event log") -> list[Path]:
    """Download files in parallel; files whose local size already matches are kept.

    Progress ("Downloading <label> i/N (x MB)") is reported on the calling thread. The
    first worker error is re-raised here, on the caller's thread, so the caller's
    aws_errors() maps it; the other workers stop between chunks. cancel is checked
    between files and between chunks.
    """
    files = list(files)
    if not files:
        return []
    stop = threading.Event()
    flag = _AnySet(stop, cancel)
    total, done_bytes = len(files), 0
    pool = ThreadPoolExecutor(max_workers=max(1, min(workers, total)),
                              thread_name_prefix="emrscope-download")
    try:
        futures = {pool.submit(download, s3, bucket, f.key, f.target, f.size, flag): f
                   for f in files}
        pending = set(futures)
        finished = 0
        while pending:
            done, pending = wait(pending, timeout=0.5, return_when=FIRST_COMPLETED)
            for fut in done:
                exc = fut.exception()
                if exc is not None:
                    stop.set()
                    if isinstance(exc, Cancelled) and cancel is not None and cancel.is_set():
                        raise Cancelled("download cancelled") from None
                    raise exc
                finished += 1
                done_bytes += futures[fut].size
                if progress is not None:
                    progress(f"Downloading {label} {finished}/{total} "
                             f"({done_bytes / _MB:.1f} MB)")
            _check(cancel)
    finally:
        stop.set()
        pool.shutdown(wait=True, cancel_futures=True)
    return [f.target for f in files]


def executor_patterns(s3, uri: str, cancel: threading.Event | None = None, *,
                      priority_ids: set[str] | None = None) -> dict:
    """Scan matching container logs one at a time, retaining bounded diagnostic excerpts.

    At most EXECUTOR_LOG_MAX_FILES files and EXECUTOR_LOG_MAX_BYTES bytes are read, in
    failure-linked directories first, then diagnostic streams and key order.
    """
    bucket, prefix = parse_s3_uri(uri)
    _check(cancel)
    candidates = []
    for key, size in list_keys(s3, uri):
        _check(cancel)
        directory, _, name = key.removeprefix(prefix).rpartition("/")
        stream = name.removesuffix(".gz")
        if stream in STREAMS:
            linked = bool(priority_ids and directory in priority_ids)
            candidates.append((not linked, stream != "stderr", key, size))
    counts: dict[str, int] = {}
    streams: dict = {}
    scanned = 0
    prioritized = 0
    budget = EXECUTOR_LOG_MAX_BYTES
    partial = False
    with TemporaryDirectory() as tmp:
        for fallback, _, key, size in sorted(candidates):
            _check(cancel)
            name = key.split("/")[-1]
            if scanned >= EXECUTOR_LOG_MAX_FILES or size > budget:
                partial = True
                continue
            target = safe_target(Path(tmp), name)
            if target is None:
                continue
            path = download(s3, bucket, key, target, size, cancel)
            budget -= size
            for match in scan_logs([path], stats=streams):
                counts[match.pattern_id] = counts.get(match.pattern_id, 0) + match.count
            path.unlink()
            scanned += 1
            prioritized += not fallback
    _check(cancel)
    partial |= any("read_errors" in s for s in streams.values())
    return {"files": scanned, "partial": partial, "patterns": counts, "streams": streams,
            "available_files": len(candidates), "failure_linked_files": prioritized,
            "selection": "failure_first" if prioritized else "stderr_first"}
