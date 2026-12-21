from __future__ import annotations

import gzip
import json
import logging
import re
import zlib
from collections import deque
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import IO, Sequence

from emrscope.redact import redact_text

log = logging.getLogger(__name__)

PATTERNS: dict[str, re.Pattern] = {
    "MAX_RESULT_SIZE": re.compile(r"bigger than spark\.driver\.maxResultSize"),
    "JAVA_OOM": re.compile(r"java\.lang\.OutOfMemoryError"),
    "CONTAINER_MEMORY_KILLED": re.compile(
        r"(?i)killed by YARN for exceeding .*memory|exceeding memory limits"
    ),
    "EXECUTOR_LOST": re.compile(r"ExecutorLostFailure"),
    "FETCH_FAILED": re.compile(r"FetchFailed"),
    "GC_OVERHEAD": re.compile(r"GC overhead limit exceeded"),
    "S3_SLOWDOWN": re.compile(r"(?i)SlowDown|503 Slow Down"),
    "NO_SPACE": re.compile(r"No space left on device"),
    "STAGE_FAILURE": re.compile(r"Job aborted due to stage failure"),
}

_MAX_LINE = 500

STREAMS = {"stderr", "stdout", "controller", "syslog", "prelaunch.err"}
_LEVEL = re.compile(r"(?:^|\s)(ERROR|FATAL)\b")
_EXCEPTION = re.compile(r"\b([A-Z][\w$]*(?:Exception|Error)|Exception|Error)\b(?=:|\s*$)")
_SENSITIVE = re.compile(r"(?i)password|passwd|credential|secret|token|authorization|bearer|"
                        r"private[._ -]?key|access[._ -]?key|api[._ -]?key|fhirJson|corruptRecord")
_EXIT = re.compile(r"(?i)\b(?:exit(?:ed with)? (?:code|status)|exitcode|exitstatus|command exiting with ret)\s*[:=]?\s*(-?\d{1,5})\b")
_TIME = re.compile(r"^(\d{2,4}[-/]\d\d[-/]\d\d[ T]\d\d:\d\d:\d\d)")
_TASK = re.compile(r"very large size \((\d{1,9}) KiB\)")
_BINARY = re.compile(r"Broadcasting large task binary with size (\d{1,9}(?:\.\d+)?) ([KM]iB)")
_WARNINGS = {
    "duplicate_cache": "Asked to cache already cached data",
    "partition_metadata_evictions": "Evicting cached table partition metadata",
    "missing_or_empty_inputs": "Path does not exist or empty",
    "plan_display_truncated": "Truncated the string representation of a plan",
}
_KNOWN = {"SparkException", "AnalysisException", "FileNotFoundException", "IOException",
          "AccessDeniedException", "IllegalArgumentException", "NullPointerException",
          "TimeoutException", "SocketTimeoutException", "OutOfMemoryError", "PythonException",
          "ClassNotFoundException", "RuntimeException", "SQLException", "NumberFormatException",
          "AmazonS3Exception", "S3Exception", "NoClassDefFoundError", "StackOverflowError"}
_NUMERIC = {*_WARNINGS, "errors", "fatal", "exceptions", "causes", "last_exit_code",
            "max_task_kib", "max_task_binary_kib", "audit_outputs", "empty_outputs",
            "output_records", "output_mb", "invalid_audits", "read_errors", "files",
            "gap_before_end_s_assuming_utc"}


def safe_log_stats(stats: dict) -> dict:
    out = {k: v for k, v in stats.items() if k in _NUMERIC and type(v) is int}
    chain = stats.get("last_exception_chain")
    if isinstance(chain, list):
        out["last_exception_chain"] = [
            v if isinstance(v, str) and v in _KNOWN else "other" for v in chain[-8:]]
    return out


def observe(stats: dict, line: str) -> bool:
    def add(key: str, value: int = 1) -> None:
        stats[key] = stats.get(key, 0) + value

    level = _LEVEL.search(line)
    diagnostic = bool(level) or "Traceback (most recent call last)" in line
    if level:
        add("errors" if level[1] == "ERROR" else "fatal")
    cause = "Caused by:" in line
    if cause:
        add("causes")
    if "Exception" in line or "Error" in line or cause:
        exc = _EXCEPTION.search(line)
        if exc or cause:
            diagnostic = True
            add("exceptions")
            chain = stats.get("last_exception_chain", []) if cause else []
            kind = exc[1] if exc and exc[1] in _KNOWN else "other"
            stats["last_exception_chain"] = [*chain[-7:], kind]
    if code := _EXIT.search(line):
        stats["last_exit_code"] = int(code[1])
        diagnostic |= int(code[1]) != 0
    for key, text in _WARNINGS.items():
        if text in line:
            add(key)
    if task := _TASK.search(line):
        stats["max_task_kib"] = max(stats.get("max_task_kib", 0), int(task[1]))
    if binary := _BINARY.search(line):
        kib = round(float(binary[1]) * (1024 if binary[2] == "MiB" else 1))
        stats["max_task_binary_kib"] = max(stats.get("max_task_binary_kib", 0), kib)
    if "DCA_AUDIT_ENTITY " in line:
        try:
            data = json.loads(line.partition("DCA_AUDIT_ENTITY ")[2])
        except (ValueError, RecursionError):
            add("invalid_audits")
            return diagnostic
        if isinstance(data, dict) and data.get("record_type") == "output":
            records = data.get("record_count")
            if type(records) is int and records >= 0:
                add("audit_outputs")
                add("output_records", records)
                if records == 0:
                    add("empty_outputs")
                if type(data.get("size_mb")) is int and data["size_mb"] >= 0:
                    add("output_mb", data["size_mb"])
    return diagnostic


@dataclass
class LogMatch:
    pattern_id: str
    count: int
    first_line: str
    source: str


def _open(path: Path) -> IO[str]:
    with open(path, "rb") as f:
        magic = f.read(2)
    if path.suffix == ".gz" or magic == b"\x1f\x8b":
        return gzip.open(path, "rt", encoding="utf-8", errors="replace")
    return open(path, "rt", encoding="utf-8", errors="replace")


def scan_logs(paths: Sequence[Path], *, hdfs_apps: set[str] | None = None,
              stats: dict | None = None, ended_at: datetime | None = None) -> list[LogMatch]:
    out: list[LogMatch] = []
    for path in paths:
        path = Path(path)
        found: dict[str, LogMatch] = {}
        last = None
        stream = stats.setdefault(path.name.removesuffix(".gz"), {}) if stats is not None else None
        trace: deque[str] = deque(maxlen=32)
        frames = 0
        previous_chain = stream.pop("last_exception_chain", None) if stream is not None else None
        try:
            with _open(path) as fh:
                for line in fh:
                    if stream is not None:
                        if observe(stream, line):
                            frames = 6
                        elif frames > 0 and line.lstrip().startswith(("at ", "... ", 'File "', "Suppressed:")):
                            frames -= 1
                        else:
                            frames = -1
                        if frames >= 0 and not _SENSITIVE.search(line):
                            trace.append(redact_text(line.rstrip()[:1200])[:600])
                        if ended_at and (stamp := _TIME.match(line)):
                            last = stamp[1]
                    if hdfs_apps is not None and "Logging events to hdfs:" in line:
                        match = re.search(r"EventLogFileWriter: Logging events to hdfs:\S*?/"
                                          r"(?:eventlog_v2_)?(application_\d+_\d+)(?!\d)", line)
                        if match:
                            hdfs_apps.add(match[1])
                    for pid, rx in PATTERNS.items():
                        if rx.search(line):
                            m = found.get(pid)
                            if m is None:
                                text = redact_text(line.rstrip("\r\n"))[:_MAX_LINE]
                                found[pid] = LogMatch(pid, 1, text, str(path))
                            else:
                                m.count += 1
            if stream is not None:
                stream["files"] = stream.get("files", 0) + 1
        except (OSError, EOFError, zlib.error) as e:  # zlib.error: a corrupt .gz body
            if stream is not None:
                stream["read_errors"] = stream.get("read_errors", 0) + 1
            log.warning("could not read log %s: %s", path, e)
        if stream is not None:
            if previous_chain:
                stream.setdefault("last_exception_chain", previous_chain)
            if trace:
                excerpts = stream.setdefault("stack_excerpts", [])
                excerpts.append("\n".join(trace))
                del excerpts[:-3]
        if stream is not None and last and ended_at:
            try:
                stamp = datetime.fromisoformat(("20" if len(last) == 17 else "") + last.replace("/", "-"))
            except ValueError:
                log.warning("Invalid log timestamp in %s", path)
            else:
                gap = (ended_at - stamp.replace(tzinfo=timezone.utc)).total_seconds()
                if gap >= 60:
                    stream["gap_before_end_s_assuming_utc"] = int(gap)
        out.extend(found.values())
    return sorted(out, key=lambda m: (m.pattern_id, m.source))
