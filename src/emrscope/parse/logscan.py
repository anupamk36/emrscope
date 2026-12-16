from __future__ import annotations

import gzip
import logging
import re
from dataclasses import dataclass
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


def scan_logs(paths: Sequence[Path]) -> list[LogMatch]:
    out: list[LogMatch] = []
    for path in paths:
        path = Path(path)
        found: dict[str, LogMatch] = {}
        try:
            with _open(path) as fh:
                for line in fh:
                    for pid, rx in PATTERNS.items():
                        if rx.search(line):
                            m = found.get(pid)
                            if m is None:
                                text = redact_text(line.rstrip("\r\n"))[:_MAX_LINE]
                                found[pid] = LogMatch(pid, 1, text, str(path))
                            else:
                                m.count += 1
        except (OSError, EOFError) as e:
            log.warning("could not read log %s: %s", path, e)
        out.extend(found.values())
    return sorted(out, key=lambda m: (m.pattern_id, m.source))
