"""Streaming reader for Spark event logs (plain, gz, zstd, lz4, rolling dirs)."""
from __future__ import annotations

import gzip
import io
import re
import zlib
from collections.abc import Iterator, Sequence
from pathlib import Path
from typing import IO

import lz4.frame
import orjson
import zstandard

_INPROGRESS = ".inprogress"
# Errors raised by decompressors on cut-off/corrupt streams (OSError covers
# gzip.BadGzipFile; RuntimeError is what lz4.frame raises).
_DECOMPRESS_ERRORS = (EOFError, OSError, RuntimeError, zlib.error, zstandard.ZstdError)
_EVENTS_RE = re.compile(r"^events_(\d+)_")


def discover_event_log_files(root: Path) -> list[Path]:
    root = Path(root)
    if root.is_file():
        return [root]
    found: list[tuple[int, Path]] = []
    for p in root.iterdir():
        m = _EVENTS_RE.match(p.name)
        if m and p.is_file():
            found.append((int(m.group(1)), p))
    return [p for _, p in sorted(found, key=lambda t: t[0])]


def _base_name(path: Path) -> str:
    name = path.name
    return name[: -len(_INPROGRESS)] if name.endswith(_INPROGRESS) else name


def _is_compressed(path: Path) -> bool:
    return _base_name(path).endswith((".gz", ".zstd", ".zst", ".lz4"))


def _open(path: Path) -> IO[bytes]:
    name = _base_name(path)
    if name.endswith(".snappy"):
        raise ValueError(
            "snappy-compressed event logs are not supported; "
            "set spark.eventLog.compression.codec=zstd"
        )
    if name.endswith(".gz"):
        return gzip.open(path, "rb")
    if name.endswith((".zstd", ".zst")):
        raw = open(path, "rb")
        reader = zstandard.ZstdDecompressor().stream_reader(raw, read_across_frames=True)
        return io.BufferedReader(reader)  # type: ignore[arg-type]
    if name.endswith(".lz4"):
        return lz4.frame.open(path, "rb")
    return open(path, "rb")


class EventStream:
    """Iterable of event dicts across one or more log files, in order."""

    def __init__(self, paths: Sequence[Path]):
        self.paths = [Path(p) for p in paths]
        self.malformed_lines = 0
        self.truncated = False
        self.in_progress = any(p.name.endswith(_INPROGRESS) for p in self.paths)

    def __iter__(self) -> Iterator[dict]:
        for path in self.paths:
            compressed = _is_compressed(path)
            with _open(path) as f:
                lines = iter(f)
                while True:
                    try:
                        line = next(lines)
                    except StopIteration:
                        break
                    except _DECOMPRESS_ERRORS:
                        # compressed stream cut off or corrupt (e.g. in-progress log)
                        self.truncated = True
                        break
                    if compressed and line.strip() and not line.endswith(b"\n"):
                        # Spark newline-terminates every event, so an unterminated
                        # final line in a compressed log means the log was cut off.
                        self.truncated = True
                        try:
                            ev = orjson.loads(line)
                        except orjson.JSONDecodeError:
                            continue
                        if isinstance(ev, dict):
                            yield ev
                        continue
                    line = line.strip()
                    if not line:
                        continue
                    try:
                        ev = orjson.loads(line)
                    except orjson.JSONDecodeError:
                        self.malformed_lines += 1
                        continue
                    if isinstance(ev, dict):
                        yield ev
                    else:
                        self.malformed_lines += 1
