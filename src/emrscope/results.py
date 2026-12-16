"""Local analysis results: one result.json per run cache directory."""
from __future__ import annotations

import json
import os
import re
from datetime import datetime, timezone
from pathlib import Path
from typing import TYPE_CHECKING

from emrscope.config import emrscope_home
from emrscope.report import merged_config_changes, to_json

if TYPE_CHECKING:
    from emrscope.analyze import AnalysisResult

RESULT_NAME = "result.json"
_RUN_KEY_RE = re.compile(r"^[A-Za-z0-9._-]+$")
_SEVERITIES = ("critical", "warning", "info")


def default_cache_root() -> Path:
    return emrscope_home() / "cache"


def run_dir(run_key: str, cache_root: Path | None = None) -> Path | None:
    """The cache directory for run_key, or None if the key is unsafe.

    The key must be a single plain path segment whose resolved path is a direct child
    of the cache root, so '..', '.', separators and symlinks out of the root are refused.
    """
    if not _RUN_KEY_RE.match(run_key):
        return None
    root = Path(cache_root or default_cache_root()).resolve()
    path = (root / run_key).resolve()
    return path if path.parent == root else None


def save_result(result: AnalysisResult, cache_dir: Path) -> Path:
    """Atomically write cache_dir/result.json: the to_json payload plus run metadata."""
    cache_dir = Path(cache_dir)
    cache_dir.mkdir(parents=True, exist_ok=True)
    data = {"run_key": cache_dir.name,
            "analysed_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
            **json.loads(to_json(result)),
            "config_changes": merged_config_changes(result.findings)}
    path = cache_dir / RESULT_NAME
    tmp = path.with_name(RESULT_NAME + ".tmp")
    tmp.write_text(json.dumps(data, indent=2))
    os.replace(tmp, path)
    return path


def _read(path: Path) -> dict | None:
    try:
        data = json.loads(path.read_text())
    except (OSError, UnicodeDecodeError, ValueError):
        return None
    return data if isinstance(data, dict) else None


def load_result(run_key: str, cache_root: Path | None = None) -> dict | None:
    d = run_dir(run_key, cache_root)
    return None if d is None else _read(d / RESULT_NAME)


def _ref_str(ref: dict) -> str:
    return ref["container_id"] if ref.get("run_id") is None \
        else f"{ref['container_id']}/{ref['run_id']}"


def _summary(run_key: str, data: dict) -> dict | None:
    """The list entry for one result, or None if the file does not have the expected shape."""
    try:
        run, ref = data["run"], data["run"]["ref"]
        analysed_at = data["analysed_at"]
        if datetime.fromisoformat(analysed_at).tzinfo is None:
            return None  # naive times cannot be ordered against the aware ones we write
        sevs = [f["severity"] for f in data["findings"]]
        return {"run_key": run_key, "ref": _ref_str(ref), "name": run["name"],
                "platform": ref["platform"], "state": run["state"],
                "analysed_at": analysed_at,
                "counts": {s: sevs.count(s) for s in _SEVERITIES}}
    except (KeyError, TypeError, ValueError):
        return None


def list_results(cache_root: Path | None = None) -> list[dict]:
    """One summary per readable cache/*/result.json: newest analysed_at first, then run_key."""
    root = Path(cache_root or default_cache_root())
    if not root.is_dir():
        return []
    out = []
    for path in root.glob(f"*/{RESULT_NAME}"):
        run_key = path.parent.name
        data = _read(path) if _RUN_KEY_RE.match(run_key) else None
        summary = None if data is None else _summary(run_key, data)
        if summary is not None:
            out.append(summary)
    out.sort(key=lambda s: s["run_key"])
    out.sort(key=lambda s: datetime.fromisoformat(s["analysed_at"]), reverse=True)
    return out
