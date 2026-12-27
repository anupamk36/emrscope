from __future__ import annotations

import os
import re
from dataclasses import dataclass, field
from pathlib import Path

import yaml

DEFAULT_THRESHOLDS: dict[str, float] = {
    "mem_util_low": 0.5, "mem_util_high": 0.9, "cpu_eff_low": 0.5, "slot_util_low": 0.4,
    "gc_ratio_high": 0.10, "static_executors_max": 2, "queued_task_factor": 4,
    "skew_ratio": 5.0, "skew_min_ms": 60_000, "skew_min_tasks": 10,
    "shuffle_skew_min_bytes": 256 * 2**20,
    "partition_bytes_high": 512 * 2**20, "partition_bytes_low": 16 * 2**20,
    "tiny_task_ms": 100, "tiny_task_min_tasks": 200,
    "small_file_bytes": 32 * 2**20, "small_file_min_tasks": 50,
    "executor_cores_max": 5, "overhead_min_fraction": 0.10,
    "driver_idle_fraction": 0.30, "executor_startup_delay_ms": 120_000,
    "result_size_high_bytes": 1 * 2**30, "min_app_duration_ms": 300_000,
}


_OWNER_RE = re.compile(r"[A-Za-z0-9](?:[A-Za-z0-9-]{0,38})")
_SOURCE_KEYS = {"owner", "pull_requests"}


@dataclass
class Config:
    thresholds: dict[str, float] = field(default_factory=lambda: dict(DEFAULT_THRESHOLDS))
    job_name_normalize: list[str] = field(default_factory=list)
    # GitHub owner that source reads and reviewed changes may use. Unset disables source features.
    source_owner: str | None = None
    # Opt-in: allow creating draft pull requests from a reviewed change. Off by default.
    source_pull_requests: bool = False


def emrscope_home() -> Path:
    env = os.environ.get("EMRSCOPE_HOME")
    return Path(env).expanduser() if env else Path.home() / ".emrscope"


def load_config(path: Path | None = None) -> Config:
    if path is None:
        for cand in (Path.cwd() / "emrscope.yaml", emrscope_home() / "config.yaml"):
            if cand.is_file():
                path = cand
                break
    cfg = Config()
    if path is None:
        return cfg
    data = yaml.safe_load(Path(path).read_text()) or {}
    if not isinstance(data, dict):
        raise ValueError(f"{path}: top-level YAML must be a mapping")
    overrides = data.get("thresholds") or {}
    unknown = sorted(set(overrides) - set(DEFAULT_THRESHOLDS))
    if unknown:
        raise ValueError(f"Unknown threshold key(s) in {path}: {', '.join(unknown)}")
    cfg.thresholds.update({k: float(v) for k, v in overrides.items()})
    cfg.job_name_normalize = [str(p) for p in (data.get("job_name_normalize") or [])]
    source = data.get("source") or {}
    if not isinstance(source, dict):
        raise ValueError(f"{path}: 'source' must be a mapping")
    unknown_source = sorted(set(source) - _SOURCE_KEYS)
    if unknown_source:
        raise ValueError(f"Unknown source key(s) in {path}: {', '.join(unknown_source)}")
    if "owner" in source:
        owner = str(source["owner"])
        if not _OWNER_RE.fullmatch(owner):
            raise ValueError(f"{path}: source.owner must be a GitHub user or organisation name")
        cfg.source_owner = owner
    if "pull_requests" in source:
        if not isinstance(source["pull_requests"], bool):
            raise ValueError(f"{path}: source.pull_requests must be true or false")
        cfg.source_pull_requests = source["pull_requests"]
    return cfg
