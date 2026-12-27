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


_ACCOUNT_RE = re.compile(r"\d{12}")
_REGION_RE = re.compile(r"[a-z]{2}(-[a-z]+)+-\d+")
_NAME_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,63}")
_S3_DIR_RE = re.compile(r"s3://[a-z0-9.-]{3,63}/(?:[^\s?#]+/)?")
_TAG_RE = re.compile(r"[A-Za-z0-9 _.:/=+@-]{1,128}")
_ENV_KEYS = {"name", "account", "region", "production", "log_roots", "jar_root", "paired_fixture"}
_OWNER_RE = re.compile(r"[A-Za-z0-9](?:[A-Za-z0-9-]{0,38})")
_SOURCE_KEYS = {"owner", "pull_requests", "repo_template"}
_AI_PROVIDERS = ("anthropic", "copilot", "none")
_MODEL_RE = re.compile(r"[a-zA-Z0-9][a-zA-Z0-9._-]{0,99}")
_IMAGE_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9._/:@-]{0,254}")  # never starts with '-'
_TEMPLATE_RE = re.compile(r"[A-Za-z0-9._-]{0,60}\{name\}[A-Za-z0-9._-]{0,30}")


@dataclass(frozen=True)
class Fixture:
    """A job that may be replayed twice against pre-staged functional fixtures."""
    jar: str
    main_class: str


@dataclass(frozen=True)
class Environment:
    """One AWS account and region the tool knows extra things about."""
    name: str
    account: str
    region: str
    production: bool = False
    provisioned_log_roots: tuple[str, ...] = ()
    serverless_log_roots: tuple[str, ...] = ()
    jar_root: str | None = None
    paired_fixture: Fixture | None = None


@dataclass
class Config:
    thresholds: dict[str, float] = field(default_factory=lambda: dict(DEFAULT_THRESHOLDS))
    job_name_normalize: list[str] = field(default_factory=list)
    # GitHub owner that source reads and reviewed changes may use. Unset disables source features.
    source_owner: str | None = None
    # Opt-in: allow creating draft pull requests from a reviewed change. Off by default.
    source_pull_requests: bool = False
    # How a job name maps to its likely repository; only a suggestion the user can change.
    source_repo_template: str = "{name}"
    environments: list[Environment] = field(default_factory=list)
    # Where run evidence goes for AI features. Unset picks whichever SDK is installed.
    ai_provider: str | None = None
    ai_model: str | None = None
    # Image with Maven and the job's dependencies, used for offline verification builds.
    build_docker_image: str = "emrscope-build:local"
    # EMR resource tags naming the job and its deployed version.
    component_tag: str = "app_component"
    version_tag: str = "app_version"

    def environments_for(self, account: str, region: str) -> list[Environment]:
        return [e for e in self.environments if (e.account, e.region) == (account, region)]

    def regions_for(self, account: str) -> list[str]:
        return sorted({e.region for e in self.environments if e.account == account})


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
    if "repo_template" in source:
        if not _TEMPLATE_RE.fullmatch(str(source["repo_template"])):
            raise ValueError(f"{path}: source.repo_template must contain {{name}} and repository characters only")
        cfg.source_repo_template = str(source["repo_template"])
    ai = data.get("ai") or {}
    if not isinstance(ai, dict) or set(ai) - {"provider", "model"}:
        raise ValueError(f"{path}: 'ai' accepts only 'provider' and 'model'")
    if "provider" in ai:
        if ai["provider"] not in _AI_PROVIDERS:
            raise ValueError(f"{path}: ai.provider must be one of {', '.join(_AI_PROVIDERS)}")
        cfg.ai_provider = ai["provider"]
    if "model" in ai:
        if not _MODEL_RE.fullmatch(str(ai["model"])):
            raise ValueError(f"{path}: ai.model is not a valid model ID")
        cfg.ai_model = str(ai["model"])
    build = data.get("build") or {}
    if not isinstance(build, dict) or set(build) - {"docker_image"}:
        raise ValueError(f"{path}: 'build' accepts only 'docker_image'")
    if "docker_image" in build:
        if not _IMAGE_RE.fullmatch(str(build["docker_image"])):
            raise ValueError(f"{path}: build.docker_image is not a valid image reference")
        cfg.build_docker_image = str(build["docker_image"])
    tags = data.get("tags") or {}
    if not isinstance(tags, dict) or set(tags) - {"component", "version"}:
        raise ValueError(f"{path}: 'tags' accepts only 'component' and 'version'")
    for key, attr in (("component", "component_tag"), ("version", "version_tag")):
        if key in tags:
            if not _TAG_RE.fullmatch(str(tags[key])):
                raise ValueError(f"{path}: tags.{key} is not a valid tag key")
            setattr(cfg, attr, str(tags[key]))
    environments = data.get("environments") or []
    if not isinstance(environments, list):
        raise ValueError(f"{path}: 'environments' must be a list")
    cfg.environments = [_environment(path, i, item) for i, item in enumerate(environments)]
    names = [(e.account, e.region, e.name) for e in cfg.environments]
    if len(set(names)) != len(names):
        raise ValueError(f"{path}: environment names must be unique per account and region")
    return cfg


def _environment(path: Path, index: int, item: object) -> Environment:
    where = f"{path}: environments[{index}]"
    if not isinstance(item, dict):
        raise ValueError(f"{where} must be a mapping")
    unknown = sorted(set(item) - _ENV_KEYS)
    if unknown:
        raise ValueError(f"Unknown key(s) in {where}: {', '.join(unknown)}")
    for key, pattern in (("name", _NAME_RE), ("account", _ACCOUNT_RE), ("region", _REGION_RE)):
        # account must be quoted in YAML: an unquoted number loses leading zeros.
        if not isinstance(item.get(key), str) or not pattern.fullmatch(item[key]):
            raise ValueError(f"{where}.{key} is missing or invalid (quote the account number)")
    if not isinstance(item.get("production", False), bool):
        raise ValueError(f"{where}.production must be true or false")

    def s3_dir(value: object, label: str) -> str:
        if not isinstance(value, str) or not _S3_DIR_RE.fullmatch(value):
            raise ValueError(f"{where}.{label} must be an s3://bucket/prefix/ path ending in /")
        return value

    roots = item.get("log_roots") or {}
    if not isinstance(roots, dict) or set(roots) - {"provisioned", "serverless"}:
        raise ValueError(f"{where}.log_roots accepts only 'provisioned' and 'serverless'")
    parsed = {}
    for kind in ("provisioned", "serverless"):
        values = roots.get(kind) or []
        if not isinstance(values, list):
            raise ValueError(f"{where}.log_roots.{kind} must be a list")
        parsed[kind] = tuple(s3_dir(v, f"log_roots.{kind}") for v in values)
    fixture = item.get("paired_fixture")
    if fixture is not None:
        if (not isinstance(fixture, dict) or set(fixture) != {"jar", "main_class"}
                or not all(isinstance(v, str) and v for v in fixture.values())):
            raise ValueError(f"{where}.paired_fixture needs 'jar' and 'main_class'")
        fixture = Fixture(fixture["jar"], fixture["main_class"])
    return Environment(
        name=item["name"], account=item["account"], region=item["region"],
        production=item.get("production", False),
        provisioned_log_roots=parsed["provisioned"], serverless_log_roots=parsed["serverless"],
        jar_root=s3_dir(item["jar_root"], "jar_root") if "jar_root" in item else None,
        paired_fixture=fixture)
