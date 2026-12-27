from __future__ import annotations

import re
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from enum import StrEnum
from typing import Any, Literal


class Platform(StrEnum):
    PROVISIONED = "provisioned"
    SERVERLESS = "serverless"


@dataclass(frozen=True)
class RunRef:
    platform: Platform
    container_id: str
    run_id: str | None

    @property
    def key(self) -> str:
        return str(self).replace("/", "__")

    def __str__(self) -> str:
        return self.container_id if self.run_id is None else f"{self.container_id}/{self.run_id}"


def _unrecognised(s: str) -> ValueError:
    return ValueError(
        f"Unrecognised run reference {s!r}; expected <cluster-id>/<step-id>, "
        "<cluster-id>/<application_id> or <serverless-app-id>/<job-run-id>"
    )


def parse_run_ref(s: str) -> RunRef:
    s = s.strip()
    parts = s.split("/")
    if len(parts) == 1:
        if s.startswith("j-") and len(s) > 2:
            return RunRef(Platform.PROVISIONED, s, None)
        raise _unrecognised(s)
    if len(parts) != 2 or not all(parts):
        raise _unrecognised(s)
    a, b = parts
    if a.startswith("j-"):
        if b.startswith("s-") or b.startswith("application_"):
            return RunRef(Platform.PROVISIONED, a, b)
        raise _unrecognised(s)
    if b.startswith("j-"):
        raise _unrecognised(s)
    return RunRef(Platform.SERVERLESS, a, b)


_SINCE_RE = re.compile(r"^(\d+)([dh])$")


def parse_since(s: str, *, now: datetime | None = None) -> datetime:
    """Parse a look-back window, Nd (days) or Nh (hours), into a UTC cut-off time."""
    invalid = ValueError(f"Invalid since value {s!r}: use Nd or Nh, for example 7d or 12h.")
    m = _SINCE_RE.match(s.strip())
    if not m:
        raise invalid
    try:
        n, unit = int(m.group(1)), m.group(2)
        if n == 0:
            raise invalid
        delta = timedelta(days=n) if unit == "d" else timedelta(hours=n)
        return (now or datetime.now(timezone.utc)) - delta
    except (OverflowError, ValueError):  # too many digits, or a window before year 1
        raise invalid from None


@dataclass
class RunSummary:
    ref: RunRef
    name: str
    state: str
    started_at: datetime | None = None
    ended_at: datetime | None = None
    application_name: str | None = None
    cluster_name: str | None = None


def newest_first(r: RunSummary) -> tuple:
    """Sort key: newest start first; runs without a start time last, ordered by ref."""
    if r.started_at is None:
        return (1, 0.0, str(r.ref))
    return (0, -r.started_at.timestamp(), str(r.ref))


@dataclass
class EventLogSource:
    kind: Literal["s3", "persistent_ui"]
    uris: list[str] = field(default_factory=list)
    app_id: str | None = None


@dataclass
class Run:
    ref: RunRef
    name: str
    state: str
    state_reason: str | None = None
    started_at: datetime | None = None
    ended_at: datetime | None = None
    release_label: str | None = None
    declared_conf: dict[str, str] = field(default_factory=dict)
    tags: dict[str, str] = field(default_factory=dict)
    details: dict[str, Any] = field(default_factory=dict)
    log_uri: str | None = None
    event_log: EventLogSource | None = None
    driver_log_uris: list[str] = field(default_factory=list)
    yarn_app_id: str | None = None

    def job_identity(self, normalize: list[str], component_tag: str = "app_component") -> str:
        ident = self.tags.get(component_tag) or self.name
        for pat in normalize:
            ident = re.sub(pat, "", ident)
        return ident
