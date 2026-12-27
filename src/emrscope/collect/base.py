from __future__ import annotations

import threading
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import TYPE_CHECKING, Protocol

from emrscope.model import Platform, Run, RunRef, RunSummary

if TYPE_CHECKING:
    import boto3


@dataclass
class StepCursor:
    name: str
    marker: str | None
    pending: list[RunSummary]
    oldest: datetime | None


@dataclass
class RunWindow:
    """Page by creation time. A run may start later, up to the original snapshot.

    Collectors replace their state only after a successful listing. Never retain clients.
    """
    before: datetime
    applications: list[tuple[str, str | None]] | None = None
    steps: dict[str, StepCursor] | None = None
    snapshot_at: datetime | None = None

    def __post_init__(self):
        if self.snapshot_at is None:
            self.snapshot_at = self.before


class Collector(Protocol):
    def list_runs(self, since: datetime, name_regex: str | None, *,
                  window: RunWindow | None = None) -> list[RunSummary]: ...

    def describe(self, ref: RunRef) -> Run: ...

    def download_event_log(self, run: Run, dest: Path, *,
                           progress: Callable[[str], None] | None = None,
                           cancel: threading.Event | None = None) -> Path | None:
        """Download into dest (resumable: files of the listed size are kept). progress
        gets "Downloading ..." messages; cancel is checked between files and chunks."""

    def download_driver_logs(self, run: Run, dest: Path) -> list[Path]: ...

    def metrics(self, run: Run) -> dict[str, list[float]]: ...


def collector_for(platform: Platform, session: "boto3.Session") -> Collector:
    if platform == Platform.SERVERLESS:
        from emrscope.collect.serverless import ServerlessCollector

        return ServerlessCollector(session)
    from emrscope.collect.provisioned import ProvisionedCollector

    return ProvisionedCollector(session)
