from __future__ import annotations

from datetime import datetime
from pathlib import Path
from typing import TYPE_CHECKING, Protocol

from emrscope.model import Platform, Run, RunRef, RunSummary

if TYPE_CHECKING:
    import boto3


class Collector(Protocol):
    def list_runs(self, since: datetime, name_regex: str | None) -> list[RunSummary]: ...

    def describe(self, ref: RunRef) -> Run: ...

    def download_event_log(self, run: Run, dest: Path) -> Path | None: ...

    def download_driver_logs(self, run: Run, dest: Path) -> list[Path]: ...

    def metrics(self, run: Run) -> dict[str, list[float]]: ...


def collector_for(platform: Platform, session: "boto3.Session") -> Collector:
    if platform == Platform.SERVERLESS:
        from emrscope.collect.serverless import ServerlessCollector

        return ServerlessCollector(session)
    from emrscope.collect.provisioned import ProvisionedCollector

    return ProvisionedCollector(session)
