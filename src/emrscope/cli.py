"""emrscope command-line interface (typer)."""
from __future__ import annotations

import os
import re
import threading
import time
import webbrowser
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import datetime, timezone
from enum import StrEnum
from importlib import resources
from pathlib import Path
from typing import Annotated, NoReturn

import typer
from botocore.exceptions import ClientError
from rich.console import Console
from rich.table import Table
from rich.text import Text

from emrscope.analyze import AnalysisResult
from emrscope.analyze import analyze as run_analysis
from emrscope.auth import AuthError, aws_errors, make_session
from emrscope.collect.base import collector_for
from emrscope.config import DEFAULT_THRESHOLDS, Config, emrscope_home, load_config
from emrscope.doctor import Check, run_doctor
from emrscope.model import (Platform, RunRef, RunSummary, newest_first, parse_run_ref,
                            parse_since)
from emrscope.redact import redact_text
from emrscope.report import render, to_json
from emrscope.units import fmt_bytes, fmt_duration

EXIT_ERROR, EXIT_AUTH, EXIT_NOT_FOUND = 1, 2, 3
_NOT_FOUND_CODES = {"ResourceNotFoundException", "InvalidRequestException"}
_MAX_MSG = 300
CONFIG_FILE = "emrscope.yaml"
UI_HOST = "127.0.0.1"

app = typer.Typer(
    help="Analyse AWS EMR Spark runs (EMR on EC2 and EMR Serverless) and report whether "
         "they are efficient. Authenticates with your AWS profile, e.g. an SSO profile.\n\n"
         "Exit codes: 0 ok; 1 error (bad run reference, bad --since, failed doctor check, "
         "anything unexpected); 2 AWS credentials expired, missing or denied (or a "
         "command-line usage error); 3 run not found.",
    no_args_is_help=True, add_completion=False, pretty_exceptions_enable=False)
runs_app = typer.Typer(help="Find EMR runs.", no_args_is_help=True)
config_app = typer.Typer(help="Manage the emrscope configuration file.", no_args_is_help=True)
app.add_typer(runs_app, name="runs")
app.add_typer(config_app, name="config")


class PlatformChoice(StrEnum):
    ALL = "all"
    PROVISIONED = "provisioned"
    SERVERLESS = "serverless"


def _blank_to_none(value: str | None) -> str | None:
    return value or None


# Credentials come only from the boto3 chain (profiles, SSO, env); never from CLI options.
ProfileOpt = Annotated[str | None, typer.Option(
    "--profile", "-p", envvar="AWS_PROFILE", callback=_blank_to_none,
    help="AWS named profile, e.g. an SSO profile.")]
RegionOpt = Annotated[str | None, typer.Option(
    "--region", "-r", callback=_blank_to_none, help="AWS region (default: the profile's).")]
PlatformOpt = Annotated[PlatformChoice, typer.Option(
    "--platform", help="Which EMR platform to search.")]
SinceOpt = Annotated[str, typer.Option(
    "--since", help="How far back to look: Nd (days) or Nh (hours).")]
NameOpt = Annotated[str | None, typer.Option(
    "--name", "-n", help="Only runs whose name matches this regular expression.")]


# ---- helpers ---------------------------------------------------------------
def _out() -> Console:
    return Console()


def _err() -> Console:
    return Console(stderr=True)


def _die(msg: str, code: int = EXIT_ERROR) -> NoReturn:
    typer.echo(f"Error: {msg}", err=True)
    raise typer.Exit(code)


def _one_line(e: BaseException) -> str:
    first = (str(e).strip().splitlines() or [""])[0]
    msg = f"{type(e).__name__}: {first}" if first else type(e).__name__
    return redact_text(msg)[:_MAX_MSG]


def _code(e: ClientError) -> str:
    return e.response.get("Error", {}).get("Code", "")


@contextmanager
def _handled(profile: str | None) -> Iterator[None]:
    """Map failures to exit codes: AuthError 2, run not found 3, anything else 1."""
    try:
        with aws_errors(profile):
            yield
    except typer.Exit:
        raise
    except AuthError as e:
        _die(str(e), EXIT_AUTH)
    except Exception as e:
        if isinstance(e, ClientError) and _code(e) in _NOT_FOUND_CODES:
            detail = e.response.get("Error", {}).get("Message") or _code(e)
            _die(f"Run not found: {redact_text(detail)[:_MAX_MSG]}. "
                 "Check the run reference, --profile and --region.", EXIT_NOT_FOUND)
        if os.environ.get("EMRSCOPE_DEBUG") == "1":
            raise
        _die(_one_line(e))


def _parse_ref(s: str) -> RunRef:
    try:
        return parse_run_ref(s)
    except ValueError as e:
        _die(str(e))


def _since(s: str) -> datetime:
    try:
        return parse_since(s)
    except ValueError:
        _die(f"Invalid --since {s!r}: use Nd or Nh, for example 7d or 12h.")


def _check_regex(name: str | None) -> None:
    if name is None:
        return
    try:
        re.compile(name)
    except re.error as e:
        _die(f"Invalid --name regular expression {name!r}: {e}")


def _platforms(choice: PlatformChoice) -> list[Platform]:
    return list(Platform) if choice == PlatformChoice.ALL else [Platform(choice.value)]


def _list_runs(session, platforms: list[Platform], since: datetime,
               name: str | None) -> list[RunSummary]:
    with _err().status("Listing runs"):
        runs = [r for p in platforms
                for r in collector_for(p, session).list_runs(since, name)]
    return sorted(runs, key=newest_first)


def _fmt_start(dt: datetime | None) -> str:
    return "-" if dt is None else dt.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")


def _fmt_run_duration(r: RunSummary) -> str:
    if r.started_at is None or r.ended_at is None:
        return "-"
    return fmt_duration(int((r.ended_at - r.started_at).total_seconds() * 1000))


_NAME_MIN = 20
_REF_MIN = 12


def _runs_layout(runs: list[RunSummary], width: int | None) -> dict:
    """Column settings so the runs table fits `width` columns.

    Rich would shrink Name to nothing to keep the long, unbreakable refs whole, and
    re-applies a Name min_width only after shrinking, overflowing the terminal. So when
    the natural layout is too wide, Ref folds, Name keeps at least 20 columns (or its
    longest value, if shorter) and, if still needed, Start wraps onto two lines.
    """
    cell = 2  # padding per column
    name_n = max([len(r.name) for r in runs] + [len("Name")])
    out = {"ref": None, "name": None, "name_min": min(_NAME_MIN, name_n), "wrap_start": False}
    if width is None or not runs:
        return out
    ref_n = max(len(str(r.ref)) for r in runs)
    state_n = max([len(r.state) for r in runs] + [len("State")])
    dur_n = max([len(_fmt_run_duration(r)) for r in runs] + [len("Duration")])
    fixed = 6 + 5 * cell + state_n + dur_n  # borders, padding, the no-wrap columns
    if fixed + ref_n + name_n + 20 <= width:
        return out
    name_min = out["name_min"]
    wrap = fixed + min(ref_n, _REF_MIN) + name_min + 20 > width
    budget = width - fixed - (10 if wrap else 20)
    name_w = max(min(name_n, budget - _REF_MIN, max(name_min, budget // 2)), name_min)
    return {**out, "ref": max(budget - name_w, _REF_MIN), "name": name_w, "wrap_start": wrap}


def _runs_table(runs: list[RunSummary], width: int | None = None) -> Table:
    lay = _runs_layout(runs, width)
    table = Table(title="EMR runs (newest first)")
    table.add_column("Ref", overflow="fold", width=lay["ref"])
    table.add_column("Name", overflow="fold", min_width=lay["name_min"], width=lay["name"])
    table.add_column("State", no_wrap=True)
    table.add_column("Start", no_wrap=not lay["wrap_start"],
                     max_width=10 if lay["wrap_start"] else None)
    table.add_column("Duration", no_wrap=True, justify="right")
    for r in runs:
        table.add_row(Text(str(r.ref)), Text(r.name), Text(r.state),
                      _fmt_start(r.started_at), _fmt_run_duration(r))
    return table


def _checks_table(ref: RunRef, checks: list[Check]) -> Table:
    table = Table(title=Text(f"Log readiness for {ref}"))
    table.add_column("Check", no_wrap=True)
    table.add_column("Status", no_wrap=True)
    table.add_column("Detail", overflow="fold")
    table.add_column("Fix", overflow="fold")
    for c in checks:
        status = Text("PASS", style="green") if c.ok else Text("FAIL", style="bold red")
        table.add_row(Text(c.name), status, Text(c.message), Text(c.fix or ""))
    return table


def _run_analysis(ref: RunRef, collector, cfg: Config, refresh: bool) -> AnalysisResult:
    with _err().status(Text(f"Analysing {ref}")) as status:
        return run_analysis(ref, collector, cfg, emrscope_home() / "cache" / ref.key,
                            refresh=refresh, progress=lambda m: status.update(Text(m)))


def _check_target(ref: str | None, latest: bool, name: str | None,
                  platform: PlatformChoice) -> None:
    if latest and ref:
        _die("Give either a run reference or --latest, not both.")
    if not latest and not ref:
        _die("Give a run reference, or use --latest --name REGEX.")
    if latest and not name:
        _die("--latest requires --name REGEX.")
    if not latest and (name or platform != PlatformChoice.ALL):
        _die("--name and --platform only apply with --latest.")


# ---- commands --------------------------------------------------------------
@runs_app.command("list")
def runs_list(platform: PlatformOpt = PlatformChoice.ALL, since: SinceOpt = "7d",
              name: NameOpt = None, profile: ProfileOpt = None,
              region: RegionOpt = None) -> None:
    """List recent runs, newest first."""
    with _handled(profile):
        since_dt = _since(since)
        _check_regex(name)
        runs = _list_runs(make_session(profile, region), _platforms(platform), since_dt, name)
    if not runs:
        typer.echo(f"No runs found in the last {since}.")
        return
    console = _out()
    console.print(_runs_table(runs, console.width))


@app.command("analyze")
def analyze_cmd(
    ref: Annotated[str | None, typer.Argument(
        help="Run reference: <cluster-id>/<step-id>, <cluster-id>/<application_id> or "
             "<serverless-app-id>/<job-run-id>.", metavar="REF", show_default=False)] = None,
    latest: Annotated[bool, typer.Option(
        "--latest", help="Analyse the newest run whose name matches --name.")] = False,
    name: NameOpt = None, platform: PlatformOpt = PlatformChoice.ALL,
    since: SinceOpt = "7d",
    json_out: Annotated[bool, typer.Option(
        "--json", help="Print the result as JSON on stdout.")] = False,
    refresh: Annotated[bool, typer.Option(
        "--refresh", help="Download the event log again instead of using the cache.")] = False,
    profile: ProfileOpt = None, region: RegionOpt = None,
) -> None:
    """Analyse one run (REF), or the newest matching run (--latest --name REGEX)."""
    with _handled(profile):
        _check_target(ref, latest, name, platform)
        run_ref = None if latest else _parse_ref(ref)
        since_dt = _since(since) if latest else None
        _check_regex(name)
        cfg = load_config()
        session = make_session(profile, region)
        if run_ref is None:
            runs = _list_runs(session, _platforms(platform), since_dt, name)
            if not runs:
                _die(f"No run matching --name {name!r} in the last {since}.", EXIT_NOT_FOUND)
            run_ref = runs[0].ref
        result = _run_analysis(run_ref, collector_for(run_ref.platform, session), cfg, refresh)
    if json_out:
        typer.echo(to_json(result))
    else:
        render(result, _out())


@app.command()
def doctor(ref: Annotated[str, typer.Argument(
               help="Run reference, as for analyze.", metavar="REF")],
           profile: ProfileOpt = None, region: RegionOpt = None) -> None:
    """Check a run's logging settings for deep analysis. Exits 1 if any check fails."""
    with _handled(profile):
        run_ref = _parse_ref(ref)
        session = make_session(profile, region)
        with _err().status(Text(f"Describing {run_ref}")):
            run = collector_for(run_ref.platform, session).describe(run_ref)
        checks = run_doctor(run)
    _out().print(_checks_table(run_ref, checks))
    if not all(c.ok for c in checks):
        raise typer.Exit(EXIT_ERROR)


_IAM_HELP = (
    "Print the IAM policy emrscope needs. Every action only reads, except "
    "elasticmapreduce:CreatePersistentAppUI: it is the only action that creates anything, "
    "and emrscope uses it only for the persistent-UI log fallback (reading the event log "
    "of an EMR on EC2 run whose logs are not on S3, within about 30 days of the cluster's "
    "termination). Writing event logs to S3 is still recommended.")


@app.command("iam-policy", help=_IAM_HELP)
def iam_policy() -> None:
    with _handled(None):
        policy = resources.files("emrscope").joinpath("data", "iam-policy.json").read_text()
    typer.echo(policy, nl=not policy.endswith("\n"))


_THRESHOLD_HELP = {
    "mem_util_low": "Peak executor heap / executor memory below this: memory over-provisioned",
    "mem_util_high": "Peak executor heap / executor memory above this: memory pressure",
    "cpu_eff_low": "Task CPU time / task run time below this: low CPU efficiency",
    "slot_util_low": "Busy / available executor core-time below this: idle slots",
    "gc_ratio_high": "GC time / task run time above this: high GC",
    "static_executors_max": "Under-parallelised if static allocation has at most this "
                            "many executors...",
    "queued_task_factor": "...and its largest stage has more than this many tasks per slot",
    "skew_ratio": "Max / median task metric above this: skew",
    "skew_min_ms": "Skew is reported only if the slowest task ran at least this long (ms)",
    "skew_min_tasks": "Skew is reported only for stages with at least this many tasks",
    "shuffle_skew_min_bytes": "Shuffle-read skew needs a max task read of at least this (bytes)",
    "partition_bytes_high": "Median partition size above this is oversized (bytes)",
    "partition_bytes_low": "Median shuffle partition size below this is too small (bytes)",
    "tiny_task_ms": "Tasks shorter than this are tiny (ms)",
    "tiny_task_min_tasks": "Tiny-task finding needs a stage with at least this many tasks",
    "small_file_bytes": "Median output file per task below this is a small file (bytes)",
    "small_file_min_tasks": "Small-file finding needs a stage with at least this many tasks",
    "executor_cores_max": "spark.executor.cores above this is flagged",
    "overhead_min_fraction": "Memory overhead below this fraction of executor memory is flagged",
    "driver_idle_fraction": "Fraction of the run with no tasks running above this: idle driver",
    "executor_startup_delay_ms": "First executor later than this after app start (ms)",
    "result_size_high_bytes": "Task results sent to the driver above this (bytes)",
    "min_app_duration_ms": "Apps shorter than this skip the timeline rules (ms)",
}


def _config_template() -> str:
    lines = ["# emrscope configuration. Values below are the defaults.",
             "# emrscope reads ./emrscope.yaml, else $EMRSCOPE_HOME/config.yaml "
             "(default ~/.emrscope/config.yaml).", "", "thresholds:"]
    for key, value in DEFAULT_THRESHOLDS.items():
        note = _THRESHOLD_HELP[key]
        if "_bytes" in key:
            note += f"; default {fmt_bytes(int(value))}"
        elif "_ms" in key:
            note += f"; default {fmt_duration(int(value))}"
        lines += [f"  # {note}", f"  {key}: {value!r}"]
    lines += ["", "# Regular expressions removed from job names before runs are compared,",
              "# for example a date suffix: ['_[0-9]{8}$']", "job_name_normalize: []", ""]
    lines += [
        "# Everything below is optional. Uncomment and edit what you need.",
        "# source:                      # GitHub access through the `gh` CLI",
        "#   owner: your-org-or-user",
        "#   pull_requests: false",
        "#   repo_template: '{name}'    # job name -> suggested repository",
        "# ai:",
        "#   provider: anthropic        # anthropic, copilot or none",
        "# build:",
        "#   docker_image: emrscope-build:local",
        "# tags:                        # EMR resource tag keys",
        "#   component: app_component",
        "#   version: app_version",
        "# environments:",
        "#   - name: prod",
        "#     account: '123456789012'  # quoted",
        "#     region: us-east-1",
        "#     production: true",
        "#     log_roots:",
        "#       provisioned: ['s3://my-logs/emr/']",
        "#       serverless: ['s3://my-logs/serverless/']",
        "",
    ]
    return "\n".join(lines)


@config_app.command("init")
def config_init(force: Annotated[bool, typer.Option(
        "--force", help="Overwrite an existing emrscope.yaml.")] = False) -> None:
    """Write ./emrscope.yaml with every default threshold, commented."""
    path = Path(CONFIG_FILE)
    if path.exists() and not force:
        _die(f"{CONFIG_FILE} already exists; use --force to overwrite it.")
    with _handled(None):
        path.write_text(_config_template())
    typer.echo(f"Wrote {CONFIG_FILE}")


def _server_config(port: int):
    """uvicorn config for the dashboard, bound to the loopback interface only."""
    import uvicorn

    from emrscope.api.app import create_app

    return uvicorn.Config(create_app(), host=UI_HOST, port=port, log_level="warning")


def _open_when_ready(server, url: str) -> None:
    while not server.started and not server.should_exit:
        time.sleep(0.1)
    if server.started:
        webbrowser.open(url)


@app.command()
def ui(port: Annotated[int, typer.Option(
           "--port", min=1, max=65535, help="Port on 127.0.0.1 to serve the dashboard on.")
       ] = 8765,
       no_browser: Annotated[bool, typer.Option(
           "--no-browser", help="Do not open the dashboard in a browser.")] = False) -> None:
    """Serve the local dashboard on 127.0.0.1 (browse runs, analyse, view reports)."""
    import uvicorn

    server = uvicorn.Server(_server_config(port))
    url = f"http://{UI_HOST}:{port}/"
    typer.echo(f"emrscope dashboard at {url} (Ctrl+C to stop)")
    if not no_browser:
        threading.Thread(target=_open_when_ready, args=(server, url), daemon=True).start()
    server.run()
