import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest
from botocore.exceptions import ClientError
from typer.testing import CliRunner

import emrscope.cli as cli
from emrscope.config import DEFAULT_THRESHOLDS, load_config
from emrscope.model import Platform, Run, RunRef, RunSummary

runner = CliRunner()
T0 = datetime(2026, 12, 15, 10, 0, tzinfo=timezone.utc)
PREF = RunRef(Platform.PROVISIONED, "j-ABC", "s-XYZ")
SREF = RunRef(Platform.SERVERLESS, "00app", "00run")


def client_error(code, op="DescribeCluster"):
    return ClientError({"Error": {"Code": code, "Message": f"{code} happened"}}, op)


class Fake:
    def __init__(self, platform, runs=(), fail=None):
        self.platform, self.runs, self.fail = platform, list(runs), fail
        self.described, self.listed = [], []

    def list_runs(self, since, name_regex):
        self.listed.append((since, name_regex))
        return list(self.runs)

    def describe(self, ref):
        self.described.append(ref)
        if self.fail is not None:
            raise self.fail
        return Run(ref=ref, name="producer", state="COMPLETED", log_uri=None,
                   started_at=T0, ended_at=T0 + timedelta(minutes=5))

    def download_event_log(self, run, dest, **kw):
        return None

    def download_driver_logs(self, run, dest):
        return []

    def metrics(self, run):
        return {}


@pytest.fixture(autouse=True)
def home(tmp_path, monkeypatch):
    monkeypatch.setenv("EMRSCOPE_HOME", str(tmp_path / "home"))
    monkeypatch.delenv("AWS_PROFILE", raising=False)
    monkeypatch.delenv("EMRSCOPE_DEBUG", raising=False)
    monkeypatch.chdir(tmp_path)
    return tmp_path / "home"


@pytest.fixture
def fakes(monkeypatch):
    """Install one fake collector per platform; returns {platform: Fake} and session log."""
    state = {Platform.PROVISIONED: Fake(Platform.PROVISIONED),
             Platform.SERVERLESS: Fake(Platform.SERVERLESS), "sessions": []}

    def make_session(profile, region):
        state["sessions"].append((profile, region))
        return object()

    monkeypatch.setattr(cli, "make_session", make_session)
    monkeypatch.setattr(cli, "collector_for", lambda platform, session: state[platform])
    return state


def test_analyze_auth_expired_exit_2(fakes):
    fakes[Platform.PROVISIONED].fail = client_error("ExpiredToken")
    result = runner.invoke(cli.app, ["analyze", "j-ABC/s-XYZ", "--profile", "app"])
    assert result.exit_code == 2
    assert "aws sso login --profile app" in result.stdout + result.stderr
    assert "aws sso login --profile app" in result.stderr
    assert "aws sso login" not in result.stdout
    assert "Traceback" not in result.output


def test_analyze_json_output(fakes, home):
    result = runner.invoke(cli.app, ["analyze", "j-ABC/s-XYZ", "--json"])
    assert result.exit_code == 0, result.output
    data = json.loads(result.stdout)
    assert data["run"]["ref"]["container_id"] == "j-ABC"
    assert data["run"]["ref"]["run_id"] == "s-XYZ"
    assert data["deep"] is False
    assert (home / "cache" / PREF.key).is_dir()
    assert fakes["sessions"] == [(None, None)]


def test_analyze_json_stdout_is_pure_with_terminal_spinner(fakes, monkeypatch):
    monkeypatch.setenv("TTY_COMPATIBLE", "1")
    monkeypatch.setenv("FORCE_COLOR", "1")
    result = runner.invoke(cli.app, ["analyze", "00app/00run", "--json"])
    assert result.exit_code == 0, result.output
    json.loads(result.stdout)  # nothing but the JSON document
    assert "Describing" not in result.stdout
    assert "Running rules" in result.stderr  # progress drives the stderr spinner
    assert fakes[Platform.SERVERLESS].described == [SREF]


def test_analyze_renders_report(fakes):
    result = runner.invoke(cli.app, ["analyze", "j-ABC/s-XYZ"])
    assert result.exit_code == 0, result.output
    assert "j-ABC/s-XYZ" in result.stdout


def test_runs_list_table(fakes):
    fakes[Platform.PROVISIONED].runs = [
        RunSummary(PREF, "old-step", "COMPLETED", T0, T0 + timedelta(minutes=2)),
        RunSummary(RunRef(Platform.PROVISIONED, "j-ABC", "s-NOSTART"), "pending", "PENDING"),
    ]
    fakes[Platform.SERVERLESS].runs = [
        RunSummary(SREF, "new-job", "RUNNING", T0 + timedelta(hours=1)),
    ]
    result = runner.invoke(cli.app, ["runs", "list", "--since", "2d", "--name", "job|step"])
    assert result.exit_code == 0, result.output
    out = result.stdout
    for text in ("00app/00run", "j-ABC/s-XYZ", "j-ABC/s-NOSTART", "old-step", "2m 0s",
                 "2026-12-15 10:00"):
        assert text in out
    assert out.index("00app/00run") < out.index("j-ABC/s-XYZ") < out.index("j-ABC/s-NOSTART")
    since, regex = fakes[Platform.SERVERLESS].listed[0]
    assert regex == "job|step"
    assert timedelta(days=2) - timedelta(minutes=1) < datetime.now(timezone.utc) - since \
        < timedelta(days=2) + timedelta(minutes=1)


def test_runs_list_single_platform(fakes):
    result = runner.invoke(cli.app, ["runs", "list", "--platform", "serverless"])
    assert result.exit_code == 0, result.output
    assert fakes[Platform.SERVERLESS].listed and not fakes[Platform.PROVISIONED].listed


def test_bad_since_exit_1(fakes):
    result = runner.invoke(cli.app, ["runs", "list", "--since", "7w"])
    assert result.exit_code == 1
    assert "--since" in result.stderr
    assert fakes["sessions"] == []


@pytest.mark.parametrize("since", ["1000000d", "99999999999999999999h"])
def test_overflowing_since_exit_1(fakes, since):
    result = runner.invoke(cli.app, ["runs", "list", "--since", since])
    assert result.exit_code == 1
    assert f"Invalid --since '{since}'" in result.stderr
    assert "Traceback" not in result.output
    assert fakes["sessions"] == []


def test_access_denied_exit_2(fakes):
    fakes[Platform.PROVISIONED].fail = client_error("AccessDenied")
    result = runner.invoke(cli.app, ["analyze", "j-ABC/s-XYZ", "--profile", "app"])
    assert result.exit_code == 2
    assert "emrscope iam-policy" in result.stderr


def test_latest_picks_newest(fakes):
    fakes[Platform.PROVISIONED].runs = [
        RunSummary(PREF, "prod-a", "COMPLETED", T0),
        RunSummary(RunRef(Platform.PROVISIONED, "j-ABC", "s-NONE"), "prod-b", "PENDING"),
    ]
    fakes[Platform.SERVERLESS].runs = [RunSummary(SREF, "prod-c", "SUCCESS", T0 + timedelta(1))]
    result = runner.invoke(cli.app, ["analyze", "--latest", "--name", "prod", "--json"])
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout)["run"]["ref"]["container_id"] == "00app"
    assert fakes[Platform.SERVERLESS].described == [SREF]
    assert fakes[Platform.PROVISIONED].described == []
    assert fakes[Platform.PROVISIONED].listed[0][1] == "prod"


def test_latest_respects_platform(fakes):
    fakes[Platform.PROVISIONED].runs = [RunSummary(PREF, "prod-a", "COMPLETED", T0)]
    fakes[Platform.SERVERLESS].runs = [RunSummary(SREF, "prod-c", "SUCCESS", T0 + timedelta(1))]
    result = runner.invoke(cli.app, ["analyze", "--latest", "--name", "prod",
                                     "--platform", "provisioned", "--json"])
    assert result.exit_code == 0, result.output
    assert fakes[Platform.PROVISIONED].described == [PREF]
    assert fakes[Platform.SERVERLESS].listed == []


def test_latest_requires_name(fakes):
    result = runner.invoke(cli.app, ["analyze", "--latest"])
    assert result.exit_code == 1
    assert "--name" in result.stderr


def test_latest_no_match_exit_3(fakes):
    result = runner.invoke(cli.app, ["analyze", "--latest", "--name", "nothing"])
    assert result.exit_code == 3
    assert "No run" in result.stderr


def test_run_not_found_exit_3(fakes):
    fakes[Platform.SERVERLESS].fail = client_error("ResourceNotFoundException", "GetJobRun")
    result = runner.invoke(cli.app, ["analyze", "00app/00run"])
    assert result.exit_code == 3
    assert "not found" in result.stderr.lower()
    assert "Traceback" not in result.output


def test_invalid_request_exit_3(fakes):
    fakes[Platform.PROVISIONED].fail = client_error("InvalidRequestException")
    result = runner.invoke(cli.app, ["doctor", "j-ABC/s-XYZ"])
    assert result.exit_code == 3


def test_unexpected_error_exit_1_no_traceback(fakes):
    fakes[Platform.PROVISIONED].fail = RuntimeError("boom\nsecond line")
    result = runner.invoke(cli.app, ["analyze", "j-ABC/s-XYZ"])
    assert result.exit_code == 1
    assert "boom" in result.stderr
    assert "second line" not in result.stderr
    assert "Traceback" not in result.output


def test_unexpected_error_debug_reraises(fakes, monkeypatch):
    monkeypatch.setenv("EMRSCOPE_DEBUG", "1")
    fakes[Platform.PROVISIONED].fail = RuntimeError("boom")
    result = runner.invoke(cli.app, ["analyze", "j-ABC/s-XYZ"])
    assert result.exit_code == 1
    assert isinstance(result.exception, RuntimeError)


def test_profile_from_env(fakes, monkeypatch):
    monkeypatch.setenv("AWS_PROFILE", "envprof")
    result = runner.invoke(cli.app, ["runs", "list", "-r", "eu-west-1"])
    assert result.exit_code == 0, result.output
    assert fakes["sessions"] == [("envprof", "eu-west-1")]


def test_doctor_failing_checks_exit_1(fakes):
    result = runner.invoke(cli.app, ["doctor", "j-ABC/s-XYZ", "-p", "app"])
    assert result.exit_code == 1
    assert "LogUri set" in result.stdout
    assert "FAIL" in result.stdout
    assert fakes["sessions"] == [("app", None)]


def test_iam_policy_valid_json():
    result = runner.invoke(cli.app, ["iam-policy"])
    assert result.exit_code == 0
    policy = json.loads(result.stdout)
    assert policy["Version"] == "2012-10-17"
    actions = set()
    for st in policy["Statement"]:
        assert st["Effect"] == "Allow"
        assert st["Resource"] == "*"
        actions.update(st["Action"])
    assert actions == {
        "elasticmapreduce:Describe*", "elasticmapreduce:List*",
        "elasticmapreduce:CreatePersistentAppUI", "elasticmapreduce:DescribePersistentAppUI",
        "elasticmapreduce:GetPersistentAppUIPresignedURL",
        "elasticmapreduce:GetManagedScalingPolicy",
        "emr-serverless:Get*", "emr-serverless:List*", "s3:GetObject", "s3:ListBucket",
        "cloudwatch:GetMetricData", "pricing:GetProducts", "sts:GetCallerIdentity",
    }


def test_iam_policy_help_mentions_only_create_action():
    result = runner.invoke(cli.app, ["iam-policy", "--help"])
    assert result.exit_code == 0
    assert "CreatePersistentAppUI" in result.stdout


def test_config_init_no_overwrite(tmp_path):
    target = tmp_path / "emrscope.yaml"
    assert runner.invoke(cli.app, ["config", "init"]).exit_code == 0
    target.write_text("mine\n")
    result = runner.invoke(cli.app, ["config", "init"])
    assert result.exit_code == 1
    assert "--force" in result.stderr
    assert target.read_text() == "mine\n"
    assert runner.invoke(cli.app, ["config", "init", "--force"]).exit_code == 0
    assert target.read_text() != "mine\n"


def test_config_init_round_trip(tmp_path):
    assert runner.invoke(cli.app, ["config", "init"]).exit_code == 0
    text = (tmp_path / "emrscope.yaml").read_text()
    cfg = load_config(Path("emrscope.yaml"))
    assert cfg.thresholds == DEFAULT_THRESHOLDS
    assert cfg.job_name_normalize == []
    assert "job_name_normalize: []" in text
    lines = text.splitlines()
    for key in DEFAULT_THRESHOLDS:  # every threshold has a comment line right above it
        i = next(n for n, line in enumerate(lines) if line.strip().startswith(f"{key}:"))
        assert lines[i - 1].strip().startswith("#")


def test_bad_ref_message(fakes):
    result = runner.invoke(cli.app, ["analyze", "nonsense"])
    assert result.exit_code == 1
    assert "Unrecognised run reference 'nonsense'" in result.stderr
    assert "Traceback" not in result.output
    assert fakes["sessions"] == []


def test_help_mentions_exit_codes():
    result = runner.invoke(cli.app, ["--help"])
    assert result.exit_code == 0
    assert "Exit codes" in result.stdout


# ---- final-review fixes --------------------------------------------------------
def test_expired_token_mid_download_exits_2_not_a_reduced_report(monkeypatch, home):
    # A GET that fails with ExpiredToken (HTTP 400) must end the run with exit 2.
    from emrscope.collect.serverless import ServerlessCollector
    from tests.helpers.fakeaws import FakeClient, FakeS3

    fix = Path(__file__).parent / "fixtures" / "aws"
    emr = FakeClient({"get_job_run": json.loads((fix / "serverless_get_job_run.json").read_text()),
                      "get_application": json.loads(
                          (fix / "serverless_get_application.json").read_text())})
    key = ("emr-serverless/logs/Producer/applications/APP/jobs/RUN/sparklogs/"
           "eventlog_v2_RUN/events_1_RUN")
    err = ClientError({"Error": {"Code": "ExpiredToken", "Message": "expired"},
                       "ResponseMetadata": {"HTTPStatusCode": 400}}, "GetObject")
    s3 = FakeS3({key: b"{}"}, errors={key: err})

    class Session:
        profile_name = "app"

    monkeypatch.setattr(cli, "make_session", lambda profile, region: Session())
    monkeypatch.setattr(cli, "collector_for", lambda platform, session: ServerlessCollector(
        session, clients={"emr-serverless": emr, "s3": s3}))
    result = runner.invoke(cli.app, ["analyze", "APP/RUN", "--profile", "app"])
    assert result.exit_code == 2, result.output
    assert "aws sso login --profile app" in result.stderr


def test_runs_list_name_column_is_readable_at_80_columns(fakes, monkeypatch):
    monkeypatch.setenv("COLUMNS", "80")
    fakes[Platform.PROVISIONED].runs = [RunSummary(
        RunRef(Platform.PROVISIONED, "j-04103421TRFNA1HWDLRD", "s-09482031N6WYY3HZK3DA"),
        "ClassifierBatch-nightly", "COMPLETED", T0, T0 + timedelta(minutes=9))]
    fakes[Platform.SERVERLESS].runs = [RunSummary(
        RunRef(Platform.SERVERLESS, "00g1vdnu4chb0n15", "00gabfevkh3akg17"),
        "native-multiday-parity", "SUCCESS", T0, T0 + timedelta(minutes=20))]
    result = runner.invoke(cli.app, ["runs", "list"])
    assert result.exit_code == 0, result.output
    lines = result.stdout.splitlines()
    assert max(len(line) for line in lines) <= 80
    assert "ClassifierBatch-ni" in result.stdout and "native-multiday-pari" in result.stdout
    assert "Duration" in result.stdout and "9m 0s" in result.stdout


def test_analyze_json_includes_merged_config_changes(fakes):
    result = runner.invoke(cli.app, ["analyze", "j-ABC/s-XYZ", "--json"])
    assert result.exit_code == 0, result.output
    assert "config_changes" in json.loads(result.stdout)
