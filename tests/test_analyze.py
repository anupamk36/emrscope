import copy
from collections import Counter

import pytest

import emrscope.analyze as analyze_mod
from emrscope.analyze import analyze
from emrscope.auth import AuthError
from emrscope.config import Config
from emrscope.doctor import EVENT_LOG_FIX, S3_MONITORING_FIX
from emrscope.model import EventLogSource, Platform, Run, RunRef
from emrscope.report import to_json
from emrscope.rules.base import REGISTRY
from tests.helpers.eventlog import EventLogBuilder, TaskSpec

MB = 2**20
REF = RunRef(Platform.PROVISIONED, "j-ABC", "s-XYZ")
CONF = {"spark.executor.instances": "1", "spark.executor.cores": "4",
        "spark.dynamicAllocation.enabled": "false", "spark.default.parallelism": "4"}
MAX_RESULT_LINE = ("org.apache.spark.SparkException: Job aborted due to stage failure: Total size "
                   "of serialized results of 201 tasks (2.1 GiB) is bigger than "
                   "spark.driver.maxResultSize (1024.0 MiB)\n")
NO_DB_RULES = {s.id for s in REGISTRY if not s.needs_db}


def real_shape(**kw):
    """1 executor x 4 cores, one 201-task stage returning 11 MB each, no ApplicationEnd."""
    tasks = [TaskSpec(launch_ms=i * 10, result_size=11 * MB) for i in range(201)]
    return EventLogBuilder(**kw).conf(CONF).executor("1", 4, 0).stage(0, tasks)


def make_run(event_log=True, conf=None):
    return Run(ref=REF, name="producer", state="FAILED", release_label="emr-7.2.0",
               declared_conf=dict(CONF if conf is None else conf),
               log_uri="s3://bkt/logs/",
               event_log=EventLogSource("s3", ["s3://bkt/sparklogs/application_1_0001"],
                                        "application_1_0001") if event_log else None,
               driver_log_uris=["s3://bkt/logs/j-ABC/steps/s-XYZ/stderr.gz"])


class FakeCollector:
    def __init__(self, run, builder=None, driver_text=MAX_RESULT_LINE, metrics=None,
                 fail=None):
        self.run, self.builder, self.driver_text = run, builder, driver_text
        self._metrics = metrics or {}
        self.fail = fail or {}
        self.calls = Counter()

    def _maybe_fail(self, name):
        self.calls[name] += 1
        if name in self.fail:
            raise self.fail[name]

    def list_runs(self, since, name_regex):
        return []

    def describe(self, ref):
        self._maybe_fail("describe")
        return copy.deepcopy(self.run)

    def download_event_log(self, run, dest):
        self._maybe_fail("download_event_log")
        return None if self.builder is None else self.builder.write(dest)

    def download_driver_logs(self, run, dest):
        self._maybe_fail("download_driver_logs")
        if self.driver_text is None:
            return []
        dest.mkdir(parents=True, exist_ok=True)
        p = dest / "stderr"
        p.write_text("INFO starting\n" + self.driver_text)
        return [p]

    def metrics(self, run):
        self._maybe_fail("metrics")
        return self._metrics


def ids(result):
    return {f.rule_id for f in result.findings}


def test_analyze_deep_with_fake_collector(tmp_path):
    steps = []
    res = analyze(REF, FakeCollector(make_run(), real_shape()), Config(), tmp_path,
                  progress=steps.append)
    assert res.deep and res.unsupported_reason is None and res.rule_errors == []
    assert {"F001", "F002", "R006", "C006"} <= ids(res)
    assert "event log incomplete" in res.notes
    assert res.event_log.spark_version == "3.5.1" and not res.event_log.complete
    assert res.event_log.db_path == tmp_path / "events.duckdb"
    assert (tmp_path / "events.duckdb").is_file() and (tmp_path / "load_result.json").is_file()
    assert not (tmp_path / "events.duckdb.tmp").exists()
    assert (tmp_path / "driverlogs" / "stderr").is_file()
    assert [m.pattern_id for m in res.log_matches] == ["MAX_RESULT_SIZE", "STAGE_FAILURE"]
    assert steps and all(isinstance(s, str) for s in steps)


def test_analyze_reduced_without_event_log(tmp_path):
    fake = FakeCollector(make_run(event_log=False), real_shape())
    res = analyze(REF, fake, Config(), tmp_path)
    assert not res.deep and res.event_log is None
    assert ids(res) and ids(res) <= NO_DB_RULES
    assert {"F001", "C006"} <= ids(res)
    assert any(n.startswith("deep analysis unavailable: ") and "spark.eventLog.dir=s3://" in n
               for n in res.notes)
    assert fake.calls["download_event_log"] == 0


def test_analyze_download_returns_none_is_reduced(tmp_path):
    res = analyze(REF, FakeCollector(make_run(), builder=None), Config(), tmp_path)
    assert not res.deep and ids(res) <= NO_DB_RULES
    assert any(n.startswith("event log unavailable: ") for n in res.notes)
    assert any(n.startswith("deep analysis unavailable: ") for n in res.notes)


def test_analyze_reuses_cached_db(tmp_path, monkeypatch):
    calls = Counter()
    real = analyze_mod.load_event_log

    def counting(*a, **kw):
        calls["load"] += 1
        return real(*a, **kw)

    monkeypatch.setattr(analyze_mod, "load_event_log", counting)
    fake = FakeCollector(make_run(), real_shape())
    first = analyze(REF, fake, Config(), tmp_path)
    second = analyze(REF, fake, Config(), tmp_path)
    assert calls["load"] == 1 and fake.calls["download_event_log"] == 1
    assert second.deep and second.event_log == first.event_log
    assert to_json(second) == to_json(first)
    analyze(REF, fake, Config(), tmp_path, refresh=True)
    assert calls["load"] == 2 and fake.calls["download_event_log"] == 2


def test_analyze_reloads_when_sidecar_missing(tmp_path, monkeypatch):
    calls = Counter()
    real = analyze_mod.load_event_log
    monkeypatch.setattr(analyze_mod, "load_event_log",
                        lambda *a, **kw: calls.update(["load"]) or real(*a, **kw))
    fake = FakeCollector(make_run(), real_shape())
    analyze(REF, fake, Config(), tmp_path)
    (tmp_path / "load_result.json").unlink()
    assert analyze(REF, fake, Config(), tmp_path).deep
    assert calls["load"] == 2


def test_analyze_streaming_unsupported(tmp_path):
    b = real_shape().raw({"Event": "org.apache.spark.sql.streaming.StreamingQueryListener"
                                   "$QueryStartedEvent", "id": "q", "runId": "r", "name": None})
    res = analyze(REF, FakeCollector(make_run(), b), Config(), tmp_path)
    assert res.unsupported_reason and "streaming" in res.unsupported_reason.lower()
    assert not res.deep and res.event_log.is_streaming
    assert ids(res) <= NO_DB_RULES and "F001" in ids(res)


def test_analyze_spark2_unsupported(tmp_path):
    res = analyze(REF, FakeCollector(make_run(), real_shape(spark_version="2.4.8")),
                  Config(), tmp_path)
    assert res.unsupported_reason and "2.4.8" in res.unsupported_reason
    assert not res.deep and ids(res) <= NO_DB_RULES


def test_analyze_unknown_spark_version_is_supported(tmp_path):
    res = analyze(REF, FakeCollector(make_run(), real_shape(spark_version=None)),
                  Config(), tmp_path)
    assert res.unsupported_reason is None and res.deep


def test_effective_conf_redacted(tmp_path, monkeypatch):
    seen = {}
    real = analyze_mod.run_rules

    def spy(ctx):
        seen.update(ctx.conf)
        return real(ctx)

    monkeypatch.setattr(analyze_mod, "run_rules", spy)
    conf = {**CONF, "spark.hadoop.fs.s3a.secret.key": "hunter2",
            "spark.executor.cores": "2"}
    b = real_shape().conf({"spark.jdbc.password": "pw123", "spark.executor.cores": "4"})
    res = analyze(REF, FakeCollector(make_run(conf=conf), b), Config(), tmp_path)
    assert res.effective_conf["spark.hadoop.fs.s3a.secret.key"] == "***"
    assert res.effective_conf["spark.jdbc.password"] == "***"
    assert res.effective_conf["spark.executor.cores"] == "4"  # env_config overlays declared
    assert seen["spark.hadoop.fs.s3a.secret.key"] == "hunter2"  # rules get real values
    out = to_json(res)
    assert "hunter2" not in out and "pw123" not in out


def test_optional_step_failures_become_redacted_notes(tmp_path):
    fake = FakeCollector(make_run(), real_shape(), fail={
        "download_driver_logs": RuntimeError("boom token=abc123"),
        "metrics": ValueError("no metrics")})
    res = analyze(REF, fake, Config(), tmp_path)
    assert res.deep
    assert "driver logs unavailable: RuntimeError: boom token=***" in res.notes
    assert "metrics unavailable: ValueError: no metrics" in res.notes
    assert "abc123" not in to_json(res)


def test_event_log_download_error_is_reduced(tmp_path):
    fake = FakeCollector(make_run(), real_shape(), fail={"download_event_log": OSError("disk")})
    res = analyze(REF, fake, Config(), tmp_path)
    assert not res.deep and "event log unavailable: OSError: disk" in res.notes


def test_empty_driver_logs_and_metrics_add_no_note(tmp_path):
    res = analyze(REF, FakeCollector(make_run(), real_shape(), driver_text=None), Config(),
                  tmp_path)
    assert res.deep and res.log_matches == []
    assert res.notes == ["event log incomplete"]


def test_load_event_log_error_is_reduced(tmp_path, monkeypatch):
    def boom(*a, **kw):
        raise ValueError("snappy-compressed event logs are not supported")

    monkeypatch.setattr(analyze_mod, "load_event_log", boom)
    res = analyze(REF, FakeCollector(make_run(), real_shape()), Config(), tmp_path)
    assert not res.deep and res.event_log is None and ids(res) <= NO_DB_RULES
    assert ("event log unavailable: ValueError: snappy-compressed event logs are not supported"
            in res.notes)
    assert any(n.startswith("deep analysis unavailable: ") for n in res.notes)
    assert not (tmp_path / "load_result.json").exists()


def deep_note(res):
    (note,) = [n for n in res.notes if n.startswith("deep analysis unavailable: ")]
    return note.removeprefix("deep analysis unavailable: ")


def test_reduced_note_provisioned_without_loguri_names_event_log_fix(tmp_path):
    run = make_run(event_log=False, conf={"spark.eventLog.dir": "hdfs:///var/log/spark/apps"})
    run.log_uri = None
    res = analyze(REF, FakeCollector(run), Config(), tmp_path)
    assert deep_note(res) == EVENT_LOG_FIX


def test_reduced_note_provisioned_download_failed_names_event_log_fix(tmp_path):
    res = analyze(REF, FakeCollector(make_run(), builder=None), Config(), tmp_path)
    assert deep_note(res) == EVENT_LOG_FIX


def test_reduced_note_serverless_names_loguri_fix_not_persistence(tmp_path):
    ref = RunRef(Platform.SERVERLESS, "APP", "RUN")
    run = Run(ref=ref, name="p", state="SUCCESS", log_uri="s3://bkt/l/",
              event_log=EventLogSource("s3", ["s3://bkt/l/applications/APP/jobs/RUN/sparklogs/"],
                                       "RUN"),
              details={"managed_persistence": False})
    res = analyze(ref, FakeCollector(run, builder=None), Config(), tmp_path)
    assert deep_note(res) == S3_MONITORING_FIX
    assert "managedPersistence" not in " ".join(res.notes)
    run.log_uri, run.event_log = None, None
    assert deep_note(analyze(ref, FakeCollector(run), Config(), tmp_path)) == S3_MONITORING_FIX


@pytest.mark.parametrize("step", ["describe", "download_event_log", "download_driver_logs",
                                  "metrics"])
def test_auth_error_propagates(tmp_path, step):
    fake = FakeCollector(make_run(), real_shape(), fail={step: AuthError("run aws sso login")})
    with pytest.raises(AuthError):
        analyze(REF, fake, Config(), tmp_path)


def test_describe_error_propagates(tmp_path):
    fake = FakeCollector(make_run(), fail={"describe": RuntimeError("nope")})
    with pytest.raises(RuntimeError):
        analyze(REF, fake, Config(), tmp_path)


def test_analyze_is_deterministic(tmp_path):
    a = analyze(REF, FakeCollector(make_run(), real_shape()), Config(), tmp_path, refresh=True)
    b = analyze(REF, FakeCollector(make_run(), real_shape()), Config(), tmp_path, refresh=True)
    assert to_json(a) == to_json(b)
