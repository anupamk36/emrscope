import copy
from collections import Counter

import pytest

import emrscope.analyze as analyze_mod
from emrscope.analyze import analyze
from emrscope.auth import AuthError
from emrscope.collect.provisioned import ProvisionedCollector
from emrscope.collect.serverless import ServerlessCollector
from emrscope.config import Config
from emrscope.doctor import EVENT_LOG_FIX, S3_MONITORING_FIX
from emrscope.model import EventLogSource, Platform, Run, RunRef
from emrscope.report import to_json
from emrscope.rules.base import REGISTRY
from tests.helpers.eventlog import EventLogBuilder, TaskSpec
from tests.helpers.fakeaws import FakeS3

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

    def download_event_log(self, run, dest, **kw):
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


def test_failed_task_selects_exact_serverless_executor(tmp_path, monkeypatch):
    monkeypatch.setattr("emrscope.collect.s3util.EXECUTOR_LOG_MAX_FILES", 1)
    run = make_run()
    run.ref = RunRef(Platform.SERVERLESS, "app", "job")
    prefix = "logs/applications/app/jobs/job/SPARK_EXECUTOR/"
    s3 = FakeS3({prefix + "19/stderr": b"", prefix + "9/stderr": b"FetchFailed"})
    builder = EventLogBuilder().stage(0, [TaskSpec("9", failed=True, reason="FetchFailed")])
    collector = FakeCollector(run, builder)
    collector.executor_log_summary = ServerlessCollector(
        None, clients={"emr-serverless": None, "s3": s3}).executor_log_summary
    logs = analyze(run.ref, collector, Config(), tmp_path).run.details["container_logs"]
    assert s3.gets == [prefix + "9/stderr"]
    assert logs["failure_linked_files"] == 1 and logs["partial"]
    assert logs["patterns"] == {"FETCH_FAILED": 1}


@pytest.mark.parametrize("mapped", [True, False])
def test_yarn_requires_explicit_container_id(tmp_path, monkeypatch, mapped):
    monkeypatch.setattr("emrscope.collect.s3util.EXECUTOR_LOG_MAX_FILES", 1)
    run = make_run()
    run.yarn_app_id = "application_1_0001"
    prefix = "logs/j-ABC/containers/application_1_0001/"
    first = "container_1_0001_01_000001"
    last = "container_1_0001_01_000009"
    s3 = FakeS3({prefix + i + "/stderr": b"ok" for i in (first, last)})
    reason = f"Container marked as failed: {last}" if mapped else "Lost executor 9"
    collector = FakeCollector(run, EventLogBuilder().executor("9", 1, 0, 10, reason))
    collector.executor_log_summary = ProvisionedCollector(
        None, clients={"emr": None, "s3": s3}).executor_log_summary
    logs = analyze(REF, collector, Config(), tmp_path).run.details["container_logs"]
    assert s3.gets == [prefix + (last if mapped else first) + "/stderr"]
    assert logs["selection"] == ("failure_first" if mapped else "stderr_first")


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


def test_reduced_analysis_identifies_hdfs_writer_for_this_app(tmp_path):
    run = make_run(event_log=False)
    run.yarn_app_id = "application_1_001"
    for app in ("application_1_001", "application_1_0012"):
        line = f"INFO SingleEventLogFileWriter: Logging events to hdfs:/var/log/spark/apps/{app}.inprogress"
        result = analyze(REF, FakeCollector(run, driver_text=line), Config(), tmp_path)
        assert any("driver confirms" in n for n in result.notes) == (app == run.yarn_app_id)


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


def test_classifier_keeps_matching_complete_cache_when_source_disappears(tmp_path):
    run = make_run()
    run.yarn_app_id = "application_1_0001"
    fake = FakeCollector(run, real_shape().end(5000))
    first = analyze(REF, fake, Config(), tmp_path)
    fake.builder = None
    refreshed = analyze(REF, fake, Config(), tmp_path, refresh=True)
    assert refreshed.deep and refreshed.event_log == first.event_log
    run.event_log = None
    offline = analyze(REF, fake, Config(), tmp_path)
    assert offline.deep and offline.summaries["stages"]
    assert any("complete cached" in note for note in offline.notes)
    run.yarn_app_id = "application_1_0002"
    assert not analyze(REF, fake, Config(), tmp_path).deep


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


def test_reduced_note_provisioned_download_failed_names_where_not_fix(tmp_path):
    # The doctor check passes (eventLog.dir is on S3), so repeating its fix is wrong.
    res = analyze(REF, FakeCollector(make_run(), builder=None), Config(), tmp_path)
    assert deep_note(res) == "no event log found under s3://bkt/sparklogs/application_1_0001"


def test_reduced_note_serverless_names_loguri_fix_not_persistence(tmp_path):
    ref = RunRef(Platform.SERVERLESS, "APP", "RUN")
    run = Run(ref=ref, name="p", state="SUCCESS", log_uri="s3://bkt/l/",
              event_log=EventLogSource("s3", ["s3://bkt/l/applications/APP/jobs/RUN/sparklogs/"],
                                       "RUN"),
              details={"managed_persistence": False})
    res = analyze(ref, FakeCollector(run, builder=None), Config(), tmp_path)
    assert deep_note(res) == ("no event log found under "
                              "s3://bkt/l/applications/APP/jobs/RUN/sparklogs/")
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


# ---- final-review fixes --------------------------------------------------------
import gzip
import threading

from emrscope.collect.s3util import Cancelled


def test_log_match_source_is_the_s3_uri_not_the_local_path(tmp_path):
    # The fake writes a local file named "stderr": with no URI of that name, the basename.
    res = analyze(REF, FakeCollector(make_run(), real_shape()), Config(), tmp_path)
    assert {m.source for m in res.log_matches} == {"stderr"}
    run = make_run()
    run.driver_log_uris = ["s3://bkt/logs/j-ABC/steps/s-XYZ/stderr"]
    res = analyze(REF, FakeCollector(run, real_shape()), Config(), tmp_path)
    uri = "s3://bkt/logs/j-ABC/steps/s-XYZ/stderr"
    assert {m.source for m in res.log_matches} == {uri}
    f001 = next(f for f in res.findings if f.rule_id == "F001")
    assert f001.detail.endswith(f"e.g. in {uri}.") and f001.evidence["source"] == uri
    assert str(tmp_path) not in str([m.source for m in res.log_matches])


class GzDriverCollector(FakeCollector):
    def __init__(self, run, data: bytes, **kw):
        super().__init__(run, **kw)
        self.data = data

    def download_driver_logs(self, run, dest):
        dest.mkdir(parents=True, exist_ok=True)
        p = dest / "stderr.gz"
        p.write_bytes(self.data)
        return [p]


def test_corrupt_driver_gz_does_not_crash_the_analysis(tmp_path):
    good = gzip.compress(b"INFO ok\n" * 2000)
    corrupt = good[:20] + bytes(b ^ 0xFF for b in good[20:60]) + good[60:]
    res = analyze(REF, GzDriverCollector(make_run(), corrupt, builder=real_shape()), Config(),
                  tmp_path)
    assert res.deep
    assert "Could not fully read stderr." in res.notes


def test_driver_log_scan_failure_becomes_a_note(tmp_path, monkeypatch):
    def boom(*a, **kw):
        raise RuntimeError("scan exploded")

    monkeypatch.setattr(analyze_mod, "scan_logs", boom)
    res = analyze(REF, FakeCollector(make_run(), real_shape()), Config(), tmp_path)
    assert "driver log scan unavailable: RuntimeError: scan exploded" in res.notes
    assert res.log_matches == []


def test_reduced_note_includes_event_log_note_when_check_passes(tmp_path):
    run = make_run(event_log=False, conf={**CONF, "spark.eventLog.dir": "s3://bkt/sparklogs"})
    run.details["event_log_note"] = ("spark.eventLog.dir is on S3 but the YARN application id "
                                     "could not be determined")
    res = analyze(REF, FakeCollector(run), Config(), tmp_path)
    assert deep_note(res) == run.details["event_log_note"]
    assert EVENT_LOG_FIX not in " ".join(res.notes)


def test_reduced_note_when_found_log_fails_to_load(tmp_path, monkeypatch):
    monkeypatch.setattr(analyze_mod, "load_event_log",
                        lambda *a, **kw: (_ for _ in ()).throw(ValueError("bad codec")))
    res = analyze(REF, FakeCollector(make_run(), real_shape()), Config(), tmp_path)
    assert deep_note(res).startswith("the event log under s3://bkt/sparklogs/application_1_0001 "
                                     "could not be loaded")


def test_snappy_event_log_becomes_a_note(tmp_path):
    class Snappy(FakeCollector):
        def download_event_log(self, run, dest, **kw):
            dest.mkdir(parents=True, exist_ok=True)
            p = dest / "application_1_0001.snappy"
            p.write_bytes(b"\x00\x01")
            return p

    res = analyze(REF, Snappy(make_run(), real_shape()), Config(), tmp_path)
    assert not res.deep
    assert any(n.startswith("event log unavailable: ValueError: snappy-compressed")
               for n in res.notes)


class RecordingCollector(FakeCollector):
    def __init__(self, *a, **kw):
        super().__init__(*a, **kw)
        self.kwargs = []

    def download_event_log(self, run, dest, **kw):
        self.kwargs.append(kw)
        if dest.is_dir():
            self.left_over = sorted(p.name for p in dest.iterdir())
        return super().download_event_log(run, dest)


def test_refresh_keeps_the_download_dir_for_resume(tmp_path):
    fake = RecordingCollector(make_run(), real_shape())
    cancel = threading.Event()
    analyze(REF, fake, Config(), tmp_path, cancel=cancel)
    (tmp_path / "eventlog" / "keep.me").write_text("x")
    analyze(REF, fake, Config(), tmp_path, refresh=True, cancel=cancel)
    assert "keep.me" in fake.left_over  # no rmtree: the collector decides what is stale
    assert set(fake.kwargs[0]) == {"progress", "cancel"} and fake.kwargs[0]["cancel"] is cancel


def test_incomplete_cache_from_a_running_run_is_reloaded_once_it_ended(tmp_path, monkeypatch):
    calls = Counter()
    real = analyze_mod.load_event_log
    monkeypatch.setattr(analyze_mod, "load_event_log",
                        lambda *a, **kw: calls.update(["load"]) or real(*a, **kw))
    running = make_run()
    running.state = "RUNNING"
    analyze(REF, FakeCollector(running, real_shape()), Config(), tmp_path)
    analyze(REF, FakeCollector(running, real_shape()), Config(), tmp_path)
    assert calls["load"] == 1  # still running: the incomplete cache is reused
    ended = make_run()  # state FAILED
    finished = real_shape().end(5000)
    res = analyze(REF, FakeCollector(ended, finished), Config(), tmp_path)
    assert calls["load"] == 2 and res.event_log.complete
    analyze(REF, FakeCollector(ended, finished), Config(), tmp_path)
    assert calls["load"] == 2  # complete now: reused


def test_cancel_stops_the_analysis(tmp_path):
    cancel = threading.Event()
    cancel.set()
    fake = FakeCollector(make_run(), real_shape())
    with pytest.raises(Cancelled):
        analyze(REF, fake, Config(), tmp_path, cancel=cancel)
    assert fake.calls["download_event_log"] == 0


def test_cancel_from_a_download_is_not_turned_into_a_note(tmp_path):
    fake = FakeCollector(make_run(), real_shape(), fail={"download_event_log": Cancelled("x")})
    with pytest.raises(Cancelled):
        analyze(REF, fake, Config(), tmp_path)


# ---- caches loaded by an older loader (final fix 2, I-1) -------------------------------
IO_STACK = ("org.apache.spark.sql.DataFrameWriter.save(DataFrameWriter.scala:244)\n"
            "com.acme.IO$.sink(IO.scala:21)")


def sourced_shape():
    """A stage with a call stack and a SQL execution that writes s3://out/x."""
    return (EventLogBuilder().conf(CONF).executor("1", 4, 0)
            .stage(0, [TaskSpec(launch_ms=i * 10) for i in range(4)], name="save at IO.scala:21",
                   details=IO_STACK, sql_id=5)
            .sql(5, [("Execute InsertIntoHadoopFsRelationCommand",
                      ("Execute InsertIntoHadoopFsRelationCommand s3://out/x, false, Parquet, "
                       "[path=s3://out/x/], Overwrite, [a]"))], 0, 10)
            .end(5000))


def age_cache(cache_dir, keep_source=True):
    """Make a cache look like one loaded before stage_sql, stages.call_stack and the schema
    version existed."""
    import json

    import duckdb

    con = duckdb.connect(str(cache_dir / "events.duckdb"))
    try:
        con.execute("drop table stage_sql")
        con.execute("alter table stages drop column call_stack")
    finally:
        con.close()
    sidecar = cache_dir / "load_result.json"
    data = json.loads(sidecar.read_text())
    data.pop("schema_version", None)
    if not keep_source:
        data.pop("eventlog_src", None)
    sidecar.write_text(json.dumps(data))


def stage_writes(cache_dir):
    from emrscope.api.drilldown import stage_io_paths
    from emrscope.parse.loader import open_db

    con = open_db(cache_dir / "events.duckdb")
    try:
        return stage_io_paths(con, 0)["writes"]
    finally:
        con.close()


@pytest.mark.parametrize("keep_source", [True, False])
def test_old_schema_cache_is_rebuilt_from_local_files_without_download(tmp_path, keep_source):
    import json

    from emrscope.parse.loader import SCHEMA_VERSION

    fake = FakeCollector(make_run(), sourced_shape())
    analyze(REF, fake, Config(), tmp_path)
    age_cache(tmp_path, keep_source)
    steps = []
    res = analyze(REF, fake, Config(), tmp_path, progress=steps.append)
    assert fake.calls["download_event_log"] == 1  # the rebuild read the files already here
    assert any("Rebuilding" in s for s in steps)
    assert res.deep and res.event_log.schema_version == SCHEMA_VERSION
    assert json.loads((tmp_path / "load_result.json").read_text())["schema_version"] == SCHEMA_VERSION
    (stage,) = res.summaries["stages"]
    assert stage["app_frames"] == [{"file": "IO.scala", "line": 21, "method": "sink",
                                    "class": "com.acme.IO"}]
    assert stage_writes(tmp_path) == ["s3://out/x"]
    # The next analysis reuses the rebuilt cache as it is.
    analyze(REF, fake, Config(), tmp_path)
    assert fake.calls["download_event_log"] == 1


def test_old_schema_cache_without_local_files_downloads_again(tmp_path):
    import shutil

    from emrscope.parse.loader import SCHEMA_VERSION

    fake = FakeCollector(make_run(), sourced_shape())
    analyze(REF, fake, Config(), tmp_path)
    age_cache(tmp_path)
    shutil.rmtree(tmp_path / "eventlog")
    res = analyze(REF, fake, Config(), tmp_path)
    assert fake.calls["download_event_log"] == 2
    assert res.deep and res.event_log.schema_version == SCHEMA_VERSION
    assert res.summaries["stages"][0]["app_frames"][0]["method"] == "sink"
    assert stage_writes(tmp_path) == ["s3://out/x"]


def test_old_schema_cache_with_files_of_another_app_downloads_again(tmp_path):
    fake = FakeCollector(make_run(), sourced_shape())
    analyze(REF, fake, Config(), tmp_path)
    age_cache(tmp_path, keep_source=False)
    for p in (tmp_path / "eventlog").iterdir():
        p.unlink()
    EventLogBuilder(app_id="application_9_0009").end(1).write(tmp_path / "eventlog")
    res = analyze(REF, fake, Config(), tmp_path)
    assert fake.calls["download_event_log"] == 2 and res.deep
    assert res.event_log.app_id == "application_1_0001"


def test_old_schema_offline_fallback_is_rebuilt_locally(tmp_path):
    """The complete cached log of the YARN app, used when the remote log is gone, is brought
    up to date from the local files too."""
    run = make_run()
    run.yarn_app_id = "application_1_0001"
    fake = FakeCollector(run, sourced_shape())
    analyze(REF, fake, Config(), tmp_path)
    age_cache(tmp_path)
    run.event_log = None
    res = analyze(REF, fake, Config(), tmp_path)
    assert res.deep and fake.calls["download_event_log"] == 1
    assert res.summaries["stages"][0]["app_frames"][0]["method"] == "sink"
