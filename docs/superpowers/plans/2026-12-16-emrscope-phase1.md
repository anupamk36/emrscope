# emrscope Phase 1 Implementation Plan — single-run analysis CLI

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A pip-installable `emrscope` CLI and local dashboard that, given an EMR on EC2 step or an EMR Serverless job run, collects its config, logs and Spark event log, parses the event log into DuckDB, runs efficiency/failure rules, and shows a findings report in the terminal and in the UI (job browser → click an execution → its report).

**Architecture:** Platform collectors (provisioned / serverless) normalise AWS data into one `Run` model and locate event logs (S3 first, persistent app UI fallback). A streaming parser loads event logs into a per-run, disk-backed DuckDB file. Rules are registered functions that query DuckDB + config + log matches and return `Finding`s. An orchestrator wires these together for the CLI.

**Tech Stack:** Python ≥3.11, uv, boto3, duckdb, pyarrow, orjson, zstandard, lz4, typer, rich, pyyaml, fastapi, uvicorn; frontend React + TypeScript + Vite + Recharts (built into the wheel; Node needed only to build); tests: pytest, moto[s3], vitest.

**Spec:** `docs/superpowers/specs/2026-12-16-emrscope-design.md` (Phase 1 = "Auth + collect + parser + run model + rules + contention + CLI terminal report (single run, both platforms) + `doctor`").

**Out of this phase (later plans):** cost & savings, score, history/fleet views, AI. Phase 1 keeps per-run results as `result.json` + `events.duckdb` in the local cache. The dashboard's job browser and per-execution report are in this phase (Tasks 16–17), pulled forward at the user's request.

## Global Constraints
- Python `>=3.11`; package managed with `uv`; src layout `src/emrscope/`.
- No runtime dependency on a JVM, Docker or Node.
- AWS access only through boto3's credential chain with `--profile`/`--region` (SSO profiles). Never accept keys as CLI arguments; never print or log credential values.
- All AWS calls are read-only (`Describe*`, `List*`, `Get*`, S3 `GetObject`/`ListBucket`) **except** `elasticmapreduce:CreatePersistentAppUI`, used only by the persistent UI fallback.
- Local cache root: `~/.emrscope/cache/<run-key>/` (overridable via `EMRSCOPE_HOME`); `run-key` = ref with `/` replaced by `__`.
- Team config file: `./emrscope.yaml`, else `~/.emrscope/config.yaml`, else built-in defaults.
- Spark config values whose keys look secret are redacted before they are printed or written anywhere.
- Supported: Spark 3.x event logs. Other major versions → `unsupported_reason`. Structured Streaming apps → `unsupported_reason="structured streaming not supported in v1"`.
- The LLM is not part of Phase 1. All findings are deterministic.

## Review Focus
1. **Truncated / in-progress event logs** (`.inprogress`, no `ApplicationEnd`, half-written last line) → load what's there, set `complete=False`, report "event log incomplete", no crash. Test in Task 5 and Task 6.
2. **SSO token expires mid-run** (e.g. during S3 download) → one-line message `AWS credentials for profile 'X' have expired. Run: aws sso login --profile X`, exit code 2, no traceback. Test in Task 4 and Task 15.
3. **No event log anywhere** (provisioned cluster with HDFS-only logs, persistent UI unavailable) → reduced analysis (config + log-scan + contention metric rules), banner "deep analysis unavailable", plus the exact fix line from `doctor`. Test in Task 14.
4. **Missing fields / unknown events across Spark 3.x minors** (no `Executor CPU Time`, no `Task Executor Metrics`, vendor events) → unknown events counted and ignored, missing metrics become NULL, rules that need them skip. Test in Task 6 and Task 10.
5. **Large logs** (~350 MB, ~1M task rows) → memory bounded by flushing to DuckDB every `batch_size` rows. Test in Task 6 (row counts preserved across many flushes); timing checked in Task 16.

---

## File Structure

```
pyproject.toml
src/emrscope/
  __init__.py            # __version__
  config.py              # Config, DEFAULT_THRESHOLDS, load_config
  redact.py              # redact_conf, redact_text
  units.py               # parse_memory_mb, fmt_bytes, fmt_duration
  model.py               # Platform, RunRef, RunSummary, EventLogSource, Run, parse_run_ref
  auth.py                # make_session, verify, AuthError, aws_errors
  collect/
    base.py              # Collector protocol, collector_for
    s3util.py            # parse_s3_uri, list_keys, download
    sparksubmit.py       # parse_spark_submit_args
    provisioned.py       # ProvisionedCollector
    serverless.py        # ServerlessCollector
    persistent_ui.py     # fetch_event_log_via_persistent_ui (depends on Task 1 spike)
  parse/
    reader.py            # discover_event_log_files, EventStream
    schema.py            # DDL for all tables
    loader.py            # load_event_log, LoadResult, open_db
    logscan.py           # LogMatch, PATTERNS, scan_logs
  rules/
    base.py              # Finding, Severity, AnalysisContext, rule, run_rules
    resource.py  skew.py  config_lint.py  sqlplan.py  timeline.py  failures.py  contention.py
  analyze.py             # analyze, AnalysisResult
  doctor.py              # Check, run_doctor
  report.py              # render, to_json
  cli.py                 # typer app
  data/iam-policy.json
tests/
  helpers/eventlog.py    # EventLogBuilder, TaskSpec (test-only fixture builder)
  helpers/fakeaws.py     # FakeClient
  fixtures/aws/*.json    # canned EMR / EMR Serverless API responses
  test_*.py
spikes/persistent_ui_spike.py
docs/spikes/persistent-ui.md
```

---

### Task 1: Spike — can raw event logs be downloaded through the EMR persistent app UI?

Throwaway. No tests. It decides Task 9b.

**Files:**
- Create: `spikes/persistent_ui_spike.py`, `docs/spikes/persistent-ui.md`

- [ ] **Step 1: Confirm with the user before running.** It calls `CreatePersistentAppUI`, which creates a (free, auto-expiring) UI resource in their account. It needs a named SSO profile, never inline keys.
- [ ] **Step 2: Write the script.** Args: `--profile --region --cluster-id`. Flow:
  1. `emr.describe_cluster` → `ClusterArn`.
  2. `emr.create_persistent_app_ui(TargetResourceArn=arn)` → `PersistentAppUIId`.
  3. Poll `describe_persistent_app_ui` until `PersistentAppUIStatus == "ATTACHED"` (timeout 120s).
  4. `get_persistent_app_ui_presigned_url(PersistentAppUIId=…, PersistentAppUIType="SHS")` → URL.
  5. With a `requests.Session`, GET the URL (sets cookies), then try `/shs/api/v1/applications`, then `/shs/api/v1/applications/<appId>/logs` (zip). Print status codes and content types, and save the zip to `/tmp/spike/`.
  6. Same idea for Serverless: `emr-serverless.get_dashboard_for_job_run` → URL → `/api/v1/applications` and `…/logs`.
- [ ] **Step 3: Run it** against the terminated `dataClassifierRwd` cluster from the spec and the Serverless run from the spec.
- [ ] **Step 4: Write `docs/spikes/persistent-ui.md`.** Record: works yes/no per platform, exact working URL paths, cookie/auth handling, zip layout (single file vs rolling dir), time taken, required IAM actions, and errors seen.
- [ ] **Step 5: Commit** `git add spikes docs/spikes && git commit -m "spike: persistent app UI event-log download"`.

---

### Task 2: Project scaffold, config, units, redaction

**Files:**
- Create: `pyproject.toml`, `src/emrscope/__init__.py`, `src/emrscope/config.py`, `src/emrscope/units.py`, `src/emrscope/redact.py`
- Test: `tests/test_config.py`, `tests/test_units.py`, `tests/test_redact.py`

**Interfaces:**
- Produces:
  - `DEFAULT_THRESHOLDS: dict[str, float]`
  - `@dataclass Config(thresholds: dict[str, float], job_name_normalize: list[str])`
  - `load_config(path: Path | None = None) -> Config`
  - `parse_memory_mb(value: str, default_unit: str = "m") -> int`
  - `fmt_bytes(n: int) -> str`, `fmt_duration(ms: int) -> str`
  - `redact_conf(conf: dict[str, str]) -> dict[str, str]`, `redact_text(s: str) -> str`
  - `emrscope_home() -> Path` (in config.py; `$EMRSCOPE_HOME` or `~/.emrscope`)

- [ ] **Step 1: Scaffold.** `uv init --lib --name emrscope`. Use the hatchling backend, `requires-python = ">=3.11"`, script entry `emrscope = "emrscope.cli:app"`. Runtime deps: `boto3, duckdb, pyarrow, orjson, zstandard, lz4, typer, rich, pyyaml, requests`. Dev deps: `pytest, moto[s3]`. Then `uv sync`.
- [ ] **Step 2: Write failing tests.**

```python
# tests/test_config.py
def test_defaults_when_no_file(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path); monkeypatch.setenv("EMRSCOPE_HOME", str(tmp_path / "home"))
    cfg = load_config()
    assert cfg.thresholds["skew_ratio"] == 5.0
    assert cfg.thresholds["mem_util_low"] == 0.5

def test_yaml_overrides_merge(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    (tmp_path / "emrscope.yaml").write_text("thresholds:\n  skew_ratio: 3\n")
    cfg = load_config()
    assert cfg.thresholds["skew_ratio"] == 3.0
    assert cfg.thresholds["gc_ratio_high"] == 0.10      # untouched default

def test_unknown_threshold_key_rejected(tmp_path):
    p = tmp_path / "c.yaml"; p.write_text("thresholds:\n  skew_ration: 3\n")
    with pytest.raises(ValueError, match="skew_ration"):
        load_config(p)

# tests/test_units.py
@pytest.mark.parametrize("v,mb", [("20g", 20480), ("2048m", 2048), ("2g", 2048), ("512k", 0), ("1t", 1048576), ("4096", 4096)])
def test_parse_memory_mb(v, mb): assert parse_memory_mb(v) == mb

# tests/test_redact.py
def test_redact_conf_masks_secret_keys():
    out = redact_conf({"spark.executor.memory": "4g", "spark.hadoop.fs.s3a.secret.key": "abc",
                       "db.password": "x", "spark.jdbc.url": "jdbc:pg://h/db?user=u&password=p"})
    assert out["spark.executor.memory"] == "4g"
    assert out["spark.hadoop.fs.s3a.secret.key"] == "***"
    assert out["db.password"] == "***"
    assert "password=***" in out["spark.jdbc.url"]

def test_redact_text_masks_keys_and_emails():
    s = redact_text("key ASIA5N275ITF3VY5XFI2 by a.b@roche.com token=eyJhbGci")
    assert "ASIA5N275ITF3VY5XFI2" not in s and "a.b@roche.com" not in s and "eyJhbGci" not in s
```

- [ ] **Step 3: Run** `uv run pytest tests/test_config.py tests/test_units.py tests/test_redact.py -v`. Expected: FAIL (ImportError).
- [ ] **Step 4: Implement.** Use these `DEFAULT_THRESHOLDS` values exactly; later tasks refer to them by key:

```python
DEFAULT_THRESHOLDS = {
  "mem_util_low": 0.5, "mem_util_high": 0.9, "cpu_eff_low": 0.5, "slot_util_low": 0.4,
  "gc_ratio_high": 0.10, "static_executors_max": 2, "queued_task_factor": 4,
  "skew_ratio": 5.0, "skew_min_ms": 60_000, "skew_min_tasks": 10, "shuffle_skew_min_bytes": 256 * 2**20,
  "partition_bytes_high": 512 * 2**20, "partition_bytes_low": 16 * 2**20,
  "tiny_task_ms": 100, "tiny_task_min_tasks": 200,
  "small_file_bytes": 32 * 2**20, "small_file_min_tasks": 50,
  "executor_cores_max": 5, "overhead_min_fraction": 0.10,
  "driver_idle_fraction": 0.30, "executor_startup_delay_ms": 120_000,
  "result_size_high_bytes": 1 * 2**30, "min_app_duration_ms": 300_000,
}
```

`redact_conf` secret-key regex: `(?i)(password|passwd|secret|token|credential|access[._-]?key|private[._-]?key|api[._-]?key)`. Inside values, also mask `password=<…>` up to `&`, `;` or whitespace. `redact_text` masks `(A3T|AKIA|ASIA)[A-Z0-9]{16}`, `(?i)(secret|token|password)\s*[=:]\s*\S+`, emails, `Bearer \S+`. In `parse_memory_mb`, `k` rounds down to MB; a bare number means `default_unit`.
- [ ] **Step 5: Run tests.** Expected: PASS.
- [ ] **Step 6: Commit** `feat: scaffold package with config, units, redaction`.

---

### Task 3: Run model and run-reference parsing

**Files:**
- Create: `src/emrscope/model.py`
- Test: `tests/test_model.py`

**Interfaces:**
- Produces:
  - `class Platform(StrEnum): PROVISIONED="provisioned"; SERVERLESS="serverless"`
  - `@dataclass(frozen=True) RunRef(platform, container_id: str, run_id: str | None)` with `.key` (`"j-1__s-2"`) and `__str__` (`"j-1/s-2"`)
  - `parse_run_ref(s: str) -> RunRef`. `j-…/s-…` → provisioned step; `j-…/application_…` → provisioned YARN app; `j-…` → provisioned, `run_id=None`; `<appid>/<jobrunid>` where neither starts with `j-` → serverless. Anything else → `ValueError("Unrecognised run reference …; expected <cluster-id>/<step-id>, <cluster-id>/<application_id> or <serverless-app-id>/<job-run-id>")`.
  - `@dataclass RunSummary(ref, name, state, started_at: datetime | None, ended_at: datetime | None)`
  - `@dataclass EventLogSource(kind: Literal["s3", "persistent_ui"], uris: list[str], app_id: str | None)`
  - `@dataclass Run(ref, name, state, state_reason: str | None, started_at, ended_at, release_label: str | None, declared_conf: dict[str, str], tags: dict[str, str], details: dict[str, Any], log_uri: str | None, event_log: EventLogSource | None, driver_log_uris: list[str], yarn_app_id: str | None)`
  - `Run.job_identity(normalize: list[str]) -> str`. Uses tag `ris_dp_component` if present, else `name`; then strips each regex in `normalize`.

- [ ] **Step 1: Write failing tests.** Cover each `parse_run_ref` branch, including the error message, plus `key`/`str` round-trip. Also `job_identity` with tags `{"ris_dp_component": "dsqa-euc1-intdev-Astack-dca-dataClassifierRwd-emr"}` returns that value, and name `"load_20261216"` with normalize `[r"_\d{8}$"]` returns `"load"`.
- [ ] **Step 2: Run them**, expect FAIL. **Step 3: Implement.** **Step 4: Run them**, expect PASS. **Step 5: Commit** `feat: run model and reference parsing`.

---

### Task 4: Auth — SSO sessions and friendly credential errors

**Files:**
- Create: `src/emrscope/auth.py`
- Test: `tests/test_auth.py`

**Interfaces:**
- Produces:
  - `class AuthError(Exception)`. `str()` is the user-facing message.
  - `make_session(profile: str | None, region: str | None) -> boto3.Session`. Raises `AuthError` if the profile isn't found: `"AWS profile 'X' not found. Configure it with: aws configure sso --profile X"`.
  - `verify(session) -> CallerIdentity(account: str, arn: str)` via `sts.get_caller_identity`.
  - `@contextmanager aws_errors(profile: str | None)`. Converts botocore `TokenRetrievalError`, `SSOTokenLoadError`, `UnauthorizedSSOTokenError`, and `ClientError` codes `ExpiredToken`, `ExpiredTokenException`, `InvalidClientTokenId`, `UnrecognizedClientException` → `AuthError(f"AWS credentials for profile '{p}' have expired. Run: aws sso login --profile {p}")`. With no profile: `"… Run: aws sso login"`. `NoCredentialsError` → `AuthError("No AWS credentials found. Configure an SSO profile with `aws configure sso` and pass --profile.")`. `AccessDenied*` → `AuthError(f"Access denied for {operation}. See `emrscope iam-policy` for required permissions.")`.

- [ ] **Step 1: Write failing tests.** `test_expired_token_message` raises `ClientError({"Error": {"Code": "ExpiredToken"}}, "ListObjectsV2")` inside `aws_errors("dca")` and asserts the exact message above. `test_sso_token_error_message` does the same for `TokenRetrievalError(provider="sso", error_msg="x")`. `test_access_denied_names_operation` checks the operation name appears. `test_missing_profile` uses `make_session("nope", None)` with `AWS_CONFIG_FILE` pointing to an empty tmp file.
- [ ] **Step 2: Run them**, expect FAIL. **Step 3: Implement.** **Step 4: Run them**, expect PASS. **Step 5: Commit** `feat: SSO session handling with actionable credential errors`.

---

### Task 5: Event-log reader — compression, rolling logs, truncation

**Files:**
- Create: `src/emrscope/parse/reader.py`, `tests/helpers/eventlog.py`
- Test: `tests/test_reader.py`

**Interfaces:**
- Produces:
  - `discover_event_log_files(root: Path) -> list[Path]`. If `root` is a file, returns `[root]`. If it's a dir, returns `events_<N>_*` files sorted by integer N (so `events_10` comes after `events_2`), ignoring `appstatus_*`.
  - `class EventStream(paths: Sequence[Path])`: iterable of `dict`; attributes `malformed_lines: int`, `in_progress: bool` (any path ends `.inprogress`). Decompression by suffix: `.gz`, `.zstd`/`.zst`, `.lz4`, otherwise plain. `.snappy` → `ValueError("snappy-compressed event logs are not supported; set spark.eventLog.compression.codec=zstd")`. Malformed JSON lines are counted and skipped. Parse with `orjson.loads`.
- Test helper produced here (used by Tasks 6, 10–13): `tests/helpers/eventlog.py`

```python
@dataclass
class TaskSpec:
    executor_id: str = "1"; launch_ms: int = 0; duration_ms: int = 1000
    cpu_ms: int | None = None          # None → 0.8 * duration_ms; use -1 to omit the field
    gc_ms: int = 0; input_bytes: int = 0; shuffle_read_bytes: int = 0; shuffle_write_bytes: int = 0
    output_bytes: int = 0; memory_spill: int = 0; disk_spill: int = 0; result_size: int = 0
    failed: bool = False; reason: str = "Success"

class EventLogBuilder:
    def __init__(self, app_id="application_1_0001", app_name="test", spark_version="3.5.1", start_ms=0): ...
    def conf(self, props: dict[str, str]) -> "EventLogBuilder": ...      # EnvironmentUpdate "Spark Properties"
    def executor(self, exec_id: str, cores: int, added_ms: int, removed_ms: int | None = None, reason: str | None = None): ...
    def stage(self, stage_id: int, tasks: list[TaskSpec], name: str = "stage", attempt: int = 0, failure_reason: str | None = None): ...
    def stage_executor_metrics(self, exec_id: str, stage_id: int, jvm_heap: int, jvm_offheap: int): ...
    def sql(self, execution_id: int, nodes: list[tuple[str, str]], start_ms: int, end_ms: int, description: str = "q"): ...
    def job(self, job_id: int, stage_ids: list[int], submit_ms: int, end_ms: int, succeeded: bool = True): ...
    def raw(self, event: dict): ...                                        # append arbitrary event
    def end(self, end_ms: int): ...                                        # ApplicationEnd
    def events(self) -> list[dict]: ...
    def write(self, dest: Path, compression: str = "none", rolling_chunks: int = 1) -> Path: ...
        # rolling_chunks == 1 → single file dest/<app_id>[.gz|.zstd|.lz4]
        # >1 → dir dest/eventlog_v2_<app_id>/events_<n>_<app_id> (+ appstatus_<app_id>)
```

Event shapes must use Spark's real JSON field names: `"Event": "SparkListenerTaskEnd"`, `"Task Info": {"Task ID", "Index", "Attempt", "Executor ID", "Launch Time", "Finish Time", "Failed", "Killed"}`, `"Task Metrics": {"Executor Run Time", "Executor CPU Time" (ns), "JVM GC Time", "Result Size", "Memory Bytes Spilled", "Disk Bytes Spilled", "Peak Execution Memory", "Input Metrics": {"Bytes Read"}, "Output Metrics": {"Bytes Written"}, "Shuffle Read Metrics": {"Remote Bytes Read", "Local Bytes Read", "Fetch Wait Time"}, "Shuffle Write Metrics": {"Shuffle Bytes Written"}}`, `"Task End Reason": {"Reason"}`. Likewise `SparkListenerLogStart{"Spark Version"}`, `SparkListenerApplicationStart{"App Name","App ID","Timestamp","User"}`, `SparkListenerExecutorAdded{"Executor ID","Timestamp","Executor Info":{"Host","Total Cores"}}`, `SparkListenerStageCompleted{"Stage Info":{"Stage ID","Stage Attempt ID","Stage Name","Number of Tasks","Submission Time","Completion Time","Failure Reason"}}`, `SparkListenerStageExecutorMetrics{"Executor ID","Stage ID","Executor Metrics":{"JVMHeapMemory","JVMOffHeapMemory"}}`, `org.apache.spark.sql.execution.ui.SparkListenerSQLExecutionStart{"executionId","description","physicalPlanDescription","sparkPlanInfo":{"nodeName","simpleString","children"},"time"}`, `…SQLExecutionEnd{"executionId","time"}`.

- [ ] **Step 1: Write failing tests.**

```python
@pytest.mark.parametrize("comp", ["none", "gz", "zstd", "lz4"])
def test_reads_all_compressions(tmp_path, comp):
    p = EventLogBuilder().executor("1", 4, 10).end(100).write(tmp_path, compression=comp)
    evs = list(EventStream(discover_event_log_files(p)))
    assert [e["Event"] for e in evs][-1] == "SparkListenerApplicationEnd"

def test_rolling_order_numeric(tmp_path):
    b = EventLogBuilder()
    for i in range(12): b.stage(i, [TaskSpec()])
    d = b.end(999).write(tmp_path, rolling_chunks=12)
    files = discover_event_log_files(d)
    assert [f.name.split("_")[1] for f in files] == [str(i) for i in range(len(files))]
    assert list(EventStream(files))[-1]["Event"] == "SparkListenerApplicationEnd"

def test_truncated_last_line_is_skipped(tmp_path):
    p = EventLogBuilder().executor("1", 4, 10).write(tmp_path)
    p.write_bytes(p.read_bytes() + b'{"Event":"SparkListenerTaskEnd","Sta')
    s = EventStream([p]); evs = list(s)
    assert s.malformed_lines == 1 and len(evs) >= 2

def test_snappy_rejected(tmp_path):
    f = tmp_path / "app.snappy"; f.write_bytes(b"x")
    with pytest.raises(ValueError, match="snappy"): list(EventStream([f]))
```

- [ ] **Step 2: Run them**, expect FAIL. **Step 3: Implement** the reader and builder. **Step 4: Run them**, expect PASS. **Step 5: Commit** `feat: streaming event-log reader with compression and rolling support`.

---

### Task 6: Event-log loader into DuckDB

**Files:**
- Create: `src/emrscope/parse/schema.py`, `src/emrscope/parse/loader.py`
- Test: `tests/test_loader.py`

**Interfaces:**
- Consumes: `EventStream`, `discover_event_log_files` (Task 5).
- Produces:
  - `@dataclass LoadResult(db_path: Path, app_id: str | None, app_name: str | None, spark_version: str | None, complete: bool, is_streaming: bool, event_count: int, unknown_events: int, malformed_lines: int)`
  - `load_event_log(paths: Sequence[Path], db_path: Path, batch_size: int = 50_000) -> LoadResult`. Writes to `db_path.tmp` and renames on success, so a crashed load never leaves a half DB.
  - `open_db(db_path: Path) -> duckdb.DuckDBPyConnection` (read-only).
  - Tables. All time columns are epoch ms; byte columns are BIGINT; any column may be NULL:
    - `app(app_id, app_name, spark_version, user_name, start_ms, end_ms)`
    - `env_config(key, value)`: "Spark Properties" only
    - `executors(executor_id, host, cores, added_ms, removed_ms, removed_reason)`
    - `jobs(job_id, submit_ms, end_ms, succeeded BOOLEAN)`
    - `stages(stage_id, attempt_id, name, num_tasks, submit_ms, complete_ms, failure_reason)`
    - `tasks(stage_id, stage_attempt, task_id, task_index, attempt, executor_id, launch_ms, finish_ms, failed BOOLEAN, killed BOOLEAN, end_reason, run_ms, cpu_ns, gc_ms, result_size, input_bytes, output_bytes, shuffle_read_bytes, shuffle_fetch_wait_ms, shuffle_write_bytes, memory_spill, disk_spill, peak_exec_mem)`
    - `executor_peaks(executor_id, jvm_heap_peak, jvm_offheap_peak)`: max across `StageExecutorMetrics` and `Task Executor Metrics`
    - `sql_executions(execution_id, description, start_ms, end_ms, physical_plan)`
    - `sql_plan_nodes(execution_id, node_name, simple_string)`: flattened `sparkPlanInfo` tree, depth-first
- Approach: per-table Python row buffers; when a buffer reaches `batch_size`, convert it to a `pyarrow.Table` and `INSERT INTO t SELECT * FROM arrow_tbl`. `shuffle_read_bytes = Remote Bytes Read + Local Bytes Read`. `is_streaming` = any event name containing `StreamingQueryListener`. `complete` = an `ApplicationEnd` was seen and the stream is not `in_progress`.

- [ ] **Step 1: Write failing tests.**

```python
def _load(tmp_path, b, **kw):
    p = b.write(tmp_path / "log"); return load_event_log(discover_event_log_files(p), tmp_path / "e.duckdb", **kw)

def test_core_tables(tmp_path):
    b = (EventLogBuilder(app_name="DataClassifier").conf({"spark.executor.cores": "4"})
         .executor("1", 4, 1000).stage(0, [TaskSpec(duration_ms=2000, shuffle_read_bytes=10)] * 3)
         .stage_executor_metrics("1", 0, jvm_heap=3 * 2**30, jvm_offheap=2**28).end(10_000))
    r = _load(tmp_path, b)
    db = open_db(r.db_path)
    assert r.complete and r.app_name == "DataClassifier" and r.spark_version == "3.5.1"
    assert db.sql("select count(*) from tasks").fetchone()[0] == 3
    assert db.sql("select value from env_config where key='spark.executor.cores'").fetchone()[0] == "4"
    assert db.sql("select jvm_heap_peak from executor_peaks").fetchone()[0] == 3 * 2**30

def test_many_batches_preserve_rows(tmp_path):
    b = EventLogBuilder().executor("1", 4, 0).stage(0, [TaskSpec()] * 25_000).end(1)
    r = _load(tmp_path, b, batch_size=1_000)
    assert open_db(r.db_path).sql("select count(*) from tasks").fetchone()[0] == 25_000

def test_missing_cpu_time_is_null(tmp_path):
    r = _load(tmp_path, EventLogBuilder().executor("1", 4, 0).stage(0, [TaskSpec(cpu_ms=-1)]).end(1))
    assert open_db(r.db_path).sql("select cpu_ns from tasks").fetchone()[0] is None

def test_unknown_events_counted(tmp_path):
    r = _load(tmp_path, EventLogBuilder().raw({"Event": "com.vendor.Custom"}).end(1))
    assert r.unknown_events == 1

def test_incomplete_without_app_end(tmp_path):
    r = _load(tmp_path, EventLogBuilder().executor("1", 4, 0))
    assert r.complete is False

def test_streaming_detected(tmp_path):
    r = _load(tmp_path, EventLogBuilder().raw({"Event": "org.apache.spark.sql.streaming.StreamingQueryListener$QueryStartedEvent"}).end(1))
    assert r.is_streaming

def test_sql_plan_nodes_flattened(tmp_path):
    b = EventLogBuilder().sql(1, [("SortMergeJoin", "SortMergeJoin [id]"), ("FileScan parquet", "FileScan parquet PushedFilters: []")], 0, 5).end(9)
    names = [r[0] for r in open_db(_load(tmp_path, b).db_path).sql("select node_name from sql_plan_nodes").fetchall()]
    assert names == ["SortMergeJoin", "FileScan parquet"]
```

- [ ] **Step 2: Run them**, expect FAIL. **Step 3: Implement.** **Step 4: Run them**, expect PASS. **Step 5: Commit** `feat: load Spark event logs into DuckDB`.

---

### Task 7: Driver/executor log scanner

**Files:**
- Create: `src/emrscope/parse/logscan.py`
- Test: `tests/test_logscan.py`

**Interfaces:**
- Produces:
  - `@dataclass LogMatch(pattern_id: str, count: int, first_line: str, source: str)`. `first_line` is passed through `redact_text` and capped at 500 chars.
  - `PATTERNS: dict[str, re.Pattern]` with these exact ids: `MAX_RESULT_SIZE` (`bigger than spark\.driver\.maxResultSize`), `JAVA_OOM` (`java\.lang\.OutOfMemoryError`), `CONTAINER_MEMORY_KILLED` (`(?i)killed by YARN for exceeding .*memory|exceeding memory limits`), `EXECUTOR_LOST` (`ExecutorLostFailure`), `FETCH_FAILED` (`FetchFailed`), `GC_OVERHEAD` (`GC overhead limit exceeded`), `S3_SLOWDOWN` (`(?i)SlowDown|503 Slow Down`), `NO_SPACE` (`No space left on device`), `STAGE_FAILURE` (`Job aborted due to stage failure`).
  - `scan_logs(paths: Sequence[Path]) -> list[LogMatch]`. Streams `.gz` or plain files line by line and aggregates per (pattern, source).

- [ ] **Step 1: Write a failing test.** Build a `.gz` file with the real line from the spec: `ERROR TaskSetManager: Total size of serialized results of 201 tasks (2.1 GiB) is bigger than spark.driver.maxResultSize (2.0 GiB)`, plus a `Job aborted due to stage failure` line. Assert the ids `{"MAX_RESULT_SIZE", "STAGE_FAILURE"}`, `count == 1`, and `"201 tasks"` in `first_line`. Add a second test with an `ASIA…` key inside a matched line and assert it's redacted.
- [ ] **Step 2: Run it**, expect FAIL. **Step 3: Implement.** **Step 4: Run it**, expect PASS. **Step 5: Commit** `feat: failure-pattern log scanner`.

---

### Task 8: S3 utilities, spark-submit parsing, Serverless collector

**Files:**
- Create: `src/emrscope/collect/base.py`, `collect/s3util.py`, `collect/sparksubmit.py`, `collect/serverless.py`, `tests/helpers/fakeaws.py`, `tests/fixtures/aws/serverless_get_job_run.json`, `tests/fixtures/aws/serverless_get_application.json`
- Test: `tests/test_s3util.py`, `tests/test_sparksubmit.py`, `tests/test_serverless.py`

**Interfaces:**
- Consumes: `Run`, `RunRef`, `RunSummary`, `EventLogSource` (Task 3); `aws_errors` (Task 4).
- Produces:
  - `parse_s3_uri(uri: str) -> tuple[str, str]`. Accepts `s3://`, `s3n://`, `s3a://`.
  - `list_keys(s3, uri: str) -> list[tuple[str, int]]` (key, size), paginated.
  - `download(s3, bucket: str, key: str, dest: Path) -> Path`. Skips if `dest` exists with the same size.
  - `parse_spark_submit_args(args: Sequence[str] | str) -> dict[str, str]`. Handles `--conf k=v`, `--conf=k=v`, `--executor-memory`, `--executor-cores`, `--num-executors` (→ `spark.executor.instances`), `--driver-memory`, `--driver-cores`. Ignores everything else. A string input is split with `shlex.split`.
  - `class Collector(Protocol)`: `list_runs(since: datetime, name_regex: str | None) -> list[RunSummary]`, `describe(ref: RunRef) -> Run`, `download_event_log(run: Run, dest: Path) -> Path | None`, `download_driver_logs(run: Run, dest: Path) -> list[Path]`, `metrics(run: Run) -> dict[str, list[float]]`.
  - `collector_for(platform: Platform, session: boto3.Session) -> Collector` (base.py).
  - `ServerlessCollector(session, clients: dict | None = None)`. `clients` injects fakes in tests (keys `"emr-serverless"`, `"s3"`).
    - `list_runs`: `list_applications` → for each, `list_job_runs(applicationId, createdAtAfter=since)` (paginated) → `RunSummary`, name = job run name or app name.
    - `describe`: `get_job_run` + `get_application`. `declared_conf` = `spark-defaults` applicationConfiguration properties overlaid with `parse_spark_submit_args(sparkSubmitParameters)`. `details` = `{"billed": billedResourceUtilization, "total": totalResourceUtilization, "initial_capacity": app.initialCapacity, "maximum_capacity": app.maximumCapacity, "auto_stop": app.autoStopConfiguration, "architecture": app.architecture, "duration_s": totalExecutionDurationSeconds}`. `log_uri` = `s3MonitoringConfiguration.logUri`. `event_log` = `EventLogSource("s3", [f"{logUri}applications/{app}/jobs/{run}/sparklogs/"], run)` when `logUri` is set, else `None`. `driver_log_uris` = `…/SPARK_DRIVER/stderr.gz` and `stdout.gz`.
    - `download_event_log`: lists the `sparklogs/` prefix and downloads every `eventlog_v2_*/events_*` (or a single file) under `dest`. Returns the `eventlog_v2_*` dir or the file, or `None` if empty.
    - `metrics`: returns `{}` (nothing extra in Phase 1).
  - `FakeClient(responses: dict[str, Any | list[Any] | Exception])`. Calling `client.<op>(**kw)` returns the canned response (or the next item of a list, or raises), and records calls in `.calls`. `get_paginator(op).paginate(**kw)` yields pages from `responses[op]` as a list.

- [ ] **Step 1: Write fixtures** from the shapes in the spec's "real account" section: job run `00gabfevkh3akg17`, state SUCCESS, billed `{"vCPUHour": 1.301, "memoryGBHour": 5.204, "storageGBHour": 0.0}`, `spark-defaults` with `spark.executor.instances: "1"`, `spark.executor.cores: "4"`, `spark.dynamicAllocation.enabled: "false"`, `spark.default.parallelism: "8"`, sparkSubmitParameters `--class com.roche.producer.Main`, logUri `s3://bkt/emr-serverless/logs/Producer/`. App with initialCapacity Driver/Executor 1 × 4 vCPU/16 GB, autoStop 15 min. Use fake ids and bucket names, no real account ids.
- [ ] **Step 2: Write failing tests.**
  - `test_parse_s3_uri_variants`: `s3n://b/k/x` → `("b", "k/x")`.
  - `test_spark_submit_parsing`: `["--class","X","--conf","spark.a=1","--num-executors","3","--executor-memory","8g","app.jar","--foo","bar"]` → `{"spark.a":"1","spark.executor.instances":"3","spark.executor.memory":"8g"}`.
  - `test_serverless_describe`: from the fixtures, checks `run.declared_conf["spark.executor.instances"] == "1"`, `run.details["billed"]["vCPUHour"] == 1.301`, and that `run.event_log.uris[0]` ends with `applications/APP/jobs/RUN/sparklogs/`.
  - `test_serverless_no_monitoring_uri_means_no_event_log`.
  - `test_serverless_download_event_log` uses moto `mock_aws`: put 3 rolling files plus `appstatus_*`, assert 3 files downloaded and the returned path is a dir.
- [ ] **Step 3: Run them**, expect FAIL. **Step 4: Implement.** **Step 5: Run them**, expect PASS. **Step 6: Commit** `feat: serverless collector, S3 utils, spark-submit parsing`.

---

### Task 9: Provisioned collector (S3-first event logs)

**Files:**
- Create: `src/emrscope/collect/provisioned.py`, `tests/fixtures/aws/emr_describe_cluster.json`, `tests/fixtures/aws/emr_list_steps.json`
- Test: `tests/test_provisioned.py`

**Interfaces:**
- Consumes: Task 8 utilities and `Collector` protocol.
- Produces: `ProvisionedCollector(session, clients: dict | None = None)` with clients `"emr"`, `"s3"`, `"cloudwatch"`.
  - `list_runs`: paginate `list_clusters(CreatedAfter=since)`, filter by name regex, then `list_steps` per cluster → one `RunSummary` per step (`ref = j-…/s-…`).
  - `describe(ref)`: `describe_cluster` + `list_steps` (or `describe_step`).
    - `declared_conf` = `spark-defaults` classification overlaid with `parse_spark_submit_args(step.Config.Args)`.
    - `tags` from cluster `Tags`.
    - `details` = `{"instance_groups": [...type, instance_type, market, count...], "instance_collection": InstanceCollectionType, "managed_scaling": bool, "step_concurrency": int, "normalized_instance_hours": int, "cluster_started_at", "cluster_ended_at"}`. Use `describe_cluster` `InstanceGroups`; for fleets, `list_instance_fleets`.
    - `started_at`/`ended_at`/`state`/`state_reason` from the step (for a cluster-only ref, from the cluster).
    - `log_uri` = cluster LogUri, normalised to `s3://`.
    - `driver_log_uris` = `{log_uri}{cluster}/steps/{step}/stderr.gz` and `stdout.gz`.
    - `yarn_app_id`: download step `stderr.gz` and take the first `application_\d+_\d+`. If that fails, take the single `containers/application_*` prefix. Otherwise `None`.
    - `event_log`: if `spark.eventLog.dir` in `declared_conf` starts with `s3`, then `EventLogSource("s3", [f"{dir}/{yarn_app_id}"], yarn_app_id)`. Else if cluster ended < 30 days ago and Task 1 found persistent UI works, `EventLogSource("persistent_ui", [cluster_arn], yarn_app_id)`. Else `None`.
  - `download_event_log`: for `s3`, try `<uri>` as a single object, then `<dir>/eventlog_v2_<appid>/` as rolling. For `persistent_ui`, delegate to Task 9b.
  - `metrics(run)`: `cloudwatch.get_metric_data` for `AWS/ElasticMapReduce` `ContainerPending` and `YARNMemoryAvailablePercentage`, dimension `JobFlowId`, Period 300, over the run window → `{"ContainerPending": [...], "YARNMemoryAvailablePercentage": [...]}`. Returns `{}` on `AccessDenied` (logged as a note, not fatal).

- [ ] **Step 1: Write fixtures** mirroring the spec's real cluster: emr-7.13.0, 1 MASTER + 1 CORE `r8g.xlarge` ON_DEMAND, `ris_dp_component` tag, spark-defaults from the spec (`spark.executor.instances "1"`, `spark.driver.maxResultSize "2g"`, no `spark.eventLog.dir`), a FAILED step with the spark-submit args, LogUri `s3n://bkt/emr/logs/DataClassifierRwd/`. Fake ids.
- [ ] **Step 2: Write failing tests.**
  - `test_describe_merges_conf_and_tags`.
  - `test_yarn_app_id_from_step_stderr` (moto S3 holds `stderr.gz` containing `Submitted application application_1797386019755_0001`).
  - `test_no_s3_eventlog_dir_and_no_persistent_ui_means_none`.
  - `test_s3_eventlog_dir_located` (conf has `spark.eventLog.dir=s3://bkt/sparklogs`).
  - `test_metrics_access_denied_returns_empty`.
  - `test_list_runs_one_summary_per_step`.
- [ ] **Step 3: Run them**, expect FAIL. **Step 4: Implement.** **Step 5: Run them**, expect PASS. **Step 6: Commit** `feat: provisioned EMR collector`.

### Task 9b: Persistent app UI fallback (only if Task 1 said it works)

**Files:** Create `src/emrscope/collect/persistent_ui.py`; Test `tests/test_persistent_ui.py`.

**Interfaces:** `fetch_event_log_via_persistent_ui(emr_client, http: requests.Session, cluster_arn: str, app_id: str, dest: Path, timeout_s: int = 180) -> Path | None`, implementing exactly the URL flow recorded in `docs/spikes/persistent-ui.md`. It unzips into `dest` and returns the file or rolling dir. Any HTTP or API failure → `None` plus a `logging.warning`. If the spike found Serverless `get_dashboard_for_job_run` works too, add `fetch_event_log_via_serverless_dashboard(...)` with the same contract and wire it into `ServerlessCollector.event_log` when `logUri` is absent.

- [ ] Tests: use `FakeClient` for EMR and the `responses`-style stub `requests_mock` (add as a dev dep). Cover the happy path (zip unpacked, path returned), status never ATTACHED (→ None, no hang beyond `timeout_s`, injected sleep), and HTTP 403 (→ None).
- [ ] Implement, run tests until they pass, then commit `feat: event-log fallback via EMR persistent app UI`.
- [ ] **If the spike failed:** skip this task. Instead, provisioned `event_log` stays `None` without S3, and Task 14's doctor fix text is the only route. Note this in `docs/spikes/persistent-ui.md`.

---

### Task 10: Rule framework and resource rules

**Files:**
- Create: `src/emrscope/rules/base.py`, `src/emrscope/rules/resource.py`, `src/emrscope/rules/__init__.py` (imports all rule modules so they register)
- Test: `tests/test_rules_resource.py`, `tests/rules_helpers.py`

**Interfaces:**
- Produces (base.py):
  - `class Severity(StrEnum): CRITICAL="critical"; WARNING="warning"; INFO="info"`
  - `@dataclass Finding(rule_id: str, category: str, severity: Severity, title: str, detail: str, recommendation: str, evidence: dict[str, Any] = {}, config_changes: dict[str, str] = {}, stage_id: int | None = None)`
  - `@dataclass AnalysisContext(run: Run, conf: dict[str, str], db: duckdb.DuckDBPyConnection | None, log_matches: list[LogMatch], metrics: dict[str, list[float]], thresholds: dict[str, float])`. Helpers: `conf_int(key, default)`, `conf_bool(key, default)`, `conf_mem_mb(key, default_mb)`.
  - `rule(id: str, category: str, needs_db: bool = True)` decorator that registers `fn(ctx) -> list[Finding]` in `REGISTRY`.
  - `run_rules(ctx) -> tuple[list[Finding], list[str]]`. Skips `needs_db` rules when `ctx.db is None`; one rule raising doesn't stop the others (the error string goes in the second list). Sorts by severity, then rule_id.
- Test helper `tests/rules_helpers.py`: `ctx_from(builder: EventLogBuilder, tmp_path, conf: dict | None = None, log_matches=(), metrics=None, run=None) -> AnalysisContext`. It loads via Task 6, sets `conf` = event-log env overlaid with `conf`, `thresholds` = `DEFAULT_THRESHOLDS`, and uses a dummy provisioned `Run`.
- Resource rules (category `"resource"`). "Executor memory" = `conf_mem_mb("spark.executor.memory", 1024)`:
  - **R001 memory_overprovisioned** (WARNING): `max(jvm_heap_peak)/executor_memory < mem_util_low`. config_changes `spark.executor.memory = f"{ceil(peak_mb*1.3/1024)}g"`. Skip when `executor_peaks` is empty.
  - **R002 memory_pressure** (WARNING): peak ratio `> mem_util_high` OR total `disk_spill > 0`. Evidence includes the spill bytes.
  - **R003 low_cpu_efficiency** (WARNING): `sum(cpu_ns)/1e6 / sum(run_ms) < cpu_eff_low` over tasks with non-NULL cpu_ns. Skip if none.
  - **R004 idle_slots** (WARNING): slot utilisation = `sum(finish_ms-launch_ms) / sum(cores * (coalesce(removed_ms, app.end_ms) - added_ms))` `< slot_util_low`. Skip when app duration `< min_app_duration_ms`.
  - **R005 high_gc** (WARNING): `sum(gc_ms)/sum(run_ms) > gc_ratio_high`.
  - **R006 under_parallelism** (CRITICAL): dynamic allocation off AND `spark.executor.instances <= static_executors_max` AND some stage has `num_tasks > queued_task_factor * total_slots` (total_slots = instances × executor cores). config_changes `spark.dynamicAllocation.enabled=true` and `spark.executor.instances` = `ceil(max_stage_tasks / (cores*2))`, capped at 50. Detail names the biggest stage and its task count.

- [ ] **Step 1: Write failing tests.** One fires-case and one quiet-case per rule. For example:

```python
def test_r006_fires_on_real_config_shape(tmp_path):
    b = EventLogBuilder().executor("1", 4, 0, 600_000).stage(3, [TaskSpec(duration_ms=5000)] * 201).end(600_000)
    ctx = ctx_from(b, tmp_path, conf={"spark.dynamicAllocation.enabled": "false", "spark.executor.instances": "1", "spark.executor.cores": "4"})
    f = [x for x in run_rules(ctx)[0] if x.rule_id == "R006"]
    assert f and f[0].severity == Severity.CRITICAL and "201" in f[0].detail
    assert f[0].config_changes["spark.dynamicAllocation.enabled"] == "true"

def test_r001_overprovisioned(tmp_path):
    b = EventLogBuilder().executor("1", 4, 0).stage(0, [TaskSpec()]).stage_executor_metrics("1", 0, jvm_heap=4 * 2**30, jvm_offheap=0).end(1)
    ctx = ctx_from(b, tmp_path, conf={"spark.executor.memory": "20g"})
    f = next(x for x in run_rules(ctx)[0] if x.rule_id == "R001")
    assert f.config_changes["spark.executor.memory"] == "6g"

def test_rules_skip_when_cpu_missing(tmp_path):
    b = EventLogBuilder().executor("1", 4, 0).stage(0, [TaskSpec(cpu_ms=-1)] * 5).end(1)
    findings, errors = run_rules(ctx_from(b, tmp_path))
    assert not errors and not [x for x in findings if x.rule_id == "R003"]

def test_failing_rule_does_not_stop_others(tmp_path, monkeypatch): ...  # register a raising rule; assert error recorded and other findings still returned
```

- [ ] **Step 2: Run them**, expect FAIL. **Step 3: Implement.** **Step 4: Run them**, expect PASS. **Step 5: Commit** `feat: rule framework and resource rules`.

---

### Task 11: Skew and partitioning rules

**Files:** Create `src/emrscope/rules/skew.py`; Test `tests/test_rules_skew.py`.

**Interfaces:** Consumes Task 10. Category `"skew"`. Each is evaluated per stage over successful tasks of the latest attempt, reporting at most the 5 worst stages, each with `stage_id`:
- **S001 task_duration_skew** (WARNING): stage with `>= skew_min_tasks` tasks, `max(run_ms)/median(run_ms) > skew_ratio`, `max(run_ms) > skew_min_ms`. Evidence: max, median, p95, straggler count (tasks > 3× median). Recommendation: enable AQE skew join (`spark.sql.adaptive.skewJoin.enabled=true`), salt hot keys, or repartition on a higher-cardinality key.
- **S002 shuffle_read_skew** (WARNING): same ratio on `shuffle_read_bytes`, with `max > shuffle_skew_min_bytes`.
- **S003 oversized_partitions** (WARNING): `median(input_bytes + shuffle_read_bytes) > partition_bytes_high`. config_changes `spark.sql.shuffle.partitions` = `ceil(stage_total_bytes / (128 MiB))`.
- **S004 tiny_tasks** (INFO): stage with `>= tiny_task_min_tasks` tasks and `median(run_ms) < tiny_task_ms`. Recommendation: fewer partitions / AQE coalesce (`spark.sql.adaptive.coalescePartitions.enabled=true`).
- **S005 spill** (WARNING): stage `sum(disk_spill) > 0`. Evidence: memory and disk spill bytes.
- **S006 default_shuffle_partitions** (INFO): `spark.sql.shuffle.partitions` unset or `"200"` AND `spark.sql.adaptive.enabled == "false"` AND some stage with exactly 200 tasks has median shuffle-read outside `[partition_bytes_low, partition_bytes_high]`.
- **S007 small_output_files** (WARNING): a stage with `>= small_file_min_tasks` tasks having `output_bytes > 0` and median `output_bytes < small_file_bytes`. Recommendation: `coalesce`/`repartition` before write, or `spark.sql.files.maxRecordsPerFile`; AQE `advisoryPartitionSizeInBytes`.

- [ ] **Step 1: Write failing tests.** At minimum:
  - S001: 20 tasks of 1s plus one of 120s fires, with `stage_id` set. Ratio 5 with max 30s stays quiet (below `skew_min_ms`).
  - S003 fires for medians of 1 GiB.
  - S004: 300 tasks of 50ms fires.
  - S006 needs AQE off; with AQE on it's quiet.
  - S007: 60 tasks writing 1 MiB fires.
  - The top-5 cap: 8 skewed stages yield 5 findings.
- [ ] **Step 2: Run them**, expect FAIL. **Step 3: Implement** with DuckDB `median()`/`quantile_cont()`. **Step 4: Run them**, expect PASS. **Step 5: Commit** `feat: skew and partitioning rules`.

---

### Task 12: Config-lint and SQL-plan rules

**Files:** Create `src/emrscope/rules/config_lint.py`, `src/emrscope/rules/sqlplan.py`; Modify `src/emrscope/rules/base.py` (`run_rules` gets a `SUPPRESSES: dict[str, set[str]] = {"R006": {"C005"}}` post-filter); Test `tests/test_rules_config.py`, `tests/test_rules_sqlplan.py`.

**Interfaces:** Consumes Task 10. Config rules use `needs_db=False` (they run in reduced mode too). Category `"config"`:
- **C001 too_many_executor_cores** (WARNING): `spark.executor.cores > executor_cores_max`.
- **C002 low_memory_overhead** (WARNING): `spark.executor.memoryOverhead` set and `< max(384, overhead_min_fraction × executor_memory_mb)`.
- **C003 aqe_disabled** (WARNING): `spark.sql.adaptive.enabled == "false"`. config_changes `{"spark.sql.adaptive.enabled": "true"}`.
- **C004 java_serializer** (INFO): `spark.serializer` unset or JavaSerializer. config_changes `spark.serializer=org.apache.spark.serializer.KryoSerializer`.
- **C005 dynamic_allocation_off** (INFO): `spark.dynamicAllocation.enabled == "false"` and `spark.executor.instances` set. Suppressed when R006 fired (`run_rules` drops C005 if R006 is present).
- **C006 low_default_parallelism** (WARNING): `spark.default.parallelism < 2 × instances × executor cores`. Also fires when the value is `<= 8` and instances is unset.
- **C007 serverless_preinit_idle** (INFO, Serverless only): `details.initial_capacity` has workerCount > 0 and `auto_stop.idleTimeoutMinutes >= 15`. Detail: pre-initialized workers are billed while the app is started; recommend a lower idleTimeout or no pre-init for batch schedules.

SQL-plan rules (category `"sql"`, `needs_db=True`, over `sql_plan_nodes`):
- **Q001 cartesian_join** (CRITICAL): node `CartesianProduct` or `BroadcastNestedLoopJoin`.
- **Q002 smj_without_aqe** (INFO): any `SortMergeJoin` and AQE disabled. Recommendation: enable AQE so small sides convert to broadcast at runtime; or raise `spark.sql.autoBroadcastJoinThreshold`.
- **Q003 scan_without_pushdown** (WARNING): `FileScan` node whose simple_string contains both `PushedFilters: []` and `PartitionFilters: []`. Evidence: the table/location fragment from simple_string (truncated to 200 chars).
- **Q004 row_based_format** (INFO): `FileScan csv|json|text`.

- [ ] **Step 1: Write failing tests.** One fires-case and one quiet-case per rule. For C006, also check the real config (`default.parallelism=8`, 1 × 4 cores) fires. For C005, check it's suppressed when R006 fires. For C007, use the Serverless fixture `Run` from Task 8.
- [ ] **Step 2: Run them**, expect FAIL. **Step 3: Implement.** **Step 4: Run them**, expect PASS. **Step 5: Commit** `feat: config lint and SQL plan rules`.

---

### Task 13: Timeline, failure and contention rules

**Files:** Create `src/emrscope/rules/timeline.py`, `rules/failures.py`, `rules/contention.py`; Test `tests/test_rules_timeline.py`, `tests/test_rules_failures.py`, `tests/test_rules_contention.py`.

**Interfaces:** Consumes Task 10 and `LogMatch` (Task 7).
- **T001 driver_bound** (WARNING, category `"timeline"`): the fraction of `[first executor added, app end]` with no task running is `> driver_idle_fraction`, for apps longer than `min_app_duration_ms`. Compute the union of task intervals as below. Recommendation: look for `collect()`, `toPandas()`, driver-side loops, or large file listings, and move the work to executors.

```python
# merge sorted (launch_ms, finish_ms) intervals; busy = total merged length
busy, cur_s, cur_e = 0, None, None
for s, e in intervals_sorted:
    if cur_e is None or s > cur_e: busy += (cur_e - cur_s) if cur_e else 0; cur_s, cur_e = s, e
    else: cur_e = max(cur_e, e)
busy += (cur_e - cur_s) if cur_e else 0
```

- **T002 retries** (WARNING, `"timeline"`): any stage with `attempt_id > 0`, or failed tasks. Evidence: counts and the top 3 `end_reason`/`failure_reason` values.
- **F001 failure_root_cause** (CRITICAL, category `"failure"`, `needs_db=False`): one finding per matched failure pattern, in this priority order: `MAX_RESULT_SIZE, JAVA_OOM, CONTAINER_MEMORY_KILLED, NO_SPACE, GC_OVERHEAD, FETCH_FAILED, EXECUTOR_LOST, S3_SLOWDOWN`. `STAGE_FAILURE` alone yields a generic "job aborted" finding only if nothing more specific matched. Fixed recommendation text for each id (e.g. `MAX_RESULT_SIZE`: "The driver collected more than spark.driver.maxResultSize (current: {value}). Avoid collect()/toPandas()/large broadcast of results; write results to S3 instead. Raising the limit only moves the failure to driver OOM."). Evidence includes the redacted `first_line`.
- **F002 large_results_to_driver** (WARNING, `"failure"`): a stage with `sum(result_size) > result_size_high_bytes`. Fires even on successful runs, as an early warning.
- **K001 executor_startup_delay** (WARNING, category `"contention"`): first `added_ms` − app `start_ms` `> executor_startup_delay_ms`.
- **K002 executors_below_requested** (WARNING, `"contention"`): requested = `spark.executor.instances` if dynamic allocation is off, else `spark.dynamicAllocation.maxExecutors` (if set). Max concurrent executors (sweep over added/removed) `< requested` while a stage with `num_tasks > slots` was running.
- **K003 yarn_pending_containers** (WARNING, `"contention"`, `needs_db=False`): `metrics["ContainerPending"]` has ≥ 2 datapoints `> 0`. Detail: the job waited on YARN capacity, which is cluster contention, not job inefficiency.

- [ ] **Step 1: Write failing tests.** At minimum:
  - T001: tasks busy for 2 min of a 10-min app fires; busy 9 of 10 stays quiet.
  - F001: with `MAX_RESULT_SIZE` + `STAGE_FAILURE` matches and conf `spark.driver.maxResultSize=2g`, exactly one F001 fires, for MAX_RESULT_SIZE, and the recommendation contains `"2g"`.
  - F002 fires for 201 tasks × 11 MB result_size.
  - K001 fires for an executor added at 200s.
  - K003 fires for `[0, 3, 5]` and stays quiet for `[0, 0, 1]`.
  - F001 and K003 run with `db=None`.
- [ ] **Step 2: Run them**, expect FAIL. **Step 3: Implement.** **Step 4: Run them**, expect PASS. **Step 5: Commit** `feat: timeline, failure and contention rules`.

---

### Task 14: Analyze orchestrator, doctor, and report

**Files:** Create `src/emrscope/analyze.py`, `src/emrscope/doctor.py`, `src/emrscope/report.py`; Test `tests/test_analyze.py`, `tests/test_doctor.py`, `tests/test_report.py`.

**Interfaces:**
- Consumes: everything above.
- Produces:
  - `@dataclass AnalysisResult(run: Run, findings: list[Finding], log_matches: list[LogMatch], deep: bool, event_log: LoadResult | None, notes: list[str], rule_errors: list[str], unsupported_reason: str | None, effective_conf: dict[str, str])`
  - `analyze(ref: RunRef, collector: Collector, config: Config, cache_dir: Path, refresh: bool = False, progress: Callable[[str], None] = lambda s: None) -> AnalysisResult`. Steps, each reported through `progress`:
    1. `run = collector.describe(ref)`.
    2. If `run.event_log`: download to `cache_dir/eventlog/`. Reuse `cache_dir/events.duckdb` if present and not `refresh`, else `load_event_log`.
    3. `effective_conf` = `declared_conf` overlaid with `env_config`.
    4. Download driver logs → `scan_logs`.
    5. `metrics = collector.metrics(run)`.
    6. Build `AnalysisContext` and run `run_rules`.
    7. Notes: `"event log incomplete"` if `not complete`; `"deep analysis unavailable: <doctor fix>"` if there's no event log.
    8. `unsupported_reason` for streaming or a non-3.x Spark version. In that case only `needs_db=False` rules run.
    9. `effective_conf` is stored redacted.
  - `@dataclass Check(name: str, ok: bool, message: str, fix: str | None)`; `run_doctor(run: Run) -> list[Check]`:
    - provisioned: `LogUri set`; `event logs on S3` (fix: `Add to spark-defaults: spark.eventLog.dir=s3://<your-log-bucket>/sparklogs/ and spark.history.fs.logDirectory=s3://<your-log-bucket>/sparklogs/`); `persistent UI window` (ok if the cluster ended < 30 days ago).
    - serverless: `S3 monitoring logUri set` (fix: `Set monitoringConfiguration.s3MonitoringConfiguration.logUri on the job run or application`); `managed persistence enabled`.
  - `render(result: AnalysisResult, console: rich.console.Console) -> None`. Sections, in order:
    1. Header (ref, platform, name, state, duration, Spark version, deep/reduced).
    2. Notes / unsupported banner.
    3. "Failure root cause" (F-category findings).
    4. Findings table (severity, rule, title, stage, key evidence).
    5. "Recommended config changes": merged `config_changes`, last-writer by severity order, rendered as a `spark-defaults` block.
  - `to_json(result) -> str`. Uses `dataclasses.asdict`, ISO datetimes, `indent=2`.

- [ ] **Step 1: Write failing tests.**
  - `test_analyze_deep_with_fake_collector`: the fake collector's `download_event_log` writes an `EventLogBuilder` log matching the real shape (1 executor × 4 cores, a 201-task stage with 11 MB results, no ApplicationEnd), and driver logs contain the maxResultSize line. Assert: `deep`; rule ids include `{"F001", "F002", "R006", "C006"}`; `"event log incomplete"` in notes.
  - `test_analyze_reduced_without_event_log`: `event_log=None`. Assert: `not deep`, only `needs_db=False` rules ran, and a note includes `spark.eventLog.dir=s3://`.
  - `test_analyze_reuses_cached_db`: the second call doesn't call `load_event_log` (monkeypatch counter).
  - `test_analyze_streaming_unsupported`.
  - `test_effective_conf_redacted`.
  - `test_doctor_provisioned_without_s3_eventlog` checks the fix text.
  - `test_render_contains_sections`: render to `Console(record=True)`, `export_text()` contains "Failure root cause" and "spark.dynamicAllocation.enabled".
  - `test_to_json_roundtrip`: `json.loads` works and `findings[0]["rule_id"]` exists.
- [ ] **Step 2: Run them**, expect FAIL. **Step 3: Implement.** **Step 4: Run them**, expect PASS. **Step 5: Commit** `feat: analysis orchestrator, doctor checks, terminal/JSON report`.

---

### Task 15: CLI

**Files:** Create `src/emrscope/cli.py`, `src/emrscope/data/iam-policy.json`; Test `tests/test_cli.py`.

**Interfaces:**
- Consumes: Task 4 (`make_session`, `aws_errors`, `AuthError`), Task 8 (`collector_for`), Task 14.
- Produces the `typer` app `app`. Global options on every AWS command: `--profile/-p` (env `AWS_PROFILE`), `--region/-r`.
  - `emrscope runs list [--platform all|provisioned|serverless] [--since 7d] [--name REGEX]`: a rich table of ref, name, state, start, duration. `--since` accepts `Nd|Nh`.
  - `emrscope analyze REF [--json] [--refresh]` and `emrscope analyze --latest --name REGEX [--platform …]`. The latter picks the newest `RunSummary` matching the name.
  - `emrscope doctor REF`: a checks table. Exit 1 if any check fails.
  - `emrscope iam-policy`: prints the bundled JSON with read-only actions `elasticmapreduce:Describe*`, `elasticmapreduce:List*`, `elasticmapreduce:CreatePersistentAppUI`, `elasticmapreduce:DescribePersistentAppUI`, `elasticmapreduce:GetPersistentAppUIPresignedURL`, `emr-serverless:Get*`, `emr-serverless:List*`, `s3:GetObject`, `s3:ListBucket`, `cloudwatch:GetMetricData`, `sts:GetCallerIdentity`.
  - `emrscope config init`: writes `./emrscope.yaml` with all `DEFAULT_THRESHOLDS` and comments. Refuses to overwrite without `--force`.
  - Exit codes: 0 ok; 1 generic error; 2 `AuthError` (message only, to stderr, no traceback); 3 run not found (`ResourceNotFoundException`, or `InvalidRequestException` for an unknown cluster/step).
  - The `progress` callback drives a `rich` status spinner.

- [ ] **Step 1: Write failing tests** with `typer.testing.CliRunner` and a monkeypatched `collector_for` returning fakes:
  - `test_analyze_auth_expired_exit_2`: the fake raises `ClientError ExpiredToken` from `describe`. Assert exit code 2, stdout+stderr contains `aws sso login --profile dca`, and no `Traceback`.
  - `test_analyze_json_output`.
  - `test_runs_list_table`.
  - `test_latest_picks_newest`.
  - `test_iam_policy_valid_json`.
  - `test_config_init_no_overwrite`.
  - `test_bad_ref_message`: exit 1, message from `parse_run_ref`.
- [ ] **Step 2: Run them**, expect FAIL. **Step 3: Implement.** **Step 4: Run them**, expect PASS, then run the whole suite `uv run pytest -q`, expect all PASS. **Step 5: Commit** `feat: emrscope CLI`.

---

### Task 16: Local results + FastAPI backend + `emrscope ui`

User request (2026-12-16): clicking an execution in the UI shows its report. Pulled forward from Phase 3.

**Files:** Create `src/emrscope/results.py`, `src/emrscope/api/__init__.py`, `src/emrscope/api/app.py`, `src/emrscope/api/charts.py`; Modify `src/emrscope/analyze.py` (save the result at the end), `src/emrscope/cli.py` (add `ui`), `pyproject.toml` (add `fastapi`, `uvicorn`; dev `httpx`); Test `tests/test_results.py`, `tests/test_api.py`.

**Interfaces:**
- Consumes: Task 14 `analyze`, `AnalysisResult`, `to_json`; Task 15 session/collector wiring; Task 4 `AuthError`.
- Produces:
  - `save_result(result: AnalysisResult, cache_dir: Path) -> Path`. Writes `cache_dir/result.json` (via `to_json`) and adds `analysed_at`.
  - `load_result(run_key: str) -> dict | None`
  - `list_results() -> list[dict]`. One summary per `~/.emrscope/cache/*/result.json`: `{run_key, ref, name, platform, state, analysed_at, counts: {critical, warning, info}}`.
  - `chart_data(cache_dir: Path) -> dict` (charts.py). From `events.duckdb` if present, else `{}`. Keys:
    - `stages`: list of `{stage_id, attempt, name, submit_ms, complete_ms, num_tasks}`
    - `executor_timeline`: `[{t_ms, executors}]` step series
    - `task_distribution`: for the 5 longest stages, `{stage_id, quantiles: {p0, p25, p50, p75, p95, p100} of run_ms, shuffle_read p50/p100}`
    - `concurrency`: `[{t_ms, running_tasks}]` downsampled to ≤ 500 points
  - FastAPI `create_app(cache_root: Path | None = None) -> FastAPI` with:
    - `GET /api/profiles` → `{"profiles": boto3.Session().available_profiles, "default_region": …}`
    - `GET /api/runs?profile=&region=&platform=all|provisioned|serverless&since=7d&name=` → `RunSummary` list (live AWS discovery) with `analysed: bool` and `counts` merged from `list_results()`
    - `GET /api/results` → `list_results()`
    - `GET /api/results/{run_key}` → `{"result": load_result(...), "charts": chart_data(...)}`, or 404
    - `POST /api/analyze` body `{ref, profile, region, refresh}` → `{"job_id"}`. Runs `analyze` in a `ThreadPoolExecutor(max_workers=2)`; a second request for the same ref while one is running returns the existing job_id.
    - `GET /api/jobs/{job_id}` → `{"status": "running"|"done"|"error", "progress": [str], "run_key", "error", "hint"}`
    - `AuthError` anywhere → HTTP 401 `{"error": str(e), "hint": "aws sso login --profile <p>"}`
    - Static: serves `emrscope/web/` (built SPA) at `/`, with SPA fallback to `index.html`
  - CLI `emrscope ui [--port 8765] [--no-browser]`. uvicorn bound to **127.0.0.1 only**; opens the browser unless `--no-browser`.

- [ ] **Step 1: Write failing tests** with `fastapi.testclient.TestClient` and monkeypatched collector/analyze:
  - `test_runs_marks_analysed`: one saved result → that run has `analysed: True` and counts.
  - `test_results_detail_404_and_200`.
  - `test_analyze_job_lifecycle`: POST → poll until `done` → `run_key` resolves in `/api/results/{key}`.
  - `test_duplicate_analyze_returns_same_job`.
  - `test_auth_error_is_401_with_hint`.
  - `test_chart_data_from_builder_log`: uses `EventLogBuilder` and asserts the keys and `len(concurrency) <= 500`.
  - `test_server_binds_localhost` (assert the uvicorn config host == "127.0.0.1").
- [ ] **Step 2: Run them**, expect FAIL. **Step 3: Implement.** **Step 4: Run them**, expect PASS. **Step 5: Commit** `feat: local results and dashboard API`.

---

### Task 17: React UI — job browser and per-execution report

**Files:** Create `frontend/` (Vite + React + TypeScript + React Router + Recharts + vitest + @testing-library/react). Configure `vite.config.ts` with `build.outDir = "../src/emrscope/web"` and a dev proxy `/api → http://127.0.0.1:8765`. Modify `pyproject.toml` so the wheel includes `src/emrscope/web/**`, and `.gitignore` to ignore `src/emrscope/web/` (built artefact); add `Makefile` target `ui-build` (`cd frontend && npm ci && npm run build`).

Before writing chart code, load the `dataviz` skill and follow it for colours, chart forms and stat tiles.

**Interfaces:**
- Consumes: Task 16 endpoints, exactly as specified there.
- Produces:
  - `frontend/src/api.ts`: typed fetchers `getProfiles`, `getRuns(params)`, `getResults`, `getResult(runKey)`, `startAnalyze(body)`, `getJob(id)`. Mirror the Python types (`Finding`, `AnalysisResult`, `RunSummary`) in `types.ts`. Any 401 throws `AuthRequiredError(hint)`.
  - **Route `/` — Job browser:**
    - Profile and region selectors (remembered in localStorage).
    - Platform tabs (All / Provisioned / Serverless); filters for name, `since` (1d/7d/30d) and state.
    - Table columns: name, ref, state badge, start, duration, analysed badge with critical/warning counts.
    - **Clicking a row**: if analysed, open `/runs/:runKey`. If not, show an "Analyse" button that starts the job, polls `getJob` every 1.5 s showing progress lines, then navigates to the report.
    - "Re-analyse" action on analysed rows (`refresh: true`).
    - A 401 shows a banner with the `aws sso login --profile …` hint.
  - **Route `/runs/:runKey` — Execution report:**
    - Header: name, ref, platform, state, duration, Spark version, deep/reduced badge.
    - Notes / unsupported banner.
    - "Failure root cause" card (F-findings, evidence line in monospace).
    - Findings grouped by severity, each expandable to show detail, recommendation and an evidence table.
    - "Recommended config changes" as a `spark-defaults` code block with a copy button.
    - Charts: stage timeline (horizontal bars by submit→complete), running tasks over time with an executors step line, task-duration quantile chart for the top stages.
    - Effective config table (redacted, searchable).
    - Reduced analyses hide the charts section and show the doctor fix.
- [ ] **Step 1: Write failing vitest tests:**
  - `JobBrowser.test.tsx`: renders rows from mocked `getRuns`; clicking an analysed row navigates to `/runs/<key>`; clicking Analyse on an unanalysed row calls `startAnalyze` and, after a mocked `done`, navigates.
  - `RunReport.test.tsx`: given a fixture result (F001 MAX_RESULT_SIZE + R006), shows "Failure root cause", the recommendation text and `spark.dynamicAllocation.enabled=true` in the config block; a reduced result hides the charts and shows the doctor fix.
  - `api.test.ts`: a 401 maps to `AuthRequiredError`.
- [ ] **Step 2: Run** `cd frontend && npx vitest run`, expect FAIL. **Step 3: Implement.** **Step 4: Run them**, expect PASS. Then `npm run build` and `uv run emrscope ui --no-browser`; `curl -s localhost:8765/ | grep -q '<div id="root">'` succeeds.
- [ ] **Step 5: Commit** `feat: dashboard job browser and execution report`.

---

### Task 18: End-to-end verification against real runs

No new code unless defects are found. Fix any defects TDD-style in the owning task's files.

- [ ] **Step 1:** The user logs in with a named profile (`aws sso login --profile <p>`). Never use inline keys.
- [ ] **Step 2:** `uv run emrscope runs list -p <p> -r eu-central-1 --since 7d`. Expect: `dataClassifierRwd`/`Cs` steps and Serverless job runs listed.
- [ ] **Step 3:** `uv run emrscope analyze -p <p> -r eu-central-1 <serverless-app>/<job-run>` for the spec's Serverless run. Expect: deep analysis, R006 and C006 present, C007 present, completes in < 3 minutes for ~350 MB of logs. Record the parse time.
- [ ] **Step 4:** `uv run emrscope analyze … <cluster>/<step>` for the spec's failed provisioned step. Expect: F001 MAX_RESULT_SIZE with "201 tasks". Deep analysis if Task 9b worked; otherwise reduced, with the doctor note. R006/C006 present from declared config.
- [ ] **Step 5:** `uv run emrscope doctor … <cluster>/<step>`. Expect: "event logs on S3" failing with the exact fix text.
- [ ] **Step 6:** `uv run emrscope ui -p <p>` → in the browser, pick the profile, find both runs, click → Analyse → the report renders with findings, config block and charts (Serverless) / doctor fix (provisioned, if reduced). Click again → opens the saved report without re-analysing.
- [ ] **Step 7:** Write findings vs expectations into `docs/verification/phase1.md` and commit `docs: phase 1 verification results`.

---

### Task 19: Visual diagnosis — finding charts, run timeline, Jobs/Stages/Executors tabs, stage drill-down

User request (2026-12-16): "add charts and graphs and make the diagnosis visual". The layout sketched with the user was approved as-is. Data source (user decision): **save small summary tables with each result; query per-task detail on demand from the cached `events.duckdb`**. When the cache is gone, the drill-down says "Re-analyse to see task detail". Before writing any chart code, load the `dataviz` skill and follow it.

**Files:**
- Create `src/emrscope/summaries.py` and `src/emrscope/api/drilldown.py`.
- Create these frontend files: `components/HealthTiles.tsx`, `components/DiagnosisCard.tsx`, `charts/finding/*.tsx` (one small chart per evidence shape), `charts/RunTimeline.tsx`, `components/tabs/{JobsTab,StagesTab,ExecutorsTab}.tsx`, `components/StageDrilldown.tsx`.
- Modify:
  - `parse/schema.py` and `parse/loader.py`: add a `job_stages(job_id, stage_id)` table, filled from the `Stage IDs` field of `SparkListenerJobStart`.
  - `analyze.py`: compute the summaries when a DB is present.
  - `AnalysisResult` gains `summaries: dict`, with default `{}`.
  - `report.py` `to_json` includes it.
  - `api/app.py`: new routes.
  - `frontend/src/{types,api}.ts` and `RunReport.tsx`.
- Tests: `tests/test_summaries.py`, `tests/test_drilldown.py`, plus vitest specs for DiagnosisCard, StagesTab and StageDrilldown.

**Interfaces:**
- `summaries(con) -> dict`. It runs in `analyze()` after the load, so a run's summaries come from its own DB. Every query uses a full `order by`, so the output is deterministic. It returns these keys:
  - `health`:
    `{duration_ms, jobs, stages, tasks, failed_tasks, executors_peak, cpu_efficiency, slot_utilisation, gc_ratio, spill_bytes, shuffle_read_bytes, input_bytes}`.
    Reuse the same formulas R003, R004 and R005 use, so the tiles match the findings.
  - `jobs`: one row per job:
    `{job_id, submit_ms, end_ms, duration_ms, succeeded, stage_ids:[…], tasks, failed_tasks}`.
  - `stages`: one row per stage, latest attempt only:
    `{stage_id, attempt, name, submit_ms, complete_ms, duration_ms, tasks, failed_tasks, input_bytes, output_bytes, shuffle_read_bytes, shuffle_write_bytes, spill_bytes (memory+disk), gc_ratio, cpu_efficiency, median_task_ms, max_task_ms, skew_ratio (max/median, null if median 0)}`.
  - `executors`: one row per executor:
    `{executor_id, host, cores, added_ms, removed_ms, removed_reason, tasks, failed_tasks, task_ms, gc_ms, cpu_efficiency, shuffle_read_bytes, shuffle_write_bytes, jvm_heap_peak, executor_memory_mb}`.
    `executor_memory_mb` comes from `spark.executor.memory` in `env_config`.
  - **Size cap:** at most 2,000 stage rows and 2,000 executor rows. When a list is cut, set `truncated: true` beside it.
- Drill-down routes. All of them follow the Task 16 path-safety and Host rules (and the custom-header rule, if the fix wave added one). They return 404 `{"error": "Re-analyse to see task detail"}` when `events.duckdb` is missing.
  - `GET /api/results/{run_key}/stages/{stage_id}` returns:
    - `histogram`: 30 bins of `run_ms`, shaped `{bins: [{lo, hi, count}]}`;
    - `scatter`: at most 2,000 points `{run_ms, input_or_shuffle_bytes}`, deterministic sample (every k-th task by task_id), plus `sampled: bool`;
    - `slowest`: the 20 slowest tasks `{task_id, index, attempt, executor_id, host, run_ms, gc_ms, input_bytes, shuffle_read_bytes, shuffle_write_bytes, spill_bytes, failed, end_reason}`.
  - All aggregation happens in DuckDB. Never fetch all task rows into Python.
- **Finding charts.** Each finding card draws a chart from its own `evidence` (plus `summaries` where needed). The mapping lives in `DiagnosisCard` (rule → chart). When a rule has no mapping, or its evidence is missing, the card shows text only. Mapping:
  - S001, S002, S004: the stage's task-time spread, median against max, highlighted.
  - R006, C006: bars of tasks against slots.
  - R001, R002: bars of allocated against peak heap.
  - R003: a stacked bar of CPU against other time.
  - R005, S005: the per-stage GC or spill bar from `summaries.stages`.
  - T001: the timeline, with idle gaps shaded.
  - F002, F001: result size per stage, with a limit line at `spark.driver.maxResultSize`.
  - K001, K002: executor count against requested over time.
  - Q001, Q003: a text-only SQL card that lists the execution ids.
- **Run timeline:** job and stage bars across the run, with the executor-count step line underneath on the same time axis, as two aligned charts. Driver-only gaps, which are the intervals with no running task, are shaded.
- **Tabs:**
  - Jobs and Stages are sortable tables with an inline duration bar. Clicking a stage opens `StageDrilldown`.
  - Executors shows a table plus two small multiples: peak heap against allocated, and task time against GC.
- In reduced mode (`summaries == {}`), hide the tabs, the timeline and the finding charts. The finding text stays.

- [ ] **Step 1: Write failing tests.**
  - `test_summaries_from_builder_log`: an EventLogBuilder log with 2 jobs and 3 stages, one of them skewed, and 2 executors. Assert the exact counts. Assert `job.stage_ids`, and `skew_ratio` for the skewed stage. Assert that the health `cpu_efficiency` equals R003's evidence.
  - `test_summaries_deterministic_and_capped`.
  - `test_job_stages_loaded`.
  - `test_drilldown_histogram_scatter_slowest`. Use 5,000 tasks and assert:
    - exactly 30 bins;
    - at most 2,000 scatter points, with `sampled` set;
    - the 20 slowest tasks, ordered by `run_ms` descending, then task_id.
  - `test_drilldown_404_without_cache`.
  - `test_drilldown_traversal_404`.
  - vitest:
    - DiagnosisCard renders the tasks-against-slots chart for R006 and is text-only for an unmapped rule;
    - StagesTab sorts by duration, and clicking a stage calls the drill-down fetch;
    - StageDrilldown shows "Re-analyse to see task detail" on a 404;
    - in reduced mode, the tabs and charts are hidden.
- [ ] **Step 2: Run them**, expect FAIL. **Step 3: Implement.** **Step 4: Run them**, expect PASS. Then run `make ui-build`, the full pytest and the full vitest suites. Also do a headless-browser screenshot check on a demo result, in light and dark mode.
- [ ] **Step 5: Commit** `feat: visual diagnosis, run timeline, jobs/stages/executors tabs, stage drill-down`.

---

### Task 20: Source-aware diagnosis — full call stacks, deployed commit, stage S3 paths, method code to Copilot

User request (2026-12-16): "Let's implement these", which covers all four gaps in how the Copilot chat links stages to source. User decisions:
- They have **Copilot Enterprise**, so sending source code and S3 paths to Copilot is approved.
- **Code scope = enclosing methods.**

This task builds on the user's own source-mapping work:
- `api/source.py` (`nearby_operations`);
- in `api/app.py`: `_github`, `_source_sites`, `_source_context`, `SourcePin`, the `/api/source/{repo}/branches` and `/api/results/{run_key}/source/{repo}/{sha}` routes, and the `/chat` route with its `x-emrscope-copilot` consent levels `confirm[-traces][-source]`;
- `frontend/src/components/tabs/StageSource.tsx` and `CopilotDiagnosis.tsx`.

Extend it; don't replace it. GitHub access stays read-only through the `gh` CLI wrapper `_github`, and the owner stays `_SOURCE_OWNER`.

Real data this task must handle. `Stage Info.Details` for EC2 stage 241 (`save at IOOperations.scala:21`) is a newline-separated stack:
```
org.apache.spark.sql.DataFrameWriter.save(DataFrameWriter.scala:244)
com.roche.classifier.logic.IOOperations$.sinkDF(IOOperations.scala:21)
com.roche.classifier.logic.ClassifyData$.$anonfun$processGenericData$13(ClassifyData.scala:307)
scala.runtime.java8.JFunction0$mcV$sp.apply(JFunction0$mcV$sp.java:23)
scala.util.Try$.apply(Try.scala:213)
com.roche.classifier.logic.ClassifyData$.$anonfun$processGenericData$12(ClassifyData.scala:307)
scala.collection.immutable.List.foreach(List.scala:431)
com.roche.classifier.logic.ClassifyData$.processGenericData(ClassifyData.scala:299)
com.roche.classifier.Main$.performEntityProcessing(Main.scala:149)
com.roche.classifier.Main$.main(Main.scala:77)
com.roche.classifier.Main.main(Main.scala)
java.base/jdk.internal.reflect.NativeMethodAccessorImpl.invoke0(Native Method)
org.apache.spark.deploy.SparkSubmit.doSubmit(SparkSubmit.scala:92)
```
- **Version tags.** Run tags carry `ris_dp_version=2.5.0`. Spark app names end in the version: `DataClassified-2.5.0`, `Producer-2.4.0`.
- **Git tags.** The repos `dca-data-classifier` and `dca-data-producer` have git tags `v2.5.0`, `v2.5.0-rc.1`, `v2.4.0`, and so on.

**Files:**
- Modify `parse/schema.py` and `parse/loader.py`, `summaries.py`, `api/source.py`, `api/app.py`, `api/context.py` and `api/drilldown.py`.
- Modify the `api/diagnosis.py` prompt.
- Modify `frontend/src/{types,api}.ts`, `components/tabs/StageSource.tsx`, `components/StageDrilldown.tsx` and `components/CopilotDiagnosis.tsx`.
- Tests: `tests/test_source.py` (new), plus additions to `tests/test_api.py`, `tests/test_summaries.py`, `tests/test_drilldown.py`, `tests/test_loader.py` and the vitest specs.

**1. Full call stack per stage**
- The `stages` table gains `call_stack` (VARCHAR). It is filled from `Stage Info.Details` on StageSubmitted or StageCompleted, whichever has it, truncated to 16 KiB.
- An older cache without the column must still work: every reader checks the column and falls back to the single call site in the stage name.
- `app_frames(call_stack) -> list[{file, line, method, class}]` goes in `api/source.py` or a small shared module. It keeps only application frames, in stack order (innermost first), deduplicated on (file, line), with at most 8 per stage.
  - **Framework frames are dropped.** Drop any frame whose class starts with one of `org.apache.spark.`, `org.apache.hadoop.`, `scala.`, `java.`, `javax.`, `jdk.`, `sun.`, `py4j.`, `com.amazonaws.`, `software.amazon.`, `com.databricks.`, `io.delta.`. Also drop any frame without a `file:line`, such as `(Native Method)` or `(Main.scala)`.
  - **Method names are cleaned.** `$anonfun$processGenericData$13` becomes `processGenericData`, and a trailing `$` on the class is removed.
  - **Python frames** in the stage-name call-site form `file.py:line` are kept.
- Summaries stage rows gain `app_frames` with this cap (8 per stage). The stage `name` is unchanged.

**2. Deployed commit**
- `deployed_version(report) -> str | None` reads `run.tags.ris_dp_version` first, then the trailing `-(\d+\.\d+\.\d+(?:-[0-9A-Za-z.]+)?)$` of the Spark app name (`event_log.app_name`), then of `run.name`.
- New route `GET /api/results/{run_key}/source/{repo}/deployed` returns `{version, version_source: "ris_dp_version"|"app_name"|"run_name", tag, sha}`:
  - It resolves git tag `v{version}`, then `{version}`, through `_github(repo, "git/ref/tags/<tag>")`.
  - An annotated tag (`object.type == "tag"`) is peeled through `git/tags/<sha>` to its commit.
  - It returns 404 `No tag v2.5.0 in <repo>` when neither exists, and 404 when there is no version.
- `StageSource.tsx` tries the deployed commit first and pins it automatically, labelled `Deployed version v2.5.0 (from ris_dp_version)`. The branch picker stays as a manual override, labelled "Deployment match unverified" as today.
- `SourcePin` gains `commit_source: Literal["version_tag", "branch"] = "branch"`. `stage_source.deployment_verified` is true only for `version_tag`.

**3. S3 inputs and outputs per stage, computed on demand from `events.duckdb` and never stored in result.json**
- `stage_io_paths(con, stage_id) -> {reads: [...], writes: [...], scope: "sql_execution", truncated: bool}`.
  - It finds the stage's SQL execution(s) through `stage_sql`, then extracts URIs matching `(?:s3a?|s3n|hdfs|file)://[^\s,\]\)\}'"]+` from `sql_plan_nodes.simple_string` and from `sql_executions.physical_plan`.
  - **Reads:** scan nodes (`FileScan`, `Scan`, and `Location:` / `InMemoryFileIndex` text).
  - **Writes:** `InsertIntoHadoopFsRelationCommand`, `SaveIntoDataSourceCommand`, `WriteFiles`, `CreateDataSourceTableAsSelectCommand`, `AppendData`/`OverwriteByExpression`, and `path` options.
  - Paths are deduplicated, sorted, and capped at 20 per list.
  - The work happens in DuckDB or on the text of that execution only, never on all rows.
  - A stage with no SQL execution returns empty lists.
- The drill-down response gains `io_paths`. `StageDrilldown.tsx` shows "Data read" / "Data written" lists with the note "from this stage's SQL execution; a stage may touch only some of them".
- Copilot: `local_context` adds `stage_io_paths` for the focused stages (at most 3), each with its `scope`.

**4. Method code to Copilot** (only for a `/chat` request carrying a `source` pin, which already requires the `confirm…-source` consent)
- For the focused stage, take its `app_frames`, or fall back to the stage-name call site. Keep the frames whose filename matches exactly one blob in the pinned tree, which reuses the `_source_sites` matching. Use up to **4 frames**.
- For each frame, fetch the blob (each at most 512 KiB, as today). Send **the whole enclosing method** containing the call line:
  - Use the pygments lexer already in `source.py` to find the nearest preceding `def`/`fun`/method or `class`/`object` boundary.
  - Find its end by brace balance for Scala, Java and Kotlin, and by indentation for Python.
  - **Cap 120 lines per frame**, centred on the call line when the method is longer, with `truncated: true`.
  - **Cap 24 KiB total** across frames. Frames beyond the cap get `code_omitted: "size cap"`.
- Each frame is sent as `{file, path, line, method, start_line, end_line, truncated, code}`, where `code` is the text with secrets redacted by `redact_text`. Keep `nearby_candidates` per frame.
- `stage_source` becomes `{stage_id, attempt, commit_sha, commit_source, deployment_verified, frames: [...], shuffle_read_bytes, shuffle_write_bytes}`. Keep `call_site_line` for the innermost frame, for compatibility.
- Code is never stored, logged or put in result.json. It is fetched per request.
- `source.py`'s docstring changes to reflect that code is sent only under source consent.
- `diagnosis.py` prompt changes:
  - Replace "Never return source text"/"For code attribution use only stage_source … nearby_candidates" with instructions to use `stage_source.frames[].code`, trace dataflow from the innermost frame (the I/O call) outwards to the business logic, and cite file:line.
  - Suggest concrete code changes, such as broadcast, filter or select before join, repartition by key, cache reuse, or avoiding `collect()`/`count()`/`isEmpty()` actions that recompute lineage. Give each with the stage metric that should improve.
  - Respect `deployment_verified`, and use `stage_io_paths` when talking about data.
  - Keep the existing rules: untrusted text, no invented metrics, distinguish read/write shuffle.
- `CopilotDiagnosis.tsx`'s source-consent wording states that the enclosing methods of the stage's call stack, up to 4 and 24 KiB, plus the stage's S3 paths, are sent.

**Tests (write them first; they must fail before the change):**
- `test_loader_keeps_stage_call_stack`: an EventLogBuilder stage with `Details` gives `stages.call_stack`. An old DB without the column still produces summaries.
- `test_app_frames_filters_framework_and_cleans_names`: uses the stack above and expects `[IOOperations.sinkDF:21, ClassifyData.processGenericData:307, ClassifyData.processGenericData:299, Main.performEntityProcessing:149, Main.main:77]`.
- `test_deployed_version_sources`: covers the tag, the app name and the run name.
- `test_deployed_route_peels_annotated_tag_and_404s`: uses a fake `_github`.
- `test_stage_io_paths_reads_writes_capped`.
- `test_enclosing_method_scala_python_capped`: brace and indent, a 300-line method capped to 120 around the line, and the 24 KiB total cap.
- `test_chat_source_sends_frames_code_redacted`: a secret in the code is redacted, a branch pin gives `deployment_verified` False, a tag pin gives True, and nothing is written to result.json.
- `test_chat_without_source_consent_sends_no_code`.
- vitest:
  - StageSource auto-pins the deployed tag and falls back to the branch picker on 404;
  - StageDrilldown shows the call chain with GitHub links and the read/write paths.

**Verification:** `uv run pytest -q` and `npx vitest run` both pass in full, and `make ui-build` succeeds. No AWS calls; GitHub is faked in tests.

---

## Self-review notes
- Spec coverage for Phase 1: auth (T4), collect both platforms + S3-first + fallback (T8, T9, T9b, spike T1), parser (T5, T6), log scanner (T7), unified run model (T3), rule categories resource/skew/config/SQL/timeline/failure/contention (T10–T13), CLI and terminal/JSON report (T14, T15), doctor (T14), IAM template (T15), UI job browser + per-execution report (T16, T17).
- Deferred by design to Phase 2+: cost and waste $, score, results store, history/fleet, `cluster` report, Serverless-vs-provisioned what-if, dashboard, AI.
- Small output files are covered by the task-output heuristic (S007) rather than S3 listing, because output paths aren't reliably known in Phase 1.
