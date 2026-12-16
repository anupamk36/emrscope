# EMR Spark Efficiency Analyzer — Design (working name: `emrscope`)

## Context
The user runs Spark on **AWS EMR on EC2 (provisioned)** and **EMR Serverless**. There is no tool today that pulls a run's logs, Spark UI data, configuration, resource metrics and cost together, and says whether the job is efficient and why. Two goals, equal priority:
1. **Cut EMR spend:** quantify waste in $ and say what to change.
2. **Fix slow/failing jobs:** find the root cause of SLA misses, OOMs, skew and retries.

It must be a **general tool other teams can adopt**. Auth is **AWS SSO with temporary CLI credentials**. Greenfield project: nothing exists in `~/Documents`. The user wants to be **consulted before every architectural decision**.

## Goals / Non-goals / Anti-goals
- **Goals (v1):** single-run deep analysis (executor/resource usage, skew & partitioning, config + SQL-plan lint, cost & savings); history & regression detection; fleet-wide ranking; AI plain-English explanations; local web dashboard.
- **Non-goals (v1):** Slack/Teams alerts, CI gates, EMR on EKS, automatic remediation (the tool never changes jobs or clusters), key-level skew detection by sampling the data, a hosted central service, bulk/scheduled analysis of every run (on-demand only in v1).
- **Anti-goals:** numbers that aren't reproducible (the LLM never produces metrics or findings; it only explains them); anything that needs write access to team accounts; logs or config leaving the org's sanctioned boundary; an install that needs Docker, a JVM or Node on users' laptops.

## Decided architecture (user-approved)
| Decision | Choice |
|---|---|
| Deployment | **Python CLI + local dashboard, run per user with their own SSO profile**; results stored locally (shared S3 store deferred) |
| Language | **Python** (3.11+) |
| Log engine | **Own streaming event-log parser → DuckDB tables**; rules = SQL/pandas |
| LLM | **Company AI gateway** (Anthropic-compatible proxy, `https://us.build-cli.roche.com/proxy`, token via `build-cli auth token`), used through the official `anthropic` SDK |
| Dashboard | **FastAPI backend + React frontend**, launched locally by `emrscope ui` |
| Store coverage | **On-demand only**: only runs a user analysed are stored. History/fleet views state their coverage |
| Results storage | **Local only for now** (user change, 2026-12-16): a DuckDB file under `~/.emrscope/`. The S3 shared store is **deferred**, but the store layer sits behind an interface so S3 can be added later |
| Job selection | **From the UI** (user request): the dashboard has a job browser that lists clusters/steps and Serverless apps/job runs live from AWS with the user's profile; the user picks one and clicks Analyse. The CLI offers the same |
| Cost basis | **AWS list price** (Pricing API + Spot price history) **× optional per-team discount factor**; always labelled "estimated" |
| Provisioned workload shape | **Transient-first, shared supported.** Real account data shows one cluster per job (daily ~07:00, 9–20 min, auto-terminate, 1 step). Job cost = whole cluster cost incl. provisioning/bootstrap overhead; resource-seconds split only when a cluster ran more than one app |

## What the real account looks like (intdev account, eu-central-1, explored 2026-12-16)
- **Provisioned:** emr-7.13.0, instance groups (1 master + 1 core `r8g.xlarge`, On-Demand), no managed scaling, StepConcurrency 1, `spark-submit` steps in client mode. Tags `ris_dp_*` (product, component, environment, version) give a ready-made **job identity** and team grouping. Logs in S3 under `LogUri/<cluster>/{steps,containers,node}/`. **Spark event logs are NOT in S3**: they live on cluster HDFS (`/var/log/spark/apps`, ~250 MB for one run) and vanish on termination.
- **Serverless:** 3 Spark apps, emr-7.13.0, ARM64, pre-initialized capacity 1 driver + 1 executor (4 vCPU/16 GB), max 8 vCPU, auto-stop 15 min, managed persistence on, S3 + CloudWatch logging. **Event logs in S3** as rolling `sparklogs/eventlog_v2_<id>/events_N_<id>` (uncompressed ~17 MB chunks). `billedResourceUtilization` is available per run for exact cost.
- **Example findings the tool must produce:**
  - The failed step died on `spark.driver.maxResultSize` (2.1 GiB collected from 201 tasks), i.e. a large collect.
  - Both platforms run `executor.instances=1`, 4 cores, dynamic allocation off, `default.parallelism=8`: severe under-parallelism.
  - One `dataClassifierRwd` run used 192 normalized instance-hours vs a usual 16.
  - Serverless pre-initialized capacity is billed while idle.

### Approaches considered (log engine)
- **Own parser + DuckDB (chosen):** full task-level fidelity (needed for skew and stragglers), no JVM, fast, rules easy to extend; we maintain the parser for each Spark version.
- Local Spark History Server REST: Spark's own interpretation, but needs Docker/JVM, caps task lists, and is slow on big logs.
- PySpark parsing: scales, but too heavy and slow to start for a CLI.

## Components
1. **`auth`:** resolves boto3 sessions from named SSO profiles (`--profile`, multiple profiles/regions per command). Detects an expired token and tells the user to run `aws sso login --profile X`. Ships a **read-only IAM policy template** (EMR describe/list, emr-serverless get/list/get-dashboard-for-job-run, s3 Get/List on log buckets, cloudwatch GetMetricData, pricing GetProducts, ec2 DescribeSpotPriceHistory/DescribeInstanceTypes; strictly read-only).
2. **`collect`:** one adapter per platform behind a common interface:
   - *Provisioned:* list clusters/steps; config (classifications, instance groups/fleets, release, managed scaling, `ris_dp_*`-style tags); step stderr/stdout, container and YARN logs from `LogUri`; CloudWatch cluster metrics. **Event-log source order (user decision):** (1) S3 when `spark.eventLog.dir` points to S3; (2) otherwise the **EMR persistent application UI** (off-cluster, ~30 days after termination), accessed through `CreatePersistentAppUI` / `GetPersistentAppUIPresignedURL` and the History Server REST `…/applications/<id>/logs` download. (3) If neither works, a reduced logs+config analysis with a clear "deep analysis unavailable, set `spark.eventLog.dir=s3://…`" message.
   - **Spike first (Phase 1, task 1):** confirm that raw event logs can be downloaded through the persistent app UI for a terminated intdev cluster, and note the IAM actions and rate limits. If that fails, path (2) is dropped and `doctor` pushes teams to path (1).
   - *Serverless:* list apps/job runs; job run config (sparkSubmitParameters, worker sizes, pre-init capacity), billed resource utilization; event logs from S3 `monitoringConfiguration` or the managed dashboard endpoint; driver/executor logs.
   - Local cache of downloaded logs (`~/.cache/emrscope/`), keyed by run ID.
3. **`parse`:** streaming JSON-lines event-log reader (plain/gz/zstd/lz4, rolling `eventlog_v2` dirs) → DuckDB tables: `app`, `jobs`, `stages`, `tasks`, `executors`, `executor_metrics` (peak heap/off-heap), `sql_executions` + plan nodes, `env_config`. Also a log scanner that matches failure patterns (OOM, ExecutorLostFailure, FetchFailed, GC overhead, S3 SlowDown/503, container killed by YARN).
4. **Unified run model:** one `Run` per **Spark application ID** (YARN app ID on provisioned, job-run ID on Serverless). It links to an EMR step when one exists, but jobs submitted via Livy/spark-submit are fully supported. **Job identity** for history = Spark app name + cluster/application name tag, with an optional regex normalisation in config (strips dates and run IDs). CLI addresses runs as `<cluster-id>/<application_id>`, `<cluster-id>/<step-id>`, or `<serverless-app-id>/<job-run-id>`. *(My call, prompted by the reviewer.)*
5. **`rules`:** pluggable rule modules, each returning `Finding{id, category, severity, evidence(metrics), recommendation(config diff), est_savings_$ / est_time_saved}`. Categories:
   - Resource: memory allocated vs peak used, CPU efficiency (executorCpuTime/RunTime), idle executors/slots, dynamic-allocation behaviour, GC share.
   - Skew/partitioning: per-stage max/median ratios of duration, input and shuffle-read; stragglers; partition size vs ~128MB target; tiny tasks; shuffle.partitions left at default; AQE coalesce/skew-join effect; spill; small output files (S3 listing of the output path).
   - Config lint: >5 cores/executor, too little overhead, AQE off, Java serializer, bad Serverless worker sizing, etc.
   - SQL plan: SortMergeJoin where a broadcast would fit, missing pushdown, full scans, cartesian joins, row-based formats.
   - Timeline: driver-bound gaps, critical-path stages, retries/failed attempts.
   - Cluster (provisioned): idle time, instance-type fit, Spot/On-Demand mix, managed-scaling lag, YARN pending.
   - Thresholds overridable per team via YAML (`emrscope.yaml`).
6. **`cost`:** list price × team discount factor, labelled "estimated".
   - *Serverless:* billed vCPU-hr/GB-hr/storage from the job run × regional rate.
   - *Provisioned, shared clusters:* cluster cost for the app's time window (EC2 On-Demand/Spot history + EMR uplift, per instance) split by **the app's share of executor resource-seconds** (cores×s and GB×s, from executor add/remove events) among all apps running at the same time. Concurrent apps' executor timelines come from their event logs in the same log dir; parsing executor events only is cheap. Unattributed capacity is reported as **cluster idle/overhead cost**, not charged to the job.
   - Waste = (allocated − needed) × rate. What-if: cost after right-sizing; Serverless vs provisioned comparison.
   - **Contention finding** (key for "why was it slow"): YARN pending containers / time waiting for executors during the run, so queue starvation on a shared cluster isn't mistaken for job inefficiency.
   - `emrscope cluster <id> --since 7d`: cluster-level report (utilisation, idle cost, per-app cost breakdown).
7. **`score`:** 0–100 efficiency score with per-category subscores; weights in config.
8. **`store` (local):** `~/.emrscope/results.duckdb` holds runs, findings, stage_summary, executor_summary and AI narratives. Per-run working DuckDB files (full task tables) live in `~/.emrscope/cache/<run-id>/` with size-based eviction. Idempotent per run ID; schema versioned. A `ResultStore` interface keeps the later S3/central option open. Secret-looking config values are redacted before storing, which matters once results are shared.
9. **`history` / `fleet`:** baseline per job identity once there are ≥3 analysed runs (configurable); regression flags for duration, cost, input bytes, score (normalised per input GB so data growth isn't flagged as a regression). Top-N ranking by cost, waste and score across the store, filterable by team/account. Every view shows its coverage.
10. **`ai`:** sends findings + top evidence + redacted log excerpts to the gateway; returns a root-cause narrative and a prioritised fix list. **Off unless the gateway is reachable**; never blocks the rest of the tool. Redacts secrets/keys/emails before sending. **Endpoint follows the user's `build-cli` region** (eu/us), not a hard-coded US endpoint (my call). The narrative is stored with the run so others viewing it don't re-spend budget.
11. **CLI (`typer`):** `emrscope runs list`, `analyze <run-id|cluster-id/step-id>`, `analyze --latest --name X`, `history <job>`, `fleet top`, `ui`, `config init`, `iam-policy`. Terminal summary (rich) + JSON output.
12. **Dashboard:** FastAPI serves a JSON API over the local store **and live AWS discovery**, plus the prebuilt React SPA (Vite + TypeScript, charts e.g. Recharts). **The built frontend ships inside the Python wheel**, so users don't need Node. Views:
   - **Job browser:** pick profile/region, then list clusters/steps and Serverless apps/job runs with filters (name, tag, state, date). Shows "analysed" badges and a log-availability indicator. **Analyse** button starts a background analysis with a progress bar.
   - Fleet overview (analysed runs), job history/trend, run detail (score, findings, stage timeline, task-distribution/skew charts, executor utilisation, config, cost breakdown, failure root cause, AI narrative).
   - SSO token expiry surfaces as a banner telling the user to re-run `aws sso login --profile X`.

## Distribution
`pipx install emrscope` (internal package index or git URL). Repo layout: `src/emrscope/{auth,collect,parse,model,rules,cost,score,store,ai,cli,api}`, `frontend/`, `tests/fixtures/eventlogs/`.

## Next step after approval
Create the project repo (proposed `~/Documents/emrscope`, git-initialised), commit this design as `docs/superpowers/specs/2026-12-16-emrscope-design.md`, then write a detailed task-by-task implementation plan for Phase 1 (writing-plans skill) and review it with the user before coding.

## Build phases (all within v1)
1. Auth + collect + parser + run model + rules + contention + CLI terminal report (single run, both platforms) + `doctor`.
2. Cost (transient-cluster + Serverless billed + shared-cluster split, `cluster` report) + score + local store + history/regressions + fleet ranking.
3. FastAPI + React dashboard.
4. AI explanations via the gateway (after confirming the gateway accepts a non-Claude-Code client).

## Risks / open items
- **Gateway use by a custom tool:** Claude Code sends `x-build-cli-tool: claude`; it's unconfirmed whether the gateway and its ToS allow another tool tag. Usage counts against each user's $2000/week budget. Verify before Phase 4.
- **Log availability:** analysis depends on event logs being kept (S3 logging / persistent UI on provisioned; Serverless retention ~30 days unless S3 monitoring is set). The tool should detect this and say what to enable.
- **Cost accuracy on provisioned:** splitting cost by resource-seconds on shared clusters is an estimate, and non-Spark YARN apps (Hive, Presto) show up as "other/idle". Both are labelled in the report.
- **Parser scale:** real event logs are 250–350 MB uncompressed per 10–20 minute job, so the streaming parser and disk-backed DuckDB are required, not optional.

## Scope calls I made (user can override)
- **Spark 3.x on EMR 6.x/7.x** supported; other versions detected and reported as unsupported. **Structured Streaming apps** are detected and skipped in v1 (they don't fit the per-run model). RDD/PySpark-UDF jobs are supported, and SQL-plan rules simply don't fire for them.
- **Parser** streams into a **disk-backed DuckDB** file per run, so multi-GB logs / millions of tasks fit within laptop memory.
- **Log sources:** S3 event logs are primary; persistent app UI (provisioned) and the managed dashboard (Serverless) are fallbacks. A `emrscope doctor` / log-readiness check tells a team exactly which logging settings to enable when logs are missing.

## Left to the builder
Exact rule thresholds/defaults, DuckDB schema details, scoring weights, chart choices, internal module boundaries, test fixture sourcing (public sample event logs + synthetic).

## Verification
- Unit tests per rule against fixture event logs with known problems (synthetic skewed stage, oversized executors, default shuffle partitions).
- Parser tests across Spark 3.3–3.5 logs, compressed + rolling.
- End-to-end against real intdev runs (named SSO profile, never inline keys):
  - Serverless `00g1vdnu4chb0n15/00gabfevkh3akg17`: expect under-parallelism findings, and cost ≈ 1.301 vCPU-hr + 5.204 GB-hr × eu-central-1 ARM rates.
  - Provisioned `j-04103421TRFNA1HWDLRD/s-09482031N6WYY3HZK3DA`: expect the failure root cause `driver.maxResultSize` (2.1 GiB collect), an executor-count finding, and whole-cluster cost (2 × r8g.xlarge for the cluster lifetime).
  - The `dataClassifierRwd` 1 Dec run (192 vs 16 instance-hours) must show as a regression in history once ≥3 runs are analysed.
- `emrscope ui`: browse to each run in the job browser → Analyse → check run detail, history and fleet views; check results survive a restart (local DuckDB).
