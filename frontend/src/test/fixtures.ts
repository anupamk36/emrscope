import type { AnalysisResult, Charts, Finding, ResultDetail, RunSummary } from "../types";

export const runs: RunSummary[] = [
  {
    ref: "00app/00run", run_key: "00app__00run", platform: "serverless", name: "consumer",
    state: "SUCCESS", started_at: "2026-12-15T11:00:00+00:00", ended_at: "2026-12-15T11:04:30+00:00",
    analysed: false, analysed_at: null, counts: null,
  },
  {
    ref: "j-ABC/s-XYZ", run_key: "j-ABC__s-XYZ", platform: "provisioned", name: "producer",
    state: "FAILED", started_at: "2026-12-15T10:00:00+00:00", ended_at: "2026-12-15T10:05:00+00:00",
    analysed: true, analysed_at: "2026-12-16T09:30:12+00:00",
    counts: { critical: 2, warning: 1, info: 0 },
  },
];

export const F001: Finding = {
  rule_id: "F001", category: "failure", severity: "critical",
  title: "Driver result size limit exceeded",
  detail: "The logs matched MAX_RESULT_SIZE 1 time(s), first in stderr.gz.",
  recommendation:
    "The driver collected more than spark.driver.maxResultSize (current: default 1g). "
    + "Avoid collect()/toPandas()/large broadcast of results; write results to S3 instead. "
    + "Raising the limit only moves the failure to driver OOM.",
  evidence: {
    pattern_id: "MAX_RESULT_SIZE", count: 1, source: "stderr.gz",
    first_line: "Total size of serialized results of 12 tasks (1024.5 MiB) is bigger than "
      + "spark.driver.maxResultSize (1024.0 MiB)",
  },
  config_changes: {},
  stage_id: null,
};

export const R006: Finding = {
  rule_id: "R006", category: "resource", severity: "critical",
  title: "Under-parallelised static allocation",
  detail: "Dynamic allocation is off with 2 executor(s) (8 slots), but stage 0 has 600 tasks, "
    + "so most tasks queue.",
  recommendation: "Enable dynamic allocation or raise spark.executor.instances.",
  evidence: { instances: 2, total_slots: 8, max_stage_tasks: 600 },
  config_changes: { "spark.dynamicAllocation.enabled": "true", "spark.executor.instances": "38" },
  stage_id: 0,
};

export const C003: Finding = {
  rule_id: "C003", category: "config", severity: "warning",
  title: "Adaptive query execution disabled",
  detail: "spark.sql.adaptive.enabled is false.",
  recommendation: "Enable AQE.",
  evidence: { "spark.sql.adaptive.enabled": "false" },
  config_changes: { "spark.sql.adaptive.enabled": "true" },
  stage_id: null,
};

export const charts: Charts = {
  stages: [
    { stage_id: 0, attempt: 0, name: "collect at job.py:10", submit_ms: 1000, complete_ms: 5292,
      num_tasks: 600 },
    { stage_id: 1, attempt: 0, name: "save at job.py:20", submit_ms: 5300, complete_ms: 9000,
      num_tasks: 20 },
  ],
  executor_timeline: [
    { t_ms: 1000, executors: 2 }, { t_ms: 1100, executors: 3 }, { t_ms: 7000, executors: 2 },
  ],
  task_distribution: [
    { stage_id: 0, attempt: 0, tasks: 600,
      quantiles: { p0: 100, p25: 112, p50: 124, p75: 137, p95: 147, p100: 149 },
      shuffle_read: { p50: 2990, p100: 5990 } },
  ],
  concurrency: [{ t_ms: 1014, running_tasks: 3 }, { t_ms: 1035, running_tasks: 6 }],
};

export function deepResult(): AnalysisResult {
  return {
    run_key: "j-ABC__s-XYZ",
    analysed_at: "2026-12-16T09:30:12+00:00",
    run: {
      ref: { platform: "provisioned", container_id: "j-ABC", run_id: "s-XYZ" },
      name: "producer", state: "FAILED", state_reason: null,
      started_at: "2026-12-15T10:00:00+00:00", ended_at: "2026-12-15T10:05:00+00:00",
      release_label: "emr-7.2.0", declared_conf: { "spark.executor.cores": "4" }, tags: {},
      details: {}, log_uri: "s3://bkt/logs/",
      event_log: { kind: "s3", uris: ["s3://bkt/sparklogs/application_1_0001"],
        app_id: "application_1_0001" },
      driver_log_uris: [], yarn_app_id: null,
    },
    findings: [F001, R006, C003],
    log_matches: [],
    deep: true,
    event_log: {
      db_path: "/tmp/cache/j-ABC__s-XYZ/events.duckdb", app_id: "application_1_0001",
      app_name: "producer", spark_version: "3.5.1", complete: true, is_streaming: false,
      event_count: 1234, unknown_events: 0, malformed_lines: 0, bad_events: 0,
    },
    notes: [],
    rule_errors: [],
    unsupported_reason: null,
    effective_conf: {
      "spark.executor.cores": "4",
      "spark.executor.memory": "8g",
      "spark.sql.shuffle.partitions": "200",
      "spark.hadoop.fs.s3a.secret.key": "***",
    },
    config_changes: {
      "spark.dynamicAllocation.enabled": "true",
      "spark.executor.instances": "38",
      "spark.sql.adaptive.enabled": "true",
    },
  };
}

export const EVENT_LOG_FIX =
  "Add to spark-defaults: spark.eventLog.dir=s3://<your-log-bucket>/sparklogs/ "
  + "and spark.history.fs.logDirectory=s3://<your-log-bucket>/sparklogs/";

export function reducedResult(): AnalysisResult {
  const r = deepResult();
  return {
    ...r,
    findings: [C003],
    deep: false,
    event_log: null,
    notes: [`deep analysis unavailable: ${EVENT_LOG_FIX}`],
    config_changes: { "spark.sql.adaptive.enabled": "true" },
  };
}

export const deepDetail = (): ResultDetail => ({ result: deepResult(), charts });
export const reducedDetail = (): ResultDetail => ({ result: reducedResult(), charts: {} });
