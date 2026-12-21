// Mirrors of the Python types and the dashboard API payloads (see src/emrscope/api/app.py).

export type Platform = "provisioned" | "serverless";
export type PlatformFilter = "all" | Platform;
export type Severity = "critical" | "warning" | "info";
export type AuthKind = "expired" | "no_credentials" | "profile_missing" | "denied";

/** Error body of every non-2xx API response. */
export interface ErrorBody {
  error: string;
  hint: string | null;
  kind: AuthKind | null;
}

export type SeverityCounts = Record<Severity, number>;

/** emrscope.model.RunRef */
export interface RunRef {
  platform: Platform;
  container_id: string;
  run_id: string | null;
}

/** emrscope.model.EventLogSource */
export interface EventLogSource {
  kind: "s3" | "persistent_ui";
  uris: string[];
  app_id: string | null;
}

/** emrscope.model.Run */
export interface Run {
  ref: RunRef;
  name: string;
  state: string;
  state_reason: string | null;
  started_at: string | null;
  ended_at: string | null;
  release_label: string | null;
  declared_conf: Record<string, string>;
  tags: Record<string, string>;
  details: Record<string, unknown>;
  log_uri: string | null;
  event_log: EventLogSource | null;
  driver_log_uris: string[];
  yarn_app_id: string | null;
}

/** emrscope.rules.base.Finding */
export interface Finding {
  confidence?: "confirmed" | "likely" | "possible" | "unknown";
  rule_id: string;
  category: string;
  severity: Severity;
  title: string;
  detail: string;
  recommendation: string;
  evidence: Record<string, unknown>;
  config_changes: Record<string, string>;
  stage_id: number | null;
}

/** emrscope.parse.logscan.LogMatch */
export interface LogMatch {
  pattern_id: string;
  count: number;
  first_line: string;
  source: string;
}

/** emrscope.parse.loader.LoadResult */
export interface LoadResult {
  db_path: string;
  app_id: string | null;
  app_name: string | null;
  spark_version: string | null;
  complete: boolean;
  is_streaming: boolean;
  event_count: number;
  unknown_events: number;
  malformed_lines: number;
  bad_events: number;
  /** Rows dropped at insert time (absent in results saved before this field existed). */
  bad_rows?: number;
}

/** emrscope.analyze.AnalysisResult as saved by results.save_result. */
export interface AnalysisResult {
  run_key: string;
  analysed_at: string;
  run: Run;
  findings: Finding[];
  log_matches: LogMatch[];
  deep: boolean;
  event_log: LoadResult | null;
  notes: string[];
  rule_errors: string[];
  unsupported_reason: string | null;
  effective_conf: Record<string, string>;
  /** Severity-merged recommended settings (report.merged_config_changes). */
  config_changes: Record<string, string>;
  /** Summary tables (emrscope.summaries); `{}` in reduced mode, absent in older results. */
  summaries?: Summaries | Record<string, never>;
}

/** summaries.health: run-wide tiles, computed with the R003/R004/R005 formulas. */
export interface HealthSummary {
  duration_ms: number | null;
  jobs: number;
  stages: number;
  tasks: number;
  failed_tasks: number;
  executors_peak: number;
  cpu_efficiency: number | null;
  slot_utilisation: number | null;
  gc_ratio: number | null;
  memory_spill_bytes?: number | null;
  disk_spill_bytes?: number | null;
  shuffle_read_bytes: number;
  input_bytes: number;
}

export interface JobSummary {
  job_id: number;
  submit_ms: number | null;
  end_ms: number | null;
  duration_ms: number | null;
  succeeded: boolean | null;
  /** The job's lowest stage ids, at most the server's per-job cap. */
  stage_ids: number[];
  /** Every stage the job lists, skipped ancestors included. */
  stage_count: number;
  /** stage_ids was cut to the cap. */
  stage_ids_truncated: boolean;
  tasks: number;
  failed_tasks: number;
}

/** One stage, latest attempt only. */
/** An application frame of a stage's Spark call stack, innermost first. method and class
 * are null for a call site taken from the stage name (older caches, PySpark). */
export interface AppFrame {
  file: string;
  line: number;
  method: string | null;
  class: string | null;
}

/** Storage paths of a stage's SQL execution: the stage may touch only some of them. */
export interface StageIoPaths {
  reads: string[];
  writes: string[];
  /** Paths Spark shortened in the plan ("..."): only the start of a real path. */
  read_prefixes?: string[];
  write_prefixes?: string[];
  scope: "sql_execution";
  truncated: boolean;
  /** Set when the event cache predates stage SQL links: re-analyse with Refresh. */
  hint?: string;
}

export interface StageSummary {
  stage_id: number;
  attempt: number | null;
  name: string | null;
  /** Up to 8 application frames; absent from results saved before call stacks were kept. */
  app_frames?: AppFrame[];
  /** The job that ran the stage (the lowest job listing it); null when unknown. */
  job_id: number | null;
  submit_ms: number | null;
  complete_ms: number | null;
  duration_ms: number | null;
  tasks: number;
  failed_tasks: number;
  input_bytes: number;
  output_bytes: number;
  shuffle_read_bytes: number;
  shuffle_write_bytes: number;
  memory_spill_bytes?: number | null;
  disk_spill_bytes?: number | null;
  /** Task results sent to the driver. */
  result_bytes: number;
  gc_ratio: number | null;
  cpu_efficiency: number | null;
  median_task_ms: number | null;
  max_task_ms: number | null;
  /** max / median task time; null when the median is 0. */
  skew_ratio: number | null;
}

export interface ExecutorSummary {
  executor_id: string;
  host: string | null;
  cores: number | null;
  added_ms: number | null;
  removed_ms: number | null;
  removed_reason: string | null;
  tasks: number;
  failed_tasks: number;
  task_ms: number;
  gc_ms: number;
  cpu_efficiency: number | null;
  shuffle_read_bytes: number;
  shuffle_write_bytes: number;
  jvm_heap_peak: number | null;
  executor_memory_mb: number | null;
}

export interface IdleGap {
  start_ms: number;
  end_ms: number;
}

/** App span and the intervals after the first executor joined with no task running. */
export interface TimelineSummary {
  start_ms: number | null;
  end_ms: number | null;
  window_start_ms: number | null;
  idle_gaps: IdleGap[];
  idle_gaps_truncated: boolean;
}

export interface Summaries {
  health: HealthSummary;
  jobs: JobSummary[];
  jobs_truncated: boolean;
  stages: StageSummary[];
  stages_truncated: boolean;
  executors: ExecutorSummary[];
  executors_truncated: boolean;
  timeline: TimelineSummary;
}

/** Summaries, or null for reduced mode and results saved before summaries existed. */
export function summariesOf(result: AnalysisResult): Summaries | null {
  const s = result.summaries;
  return s && "health" in s && s.health ? (s as Summaries) : null;
}

/** GET /api/results/{run_key}/stages/{stage_id}: live task detail for one stage. */
export interface HistogramBin {
  lo: number;
  hi: number;
  count: number;
}

export interface ScatterPoint {
  run_ms: number;
  input_or_shuffle_bytes: number;
}

export interface SlowTask {
  task_id: number;
  index: number | null;
  attempt: number | null;
  executor_id: string | null;
  host: string | null;
  run_ms: number | null;
  gc_ms: number | null;
  input_bytes: number | null;
  shuffle_read_bytes: number | null;
  shuffle_write_bytes: number | null;
  memory_spill_bytes: number | null;
  disk_spill_bytes: number | null;
  failed: boolean;
  end_reason: string | null;
}

export interface StageAttempt {
  attempt: number | null;
  duration_ms: number | null;
  tasks: number;
  failed_tasks: number;
  status: "failed" | "incomplete" | "succeeded";
  failure_reason: string | null;
}

export interface StageDetail {
  stage: { stage_id: number; attempt: number | null; name: string | null; tasks: number };
  attempts: StageAttempt[];
  /** Sum of recorded non-latest attempt durations; null if any duration is unknown. */
  retry_overhead_ms: number | null;
  histogram: { bins: HistogramBin[] };
  scatter: { points: ScatterPoint[]; sampled: boolean };
  slowest: SlowTask[];
  app_frames?: AppFrame[];
  io_paths?: StageIoPaths;
  /** Set when the event cache predates call stacks and S3 paths: re-analyse with Refresh. */
  source_hint?: string;
}

/** GET /api/runs item: emrscope.model.RunSummary plus the saved-result state. */
export interface RunSummary {
  application_name?: string;
  cluster_name?: string;
  ref: string;
  run_key: string;
  platform: Platform;
  name: string;
  state: string;
  started_at: string | null;
  ended_at: string | null;
  analysed: boolean;
  analysed_at: string | null;
  counts: SeverityCounts | null;
}

/** GET /api/results item. */
export interface SavedResult {
  run_key: string;
  ref: string;
  name: string;
  platform: Platform;
  state: string;
  analysed_at: string;
  counts: SeverityCounts;
}

export interface Profiles {
  profiles: string[];
  default_region: string | null;
}

export interface StagePoint {
  stage_id: number;
  attempt: number;
  name: string | null;
  submit_ms: number | null;
  complete_ms: number | null;
  num_tasks: number | null;
}

export interface ExecutorPoint {
  t_ms: number;
  executors: number;
}

export interface Quantiles {
  p0: number | null;
  p25: number | null;
  p50: number | null;
  p75: number | null;
  p95: number | null;
  p100: number | null;
}

export interface TaskDistribution {
  stage_id: number;
  attempt: number;
  tasks: number;
  quantiles: Quantiles;
  shuffle_read: { p50: number | null; p100: number | null };
}

export interface ConcurrencyPoint {
  t_ms: number;
  running_tasks: number;
}

/** Chart series; `{}` for a reduced analysis. Times are epoch milliseconds. */
export interface Charts {
  stages?: StagePoint[];
  executor_timeline?: ExecutorPoint[];
  task_distribution?: TaskDistribution[];
  concurrency?: ConcurrencyPoint[];
}

export interface ResultDetail {
  result: AnalysisResult;
  charts: Charts;
}

export interface RunsParams {
  window?: boolean;
  older?: string;
  refresh?: boolean;
  profile?: string;
  region?: string;
  platform?: PlatformFilter;
  since?: string;
  name?: string;
}

export interface AnalyzeBody {
  ref: string;
  profile?: string | null;
  region?: string | null;
  refresh?: boolean;
}

export interface Job {
  job_id: string;
  ref: string;
  status: "running" | "done" | "error";
  progress: string[];
  run_key: string | null;
  error: string | null;
  hint: string | null;
  kind: AuthKind | null;
}
