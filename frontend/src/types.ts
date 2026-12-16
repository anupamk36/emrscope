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
}

/** GET /api/runs item: emrscope.model.RunSummary plus the saved-result state. */
export interface RunSummary {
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
