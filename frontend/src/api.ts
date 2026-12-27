// Typed fetchers for the local emrscope API. Same origin only: no other network calls.
import type {
  AnalyzeBody, AuthKind, ErrorBody, Job, Profiles, ResultDetail, RunsParams, RunSummary,
  SavedResult, StageDetail,
} from "./types";

/** A non-2xx API response, carrying the {"error", "hint", "kind"} body. */
export class ApiError extends Error {
  readonly status: number;
  readonly hint: string | null;
  readonly kind: AuthKind | null;

  constructor(message: string, status: number, hint: string | null, kind: AuthKind | null) {
    super(message);
    this.name = "ApiError";
    this.status = status;
    this.hint = hint;
    this.kind = kind;
  }
}

/** AWS credentials are missing, expired or lack a permission (HTTP 401, or 403 with a kind). */
export class AuthRequiredError extends ApiError {
  constructor(hint: string | null, kind: AuthKind | null, status = 401, message?: string) {
    super(message ?? "AWS authentication required", status, hint, kind);
    this.name = "AuthRequiredError";
  }
}

async function errorBody(res: Response): Promise<ErrorBody> {
  try {
    const body = (await res.json()) as Partial<ErrorBody>;
    return {
      error: typeof body.error === "string" ? body.error : `HTTP ${res.status}`,
      hint: typeof body.hint === "string" ? body.hint : null,
      kind: typeof body.kind === "string" ? body.kind : null,
    };
  } catch {
    return { error: `HTTP ${res.status}`, hint: null, kind: null };
  }
}

/** Sent on every API call. The backend refuses /api requests without it, and a page on
 * another site cannot add it without a CORS preflight, which the backend never grants. */
export const API_HEADER = { "X-Emrscope": "1" } as const;

async function send(path: string, init: RequestInit = {}): Promise<Response> {
  const res = await fetch(path, {
    ...init,
    headers: { Accept: "application/json", ...API_HEADER, ...init.headers },
  });
  if (res.ok) return res;
  const body = await errorBody(res);
  if (res.status === 401 || (res.status === 403 && body.kind !== null)) {
    throw new AuthRequiredError(body.hint, body.kind, res.status, body.error);
  }
  throw new ApiError(body.error, res.status, body.hint, body.kind);
}

async function request<T>(path: string, init: RequestInit = {}): Promise<T> {
  return (await (await send(path, init)).json()) as T;
}

export function getProfiles(): Promise<Profiles> {
  return request("/api/profiles");
}

/** Repository names under the configured owner that match the query. */
export function searchRepos(query: string) {
  return request<string[]>(`/api/source/search?q=${encodeURIComponent(query)}`);
}

export interface Settings {
  ai_provider: "anthropic" | "copilot" | "none" | null;
  source_owner: string | null;
  repo_template: string;
  component_tag: string;
  regions: string[];
  fixture_regions: string[];
}

export function getSettings() {
  return request<Settings>("/api/settings");
}

export async function connect(block: string) {
  const fields: Record<string, string> = {};
  for (const line of block.split(/\r?\n/)) {
    const match = line.trim().match(/^(?:export\s+)?(aws_access_key_id|aws_secret_access_key|aws_session_token)\s*=\s*["']?([^\s"']+)["']?$/i);
    if (!match) continue;
    const key = match[1].toLowerCase();
    if (fields[key]) throw new Error("Paste credentials for one AWS session only.");
    fields[key] = match[2];
  }
  if (Object.keys(fields).length !== 3) throw new Error("Include the access key, secret key and session token.");
  return request<{ connection: string; account: string; regions: string[] }>("/api/connect", {
    method: "POST", redirect: "error", headers: { "Content-Type": "application/json" },
    body: JSON.stringify(fields),
  });
}

function connectionHeaders(connection?: string): Record<string, string> {
  return connection ? { "X-EMRScope-Connection": connection } : {};
}

export async function disconnect(connection: string) {
  await request("/api/connect", { method: "DELETE", headers: connectionHeaders(connection) });
}

/** Runs, plus `warnings` when one platform could not be listed but the other could. */
export type RunList = RunSummary[] & { warnings?: string[]; older?: string };

function parseWarnings(header: string | null): string[] {
  if (!header) return [];
  try {
    const value: unknown = JSON.parse(header);
    return Array.isArray(value) ? value.filter((w): w is string => typeof w === "string") : [];
  } catch {
    return [];
  }
}

export async function getRuns(params: RunsParams & { connection?: string }): Promise<RunList> {
  const q = new URLSearchParams();
  for (const key of ["profile", "region", "platform", "since", "name", "older"] as const) {
    const value = params[key];
    if (value) q.set(key, value);
  }
  if (params.window) q.set("window", "true");
  if (params.refresh) q.set("refresh", "true");
  const qs = q.toString();
  const res = await send(qs ? `/api/runs?${qs}` : "/api/runs", {
    headers: connectionHeaders(params.connection), cache: "no-store",
  });
  const runs = (await res.json()) as RunList;
  const older = res.headers.get("X-EMRScope-Older");
  if (older) runs.older = older;
  const warnings = parseWarnings(res.headers.get("X-Emrscope-Warnings"));
  if (warnings.length) runs.warnings = warnings;
  return runs;
}

export function getResults(): Promise<SavedResult[]> {
  return request("/api/results");
}

export function getResult(runKey: string): Promise<ResultDetail> {
  return request(`/api/results/${encodeURIComponent(runKey)}`);
}

export interface ExperimentPlan {
  production?: boolean;
  controlled?: boolean;
  baseline_s?: number | null;
  mode?: "reuse" | "replace" | "serverless" | "blocked";
  blockers?: string[];
  omitted_runner_fields?: string[];
  replacement?: { subnet: string | null; bootstrap_count: number; managed_scaling: boolean;
    service_role: string | null; instance_profile: string | null };
  approval?: string;
  snapshot?: string;
  inventory?: string;
  baseline_sha256?: string;
  datasets?: string[];
  submission: {
    jar: string; main_class: string; environment: string; hidden_arguments?: boolean;
    parameters: Record<string, string>; spark_overrides: Record<string, string>;
  };
  cluster: {
    id: string; step: string; region: string; release: string | null; hours: number | null; state?: string;
    execution_role?: string; architecture?: string; original_timeout?: number;
    hourly_usd?: number; rate_note?: string;
    capacity: { role: string; types: string; target: string }[];
  };
  current_object: Record<string, string | number>;
  runs: { variant: string; jar: string; output?: string }[];
  warnings: string[];
}

interface Usage { model: string; input_tokens?: number; output_tokens?: number }
export interface BuildProgress {
  state: "running" | "succeeded" | "failed";
  builder: "local" | "docker";
  elapsed_s: number;
  lines: string[];
}
export interface Proposal {
  repo?: string; region?: string;
  build_progress?: BuildProgress;
  id?: string; digest?: string; base?: string; build_sha?: string; diff?: string; stage_id?: number;
  scope?: "execution" | "stage"; analysis_id?: string; stage_ids?: number[]; paths?: string[];
  ranking_warning?: string;
  coverage?: { indexed_files: number; omitted_files: number; shared_files: number; shared_bytes: number;
    stages: number; linked_stages: number; stages_truncated: boolean };
  recommendations?: { title: string; evidence: string; impact: string; risk: string;
    confidence: "high" | "medium" | "low"; stage_ids: number[]; paths: string[] }[];
  monitor_only?: boolean;
  review?: ExperimentReview;
  assessment?: Assessment;
  local_experiment?: boolean;
  tag: string | null; branch?: string | null; diagnosis: string; rationale: string; risk: string; usage: Usage[];
}
export interface Comparison {
  status: "running" | "completed" | "validated" | "failed"; cluster_id: string; job_id?: string; states?: string[];
  cost_estimate?: { baseline?: number; candidate?: number; basis?: string; error?: string };
  baseline_s?: number; candidate_s?: number; metrics?: (Record<string, number | null> | null)[];
  run_keys?: string[];
  analysis?: ("pending" | "ready" | "failed" | "partial")[];
  analysis_notes?: (string | null)[];
  waiting_for_logs?: boolean;
  stage_impact?: {
    confidence: "high" | "possible" | "ambiguous" | "unavailable"; reason: string;
    source?: string; action?: string; method?: string; source_stage?: number;
    baseline?: Record<string, number | null>; metrics?: Record<string, number | null>;
  };
  additional_impacts?: (NonNullable<Comparison["stage_impact"]> & { source_stage: number })[];
}
export interface ExperimentReview {
  inputs_verified: boolean; outputs_verified: boolean;
  baseline_cost: number | null; candidate_cost: number | null; notes?: string; outcome?: string;
}
export interface Assessment { answer: string; model?: string; usage: Usage[] }
export interface ExperimentRecord extends Proposal {
  id: string; digest: string; run_key: string; created_at: string; status: string;
  platform?: string; model?: string; path?: string; parents?: string[]; legacy?: boolean;
  checksum?: string; comparison?: Comparison; url?: string; submitted?: boolean;
  events?: { at: string; status: string }[]; jar_paths?: Record<string, string>;
}
export interface ExperimentHistory {
  records: ExperimentRecord[];
  origins: { id: string; run_key: string }[];
}
export function getExperimentHistory(runKey: string, connection: string) {
  return request<ExperimentHistory>(`/api/results/${encodeURIComponent(runKey)}/experiments`,
    { headers: connectionHeaders(connection), cache: "no-store" });
}
export function getExperimentIndex(connection: string) {
  return request<string[]>("/api/experiments", { headers: connectionHeaders(connection), cache: "no-store" });
}
export function getAiModels(): Promise<string[]> {
  return request("/api/ai/models", { cache: "no-store" });
}
interface TrialReplies {
  build: { checksum: string; progress: BuildProgress };
  prepare: ExperimentPlan;
  launch: Comparison;
  status: Comparison;
  refresh: Comparison;
  review: ExperimentReview;
  assess: Assessment;
  delete: { deleted: boolean };
  publish: { url: string };
}
export function getBuildProgress(runKey: string, connection: string, id: string) {
  return request<{ progress: BuildProgress | null; checksum: string | null }>(
    `/api/results/${encodeURIComponent(runKey)}/experiments/${encodeURIComponent(id)}/build-progress`,
    { headers: connectionHeaders(connection), cache: "no-store", signal: AbortSignal.timeout(5000) });
}
export function resumeTrial(runKey: string, connection: string, id: string) {
  return request<Proposal & { checksum?: string; comparison?: Comparison; url?: string; submitted?: boolean }>(
    `/api/results/${encodeURIComponent(runKey)}/experiments/${encodeURIComponent(id)}`,
    { headers: connectionHeaders(connection), cache: "no-store" });
}
export function experimentRequest<A extends keyof TrialReplies | "propose">(
  runKey: string, connection: string, action: A, proposal: Proposal | undefined, fields: Record<string, unknown>,
): Promise<A extends keyof TrialReplies ? TrialReplies[A] : Proposal> {
  const suffix = action === "propose" ? "" : `/${proposal?.id}/${action}`;
  const scope = fields.scope === "execution" ? "confirm-execution" : "confirm-source";
  const history = fields.previous || (Array.isArray(fields.evidence_ids) && fields.evidence_ids.length);
  return request(`/api/results/${encodeURIComponent(runKey)}/experiments${suffix}`, {
    signal: action === "propose" ? AbortSignal.timeout(180_000) : undefined,
    method: "POST", redirect: "error", headers: { "Content-Type": "application/json", ...connectionHeaders(connection),
      "X-EMRScope-Experiment": action === "propose" ? scope + (history ? "-history" : "") : `confirm-${action}` },
    body: JSON.stringify(action === "propose" ? fields : { digest: proposal?.digest, ...fields }),
  });
}

export function getExperimentPreview(runKey: string, analysedAt: string, connection: string, region: string): Promise<ExperimentPlan> {
  const query = new URLSearchParams({ analysed_at: analysedAt, region });
  return request(`/api/results/${encodeURIComponent(runKey)}/experiment-preview?${query}`,
    { headers: connectionHeaders(connection), cache: "no-store" });
}

export interface SourceBranch {
  name: string;
  sha: string;
}

export function getSourceBranches(repo: string): Promise<SourceBranch[]> {
  return request(`/api/source/${encodeURIComponent(repo)}/branches`);
}

export function getSourceLinks(runKey: string, repo: string, sha: string): Promise<Record<number, string>> {
  return request(`/api/results/${encodeURIComponent(runKey)}/source/${encodeURIComponent(repo)}/${encodeURIComponent(sha)}`);
}

export interface DeployedSource {
  version: string;
  /** The configured version tag key, "app_name" or "run_name". */
  version_source: string;
  tag: string;
  sha: string;
}

/** The commit of the run's deployed version tag; 404 when the run or repo has none. */
export function getDeployedSource(runKey: string, repo: string): Promise<DeployedSource> {
  return request(`/api/results/${encodeURIComponent(runKey)}/source/${encodeURIComponent(repo)}/deployed`);
}

/** GitHub blob URLs (append #L<line>) for the run's frame filenames unique in the commit. */
export function getSourceFiles(runKey: string, repo: string, sha: string): Promise<Record<string, string>> {
  return request(`/api/results/${encodeURIComponent(runKey)}/source/${encodeURIComponent(repo)}/${encodeURIComponent(sha)}/files`);
}

/** Task detail for one stage, live from the run's event cache (404 once the cache is gone). */
export function getStageDetail(runKey: string, stageId: number): Promise<StageDetail> {
  return request(`/api/results/${encodeURIComponent(runKey)}/stages/${stageId}`);
}

/** Blank profile or region are left out, so the backend uses the default credential chain. */
export function startAnalyze(body: AnalyzeBody & { connection?: string }): Promise<{ job_id: string }> {
  const payload: AnalyzeBody = { ref: body.ref };
  if (body.profile) payload.profile = body.profile;
  if (body.region) payload.region = body.region;
  if (body.refresh !== undefined) payload.refresh = body.refresh;
  return request("/api/analyze", {
    method: "POST",
    headers: { "Content-Type": "application/json", ...connectionHeaders(body.connection) },
    body: JSON.stringify(payload),
  });
}

export function previewEvidence(runKey: string, traces = false): Promise<Record<string, unknown>> {
  return request(`/api/results/${encodeURIComponent(runKey)}/evidence?traces=${traces}`);
}

export interface ChatTurn {
  question: string;
  answer: string;
  traces: boolean;
}

export interface ChatRequest {
  model?: string;
  question: string;
  history: ChatTurn[];
  analysed_at: string;
  traces: boolean;
  source?: { repo: string; sha: string; stage_id?: number; commit_source?: "version_tag" };
}

export interface SourceFrameEvidence {
  file: string;
  path: string;
  line: number;
  method: string | null;
  start_line?: number;
  end_line?: number;
  truncated?: boolean;
  code?: string;
  code_omitted?: string;
  nearby_candidates?: { line: number; operation: string }[];
}

export interface StageSourceEvidence {
  stage_id: number;
  call_site_line: number;
  nearby_candidates: { line: number; operation: string }[];
  commit_sha?: string;
  commit_source?: "version_tag" | "branch";
  deployment_verified?: boolean;
  frames?: SourceFrameEvidence[];
}

interface AiReply {
  diagnosis: string;
  usage?: Usage[];
  evidence: Record<string, unknown> & { stage_source?: StageSourceEvidence };
}

export function previewChat(runKey: string, body: ChatRequest): Promise<Record<string, unknown>> {
  return request(`/api/results/${encodeURIComponent(runKey)}/chat?preview=true`, {
    method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(body),
  });
}

export function chatRun(runKey: string, body: ChatRequest): Promise<AiReply> {
  const consent = `confirm${body.traces ? "-traces" : ""}${body.source ? "-source" : ""}`;
  return request(`/api/results/${encodeURIComponent(runKey)}/chat`, {
    method: "POST", redirect: "error", body: JSON.stringify(body),
    headers: { "Content-Type": "application/json", "X-EMRScope-AI": consent },
  });
}

export function diagnoseRun(runKey: string, traces = false): Promise<AiReply> {
  return request(`/api/results/${encodeURIComponent(runKey)}/diagnosis`, {
    method: "POST", headers: { "X-EMRScope-AI": traces ? "confirm-traces" : "confirm" },
  });
}

export function getJob(id: string): Promise<Job> {
  return request(`/api/jobs/${encodeURIComponent(id)}`);
}
