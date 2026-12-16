// Typed fetchers for the local emrscope API. Same origin only: no other network calls.
import type {
  AnalyzeBody, AuthKind, ErrorBody, Job, Profiles, ResultDetail, RunsParams, RunSummary,
  SavedResult,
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

async function request<T>(path: string, init: RequestInit = {}): Promise<T> {
  const res = await fetch(path, { ...init, headers: { Accept: "application/json", ...init.headers } });
  if (res.ok) {
    return (await res.json()) as T;
  }
  const body = await errorBody(res);
  if (res.status === 401 || (res.status === 403 && body.kind !== null)) {
    throw new AuthRequiredError(body.hint, body.kind, res.status, body.error);
  }
  throw new ApiError(body.error, res.status, body.hint, body.kind);
}

export function getProfiles(): Promise<Profiles> {
  return request("/api/profiles");
}

export function getRuns(params: RunsParams): Promise<RunSummary[]> {
  const q = new URLSearchParams();
  for (const key of ["profile", "region", "platform", "since", "name"] as const) {
    const value = params[key];
    if (value) q.set(key, value);
  }
  const qs = q.toString();
  return request(qs ? `/api/runs?${qs}` : "/api/runs");
}

export function getResults(): Promise<SavedResult[]> {
  return request("/api/results");
}

export function getResult(runKey: string): Promise<ResultDetail> {
  return request(`/api/results/${encodeURIComponent(runKey)}`);
}

/** Blank profile or region are left out, so the backend uses the default credential chain. */
export function startAnalyze(body: AnalyzeBody): Promise<{ job_id: string }> {
  const payload: AnalyzeBody = { ref: body.ref };
  if (body.profile) payload.profile = body.profile;
  if (body.region) payload.region = body.region;
  if (body.refresh !== undefined) payload.refresh = body.refresh;
  return request("/api/analyze", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(payload),
  });
}

export function getJob(id: string): Promise<Job> {
  return request(`/api/jobs/${encodeURIComponent(id)}`);
}
