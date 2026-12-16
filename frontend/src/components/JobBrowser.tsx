// Route "/": runs listed live from AWS; open an analysed run or analyse a new one.
import { useCallback, useEffect, useMemo, useState } from "react";
import { useNavigate } from "react-router";
import { AuthRequiredError, getProfiles, getRuns, startAnalyze } from "../api";
import { useStoredChoice } from "../storage";
import type { AnalyzeBody, PlatformFilter, RunsParams, RunSummary } from "../types";
import AuthBanner from "./AuthBanner";
import RunFilters, { REGION_RE } from "./RunFilters";
import type { FilterValues } from "./RunFilters";
import RunsTable from "./RunsTable";
import type { ActiveJob } from "./RunsTable";

const NAME_DEBOUNCE_MS = 400;

function message(e: unknown): string {
  return e instanceof Error ? e.message : String(e);
}

export default function JobBrowser() {
  const navigate = useNavigate();
  const [storedProfile, setProfile] = useStoredChoice("emrscope.profile");
  const [storedRegion, setRegion] = useStoredChoice("emrscope.region");
  const [platform, setPlatform] = useState<PlatformFilter>("all");
  const [since, setSince] = useState("7d");
  const [nameInput, setNameInput] = useState("");
  const [name, setName] = useState("");
  const [stateFilter, setStateFilter] = useState("");

  const [profiles, setProfiles] = useState<string[] | null>(null);
  const [defaultRegion, setDefaultRegion] = useState<string | null>(null);
  const [runs, setRuns] = useState<RunSummary[]>([]);
  const [loading, setLoading] = useState(false);
  const [reload, setReload] = useState(0);
  const [error, setError] = useState<string | null>(null);
  const [authError, setAuthError] = useState<AuthRequiredError | null>(null);
  const [selected, setSelected] = useState<string | null>(null);
  const [jobs, setJobs] = useState<Record<string, ActiveJob>>({});

  const fail = useCallback((e: unknown) => {
    if (e instanceof AuthRequiredError) setAuthError(e);
    else setError(message(e));
  }, []);

  // "" is "Default credentials (environment)": no profile is sent, so boto3 uses its default
  // chain (for example exported AWS_ACCESS_KEY_ID / AWS_SESSION_TOKEN). A remembered profile
  // that is no longer configured falls back to it rather than giving 400s.
  const profile = storedProfile && profiles?.includes(storedProfile) ? storedProfile : "";
  const region = storedRegion ?? defaultRegion ?? "";
  const regionOk = region === "" || REGION_RE.test(region);
  const ready = profiles !== null;

  useEffect(() => {
    let cancelled = false;
    getProfiles()
      .then((p) => {
        if (cancelled) return;
        setDefaultRegion(p.default_region);
        setProfiles(p.profiles);
      })
      .catch((e: unknown) => {
        if (cancelled) return;
        fail(e);
        setProfiles([]);
      });
    return () => {
      cancelled = true;
    };
  }, [fail]);

  useEffect(() => {
    const t = setTimeout(() => setName(nameInput.trim()), NAME_DEBOUNCE_MS);
    return () => clearTimeout(t);
  }, [nameInput]);

  useEffect(() => {
    if (!ready || !regionOk) return;
    let cancelled = false;
    setLoading(true);
    const params: RunsParams = { platform, since };
    if (profile) params.profile = profile;
    if (region) params.region = region;
    if (name) params.name = name;
    getRuns(params)
      .then((r) => {
        if (cancelled) return;
        setRuns(r);
        setError(null);
        setAuthError(null);
      })
      .catch((e: unknown) => {
        if (cancelled) return;
        setRuns([]);
        fail(e);
      })
      .finally(() => {
        if (!cancelled) setLoading(false);
      });
    return () => {
      cancelled = true;
    };
  }, [ready, regionOk, profile, region, platform, since, name, reload, fail]);

  const states = useMemo(() => [...new Set(runs.map((r) => r.state))].sort(), [runs]);
  const shown = stateFilter ? runs.filter((r) => r.state === stateFilter) : runs;

  const onChange = (patch: Partial<FilterValues>) => {
    if (patch.profile !== undefined) setProfile(patch.profile);
    if (patch.region !== undefined) setRegion(patch.region);
    if (patch.platform !== undefined) setPlatform(patch.platform);
    if (patch.since !== undefined) setSince(patch.since);
    if (patch.name !== undefined) setNameInput(patch.name);
    if (patch.state !== undefined) setStateFilter(patch.state);
  };

  const setJob = (runKey: string, job: ActiveJob) => setJobs((j) => ({ ...j, [runKey]: job }));

  const onRowClick = (run: RunSummary) => {
    if (run.analysed) navigate(`/runs/${encodeURIComponent(run.run_key)}`);
    else setSelected((s) => (s === run.run_key ? null : run.run_key));
  };

  const onAnalyse = (run: RunSummary, refresh: boolean) => {
    setJob(run.run_key, { jobId: null, error: null });
    const body: AnalyzeBody = { ref: run.ref };
    if (profile) body.profile = profile;
    if (region && regionOk) body.region = region;
    body.refresh = refresh;
    startAnalyze(body)
      .then(({ job_id }) => setJob(run.run_key, { jobId: job_id, error: null }))
      .catch((e: unknown) => {
        if (e instanceof AuthRequiredError) setAuthError(e);
        setJob(run.run_key, { jobId: null, error: message(e) });
      });
  };

  const onDone = useCallback((runKey: string) => {
    navigate(`/runs/${encodeURIComponent(runKey)}`);
  }, [navigate]);

  const onFailed = useCallback((runKey: string, err: string) => {
    setJobs((j) => ({ ...j, [runKey]: { jobId: j[runKey]?.jobId ?? null, error: err } }));
  }, []);

  return (
    <main className="page">
      <header className="page-header">
        <h1>Runs</h1>
        <p className="muted">
          Spark runs listed live from AWS. Open an analysed run, or pick one to analyse.
        </p>
      </header>
      {authError && <AuthBanner error={authError} profile={profile} />}
      {error && <div className="banner banner-critical" role="alert">{error}</div>}
      <RunFilters
        values={{ profile, region, platform, since, name: nameInput, state: stateFilter }}
        profiles={profiles ?? []} defaultRegion={defaultRegion} states={states} loading={loading}
        onChange={onChange} onRefresh={() => setReload((n) => n + 1)} />
      <div className={loading ? "table-wrap refreshing" : "table-wrap"} aria-busy={loading}>
        {shown.length > 0 ? (
          <RunsTable runs={shown} selected={selected} jobs={jobs} onRowClick={onRowClick}
            onAnalyse={onAnalyse} onDone={onDone} onFailed={onFailed} onAuthError={setAuthError} />
        ) : (
          <p className="empty">{loading ? "Loading runs…" : "No runs match these filters."}</p>
        )}
      </div>
    </main>
  );
}
