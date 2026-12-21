// Route "/": runs listed live from AWS; open an analysed run or analyse a new one.
import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { Link, useNavigate } from "react-router";
import { AuthRequiredError, getRuns, startAnalyze, type RunList } from "../api";
import { useStoredChoice } from "../storage";
import type { AnalyzeBody, PlatformFilter, RunsParams, RunSummary } from "../types";
import AuthBanner from "./AuthBanner";
import { BAD_STATES, GOOD_STATES } from "./Badges";
import JobProgress from "./JobProgress";
import RunFilters, { REGION_RE } from "./RunFilters";
import type { FilterValues } from "./RunFilters";
import RunsTable from "./RunsTable";
import { HistoryIndex } from "./tabs/ExperimentHistory";
import type { ActiveJob, RunSort } from "./RunsTable";

const quickFilters = {
  All: () => true,
  Failed: (r: RunSummary) => BAD_STATES.has(r.state),
  Running: (r: RunSummary) => r.state === "RUNNING",
  Completed: (r: RunSummary) => GOOD_STATES.has(r.state),
  Analysed: (r: RunSummary) => r.analysed,
};
type Quick = keyof typeof quickFilters;
const quickKeys = Object.keys(quickFilters) as Quick[];

function message(e: unknown): string {
  return e instanceof Error ? e.message : String(e);
}

export default function JobBrowser({ account, regions = [], connection, visible = true }: {
  account?: string; regions?: string[]; connection?: string; visible?: boolean;
}) {
  const navigate = useNavigate();
  const [storedRegion, setRegion] = useStoredChoice(account ? `emrscope.region.${account}` : "emrscope.region");
  const [platform, setPlatform] = useState<PlatformFilter>("all");
  const [since, setSince] = useState("1h");
  const initialSearch = useRef(true);
  const sequence = useRef(0);
  const [nameInput, setNameInput] = useState("");
  const pattern = nameInput.trim().match(/^\/(.+)\/$/)?.[1];
  const [quick, setQuick] = useState<Quick>("All");
  const [stateFilter, setStateFilter] = useState("");
  const [page, setPage] = useState(1);
  const [storedSize, setSize] = useStoredChoice("emrscope.pageSize");
  const size = [10, 25, 50, 100].includes(Number(storedSize)) ? Number(storedSize) : 25;
  const [sort, setSort] = useState<RunSort>({ field: "Started", dir: "descending" });

  const defaultRegion = regions[0] ?? "eu-central-1";
  const [runs, setRuns] = useState<RunSummary[]>([]);
  const [loading, setLoading] = useState(false);
  const [updated, setUpdated] = useState("");
  const [older, setOlder] = useState<string>();
  const [extended, setExtended] = useState(false);
  const [pending, setPending] = useState<{ rows: RunList; count: number; time: string }>();
  const [finished, setFinished] = useState<string>();
  const [error, setError] = useState<string | null>(null);
  const [warnings, setWarnings] = useState<string[]>([]);
  const [authError, setAuthError] = useState<AuthRequiredError | null>(null);
  const [selected, setSelected] = useState<string | null>(null);
  const [jobs, setJobs] = useState<Record<string, ActiveJob>>({});

  const fail = useCallback((e: unknown) => {
    if (e instanceof AuthRequiredError) setAuthError(e);
    else setError(message(e));
  }, []);

  const region = storedRegion ?? defaultRegion;
  const regionOk = region === "" || REGION_RE.test(region);
  const listRuns = visible || sequence.current !== 0;

  function replaceSnapshot(rows: RunList, time: string) {
    setRuns(rows);
    setUpdated(time);
    setWarnings(rows.warnings ?? []);
    setOlder(rows.older);
    setExtended(false);
    setPending(undefined);
    setPage(1);
    setSelected(null);
  }

  const load = useCallback(async (cursor?: string, previous?: RunSummary[], keepHistory = false) => {
    const id = ++sequence.current;
    if (!regionOk) return;
    setLoading(true);
    const params: RunsParams = { platform, since, window: true };
    if (region) params.region = region;
    if (pattern) params.name = pattern;
    if (cursor) params.older = cursor;
    if (previous) params.refresh = true;
    try {
      const rows = await getRuns({ ...params, connection });
      if (sequence.current !== id) return;
      const widen = initialSearch.current && !rows.length && since === "1h" && !pattern;
      initialSearch.current = false;
      if (widen) {
        setSince("1d");
        return;
      }
      setError(null);
      setAuthError(null);
      if (cursor) {
        setRuns(current => {
          const merged = new Map(current.map(r => [r.run_key, r]));
          for (const r of rows) if (!merged.has(r.run_key)) merged.set(r.run_key, r);
          return Array.from(merged.values());
        });
        setOlder(rows.older);
        setExtended(true);
        setWarnings(current => Array.from(new Set([...current, ...(rows.warnings ?? [])])));
      } else {
        const time = new Date().toLocaleTimeString();
        const keys = new Set(previous?.map(r => r.run_key));
        const count = rows.filter(r => !keys.has(r.run_key)).length;
        if (previous?.length && (count || keepHistory)) {
          setPending({ rows, count, time });
          return;
        }
        replaceSnapshot(rows, time);
      }
    } catch (e) {
      if (sequence.current === id) fail(e);
    } finally {
      if (sequence.current === id) setLoading(false);
    }
  }, [connection, regionOk, region, platform, since, pattern, fail]);

  useEffect(() => {
    if (!listRuns) return;
    replaceSnapshot([], "");
    setError(null);
    setAuthError(null);
    setLoading(false);
    void load();
    return () => { sequence.current++; };
  }, [listRuns, load]);

  const states = useMemo(() => [...new Set(runs.map((r) => r.state))].sort(), [runs]);
  const matches = useMemo(() => {
    const q = nameInput.trim().toLowerCase();
    return !q || pattern ? runs : runs.filter(r =>
      [r.name, r.ref, r.run_key, r.application_name, r.cluster_name].some(v => v?.toLowerCase().includes(q)));
  }, [runs, nameInput, pattern]);
  const shown = useMemo(() => matches.filter(r =>
    (!stateFilter || r.state === stateFilter) && quickFilters[quick](r)), [matches, stateFilter, quick]);

  const onChange = (patch: Partial<FilterValues>) => {
    initialSearch.current = false;
    setPage(1);
    setSelected(null);
    if (patch.name === undefined) {
      setStateFilter(patch.state ?? "");
      setQuick("All");
    }
    if (patch.region !== undefined) setRegion(patch.region);
    if (patch.platform !== undefined) setPlatform(patch.platform);
    if (patch.since !== undefined) setSince(patch.since);
    if (patch.name !== undefined) setNameInput(patch.name);
  };

  const setJob = (runKey: string, job: ActiveJob) => setJobs((j) => ({ ...j, [runKey]: job }));

  const onRowClick = (run: RunSummary) => {
    if (run.analysed) navigate(`/runs/${encodeURIComponent(run.run_key)}`);
    else setSelected((s) => (s === run.run_key ? null : run.run_key));
  };

  const onAnalyse = (run: RunSummary, refresh: boolean) => {
    setSelected(run.run_key);
    setFinished(undefined);
    setJob(run.run_key, { name: run.name, jobId: null, error: null });
    const body: AnalyzeBody = { ref: run.ref };
    if (region && regionOk) body.region = region;
    body.refresh = refresh;
    startAnalyze({ ...body, connection })
      .then(({ job_id }) => setJob(run.run_key, { name: run.name, jobId: job_id, error: null }))
      .catch((e: unknown) => {
        if (e instanceof AuthRequiredError) setAuthError(e);
        setJob(run.run_key, { name: run.name, jobId: null, error: message(e) });
      });
  };

  const onDone = useCallback((runKey: string) => {
    setJobs(current => {
      const next = { ...current };
      delete next[runKey];
      return next;
    });
    setRuns(rows => rows.map(r => r.run_key === runKey ? { ...r, analysed: true, counts: null } : r));
    if (visible && selected === runKey) navigate(`/runs/${encodeURIComponent(runKey)}`);
    else setFinished(runKey);
  }, [navigate, visible, selected]);

  const onFailed = useCallback((runKey: string, err: string) => {
    setJobs((j) => ({ ...j, [runKey]: { ...j[runKey], error: err } }));
  }, []);

  if (!visible && !Object.keys(jobs).length) return null;
  return (
    <main className="page browser-page" hidden={!visible}>
      <header className="page-header">
        <div><h1>Executions</h1>
        {account && <p className="muted">AWS account: {account}</p>}</div>
        <p className="muted">
          {updated ? `Snapshot loaded at ${updated}` : "Open an analysed run, or pick one to analyse."}
        </p>
      </header>
      {visible && connection && <HistoryIndex key={connection} connection={connection} />}
      {authError && <AuthBanner error={authError} profile="" />}
      {error && <div className="banner banner-critical" role="alert">{error}</div>}
      {warnings.map((w) => <div key={w} className="banner banner-warning" role="status">{w}</div>)}
      {visible && <RunFilters
        values={{ region, platform, since, name: nameInput, state: stateFilter }}
        defaultRegion={defaultRegion} states={states} loading={loading}
        onChange={onChange} onRefresh={() => void load(undefined, runs, extended)} />}
      {pending && <div className="snapshot-notice" role="status">
        {pending.count ? `${pending.count} new execution${pending.count === 1 ? "" : "s"}` : "Updated snapshot available"}
        {extended && " · Switching resets loaded history."}
        <button onClick={() => replaceSnapshot(pending.rows, pending.time)}>Show latest</button>
        <button onClick={() => setPending(undefined)}>Keep current</button>
      </div>}
      {Object.entries(jobs).map(([key, job]) => <section key={key} className="analysis-progress">
        <strong>{job.name}</strong> <code>{key}</code>
        {job.error ? <p className="job-error">Analysis failed: {job.error}</p> :
          <JobProgress jobId={job.jobId} onDone={onDone} onAuthError={setAuthError} onFailed={err => onFailed(key, err)} />}
      </section>)}
      {finished && <p className="snapshot-notice">Analysis complete <Link to={`/runs/${encodeURIComponent(finished)}`}>
        Open report · {finished}</Link></p>}
      <div className="run-panel" aria-busy={loading}>
        <div className="quick-filters" role="group" aria-label="Filter loaded executions">
          {quickKeys.map(key => <button key={key} aria-pressed={!stateFilter && quick === key}
            onClick={() => { setQuick(key); setPage(1); setStateFilter(""); setSelected(null); }}>
            {key} <span>{matches.filter(quickFilters[key]).length}</span></button>)}
        </div>
        {shown.length > 0 ? (
          <RunsTable runs={shown} selected={selected} jobs={jobs} onRowClick={onRowClick}
            partial={!!older || !!warnings.length} sort={sort} onSort={setSort} page={page}
            onPage={n => { setPage(n); setSelected(null); }} size={size} onSize={n => setSize(String(n))}
            onAnalyse={onAnalyse} />
        ) : (
          loading ? <p className="empty skeleton" role="status">Loading runs… ({since})</p>
            : !error && !authError && regionOk && (
              <p className="empty">No runs match these filters in {older ? "the loaded history" : region || "the default region"}.
                Check the region, time range and platform.
                {regions.filter((r) => r !== region).map((r) => (
                  <button key={r} type="button" onClick={() => onChange({ region: r })}>Try {r}</button>
                ))}</p>
            )
        )}
        {older && <div className="older-window">
          <span>{extended ? "Part of the selected range loaded." : "Most recent 24 hours loaded."} Filters and counts apply to loaded runs.</span>
          <button disabled={loading || !!pending} onClick={() => void load(older)}>Load older executions</button>
        </div>}
        {loading && !!shown.length && <p role="status" className="empty">Fetching executions…</p>}
      </div>
    </main>
  );
}
