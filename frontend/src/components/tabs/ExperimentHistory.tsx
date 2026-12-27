import { useEffect, useState } from "react";
import { Link } from "react-router";
import { experimentRequest, getExperimentHistory, getExperimentIndex,
  type Comparison, type ExperimentHistory, type ExperimentRecord } from "../../api";
import { fmtBytes, fmtCount, fmtDateTime, fmtDuration, fmtPercent } from "../../format";
import { InlineBar } from "./SortableTable";
import "./experiment.css";

const metrics = [
  ["duration_ms", "Spark elapsed", fmtDuration], ["slowest_stage_ms", "Slowest stage", fmtDuration],
  ["jobs", "Jobs", fmtCount], ["stages", "Stages", fmtCount], ["tasks", "Tasks", fmtCount],
  ["executors_peak", "Peak executors", fmtCount], ["slot_utilisation", "Slot utilisation", fmtPercent],
  ["input_bytes", "Input", fmtBytes], ["output_bytes", "Output", fmtBytes],
  ["shuffle_read_bytes", "Shuffle read", fmtBytes], ["shuffle_write_bytes", "Shuffle write", fmtBytes],
  ["disk_spill_bytes", "Disk spill", fmtBytes], ["memory_spill_bytes", "Memory spill", fmtBytes],
  ["failed_tasks", "Failed tasks", fmtCount], ["gc_ratio", "Garbage collection", fmtPercent],
  ["cpu_efficiency", "CPU efficiency", fmtPercent],
] as const;
const hours = new Intl.NumberFormat(undefined, { maximumFractionDigits: 6 });
const fmtHours = (n: number | null) => n === null ? "—" : hours.format(n);
const serverlessMetrics = [
  ["queued_ms", "Queue time", fmtDuration],
  ["billed_vCPUHour", "Billed vCPU-hours", fmtHours],
  ["billed_memoryGBHour", "Billed memory GB-hours", fmtHours],
  ["billed_storageGBHour", "Billed storage GB-hours", fmtHours],
  ["total_vCPUHour", "Total vCPU-hours", fmtHours],
  ["total_memoryGBHour", "Total memory GB-hours", fmtHours],
  ["total_storageGBHour", "Total storage GB-hours", fmtHours],
] as const;

export function delta(before?: number | null, after?: number | null) {
  if (before == null || after == null) return "—";
  if (before === after) return "0%";
  if (before === 0) return "From zero";
  const pct = Math.abs((after / before - 1) * 100);
  if (pct < 0.05) return after > before ? "Up <0.1%" : "Down <0.1%";
  return `${after > before ? "+" : "-"}${pct.toFixed(1)}%`;
}

// Volume and parallelism changes alone aren't wins or regressions.
const lower = new Set(["runtime", "cost", "duration_ms", "slowest_stage_ms", "gc_ratio",
  "failed_tasks", "disk_spill_bytes", "memory_spill_bytes", ...serverlessMetrics.map(([key]) => key)]);
function direction(key: string, before?: number | null, after?: number | null) {
  if (before == null || after == null || before === after) return "";
  const higher = key === "cpu_efficiency" || key === "slot_utilisation";
  if (!higher && !lower.has(key)) return "";
  return (after > before) === higher ? "exp-better" : "exp-worse";
}

function costs(estimate?: Comparison["cost_estimate"], baseline?: number | null, candidate?: number | null) {
  const amount = (manual?: number | null, estimated?: number) =>
    manual != null ? `${manual} (manual)` : estimated != null ? `${estimated} (est.)` : "—";
  return {
    before: baseline ?? estimate?.baseline, after: candidate ?? estimate?.candidate,
    beforeText: amount(baseline, estimate?.baseline), afterText: amount(candidate, estimate?.candidate),
  };
}

type MetricRow = {
  key: string; label: string; before?: number | null; after?: number | null;
  beforeText: string; afterText: string;
};

function metricRows([before, after]: NonNullable<Comparison["metrics"]>, serverless = false, stage = false): MetricRow[] {
  return (serverless ? [...serverlessMetrics, ...metrics] : metrics).map(([key, label, format]) => ({
    key, label: stage && key === "duration_ms" ? "Stage elapsed" : label,
    before: before?.[key], after: after?.[key],
    beforeText: format(before?.[key] ?? null), afterText: format(after?.[key] ?? null),
  }));
}

function MetricTable({ rows, name }: { rows: MetricRow[]; name: string }) {
  const [showAll, setShowAll] = useState(false);
  const available = rows.filter(r => r.before != null || r.after != null);
  const unchanged = available.filter(r => r.before === r.after).length;
  const visible = showAll ? available : available.filter(r => r.before !== r.after);
  return <>
    {!!visible.length && <div className="table-wrap">
      <table className="data-table exp-metrics" aria-label={name}>
        <thead><tr><th scope="col">Metric</th>
          {["Baseline", "Candidate", "Change"].map(title => <th className="num" scope="col" key={title}>{title}</th>)}
        </tr></thead>
        <tbody>{visible.map(({ key, label, before, after, beforeText, afterText }) => {
          const max = Math.max(before ?? 0, after ?? 0);
          const tone = direction(key, before, after);
          return <tr key={key}>
            <th scope="row">{label}</th>
            <td className="num">{before == null ? "—" : <InlineBar value={before} max={max} text={beforeText} />}</td>
            <td className="num">{after == null ? "—" : <InlineBar value={after} max={max} text={afterText} />}</td>
            <td className="num"><strong className={tone}>{delta(before, after)}</strong>{" "}
              {tone && <span className="visually-hidden">{tone === "exp-better" ? "improvement" : "regression"}</span>}
            </td>
          </tr>;
        })}</tbody>
      </table>
    </div>}
    {!!unchanged && <button type="button" className="exp-toggle" aria-expanded={showAll} onClick={() => setShowAll(!showAll)}>
      {showAll ? "Hide" : "Show"} {unchanged} unchanged {unchanged === 1 ? "metric" : "metrics"}
    </button>}
  </>;
}

export function ComparisonTable({ comparison: c, serverless, baseline, candidate, inputsVerified, outputsVerified, url, draftId }: {
  comparison: Comparison; serverless: boolean; baseline?: number | null; candidate?: number | null;
  inputsVerified?: boolean; outputsVerified?: boolean; url?: string; draftId?: string;
}) {
  const estimate = c.cost_estimate;
  const cost = costs(estimate, baseline, candidate);
  const seconds = (n?: number) => n == null ? "—" : `${n}s`;
  const runtime = { key: "runtime", label: serverless ? "Job execution" : "Step elapsed",
    before: c.baseline_s, after: c.candidate_s, beforeText: seconds(c.baseline_s), afterText: seconds(c.candidate_s) };
  const validated = c.status === "validated";
  const checked = inputsVerified && outputsVerified;
  return <>
    <section className="exp-outcome" aria-label="Trial outcome">
      <div className="card-title-row">
        <h3>{validated ? "Paired replay" : "Historical comparison"} · {c.status}</h3>
        {url && <a id={draftId} className="exp-pr" href={url} target="_blank" rel="noreferrer">Open draft PR</a>}
      </div>
      <dl>
        <div><dt className="eyebrow">Runtime</dt><dd>
          <strong className={direction("runtime", runtime.before, runtime.after)}>
            {delta(runtime.before, runtime.after)} {serverless ? "execution" : "step"} time
          </strong>
          {runtime.beforeText} → {runtime.afterText}
        </dd></div>
        <div><dt className="eyebrow">Compute cost · USD</dt><dd>
          <strong className={direction("cost", cost.before, cost.after)}>{delta(cost.before, cost.after)}</strong>
          {cost.beforeText} → {cost.afterText}
        </dd></div>
        <div><dt className="eyebrow">Verification</dt><dd>
          <strong className={validated || checked ? "exp-better" : ""}>
            {validated ? "Outputs match" : checked ? "Manually verified" : "Not verified"}
          </strong>
          {validated ? "Configured outputs match." :
            `Manual checks: inputs ${inputsVerified ? "confirmed" : "unchecked"} · outputs ${outputsVerified ? "confirmed" : "unchecked"}`}
        </dd></div>
      </dl>
      {!validated && <p>Differences in inputs, load or capacity can affect the result.</p>}
    </section>
    <h3>Baseline vs candidate</h3>
    <p className="exp-caption">Change is relative to baseline. Bars share a scale within each row. — means unavailable.</p>
    <MetricTable name="Experiment comparison" rows={[runtime, { key: "cost", label: "Compute (USD)", ...cost },
      ...metricRows(c.metrics ?? [], serverless)]} />
    <div className="exp-caption">
      <p>{serverless ? "AWS job execution excludes queue time. Billed usage excludes idle pre-initialized workers." :
        "Step time excludes cluster startup and orchestration."}</p>
      {estimate?.basis && <p>Estimate, not an invoice: {estimate.basis}</p>}
      {estimate?.error && <p>Compute estimate unavailable: {estimate.error}</p>}
    </div>
    {[c.stage_impact, ...(c.additional_impacts ?? [])].map((impact, i) => {
      if (!impact) return null;
      const before = impact.baseline, after = impact.metrics;
      return <details key={i}>
        <summary>Stage comparison {impact.source_stage ?? before?.stage_id} · {impact.confidence}</summary>
        <p>{impact.reason} A match does not establish causation.</p>
        {before && after && <>
          <p>{[impact.source, impact.method, impact.action,
            `Stage ${before.stage_id ?? "—"} → ${after.stage_id ?? "—"}`].filter(Boolean).join(" · ")}</p>
          <MetricTable name="Stage comparison" rows={metricRows([before, after], false, true)} />
        </>}
      </details>;
    })}
  </>;
}

export function ReviewedDiff({ diff }: { diff: string }) {
  return <pre className="experiment-diff" tabIndex={0}><code>{diff.split(/(?<=\n)/).map((line, i) => {
    const header = line.startsWith("--- a/") || line.startsWith("+++ b/");
    const kind = header ? "file-header" : line.startsWith("+") ? "addition" : line.startsWith("-") ? "removal" : undefined;
    return <span key={i} className={kind}>{line}</span>;
  })}</code></pre>;
}

export function HistoryIndex({ connection }: { connection: string }) {
  const [open, setOpen] = useState(false);
  const [keys, setKeys] = useState<string[]>();
  const [selected, setSelected] = useState("");
  const [error, setError] = useState("");
  useEffect(() => {
    if (!open) return;
    let cancelled = false;
    setError("");
    setKeys(undefined);
    getExperimentIndex(connection).then(rows => {
      if (!cancelled) setKeys(rows);
    }).catch(e => { if (!cancelled) setError(e.message); });
    return () => { cancelled = true; };
  }, [connection, open]);
  const baseline = keys?.includes(selected) ? selected : keys?.[0];
  return <details className="exp-index" onToggle={e => setOpen(e.currentTarget.open)}>
    <summary>Code optimisation history · All dates</summary>
    {open && (error ? <p role="alert">{error}</p> : !keys ? "Loading…" : !baseline ?
      <p>No local experiments for this AWS account. Check the selected environment.</p> : <>
      <div className="filter-row">
        <label className="field">Baseline execution
          <select value={baseline} onChange={e => setSelected(e.target.value)}>
            {keys.map(k => <option key={k}>{k}</option>)}
          </select>
        </label>
        <Link to={`/runs/${encodeURIComponent(baseline)}`}>Open baseline report</Link>
      </div>
      <ArchivedHistory key={baseline} connection={connection} runKey={baseline} />
    </>)}
  </details>;
}

export function useHistory(runKey: string, connection?: string, busy = false) {
  const [data, setData] = useState<ExperimentHistory>({ records: [], origins: [] });
  const [error, setError] = useState("");
  const [revision, setRevision] = useState(0);
  useEffect(() => {
    if (!connection || busy) return;
    let cancelled = false;
    getExperimentHistory(runKey, connection).then(history => {
      if (!cancelled) { setData(history); setError(""); }
    }).catch(e => { if (!cancelled) setError(e.message); });
    return () => { cancelled = true; };
  }, [connection, runKey, revision, busy]);
  function updateComparison(id: string, comparison: Comparison) {
    setData(current => ({ ...current, records: current.records.map(t => t.id === id ? { ...t, comparison } : t) }));
  }
  return { ...data, error, reload: () => setRevision(n => n + 1), updateComparison };
}

export function AnalysisRecovery({ comparison, runKey, busy, onRetry }: {
  comparison: Comparison; runKey: string; busy?: boolean; onRetry: () => void;
}) {
  if (comparison.status !== "completed" && comparison.status !== "validated") return null;
  if (comparison.analysis?.includes("pending")) return <p role="status">
    {comparison.waiting_for_logs ? "Waiting for cluster termination and Spark history." : "Collecting Spark metrics…"}
  </p>;
  if (!comparison.analysis?.some((s, i) =>
    comparison.run_keys?.[i] !== runKey && (s === "partial" || s === "failed"))) return null;
  return <p className="banner banner-warning">
    Replay finished, but Spark metrics are missing.{" "}
    <button disabled={busy} onClick={onRetry}>Retry Spark analysis</button>
    {" "}Fetch logs without rerunning the workload.
  </p>;
}

export function ArchivedHistory({ runKey, connection }: { runKey: string; connection: string }) {
  const history = useHistory(runKey, connection);
  return <History history={history} connection={connection} />;
}

export function History({ history, connection, busy, onOpen, onDelete, activeId, onRetry }: {
  history: ReturnType<typeof useHistory>; connection: string; busy?: boolean;
  onOpen?: (id: string) => void; onDelete?: (id: string) => void;
  activeId?: string; onRetry?: () => void;
}) {
  const [error, setError] = useState("");
  const [deleting, setDeleting] = useState(false);
  const [checking, setChecking] = useState<string>();
  const [expanded, setExpanded] = useState<string[]>([]);
  async function check(t: ExperimentRecord, action: "refresh" | "status") {
    setChecking(t.id);
    setError("");
    try {
      const comparison = await experimentRequest(t.run_key, connection, action, t, {});
      history.updateComparison(t.id, comparison);
    } catch (e) {
      setError(e instanceof Error ? e.message : "Could not retrieve Spark metrics.");
    } finally {
      setChecking(undefined);
    }
  }
  useEffect(() => {
    if (busy || deleting || checking || error || history.error) return;
    const pending = expanded.map(id => history.records.find(t => t.id === id))
      .find(t => t && t.id !== activeId && t.comparison?.analysis?.includes("pending"));
    if (!pending) return;
    const timer = window.setTimeout(() => void check(pending, "status"), 5000);
    return () => window.clearTimeout(timer);
  }, [history.records, history.error, expanded, activeId, busy, deleting, checking, error, connection]);
  async function remove(t: ExperimentRecord) {
    if (!window.confirm("Delete this local experiment record, including its diff and review? AWS and GitHub are unchanged.")) return;
    setDeleting(true);
    setError("");
    try {
      await experimentRequest(t.run_key, connection, "delete", t, {});
      onDelete?.(t.id);
      history.reload();
    } catch (e) {
      setError(e instanceof Error ? e.message : "Could not delete experiment.");
    } finally {
      setDeleting(false);
    }
  }
  return <>
    {history.origins.map(o => <p key={o.id}>Replay of <Link to={`/runs/${o.run_key}`}>{o.run_key}</Link> · {o.id.slice(0, 8)}</p>)}
    {(history.error || error) && <p role="alert">{history.error || error}</p>}
    {!!history.records.length && <section className="card exp-panel" id="experiment-history" tabIndex={-1} aria-label="Experiment history">
      <div className="card-title-row"><h2>Experiment history ({history.records.length})</h2>
        <button disabled={busy || !!checking} onClick={() => { setError(""); history.reload(); }}>Refresh history</button></div>
      <p className="muted">Local to this account and baseline. Changes are relative to each trial’s baseline.
        A faster run alone does not verify equivalent results.</p>
      {history.records.map(t => {
        const c = t.comparison, review = t.review;
        const cost = costs(c?.cost_estimate, review?.baseline_cost, review?.candidate_cost);
        const source = review?.baseline_cost != null && review?.candidate_cost != null ? "manual" :
          review?.baseline_cost != null || review?.candidate_cost != null ? "mixed" : "est.";
        const complete = c?.status === "completed" || c?.status === "validated";
        return <details key={t.id} className="exp-record" id={`trial-${t.id}`} onToggle={e => {
          const open = e.currentTarget.open;
          setExpanded(ids => open ? [t.id, ...ids] : ids.filter(id => id !== t.id));
        }}>
          <summary>
            <span className="exp-record-label">
              <strong>{t.id.slice(0, 8)} · {t.scope === "execution" ? "Entire execution" : t.stage_id != null ? `Stage ${t.stage_id}` : "Replay"}</strong>
              <small>{[t.repo, t.branch ?? t.tag, t.paths && t.paths.length > 1 ? `${t.paths.length} files` :
                t.path?.split("/").pop(), fmtDateTime(t.created_at)].filter(Boolean).join(" · ")}</small>
            </span>
            <span className={direction("runtime", c?.baseline_s, c?.candidate_s)}>Time {delta(c?.baseline_s, c?.candidate_s)}</span>
            <span className={direction("cost", cost.before, cost.after)}>Cost {delta(cost.before, cost.after)}
              {cost.before != null && cost.after != null && ` (${source})`}</span>
            <span className="exp-state">{t.status.replaceAll("_", " ")}</span>
          </summary>
          {expanded.includes(t.id) && <>
          {complete && <ComparisonTable comparison={c} serverless={!!c.job_id || t.platform === "serverless"}
            baseline={review?.baseline_cost} candidate={review?.candidate_cost}
            inputsVerified={review?.inputs_verified} outputsVerified={review?.outputs_verified} url={t.url} />}
          {c && <p>{c.cluster_id} {c.job_id} {c.states?.join(" · ")}</p>}
          {c?.run_keys?.map((key, i) => <p key={key}>
            <Link to={`/runs/${key}`}>{i ? "Candidate" : "Baseline"} · {key}</Link> {c.analysis?.[i]} {c.analysis_notes?.[i]}
          </p>)}
          {c && <AnalysisRecovery comparison={c} runKey={t.run_key} busy={busy || deleting || !!checking}
            onRetry={() => t.id === activeId && onRetry ? onRetry() : check(t, "refresh")} />}
          {review && <p>Review: {review.outcome}. Manual checks: inputs {review.inputs_verified ? "confirmed" : "not confirmed"},
            {" "}outputs {review.outputs_verified ? "confirmed" : "not confirmed"}. {review.notes}</p>}
          {t.assessment && <p>Copilot assessment: {t.assessment.answer}</p>}
          {t.url && !complete && <p><a href={t.url} target="_blank" rel="noreferrer">Draft PR</a></p>}
          <p className="muted">{[fmtDateTime(t.created_at), t.repo, t.branch ?? t.tag].filter(Boolean).join(" · ")} <code>{t.build_sha}</code></p>
          {t.legacy && <p>Imported receipt. Original patch and diagnosis unavailable.</p>}
          {!!t.parents?.length && <p>Informed by: {t.parents.map(id => id.slice(0, 8)).join(", ")}</p>}
          <p>{t.local_experiment ? "EMRScope hypothesis" : t.usage?.[0]?.model ?? t.model ?? "Model not recorded"}</p>
          <p>{t.diagnosis}</p><p>{t.rationale}</p>{t.risk && <p>Risk: {t.risk}</p>}
          {t.recommendations?.map((r, i) => <p key={i}><strong>{r.title}</strong> · Stages {r.stage_ids.join(", ")}
            {" "}· {r.confidence} confidence · {r.evidence} Expected: {r.impact} Risk: {r.risk}</p>)}
          {t.diff && <details><summary>Reviewed diff</summary><ReviewedDiff diff={t.diff} /></details>}
          {t.checksum && <p>Candidate SHA-256: <code>{t.checksum}</code></p>}
          {Object.entries(t.jar_paths ?? {}).map(([variant, path]) => <p key={variant}>{variant}: <code>{path}</code></p>)}
          {t.events && <p>{t.events.map(e => e.status.replaceAll("_", " ")).join(" → ")}</p>}
          {t.build_progress && <details><summary>Build activity</summary>
            <pre className="build-log">{t.build_progress.lines.join("\n")}</pre></details>}
          <div className="exp-actions">
          {onOpen && (!t.monitor_only || t.submitted || t.status === "build_failed") &&
            <button className="primary" disabled={busy || deleting || checking === t.id} onClick={() => onOpen(t.id)}>Open experiment</button>}
          <button className="exp-delete" disabled={busy || deleting || checking === t.id || c?.status === "running" || t.status === "unconfirmed"}
            onClick={() => remove(t)}>Delete local record</button>
          </div>
          </>}
        </details>;
      })}
    </section>}
  </>;
}
