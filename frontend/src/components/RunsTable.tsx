import { useMemo, useRef, type KeyboardEvent, type MouseEvent } from "react";
import { durationBetween, fmtDateTime, fmtDuration } from "../format";
import type { RunSummary } from "../types";
import { AnalysedBadge, StateBadge } from "./Badges";
import { sortRows } from "./tabs/SortableTable";

/** An analysis started from this table: jobId is null while the start request is in flight;
 * error is set once starting or running it failed. */
export interface ActiveJob {
  jobId: string | null;
  error: string | null;
  name: string;
}

const keys = {
  Name: (r: RunSummary) => r.name.toLowerCase(),
  Started: (r: RunSummary) => r.started_at ? Date.parse(r.started_at) : null,
  Duration: (r: RunSummary) => durationBetween(r.started_at, r.ended_at),
  State: (r: RunSummary) => r.state,
};
export type RunSort = { field: keyof typeof keys; dir: "ascending" | "descending" };

interface Props {
  runs: RunSummary[];
  selected: string | null;
  jobs: Record<string, ActiveJob>;
  onRowClick: (run: RunSummary) => void;
  onAnalyse: (run: RunSummary, refresh: boolean) => void;
  sort: RunSort;
  onSort: (s: RunSort) => void;
  page: number;
  onPage: (page: number) => void;
  size: number;
  onSize: (size: number) => void;
  partial: boolean;
}

export default function RunsTable({
  runs, selected, jobs, onRowClick, onAnalyse, sort, onSort, page, onPage, size, onSize, partial,
}: Props) {
  const viewport = useRef<HTMLDivElement>(null);
  const sorted = useMemo(() => sortRows(runs, keys[sort.field], sort.dir), [runs, sort]);
  const pages = Math.ceil(sorted.length / size);
  const current = Math.min(page, pages);
  const start = (current - 1) * size;
  const numbers = Array.from({ length: pages }, (_, i) => i + 1)
    .filter(n => n === 1 || n === pages || Math.abs(n - current) <= 1 || pages <= 6);
  const go = (n: number) => {
    if (viewport.current) viewport.current.scrollTop = 0;
    onPage(n);
  };
  const column = (field: RunSort["field"]) => {
    const direction = field === sort.field ? sort.dir : undefined;
    const descending = direction ? direction === "ascending" : field === "Started" || field === "Duration";
    return <th scope="col" aria-sort={direction} className={field === "Duration" ? "num" : ""}>
      <button className="sort-button" onClick={() => {
        go(1);
        onSort({ field, dir: descending ? "descending" : "ascending" });
      }}>{field}<span aria-hidden="true">{direction === "ascending" ? " ↑" : direction ? " ↓" : " ↕"}</span></button>
    </th>;
  };
  const running = (job: ActiveJob | undefined) => job !== undefined && job.error === null;
  const act = (e: MouseEvent, run: RunSummary, refresh: boolean) => {
    e.stopPropagation();
    onAnalyse(run, refresh);
  };
  const onKey = (e: KeyboardEvent, run: RunSummary) => {
    if (e.target === e.currentTarget && (e.key === "Enter" || e.key === " ")) {
      e.preventDefault();
      onRowClick(run);
    }
  };
  return <>
    <div className="run-viewport" ref={viewport}>
    <table className="runs" aria-label="Executions">
      <thead>
        <tr>
          {column("Name")}
          <th scope="col">Ref</th>
          {column("State")}
          {column("Started")}
          {column("Duration")}
          <th scope="col">Analysis</th>
          <th scope="col"><span className="visually-hidden">Actions</span></th>
        </tr>
      </thead>
      <tbody>
        {sorted.slice(start, start + size).map((run) => {
          const job = jobs[run.run_key];
          const isSelected = selected === run.run_key;
          return (
              <tr key={run.run_key} className={isSelected ? "run-row selected" : "run-row"} tabIndex={0}
                aria-selected={isSelected} onClick={() => onRowClick(run)}
                onKeyDown={(e) => onKey(e, run)}>
                <td><strong>{run.name}</strong>
                  <div className="run-meta">{run.platform === "serverless" ? "Serverless" : "EMR"}
                    {(run.application_name || run.cluster_name) && (run.application_name || run.cluster_name) !== run.name &&
                      ` · ${run.application_name || run.cluster_name}`}</div>
                </td>
                <td><code>{run.ref}</code></td>
                <td><StateBadge state={run.state} /></td>
                <td>{fmtDateTime(run.started_at)}</td>
                <td className="num">{fmtDuration(durationBetween(run.started_at, run.ended_at))}</td>
                <td>
                  {run.analysed
                    ? <AnalysedBadge counts={run.counts} />
                    : <span className="muted">Not analysed</span>}
                </td>
                <td className="actions">
                  {run.analysed && (
                    <button type="button" disabled={running(job)}
                      onClick={(e) => act(e, run, true)}>Re-analyse</button>
                  )}
                  {!run.analysed && isSelected && (
                    <button type="button" className="primary"
                      disabled={running(job)}
                      onClick={(e) => act(e, run, false)}>Analyse</button>
                  )}
                </td>
              </tr>
          );
        })}
      </tbody>
    </table>
    </div>
    <nav className="pagination" aria-label="Execution pages">
      <span aria-live="polite">Showing {start + 1}–{Math.min(start + size, runs.length)} of {runs.length}{partial && " loaded"}</span>
      <label>Rows per page <select value={size} onChange={e => { go(1); onSize(Number(e.target.value)); }}>
        {[10, 25, 50, 100].map(n => <option key={n}>{n}</option>)}
      </select></label>
      <div className="page-buttons">
        <button disabled={current === 1} onClick={() => go(current - 1)}>Previous</button>
        {numbers.map((n, i) => <span key={n}>
          {i > 0 && numbers[i - 1] < n - 1 && <span aria-hidden="true"> … </span>}
          <button aria-current={current === n ? "page" : undefined} aria-label={`Page ${n}`} onClick={() => go(n)}>{n}</button>
        </span>)}
        <button disabled={current === pages} onClick={() => go(current + 1)}>Next</button>
      </div>
    </nav>
  </>;
}
