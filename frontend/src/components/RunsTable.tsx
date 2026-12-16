// The runs table: one row per run, plus an inline progress row for a running analysis.
import { Fragment } from "react";
import type { KeyboardEvent, MouseEvent } from "react";
import type { AuthRequiredError } from "../api";
import { durationBetween, fmtDateTime, fmtDuration } from "../format";
import type { RunSummary } from "../types";
import { AnalysedBadge, StateBadge } from "./Badges";
import JobProgress from "./JobProgress";

/** An analysis started from this table: jobId is null while the start request is in flight;
 * error is set once starting or running it failed. */
export interface ActiveJob {
  jobId: string | null;
  error: string | null;
}

interface Props {
  runs: RunSummary[];
  selected: string | null;
  jobs: Record<string, ActiveJob>;
  onRowClick: (run: RunSummary) => void;
  onAnalyse: (run: RunSummary, refresh: boolean) => void;
  onDone: (runKey: string) => void;
  onFailed: (runKey: string, error: string) => void;
  onAuthError: (e: AuthRequiredError) => void;
}

const COLUMNS = 7;

export default function RunsTable({
  runs, selected, jobs, onRowClick, onAnalyse, onDone, onFailed, onAuthError,
}: Props) {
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
  return (
    <table className="runs">
      <thead>
        <tr>
          <th scope="col">Name</th>
          <th scope="col">Ref</th>
          <th scope="col">State</th>
          <th scope="col">Started</th>
          <th scope="col" className="num">Duration</th>
          <th scope="col">Analysis</th>
          <th scope="col"><span className="visually-hidden">Actions</span></th>
        </tr>
      </thead>
      <tbody>
        {runs.map((run) => {
          const job = jobs[run.run_key];
          const isSelected = selected === run.run_key;
          return (
            <Fragment key={run.run_key}>
              <tr className={isSelected ? "run-row selected" : "run-row"} tabIndex={0}
                aria-selected={isSelected} onClick={() => onRowClick(run)}
                onKeyDown={(e) => onKey(e, run)}>
                <td>{run.name}</td>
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
              {job && (
                <tr className="progress-row">
                  <td colSpan={COLUMNS}>
                    {job.error
                      ? <p className="job-error">Analysis failed: {job.error}</p>
                      : job.jobId === null
                        ? <p>Starting analysis…</p>
                        : <JobProgress jobId={job.jobId} onDone={onDone} onAuthError={onAuthError}
                            onFailed={(error) => onFailed(run.run_key, error)} />}
                  </td>
                </tr>
              )}
            </Fragment>
          );
        })}
      </tbody>
    </table>
  );
}
