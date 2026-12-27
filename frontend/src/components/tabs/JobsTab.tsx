// Jobs: one sortable row per job, with an inline duration bar.
import { fmtCount, fmtDuration, fmtSeconds } from "../../format";
import type { JobSummary } from "../../types";
import { Badge } from "../Badges";
import SortableTable, { InlineBar, maxOf, type SortColumn } from "./SortableTable";

const MAX_IDS = 8;

/** The first ids, then "+N" for the rest. stage_ids may be cut short by the server, so the
 *  count comes from stage_count. */
export function stageList(j: Pick<JobSummary, "stage_ids" | "stage_count">): string {
  if (j.stage_count === 0 && j.stage_ids.length === 0) return "—";
  const shown = j.stage_ids.slice(0, MAX_IDS);
  const rest = Math.max(j.stage_count, j.stage_ids.length) - shown.length;
  return rest > 0 ? `${shown.join(", ")} +${rest}` : shown.join(", ");
}

export default function JobsTab({ jobs, truncated, t0, onSelect, selected }: {
  jobs: JobSummary[];
  truncated: boolean;
  t0: number;
  onSelect?: (job: JobSummary) => void;
  selected?: number;
}) {
  const maxMs = maxOf(jobs, (j) => j.duration_ms);
  const columns: SortColumn<JobSummary>[] = [
    { label: "Job", value: (j) => onSelect
      ? <button type="button" className="link-button" aria-label={`Show stages for job ${j.job_id}`}
          aria-pressed={j.job_id === selected}
          onClick={e => { e.stopPropagation(); onSelect(j); }}>{j.job_id}</button>
      : j.job_id, sort: (j) => j.job_id, numeric: true },
    { label: "Status", value: (j) => (j.succeeded === null ? "—"
      : <Badge tone={j.succeeded ? "good" : "critical"}>{j.succeeded ? "succeeded" : "failed"}</Badge>),
      sort: (j) => (j.succeeded === null ? null : j.succeeded ? 1 : 0) },
    { label: "Start", value: (j) => (j.submit_ms === null ? "—" : fmtSeconds((j.submit_ms - t0) / 1000)),
      sort: (j) => j.submit_ms, numeric: true },
    { label: "Duration", value: (j) => <InlineBar value={j.duration_ms} max={maxMs}
      text={fmtDuration(j.duration_ms)} />, sort: (j) => j.duration_ms, numeric: true },
    { label: "Stages", value: (j) => stageList(j), sort: (j) => j.stage_count,
      numeric: true },
    { label: "Tasks", value: (j) => fmtCount(j.tasks), sort: (j) => j.tasks, numeric: true },
    { label: "Failed tasks", value: (j) => fmtCount(j.failed_tasks), sort: (j) => j.failed_tasks,
      numeric: true },
  ];
  return (
    <>
      {truncated && <p className="muted">Showing the first {jobs.length.toLocaleString()} jobs.</p>}
      <SortableTable caption="Jobs" columns={columns} rows={jobs} rowKey={(j) => String(j.job_id)} onRowClick={onSelect} />
    </>
  );
}
