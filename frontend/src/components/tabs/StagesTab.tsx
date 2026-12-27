// Stages (latest attempt): a sortable table with an inline duration bar. A stage opens its
// task drill-down (histogram, scatter, slowest tasks) below the table.
import { fmtBytes, fmtCount, fmtDuration, fmtPercent, fmtSeconds } from "../../format";
import type { StageSummary } from "../../types";
import StageDrilldown from "../StageDrilldown";
import SortableTable, { InlineBar, maxOf, type SortColumn } from "./SortableTable";

export default function StagesTab({ runKey, stages, truncated, t0, links = {}, commitSource, files, open,
  setOpen }: {
  runKey: string;
  stages: StageSummary[];
  truncated: boolean;
  t0: number;
  links?: Record<number, string>;
  /** How the linked commit was chosen: version_tag is the run's deployed version. */
  commitSource?: "version_tag" | "branch";
  /** Frame filename to its GitHub blob URL in the pinned commit. */
  files?: Record<string, string>;
  open?: number;
  setOpen: (stage?: number) => void;
}) {
  const maxMs = maxOf(stages, (s) => s.duration_ms);
  const linkTitle = commitSource === "version_tag" ? "Open call site on GitHub (deployed version)"
    : "Open call site on GitHub (deployment unverified)";
  const columns: SortColumn<StageSummary>[] = [
    { label: "Stage", value: (s) => (
      <button type="button" className="link-button" aria-label={`Stage ${s.stage_id} detail`}
        aria-expanded={open === s.stage_id}
        onClick={(e) => { e.stopPropagation(); setOpen(s.stage_id); }}>{s.stage_id}</button>
    ), sort: (s) => s.stage_id, numeric: true },
    { label: "Latest attempt", value: (s) => s.attempt ? `${s.attempt} · retried` : s.attempt ?? "—",
      sort: (s) => s.attempt, numeric: true },
    { label: "Name", value: (s) => links[s.stage_id]
      ? <a href={links[s.stage_id]} target="_blank" rel="noreferrer" onClick={e => e.stopPropagation()}
          title={linkTitle}>{s.name}</a>
      : s.name ?? "—", sort: (s) => s.name, wrap: true },
    { label: "Start", value: (s) => (s.submit_ms === null ? "—" : fmtSeconds((s.submit_ms - t0) / 1000)),
      sort: (s) => s.submit_ms, numeric: true },
    { label: "Duration", value: (s) => <InlineBar value={s.duration_ms} max={maxMs}
      text={fmtDuration(s.duration_ms)} />, sort: (s) => s.duration_ms, numeric: true },
    { label: "Tasks", value: (s) => fmtCount(s.tasks), sort: (s) => s.tasks, numeric: true },
    { label: "Failed", value: (s) => fmtCount(s.failed_tasks), sort: (s) => s.failed_tasks, numeric: true },
    { label: "Input", value: (s) => fmtBytes(s.input_bytes), sort: (s) => s.input_bytes, numeric: true },
    { label: "Shuffle read", value: (s) => fmtBytes(s.shuffle_read_bytes),
      sort: (s) => s.shuffle_read_bytes, numeric: true },
    { label: "Shuffle write", value: (s) => fmtBytes(s.shuffle_write_bytes),
      sort: (s) => s.shuffle_write_bytes, numeric: true },
    { label: "Disk spill", value: (s) => fmtBytes(s.disk_spill_bytes ?? null),
      sort: (s) => s.disk_spill_bytes ?? null, numeric: true },
    { label: "Memory spill", value: (s) => fmtBytes(s.memory_spill_bytes ?? null),
      sort: (s) => s.memory_spill_bytes ?? null, numeric: true },
    { label: "GC", value: (s) => fmtPercent(s.gc_ratio), sort: (s) => s.gc_ratio, numeric: true },
    { label: "CPU", value: (s) => fmtPercent(s.cpu_efficiency), sort: (s) => s.cpu_efficiency,
      numeric: true },
    { label: "Median task", value: (s) => fmtDuration(s.median_task_ms),
      sort: (s) => s.median_task_ms, numeric: true },
    { label: "Max task", value: (s) => fmtDuration(s.max_task_ms), sort: (s) => s.max_task_ms,
      numeric: true },
    { label: "Skew", value: (s) => (s.skew_ratio === null ? "—" : `${s.skew_ratio.toFixed(1)}x`),
      sort: (s) => s.skew_ratio, numeric: true },
  ];
  return (
    <>
      <p className="muted tab-hint">
        Metrics show only the latest attempt. Select a stage for attempt history, retry overhead and task detail.
        {truncated && ` Showing the ${stages.length.toLocaleString()} longest stages.`}
      </p>
      <SortableTable caption="Stages" columns={columns} rows={stages}
        rowKey={(s) => String(s.stage_id)} onRowClick={(s) => setOpen(s.stage_id)} />
      {open !== undefined && (
        <StageDrilldown key={open} runKey={runKey} stageId={open} files={files} onClose={() => setOpen()} />
      )}
    </>
  );
}
