// Stage timeline: one horizontal bar per stage, from submit to complete.
import { Bar, BarChart, CartesianGrid, Tooltip, XAxis, YAxis } from "recharts";
import type { TooltipContentProps } from "recharts";
import { fmtDuration, fmtSeconds } from "../format";
import type { StagePoint } from "../types";
import { AXIS_PROPS, ChartCard, COLOR, TableView, TipBox } from "./ChartParts";

/** Above this many stages the chart keeps the longest ones; the table view lists all. */
export const MAX_STAGES = 50;
const ROW_PX = 28;
const AXIS_BAND_PX = 40;

interface Row {
  label: string;
  stage: StagePoint;
  range: [number, number];
  durationMs: number;
}

function toRows(stages: StagePoint[], t0: number): Row[] {
  return stages.flatMap((s) => (s.submit_ms === null || s.complete_ms === null ? [] : [{
    label: `Stage ${s.stage_id}`,
    stage: s,
    range: [(s.submit_ms - t0) / 1000, (s.complete_ms - t0) / 1000] as [number, number],
    durationMs: s.complete_ms - s.submit_ms,
  }]));
}

function StageTip({ active, payload }: TooltipContentProps) {
  const row = active ? (payload?.[0]?.payload as Row | undefined) : undefined;
  if (!row) return null;
  return (
    <TipBox title={`${row.label}${row.stage.name ? ` · ${row.stage.name}` : ""}`} rows={[
      { label: "duration", value: fmtDuration(row.durationMs), color: COLOR.series1 },
      { label: "start", value: fmtSeconds(row.range[0]) },
      { label: "tasks", value: (row.stage.num_tasks ?? 0).toLocaleString() },
    ]} />
  );
}

export default function StageTimeline({ stages, t0, domain, onSelect }: {
  stages: StagePoint[];
  t0: number;
  domain: [number, number];
  onSelect: (stage: StagePoint) => void;
}) {
  const all = toRows(stages, t0);
  if (all.length === 0) return null;
  const longest = new Set([...all].sort((a, b) => b.durationMs - a.durationMs).slice(0, MAX_STAGES));
  const rows = all.filter((r) => longest.has(r));
  const subtitle = rows.length < all.length
    ? `Seconds from the first event; the ${rows.length} longest of ${all.length} stages`
    : "Seconds from the first event, submit to complete";
  return (
    <ChartCard title="Stage timeline" subtitle={subtitle}>
      <BarChart responsive layout="vertical" data={rows} barCategoryGap={4}
        style={{ width: "100%", height: rows.length * ROW_PX + AXIS_BAND_PX }}
        margin={{ top: 4, right: 32, bottom: 4, left: 4 }}>
        <CartesianGrid horizontal={false} stroke={COLOR.grid} />
        <XAxis type="number" domain={domain} allowDataOverflow tickFormatter={fmtSeconds} {...AXIS_PROPS} />
        <YAxis type="category" dataKey="label" width={72} {...AXIS_PROPS} />
        <Tooltip content={StageTip} cursor={{ fill: COLOR.hover }} isAnimationActive={false} />
        <Bar dataKey="range" name="Stage" fill={COLOR.series1} barSize={16} radius={4}
          cursor="pointer" onClick={(_, i) => { if (rows[i]?.durationMs > 0) onSelect(rows[i].stage); }}
          minPointSize={2} isAnimationActive={false} />
      </BarChart>
      <TableView caption="Stage timeline" rows={all} rowKey={(r) => r.label}
        columns={[
          { label: "Stage", value: (r) => r.stage.stage_id, numeric: true },
          { label: "Attempt", value: (r) => r.stage.attempt, numeric: true },
          { label: "Name", value: (r) => r.stage.name ?? "—" },
          { label: "Start", value: (r) => fmtSeconds(r.range[0]), numeric: true },
          { label: "Duration", value: (r) => fmtDuration(r.durationMs), numeric: true },
          { label: "Tasks", value: (r) => (r.stage.num_tasks ?? 0).toLocaleString(), numeric: true },
        ]} />
    </ChartCard>
  );
}
