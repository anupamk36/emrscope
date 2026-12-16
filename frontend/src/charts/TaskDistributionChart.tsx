// Task-duration quantiles for the longest stages: a thin min–max bar, and a thick
// 25th–75th percentile bar split at the median by a 2px surface gap.
import { Bar, BarChart, CartesianGrid, Tooltip, XAxis, YAxis } from "recharts";
import type { TooltipContentProps } from "recharts";
import { fmtBytes, fmtDuration } from "../format";
import type { Quantiles, TaskDistribution } from "../types";
import { AXIS_PROPS, ChartCard, COLOR, TableView, TipBox } from "./ChartParts";

const ROW_PX = 36;
const AXIS_BAND_PX = 40;
const Q_KEYS: (keyof Quantiles)[] = ["p0", "p25", "p50", "p75", "p95", "p100"];

interface Row {
  label: string;
  dist: TaskDistribution;
  whisker: [number, number];
  lower: [number, number];
  upper: [number, number];
}

function toRow(d: TaskDistribution): Row[] {
  const { p0, p25, p50, p75, p100 } = d.quantiles;
  if (p0 === null || p25 === null || p50 === null || p75 === null || p100 === null) return [];
  return [{
    label: `Stage ${d.stage_id}`, dist: d,
    whisker: [p0, p100], lower: [p25, p50], upper: [p50, p75],
  }];
}

function DistTip({ active, payload }: TooltipContentProps) {
  const row = active ? (payload?.[0]?.payload as Row | undefined) : undefined;
  if (!row) return null;
  const q = row.dist.quantiles;
  return (
    <TipBox title={`${row.label} · ${row.dist.tasks.toLocaleString()} tasks`} rows={[
      { label: "median", value: fmtDuration(q.p50), color: COLOR.rampStrong },
      { label: "25th–75th percentile", value: `${fmtDuration(q.p25)} – ${fmtDuration(q.p75)}` },
      { label: "95th percentile", value: fmtDuration(q.p95) },
      { label: "fastest – slowest", value: `${fmtDuration(q.p0)} – ${fmtDuration(q.p100)}` },
    ]} />
  );
}

export default function TaskDistributionChart({ stages }: { stages: TaskDistribution[] }) {
  const rows = stages.flatMap(toRow);
  if (rows.length === 0) return null;
  const ids = ["whisker", "lower", "upper"];
  return (
    <ChartCard title="Task duration by stage"
      subtitle={"Longest stages. Thin bar: fastest to slowest task; "
        + "thick bar: middle half of tasks, split at the median"}>
      <BarChart responsive layout="vertical" data={rows}
        style={{ width: "100%", height: rows.length * ROW_PX + AXIS_BAND_PX }}
        margin={{ top: 4, right: 32, bottom: 4, left: 4 }}>
        <CartesianGrid horizontal={false} stroke={COLOR.grid} />
        <XAxis type="number" tickFormatter={(v: number) => fmtDuration(v)} {...AXIS_PROPS} />
        {/* One category axis per bar layer, so the three layers overlap instead of stacking. */}
        {ids.map((id, i) => (
          <YAxis key={id} yAxisId={id} type="category" dataKey="label" width={i > 0 ? 0 : 72}
            hide={i > 0} {...AXIS_PROPS} />
        ))}
        <Tooltip content={DistTip} cursor={{ fill: COLOR.hover }} isAnimationActive={false} />
        <Bar yAxisId="whisker" dataKey="whisker" name="Fastest to slowest" fill={COLOR.rampLight}
          barSize={4} radius={2} minPointSize={3} isAnimationActive={false} />
        <Bar yAxisId="lower" dataKey="lower" name="25th to 50th percentile" fill={COLOR.rampStrong}
          stroke={COLOR.surface} strokeWidth={2} barSize={16} radius={[4, 0, 0, 4]}
          isAnimationActive={false} />
        <Bar yAxisId="upper" dataKey="upper" name="50th to 75th percentile" fill={COLOR.rampStrong}
          stroke={COLOR.surface} strokeWidth={2} barSize={16} radius={[0, 4, 4, 0]}
          isAnimationActive={false} />
      </BarChart>
      <TableView caption="Task duration by stage" rows={rows} rowKey={(r) => r.label}
        columns={[
          { label: "Stage", value: (r) => r.dist.stage_id, numeric: true },
          { label: "Tasks", value: (r) => r.dist.tasks.toLocaleString(), numeric: true },
          ...Q_KEYS.map((k) => ({
            label: k, value: (r: Row) => fmtDuration(r.dist.quantiles[k]), numeric: true,
          })),
          { label: "Shuffle read p50", value: (r) => fmtBytes(r.dist.shuffle_read.p50), numeric: true },
          { label: "Shuffle read max", value: (r) => fmtBytes(r.dist.shuffle_read.p100), numeric: true },
        ]} />
    </ChartCard>
  );
}
