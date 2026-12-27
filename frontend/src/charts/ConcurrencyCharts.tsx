// Running tasks and executors over time. Two measures with different scales, so two
// aligned charts on one time axis (never a dual-axis chart), with a synced crosshair.
import { Area, AreaChart, CartesianGrid, Line, LineChart, Tooltip, XAxis, YAxis } from "recharts";
import type { TooltipContentProps } from "recharts";
import { fmtSeconds } from "../format";
import type { ConcurrencyPoint, ExecutorPoint } from "../types";
import { AXIS_PROPS, ChartCard, COLOR, TableView, TipBox } from "./ChartParts";

const CHART_PX = 160;

interface Row {
  t: number;
  running: number | null;
  executors: number | null;
}

/** Both series on one sorted time grid; each step value holds until its next change. */
export function mergeSeries(concurrency: ConcurrencyPoint[], executors: ExecutorPoint[],
  t0: number): Row[] {
  const times = [...new Set([...concurrency.map((p) => p.t_ms), ...executors.map((p) => p.t_ms)])]
    .sort((a, b) => a - b);
  const run = new Map(concurrency.map((p) => [p.t_ms, p.running_tasks]));
  const exe = new Map(executors.map((p) => [p.t_ms, p.executors]));
  let lastRun: number | null = null;
  let lastExe: number | null = null;
  return times.map((t) => {
    lastRun = run.get(t) ?? lastRun;
    lastExe = exe.get(t) ?? lastExe;
    return { t: (t - t0) / 1000, running: lastRun, executors: lastExe };
  });
}

function fmtCount(v: number | null): string {
  return v === null ? "—" : v.toLocaleString();
}

function ConcurrencyTip({ active, payload }: TooltipContentProps) {
  const row = active ? (payload?.[0]?.payload as Row | undefined) : undefined;
  if (!row) return null;
  return (
    <TipBox title={fmtSeconds(row.t)} rows={[
      { label: "running tasks", value: fmtCount(row.running), color: COLOR.series1 },
      { label: "executors", value: fmtCount(row.executors), color: COLOR.series2 },
    ]} />
  );
}

export default function ConcurrencyCharts({ concurrency, executors, t0, domain }: {
  concurrency: ConcurrencyPoint[];
  executors: ExecutorPoint[];
  t0: number;
  domain: [number, number];
}) {
  const all = mergeSeries(concurrency, executors, t0);
  if (!all.length) return null;
  const [start, end] = domain;
  const rows = all.filter(r => r.t >= start && r.t <= end);
  // A step series holds its last value across both zoom boundaries.
  const prior = all.filter(r => r.t < start).pop();
  if (prior && rows[0]?.t !== start) rows.unshift({ ...prior, t: start });
  const last = rows[rows.length - 1];
  if (last && last.t < end) rows.push({ ...last, t: end });
  if (!rows.length) return <p>No concurrency samples in this window.</p>;
  const common = {
    responsive: true,
    data: rows,
    syncId: "concurrency",
    style: { width: "100%", height: CHART_PX },
    margin: { top: 8, right: 32, bottom: 4, left: 4 },
  };
  const xAxis = (
    <XAxis type="number" dataKey="t" domain={domain} tickFormatter={fmtSeconds} {...AXIS_PROPS} />
  );
  const tooltip = (
    <Tooltip content={ConcurrencyTip} cursor={{ stroke: COLOR.ink2, strokeWidth: 1 }}
      isAnimationActive={false} />
  );
  return (
    <ChartCard title="Running tasks and executors"
      subtitle="Seconds from the first event; the two charts share the time axis">
      {concurrency.length > 0 && (
        <>
          <h4 className="small-multiple-title">Running tasks</h4>
          <AreaChart {...common}>
            <CartesianGrid vertical={false} stroke={COLOR.grid} />
            {xAxis}
            <YAxis allowDecimals={false} width={48} {...AXIS_PROPS} />
            {tooltip}
            <Area type="stepAfter" dataKey="running" name="Running tasks" stroke={COLOR.series1}
              strokeWidth={2} fill={COLOR.series1} fillOpacity={0.1} connectNulls dot={false}
              isAnimationActive={false} />
          </AreaChart>
        </>
      )}
      {executors.length > 0 && (
        <>
          <h4 className="small-multiple-title">Executors</h4>
          <LineChart {...common}>
            <CartesianGrid vertical={false} stroke={COLOR.grid} />
            {xAxis}
            <YAxis allowDecimals={false} width={48} {...AXIS_PROPS} />
            {tooltip}
            <Line type="stepAfter" dataKey="executors" name="Executors" stroke={COLOR.series2}
              strokeWidth={2} connectNulls dot={false} isAnimationActive={false} />
          </LineChart>
        </>
      )}
      <TableView caption="Running tasks and executors" rows={rows} rowKey={(r) => String(r.t)}
        columns={[
          { label: "Time", value: (r) => fmtSeconds(r.t), numeric: true },
          { label: "Running tasks", value: (r) => fmtCount(r.running), numeric: true },
          { label: "Executors", value: (r) => fmtCount(r.executors), numeric: true },
        ]} />
    </ChartCard>
  );
}
