// Executors: a sortable table, plus two small multiples over the same executors in the same
// order: peak heap against allocated memory, and task time split into GC and the rest.
import { Bar, BarChart, CartesianGrid, ReferenceLine, Tooltip, XAxis, YAxis } from "recharts";
import type { TooltipContentProps } from "recharts";
import {
  AXIS_PROPS, byteTicks, ChartCard, ChartLegend, COLOR, fmtByteTick, TableView, TipBox,
} from "../../charts/ChartParts";
import { fmtBytes, fmtCount, fmtDuration, fmtPercent, fmtSeconds } from "../../format";
import type { ExecutorSummary } from "../../types";
import SortableTable, { InlineBar, maxOf, type SortColumn } from "./SortableTable";

/** The small multiples show the executors with the most task time. */
const CHART_EXECUTORS = 20;
const ROW_PX = 22;
const AXIS_BAND_PX = 36;
const MIB = 2 ** 20;

interface Row {
  label: string;
  e: ExecutorSummary;
  heap: number | null;
  gc: number;
  other: number;
}

function HeapTip({ active, payload }: TooltipContentProps) {
  const row = active ? (payload?.[0]?.payload as Row | undefined) : undefined;
  if (!row) return null;
  const alloc = row.e.executor_memory_mb;
  return <TipBox title={`Executor ${row.e.executor_id}`} rows={[
    { label: "peak JVM heap", value: fmtBytes(row.heap), color: COLOR.series1 },
    ...(alloc ? [{ label: "allocated", value: fmtBytes(alloc * MIB) }] : []),
  ]} />;
}

function TimeTip({ active, payload }: TooltipContentProps) {
  const row = active ? (payload?.[0]?.payload as Row | undefined) : undefined;
  if (!row) return null;
  return <TipBox title={`Executor ${row.e.executor_id}`} rows={[
    { label: "GC", value: fmtDuration(row.gc), color: COLOR.series2 },
    { label: "other task time", value: fmtDuration(row.other), color: COLOR.series1 },
    { label: "GC share", value: fmtPercent(row.e.task_ms ? row.gc / row.e.task_ms : null) },
  ]} />;
}

function SmallMultiples({ executors }: { executors: ExecutorSummary[] }) {
  const rows: Row[] = [...executors].sort((a, b) => b.task_ms - a.task_ms)
    .slice(0, CHART_EXECUTORS)
    .map((e) => ({ label: `Exec ${e.executor_id}`, e, heap: e.jvm_heap_peak,
      gc: Math.min(e.gc_ms, e.task_ms), other: Math.max(e.task_ms - e.gc_ms, 0) }));
  if (rows.length === 0) return null;
  const height = rows.length * ROW_PX + AXIS_BAND_PX;
  const alloc = rows.map((r) => r.e.executor_memory_mb).find((m) => m !== null) ?? null;
  const hasHeap = rows.some((r) => r.heap !== null);
  // Room past the allocated line for its label.
  const heapTicks = byteTicks(Math.max(...rows.map((r) => r.heap ?? 0), (alloc ?? 0) * MIB * 1.15));
  const common = { responsive: true, layout: "vertical" as const, data: rows, barCategoryGap: 3,
    style: { width: "100%", height }, margin: { top: 20, right: 32, bottom: 4, left: 4 } };
  const yAxis = <YAxis type="category" dataKey="label" width={72} interval={0} {...AXIS_PROPS} />;
  const subtitle = executors.length > rows.length
    ? `The ${rows.length} executors with the most task time` : "Every executor";
  return (
    <div className="small-multiples">
      {hasHeap && (
        <ChartCard small title="Peak heap against allocated" subtitle={subtitle}>
          <ChartLegend items={[
            { label: "Peak JVM heap", color: COLOR.series1 },
            ...(alloc !== null ? [{ label: "Allocated (spark.executor.memory)", color: COLOR.ink2,
              mark: "line" as const }] : []),
          ]} />
          <BarChart {...common}>
            <CartesianGrid horizontal={false} stroke={COLOR.grid} />
            <XAxis type="number" ticks={heapTicks} domain={[0, heapTicks[heapTicks.length - 1]]}
              interval={0} tickFormatter={fmtByteTick} {...AXIS_PROPS} />
            {yAxis}
            <Tooltip content={HeapTip} cursor={{ fill: COLOR.hover }} isAnimationActive={false} />
            <Bar dataKey="heap" name="Peak JVM heap" fill={COLOR.series1} barSize={12}
              radius={[0, 4, 4, 0]} isAnimationActive={false} />
            {alloc !== null && (
              <ReferenceLine x={alloc * MIB} stroke={COLOR.ink2} strokeWidth={1.5}
                strokeDasharray="6 4"
                label={{ value: `Allocated ${fmtBytes(alloc * MIB)}`, position: "top",
                  fill: COLOR.ink2, fontSize: 12 }} />
            )}
          </BarChart>
        </ChartCard>
      )}
      <ChartCard small title="Task time against GC" subtitle={subtitle}>
        <ChartLegend items={[
          { label: "GC", color: COLOR.series2 }, { label: "Other task time", color: COLOR.series1 },
        ]} />
        <BarChart {...common}>
          <CartesianGrid horizontal={false} stroke={COLOR.grid} />
          <XAxis type="number" tickFormatter={(v: number) => fmtDuration(v)} {...AXIS_PROPS} />
          {yAxis}
          <Tooltip content={TimeTip} cursor={{ fill: COLOR.hover }} isAnimationActive={false} />
          <Bar dataKey="gc" name="GC" stackId="t" fill={COLOR.series2} stroke={COLOR.surface}
            strokeWidth={2} barSize={12} isAnimationActive={false} />
          <Bar dataKey="other" name="Other task time" stackId="t" fill={COLOR.series1}
            stroke={COLOR.surface} strokeWidth={2} barSize={12} radius={[0, 4, 4, 0]}
            isAnimationActive={false} />
        </BarChart>
      </ChartCard>
      <TableView caption="Executor heap and task time" rows={rows} rowKey={(r) => r.e.executor_id}
        columns={[
          { label: "Executor", value: (r) => r.e.executor_id },
          { label: "Peak heap", value: (r) => fmtBytes(r.heap), numeric: true },
          { label: "Allocated", value: (r) => fmtBytes(r.e.executor_memory_mb === null ? null
            : r.e.executor_memory_mb * MIB), numeric: true },
          { label: "GC", value: (r) => fmtDuration(r.gc), numeric: true },
          { label: "Other task time", value: (r) => fmtDuration(r.other), numeric: true },
        ]} />
    </div>
  );
}

export default function ExecutorsTab({ executors, truncated, t0 }: {
  executors: ExecutorSummary[];
  truncated: boolean;
  t0: number;
}) {
  const maxMs = maxOf(executors, (e) => e.task_ms);
  const at = (ms: number | null) => (ms === null ? "—" : fmtSeconds((ms - t0) / 1000));
  const columns: SortColumn<ExecutorSummary>[] = [
    { label: "Executor", value: (e) => e.executor_id,
      sort: (e) => (/^\d+$/.test(e.executor_id) ? Number(e.executor_id) : null), numeric: true },
    { label: "Host", value: (e) => e.host ?? "—", sort: (e) => e.host },
    { label: "Cores", value: (e) => fmtCount(e.cores), sort: (e) => e.cores, numeric: true },
    { label: "Added", value: (e) => at(e.added_ms), sort: (e) => e.added_ms, numeric: true },
    { label: "Removed", value: (e) => at(e.removed_ms), sort: (e) => e.removed_ms, numeric: true },
    { label: "Removed reason", value: (e) => e.removed_reason ?? "—", wrap: true },
    { label: "Tasks", value: (e) => fmtCount(e.tasks), sort: (e) => e.tasks, numeric: true },
    { label: "Failed", value: (e) => fmtCount(e.failed_tasks), sort: (e) => e.failed_tasks, numeric: true },
    { label: "Task time", value: (e) => <InlineBar value={e.task_ms} max={maxMs}
      text={fmtDuration(e.task_ms)} />, sort: (e) => e.task_ms, numeric: true },
    { label: "GC", value: (e) => fmtPercent(e.task_ms ? e.gc_ms / e.task_ms : null),
      sort: (e) => (e.task_ms ? e.gc_ms / e.task_ms : null), numeric: true },
    { label: "CPU", value: (e) => fmtPercent(e.cpu_efficiency), sort: (e) => e.cpu_efficiency,
      numeric: true },
    { label: "Shuffle read", value: (e) => fmtBytes(e.shuffle_read_bytes),
      sort: (e) => e.shuffle_read_bytes, numeric: true },
    { label: "Shuffle write", value: (e) => fmtBytes(e.shuffle_write_bytes),
      sort: (e) => e.shuffle_write_bytes, numeric: true },
    { label: "Peak heap", value: (e) => fmtBytes(e.jvm_heap_peak), sort: (e) => e.jvm_heap_peak,
      numeric: true },
    { label: "Memory", value: (e) => fmtBytes(e.executor_memory_mb === null ? null
      : e.executor_memory_mb * MIB), sort: (e) => e.executor_memory_mb, numeric: true },
  ];
  return (
    <>
      {truncated && (
        <p className="muted">Showing the {executors.length.toLocaleString()} executors with the most task time.</p>
      )}
      <SmallMultiples executors={executors} />
      <SortableTable caption="Executors" columns={columns} rows={executors}
        rowKey={(e) => e.executor_id} />
    </>
  );
}
