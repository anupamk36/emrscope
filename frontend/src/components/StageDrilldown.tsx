// One stage's task detail, fetched on demand from the run's event cache: a run-time
// histogram, run time against data read (a deterministic sample), and the slowest tasks.
import { useEffect, useState } from "react";
import { Bar, BarChart, CartesianGrid, Scatter, ScatterChart, Tooltip, XAxis, YAxis } from "recharts";
import type { TooltipContentProps } from "recharts";
import { getStageDetail } from "../api";
import { AXIS_PROPS, byteTicks, ChartCard, COLOR, fmtByteTick, TableView, TipBox } from "../charts/ChartParts";
import { fmtBytes, fmtCount, fmtDuration } from "../format";
import type { AppFrame, HistogramBin, ScatterPoint, StageDetail, StageIoPaths } from "../types";
import { Badge } from "./Badges";

const CHART_PX = 220;

type Load =
  | { status: "loading" }
  | { status: "error"; message: string }
  | { status: "ok"; detail: StageDetail };

interface BinRow extends HistogramBin {
  label: string;
}

function BinTip({ active, payload }: TooltipContentProps) {
  const row = active ? (payload?.[0]?.payload as BinRow | undefined) : undefined;
  if (!row) return null;
  return <TipBox title={`${fmtDuration(row.lo)} – ${fmtDuration(row.hi)}`} rows={[
    { label: "tasks", value: fmtCount(row.count), color: COLOR.series1 },
  ]} />;
}

function PointTip({ active, payload }: TooltipContentProps) {
  const p = active ? (payload?.[0]?.payload as ScatterPoint | undefined) : undefined;
  if (!p) return null;
  return <TipBox title="Task" rows={[
    { label: "run time", value: fmtDuration(p.run_ms), color: COLOR.series1 },
    { label: "input + shuffle read", value: fmtBytes(p.input_or_shuffle_bytes) },
  ]} />;
}

/** An 8px dot with a 2px surface ring, inside a 24px transparent hit target. */
function Dot(props: { cx?: number; cy?: number }) {
  const { cx, cy } = props;
  if (cx === undefined || cy === undefined) return <g />;
  return (
    <g>
      <circle cx={cx} cy={cy} r={12} fill="transparent" />
      <circle cx={cx} cy={cy} r={4} fill={COLOR.series1} stroke={COLOR.surface} strokeWidth={2} />
    </g>
  );
}

function Histogram({ bins }: { bins: HistogramBin[] }) {
  const title = "Task run time histogram";
  if (bins.length === 0) return null;
  const rows: BinRow[] = bins.map((b) => ({ ...b, label: fmtDuration(b.lo) }));
  return (
    <ChartCard small title={title} subtitle={`${bins.length} equal-width bins of run time`}>
      <BarChart responsive data={rows} barCategoryGap={1}
        style={{ width: "100%", height: CHART_PX }} margin={{ top: 4, right: 16, bottom: 4, left: 4 }}>
        <CartesianGrid vertical={false} stroke={COLOR.grid} />
        <XAxis dataKey="label" interval="preserveStartEnd" minTickGap={24} {...AXIS_PROPS} />
        <YAxis allowDecimals={false} width={48} {...AXIS_PROPS} />
        <Tooltip content={BinTip} cursor={{ fill: COLOR.hover }} isAnimationActive={false} />
        <Bar dataKey="count" name="Tasks" fill={COLOR.series1} maxBarSize={24} radius={[4, 4, 0, 0]}
          isAnimationActive={false} />
      </BarChart>
      <TableView caption={title} rows={bins} rowKey={(b) => String(b.lo)} columns={[
        { label: "From", value: (b) => fmtDuration(b.lo), numeric: true },
        { label: "To", value: (b) => fmtDuration(b.hi), numeric: true },
        { label: "Tasks", value: (b) => fmtCount(b.count), numeric: true },
      ]} />
    </ChartCard>
  );
}

function RunVsBytes({ points, sampled, tasks }: { points: ScatterPoint[]; sampled: boolean; tasks: number }) {
  const title = "Run time against data read";
  if (points.length === 0) return null;
  const xTicks = byteTicks(Math.max(...points.map((p) => p.input_or_shuffle_bytes)));
  const subtitle = sampled
    ? `Every k-th task by task id: a ${fmtCount(points.length)}-point sample of the ${fmtCount(tasks)} tasks`
    : "Every task; data read is input plus shuffle read";
  return (
    <ChartCard small title={title} subtitle={subtitle}>
      <ScatterChart responsive style={{ width: "100%", height: CHART_PX }}
        margin={{ top: 8, right: 32, bottom: 4, left: 4 }}>
        <CartesianGrid stroke={COLOR.grid} />
        <XAxis type="number" dataKey="input_or_shuffle_bytes" name="data read" ticks={xTicks}
          domain={[0, xTicks[xTicks.length - 1]]} interval={0} tickFormatter={fmtByteTick}
          {...AXIS_PROPS} />
        <YAxis type="number" dataKey="run_ms" name="run time" width={56}
          tickFormatter={(v: number) => fmtDuration(v)} {...AXIS_PROPS} />
        <Tooltip content={PointTip} cursor={false} isAnimationActive={false} />
        <Scatter data={points} name="Tasks" shape={Dot} isAnimationActive={false} />
      </ScatterChart>
      <TableView caption={title} rows={points} rowKey={(_, i) => String(i)} columns={[
        { label: "Run time", value: (p) => fmtDuration(p.run_ms), numeric: true },
        { label: "Input + shuffle read", value: (p) => fmtBytes(p.input_or_shuffle_bytes), numeric: true },
      ]} />
    </ChartCard>
  );
}

function AttemptHistory({ detail }: { detail: StageDetail }) {
  return (
    <div className="table-scroll">
      <h4 className="small-multiple-title">Attempt history</h4>
      <p className="muted">
        Retry overhead: {fmtDuration(detail.retry_overhead_ms)} · Sum of earlier recorded attempts’ durations
        (submission to completion), excluding gaps and the latest attempt.
        {detail.retry_overhead_ms === null && " An earlier duration is unknown."}
      </p>
      <table className="data-table" aria-label="Attempt history">
        <thead>
          <tr>
            <th scope="col">Attempt</th><th scope="col">Status</th>
            <th scope="col" className="num">Duration</th><th scope="col" className="num">Tasks</th>
            <th scope="col" className="num">Failed tasks</th><th scope="col">Failure reason</th>
          </tr>
        </thead>
        <tbody>
          {detail.attempts.map((a) => (
            <tr key={a.attempt ?? "unknown"}>
              <td>{a.attempt ?? "—"}{a.attempt === detail.stage.attempt && " (latest)"}</td>
              <td>{a.status === "failed" ? <Badge tone="critical">failed</Badge> : a.status}</td>
              <td className="num">{fmtDuration(a.duration_ms)}</td>
              <td className="num">{fmtCount(a.tasks)}</td>
              <td className="num">{fmtCount(a.failed_tasks)}</td>
              <td className="wrap-cell">{a.failure_reason ?? "—"}</td>
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}

function Slowest({ detail }: { detail: StageDetail }) {
  if (detail.slowest.length === 0) return null;
  return (
    <div className="table-scroll slowest">
      <h4 className="small-multiple-title">Slowest {detail.slowest.length} tasks</h4>
      <table className="data-table" aria-label="Slowest tasks">
        <thead>
          <tr>
            {["Task", "Index", "Attempt", "Executor", "Host", "Run time", "GC", "Input",
              "Shuffle read", "Shuffle write", "Disk spill", "Memory spill", "Status", "End reason"].map((h, i) => (
              <th key={h} scope="col" className={i < 4 || (i > 4 && i < 12) ? "num" : ""}>{h}</th>
            ))}
          </tr>
        </thead>
        <tbody>
          {detail.slowest.map((t) => (
            <tr key={t.task_id}>
              <td className="num">{t.task_id}</td>
              <td className="num">{fmtCount(t.index)}</td>
              <td className="num">{fmtCount(t.attempt)}</td>
              <td className="num">{t.executor_id ?? "—"}</td>
              <td>{t.host ?? "—"}</td>
              <td className="num">{fmtDuration(t.run_ms)}</td>
              <td className="num">{fmtDuration(t.gc_ms)}</td>
              <td className="num">{fmtBytes(t.input_bytes)}</td>
              <td className="num">{fmtBytes(t.shuffle_read_bytes)}</td>
              <td className="num">{fmtBytes(t.shuffle_write_bytes)}</td>
              <td className="num">{fmtBytes(t.disk_spill_bytes ?? null)}</td>
              <td className="num">{fmtBytes(t.memory_spill_bytes ?? null)}</td>
              <td>{t.failed ? <Badge tone="critical">failed</Badge> : <span className="muted">ok</span>}</td>
              <td className="wrap-cell">{t.end_reason ?? "—"}</td>
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}

/** "IOOperations.sinkDF · IOOperations.scala:21", or the file and line alone. */
function frameLabel(f: AppFrame): string {
  const owner = f.class?.split(".").pop();
  const method = f.method ? `${owner ? `${owner}.` : ""}${f.method} · ` : "";
  return `${method}${f.file}:${f.line}`;
}

function CallChain({ frames, files = {} }: { frames?: AppFrame[]; files?: Record<string, string> }) {
  if (!frames?.length) return null;
  return (
    <div className="call-chain">
      <h4 className="small-multiple-title">Call chain</h4>
      <p className="muted">Application frames of the stage's call stack, innermost (the Spark call) first.
        {Object.keys(files).length > 0 && " Links open the pinned commit."}</p>
      <ol aria-label="Call chain">
        {frames.map((f) => (
          <li key={`${f.file}:${f.line}`}>
            {files[f.file]
              ? <a href={`${files[f.file]}#L${f.line}`} target="_blank" rel="noreferrer">{frameLabel(f)}</a>
              : <code>{frameLabel(f)}</code>}
          </li>
        ))}
      </ol>
    </div>
  );
}

function IoPaths({ paths }: { paths?: StageIoPaths }) {
  const lists = paths ? [
    ["Data read", paths.reads, paths.read_prefixes ?? []],
    ["Data written", paths.writes, paths.write_prefixes ?? []],
  ] as const : [];
  if (lists.every(([, full, prefixes]) => !full.length && !prefixes.length)) return null;
  return (
    <div className="io-paths">
      <p className="muted">From this stage's SQL execution; a stage may touch only some of them.
        {paths?.truncated && " Each list shows at most 20 paths."}</p>
      {lists.map(([title, full, prefixes]) => (full.length > 0 || prefixes.length > 0) && (
        <div key={title}>
          <h4 className="small-multiple-title">{title}</h4>
          <ul aria-label={title}>
            {full.map((p) => <li key={p}><code>{p}</code></li>)}
            {/* Spark cut these at spark.sql.maxMetadataStringLength: the real path is longer. */}
            {prefixes.map((p) => (
              <li key={`prefix:${p}`}><code>{p}</code> <span className="muted">path prefix (shortened by Spark)</span></li>
            ))}
          </ul>
        </div>
      ))}
    </div>
  );
}

export default function StageDrilldown({ runKey, stageId, files, onClose }: {
  runKey: string;
  stageId: number;
  /** Frame filename to its GitHub blob URL in the pinned commit. */
  files?: Record<string, string>;
  onClose: () => void;
}) {
  const [load, setLoad] = useState<Load>({ status: "loading" });
  useEffect(() => {
    let cancelled = false;
    setLoad({ status: "loading" });
    getStageDetail(runKey, stageId)
      .then((detail) => { if (!cancelled) setLoad({ status: "ok", detail }); })
      .catch((e: unknown) => {
        if (!cancelled) setLoad({ status: "error", message: e instanceof Error ? e.message : String(e) });
      });
    return () => { cancelled = true; };
  }, [runKey, stageId]);
  const label = `Stage ${stageId} task detail`;
  return (
    <section className="drilldown" aria-label={label}>
      <div className="card-title-row">
        <h3>{label}</h3>
        <button type="button" onClick={onClose}>Close</button>
      </div>
      {load.status === "loading" && <p className="muted">Loading task detail…</p>}
      {load.status === "error" && <p className="empty" role="status">{load.message}</p>}
      {load.status === "ok" && (
        <>
          {load.detail.attempts && <AttemptHistory detail={load.detail} />}
          <p className="muted">
            {load.detail.stage.name ?? "Unnamed stage"} · latest attempt {load.detail.stage.attempt ?? "—"} ·{" "}
            {fmtCount(load.detail.stage.tasks)} tasks
          </p>
          {(load.detail.source_hint ?? load.detail.io_paths?.hint) && (
            <p className="muted" role="note">{load.detail.source_hint ?? load.detail.io_paths?.hint}</p>
          )}
          <CallChain frames={load.detail.app_frames} files={files} />
          <IoPaths paths={load.detail.io_paths} />
          <div className="small-multiples">
            <Histogram bins={load.detail.histogram.bins} />
            <RunVsBytes points={load.detail.scatter.points} sampled={load.detail.scatter.sampled}
              tasks={load.detail.stage.tasks} />
          </div>
          <Slowest detail={load.detail} />
        </>
      )}
    </section>
  );
}
