// The run timeline: job and stage bars across the run, and underneath, on the same seconds
// axis, the executor count (and running tasks when the live series is there) as separate
// aligned charts, never a dual axis. Driver-only gaps (no task running) are shaded on all.
import { Area, AreaChart, Bar, BarChart, CartesianGrid, Line, LineChart, ReferenceArea, Tooltip,
  XAxis, YAxis } from "recharts";
import type { TooltipContentProps } from "recharts";
import { fmtCount, fmtDuration, fmtSeconds } from "../format";
import type { Charts, Summaries } from "../types";
import { AXIS_PROPS, ChartCard, ChartLegend, COLOR, niceTicks, rowFillShape, TableView, TipBox } from "./ChartParts";
import { gapSpans, type GapSpan, idleMs, runExecutorSteps, runSpan, type Span, toS } from "./timeline";

/** Above this many bars the chart keeps the longest jobs and stages; the table lists all. */
export const MAX_ROWS = 60;
const MAX_JOB_ROWS = 20;
const ROW_PX = 22;
const AXIS_BAND_PX = 36;
const STEP_PX = 120;
const Y_AXIS_PX = 84;
const MARGIN = { top: 4, right: 32, bottom: 4, left: 4 };

interface Row {
  key: string;
  label: string;
  kind: "job" | "stage";
  id: number;
  name: string | null;
  range: [number, number];
  durationMs: number;
  tasks: number;
  failedTasks: number;
  status: string;
  fill: string;
}

function buildRows(s: Summaries, span: Span): Row[] {
  // Each stage row names its owning job, so this works when a job's stage_ids are cut.
  const stageRows = new Map<number, Row[]>();
  const orphans: Row[] = [];
  const stages = [...s.stages].sort((a, b) => (a.submit_ms ?? 0) - (b.submit_ms ?? 0)
    || a.stage_id - b.stage_id);
  for (const st of stages) {
    if (st.submit_ms === null || st.complete_ms === null) continue;
    const row: Row = {
      key: `s${st.stage_id}`, label: `Stage ${st.stage_id}`, kind: "stage", id: st.stage_id,
      name: st.name, range: [toS(st.submit_ms, span.t0), toS(st.complete_ms, span.t0)],
      durationMs: st.complete_ms - st.submit_ms, tasks: st.tasks, failedTasks: st.failed_tasks,
      status: st.failed_tasks > 0 ? `${st.failed_tasks} failed tasks` : "",
      fill: COLOR.series1,
    };
    const job = st.job_id;
    if (job === null || job === undefined) orphans.push(row);
    else stageRows.set(job, [...(stageRows.get(job) ?? []), row]);
  }
  const jobs = [...s.jobs].sort((a, b) => (a.submit_ms ?? 0) - (b.submit_ms ?? 0)
    || a.job_id - b.job_id);
  const rows: Row[] = [];
  for (const j of jobs) {
    if (j.submit_ms !== null && j.end_ms !== null) {
      rows.push({
        key: `j${j.job_id}`, label: `Job ${j.job_id}`, kind: "job", id: j.job_id, name: null,
        range: [toS(j.submit_ms, span.t0), toS(j.end_ms, span.t0)],
        durationMs: j.end_ms - j.submit_ms, tasks: j.tasks, failedTasks: j.failed_tasks,
        status: j.succeeded === false ? "failed" : j.succeeded ? "succeeded" : "",
        fill: COLOR.rampLight,
      });
    }
    rows.push(...(stageRows.get(j.job_id) ?? []));
  }
  return [...rows, ...orphans];
}

/** At most MAX_ROWS bars: the longest jobs (up to MAX_JOB_ROWS), then the longest stages. */
function capRows(rows: Row[]): Row[] {
  if (rows.length <= MAX_ROWS) return rows;
  const longest = (kind: Row["kind"], n: number) => new Set(rows.filter((r) => r.kind === kind)
    .sort((a, b) => b.durationMs - a.durationMs || a.id - b.id).slice(0, n));
  const jobs = longest("job", MAX_JOB_ROWS);
  const stages = longest("stage", MAX_ROWS - jobs.size);
  return rows.filter((r) => jobs.has(r) || stages.has(r));
}

function GanttTip({ active, payload }: TooltipContentProps) {
  const row = active ? (payload?.[0]?.payload as Row | undefined) : undefined;
  if (!row) return null;
  return (
    <TipBox title={`${row.label}${row.name ? ` · ${row.name}` : ""}`} rows={[
      { label: "duration", value: fmtDuration(row.durationMs), color: row.fill },
      { label: "start", value: fmtSeconds(row.range[0]) },
      { label: "tasks", value: fmtCount(row.tasks) },
      ...(row.status ? [{ label: "status", value: row.status }] : []),
    ]} />
  );
}

function StepTip({ active, payload, label }: TooltipContentProps) {
  if (!active || !payload?.length) return null;
  const p = payload[0];
  return (
    <TipBox title={fmtSeconds(Number(label))} rows={[
      { label: String(p.name), value: fmtCount(Number(p.value)), color: String(p.color) },
    ]} />
  );
}

function shade(gaps: GapSpan[]) {
  return gaps.map((g) => (
    <ReferenceArea key={g.x1} x1={g.x1} x2={g.x2} fill={COLOR.gap} fillOpacity={1}
      stroke="none" ifOverflow="hidden" />
  ));
}

/** A count axis on round integer ticks (0, 5, 10, 15, 20), never fractional ones. */
function countAxis(max: number) {
  const ticks = niceTicks(max, { count: 3, integer: true });
  return <YAxis width={Y_AXIS_PX} ticks={ticks} domain={[0, ticks[ticks.length - 1]]} interval={0}
    {...AXIS_PROPS} />;
}

export default function RunTimeline({ summaries, charts }: {
  summaries: Summaries;
  charts: Charts;
}) {
  const span = runSpan(summaries);
  const all = buildRows(summaries, span);
  const steps = runExecutorSteps(summaries, charts.executor_timeline, span);
  if (all.length === 0 && steps.length < 2) return null;
  const rows = capRows(all);
  const gaps = gapSpans(summaries.timeline.idle_gaps, span);
  const idle = idleMs(summaries.timeline.idle_gaps);
  const domain: [number, number] = [0, span.endS];
  const running = (charts.concurrency ?? []).map((p) => ({ t: toS(p.t_ms, span.t0), running: p.running_tasks }));
  const xAxis = (
    <XAxis type="number" dataKey="t" domain={domain} tickFormatter={fmtSeconds} allowDataOverflow
      {...AXIS_PROPS} />
  );
  const stepTip = (
    <Tooltip content={StepTip} cursor={{ stroke: COLOR.ink2, strokeWidth: 1 }}
      isAnimationActive={false} />
  );
  const stepCommon = {
    responsive: true, syncId: "run-timeline", syncMethod: "value" as const,
    style: { width: "100%", height: STEP_PX }, margin: MARGIN,
  };
  const cut = rows.length < all.length;
  const subtitle = "Seconds from the application start"
    + (cut ? `; the ${rows.length} longest of ${all.length} jobs and stages` : "")
    + (idle > 0 ? `. Shaded: no task running (${fmtDuration(idle)} in total)` : "");
  return (
    <ChartCard title="Run timeline" subtitle={subtitle}>
      <ChartLegend items={[
        { label: "Job", color: COLOR.rampLight },
        { label: "Stage", color: COLOR.series1 },
        ...(gaps.length ? [{ label: "No task running (driver only)", color: COLOR.gap,
          mark: "wash" as const }] : []),
      ]} />
      {rows.length > 0 && (
        <BarChart responsive layout="vertical" data={rows} barCategoryGap={3}
          style={{ width: "100%", height: rows.length * ROW_PX + AXIS_BAND_PX }} margin={MARGIN}>
          {shade(gaps)}
          <CartesianGrid horizontal={false} stroke={COLOR.grid} />
          <XAxis type="number" domain={domain} tickFormatter={fmtSeconds} allowDataOverflow
            {...AXIS_PROPS} />
          <YAxis type="category" dataKey="label" width={Y_AXIS_PX} interval={0} {...AXIS_PROPS} />
          <Tooltip content={GanttTip} cursor={{ fill: COLOR.hover }} isAnimationActive={false} />
          <Bar dataKey="range" name="Duration" barSize={14} radius={4} minPointSize={2}
            shape={rowFillShape} isAnimationActive={false} />
        </BarChart>
      )}
      {steps.length > 1 && (
        <>
          <h4 className="small-multiple-title">Executors</h4>
          <LineChart {...stepCommon} data={steps}>
            {shade(gaps)}
            <CartesianGrid vertical={false} stroke={COLOR.grid} />
            {xAxis}
            {countAxis(Math.max(...steps.map((p) => p.executors)))}
            {stepTip}
            <Line type="stepAfter" dataKey="executors" name="executors" stroke={COLOR.series2}
              strokeWidth={2} dot={false} isAnimationActive={false} />
          </LineChart>
        </>
      )}
      {running.length > 0 && (
        <>
          <h4 className="small-multiple-title">Running tasks</h4>
          <AreaChart {...stepCommon} data={running}>
            {shade(gaps)}
            <CartesianGrid vertical={false} stroke={COLOR.grid} />
            {xAxis}
            {countAxis(Math.max(...running.map((p) => p.running)))}
            {stepTip}
            <Area type="stepAfter" dataKey="running" name="running tasks" stroke={COLOR.series1}
              strokeWidth={2} fill={COLOR.series1} fillOpacity={0.1} dot={false}
              isAnimationActive={false} />
          </AreaChart>
        </>
      )}
      <TableView caption="Run timeline" label="Table view: jobs and stages" rows={all}
        rowKey={(r) => r.key}
        columns={[
          { label: "Bar", value: (r) => r.label },
          { label: "Name", value: (r) => r.name ?? "—" },
          { label: "Start", value: (r) => fmtSeconds(r.range[0]), numeric: true },
          { label: "Duration", value: (r) => fmtDuration(r.durationMs), numeric: true },
          { label: "Tasks", value: (r) => fmtCount(r.tasks), numeric: true },
          { label: "Status", value: (r) => r.status || "—" },
        ]} />
      {summaries.timeline.idle_gaps.length > 0 && (
        <TableView caption="Driver-only gaps" label="Table view: driver-only gaps"
          rows={summaries.timeline.idle_gaps}
          rowKey={(g) => String(g.start_ms)}
          columns={[
            { label: "From", value: (g) => fmtSeconds(toS(g.start_ms, span.t0)), numeric: true },
            { label: "To", value: (g) => fmtSeconds(toS(g.end_ms, span.t0)), numeric: true },
            { label: "No task running for", value: (g) => fmtDuration(g.end_ms - g.start_ms),
              numeric: true },
          ]} />
      )}
    </ChartCard>
  );
}
