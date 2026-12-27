// K001, K002: executors alive over the run against the executors the job asked for.
import { CartesianGrid, Line, LineChart, ReferenceLine, Tooltip, XAxis, YAxis } from "recharts";
import type { TooltipContentProps } from "recharts";
import { fmtCount, fmtDuration, fmtSeconds } from "../../format";
import { AXIS_PROPS, ChartCard, COLOR, niceTicks, TableView, TipBox } from "../ChartParts";
import { executorSteps, runSpan, type StepPoint } from "../timeline";
import { type FindingContext, num } from "./context";

function requested(ctx: FindingContext): number | null {
  if (ctx.conf["spark.dynamicAllocation.enabled"]?.trim().toLowerCase() === "true") return null;
  const fromEvidence = num(ctx.finding, "requested");
  if (fromEvidence !== null) return fromEvidence;
  const v = Number.parseInt(ctx.conf["spark.executor.instances"] ?? "", 10);
  return Number.isFinite(v) && v > 0 ? v : null;
}

function StepTip({ active, payload }: TooltipContentProps) {
  const row = active ? (payload?.[0]?.payload as StepPoint | undefined) : undefined;
  if (!row) return null;
  return <TipBox title={fmtSeconds(row.t)} rows={[
    { label: "executors", value: fmtCount(row.executors), color: COLOR.series2 },
  ]} />;
}

export default function executorCountChart(ctx: FindingContext) {
  const span = runSpan(ctx.summaries);
  const steps = executorSteps(ctx.summaries.executors, span);
  if (steps.length < 2) return null;
  const want = requested(ctx);
  const delay = num(ctx.finding, "startup_delay_ms");
  const peak = Math.max(...steps.map((p) => p.executors));
  const yTicks = niceTicks(Math.max(peak, want ?? 0), { integer: true });
  const title = want === null ? "Active executors" : "Executors against static configuration";
  const subtitle = ctx.finding.rule_id === "K001" && delay !== null
    ? `Seconds from the application start; the first executor joined after ${fmtDuration(delay)}`
    : "Seconds from the application start";
  return (
    <ChartCard small title={title} subtitle={subtitle}>
      <LineChart responsive data={steps} style={{ width: "100%", maxWidth: 640, height: 180 }}
        margin={{ top: 12, right: 96, bottom: 4, left: 4 }}>
        <CartesianGrid vertical={false} stroke={COLOR.grid} />
        <XAxis type="number" dataKey="t" domain={[0, span.endS]} tickFormatter={fmtSeconds}
          {...AXIS_PROPS} />
        <YAxis width={40} ticks={yTicks} domain={[0, yTicks[yTicks.length - 1]]} interval={0}
          {...AXIS_PROPS} />
        <Tooltip content={StepTip} cursor={{ stroke: COLOR.ink2, strokeWidth: 1 }}
          isAnimationActive={false} />
        {want !== null && (
          <ReferenceLine y={want} stroke={COLOR.ink2} strokeWidth={1.5} strokeDasharray="6 4"
            zIndex={350} label={{ value: `Configured ${fmtCount(want)}`, position: "right",
              fill: COLOR.ink2, fontSize: 12 }} />
        )}
        <Line type="stepAfter" dataKey="executors" name="Executors" stroke={COLOR.series2}
          strokeWidth={2} dot={false} isAnimationActive={false} />
      </LineChart>
      <TableView caption={title} rows={steps} rowKey={(p, i) => `${p.t}-${i}`}
        columns={[
          { label: "Time", value: (p) => fmtSeconds(p.t), numeric: true },
          { label: "Executors", value: (p) => fmtCount(p.executors), numeric: true },
          ...(want === null ? [] : [{ label: "Configured", value: () => fmtCount(want), numeric: true }]),
        ]} />
    </ChartCard>
  );
}
