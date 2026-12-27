// Per-stage bars from summaries.stages: GC share (R005), spill (S005) and results sent to
// the driver against spark.driver.maxResultSize (F001, F002).
import { fmtBytes, fmtPercent, parseSparkBytes } from "../../format";
import type { StageSummary } from "../../types";
import { byteTicks, fmtByteTick } from "../ChartParts";
import FindingBars, { type BarRow } from "./FindingBars";
import { type FindingContext, num, topStages } from "./context";

function rowsFor(ctx: FindingContext, stages: StageSummary[], value: (s: StageSummary) => number):
  BarRow[] {
  return stages.map((s) => ({
    label: `Stage ${s.stage_id}`, value: value(s), highlight: s.stage_id === ctx.finding.stage_id,
    detail: s.name ?? undefined,
  }));
}

export function gcChart(ctx: FindingContext) {
  const stages = topStages(ctx, (s) => (s.tasks > 0 ? s.gc_ratio : null));
  if (stages.length === 0) return null;
  const run = num(ctx.finding, "gc_ratio");
  return (
    <FindingBars title="GC share of task time, by stage" emphasis={false}
      subtitle="Stages with the highest share, latest attempt"
      rows={rowsFor(ctx, stages, (s) => s.gc_ratio ?? 0)} format={fmtPercent}
      reference={run === null ? null : { label: "Run", value: run }} labelWidth={80} />
  );
}

export function spillChart(ctx: FindingContext) {
  const stages = topStages(ctx, (s) => s.disk_spill_bytes ?? null);
  if (stages.length === 0) return null;
  return (
    <FindingBars title="Disk spill by stage"
      subtitle="Stages with the most bytes spilled to disk, latest attempt"
      rows={rowsFor(ctx, stages, (s) => s.disk_spill_bytes ?? 0)} format={fmtBytes} labelWidth={80}
      ticks={byteTicks} tickFormat={fmtByteTick} />
  );
}

/** spark.driver.maxResultSize in bytes (default 1g); null when 0, which means no limit. */
export function maxResultSize(conf: Record<string, string>): number | null {
  const v = parseSparkBytes(conf["spark.driver.maxResultSize"] ?? "1g");
  return v === null || v <= 0 ? null : v;
}

export function resultSizeChart(ctx: FindingContext) {
  const { finding } = ctx;
  if (finding.rule_id === "F001" && finding.evidence.pattern_id !== "MAX_RESULT_SIZE") return null;
  const stages = topStages(ctx, (s) => s.result_bytes);
  if (stages.length === 0) return null;
  const limit = maxResultSize(ctx.conf);
  return (
    <FindingBars title="Results sent to the driver, by stage"
      subtitle="Task result bytes per stage (latest attempt) against the driver's limit"
      rows={rowsFor(ctx, stages, (s) => s.result_bytes)} format={fmtBytes} labelWidth={80}
      ticks={byteTicks} tickFormat={fmtByteTick}
      emphasis={finding.stage_id !== null}
      reference={limit === null ? null : { label: "maxResultSize", value: limit }} />
  );
}
