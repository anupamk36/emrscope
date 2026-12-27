// S001, S002, S004: one stage's task spread, the median against the max, with the bar the
// finding is about highlighted (the max for skew, the median for tiny tasks).
import { fmtBytes, fmtDuration } from "../../format";
import { byteTicks, fmtByteTick } from "../ChartParts";
import FindingBars, { type BarRow } from "./FindingBars";
import { type FindingContext, num, stageOf } from "./context";

export default function spreadChart(ctx: FindingContext) {
  const { finding } = ctx;
  const stage = stageOf(ctx);
  const bytes = finding.rule_id === "S002";
  const pick = (key: string, fallback: number | null | undefined) =>
    num(ctx.finding, key) ?? fallback ?? null;
  const median = bytes ? pick("median_bytes", null) : pick("median_ms", stage?.median_task_ms);
  const p95 = bytes ? pick("p95_bytes", null) : pick("p95_ms", null);
  const max = bytes ? pick("max_bytes", null) : pick("max_ms", stage?.max_task_ms);
  if (median === null || max === null || finding.stage_id === null) return null;
  const tiny = finding.rule_id === "S004";
  const rows: BarRow[] = [
    { label: "Median task", value: median, highlight: tiny },
    ...(p95 === null ? [] : [{ label: "95th percentile", value: p95 }]),
    { label: "Slowest task", value: max, highlight: !tiny },
  ];
  const what = bytes ? "Shuffle read spread" : "Task time spread";
  const ratio = median > 0 ? `; the slowest is ${(max / median).toFixed(1)}x the median` : "";
  return (
    <FindingBars title={`${what} in stage ${finding.stage_id}`}
      subtitle={tiny ? "Most tasks are so short that scheduling overhead dominates"
        : `Successful tasks of the latest attempt${ratio}`}
      rows={rows} format={bytes ? fmtBytes : fmtDuration}
      {...(bytes ? { ticks: byteTicks, tickFormat: fmtByteTick } : {})} />
  );
}
