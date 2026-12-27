// R001, R002: executor memory allocated against the peak JVM heap actually used.
import { fmtBytes } from "../../format";
import { byteTicks, fmtByteTick } from "../ChartParts";
import FindingBars from "./FindingBars";
import { type FindingContext, num } from "./context";

const MIB = 2 ** 20;

export default function heapChart(ctx: FindingContext) {
  const peak = num(ctx.finding, "peak_heap_bytes");
  const mb = num(ctx.finding, "executor_memory_mb");
  if (peak === null || mb === null || mb <= 0) return null;
  const ratio = peak / (mb * MIB);
  return (
    <FindingBars title="Peak heap against allocated memory"
      subtitle={`The busiest executor's peak JVM heap used ${Math.round(ratio * 100)}% of spark.executor.memory`}
      rows={[
        { label: "Allocated memory", value: mb * MIB },
        { label: "Peak JVM heap", value: peak, highlight: true },
      ]}
      format={fmtBytes} ticks={byteTicks} tickFormat={fmtByteTick} />
  );
}
