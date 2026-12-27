// R006, C006: tasks to run against the slots that run them, one task per slot at a time.
import { fmtCount } from "../../format";
import { niceTicks } from "../ChartParts";
import FindingBars from "./FindingBars";
import { type FindingContext, num } from "./context";

export default function tasksSlotsChart(ctx: FindingContext) {
  const { finding } = ctx;
  const c006 = finding.rule_id === "C006";
  const tasks = num(finding, c006 ? "default_parallelism" : "max_stage_tasks");
  const slots = num(finding, c006 ? "total_cores" : "total_slots");
  if (tasks === null || slots === null || slots <= 0) return null;
  const waves = Math.ceil(tasks / slots);
  const taskLabel = c006 ? "Default parallelism"
    : finding.stage_id === null ? "Tasks in a stage" : `Tasks in stage ${finding.stage_id}`;
  return (
    <FindingBars title="Tasks against slots"
      subtitle={c006 ? "RDD operations run this many tasks across the executor cores"
        : `Each slot runs one task at a time, so the tasks run in ${fmtCount(waves)} waves`}
      rows={[
        { label: taskLabel, value: tasks, highlight: !c006 },
        { label: c006 ? "Executor cores" : "Executor slots", value: slots, highlight: c006 },
      ]}
      format={fmtCount} ticks={(max) => niceTicks(max, { integer: true })} />
  );
}
