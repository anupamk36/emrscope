// The report's charts; hidden entirely when there are no chart series (reduced analysis).
import type { Charts } from "../types";
import ConcurrencyCharts from "./ConcurrencyCharts";
import StageTimeline from "./StageTimeline";
import TaskDistributionChart from "./TaskDistributionChart";

export function hasCharts(charts: Charts | null | undefined): boolean {
  if (!charts) return false;
  return [charts.stages, charts.executor_timeline, charts.task_distribution, charts.concurrency]
    .some((series) => (series?.length ?? 0) > 0);
}

/** One time axis for every time chart: [t0, tEnd] over all series, in epoch ms. */
function timeSpan(charts: Charts): { t0: number; endS: number } {
  const times = [
    ...(charts.stages ?? []).flatMap((s) => [s.submit_ms, s.complete_ms]),
    ...(charts.executor_timeline ?? []).map((p) => p.t_ms),
    ...(charts.concurrency ?? []).map((p) => p.t_ms),
  ].filter((t): t is number => typeof t === "number");
  if (times.length === 0) return { t0: 0, endS: 0 };
  const t0 = Math.min(...times);
  return { t0, endS: (Math.max(...times) - t0) / 1000 };
}

export default function ChartsSection({ charts }: { charts: Charts }) {
  const { t0, endS } = timeSpan(charts);
  return (
    <section className="card charts" aria-labelledby="charts-title">
      <h2 id="charts-title">Charts</h2>
      <StageTimeline stages={charts.stages ?? []} t0={t0} endS={endS} />
      <ConcurrencyCharts concurrency={charts.concurrency ?? []}
        executors={charts.executor_timeline ?? []} t0={t0} endS={endS} />
      <TaskDistributionChart stages={charts.task_distribution ?? []} />
    </section>
  );
}
