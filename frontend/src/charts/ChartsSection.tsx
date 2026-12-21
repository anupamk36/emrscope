// The report's charts; hidden entirely when there are no chart series (reduced analysis).
import { useState } from "react";
import type { Charts, StagePoint } from "../types";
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
  const [focus, setFocus] = useState<StagePoint | null>(null);
  const { t0, endS } = timeSpan(charts);
  const stages = charts.stages ?? [];
  const timed = stages.filter(s => s.submit_ms !== null && s.complete_ms !== null && s.complete_ms > s.submit_ms);
  const start = focus?.submit_ms ?? t0;
  const end = focus?.complete_ms ?? (t0 + endS * 1000);
  const visible = focus ? timed.filter(s => (s.submit_ms ?? end) < end && (s.complete_ms ?? start) > start) : stages;
  const domain: [number, number] = [(start - t0) / 1000, (end - t0) / 1000];
  return (
    <section className="card charts" aria-labelledby="charts-title">
      <h2 id="charts-title">Charts</h2>
      {timed.length > 0 && <div className="title-row">
        <label>Zoom to stage{" "}
          <select value={focus ? timed.indexOf(focus) : -1}
            onChange={e => setFocus(timed[Number(e.target.value)] ?? null)}>
            <option value={-1}>Entire run</option>
            {timed.map((s, i) => <option key={i} value={i}>Stage {s.stage_id} · attempt {s.attempt}</option>)}
          </select>
        </label>
        {focus && <button type="button" onClick={() => setFocus(null)}>Reset zoom</button>}
      </div>}
      {focus && <p role="status">Stage {focus.stage_id}: {visible.length} {visible.length === 1 ? "stage" : "stages"} in this window.
        Task and executor counts are run-wide.</p>}
      <StageTimeline stages={visible} t0={t0} domain={domain} onSelect={setFocus} />
      <ConcurrencyCharts concurrency={charts.concurrency ?? []}
        executors={charts.executor_timeline ?? []} t0={t0} domain={domain} />
      {!focus && <TaskDistributionChart stages={charts.task_distribution ?? []} />}
    </section>
  );
}
