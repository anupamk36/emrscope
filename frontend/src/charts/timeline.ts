// Time helpers shared by the run timeline, the finding charts and the tabs. Every time chart
// plots seconds from one origin (the application start), so they line up.
import type { ExecutorPoint, ExecutorSummary, IdleGap, Summaries } from "../types";

export interface Span {
  /** Epoch ms of the time origin. */
  t0: number;
  /** Axis end in seconds from t0. */
  endS: number;
}

/** The run's time origin and span: app start to app end, else the outermost event. */
export function runSpan(s: Summaries): Span {
  const times = [
    ...s.jobs.flatMap((j) => [j.submit_ms, j.end_ms]),
    ...s.stages.flatMap((st) => [st.submit_ms, st.complete_ms]),
    ...s.executors.flatMap((e) => [e.added_ms, e.removed_ms]),
  ].filter((t): t is number => typeof t === "number");
  const t0 = s.timeline.start_ms ?? (times.length ? Math.min(...times) : 0);
  const end = s.timeline.end_ms ?? (times.length ? Math.max(...times) : t0);
  return { t0, endS: Math.max(end - t0, 0) / 1000 };
}

export const toS = (ms: number, t0: number) => (ms - t0) / 1000;

export interface StepPoint {
  t: number;
  executors: number;
}

/** Executors alive over time as a step series (seconds from t0), from 0 at the origin to the
 * span end. Removals at the same instant apply before additions, as in rule K002. */
export function executorSteps(executors: ExecutorSummary[], span: Span): StepPoint[] {
  const events = executors
    .filter((e) => e.executor_id !== "driver" && e.added_ms !== null)
    .flatMap((e) => [
      { t: e.added_ms as number, d: 1 },
      ...(e.removed_ms === null ? [] : [{ t: e.removed_ms, d: -1 }]),
    ])
    .sort((a, b) => a.t - b.t || a.d - b.d);
  const out: StepPoint[] = [{ t: 0, executors: 0 }];
  let n = 0;
  for (const ev of events) {
    n += ev.d;
    const t = Math.max(toS(ev.t, span.t0), 0);
    if (out[out.length - 1].t === t) out[out.length - 1].executors = n;
    else out.push({ t, executors: n });
  }
  if (out[out.length - 1].t < span.endS) out.push({ t: span.endS, executors: n });
  return out;
}

/** The same step series from the live chart data (used when the summary list was capped). */
export function stepsFromChart(points: ExecutorPoint[], span: Span): StepPoint[] {
  const out: StepPoint[] = [{ t: 0, executors: 0 }];
  for (const p of points) out.push({ t: Math.max(toS(p.t_ms, span.t0), 0), executors: p.executors });
  const last = out[out.length - 1];
  if (last.t < span.endS) out.push({ t: span.endS, executors: last.executors });
  return out;
}

/** Executor steps from the summaries, or from the live chart series when the list was cut. */
export function runExecutorSteps(s: Summaries, live: ExecutorPoint[] | undefined,
  span: Span): StepPoint[] {
  return s.executors_truncated && live?.length ? stepsFromChart(live, span)
    : executorSteps(s.executors, span);
}

export interface GapSpan {
  x1: number;
  x2: number;
  ms: number;
}

/** Driver-only gaps in seconds from t0; gaps under `minFraction` of the span are left out of
 * the drawing only (they would be under a pixel wide); tables still list every gap. */
export function gapSpans(gaps: IdleGap[], span: Span, minFraction = 0.002): GapSpan[] {
  const min = span.endS * minFraction;
  return gaps
    .map((g) => ({ x1: toS(g.start_ms, span.t0), x2: toS(g.end_ms, span.t0), ms: g.end_ms - g.start_ms }))
    .filter((g) => g.x2 - g.x1 >= min);
}

export function idleMs(gaps: IdleGap[]): number {
  return gaps.reduce((sum, g) => sum + (g.end_ms - g.start_ms), 0);
}
