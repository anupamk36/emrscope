// T001: the run window as one strip, task time in the series colour and the driver-only
// gaps (no task running) shaded, on a seconds axis.
import { fmtDuration, fmtPercent, fmtSeconds } from "../../format";
import { ChartCard, ChartLegend, COLOR, niceStep, TableView } from "../ChartParts";
import { idleMs, runSpan, toS } from "../timeline";
import type { FindingContext } from "./context";

/** The window's start and end, plus round seconds between them clear of both ends. */
function ticks(from: number, to: number): number[] {
  const width = to - from;
  const step = niceStep(width / 4);
  const inner: number[] = [];
  for (let t = Math.ceil(from / step) * step; t < to - 0.1 * width; t += step) {
    if (t > from + 0.1 * width) inner.push(t);
  }
  return [from, ...inner, to];
}

export default function idleStrip(ctx: FindingContext) {
  const tl = ctx.summaries.timeline;
  if (tl.window_start_ms === null || tl.end_ms === null || tl.end_ms <= tl.window_start_ms) {
    return null;
  }
  const span = runSpan(ctx.summaries);
  const from = toS(tl.window_start_ms, span.t0);
  const to = toS(tl.end_ms, span.t0);
  const width = to - from;
  const idle = idleMs(tl.idle_gaps);
  const windowMs = tl.end_ms - tl.window_start_ms;
  const title = "Driver-only time";
  const pct = (s: number) => `${((s - from) / width) * 100}%`;
  const longest = [...tl.idle_gaps].sort((a, b) => (b.end_ms - b.start_ms) - (a.end_ms - a.start_ms));
  return (
    <ChartCard small title={title}
      subtitle={`No task ran for ${fmtDuration(idle)} of ${fmtDuration(windowMs)} `
        + `(${fmtPercent(idle / windowMs)}) after the first executor joined`}>
      <ChartLegend items={[
        { label: "Tasks running", color: COLOR.series1 },
        { label: "No task running (driver only)", color: COLOR.gap, mark: "wash" },
      ]} />
      <div className="idle-strip" role="img"
        aria-label={`${tl.idle_gaps.length} driver-only gaps, ${fmtDuration(idle)} in total`}>
        {tl.idle_gaps.map((g) => (
          <span key={g.start_ms} className="idle-gap"
            title={`No task running: ${fmtSeconds(toS(g.start_ms, span.t0))} to `
              + `${fmtSeconds(toS(g.end_ms, span.t0))} (${fmtDuration(g.end_ms - g.start_ms)})`}
            style={{ left: pct(toS(g.start_ms, span.t0)),
              width: `max(1px, ${((g.end_ms - g.start_ms) / 1000 / width) * 100}%)` }} />
        ))}
      </div>
      <div className="idle-axis" aria-hidden="true">
        {ticks(from, to).map((t) => (
          <span key={t} style={{ left: pct(t) }}>{fmtSeconds(Math.round(t))}</span>
        ))}
      </div>
      <TableView caption={title} rows={longest} rowKey={(g) => String(g.start_ms)}
        columns={[
          { label: "From", value: (g) => fmtSeconds(toS(g.start_ms, span.t0)), numeric: true },
          { label: "To", value: (g) => fmtSeconds(toS(g.end_ms, span.t0)), numeric: true },
          { label: "Length", value: (g) => fmtDuration(g.end_ms - g.start_ms), numeric: true },
        ]} />
    </ChartCard>
  );
}
