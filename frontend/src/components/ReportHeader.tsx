// Report header: what ran, how it ended, and how deep the analysis went.
import { durationBetween, fmtDateTime, fmtDuration } from "../format";
import { refString } from "../refs";
import type { AnalysisResult, Severity } from "../types";

const SEVERITIES: Severity[] = ["critical", "warning", "info"];

export default function ReportHeader({ result }: { result: AnalysisResult }) {
  const run = result.run;
  const counts = Object.fromEntries(SEVERITIES.map((s) => [
    s, result.findings.filter((f) => f.severity === s).length,
  ])) as Record<Severity, number>;
  const rows: [string, string][] = [
    ["Ref", refString(run.ref)],
    ["Platform", run.ref.platform],
    ["Spark version", result.event_log?.spark_version ?? "unknown"],
    ["Release", run.release_label ?? "—"],
    ["Started", fmtDateTime(run.started_at)],
    ["Analysed", fmtDateTime(result.analysed_at)],
  ];
  return (
    <section className="report-header" aria-label="Run summary">
      {run.state_reason && <p className="muted">{run.state_reason}</p>}
      <dl className="facts">
        {rows.map(([k, v]) => (
          <div key={k}>
            <dt>{k}</dt>
            <dd>{v}</dd>
          </div>
        ))}
      </dl>
      <div className="tiles" aria-label="Findings by severity">
        <div className="tile">
          <span className="tile-label">Execution duration</span>
          <span className="tile-value">{fmtDuration(durationBetween(run.started_at, run.ended_at))}</span>
        </div>
        {SEVERITIES.map((s) => (
          <div className={`tile ${counts[s] ? `has-${s}` : ""}`} key={s}>
            <span className="tile-label">{s[0].toUpperCase() + s.slice(1)} findings</span>
            <span className="tile-value">{counts[s].toLocaleString()}</span>
          </div>
        ))}
      </div>
    </section>
  );
}
