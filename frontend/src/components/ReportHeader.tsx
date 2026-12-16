// Report header: what ran, how it ended, and how deep the analysis went.
import { durationBetween, fmtDateTime, fmtDuration } from "../format";
import { refString } from "../refs";
import type { AnalysisResult, Severity } from "../types";
import { Badge, StateBadge } from "./Badges";

const SEVERITIES: Severity[] = ["critical", "warning", "info"];

export default function ReportHeader({ result }: { result: AnalysisResult }) {
  const run = result.run;
  const counts = Object.fromEntries(SEVERITIES.map((s) => [
    s, result.findings.filter((f) => f.severity === s).length,
  ])) as Record<Severity, number>;
  const rows: [string, string][] = [
    ["Ref", refString(run.ref)],
    ["Platform", run.ref.platform],
    ["Duration", fmtDuration(durationBetween(run.started_at, run.ended_at))],
    ["Spark version", result.event_log?.spark_version ?? "unknown"],
    ["Release", run.release_label ?? "—"],
    ["Started", fmtDateTime(run.started_at)],
    ["Analysed", fmtDateTime(result.analysed_at)],
  ];
  return (
    <section className="report-header" aria-label="Run summary">
      <div className="title-row">
        <h1>{run.name}</h1>
        <StateBadge state={run.state} />
        {result.deep ? <Badge tone="good">Deep</Badge> : <Badge tone="warning">Reduced</Badge>}
      </div>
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
        {SEVERITIES.map((s) => (
          <div className="tile" key={s}>
            <span className="tile-label">{s[0].toUpperCase() + s.slice(1)} findings</span>
            <span className="tile-value">{counts[s].toLocaleString()}</span>
          </div>
        ))}
      </div>
    </section>
  );
}
