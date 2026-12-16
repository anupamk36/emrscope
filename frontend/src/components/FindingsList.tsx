// Findings grouped by severity; each one expands to its detail, fix and evidence.
import { fmtValue } from "../format";
import type { Finding, Severity } from "../types";
import { SeverityBadge } from "./Badges";

const GROUPS: { severity: Severity; label: string }[] = [
  { severity: "critical", label: "Critical findings" },
  { severity: "warning", label: "Warning findings" },
  { severity: "info", label: "Info findings" },
];

function FindingItem({ finding }: { finding: Finding }) {
  const evidence = Object.entries(finding.evidence);
  return (
    <details className="finding">
      <summary>
        <SeverityBadge severity={finding.severity} />
        <span className="rule-id">{finding.rule_id}</span>
        <span className="finding-title">{finding.title}</span>
        {finding.stage_id !== null && <span className="muted">stage {finding.stage_id}</span>}
      </summary>
      <div className="finding-body">
        <p>{finding.detail}</p>
        <p className="recommendation"><strong>Recommendation:</strong> {finding.recommendation}</p>
        {evidence.length > 0 && (
          <table className="kv">
            <caption>Evidence</caption>
            <tbody>
              {evidence.map(([k, v]) => (
                <tr key={k}>
                  <td className="mono">{k}</td>
                  <td className="mono">{fmtValue(v)}</td>
                </tr>
              ))}
            </tbody>
          </table>
        )}
      </div>
    </details>
  );
}

export default function FindingsList({ findings }: { findings: Finding[] }) {
  return (
    <section className="card" aria-labelledby="findings-title">
      <h2 id="findings-title">Findings</h2>
      {findings.length === 0 && <p>No findings.</p>}
      {GROUPS.map(({ severity, label }) => {
        const items = findings.filter((f) => f.severity === severity);
        if (items.length === 0) return null;
        return (
          <section key={severity} className="finding-group" aria-label={label}>
            <h3>{label} ({items.length})</h3>
            {items.map((f, i) => <FindingItem key={`${f.rule_id}-${i}`} finding={f} />)}
          </section>
        );
      })}
    </section>
  );
}
