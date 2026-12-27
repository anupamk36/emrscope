// Findings grouped by severity; each one expands to its detail, fix, chart and evidence.
import type { Finding, Severity, Summaries } from "../types";
import DiagnosisCard from "./DiagnosisCard";

const GROUPS: { severity: Severity; label: string }[] = [
  { severity: "critical", label: "Critical findings" },
  { severity: "warning", label: "Warning findings" },
  { severity: "info", label: "Info findings" },
];

export default function FindingsList({ findings, summaries = null, conf = {} }: {
  findings: Finding[];
  /** Saved summaries for the finding charts; null in reduced mode (text only). */
  summaries?: Summaries | null;
  conf?: Record<string, string>;
}) {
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
            {items.map((f, i) => (
              <DiagnosisCard key={`${f.rule_id}-${i}`} finding={f} summaries={summaries}
                conf={conf} />
            ))}
          </section>
        );
      })}
    </section>
  );
}
