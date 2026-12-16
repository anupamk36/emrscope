// "Failure root cause": the failure-category (F) findings, with the matching log line.
import { fmtValue } from "../format";
import type { Finding } from "../types";

export default function RootCause({ findings }: { findings: Finding[] }) {
  const failures = findings.filter((f) => f.category === "failure");
  if (failures.length === 0) return null;
  return (
    <section className="card root-cause" aria-labelledby="root-cause-title">
      <h2 id="root-cause-title">Failure root cause</h2>
      {failures.map((f, i) => (
        <article key={`${f.rule_id}-${i}`} className="root-cause-item">
          <h3><span className="rule-id">{f.rule_id}</span> {f.title}</h3>
          <p>{f.detail}</p>
          {f.evidence.first_line !== undefined && (
            <pre className="evidence-line"><code>{fmtValue(f.evidence.first_line)}</code></pre>
          )}
          <p className="recommendation"><strong>Fix:</strong> {f.recommendation}</p>
        </article>
      ))}
    </section>
  );
}
