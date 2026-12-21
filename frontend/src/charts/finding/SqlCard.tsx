// Q001, Q003: text only. The SQL executions involved, and the plan node or scan.
import type { Finding } from "../../types";

export default function sqlCard(finding: Finding) {
  const ev = finding.evidence;
  const ids = Array.isArray(ev.execution_ids) ? ev.execution_ids
    : typeof ev.execution_id === "number" ? [ev.execution_id] : [];
  const execs = ids.filter((x): x is number => typeof x === "number");
  if (execs.length === 0) return null;
  const what = typeof ev.node === "string" ? ev.node : typeof ev.scan === "string" ? ev.scan : null;
  return (
    <div className="sql-card">
      <span className="sql-card-label">SQL executions</span>
      <ul className="sql-ids" aria-label="SQL executions">
        {execs.map((x) => <li key={x} className="mono">{x}</li>)}
      </ul>
      {what && <code className="sql-what">{what}</code>}
    </div>
  );
}
