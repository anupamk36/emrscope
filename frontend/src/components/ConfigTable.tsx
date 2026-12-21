// Effective (redacted) Spark config, filtered by key or value as the user types.
import { useState } from "react";

export default function ConfigTable({ conf }: { conf: Record<string, string> }) {
  const [query, setQuery] = useState("");
  const q = query.trim().toLowerCase();
  const rows = Object.entries(conf)
    .sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0))
    .filter(([k, v]) => !q || k.toLowerCase().includes(q) || String(v).toLowerCase().includes(q));
  return (
    <section className="card" aria-labelledby="effective-config-title">
      <div className="card-title-row">
        <h2 id="effective-config-title">Effective config</h2>
        <input type="search" aria-label="Filter config" placeholder="Filter by key or value"
          value={query} onChange={(e) => setQuery(e.target.value)} />
      </div>
      <p className="muted tab-hint">{rows.length} of {Object.keys(conf).length} settings</p>
      <table className="kv config-table" aria-label="Effective config">
        <thead>
          <tr>
            <th scope="col">Key</th>
            <th scope="col">Value</th>
          </tr>
        </thead>
        <tbody>
          {rows.map(([k, v]) => (
            <tr key={k}>
              <td className="mono">{k}</td>
              <td className="mono">{String(v)}</td>
            </tr>
          ))}
        </tbody>
      </table>
      {rows.length === 0 && <p className="muted">No settings match “{query}”.</p>}
    </section>
  );
}
