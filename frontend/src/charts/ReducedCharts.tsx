import type { Run } from "../types";

function field(source: unknown, key: string): unknown {
  return source && typeof source === "object" && Object.hasOwn(source, key)
    ? Reflect.get(source, key) : undefined;
}

function bars(title: string, values: Record<string, unknown>) {
  const rows = Object.entries(values).filter((entry): entry is [string, number] =>
    typeof entry[1] === "number" && Number.isFinite(entry[1]) && entry[1] >= 0);
  if (!rows.length) return null;
  const max = Math.max(...rows.map(([, value]) => value));
  return (
    <div key={title}>
      <h3>{title}</h3>
      {rows.map(([label, value]) => (
        <div key={label} style={{ display: "grid", gridTemplateColumns: "40% 1fr auto", gap: 12, alignItems: "center" }}>
          <span>{label}</span>
          <span className="cell-bar-track" style={{ width: "100%" }} aria-hidden="true">
            <span className="cell-bar-fill" style={{ width: `${max ? value / max * 100 : 0}%` }} />
          </span>
          <strong>{value}</strong>
        </div>
      ))}
    </div>
  );
}

export default function ReducedCharts({ details }: { details: Run["details"] }) {
  const stderr = field(details.driver_streams, "stderr");
  const groups = [
    bars("Driver stderr occurrences", {
      "Error lines": field(stderr, "errors"),
      "Fatal lines": field(stderr, "fatal"),
      "Exceptions": field(stderr, "exceptions"),
      "Missing or empty inputs": field(stderr, "missing_or_empty_inputs"),
      "Duplicate cache requests": field(stderr, "duplicate_cache"),
      "Partition metadata evictions": field(stderr, "partition_metadata_evictions"),
    }),
    ...Object.entries({ vCPUHour: "vCPU-hours", memoryGBHour: "Memory (GB-hours)", storageGBHour: "Storage (GB-hours)" })
      .map(([key, title]) => bars(title, {
        Total: field(details.total, key), Billed: field(details.billed, key),
      })),
  ];
  if (!groups.some(Boolean)) return null;
  return (
    <section className="card charts" aria-label="Run overview charts">
      <h2>Run overview</h2>
      <p className="muted">Based on EMR metadata and available logs. Each chart has its own scale.</p>
      {groups}
    </section>
  );
}
