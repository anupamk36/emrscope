// Run health as a KPI row of stat tiles. The ratios use the same formulas as rules R003,
// R004 and R005, so a tile and its finding agree; a tile whose rule fired carries the
// finding's severity badge (icon + label, never colour alone).
import { fmtBytes, fmtCompact, fmtDuration, fmtPercent } from "../format";
import type { Finding, HealthSummary, Severity } from "../types";
import { Badge } from "./Badges";

interface Tile {
  label: string;
  value: string;
  note?: string;
  /** Rules whose finding this tile measures. */
  rules?: string[];
}

const RANK: Record<Severity, number> = { critical: 0, warning: 1, info: 2 };
const TONE = { critical: "critical", warning: "warning", info: "neutral" } as const;

function tiles(h: HealthSummary): Tile[] {
  return [
    { label: "Duration", value: fmtDuration(h.duration_ms) },
    { label: "Jobs", value: fmtCompact(h.jobs) },
    { label: "Stages", value: fmtCompact(h.stages) },
    { label: "Tasks", value: fmtCompact(h.tasks),
      note: h.failed_tasks > 0 ? `${h.failed_tasks.toLocaleString()} failed` : undefined,
      rules: ["T002"] },
    { label: "Peak executors", value: fmtCompact(h.executors_peak), rules: ["K002"] },
    { label: "CPU efficiency", value: fmtPercent(h.cpu_efficiency), note: "of task run time",
      rules: ["R003"] },
    { label: "Slot utilisation", value: fmtPercent(h.slot_utilisation),
      note: "of executor core time", rules: ["R004"] },
    { label: "GC time", value: fmtPercent(h.gc_ratio), note: "of task run time",
      rules: ["R005"] },
    { label: "Disk spill", value: fmtBytes(h.disk_spill_bytes ?? null), rules: ["R002", "S005"],
      note: h.disk_spill_bytes === undefined ? "Re-analyse for separate spill metrics" : undefined },
    { label: "Memory spill", value: fmtBytes(h.memory_spill_bytes ?? null) },
    { label: "Shuffle read", value: fmtBytes(h.shuffle_read_bytes) },
    { label: "Input", value: fmtBytes(h.input_bytes) },
  ];
}

export default function HealthTiles({ health, findings }: {
  health: HealthSummary;
  findings: Finding[];
}) {
  const flag = (rules: string[] | undefined) => findings
    .filter((f) => rules?.includes(f.rule_id))
    .sort((a, b) => RANK[a.severity] - RANK[b.severity])[0];
  return (
    <section className="card health" aria-labelledby="health-title">
      <h2 id="health-title">Run health</h2>
      <div className="tiles">
        {tiles(health).map((t) => {
          const f = flag(t.rules);
          return (
            <div className="tile" key={t.label}>
              <span className="tile-label">{t.label}</span>
              <span className="tile-value">{t.value}</span>
              {(t.note || f) && (
                <span className="tile-note">
                  {f && <Badge tone={TONE[f.severity]}>{f.rule_id}</Badge>}
                  {t.note && <span>{t.note}</span>}
                </span>
              )}
            </div>
          );
        })}
      </div>
    </section>
  );
}
