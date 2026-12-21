// R003: where task run time went, CPU against everything else, as one tall segmented bar
// (one whole split into two parts; each block prints its share where it fits).
import { fmtPercent } from "../../format";
import { ChartCard, ChartLegend, COLOR, TableView } from "../ChartParts";
import { type FindingContext, num } from "./context";

/** Below this share a block is too narrow for its label; the table view keeps the value. */
const MIN_LABELLED = 0.1;

interface Part {
  label: string;
  share: number;
  color: string;
  ink: string;
}

export default function cpuSplitBar(ctx: FindingContext) {
  const eff = num(ctx.finding, "cpu_efficiency");
  if (eff === null || eff < 0) return null;
  const cpu = Math.min(eff, 1);
  const parts: Part[] = [
    { label: "CPU", share: cpu, color: COLOR.series1, ink: "#ffffff" },
    { label: "Other: I/O, shuffle fetch and waits", share: 1 - cpu, color: COLOR.deemph,
      ink: "var(--deemph-ink)" },
  ];
  const title = "CPU against other task time";
  return (
    <ChartCard small title={title} subtitle="Share of all task run time across the run">
      <ChartLegend items={parts.map((p) => ({ label: p.label, color: p.color }))} />
      <div className="segbar" role="img"
        aria-label={parts.map((p) => `${p.label} ${fmtPercent(p.share)}`).join(", ")}>
        {parts.filter((p) => p.share > 0).map((p) => (
          <div key={p.label} className="segbar-part" tabIndex={0}
            title={`${p.label}: ${fmtPercent(p.share)}`}
            aria-label={`${p.label}: ${fmtPercent(p.share)}`}
            style={{ flexGrow: p.share, background: p.color, color: p.ink }}>
            {p.share >= MIN_LABELLED ? fmtPercent(p.share) : ""}
          </div>
        ))}
      </div>
      <TableView caption={title} rows={parts} rowKey={(p) => p.label}
        columns={[
          { label: "Part", value: (p) => p.label },
          { label: "Share of task time", value: (p) => fmtPercent(p.share), numeric: true },
        ]} />
    </ChartCard>
  );
}
