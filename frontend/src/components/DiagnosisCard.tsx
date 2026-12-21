// One finding: severity, title, detail, fix and evidence, plus a small chart drawn from its
// own evidence (and the saved summaries) when the rule has one. The rule -> chart mapping
// lives here; an unmapped rule, missing evidence or reduced mode leaves the card text-only.
import type { ReactNode } from "react";
import cpuSplitBar from "../charts/finding/CpuSplitBar";
import executorCountChart from "../charts/finding/ExecutorCountChart";
import heapChart from "../charts/finding/HeapChart";
import idleStrip from "../charts/finding/IdleStrip";
import spreadChart from "../charts/finding/SpreadChart";
import sqlCard from "../charts/finding/SqlCard";
import { gcChart, resultSizeChart, spillChart } from "../charts/finding/StageBarsChart";
import tasksSlotsChart from "../charts/finding/TasksSlotsChart";
import type { FindingContext } from "../charts/finding/context";
import { fmtValue } from "../format";
import type { Finding, Summaries } from "../types";
import { SeverityBadge } from "./Badges";
import ChartBoundary from "./ChartBoundary";

type ChartFor = (ctx: FindingContext) => ReactNode;

/** Rule id -> the chart its evidence draws. */
export const FINDING_CHARTS: Record<string, ChartFor> = {
  S001: spreadChart, S002: spreadChart, S004: spreadChart,
  R006: tasksSlotsChart, C006: tasksSlotsChart,
  R001: heapChart, R002: heapChart,
  R003: cpuSplitBar,
  R005: gcChart, S005: spillChart,
  T001: idleStrip,
  F001: resultSizeChart, F002: resultSizeChart,
  K001: executorCountChart, K002: executorCountChart,
};

/** Rules shown as a text-only SQL card (the execution ids), with or without summaries. */
const SQL_CARDS = new Set(["Q001", "Q003"]);

export function findingVisual(finding: Finding, summaries: Summaries | null,
  conf: Record<string, string>): ReactNode {
  if (SQL_CARDS.has(finding.rule_id)) return sqlCard(finding);
  const chart = FINDING_CHARTS[finding.rule_id];
  if (!chart || summaries === null) return null;
  try {
    return chart({ finding, summaries, conf });
  } catch {
    return null;  // unexpected evidence shape: the card stays text-only
  }
}

export default function DiagnosisCard({ finding, summaries, conf }: {
  finding: Finding;
  /** null in reduced mode: no chart, the text stays. */
  summaries: Summaries | null;
  conf: Record<string, string>;
}) {
  const evidence = Object.entries(finding.evidence);
  const visual = findingVisual(finding, summaries, conf);
  return (
    <details className="finding" open={finding.severity === "critical" || undefined}>
      <summary>
        <SeverityBadge severity={finding.severity} />
        <span className="rule-id">{finding.rule_id}</span>
        <span className="finding-title">{finding.title}</span>
        <span className="muted">Confidence: {finding.confidence ?? "unknown"}</span>
        {finding.stage_id !== null && <span className="muted">stage {finding.stage_id}</span>}
      </summary>
      <div className="finding-body">
        <p>{finding.detail}</p>
        <p className="recommendation"><strong>Recommendation:</strong> {finding.recommendation}</p>
        {visual && <div className="finding-visual"><ChartBoundary>{visual}</ChartBoundary></div>}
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
