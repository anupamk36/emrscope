// Status badges: colour always ships with an icon and a text label, never alone.
import type { ReactNode } from "react";
import type { Severity, SeverityCounts } from "../types";

type Tone = "good" | "warning" | "critical" | "neutral";

const ICON: Record<Tone, string> = { good: "✓", warning: "!", critical: "✕", neutral: "•" };

export function Badge({ tone, children }: { tone: Tone; children: ReactNode }) {
  return (
    <span className={`badge badge-${tone}`}>
      <span className="badge-icon" aria-hidden="true">{ICON[tone]}</span>
      {children}
    </span>
  );
}

export const GOOD_STATES = new Set(["COMPLETED", "SUCCESS"]);
export const BAD_STATES = new Set(["FAILED", "TERMINATED_WITH_ERRORS"]);

export function StateBadge({ state }: { state: string }) {
  const s = state.toUpperCase();
  const tone: Tone = GOOD_STATES.has(s) ? "good" : BAD_STATES.has(s) ? "critical" : "neutral";
  return <Badge tone={tone}>{state}</Badge>;
}

const SEVERITY_TONE: Record<Severity, Tone> = {
  critical: "critical", warning: "warning", info: "neutral",
};

export function SeverityBadge({ severity }: { severity: Severity }) {
  return <Badge tone={SEVERITY_TONE[severity]}>{severity}</Badge>;
}

/** "Analysed" plus non-zero critical and warning counts. */
export function AnalysedBadge({ counts }: { counts: SeverityCounts | null }) {
  const critical = counts?.critical ?? 0;
  const warning = counts?.warning ?? 0;
  return (
    <span className="badge-group">
      <span className="analysed">Analysed</span>
      {critical > 0 && <Badge tone="critical">{critical} critical</Badge>}
      {warning > 0 && <Badge tone="warning">{warning} warning</Badge>}
      {counts && critical === 0 && warning === 0 && <Badge tone="good">no issues</Badge>}
    </span>
  );
}
