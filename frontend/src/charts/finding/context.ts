// What a finding chart may draw from: the finding's own evidence, the saved summaries and
// the effective config. Evidence values are untyped JSON, so they are read defensively.
import type { Finding, StageSummary, Summaries } from "../../types";

export interface FindingContext {
  finding: Finding;
  summaries: Summaries;
  conf: Record<string, string>;
}

/** A finite number from the evidence, else null. */
export function num(finding: Finding, key: string): number | null {
  const v = finding.evidence[key];
  return typeof v === "number" && Number.isFinite(v) ? v : null;
}

export function stageOf(ctx: FindingContext): StageSummary | null {
  const id = ctx.finding.stage_id;
  return id === null ? null : ctx.summaries.stages.find((s) => s.stage_id === id) ?? null;
}

/** Top `n` stages by `value` (> 0), always including the finding's own stage. */
export function topStages(ctx: FindingContext, value: (s: StageSummary) => number | null,
  n = 8): StageSummary[] {
  const ranked = ctx.summaries.stages
    .filter((s) => (value(s) ?? 0) > 0)
    .sort((a, b) => (value(b) ?? 0) - (value(a) ?? 0) || a.stage_id - b.stage_id);
  const top = ranked.slice(0, n);
  const own = ctx.finding.stage_id;
  if (own !== null && !top.some((s) => s.stage_id === own)) {
    const mine = ranked.find((s) => s.stage_id === own);
    if (mine) top[top.length - 1] = mine;
  }
  return top;
}
