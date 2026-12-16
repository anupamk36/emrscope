// Unsupported-run banner, the reduced-analysis doctor fix, analysis notes and rule errors.
import { refString } from "../refs";
import type { AnalysisResult } from "../types";

/** analyze() records the doctor fix for a reduced analysis as this note. */
const REDUCED_PREFIX = "deep analysis unavailable: ";

export default function ReportNotes({ result }: { result: AnalysisResult }) {
  const reducedNote = result.notes.find((n) => n.startsWith(REDUCED_PREFIX));
  const notes = result.notes.filter((n) => n !== reducedNote);
  const showReduced = !result.deep && !result.unsupported_reason;
  return (
    <>
      {result.unsupported_reason && (
        <div className="banner banner-warning" role="status">
          <strong>Unsupported run.</strong> {result.unsupported_reason}
        </div>
      )}
      {showReduced && (
        <section className="banner banner-warning" aria-label="Reduced analysis">
          <h2>Reduced analysis</h2>
          <p>
            No Spark event log was available, so only config and log rules ran and the charts
            are hidden. To enable deep analysis for future runs:
          </p>
          {reducedNote && <p className="fix">{reducedNote.slice(REDUCED_PREFIX.length)}</p>}
          <p>
            Check this run's logging setup with <code>{`emrscope doctor ${refString(result.run.ref)}`}</code>
          </p>
        </section>
      )}
      {(notes.length > 0 || result.rule_errors.length > 0) && (
        <section className="notes" aria-label="Notes">
          <ul>
            {notes.map((n, i) => <li key={`n${i}`}>Note: {n}</li>)}
            {result.rule_errors.map((e, i) => <li key={`e${i}`} className="rule-error">Rule error: {e}</li>)}
          </ul>
        </section>
      )}
    </>
  );
}
