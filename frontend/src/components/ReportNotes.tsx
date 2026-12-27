// Unsupported-run banner, the reduced-analysis doctor fix, analysis notes and rule errors.
import { refString } from "../refs";
import type { AnalysisResult } from "../types";

/** analyze() records the doctor fix for a reduced analysis as this note. */
const REDUCED_PREFIX = "deep analysis unavailable: ";

export default function ReportNotes({ result }: { result: AnalysisResult }) {
  const reducedNote = result.notes.find((n) => n.startsWith(REDUCED_PREFIX));
  const notes = result.notes.filter((n) => n !== reducedNote);
  const showReduced = !result.deep && !result.unsupported_reason;
  const { driver_streams: streams, container_logs: logs } = result.run.details;
  const names = streams && typeof streams === "object" ? Object.keys(streams) : [];
  const containers = logs && typeof logs === "object" && "files" in logs && typeof logs.files === "number"
    ? `${logs.files} files scanned${"partial" in logs && logs.partial ? " (partial)" : ""}` : "Not recorded";
  const events = result.event_log;
  const cached = notes.some(note => note.includes("complete cached Spark event log"));
  const source = cached ? "local cache" : result.run.event_log?.kind === "persistent_ui" ? "persistent UI" : "";
  return (
    <>
      <section className="card" aria-label="Data coverage">
        <h2>Data coverage</h2>
        <dl className="facts">
          <div><dt>Spark event log</dt><dd>{events
            ? `${events.event_count.toLocaleString()} events · ${events.complete ? "complete" : "incomplete"}${source ? ` · ${source}` : ""}`
            : "Unavailable"}</dd></div>
          <div><dt>Driver streams scanned</dt><dd>{names.join(", ") || "Not recorded"}</dd></div>
          <div><dt>Container logs</dt><dd>{containers}</dd></div>
        </dl>
      </section>
      {result.unsupported_reason && (
        <div className="banner banner-warning" role="status">
          <strong>Unsupported run.</strong> {result.unsupported_reason}
        </div>
      )}
      {showReduced && (
        <section className="banner banner-warning" aria-label="Spark metrics unavailable">
          <h2>Spark metrics unavailable</h2>
          <p>
            Stage and task charts need a supported Spark event log.
            Configuration and log checks can still run.
          </p>
          {typeof result.run.details.dashboard_unavailable === "string" && !result.run.details.event_log_note &&
            <p>{result.run.details.dashboard_unavailable}.</p>}
          {result.run.log_uri && (
            <p>EMR log location: <code>{result.run.log_uri}</code>. Archived driver and container
              logs are separate from Spark event logs.</p>
          )}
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
