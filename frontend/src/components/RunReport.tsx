// Route "/runs/:runKey": one execution's saved report.
import { useEffect, useState } from "react";
import { Link, useParams } from "react-router";
import { getResult } from "../api";
import RunTimeline from "../charts/RunTimeline";
import ChartsSection, { hasCharts } from "../charts/ChartsSection";
import ReducedCharts from "../charts/ReducedCharts";
import { type ResultDetail, summariesOf } from "../types";
import ChartBoundary from "./ChartBoundary";
import FindingsList from "./FindingsList";
import HealthTiles from "./HealthTiles";
import ReportHeader from "./ReportHeader";
import ReportNotes from "./ReportNotes";
import RootCause from "./RootCause";
import RunTabs from "./tabs/RunTabs";
import { ArchivedHistory } from "./tabs/ExperimentHistory";

type Load =
  | { status: "loading" }
  | { status: "error"; message: string }
  | { status: "ok"; detail: ResultDetail };

export default function RunReport({ connection }: { connection?: string }) {
  const { runKey = "" } = useParams();
  const [load, setLoad] = useState<Load>({ status: "loading" });

  useEffect(() => {
    let cancelled = false;
    setLoad({ status: "loading" });
    getResult(runKey)
      .then((detail) => {
        if (!cancelled) setLoad({ status: "ok", detail });
      })
      .catch((e: unknown) => {
        if (!cancelled) setLoad({ status: "error", message: e instanceof Error ? e.message : String(e) });
      });
    return () => {
      cancelled = true;
    };
  }, [runKey]);

  return (
    <main className="page report-page">
      <p className="breadcrumb"><Link to="/">← All runs</Link></p>
      {load.status === "loading" && <p role="status" className="empty skeleton">Loading report…</p>}
      {load.status === "error" && <div className="banner banner-critical" role="alert">{load.message}</div>}
      {load.status === "error" && connection &&
        <ArchivedHistory key={`${connection}:${runKey}`} runKey={runKey} connection={connection} />}
      {load.status === "ok" && <Report key={load.detail.result.run_key} detail={load.detail} connection={connection} />}
    </main>
  );
}

function Report({ detail, connection }: { detail: ResultDetail; connection?: string }) {
  const { result, charts } = detail;
  const [expanded, setExpanded] = useState(false);
  const summaries = result.deep ? summariesOf(result) : null;
  return (
    <RunTabs detail={detail} summaries={summaries} connection={connection}>
      {result.run.state === "FAILED" && <RootCause findings={result.findings} />}
      <ReportHeader result={result} />
      <ReportNotes result={result} />
      {!result.deep && <ReducedCharts details={result.run.details} />}
      {summaries && <ChartBoundary><HealthTiles health={summaries.health} findings={result.findings} /></ChartBoundary>}
      {summaries && (
        <section className="card"><ChartBoundary><RunTimeline summaries={summaries} charts={charts} /></ChartBoundary></section>
      )}
      {result.deep && hasCharts(charts) && <div className="timeline-detail">
        <button type="button" aria-expanded={expanded} onClick={() => setExpanded(!expanded)}>
          {expanded ? "Hide timeline details" : "Explore timeline and task distribution"}
        </button>
        {expanded && <ChartBoundary><ChartsSection charts={charts} /></ChartBoundary>}
      </div>}
      <FindingsList findings={result.findings} summaries={summaries} conf={result.effective_conf} />
    </RunTabs>
  );
}
