// Route "/runs/:runKey": one execution's saved report.
import { useEffect, useState } from "react";
import { Link, useParams } from "react-router";
import { getResult } from "../api";
import ChartsSection, { hasCharts } from "../charts/ChartsSection";
import type { ResultDetail } from "../types";
import ConfigChanges from "./ConfigChanges";
import ConfigTable from "./ConfigTable";
import FindingsList from "./FindingsList";
import ReportHeader from "./ReportHeader";
import ReportNotes from "./ReportNotes";
import RootCause from "./RootCause";

type Load =
  | { status: "loading" }
  | { status: "error"; message: string }
  | { status: "ok"; detail: ResultDetail };

export default function RunReport() {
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
    <main className="page">
      <p className="breadcrumb"><Link to="/">← All runs</Link></p>
      {load.status === "loading" && <p className="empty">Loading report…</p>}
      {load.status === "error" && <div className="banner banner-critical" role="alert">{load.message}</div>}
      {load.status === "ok" && <Report detail={load.detail} />}
    </main>
  );
}

function Report({ detail }: { detail: ResultDetail }) {
  const { result, charts } = detail;
  return (
    <>
      <ReportHeader result={result} />
      <ReportNotes result={result} />
      <RootCause findings={result.findings} />
      <FindingsList findings={result.findings} />
      <ConfigChanges changes={result.config_changes ?? {}} />
      {result.deep && hasCharts(charts) && <ChartsSection charts={charts} />}
      <ConfigTable conf={result.effective_conf} />
    </>
  );
}
