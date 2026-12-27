import { aiName, useSettings } from "../../settings";
import { type KeyboardEvent, type ReactNode, useRef, useState } from "react";
import { Badge, StateBadge } from "../Badges";
import ChartBoundary from "../ChartBoundary";
import CopilotDiagnosis from "../CopilotDiagnosis";
import ConfigChanges from "../ConfigChanges";
import ConfigTable from "../ConfigTable";
import { runSpan } from "../../charts/timeline";
import type { JobSummary, ResultDetail, Summaries } from "../../types";
import ExecutorsTab from "./ExecutorsTab";
import ExperimentPreview from "./ExperimentPreview";
import { ArchivedHistory } from "./ExperimentHistory";
import JobsTab from "./JobsTab";
import { useStageSource } from "./StageSource";
import StagesTab from "./StagesTab";

export default function RunTabs({ detail, summaries, children, connection }: {
  detail: ResultDetail; summaries: Summaries | null; children: ReactNode; connection?: string;
}) {
  const { result } = detail;
  const source = useStageSource(result);
  const experiment = result.run.ref.platform === "serverless"
    ? result.run.state === "SUCCESS" && !!result.run.ref.run_id
    : result.run.state === "COMPLETED" && result.run.ref.run_id?.startsWith("s-");
  const tabs = ["Overview", ...(summaries ? ["Jobs & Stages", "Executors"] : []), "Configuration"];
  const [job, setJob] = useState<JobSummary>();
  const [model, setModel] = useState("");
  const stages = summaries?.stages ?? [];
  const visible = job ? stages.filter(s => job.stage_ids.includes(s.stage_id) || s.job_id === job.job_id) : stages;
  const [tab, setTab] = useState("Overview");
  const [stage, setStage] = useState<number>();
  const [focus, setFocus] = useState<number>();
  const [open, setOpen] = useState(() => !window.matchMedia?.("(max-width: 900px)").matches);
  const report = useRef<HTMLElement>(null);
  const refs = useRef<Record<string, HTMLButtonElement | null>>({});
  const t0 = summaries ? runSpan(summaries).t0 : 0;
  const select = (next: string) => {
    setTab(next);
    report.current?.scrollIntoView?.({ block: "start" });
  };
  const ai = aiName(useSettings().ai_provider);
  const onKey = (e: KeyboardEvent) => {
    const step = e.key === "ArrowRight" ? 1 : e.key === "ArrowLeft" ? -1 : 0;
    if (!step) return;
    e.preventDefault();
    const next = tabs[(tabs.indexOf(tab) + step + tabs.length) % tabs.length];
    select(next);
    refs.current[next]?.focus();
  };
  return (
    <section className="run-tabs" ref={report}>
      <header className="report-bar">
      <div className="title-row">
        <div className="run-identity">
          <span className="eyebrow">{result.run.ref.platform === "serverless" ? "EMR Serverless" : "EMR on EC2"}</span>
          <h1 title={result.run.name}>{result.run.name}</h1>
        </div>
        <StateBadge state={result.run.state} />
        <Badge tone={result.deep ? "good" : "warning"}>{result.deep ? "Deep" : "Partial"}</Badge>
        <button type="button" aria-expanded={open} aria-controls="report-copilot"
          onClick={() => setOpen(!open)}>{open ? `Hide ${ai.name}` : `Show ${ai.name}`}</button>
      </div>
      <div className="tabs" role="tablist" aria-label="Run detail" onKeyDown={onKey}>
        {tabs.map((t, i) => (
          <button key={t} type="button" role="tab" id={`tab-${i}`} aria-controls={`panel-${i}`}
            aria-selected={tab === t} tabIndex={tab === t ? 0 : -1}
            className={tab === t ? "tab tab-active" : "tab"}
            ref={(el) => { refs.current[t] = el; }} onClick={() => select(t)}>{t}</button>
        ))}
      </div>
      </header>
      <div className="report-columns">
      <div className="tab-panel" role="tabpanel" id={`panel-${tabs.indexOf(tab)}`} aria-labelledby={`tab-${tabs.indexOf(tab)}`} tabIndex={0}>
        {experiment && <div hidden={tab !== "Overview"}>
          <ExperimentPreview key={connection} result={result} connection={connection} stages={stages}
            source={source} showPicker={tab === "Overview"}
            selected={focus} setFocus={setFocus} model={model} setModel={setModel} />
        </div>}
        {!experiment && tab === "Overview" && connection &&
          <ArchivedHistory key={connection} runKey={result.run_key} connection={connection} />}
        {tab === "Overview" && children}
        {tab === "Configuration" && <>
          <ConfigChanges changes={result.config_changes ?? {}} />
          <ConfigTable conf={result.effective_conf} />
        </>}
        {summaries && tab === "Jobs & Stages" && <>
          <section className="card job-picker">
            <h2>Jobs</h2>
            <p className="tab-hint muted">Select a job to filter its stages, including shared ancestors.</p>
            <ChartBoundary><JobsTab jobs={summaries.jobs} truncated={summaries.jobs_truncated} t0={t0}
              selected={job?.job_id} onSelect={next => { setJob(next); setStage(undefined); }} /></ChartBoundary>
          </section>
          {source.picker}
          <section className="card">
          <div className="card-title-row">
            <h2>{job ? `Job ${job.job_id} · ` : ""}Stages ({visible.length})</h2>
            {job && <button type="button" onClick={() => setJob(undefined)}>Show all stages</button>}
          </div>
          {job && visible.length < job.stage_count &&
            <p className="muted">Some stages were skipped or are not in the saved summary.</p>}
          {stage !== undefined && experiment && <button type="button" onClick={() => {
            setFocus(stage); select("Overview"); refs.current.Overview?.focus();
          }}>Investigate stage {stage} in Overview</button>}
          <ChartBoundary>
            <StagesTab runKey={result.run_key} stages={visible} truncated={!job && summaries.stages_truncated}
              t0={t0} links={source.pin?.links} commitSource={source.pin?.commit_source} files={source.pin?.files}
              open={stage} setOpen={setStage} />
          </ChartBoundary>
          </section>
        </>}
        {summaries && tab === "Executors" && (
          <section className="card">
            <div className="card-title-row">
              <h2>Executor activity</h2>
              <span className="muted">{summaries.executors.length.toLocaleString()} executors shown</span>
            </div>
            <ChartBoundary>
              <ExecutorsTab executors={summaries.executors} truncated={summaries.executors_truncated}
                t0={t0} />
            </ChartBoundary>
          </section>
        )}
      </div>
      <aside id="report-copilot" hidden={!open} aria-label={ai.name}>
        <CopilotDiagnosis runKey={result.run_key} analysedAt={result.analysed_at}
          pin={source.pin} stage={stage} model={model} setModel={setModel} />
      </aside>
      </div>
    </section>
  );
}
