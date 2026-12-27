import { useEffect, useId, useRef, useState } from "react";
import { Link } from "react-router";
import { ApiError, experimentRequest, getBuildProgress, getExperimentPreview, resumeTrial,
  type BuildProgress, type Comparison, type ExperimentPlan, type Proposal } from "../../api";
import { fmtBytes, fmtDuration } from "../../format";
import { AnalysisRecovery, ComparisonTable, delta, History, ReviewedDiff, useHistory } from "./ExperimentHistory";
import type { AnalysisResult, StageSummary } from "../../types";
import { ModelPicker } from "../CopilotDiagnosis";
import { aiName, useSettings } from "../../settings";
import type { StagePin, useStageSource } from "./StageSource";

function Elapsed({ initial = 0 }: { initial?: number }) {
  const [seconds, setSeconds] = useState(initial);
  useEffect(() => {
    const start = Date.now() - initial * 1000;
    const timer = window.setInterval(() => setSeconds(Math.floor((Date.now() - start) / 1000)), 1000);
    return () => window.clearInterval(timer);
  }, [initial]);
  return <span role="timer">{seconds}s</span>;
}

function DiagnosisProgress({ stage }: { stage: number | "execution" | "diff" }) {
  const ai = aiName(useSettings().ai_provider);
  return <p role="status">
    <progress aria-label="Diagnosis in progress" /> {stage === "execution" ? "Analysing entire execution" :
      stage === "diff" ? "Generating coordinated diff" : `Diagnosing stage ${stage}`} · <Elapsed />
    <br />Checking execution metrics, GitHub source and {ai.name} response. This can take a few minutes.
  </p>;
}

function BuildActivity({ build, warning }: { build: BuildProgress; warning: string }) {
  const log = useRef<HTMLPreElement>(null);
  const follow = useRef(true);
  const running = build.state === "running";
  const [initial] = useState(build.elapsed_s);
  const text = build.lines.join("\n");
  useEffect(() => {
    if (log.current && follow.current) log.current.scrollTop = log.current.scrollHeight;
  }, [text]);
  return <section aria-label="Maven build activity">
    <strong>{build.builder === "local" ? "Local" : "Docker"} Maven build · {build.state}</strong>
    {" · "}{running ? <Elapsed initial={initial} /> : `${build.elapsed_s}s`}
    {running && <progress className="build-bar" aria-label="Maven build in progress" />}
    {warning && <p role="status">{warning}</p>}
    <pre className="build-log" ref={log} role="log" aria-label="Build milestones" tabIndex={0}
      onScroll={e => {
        const node = e.currentTarget;
        follow.current = node.scrollHeight - node.scrollTop - node.clientHeight < 12;
      }}>{text || "Starting build…"}</pre>
  </section>;
}

export default function ExperimentPreview({ result, connection, stages, selected, setFocus, model, setModel, source, showPicker }: {
  result: AnalysisResult; connection?: string;
  source: ReturnType<typeof useStageSource>; showPicker: boolean;
  stages: StageSummary[]; selected?: number; setFocus: (stage?: number) => void; model: string; setModel: (v: string) => void;
}) {
  const [plan, setPlan] = useState<ExperimentPlan>();
  const ai = aiName(useSettings().ai_provider);
  const serverless = result.run.ref.platform === "serverless";
  const [pending, setBusy] = useState(false);
  const [build, setBuild] = useState<BuildProgress>();
  const [buildWarning, setBuildWarning] = useState("");
  const building = build?.state === "running";
  const busy = pending || building;
  const [error, setError] = useState("");
  const [rate, setRate] = useState("");
  const [timeout, setTimeoutMinutes] = useState("");
  const [proposal, setProposal] = useState<Proposal>();
  const [checksum, setChecksum] = useState("");
  const [comparison, setComparison] = useState<Comparison>();
  const [url, setUrl] = useState("");
  const [baseline, setBaseline] = useState("");
  const [candidate, setCandidate] = useState("");
  const [approved, setApproved] = useState(false);
  const [directSubmit, setDirectSubmit] = useState(false);
  const [sharing, setSharing] = useState<{ stage?: number; pin?: StagePin }>();
  const [ranking, setRanking] = useState<{ result: Proposal; inputs: string }>();
  const [choices, setChoices] = useState<number[]>([]);
  const picker = useRef<HTMLDetailsElement>(null);
  const { pin } = source;
  const savedRegion = result.run.details?.region;
  const settings = useSettings();
  const [chosenRegion, setRegion] = useState<string>();
  const originalRegion = typeof savedRegion === "string" ? savedRegion : undefined;
  const region = chosenRegion ?? originalRegion ?? settings.regions[0] ?? "us-east-1";
  const regionOptions = [...new Set([region, ...settings.regions])];
  const [builder, setBuilder] = useState<BuildProgress["builder"]>("local");
  const [controlled, setControlled] = useState(false);
  const [production, setProduction] = useState("");
  const [inputsVerified, setInputsVerified] = useState(false);
  const [outputsVerified, setOutputsVerified] = useState(false);
  const [diagnosing, setDiagnosing] = useState<number | "execution" | "diff">();
  const [uncertain, setUncertain] = useState(false);
  const history = useHistory(result.run_key, connection, busy);
  const [notes, setNotes] = useState("");
  const [outcome, setOutcome] = useState("inconclusive");
  const [notice, setNotice] = useState("");
  const [feedback, setFeedback] = useState<{ pin: StagePin; stage?: number; ids: string[] }>();
  const panel = useRef<HTMLElement>(null);
  const prefix = useId();
  const prior = uncertain ? proposal?.id : history.records.find(t => t.submitted || !t.monitor_only)?.id;
  const findings = new Map<number, string[]>();
  for (const f of result.findings) {
    if (f.stage_id != null) findings.set(f.stage_id, [...findings.get(f.stage_id) ?? [], f.rule_id]);
  }
  const priority = (s: StageSummary) => {
    if (!s.app_frames?.some(f => /\.(scala|java)$/.test(f.file)) && !/\.(scala|java):\d+/.test(s.name ?? "")) return 0;
    if (findings.get(s.stage_id)?.includes("S004") && s.shuffle_write_bytes > 0 && !s.shuffle_read_bytes) return 3;
    return findings.has(s.stage_id) ? 2 : 1;
  };
  const ranked = [...stages].sort((a, b) => priority(b) - priority(a) || (b.duration_ms ?? 0) - (a.duration_ms ?? 0));
  const recommended = ranked[0];
  const stage = selected;
  const execution = stage === undefined;
  const consent = !!sharing && sharing.stage === stage && sharing.pin === pin;
  const eligible = history.records.filter(t => pin?.commit_source === "branch" && t.repo === pin.repo &&
    t.build_sha === pin.sha && ["build_failed", "failed", "completed", "validated", "published"].includes(t.status))
    .sort((a, b) => Number(b.stage_id === stage) - Number(a.stage_id === stage));
  const selectedIds = eligible.filter(t => feedback && feedback.stage === stage && feedback.pin === pin &&
    feedback.ids.includes(t.id)).map(t => t.id);
  const inputs = JSON.stringify([pin?.repo, pin?.sha, pin?.name, model, selectedIds, result.analysed_at]);
  const analysis = execution && consent && ranking?.inputs === inputs ? ranking.result : undefined;
  const manual = comparison?.status === "completed";
  const rejected = outcome === "rejected" || proposal?.review?.outcome === "rejected";
  const canDraft = (manual || comparison?.status === "validated") &&
    (!proposal?.monitor_only || !!(proposal.diff && proposal.paths?.length && proposal.branch && checksum));
  const canPublish = canDraft && !rejected;
  const complete = manual || comparison?.status === "validated";
  const reviewable = (comparison && comparison.status !== "running") || build?.state === "failed";
  const configure = checksum && !comparison && !uncertain && !proposal?.monitor_only;
  const phase = url ? "draft" : complete ? "compare" : comparison || uncertain || configure ? "replay" :
    proposal?.diff ? "build" : "diagnose";
  const steps = [
    ["diagnose", "Diagnose", true],
    ["build", "Review & build", !!proposal?.diff],
    ["replay", "Replay", !!(configure || plan || uncertain || comparison)],
    ["compare", "Compare", complete],
    ["review", "Review", reviewable],
    ["draft", "Draft PR", !!url || canDraft],
  ] as const;
  function navigate(id: string) {
    const target = document.getElementById(id);
    if (!target) return;
    const details = target.closest("details");
    if (details) details.open = true;
    target.focus({ preventScroll: true });
    target.scrollIntoView?.({ block: "start" });
  }
  const invalid = !!(plan?.blockers?.length || plan?.warnings.length || plan?.mode === "blocked");

  function reset() {
    setProposal(undefined);
    setBuild(undefined);
    setSharing(undefined);
    setRanking(undefined);
    setChoices([]);
    setFeedback(undefined);
    setChecksum("");
    setComparison(undefined);
    setBaseline("");
    setCandidate("");
    setInputsVerified(false);
    setOutputsVerified(false);
    setControlled(false);
    setApproved(false);
    setDirectSubmit(false);
    setProduction("");
    setPlan(undefined);
    setNotes("");
    setOutcome("inconclusive");
    setNotice("");
    setUrl("");
    setUncertain(false);
    setError("");
  }

  async function act(action: "resume" | "propose" | "build" | "prepare" | "launch" | "status" | "publish" |
    "refresh" | "review" | "assess", trialId = prior) {
    if (!connection || busy) return;
    if (action === "propose") {
      if (pin?.commit_source !== "branch") {
        if (picker.current) picker.current.open = true;
        setError("Select the GitHub repository and source branch first. Nothing was sent.");
        return;
      }
      if (!consent || source.busy) {
        setError("Check the box above to share metrics and redacted source with " + ai.name + ". Nothing was sent.");
        return;
      }
      setDiagnosing(analysis ? "diff" : stage ?? "execution");
    }
    setBusy(true);
    setError("");
    if (action !== "status") setNotice("");
    try {
      const request = <A extends Exclude<typeof action, "resume">>(step: A, fields: Record<string, unknown> = {}) =>
        experimentRequest(result.run_key, connection, step, proposal, fields);
      if (action === "resume" && trialId) {
        const restored = await resumeTrial(result.run_key, connection, trialId);
        reset();
        setProposal(restored);
        setBuild(restored.build_progress);
        setFocus(restored.scope === "execution" ? undefined : restored.stage_id);
        setBaseline(String(restored.review?.baseline_cost ?? ""));
        setCandidate(String(restored.review?.candidate_cost ?? ""));
        setInputsVerified(!!restored.review?.inputs_verified);
        setOutputsVerified(!!restored.review?.outputs_verified);
        setNotes(restored.review?.notes ?? "");
        setOutcome(restored.review?.outcome ?? "inconclusive");
        if (restored.region) setRegion(restored.region);
        setPlan(undefined);
        setChecksum(restored.checksum ?? "");
        setComparison(restored.comparison);
        setUrl(restored.url ?? "");
        setUncertain(!!restored.submitted && !restored.comparison);
        panel.current?.scrollIntoView?.({ block: "start" });
        const saved = restored.comparison;
        if (restored.submitted && restored.checksum && !saved?.cost_estimate &&
            (saved?.status === "completed" || saved?.status === "validated")) {
          setComparison(await experimentRequest(result.run_key, connection, "status", restored, {}));
        }
      } else if (action === "propose") {
        const next = await request("propose", { scope: execution ? "execution" : "stage", stage_id: stage,
          ...(analysis ? { analysis_id: analysis.analysis_id, selected: choices } : {}), analysed_at: result.analysed_at,
          source: pin && { repo: pin.repo, name: pin.name, sha: pin.sha, commit_source: pin.commit_source },
          model: model || undefined, evidence_ids: selectedIds });
        if (next.analysis_id) {
          setRanking({ result: next, inputs });
          setChoices([]);
          return;
        }
        if (analysis && !next.diff) {
          setError(next.diagnosis);
          return;
        }
        reset();
        setProposal(next);
      } else if (action === "build") {
        setBuildWarning("");
        setBuild({ state: "running", builder, lines: [], elapsed_s: 0 });
        const reply = await request("build", { builder, region });
        setBuild(reply.progress);
        setChecksum(reply.checksum);
      } else if (action === "prepare") {
        setApproved(false);
        setDirectSubmit(false);
        setProduction("");
        setPlan(undefined);
        setPlan(await request("prepare", { minutes: Number(timeout), controlled }));
      } else if (action === "launch") {
        setApproved(false);
        setComparison(await request("launch", { minutes: Number(timeout), approval: plan?.approval,
          direct_submit: plan?.omitted_runner_fields?.length ? directSubmit : undefined,
          controlled, safe_replay: approved, production: plan?.production ? production : undefined }));
      } else if (action === "status" || action === "refresh") {
        setComparison(await request(action));
      } else if (action === "review" || action === "publish") {
        const fields = { baseline_cost: baseline ? Number(baseline) : null,
          candidate_cost: candidate ? Number(candidate) : null, notes, outcome,
          inputs_verified: inputsVerified, outputs_verified: outputsVerified };
        if (action === "publish") {
          setUrl((await request("publish", fields)).url);
          return;
        }
        const review = await request("review", fields);
        if (proposal) setProposal({ ...proposal, review });
        setNotice("Review saved locally.");
      } else if (action === "assess") {
        const assessment = await request("assess", { model: model || undefined });
        if (proposal) setProposal({ ...proposal, assessment });
      }
    } catch (e) {
      if (action === "build" && proposal?.id) {
        setBuild(current => current && { ...current, state: "failed" });
        try {
          const latest = await getBuildProgress(result.run_key, connection, proposal.id);
          if (latest.progress) setBuild(latest.progress);
          if (latest.checksum) setChecksum(latest.checksum);
        } catch {
          setBuildWarning("Could not refresh the build log. Resume the experiment to check its status.");
        }
      }
      if (action === "propose" && e instanceof ApiError && e.status === 404 && picker.current) {
        picker.current.open = true;
        setSharing(undefined);
      }
      if (action === "launch") {
        if (e instanceof ApiError && e.status === 409) setPlan(undefined);
        else setUncertain(true);
      }
      if (action === "propose" && e instanceof Error && e.name === "TimeoutError") {
        setError("No diagnosis received after 3 minutes. The dashboard stopped waiting. No build or replay was started.");
      } else {
        setError(e instanceof Error ? e.message : "Experiment action failed.");
      }
    } finally {
      setDiagnosing(undefined);
      setBusy(false);
    }
  }

  useEffect(() => {
    const id = proposal?.id;
    if (!building || !connection || !id) return;
    let stopped = false;
    let timer: number;
    const poll = async () => {
      try {
        const { progress, checksum } = await getBuildProgress(result.run_key, connection, id);
        if (stopped) return;
        setBuildWarning("");
        if (progress && (progress.state === "running" || !pending)) {
          setBuild(progress);
          if (checksum) setChecksum(checksum);
        }
      } catch {
        if (!stopped) setBuildWarning("Live build updates unavailable. Retrying…");
      }
      if (!stopped) timer = window.setTimeout(poll, 1000);
    };
    timer = window.setTimeout(poll, 500);
    return () => { stopped = true; window.clearTimeout(timer); };
  }, [building, pending, connection, proposal?.id, result.run_key]);

  useEffect(() => {
    if (busy || error || !connection || (comparison?.status !== "running" &&
        !comparison?.analysis?.includes("pending"))) return;
    const timer = window.setTimeout(() => void act("status"), 15000);
    return () => window.clearTimeout(timer);
  }, [busy, error, connection, comparison]);

  async function load() {
    if (!connection || busy) return;
    setBusy(true);
    setError("");
    setPlan(undefined);
    try {
      setPlan(await getExperimentPreview(result.run_key, result.analysed_at, connection, region));
    } catch (e) {
      setError(e instanceof Error ? e.message : "Could not load the experiment preview.");
    } finally {
      setBusy(false);
    }
  }

  const diagnosisForm = !connection ? <p>Connect to the original AWS account above to see experiment history and retry Spark analysis.</p> :
       !stages.length ? <p>Re-analyse with Spark event logs to generate a proposal.</p> : <>
        <div className="filter-row">
          <label className="field">Optimisation scope
            <select value={execution ? "execution" : "stage"} disabled={busy} onChange={e => {
              setFocus(e.target.value === "stage" ? recommended.stage_id : undefined);
              setSharing(undefined); setFeedback(undefined); setRanking(undefined); setError("");
            }}>
              <option value="execution">Entire execution (recommended)</option>
              <option value="stage">Specific stage</option>
            </select>
          </label>
          {!execution && <label className="field">Stage to investigate
            <select value={stage} disabled={busy} onChange={e => setFocus(Number(e.target.value))}>
              {ranked.map(s => <option key={s.stage_id} value={s.stage_id}>
                Stage {s.stage_id} · {fmtDuration(s.duration_ms)} · {fmtBytes(s.shuffle_read_bytes)} read · {fmtBytes(s.shuffle_write_bytes)} written
                {findings.has(s.stage_id) ? ` · ${findings.get(s.stage_id)?.join(", ")}` : ""}
                {s === recommended ? " · suggested" : ""}</option>)}
            </select>
          </label>}
          <ModelPicker model={model} setModel={setModel} busy={busy} />
        </div>
          <details className="exp-source" ref={picker} open={pin?.commit_source !== "branch"}>
            <summary>GitHub source and PR target · {pin?.commit_source === "branch" ? `${pin.repo} / ${pin.name} @ ${pin.sha.slice(0, 10)}` : "Choose a branch"}</summary>
            {showPicker && <fieldset disabled={busy}>{source.picker}</fieldset>}
          </details>
          <p className="exp-consent"><label><input type="checkbox" checked={consent} disabled={busy || source.busy || pin?.commit_source !== "branch"} onChange={e => {
            setSharing(e.target.checked ? { stage, pin } : undefined);
            setError("");
          }} />
            Send execution metrics and {execution
              ? "redacted Scala/Java excerpts across the repository (up to 96 KiB) for ranking and the selected diff"
              : `redacted methods for stage ${stage}, including related helpers (up to 48 KiB)`},
            from {pin?.commit_source === "branch" ? `${pin.repo} / ${pin.name} @ ${pin.sha.slice(0, 10)}` :
              "the selected branch"} to {ai.destination}.</label></p>
          {!!eligible.length && pin && <fieldset disabled={busy}>
            <legend>Optional: share up to four previous experiments with {ai.name}</legend>
            <p>Selected trials send a diff excerpt, rationale, metrics, checks and costs, not notes.
              New changes start from the pinned commit, not a prior patch.</p>
            {eligible.map(t => <div key={t.id}><label>
              <input type="checkbox" checked={selectedIds.includes(t.id)}
                disabled={selectedIds.length >= 4 && !selectedIds.includes(t.id)}
                onChange={e => setFeedback({ pin, stage, ids: e.target.checked
                  ? [...selectedIds, t.id] : selectedIds.filter(id => id !== t.id) })} />
              {t.id.slice(0, 8)} · {t.scope === "execution" ? "Entire execution" : `Stage ${t.stage_id}`} · {t.status} · {delta(t.comparison?.baseline_s, t.comparison?.candidate_s)}
            </label></div>)}
          </fieldset>}
          {analysis && <fieldset disabled={busy}>
            <legend>Ranked recommendations</legend>
            <p>{analysis.diagnosis}</p>
            {analysis.ranking_warning && <p className="banner banner-warning" role="status">{analysis.ranking_warning}</p>}
            {analysis.coverage && <p className="muted">
              {analysis.coverage.linked_stages} of {analysis.coverage.stages} stages linked to source
              {analysis.coverage.stages_truncated && " (truncated summary)"} · {analysis.coverage.indexed_files} files indexed,
              {" "}{analysis.coverage.shared_files} shared in excerpts ({fmtBytes(analysis.coverage.shared_bytes)}),
              {" "}{analysis.coverage.omitted_files} skipped.
            </p>}
            <p>Choose one or more changes. Predicted effects are not measured savings.</p>
            {analysis.recommendations?.map((item, i) => <section className="card" key={i}>
              <label><input type="checkbox" checked={choices.includes(i)} onChange={e =>
                setChoices(e.target.checked ? [...choices, i] : choices.filter(n => n !== i))} />
                <strong>{i + 1}. {item.title}</strong> · {item.confidence} confidence</label>
              <p>Stages {item.stage_ids.join(", ")} · <code>{item.paths.join(", ")}</code></p>
              <p>{item.evidence}</p>
              <p><strong>Expected impact:</strong> {item.impact}</p>
              <p><strong>Risk:</strong> {item.risk}</p>
            </section>)}
            <button type="button" onClick={() => { setRanking(undefined); setError(""); }}>Discard ranking</button>
          </fieldset>}
          <button type="button" className="primary" disabled={busy || source.busy || (!!analysis && !choices.length)} onClick={() => act("propose")}>
            {analysis ? `Generate reviewed diff (${choices.length} selected)` :
              execution ? "Analyse execution and identify optimisations" :
              diagnosing !== undefined ? `Diagnosing stage ${diagnosing}…` :
              selectedIds.length ? "Propose a fix using selected results" : "Diagnose and propose a fix"}</button>
      </>;

  const hours = plan?.cluster.hours;
  const hourly = rate ? Number(rate) : plan?.cluster.hourly_usd;
  const diagnosis = <div id={`${prefix}-diagnose`} tabIndex={-1}>
      {!proposal && diagnosisForm}
      {proposal && <>
        {proposal.monitor_only && <p>Recovered local record. Build and launch require a fresh proposal.
          {canDraft ? " Publishing rechecks the saved diff against the pinned commit." :
            !url && !proposal.diff && " The original diff is unavailable for publication."}</p>}
        {proposal.diff && !proposal.monitor_only && !checksum && !building && <p role="status"><strong>Next: review the diff and approve the Maven build.</strong></p>}
        <h3>{proposal.scope === "execution" ? "Entire execution" : proposal.stage_id != null ? `Stage ${proposal.stage_id}` : "Replay"}
          {(proposal.branch || proposal.tag) && ` · ${proposal.branch ?? proposal.tag}`}</h3>
        {proposal.diff && proposal.recommendations?.map((r, i) =>
          <p key={i}><strong>{r.title}</strong> · Stages {r.stage_ids.join(", ")} · {r.impact}</p>)}
        {proposal.branch && <p className="banner banner-warning">Branch commit <code>{proposal.build_sha}</code> is not
          verified against the deployed JAR. Confirm the build record before replay.</p>}
        <p>{proposal.diagnosis}</p>
        <small>{proposal.usage.map(u => `${u.model} · ${u.input_tokens ?? "?"} in / ${u.output_tokens ?? "?"} out`).join(", ")}</small>
        {!proposal.diff && !proposal.monitor_only && <>
          <p role="status"><strong>Diagnosis complete. No code change to build.</strong> Check the source
            branch or select another stage with a Scala or Java call site.</p>
          {diagnosisForm}
        </>}
        {proposal.diff && <div id={`${prefix}-build`} tabIndex={-1}>
          {proposal.local_experiment && <h3>EMRScope experiment · not proposed by {ai.name}</h3>}
          <p>{proposal.rationale}</p><p><strong>Risk:</strong> {proposal.risk}</p>
          <p>Build: {proposal.branch ?? proposal.tag} @ <code>{proposal.build_sha?.slice(0, 10)}</code> ·
            PR target: {proposal.repo} / {proposal.branch} @ <code>{proposal.base?.slice(0, 10)}</code></p>
          <ReviewedDiff diff={proposal.diff} />
          {!proposal.monitor_only && !checksum && !building && <div className="filter-row">
            <label className="field">Maven build
              <select value={builder} disabled={busy} onChange={e => setBuilder(e.target.value === "docker" ? "docker" : "local")}>
                <option value="local">Local · mvn clean verify</option>
                <option value="docker">Offline Docker · preconfigured image</option>
              </select>
            </label>
            {builder === "local" && <p>Only approve trusted sources. Maven plugins and tests run as your user
              in a temporary checkout with local file and network access.</p>}
            <button type="button" className="primary" disabled={busy} onClick={() => act("build")}>
              Approve diff and run {builder === "local" ? "local" : "isolated"} Maven build</button>
            <button type="button" disabled={busy} onClick={reset}>Change diagnosis settings</button>
          </div>}
          {build && !comparison && <BuildActivity key={build.state} build={build} warning={buildWarning} />}
        </div>}
      </>}
  </div>;
  return <><section className="card exp-panel" aria-label="Spark experiment" ref={panel}>
      <div className="card-title-row">
        <div>
          <span className="eyebrow">Spark experiment{proposal?.id && ` · ${proposal.id.slice(0, 8)}`}</span>
          <h2>{complete ? "Experiment results" : "Optimise this execution"}</h2>
        </div>
        {!!history.records.length && <button type="button" onClick={() => navigate("experiment-history")}>
          View history ({history.records.length})</button>}
        {connection && !checksum && !comparison && <label className="field">Original {serverless ? "job" : "step"} region
          <select disabled={busy || !!savedRegion} value={region} onChange={e => { setRegion(e.target.value); setPlan(undefined); }}>
            {regionOptions.map(r => <option key={r}>{r}</option>)}
          </select>
        </label>}
        {connection && !proposal && !plan?.approval &&
          <button type="button" disabled={busy} onClick={load}>{plan ? "Refresh preview" : "Preview experiment"}</button>}
        {proposal?.id && <button disabled={busy} onClick={reset}>Close experiment</button>}
      </div>
      <nav aria-label="Experiment progress">
        <ol className="exp-steps">
          {steps.map(([step, label, available], i) => {
            const id = `${prefix}-${step}`;
            return <li key={step}>
              <button type="button" disabled={!available} aria-controls={available ? id : undefined}
                aria-current={phase === step ? "step" : undefined} onClick={() => navigate(id)}>
                <span aria-hidden="true">{i + 1}</span>{label}
              </button>
            </li>;
          })}
        </ol>
      </nav>
      {serverless && !proposal && <p>EMR Serverless · Spark batch JAR jobs only. Preview the original job to check eligibility.</p>}
      {connection && prior && (!proposal || uncertain) && <button type="button" disabled={busy} onClick={() => act("resume")}>
        Resume previous experiment</button>}
      {diagnosing !== undefined ? <DiagnosisProgress stage={diagnosing} /> :
        busy && !building && <p role="status">Working… Keep this report open.</p>}
      {error && <p className="banner banner-critical" role="alert">{error}</p>}
      {!comparison && diagnosis}
      {uncertain && <p id={`${prefix}-replay`} tabIndex={-1} role="alert">Submission not confirmed. Check EMR for emrscope-{proposal?.id} before starting another experiment.</p>}
      {(configure || plan) && !comparison && !uncertain && <div id={`${prefix}-replay`} tabIndex={-1} className="exp-replay">
      {configure && <>
        <p>Maven verified · JAR SHA-256 <code>{checksum}</code></p>
        <p>Default: one candidate replay against this execution, with manual input and output checks.</p>
        {!serverless && settings.fixture_regions.includes(region) &&
          <label><input type="checkbox" checked={controlled} disabled={busy} onChange={e => {
            setControlled(e.target.checked); setPlan(undefined); setApproved(false);
          }} /> Use paired runs with pre-staged functional fixtures instead</label>}
        {controlled && <details open>
          <summary>Required isolation settings</summary>
          <p>Stage identical inputs in your functional-test bucket under
            {" "}<code>func-test/emrscope-&lt;id&gt;-baseline/</code> and <code>func-test/emrscope-&lt;id&gt;-candidate/</code>.
            Use a fresh ID. Verify this version uses those prefixes for all reads, writes and preprocessing,
            including the logical bucket names. Supply the original build checksum from the release record.
            Save the following with your actual paths and all datasets in
            {" "}<code>~/.emrscope/replays/{result.run_key}.json</code>.</p>
          <pre>{JSON.stringify({ snapshot: "frozen-snapshot-id", environment: plan?.submission.environment ?? "your-environment-name",
            baseline_sha256: "replace-with-release-sha256",
            root: "s3://your-test-bucket/func-test/emrscope-example", datasets: { "bucket/output/path": "parquet" },
            isolated: true }, null, 2)}</pre>
        </details>}
        <div className="filter-row">
          <label className="field">Experiment deadline (1–55 min)
            <input type="number" min="1" max="55" value={timeout} disabled={busy} onChange={e => {
              setTimeoutMinutes(e.target.value); setPlan(undefined); setApproved(false);
            }} />
          </label>
          <button disabled={busy || !Number.isInteger(+timeout) || +timeout < 1 || +timeout > 55}
            onClick={() => act("prepare")}>Check launch configuration</button>
        </div>
      </>}
    {plan && <>
      <section>
        <h2>Original submission · {plan.submission.environment}</h2>
        <p>{serverless && "Application / job: "}{plan.cluster.id} / {plan.cluster.step} · {plan.cluster.release ?? "Release unknown"} · {plan.cluster.region}</p>
        {serverless ? <>
          <p><strong>{plan.cluster.state} · Reuse the original Serverless application</strong>
            {plan.cluster.architecture && ` · ${plan.cluster.architecture}`}</p>
          <p>Execution role: <code>{plan.cluster.execution_role}</code></p>
          <p>One batch job with the original arguments, Spark parameters and job overrides.
            A stopped application may auto-start. Application defaults may have changed.</p>
        </> : plan.mode && <p><strong>{plan.cluster.state} · {plan.mode === "replace" ?
          "Create a replacement cluster" : plan.mode === "reuse" ?
            "Reuse the original idle cluster" : "Replay blocked"}</strong></p>}
        {plan.mode === "replace" && plan.replacement && <p>Subnet {plan.replacement.subnet} ·
          {" "}{plan.replacement.bootstrap_count} bootstrap actions · Managed scaling {plan.replacement.managed_scaling ? "on" : "off"}
          {" "}· {plan.replacement.service_role} / {plan.replacement.instance_profile}</p>}
        {plan.cluster.capacity.map((g, index) => <p key={index}>{g.role} · {g.types} · {g.target}</p>)}
        <details><summary>Submission parameters and JAR metadata</summary>
        <table className="kv" aria-label="Selected submission parameters"><tbody>
          {Object.entries({ "Main class": plan.submission.main_class, "Shared JAR": plan.submission.jar,
            ...plan.current_object, ...plan.submission.parameters, ...plan.submission.spark_overrides,
          }).map(([key, value]) => <tr key={key}><th scope="row">{key}</th><td className="mono">{value}</td></tr>)}
        </tbody></table></details>
        <p className="muted">Selected settings only. Current object metadata does not prove which build ran.
          {!serverless && " Capacity targets may have changed during scaling."}</p>
        {plan.submission.hidden_arguments && <p role="alert">Some application arguments are not displayed.
          Review the original submission in EMR. All original arguments will be reused.</p>}
        {!!plan.omitted_runner_fields?.length && <p className="banner banner-warning">
          EMRScope will run the Spark arguments in a new <code>command-runner.jar</code> step.
          It won’t copy the original {plan.omitted_runner_fields.join(", ")}. Confirm the job does not rely
          on those settings before launching.</p>}
        {invalid && <div className="banner banner-critical" role="alert">
          <strong>Launch blocked</strong>
          {[...plan.warnings, ...plan.blockers ?? []].map(reason => <p key={reason}>{reason}</p>)}
          Resolve the issue and check the launch configuration again.
        </div>}
      </section>
      <details open={!!plan.approval}>
        <summary>Proposed artifact paths</summary>
        {plan.snapshot && <p>Snapshot: {plan.snapshot} · Datasets: {plan.datasets?.join(", ")}</p>}
        {plan.inventory && <p>Matching input inventory: <code>{plan.inventory}</code><br />
          Required baseline SHA-256: <code>{plan.baseline_sha256}</code></p>}
        <p>Back up the current JAR and upload the candidate without changing the shared JAR.
          {plan.controlled ? " Run both variants and compare configured outputs." :
            ` Run only the candidate against the historical baseline (${plan.baseline_s == null ? "unknown" : `${plan.baseline_s}s`}).`}</p>
        <table className="kv" aria-label="Proposed paths"><tbody>
          {plan.runs.map(run => <tr key={run.variant}><th scope="row">{run.variant}</th>
            <td className="mono">{run.jar}<br />{run.output}</td></tr>)}
        </tbody></table>
        {!plan.controlled && <p className="banner banner-warning">The candidate uses a separate JAR, not separate outputs. Original arguments
          can overwrite outputs or trigger downstream actions. Preserve baseline results before launching.</p>}
        <p>Compare schema and records (including duplicates and nulls, ignoring order), execution time
          and verified compute cost.</p>
      </details>
      {!serverless && <section>
        <h2>Replay compute estimate</h2>
        <div className="filter-row">
          <label className="field">EC2 + EMR per cluster (USD/hour)
            <input type="number" min="0" step="any" placeholder={plan.cluster.hourly_usd?.toString()}
              value={rate} onChange={e => setRate(e.target.value)} />
          </label>
          {!checksum && <label className="field">Proposed timeout (minutes)
            <input type="number" min="1" max="55" step="1" value={timeout} onChange={e => setTimeoutMinutes(e.target.value)} />
          </label>}
        </div>
        <p>{hours ? `Original cluster lifetime: ${fmtDuration(hours * 3600000)}.` : "Original cluster lifetime unavailable."}
          {hourly && hourly > 0 && +timeout > 0 && +timeout <= 55 && Number.isInteger(+timeout)
            ? ` One cluster for ${timeout} min: $${(hourly * +timeout / 60).toFixed(2)}.` : null}</p>
        <small>{rate ? "Using your hourly rate." : plan.cluster.rate_note}
          This estimate does not enforce a timeout or spending limit.</small>
      </section>}
      {plan.approval && <fieldset disabled={busy || invalid}>
        <legend>{invalid ? "Launch blocked" : "Approve launch"}</legend>
        {serverless ? <p>Serverless timeout: {Math.min(+timeout, plan.cluster.original_timeout || +timeout)} min.
          Keep the dashboard running to cancel only this job at the {timeout} min deadline, including queue time.</p>
          : <p>Deadline: {timeout} min across all steps. Keep the dashboard server running and AWS access valid for cleanup.
            Only a replacement cluster auto-terminates. The original cluster is never terminated by EMRScope.</p>}
        {!!plan.omitted_runner_fields?.length && <p><label>
          <input type="checkbox" checked={directSubmit} onChange={e => setDirectSubmit(e.target.checked)} />
          I approve direct Spark submission without the original runner settings.
        </label></p>}
        <p><label><input type="checkbox" checked={approved} onChange={e => setApproved(e.target.checked)} />
          I verified the selected source, original arguments, write destinations and {serverless ? "application" : "cluster"} setup.
          This exact replay is safe, including any downstream effects.
          I approve these S3 writes and AWS costs.</label></p>
        {plan.production && <label className="field">Production replay: type {plan.submission.environment} to confirm
          <input autoComplete="off" value={production} onChange={e => setProduction(e.target.value)} />
        </label>}
        <button className="primary" disabled={invalid || !approved || (!!plan.omitted_runner_fields?.length && !directSubmit) ||
          (plan.production && production !== plan.submission.environment)} onClick={() => act("launch")}>
          {serverless ? "Run candidate on Serverless application" :
            plan.mode === "replace" ? "Create replacement cluster and run experiment" :
            plan.mode === "reuse" ? "Run on original cluster" : "Run experiment"}</button>
      </fieldset>}
    </>}
    </div>}
    {comparison && <>
      {complete && <div id={`${prefix}-compare`} tabIndex={-1}>
        <ComparisonTable key={proposal?.id} comparison={comparison} serverless={serverless}
          baseline={baseline ? +baseline : null} candidate={candidate ? +candidate : null}
          inputsVerified={inputsVerified} outputsVerified={outputsVerified} url={url} draftId={`${prefix}-draft`} />
      </div>}
      <div id={`${prefix}-replay`} tabIndex={-1} className="exp-receipt">
        <div className="card-title-row">
          <strong>{comparison.cluster_id}{comparison.job_id && ` / ${comparison.job_id}`} · {comparison.status}</strong>
          <button disabled={busy} onClick={() => act("status")}>Refresh experiment results</button>
        </div>
        {comparison.states?.length ? <p>{comparison.states.map((s, i, states) =>
          `${states.length === 1 ? "Candidate" : ["Baseline", "Candidate", "Validation"][i]}: ${s}`).join(" · ")}</p> : null}
        {comparison.analysis?.map((state, i) => <p key={i}>
          {i ? "Candidate" : "Baseline"} metrics: {state}
          {comparison.analysis_notes?.[i] && <> · {comparison.analysis_notes[i]}</>}
          {comparison.run_keys?.[i] && (state === "ready" || state === "partial") &&
            <> · <Link to={`/runs/${comparison.run_keys[i]}`}>Open report</Link></>}
        </p>)}
        <AnalysisRecovery comparison={comparison} runKey={result.run_key} busy={busy} onRetry={() => act("refresh")} />
      </div>
      <details><summary>Diagnosis{proposal?.diff && " and reviewed diff"}</summary>{diagnosis}</details>
    </>}
    {url && !complete && <a id={`${prefix}-draft`} href={url} target="_blank" rel="noreferrer">Open draft PR</a>}
    {reviewable && <>
      <fieldset id={`${prefix}-review`} tabIndex={-1} className="exp-review" disabled={busy}>
        <legend>Local review</legend>
        {complete && <>
          {manual && <div className="exp-checks">
            <label><input type="checkbox" checked={inputsVerified} onChange={e => setInputsVerified(e.target.checked)} />
              I verified comparable inputs and reference data.</label>
            <label><input type="checkbox" checked={outputsVerified} onChange={e => setOutputsVerified(e.target.checked)} />
              I verified equivalent schemas and records, including duplicates and nulls, ignoring row order.</label>
          </div>}
          <div className="exp-costs">
          <label className="field">Baseline compute (USD, optional override)<input type="number" min="0" step="any"
            placeholder={comparison?.cost_estimate?.baseline?.toString()} value={baseline} onChange={e => setBaseline(e.target.value)} /></label>
          <label className="field">Candidate compute (USD, optional override)<input type="number" min="0" step="any"
            placeholder={comparison?.cost_estimate?.candidate?.toString()} value={candidate} onChange={e => setCandidate(e.target.value)} /></label>
          </div>
          <small className="muted">Leave blank to use the estimate if available. Manual amounts override each side separately.</small>
        </>}
        <label className="field">Reviewer decision
          <select value={outcome} onChange={e => setOutcome(e.target.value)}>
            <option value="inconclusive">Inconclusive</option>
            <option value="rejected">Reject change</option>
            <option value="refine">Refine change</option>
            <option value="retain">Keep for review</option>
          </select>
        </label>
        <label className="field">Private reviewer notes
          <textarea rows={3} value={notes} maxLength={2000} onChange={e => setNotes(e.target.value)} />
        </label>
        <div className="exp-actions">
          <button onClick={() => act("review")}>Save review</button>
          {notice && <span role="status">{notice}</span>}
        </div>
      </fieldset>
      {!url && canDraft && <div id={`${prefix}-draft`} tabIndex={-1} className="exp-draft">
          <h3>Draft pull request</h3>
          <p>Runtime, cost and verification checks are advisory. The draft will report the results
            {manual && (!inputsVerified || !outputsVerified) ? " and mark unchecked items as not verified" : ""}.</p>
          <button className="primary" disabled={busy || !canPublish} onClick={() => act("publish")}>Approve reviewed diff and create draft PR to {proposal?.repo} / {proposal?.branch}</button>
          {rejected && <p className="muted">Change the rejection decision and save the review before publishing.</p>}
        </div>}
      {comparison && <details>
        <summary>Assess this experiment with {ai.name}</summary>
        <p>Shares the saved checks, costs, decision, measured results, rationale and diff excerpt. Private notes stay local.</p>
        <ModelPicker model={model} setModel={setModel} busy={busy} />
        <button disabled={busy} onClick={() => act("assess")}>Share saved results and assess</button>
        {proposal?.assessment && <p>{proposal.assessment.answer}</p>}
      </details>}
      <details>
        <summary>Start a follow-up proposal</summary>
        {diagnosisForm}
      </details>
    </>}
  </section>
  {connection && <History history={history} connection={connection} busy={busy} activeId={proposal?.id} onRetry={() => act("refresh")}
    onOpen={id => act("resume", id)} onDelete={id => { if (proposal?.id === id) reset(); }} />}
  </>;
}
