import { createContext, useContext, useEffect, useRef, useState, type ReactNode } from "react";
import {
  chatRun, diagnoseRun, getAiModels, previewChat, previewEvidence, type ChatTurn, type SourceFrameEvidence,
  type StageSourceEvidence,
} from "../api";
import { aiName, useSettings } from "../settings";

interface SourcePin {
  repo: string;
  sha: string;
  links: Record<number, string>;
  /** version_tag: pinned from the run's deployed version tag (verified again per request). */
  commit_source?: "version_tag" | "branch";
}

function frameHref(owner: string | null, repo: string, sha: string, frame: SourceFrameEvidence,
  line = frame.line): string {
  const path = frame.path.split("/").map(encodeURIComponent).join("/");
  return `https://github.com/${owner}/${repo}/blob/${sha}/${path}#L${line}`;
}

interface Exchange extends ChatTurn {
  usage?: string;
  source?: StageSourceEvidence & { repo: string; sha: string; href: string };
}

interface Thread {
  turns: Exchange[];
  busy?: boolean;
  error?: string;
}

const Chats = createContext<{
  environment: string;
  threads: Record<string, Thread>;
  save: (key: string, thread: Thread) => void;
} | null>(null);

export function ChatProvider({ environment, children }: { environment: string; children: ReactNode }) {
  const [threads, setThreads] = useState<Record<string, Thread>>({});
  function save(key: string, thread: Thread) {
    setThreads(prev => ({ ...prev, [key]: thread }));
  }
  return <Chats.Provider value={{ environment, threads, save }}>{children}</Chats.Provider>;
}

export function ModelPicker({ model, setModel, busy }: {
  model: string; setModel: (value: string) => void; busy?: boolean;
}) {
  const [models, setModels] = useState<string[]>();
  const [error, setError] = useState("");
  const ai = aiName(useSettings().ai_provider);
  async function load() {
    setError("");
    try {
      const available = await getAiModels();
      if (!available.length) throw new Error("The AI provider returned no models.");
      setModels(available);
    } catch (e) {
      setError(e instanceof Error ? e.message : "Cannot load models.");
    }
  }
  useEffect(() => { void load(); }, []);
  return <div className="field">
    <label>{ai.name} model ID
      <select value={model} disabled={busy} onChange={e => setModel(e.target.value)}>
        <option value="">Default</option>
        {model && !models?.includes(model) && <option value={model}>{model}</option>}
        {!models && !error && <option disabled>Loading models…</option>}
        {models?.map(m => <option key={m} value={m}>{m}</option>)}
      </select>
    </label>
    {error && <small role="alert">{error} <button type="button" disabled={busy} onClick={load}>Retry models</button></small>}
  </div>;
}

export default function CopilotDiagnosis({ runKey, analysedAt, pin, stage, model, setModel }: {
  runKey: string; analysedAt: string; pin?: SourcePin; stage?: number;
  model?: string; setModel?: (model: string) => void;
}) {
  const { source_owner: owner, ai_provider } = useSettings();
  const ai = aiName(ai_provider);
  const chats = useContext(Chats);
  if (!chats) throw new Error("ChatProvider is required");
  const { environment, threads, save } = chats;
  const key = JSON.stringify([environment, runKey, analysedAt]);
  const { turns, busy, error } = threads[key] ?? { turns: [] };
  const [traces, setTraces] = useState(false);
  const [showModels, setShowModels] = useState(false);
  const [approvedPin, setApprovedPin] = useState<SourcePin>();
  const useSource = !!pin && approvedPin === pin;
  const [draft, setDraft] = useState("");
  const input = useRef<HTMLTextAreaElement>(null);
  const conversation = useRef<HTMLDivElement>(null);
  useEffect(() => {
    const log = conversation.current;
    if (log?.lastElementChild instanceof HTMLElement) log.scrollTop = log.lastElementChild.offsetTop;
  }, [turns.length]);
  const [preview, setPreview] = useState<{ pin?: SourcePin; stage?: number }>();
  const [evidence, setEvidence] = useState<Record<string, unknown>>();
  const question = draft.trim();
  const source = question && useSource ? {
    repo: pin.repo, sha: pin.sha, stage_id: stage,
    ...(pin.commit_source === "version_tag" ? { commit_source: "version_tag" as const } : {}),
  } : undefined;

  async function submit(previewOnly: boolean) {
    if (busy) return;
    save(key, { turns, busy: true });
    const history = turns.filter(t => (traces || !t.traces) && (!t.source ||
      (source?.repo === t.source.repo && source.sha === t.source.sha))).slice(-6)
      .map(t => ({
        question: t.source ? `Stage ${t.source.stage_id}: ${t.question}`.slice(0, 2000) : t.question,
        answer: t.answer.slice(0, 4000), traces: t.traces,
      }));
    const body = { question, history, traces, analysed_at: analysedAt, source, model: model || undefined };
    setEvidence(undefined);
    try {
      setPreview(previewOnly ? { pin, stage } : undefined);
      if (previewOnly) {
        setEvidence(await (question || model ? previewChat(runKey, { ...body, question: question || "Diagnose this execution." })
          : previewEvidence(runKey, traces)));
        save(key, { turns });
      } else {
        const result = await (question || model ? chatRun(runKey, { ...body, question: question || "Diagnose this execution." })
          : diagnoseRun(runKey, traces));
        setEvidence(result.evidence);
        const site = result.evidence.stage_source;
        save(key, { turns: [...turns, {
          question: question || "Diagnose this execution.", answer: result.diagnosis, traces,
          usage: result.usage?.map(u => `${u.model} · ${u.input_tokens ?? "?"} in / ${u.output_tokens ?? "?"} out`).join(", "),
          source: site && pin && { ...site, repo: pin.repo, sha: pin.sha, href: pin.links[site.stage_id] },
        }] });
        setDraft("");
      }
    } catch (e) {
      save(key, { turns, error: e instanceof Error ? e.message : "AI provider unavailable" });
    }
  }

  return (
    <section className="card execution-chat">
      <span className="eyebrow">{ai.destination}</span>
      <h2>Chat with this execution</h2>
      <p className="muted">Approved workloads only. Don’t paste secrets.</p>
      <details className="sharing-info"><summary>What gets shared?</summary>
      <p className="muted">{ai.destination} receives selected execution,
        resource, log and SQL metrics, the S3 paths of the stages you ask about, your question and
        up to six recent exchanges.
        Chat stays in this dashboard until reload.</p></details>
      {!turns.length && !draft && <div className="prompt-list">
        {["What limited this execution?", stage !== undefined ? `What caused the shuffle in stage ${stage}?` :
          "Which stages should I investigate?", "How could I reduce compute cost?"].map(text =>
          <button key={text} disabled={busy} onClick={() => {
            setDraft(text);
            setEvidence(undefined);
            input.current?.focus();
          }}>{text}</button>)}
      </div>}
      {turns.length > 0 && (
        <>
          <button type="button" disabled={busy} onClick={() => {
            save(key, { turns: [] });
            setEvidence(undefined);
            setDraft("");
            setTraces(false);
            setApprovedPin(undefined);
          }}>Clear chat</button>
          <div role="log" ref={conversation} aria-label="Execution conversation">
            {turns.map((t, i) => <article key={i}>
              <strong>{t.question}</strong>
              {t.traces && <small> · Trace-enabled</small>}
              <p>{t.answer}</p>
              {t.usage && <small>{t.usage}</small>}
              {t.source && <div>
                <small>Stage {t.source.stage_id} · {t.source.repo}@{t.source.sha.slice(0, 10)} ·{" "}
                  {t.source.deployment_verified ? "Deployed version" : "Deployment unverified"}</small>
                {t.source.frames?.length ? <ol aria-label="Frames sent">
                  {t.source.frames.map((f, index) => <li key={index}>
                    <a href={frameHref(owner, t.source!.repo, t.source!.sha, f)} target="_blank" rel="noreferrer">
                      {f.method ? `${f.method} · ` : ""}{f.file}:{f.line}</a>
                    {f.code_omitted ? <small> · code not sent ({f.code_omitted})</small>
                      : f.start_line !== undefined && <small> · lines {f.start_line}–{f.end_line}{f.truncated && " (cut)"}</small>}
                    {(f.nearby_candidates ?? []).map(({ line, operation }, i) =>
                      <span key={i}> · <a href={frameHref(owner, t.source!.repo, t.source!.sha, f, line)}
                        target="_blank" rel="noreferrer">{operation} L{line}</a></span>)}
                  </li>)}
                </ol> : <p><a href={t.source.href} target="_blank" rel="noreferrer">Call site L{t.source.call_site_line}</a>
                  {t.source.nearby_candidates.map(({ line, operation }, index) =>
                    <span key={index}> · <a href={t.source?.href.replace(/#L\d+$/, `#L${line}`)}
                      target="_blank" rel="noreferrer">{operation} L{line}</a></span>)}</p>}
              </div>}
            </article>)}
          </div>
        </>
      )}
      <form onSubmit={e => { e.preventDefault(); void submit(false); }}>
        {setModel && <details onToggle={e => setShowModels(e.currentTarget.open)}><summary>Model · {model || "Default"}</summary>
          {showModels && <ModelPicker model={model ?? ""} setModel={setModel} busy={busy} />}
        </details>}
        <label htmlFor="execution-question">Ask {ai.name}</label>
        <textarea id="execution-question" ref={input} rows={3} maxLength={2000} value={draft} disabled={busy}
          placeholder={useSource ? "Which line could explain this shuffle? How can we reduce it?"
            : "Why was stage 42 slow? How could we reduce runtime or cost?"}
          onChange={e => { setDraft(e.target.value); setEvidence(undefined); }} />
        {pin && <>
          <label>
            <input type="checkbox" checked={useSource} disabled={busy} onChange={e => {
              setApprovedPin(e.target.checked ? pin : undefined);
              setEvidence(undefined);
            }} />
            Enable source analysis for questions · {pin.sha.slice(0, 10)}
          </label>
          <small>Sends {ai.name} the code of the enclosing methods along this stage's call stack (up to 4
            methods, 24 KiB in total, secrets redacted) from the matched GitHub files, plus the stage's S3
            paths. Code is fetched for each question and never saved.
            {stage === undefined ? " Open a stage or name one in your question." : ` Focus: stage ${stage} unless you name another.`}</small>
        </>}
        <label>
          <input type="checkbox" checked={traces} disabled={busy} onChange={e => {
            setTraces(e.target.checked);
            setEvidence(undefined);
          }} />
          Include error messages and stack traces (may contain sensitive text; preview first)
        </label>
        {!traces && turns.some(t => t.traces) &&
          <small>Trace-enabled exchanges are excluded from follow-ups.</small>}
        <button type="button" disabled={busy} onClick={() => submit(true)}>Preview evidence locally</button>
        <button className="primary" type="submit" disabled={busy}>
          {busy ? "Working…" : source ? (traces ? "Ask with source code and stack traces" : "Ask with source code")
            : question ? (traces ? "Ask with stack traces" : "Send question")
            : traces ? `Send metrics and stack traces to ${ai.name}` : `Send metrics to ${ai.name}`}
        </button>
      </form>
      {evidence && (!preview || (preview.pin === pin && preview.stage === stage)) && (
        <details open={!!preview}>
          <summary>{preview ? "Local evidence preview" : `Evidence sent to ${ai.name}`}</summary>
          {!evidence.driver_logs && <p>No driver coverage recorded. Re-analyse to refresh logs.</p>}
          {traces && !evidence.stack_excerpts && <p>No error excerpts captured.</p>}
          <pre style={{ overflowX: "auto" }}>{JSON.stringify(evidence, null, 2)}</pre>
        </details>
      )}
      {error && <p role="alert">{error}</p>}
    </section>
  );
}
