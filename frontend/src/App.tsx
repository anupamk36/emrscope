import { Link, Route, Routes, useLocation, useNavigate } from "react-router";
import { useEffect, useState } from "react";
import { connect, disconnect } from "./api";
import { useStoredChoice } from "./storage";
import JobBrowser from "./components/JobBrowser";
import { ChatProvider } from "./components/CopilotDiagnosis";
import RunReport from "./components/RunReport";

type Environment = Awaited<ReturnType<typeof connect>> & { name: string };
const environmentKey = "emrscope.environments";

function restoreEnvironments(): { tabs: Environment[]; selected: string } {
  try {
    const saved = sessionStorage.getItem(environmentKey);
    if (saved) {
      const { tabs, selected } = JSON.parse(saved);
      if (typeof selected === "string" && Array.isArray(tabs) && tabs.every(t =>
        typeof t?.name === "string" && typeof t.account === "string" && typeof t.connection === "string" &&
        Array.isArray(t.regions) && t.regions.every((r: unknown) => typeof r === "string"))) {
        return { tabs, selected };
      }
      console.warn("Invalid saved environment list. Reconnect to AWS.");
    }
  } catch {
    console.warn("Could not restore dashboard environments. Reconnect to AWS.");
  }
  return { tabs: [], selected: "" };
}

export default function App() {
  const navigate = useNavigate();
  const home = useLocation().pathname === "/";
  const [{ tabs, selected }, setEnvironments] = useState(restoreEnvironments);
  const active = tabs.find(t => t.name === selected);
  const [replacing, setReplacing] = useState(false);
  const [name, setName] = useState("");
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");
  const [theme, setTheme] = useStoredChoice("emrscope.theme");
  useEffect(() => {
    document.documentElement.dataset.theme = theme ?? "system";
  }, [theme]);

  useEffect(() => {
    try {
      if (!tabs.length) sessionStorage.removeItem(environmentKey);
      else sessionStorage.setItem(environmentKey, JSON.stringify({
        selected, tabs: tabs.map(({ name, account, connection, regions }) => ({ name, account, connection, regions })),
      }));
    } catch {
      console.warn("Browser session storage unavailable. Reloading may require reconnecting to AWS.");
    }
  }, [tabs, selected]);

  function show(tab?: Environment, nextTabs = tabs) {
    setEnvironments({ tabs: nextTabs, selected: tab?.name ?? "" });
    setReplacing(false);
    setName("");
    setError("");
  }

  function browse(tab?: Environment) {
    show(tab);
    if (!home) navigate("/");
  }

  async function remove(tab: Environment) {
    setBusy(true);
    try {
      await disconnect(tab.connection);
      const remaining = tabs.filter(t => t !== tab);
      show(remaining[0], remaining);
      if (!home) navigate("/");
    } catch (e) {
      setError(e instanceof Error ? e.message : "Could not disconnect");
    } finally {
      setBusy(false);
    }
  }

  const login = (
    <main className="page">
      <section className="card environment-login">
      <span className="eyebrow">AWS connection</span>
      <h1>{active ? `Reconnect ${active.name}` : "Connect an environment"}</h1>
      <p>{active && `AWS account ${active.account}. `}Paste temporary AWS credentials once per environment.
        The local server keeps them in memory for up to one hour.</p>
      {!active && <div className="field">
        <label htmlFor="env-name">Environment name</label>
        <input id="env-name" placeholder="Dev, QA, Production or account ID" maxLength={48}
          value={name} disabled={busy} onChange={e => setName(e.target.value)} />
      </div>}
      <label htmlFor="aws-block">Paste credentials to connect</label>
      <input id="aws-block" type="password" autoComplete="off" value="" onChange={() => {}} disabled={busy}
        placeholder="Paste the full AWS block" onPaste={async (event) => {
          event.preventDefault();
          setBusy(true);
          setError("");
          try {
            const session = await connect(event.clipboardData.getData("text/plain"));
            const label = active?.name ?? (name.trim() || session.account);
            if (active ? active.account !== session.account : tabs.some(t => t.name === label)) {
              await disconnect(session.connection);
              setError(active ? "Use credentials for the same AWS account." : "Choose a different environment name.");
              return;
            }
            const tab = { ...session, name: label };
            if (active) {
              try {
                await disconnect(active.connection);
              } catch (e) {
                await disconnect(tab.connection);
                throw e;
              }
            }
            show(tab, active ? tabs.map(t => t === active ? tab : t) : [...tabs, tab]);
          } catch (e) {
            setError(e instanceof Error ? e.message : "Unable to connect");
          } finally {
            setBusy(false);
          }
        }} />
      {busy && <p role="status">Connecting…</p>}
      {!!tabs.length && <button type="button" disabled={busy} onClick={() => show(active ?? tabs[0])}>Cancel</button>}
      </section>
    </main>
  );
  return (
    <div className="viz-root app">
      <nav className="top-nav" aria-label="emrscope">
        <Link to="/" className="brand">
          <svg aria-hidden="true" width="29" height="29" viewBox="0 0 30 30" fill="none">
            <rect width="30" height="30" rx="8" fill="var(--action)" />
            <path d="M7 20V14M12 20V9M17 20V16M22 20V6" stroke="white" strokeWidth="2.6" strokeLinecap="round" />
          </svg>EMRScope</Link>
        {tabs.map(tab => <button key={tab.name} type="button" disabled={busy}
          className={tab === active ? "tab tab-active" : "tab"} aria-pressed={tab === active}
          title={`AWS account ${tab.account}`} onClick={() => browse(tab)}>{tab.name}</button>)}
        {!!tabs.length && <button type="button" disabled={busy} onClick={() => browse()}>+ Environment</button>}
        <div className="nav-actions">
        <select aria-label="Colour theme" value={theme ?? "system"} onChange={e => setTheme(e.target.value)}>
          <option value="system">System theme</option>
          <option value="light">Light</option><option value="dark">Dark</option>
        </select>
        {active && !replacing && <>
          <button type="button" disabled={busy} onClick={() => { setError(""); setReplacing(true); }}>Reconnect</button>
          <button type="button" disabled={busy} onClick={() => remove(active)}>Disconnect</button>
        </>}
        </div>
      </nav>
      {error && <p className="banner banner-critical" role="alert">{error}</p>}
      {tabs.map(tab => <JobBrowser key={tab.name} {...tab}
        visible={home && !replacing && tab === active} />)}
      <ChatProvider environment={active?.connection ?? "local"}>
      <Routes>
        <Route path="/" element={!active || replacing ? login : null} />
        <Route path="/runs/:runKey" element={<>
          {(!active || replacing) && login}
          <RunReport connection={active?.connection} />
        </>} />
        <Route path="*" element={
          <main className="page"><p>Page not found. <Link to="/">All runs</Link></p></main>
        } />
      </Routes>
      </ChatProvider>
    </div>
  );
}
