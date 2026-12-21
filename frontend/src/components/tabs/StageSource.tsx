import { useState } from "react";
import {
  ApiError, getDeployedSource, getSourceBranches, getSourceFiles, getSourceLinks,
  type DeployedSource, type SourceBranch,
} from "../../api";
import type { AnalysisResult } from "../../types";

function suggestedRepo({ run }: AnalysisResult): string {
  const component = run.tags?.ris_dp_component?.trim() || run.name;
  const known = component.match(/classifier|producer|consumer|merger|purger/i);
  const artifact = (known?.[0] ?? component).toLowerCase().replace(/^dca-data-/, "");
  return /^[a-z0-9][a-z0-9-]*$/.test(artifact) ? `dca-data-${artifact}` : "";
}

export interface StagePin extends SourceBranch {
  repo: string;
  /** Stage id to the GitHub URL of its name's call site. */
  links: Record<number, string>;
  /** Frame filename to its GitHub blob URL (append #L<line>). */
  files: Record<string, string>;
  commit_source: "version_tag" | "branch";
  deployed?: DeployedSource;
}

export function useStageSource(result: AnalysisResult) {
  const [repo, setRepo] = useState(() => suggestedRepo(result));
  const [branches, setBranches] = useState<SourceBranch[]>([]);
  const [deployed, setDeployed] = useState<DeployedSource>();
  const [pin, setPin] = useState<StagePin>();
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");
  const [note, setNote] = useState("");

  function reset() {
    setPin(undefined);
    setError("");
  }

  async function pinCommit(commit: SourceBranch, tag?: DeployedSource): Promise<StagePin> {
    const [links, files] = await Promise.all([
      getSourceLinks(result.run_key, repo, commit.sha),
      // Frame links are a convenience: the pin stands without them.
      Promise.resolve().then(() => getSourceFiles(result.run_key, repo, commit.sha)).catch(() => ({})),
    ]);
    return { ...commit, repo, links, files: files ?? {}, deployed: tag,
      commit_source: tag ? "version_tag" : "branch" };
  }

  async function load(branch?: SourceBranch | "deployed") {
    setBusy(true);
    reset();
    try {
      if (branch === "deployed" && deployed) {
        setPin(await pinCommit({ name: deployed.tag, sha: deployed.sha }, deployed));
      } else if (branch && branch !== "deployed") {
        setPin(await pinCommit(branch));
      } else {
        setBranches([]);
        setDeployed(undefined);
        setNote("");
        // The deployed version's tag first; the branch list stays as a manual override.
        const [tag, options] = await Promise.allSettled([
          getDeployedSource(result.run_key, repo), getSourceBranches(repo)]);
        if (options.status === "fulfilled") {
          setBranches(options.value);
          if (!options.value.length) setError("No branches found in this repository.");
        }
        if (tag.status === "fulfilled" && tag.value?.sha) {
          setDeployed(tag.value);
          setPin(await pinCommit({ name: tag.value.tag, sha: tag.value.sha }, tag.value));
        } else if (tag.status === "rejected") {
          const reason = tag.reason;
          setNote(reason instanceof ApiError && reason.status === 404 ? `${reason.message.replace(/\.$/, "")}. Pick a branch instead.`
            : "Could not check the deployed version tag. Pick a branch instead.");
        }
        if (options.status === "rejected") throw options.reason;
      }
    } catch (e) {
      setError(e instanceof Error ? e.message : "Could not load source metadata.");
    } finally {
      setBusy(false);
    }
  }

  const linked = pin ? `${Object.keys(pin.links).length} stages linked by unique filename. A call site may only trigger execution.` : "";
  const picker = (
    <section className="card" aria-label="Spark source mapping">
      <h2>GitHub source · RIS-Navify-Data-Platform</h2>
      <div className="filter-row">
        <label className="field">Repository
          <input value={repo} placeholder="dca-data-classifier" disabled={busy} maxLength={99}
            onChange={e => { reset(); setBranches([]); setDeployed(undefined); setNote("");
              setRepo(e.target.value.trim().toLowerCase()); }} />
        </label>
        <button type="button" disabled={busy || !repo} onClick={() => load()}>
          {branches.length ? "Refresh branches" : "Load branches"}
        </button>
        {branches.length > 0 && <label className="field">GitHub branch
          <select value={pin?.commit_source === "branch" ? pin.name : ""} disabled={busy} onChange={e => {
            const branch = branches.find(b => b.name === e.target.value);
            if (branch) void load(branch);
            else if (deployed) void load("deployed");
            else reset();
          }}>
            <option value="">{deployed ? `Deployed version ${deployed.tag}` : "Select a branch"}</option>
            {branches.map(b => <option key={b.name} value={b.name}>{b.name}</option>)}
          </select>
        </label>}
      </div>
      {error && <p role="alert">{error}</p>}
      <p className="muted" role="status">
        {busy ? "Loading GitHub metadata…" : pin?.deployed
          ? <>Deployed version {pin.deployed.tag} (from {pin.deployed.version_source}) ·{" "}
            <code title={pin.sha}>{pin.sha.slice(0, 10)}</code>. {linked}
            {" "}Pick a branch to override. Enable source analysis in chat to investigate a stage.</>
          : pin
          ? <>Pinned to <code title={pin.sha}>{pin.sha.slice(0, 10)}</code>. Deployment match unverified.
            {" "}{linked}
            {" "}Enable source analysis in chat to investigate a stage.</>
          : note || "Uses your GitHub CLI sign-in. Only tag, branch and file metadata are fetched. Matching runs locally."}
      </p>
    </section>
  );
  return { picker, pin, busy };
}
