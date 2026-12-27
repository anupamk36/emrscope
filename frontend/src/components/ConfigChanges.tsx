// "Recommended config changes": the API's severity-merged map as a spark-defaults block.
import { useState } from "react";

type CopyState = "idle" | "copied" | "failed";

export default function ConfigChanges({ changes }: { changes: Record<string, string> }) {
  const [copy, setCopy] = useState<CopyState>("idle");
  const keys = Object.keys(changes).sort();
  if (keys.length === 0) return null;
  const text = keys.map((k) => `${k}=${changes[k]}`).join("\n");
  const onCopy = () => {
    // navigator.clipboard is missing outside a secure context; report that instead of throwing.
    if (!navigator.clipboard) {
      setCopy("failed");
      return;
    }
    navigator.clipboard.writeText(text).then(() => setCopy("copied"), () => setCopy("failed"));
  };
  return (
    <section className="card" aria-labelledby="config-changes-title">
      <div className="card-title-row">
        <h2 id="config-changes-title">Recommended config changes</h2>
        <button type="button" onClick={onCopy}>
          {copy === "copied" ? "Copied" : copy === "failed" ? "Copy failed" : "Copy"}
        </button>
      </div>
      <p className="muted">spark-defaults</p>
      <pre className="code-block" aria-label="spark-defaults"><code>{text}</code></pre>
    </section>
  );
}
