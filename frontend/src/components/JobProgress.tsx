// Polls one analysis job every 1.5 s until it finishes, showing its progress lines.
import { useEffect, useRef, useState } from "react";
import { AuthRequiredError, getJob } from "../api";
import type { Job } from "../types";

export const POLL_MS = 1500;

interface Props {
  jobId: string | null;
  onDone: (runKey: string) => void;
  onFailed: (error: string) => void;
  onAuthError: (e: AuthRequiredError) => void;
}

function message(e: unknown): string {
  return e instanceof Error ? e.message : String(e);
}

/** A job that failed with an auth kind is treated like an API auth error. */
function jobAuthError(job: Job): AuthRequiredError | null {
  if (job.kind === null) return null;
  return new AuthRequiredError(job.hint, job.kind, job.kind === "denied" ? 403 : 401,
    job.error ?? undefined);
}

export default function JobProgress({ jobId, onDone, onFailed, onAuthError }: Props) {
  const [progress, setProgress] = useState<string[]>([]);
  const callbacks = useRef({ onDone, onFailed, onAuthError });
  useEffect(() => {
    callbacks.current = { onDone, onFailed, onAuthError };
  });

  useEffect(() => {
    if (jobId === null) return;
    let cancelled = false;
    let timer: ReturnType<typeof setTimeout> | undefined;
    const poll = async () => {
      try {
        const job = await getJob(jobId);
        if (cancelled) return;
        setProgress(job.progress);
        if (job.status === "running") {
          timer = setTimeout(poll, POLL_MS);
        } else if (job.status === "done" && job.run_key) {
          callbacks.current.onDone(job.run_key);
        } else {
          const auth = jobAuthError(job);
          if (auth) callbacks.current.onAuthError(auth);
          callbacks.current.onFailed(job.error ?? "unknown error");
        }
      } catch (e) {
        if (cancelled) return;
        if (e instanceof AuthRequiredError) callbacks.current.onAuthError(e);
        callbacks.current.onFailed(message(e));
      }
    };
    void poll();
    return () => {
      cancelled = true;
      clearTimeout(timer);
    };
  }, [jobId]);

  return (
    <div className="job-progress" aria-live="polite">
      <ol className="progress-lines">
        {progress.length === 0 && <li>Starting analysis…</li>}
        {progress.map((line, i) => <li key={i}>{line}</li>)}
      </ol>
    </div>
  );
}
