import type { RunRef } from "./types";

/** The run reference as the CLI prints it (emrscope.model.RunRef.__str__). */
export function refString(ref: RunRef): string {
  return ref.run_id === null ? ref.container_id : `${ref.container_id}/${ref.run_id}`;
}
