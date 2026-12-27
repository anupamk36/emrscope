import { render, screen, within } from "@testing-library/react";
import { describe, expect, it } from "vitest";
import { summaries } from "../../test/fixtures";
import JobsTab, { stageList } from "./JobsTab";

describe("JobsTab", () => {
  it("counts the stages the server cut from a job's list", () => {
    // The server keeps a job's lowest 100 stage ids and reports the full count.
    const jobs = summaries().jobs;
    jobs[1] = { ...jobs[1], stage_ids: Array.from({ length: 100 }, (_, i) => i),
      stage_count: 250, stage_ids_truncated: true };
    render(<JobsTab jobs={jobs} truncated={false} t0={0} />);
    const table = screen.getByRole("table", { name: "Jobs" });
    const row = within(table).getAllByRole("row")[2];
    expect(within(row).getByText("0, 1, 2, 3, 4, 5, 6, 7 +242")).toBeTruthy();
  });

  it("lists short stage lists in full", () => {
    expect(stageList({ stage_ids: [1, 2], stage_count: 2 })).toBe("1, 2");
    expect(stageList({ stage_ids: [], stage_count: 0 })).toBe("—");
  });
});
