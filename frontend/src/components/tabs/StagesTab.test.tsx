import { render, screen, within } from "@testing-library/react";
import { useState } from "react";
import userEvent from "@testing-library/user-event";
import { beforeEach, describe, expect, it, vi } from "vitest";
import * as api from "../../api";
import { stageRow, summaries } from "../../test/fixtures";
import StagesTab from "./StagesTab";

vi.mock("../../api", async (importOriginal) => {
  const actual = await importOriginal<typeof import("../../api")>();
  return { ...actual, getStageDetail: vi.fn() };
});

const mocked = vi.mocked(api);

function StageTable({ stages }: { stages: ReturnType<typeof stageRow>[] }) {
  const [open, setOpen] = useState<number>();
  return <StagesTab runKey="j-ABC__s-XYZ" stages={stages} truncated={false} t0={0}
    open={open} setOpen={setOpen} />;
}

function stageIds(): string[] {
  const table = screen.getByRole("table", { name: "Stages" });
  return within(table).getAllByRole("row").slice(1)
    .map((row) => within(row).getAllByRole("cell")[0].textContent ?? "");
}

describe("StagesTab", () => {
  beforeEach(() => {
    mocked.getStageDetail.mockResolvedValue({
      stage: { stage_id: 1, attempt: 1, name: "save at job.py:20", tasks: 20 },
      attempts: [
        { attempt: 0, status: "incomplete", duration_ms: null, tasks: 0, failed_tasks: 0, failure_reason: null },
        { attempt: 1, status: "succeeded", duration_ms: 500, tasks: 20, failed_tasks: 0, failure_reason: null },
      ],
      retry_overhead_ms: null,
      histogram: { bins: [] }, scatter: { points: [], sampled: false }, slowest: [],
    });
  });

  it("sorts by duration", async () => {
    const user = userEvent.setup();
    const stages = [stageRow(0, { duration_ms: 500 }), stageRow(1, { duration_ms: 3700 }),
      stageRow(2, { duration_ms: 4292 })];
    render(<StageTable stages={stages} />);
    expect(stageIds()).toEqual(["0", "1", "2"]);
    const header = screen.getByRole("button", { name: /Duration/ });
    await user.click(header);
    expect(stageIds()).toEqual(["2", "1", "0"]);  // longest first
    expect(header.closest("th")?.getAttribute("aria-sort")).toBe("descending");
    await user.click(header);
    expect(stageIds()).toEqual(["0", "1", "2"]);
    expect(header.closest("th")?.getAttribute("aria-sort")).toBe("ascending");
  });

  it("opens the drill-down for a clicked stage", async () => {
    const user = userEvent.setup();
    const s = summaries();
    s.stages = [stageRow(1, { attempt: 1, failed_tasks: 0 })];
    render(<StageTable stages={s.stages} />);
    expect(screen.getByText("1 · retried")).toBeTruthy();
    await user.click(screen.getByRole("button", { name: "Stage 1 detail" }));
    expect(mocked.getStageDetail).toHaveBeenCalledWith("j-ABC__s-XYZ", 1);
    expect(await screen.findByRole("region", { name: /Stage 1 task detail/ })).toBeTruthy();
    expect(await screen.findByText(/An earlier duration is unknown/)).toBeTruthy();
  });

  it("says whether the linked call site is the deployed version", () => {
    const stages = [stageRow(1, { name: "save at Job.scala:20" })];
    const links = { 1: "https://github.com/o/r/blob/sha/Job.scala#L20" };
    const { rerender } = render(<StagesTab runKey="k" stages={stages} truncated={false} t0={0}
      links={links} setOpen={() => {}} />);
    expect(screen.getByRole("link", { name: "save at Job.scala:20" }).getAttribute("title"))
      .toBe("Open call site on GitHub (deployment unverified)");
    rerender(<StagesTab runKey="k" stages={stages} truncated={false} t0={0}
      links={links} commitSource="version_tag" setOpen={() => {}} />);
    expect(screen.getByRole("link", { name: "save at Job.scala:20" }).getAttribute("title"))
      .toBe("Open call site on GitHub (deployed version)");
  });
});
