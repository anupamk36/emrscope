import { render, screen, within } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";
import * as api from "../api";
import type { StageDetail } from "../types";
import StageDrilldown from "./StageDrilldown";

vi.mock("../api", async (importOriginal) => {
  const actual = await importOriginal<typeof import("../api")>();
  return { ...actual, getStageDetail: vi.fn() };
});

const mocked = vi.mocked(api);

const detail: StageDetail = {
  stage: { stage_id: 3, attempt: 1, name: "join at job.py:9", tasks: 5000 },
  attempts: [
    { attempt: 0, status: "failed", failure_reason: "FetchFailed", tasks: 10, failed_tasks: 1, duration_ms: 4200 },
    { attempt: 1, status: "succeeded", failure_reason: null, tasks: 5000, failed_tasks: 1, duration_ms: 98000 },
  ],
  retry_overhead_ms: 4200,
  histogram: { bins: Array.from({ length: 30 }, (_, i) => ({ lo: i * 10, hi: i * 10 + 10, count: i })) },
  scatter: { points: [{ run_ms: 120, input_or_shuffle_bytes: 2048 }], sampled: true },
  slowest: [{
    task_id: 42, index: 7, attempt: 0, executor_id: "2", host: "ip-10-0-0-2", run_ms: 95_000,
    gc_ms: 4000, input_bytes: 0, shuffle_read_bytes: 3 * 2 ** 30, shuffle_write_bytes: 0,
    disk_spill_bytes: 0, memory_spill_bytes: 0, failed: true, end_reason: "ExceptionFailure",
  }],
};

describe("StageDrilldown", () => {
  it("shows the histogram, scatter and slowest tasks", async () => {
    mocked.getStageDetail.mockResolvedValue(detail);
    render(<StageDrilldown runKey="k" stageId={3} onClose={() => {}} />);
    const region = await screen.findByRole("region", { name: "Stage 3 task detail" });
    const history = await within(region).findByRole("table", { name: "Attempt history" });
    expect(within(history).getByText("FetchFailed")).toBeTruthy();
    expect(within(history).getByText("1 (latest)")).toBeTruthy();
    expect(within(history).getByText("succeeded")).toBeTruthy();
    expect(within(region).getByText(/Retry overhead: 4\.2s/)).toBeTruthy();
    expect(within(region).getByRole("figure", { name: "Task run time histogram" })).toBeTruthy();
    expect(within(region).getByRole("figure", { name: "Run time against data read" })).toBeTruthy();
    expect(within(region).getByText(/sample of the 5,000 tasks/)).toBeTruthy();
    const slow = within(region).getByRole("table", { name: "Slowest tasks" });
    expect(within(slow).getByText("1m 35s")).toBeTruthy();
    expect(within(slow).getByText("ExceptionFailure")).toBeTruthy();
    expect(mocked.getStageDetail).toHaveBeenCalledWith("k", 3);
  });

  it("shows the call chain with GitHub links and the read and written paths", async () => {
    const base = "https://github.com/RIS-Navify-Data-Platform/dca-data-classifier/blob/" + "a".repeat(40);
    mocked.getStageDetail.mockResolvedValue({
      ...detail,
      app_frames: [
        { file: "IOOperations.scala", line: 21, method: "sinkDF", class: "com.roche.classifier.logic.IOOperations" },
        { file: "Main.scala", line: 77, method: "main", class: "com.roche.classifier.Main" },
        { file: "job.py", line: 9, method: null, class: null },
      ],
      io_paths: { reads: ["s3://landing/fhir"], writes: ["s3://classified/rwd"], scope: "sql_execution",
        truncated: false },
    });
    render(<StageDrilldown runKey="k" stageId={3} onClose={() => {}}
      files={{ "IOOperations.scala": `${base}/src/IOOperations.scala` }} />);
    const chain = await screen.findByRole("list", { name: "Call chain" });
    const link = within(chain).getByRole("link", { name: "IOOperations.sinkDF · IOOperations.scala:21" });
    expect(link.getAttribute("href")).toBe(`${base}/src/IOOperations.scala#L21`);
    expect(within(chain).getByText("Main.main · Main.scala:77")).toBeTruthy();  // no unique file: no link
    expect(within(chain).getByText("job.py:9")).toBeTruthy();
    expect(within(chain).getAllByRole("link")).toHaveLength(1);
    expect(within(screen.getByRole("list", { name: "Data read" })).getByText("s3://landing/fhir")).toBeTruthy();
    expect(within(screen.getByRole("list", { name: "Data written" })).getByText("s3://classified/rwd")).toBeTruthy();
    expect(screen.getByText(/from this stage's SQL execution; a stage may touch only some of them/i)).toBeTruthy();
  });

  it("says to re-analyse when the event cache is gone", async () => {
    mocked.getStageDetail.mockRejectedValue(
      new api.ApiError("Re-analyse to see task detail", 404, null, null));
    render(<StageDrilldown runKey="k" stageId={3} onClose={() => {}} />);
    expect(await screen.findByText("Re-analyse to see task detail")).toBeTruthy();
  });

  it("shows Spark-shortened paths as prefixes, not as real paths", async () => {
    mocked.getStageDetail.mockResolvedValue({
      ...detail,
      io_paths: { reads: ["s3://full/a"], writes: [], scope: "sql_execution", truncated: false,
        read_prefixes: ["s3://bucket/data/year=2026/mon"], write_prefixes: ["s3://out/rwd/entity=pati"] },
    });
    render(<StageDrilldown runKey="k" stageId={3} onClose={() => {}} />);
    const read = await screen.findByRole("list", { name: "Data read" });
    expect(within(read).getByText("s3://full/a")).toBeTruthy();
    const item = within(read).getByText("s3://bucket/data/year=2026/mon").closest("li");
    expect(item?.textContent).toContain("path prefix (shortened by Spark)");
    const written = screen.getByRole("list", { name: "Data written" });
    expect(within(written).getByText("s3://out/rwd/entity=pati").closest("li")?.textContent)
      .toContain("path prefix (shortened by Spark)");
    expect(within(read).getByText("s3://full/a").closest("li")?.textContent).not.toContain("prefix");
  });

  it("says to re-analyse with Refresh when the cache predates call stacks and S3 paths", async () => {
    const hint = "Re-analyse with Refresh to see the call stack and S3 paths";
    mocked.getStageDetail.mockResolvedValue({
      ...detail, source_hint: hint,
      app_frames: [{ file: "job.py", line: 9, method: null, class: null }],
      io_paths: { reads: [], writes: [], scope: "sql_execution", truncated: false, hint },
    });
    render(<StageDrilldown runKey="k" stageId={3} onClose={() => {}} />);
    expect(await screen.findByText(hint)).toBeTruthy();
    expect(screen.getAllByText(hint)).toHaveLength(1);
  });
});
