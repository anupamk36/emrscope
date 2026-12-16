import { render, screen, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { MemoryRouter, Route, Routes } from "react-router";
import { beforeEach, describe, expect, it, vi } from "vitest";
import * as api from "../api";
import { deepDetail, EVENT_LOG_FIX, reducedDetail } from "../test/fixtures";
import RunReport from "./RunReport";

vi.mock("../api", async (importOriginal) => {
  const actual = await importOriginal<typeof import("../api")>();
  return { ...actual, getResult: vi.fn() };
});

const mocked = vi.mocked(api);

function renderReport(runKey = "j-ABC__s-XYZ") {
  return render(
    <MemoryRouter initialEntries={[`/runs/${runKey}`]}>
      <Routes>
        <Route path="/runs/:runKey" element={<RunReport />} />
      </Routes>
    </MemoryRouter>,
  );
}

describe("RunReport", () => {
  beforeEach(() => {
    mocked.getResult.mockResolvedValue(deepDetail());
  });

  it("shows the failure root cause, recommendations and merged config", async () => {
    renderReport();
    const rootCause = await screen.findByRole("region", { name: "Failure root cause" });
    expect(within(rootCause).getByText("Driver result size limit exceeded")).toBeTruthy();
    expect(within(rootCause).getByText(/Total size of serialized results/).tagName).toBe("CODE");
    expect(screen.getByText(/Enable dynamic allocation or raise spark.executor.instances/))
      .toBeTruthy();
    const block = screen.getByLabelText("spark-defaults");
    expect(block.textContent).toBe(
      "spark.dynamicAllocation.enabled=true\n"
      + "spark.executor.instances=38\n"
      + "spark.sql.adaptive.enabled=true");
    expect(mocked.getResult).toHaveBeenCalledWith("j-ABC__s-XYZ");
  });

  it("copies the spark-defaults block", async () => {
    const user = userEvent.setup();
    const writeText = vi.spyOn(navigator.clipboard, "writeText").mockResolvedValue(undefined);
    renderReport();
    await user.click(await screen.findByRole("button", { name: "Copy" }));
    expect(writeText).toHaveBeenCalledWith(screen.getByLabelText("spark-defaults").textContent);
    expect(await screen.findByRole("button", { name: "Copied" })).toBeTruthy();
  });

  it("shows the header and groups findings by severity", async () => {
    renderReport();
    const header = await screen.findByRole("region", { name: "Run summary" });
    expect(within(header).getByText("producer")).toBeTruthy();
    expect(within(header).getByText("3.5.1")).toBeTruthy();
    expect(within(header).getByText("Deep")).toBeTruthy();
    expect(within(header).getByText("5m 0s")).toBeTruthy();
    const critical = screen.getByRole("region", { name: "Critical findings" });
    expect(within(critical).getByText("Under-parallelised static allocation")).toBeTruthy();
    const warning = screen.getByRole("region", { name: "Warning findings" });
    expect(within(warning).getByText("Adaptive query execution disabled")).toBeTruthy();
    expect(screen.queryByRole("region", { name: "Info findings" })).toBeNull();
  });

  it("shows evidence in an expandable finding", async () => {
    renderReport();
    const critical = await screen.findByRole("region", { name: "Critical findings" });
    const item = within(critical).getByText("Under-parallelised static allocation")
      .closest("details")!;
    expect(within(item).getByRole("cell", { name: "max_stage_tasks" })).toBeTruthy();
    expect(within(item).getByRole("cell", { name: "600" })).toBeTruthy();
  });

  it("shows the charts section for a deep analysis", async () => {
    renderReport();
    expect(await screen.findByRole("region", { name: "Charts" })).toBeTruthy();
    expect(screen.getByRole("heading", { name: "Stage timeline" })).toBeTruthy();
  });

  it("hides the charts for a reduced analysis and shows the doctor fix", async () => {
    mocked.getResult.mockResolvedValue(reducedDetail());
    renderReport();
    const reduced = await screen.findByRole("region", { name: "Reduced analysis" });
    expect(within(reduced).getByText(EVENT_LOG_FIX)).toBeTruthy();
    expect(within(reduced).getByText("emrscope doctor j-ABC/s-XYZ")).toBeTruthy();
    expect(screen.getByText("Reduced")).toBeTruthy();
    expect(screen.queryByRole("region", { name: "Charts" })).toBeNull();
    expect(screen.queryByRole("region", { name: "Failure root cause" })).toBeNull();
  });

  it("filters the effective config by key and value as the user types", async () => {
    const user = userEvent.setup();
    renderReport();
    const table = await screen.findByRole("table", { name: "Effective config" });
    expect(within(table).getAllByRole("row")).toHaveLength(5);
    const search = screen.getByRole("searchbox", { name: "Filter config" });
    await user.type(search, "MEMORY");
    expect(within(table).getAllByRole("row")).toHaveLength(2);
    expect(within(table).getByText("spark.executor.memory")).toBeTruthy();
    await user.clear(search);
    await user.type(search, "200");
    expect(within(table).getByText("spark.sql.shuffle.partitions")).toBeTruthy();
    expect(within(table).getAllByRole("row")).toHaveLength(2);
  });

  it("renders untrusted text as plain text", async () => {
    const detail = deepDetail();
    detail.result.findings[0].evidence.first_line = "<img src=x onerror=alert(1)>";
    mocked.getResult.mockResolvedValue(detail);
    const { container } = renderReport();
    expect(await screen.findAllByText("<img src=x onerror=alert(1)>")).toHaveLength(2);
    expect(container.querySelector("img")).toBeNull();
  });

  it("shows a not-found message for a missing result", async () => {
    mocked.getResult.mockRejectedValue(
      new api.ApiError("No saved result for this run; analyse it first", 404, null, null));
    renderReport("nope");
    expect(await screen.findByText("No saved result for this run; analyse it first")).toBeTruthy();
  });
});
