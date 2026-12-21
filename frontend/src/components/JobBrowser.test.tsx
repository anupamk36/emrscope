import { act, render, screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { MemoryRouter, Route, Routes, useParams } from "react-router";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import * as api from "../api";
import { deepDetail, runs } from "../test/fixtures";
import JobBrowser from "./JobBrowser";
import App from "../App";

vi.mock("../api", async (importOriginal) => {
  const actual = await importOriginal<typeof import("../api")>();
  return {
    ...actual,
    connect: vi.fn(),
    disconnect: vi.fn(),
    getResult: vi.fn(),
    getExperimentIndex: vi.fn(),
    getExperimentHistory: vi.fn(),
    getRuns: vi.fn(),
    startAnalyze: vi.fn(),
    getJob: vi.fn(),
  };
});

const mocked = vi.mocked(api);

function ReportProbe() {
  const { runKey } = useParams();
  return <p>report page {runKey}</p>;
}

function renderBrowser() {
  return render(
    <MemoryRouter initialEntries={["/"]}>
      <Routes>
        <Route path="/" element={<JobBrowser />} />
        <Route path="/runs/:runKey" element={<ReportProbe />} />
      </Routes>
    </MemoryRouter>,
  );
}

beforeEach(() => {
  sessionStorage.clear();
  localStorage.clear();
  localStorage.setItem("emrscope.region", "eu-west-1");
  mocked.getRuns.mockResolvedValue(runs);
  mocked.getExperimentIndex.mockResolvedValue([]);
  mocked.getExperimentHistory.mockResolvedValue({ records: [], origins: [] });
});

afterEach(() => {
  vi.useRealTimers();
});

describe("JobBrowser", () => {
  it("renders rows without a profile", async () => {
    renderBrowser();
    expect(await screen.findByText("producer")).toBeTruthy();
    expect(screen.getByText("consumer")).toBeTruthy();
    expect(screen.getByText("j-ABC/s-XYZ")).toBeTruthy();
    expect(screen.getByText("2 critical")).toBeTruthy();
    expect(mocked.getRuns).toHaveBeenCalledWith(
      expect.objectContaining({ region: "eu-west-1", platform: "all", since: "1h" }));
  });

  it("expands an empty initial search once and respects a manual return to one hour", async () => {
    const user = userEvent.setup();
    mocked.getRuns.mockResolvedValueOnce([]);
    renderBrowser();
    await screen.findByText("producer");
    expect(mocked.getRuns).toHaveBeenLastCalledWith(expect.objectContaining({ since: "1d" }));
    mocked.getRuns.mockResolvedValueOnce([]);
    await user.selectOptions(screen.getByLabelText("Started"), "1h");
    await screen.findByText(/No runs match these filters/);
    expect(mocked.getRuns).toHaveBeenCalledTimes(3);
  });

  it("pages a stable snapshot, sorts before slicing and filters loaded names and IDs without AWS", async () => {
    const user = userEvent.setup();
    const rows = Array.from({ length: 27 }, (_, i) => ({
      ...runs[0], run_key: `00app__run${i}`, ref: `00app/run${i}`, name: `Job ${i}`,
      cluster_name: `Data ${i}`, ended_at: new Date(Date.parse(runs[0].started_at!) + i * 1000).toISOString(),
    }));
    mocked.getRuns.mockResolvedValueOnce(rows);
    renderBrowser();
    await screen.findByText("Showing 1–25 of 27");
    expect(screen.queryByText("Job 26")).toBeNull();
    await user.click(screen.getByRole("button", { name: "Page 2" }));
    expect(screen.getByText("Job 26")).toBeTruthy();
    await user.click(screen.getByRole("button", { name: "Duration" }));
    expect(screen.getByText("Showing 1–25 of 27")).toBeTruthy();
    expect(screen.getByRole("table").querySelector("tbody tr strong")?.textContent).toBe("Job 26");
    await user.selectOptions(screen.getByLabelText("Rows per page"), "10");
    expect(screen.getByText("Showing 1–10 of 27")).toBeTruthy();
    const search = screen.getByLabelText("Search executions");
    await user.type(search, "app/RUN25");
    expect(screen.getByText("Showing 1–1 of 1")).toBeTruthy();
    await user.clear(search);
    await user.type(search, "data 26");
    expect(screen.getByText("Job 26")).toBeTruthy();
    expect(mocked.getRuns).toHaveBeenCalledTimes(1);
  });

  it("requests older windows only on demand and keeps new executions separate until accepted", async () => {
    const user = userEvent.setup();
    renderBrowser();
    await screen.findByText("producer");
    mocked.getRuns.mockResolvedValueOnce(Object.assign([runs[0]], { older: "next" }));
    await user.selectOptions(screen.getByLabelText("Started"), "7d");
    expect(await screen.findByText("Showing 1–1 of 1 loaded")).toBeTruthy();
    expect(mocked.getRuns).toHaveBeenCalledTimes(2);
    await user.click(screen.getByRole("button", { name: "Load older executions" }));
    expect(mocked.getRuns).toHaveBeenLastCalledWith(expect.objectContaining({ window: true, older: "next", since: "7d" }));
    expect(await screen.findByText("Showing 1–2 of 2")).toBeTruthy();
    await user.click(screen.getByRole("button", { name: "Failed 1" }));
    expect(screen.queryByText("consumer")).toBeNull();
    await user.click(screen.getByRole("button", { name: "All 2" }));
    mocked.getRuns.mockResolvedValueOnce([{ ...runs[0], name: "New run", run_key: "00app__new" }]);
    await user.click(screen.getByText("Refresh"));
    expect(mocked.getRuns).toHaveBeenLastCalledWith(expect.objectContaining({ refresh: true }));
    expect(screen.queryByText("New run")).toBeNull();
    await user.click(await screen.findByText("Show latest"));
    expect(screen.getByText("New run")).toBeTruthy();
    expect(screen.queryByText("producer")).toBeNull();
  });

  it("finishes a background analysis after paging away without hijacking navigation", async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true });
    const user = userEvent.setup({ advanceTimers: vi.advanceTimersByTime });
    mocked.getRuns.mockResolvedValueOnce([runs[0], ...Array.from({ length: 25 }, (_, i) =>
      ({ ...runs[1], name: `Job ${i}`, run_key: `j-A__s-${i}` }))]);
    mocked.startAnalyze.mockResolvedValue({ job_id: "job4" });
    const job = { job_id: "job4", ref: runs[0].ref, progress: [], error: null, hint: null, kind: null };
    mocked.getJob.mockResolvedValueOnce({ ...job, status: "running", run_key: null })
      .mockResolvedValueOnce({ ...job, status: "done", run_key: runs[0].run_key });
    renderBrowser();
    await user.click(await screen.findByText("consumer"));
    await user.click(screen.getByRole("button", { name: "Analyse" }));
    await user.click(screen.getByText("Next"));
    await act(() => vi.advanceTimersByTimeAsync(1500));
    expect(screen.getByText("Showing 26–26 of 26")).toBeTruthy();
    expect(screen.getByRole("link", { name: /Open report/ })).toBeTruthy();
  });

  it("shows saved optimisations above discovery even when the baseline is outside the loaded window", async () => {
    const user = userEvent.setup();
    const baseline = "j-OLDER__s-OLD";
    mocked.getExperimentIndex.mockResolvedValue([baseline, "j-OTHER__s-OTHER"]);
    mocked.getExperimentHistory.mockResolvedValue({ records: [{
      id: "b4661754", run_key: baseline, scope: "execution", repo: "dca-data-classifier",
      branch: "release/3.0.0", status: "published", created_at: "2026-12-17T07:39:01Z", digest: "saved",
      diagnosis: "Repeated scans", rationale: "Reuse input", risk: "", usage: [], tag: null,
      diff: "--- a/Main.scala\n+++ b/Main.scala\n@@ -1 +1 @@\n-df.count()\n+df.cache().count()\n",
    }], origins: [] });
    render(<MemoryRouter><JobBrowser connection="qa" /></MemoryRouter>);
    const history = await screen.findByText(/Code optimisation history/);
    expect(history.compareDocumentPosition(screen.getByLabelText("Search executions")) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
    await user.click(history);
    const trial = await screen.findByText(/b4661754/);
    expect(mocked.getExperimentHistory).toHaveBeenCalledWith(baseline, "qa");
    expect(within(trial.closest("summary")!).getByText(/dca-data-classifier · release/)).toBeTruthy();
    await user.click(trial);
    await user.click(await screen.findByText("Reviewed diff"));
    expect(screen.getByText("-df.count()").className).toBe("removal");
    expect(screen.getByText("+df.cache().count()").className).toBe("addition");
    expect(screen.getByText("+++ b/Main.scala").className).toBe("file-header");
    await user.selectOptions(screen.getByLabelText("Baseline execution"), "j-OTHER__s-OTHER");
    expect(mocked.getExperimentHistory).toHaveBeenLastCalledWith("j-OTHER__s-OTHER", "qa");
    expect(mocked.getRuns).toHaveBeenCalledTimes(1);
  });

  it("asks only for temporary credentials before querying AWS", async () => {
    mocked.connect.mockResolvedValue({ connection: "first", account: "dev", regions: ["us-west-2"] });
    const user = userEvent.setup();
    render(<MemoryRouter><App /></MemoryRouter>);
    expect(mocked.getRuns).not.toHaveBeenCalled();
    await user.click(screen.getByLabelText("Paste credentials to connect"));
    await user.paste("synthetic block");
    expect(mocked.connect).toHaveBeenCalledWith("synthetic block");
    await screen.findByText("producer");
    expect(mocked.getRuns).toHaveBeenCalledWith(expect.objectContaining({ region: "us-west-2" }));
    expect(screen.queryByLabelText("Profile")).toBeNull();
  });

  it("keeps a report connected on reload, allows inline reconnect and forgets disconnected tabs", async () => {
    const user = userEvent.setup();
    const detail = deepDetail();
    mocked.getResult.mockResolvedValue(detail);
    mocked.connect.mockResolvedValueOnce({ connection: "first", account: "111", regions: ["us-west-2"] })
      .mockResolvedValueOnce({ connection: "second", account: "111", regions: ["us-west-2"] });
    const openReport = () => render(<MemoryRouter initialEntries={[`/runs/${detail.result.run_key}`]}><App /></MemoryRouter>);
    const first = openReport();
    await user.click(screen.getByLabelText("Paste credentials to connect"));
    await user.paste("synthetic block");
    await screen.findByText(/All runs/);
    expect(mocked.getExperimentHistory).toHaveBeenLastCalledWith(detail.result.run_key, "first");
    expect(JSON.stringify(sessionStorage)).not.toContain("synthetic block");
    first.unmount();
    const restored = openReport();
    await screen.findByText(/All runs/);
    expect(screen.queryByLabelText("Paste credentials to connect")).toBeNull();
    await waitFor(() => expect(mocked.getExperimentHistory).toHaveBeenCalledTimes(2));
    expect(mocked.getExperimentHistory).toHaveBeenLastCalledWith(detail.result.run_key, "first");
    expect(mocked.getRuns).not.toHaveBeenCalled();
    await user.click(screen.getByText("Reconnect"));
    await user.click(screen.getByLabelText("Paste credentials to connect"));
    await user.paste("new synthetic block");
    expect(mocked.getExperimentHistory).toHaveBeenLastCalledWith(detail.result.run_key, "second");
    await user.click(screen.getByText("Disconnect"));
    await screen.findByLabelText("Paste credentials to connect");
    restored.unmount();
    openReport();
    expect(screen.getByLabelText("Paste credentials to connect")).toBeTruthy();
    expect(screen.queryByText("Reconnect")).toBeNull();
  });

  it("keeps separate snapshots across report navigation, tab switches and reconnect", async () => {
    const user = userEvent.setup();
    mocked.getResult.mockResolvedValue(deepDetail());
    mocked.connect.mockResolvedValueOnce({ connection: "a", account: "111", regions: ["us-west-2"] })
      .mockResolvedValueOnce({ connection: "b", account: "222", regions: ["eu-central-1"] })
      .mockResolvedValueOnce({ connection: "c", account: "111", regions: ["us-west-2"] });
    render(<MemoryRouter><App /></MemoryRouter>);
    async function paste(name?: string) {
      if (name) await user.type(screen.getByLabelText("Environment name"), name);
      await user.click(screen.getByLabelText("Paste credentials to connect"));
      await user.paste("synthetic block");
      await screen.findByText("consumer");
    }
    await paste("Dev");
    await user.click(screen.getByText("producer"));
    await user.click(await screen.findByText(/All runs/));
    expect(mocked.getRuns).toHaveBeenCalledTimes(1);
    await user.click(screen.getByText("+ Environment"));
    await paste("QA");
    await user.click(screen.getByRole("button", { name: "Dev" }));
    expect(screen.getByText("AWS account: 111")).toBeTruthy();
    expect(mocked.getRuns).toHaveBeenCalledTimes(2);
    await user.click(screen.getByText("Refresh"));
    await user.click(screen.getByText("Reconnect"));
    await paste();
    expect(mocked.disconnect).toHaveBeenCalledWith("a");
    expect(mocked.getRuns.mock.calls.map(([p]) => p.connection)).toEqual(["a", "b", "a", "c"]);
  });

  it("returns from a report to the same page and local search in the active environment", async () => {
    const user = userEvent.setup();
    mocked.getResult.mockResolvedValue(deepDetail());
    mocked.connect.mockResolvedValue({ connection: "dev", account: "123", regions: ["us-west-2"] });
    const rows = Array.from({ length: 25 }, (_, i) => ({ ...runs[0], name: `producer ${i}`, run_key: `00app__run${i}` }));
    mocked.getRuns.mockResolvedValueOnce([...rows, ...runs]);
    render(<MemoryRouter><App /></MemoryRouter>);
    await user.click(screen.getByLabelText("Paste credentials to connect"));
    await user.paste("synthetic block");
    await user.type(await screen.findByLabelText("Search executions"), "producer");
    await user.click(screen.getByText("Next"));
    await user.click(screen.getByText("producer"));
    await user.click(await screen.findByText(/All runs/));
    expect(screen.getByText("Showing 26–26 of 26")).toBeTruthy();
    expect(screen.getByDisplayValue("producer")).toBeTruthy();
    expect(mocked.getRuns).toHaveBeenCalledTimes(1);
  });

  it("passes no profile when analysing a run", async () => {
    localStorage.setItem("emrscope.region", "");
    mocked.startAnalyze.mockResolvedValue({ job_id: "job4" });
    mocked.getJob.mockResolvedValue({
      job_id: "job4", ref: "00app/00run", status: "running", progress: [], run_key: null,
      error: null, hint: null, kind: null,
    });
    const user = userEvent.setup();
    renderBrowser();
    await screen.findByText("producer");
    expect(mocked.getRuns).toHaveBeenCalledTimes(1);
    expect(mocked.getRuns.mock.calls[0][0]).not.toHaveProperty("profile");
    expect(mocked.getRuns.mock.calls[0][0]).not.toHaveProperty("region");

    await user.click(screen.getByText("consumer"));
    await user.click(screen.getByRole("button", { name: "Analyse" }));
    expect(mocked.startAnalyze).toHaveBeenCalledWith({ ref: "00app/00run", refresh: false });
  });

  it("drops a remembered profile that is no longer configured", async () => {
    localStorage.setItem("emrscope.profile", "gone");
    renderBrowser();
    await screen.findByText("producer");
    expect(mocked.getRuns).toHaveBeenCalledTimes(1);
    expect(mocked.getRuns.mock.calls[0][0]).not.toHaveProperty("profile");
  });

  it("lets the user type a region, sending only complete ones", async () => {
    localStorage.setItem("emrscope.region", "");
    const user = userEvent.setup();
    renderBrowser();
    await screen.findByText("producer");
    const input = screen.getByLabelText("Region") as HTMLInputElement;
    expect(input.value).toBe("");
    await user.type(input, "eu-");
    expect(mocked.getRuns).toHaveBeenCalledTimes(1);
    await user.type(input, "west-2");
    await screen.findByText("producer");
    expect(mocked.getRuns).toHaveBeenLastCalledWith(expect.objectContaining({ region: "eu-west-2" }));
    expect(localStorage.getItem("emrscope.region")).toBe("eu-west-2");
  });

  it("shows a warning when one platform could not be listed", async () => {
    mocked.getRuns.mockResolvedValue(Object.assign([...runs], {
      warnings: ["serverless runs unavailable: ClientError: boom"],
    }));
    renderBrowser();
    expect(await screen.findByText("producer")).toBeTruthy();
    expect(screen.getByRole("status").textContent).toBe("serverless runs unavailable: ClientError: boom");
  });

  it("requests fresh credentials on expiry", async () => {
    localStorage.clear();
    mocked.getRuns.mockRejectedValue(new api.AuthRequiredError("aws sso login", "expired", 401));
    renderBrowser();
    const banner = await screen.findByRole("alert");
    expect(banner.textContent).toContain("paste fresh temporary AWS credentials");
  });

  it("opens the report when an analysed row is clicked", async () => {
    const user = userEvent.setup();
    renderBrowser();
    await user.click(await screen.findByText("producer"));
    expect(await screen.findByText("report page j-ABC__s-XYZ")).toBeTruthy();
  });

  it("analyses an unanalysed row, shows progress, then navigates", async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true });
    mocked.startAnalyze.mockResolvedValue({ job_id: "job1" });
    mocked.getJob
      .mockResolvedValueOnce({
        job_id: "job1", ref: "00app/00run", status: "running",
        progress: ["Describing 00app/00run"], run_key: null, error: null, hint: null, kind: null,
      })
      .mockResolvedValueOnce({
        job_id: "job1", ref: "00app/00run", status: "done",
        progress: ["Describing 00app/00run", "Running rules"], run_key: "00app__00run",
        error: null, hint: null, kind: null,
      });
    const user = userEvent.setup({ advanceTimers: vi.advanceTimersByTime });
    renderBrowser();

    await user.click(await screen.findByText("consumer"));
    await user.click(screen.getByRole("button", { name: "Analyse" }));
    expect(mocked.startAnalyze).toHaveBeenCalledWith(
      { ref: "00app/00run", region: "eu-west-1", refresh: false });
    expect(await screen.findByText("Describing 00app/00run")).toBeTruthy();
    expect(screen.queryByText(/report page/)).toBeNull();

    await act(() => vi.advanceTimersByTimeAsync(1500));
    expect(await screen.findByText("report page 00app__00run")).toBeTruthy();
    expect(mocked.getJob).toHaveBeenCalledTimes(2);
  });

  it("re-analyses an analysed row with refresh", async () => {
    mocked.startAnalyze.mockResolvedValue({ job_id: "job2" });
    mocked.getJob.mockResolvedValue({
      job_id: "job2", ref: "j-ABC/s-XYZ", status: "running", progress: [], run_key: null,
      error: null, hint: null, kind: null,
    });
    const user = userEvent.setup();
    renderBrowser();
    const row = (await screen.findByText("producer")).closest("tr")!;
    await user.click(within(row).getByRole("button", { name: "Re-analyse" }));
    expect(mocked.startAnalyze).toHaveBeenCalledWith(
      { ref: "j-ABC/s-XYZ", region: "eu-west-1", refresh: true });
    expect(await screen.findByText(/Starting analysis/)).toBeTruthy();
    expect(screen.queryByText(/report page/)).toBeNull();
  });

  it("filters rows by state on the client", async () => {
    const user = userEvent.setup();
    renderBrowser();
    await screen.findByText("producer");
    await user.selectOptions(screen.getByLabelText("State"), "FAILED");
    expect(screen.getByText("producer")).toBeTruthy();
    expect(screen.queryByText("consumer")).toBeNull();
  });

  it("refetches when the platform tab changes", async () => {
    const user = userEvent.setup();
    renderBrowser();
    await screen.findByText("producer");
    await user.click(screen.getByRole("tab", { name: "Serverless" }));
    await screen.findByText("producer");
    expect(mocked.getRuns).toHaveBeenLastCalledWith(
      expect.objectContaining({ platform: "serverless" }));
  });

  it("shows a permissions banner when access is denied", async () => {
    mocked.getRuns.mockRejectedValue(new api.AuthRequiredError("emrscope iam-policy", "denied", 403,
      "Access denied for ListClusters."));
    renderBrowser();
    const banner = await screen.findByRole("alert");
    expect(banner.textContent).toContain("emrscope iam-policy");
    expect(banner.textContent).not.toMatch(/SSO session expired/);
  });

  it("uses the banner logic for a job that fails with an auth kind", async () => {
    mocked.startAnalyze.mockResolvedValue({ job_id: "job3" });
    mocked.getJob.mockResolvedValue({
      job_id: "job3", ref: "00app/00run", status: "error", progress: [], run_key: null,
      error: "Access denied for GetJobRun.", hint: "emrscope iam-policy", kind: "denied",
    });
    const user = userEvent.setup();
    renderBrowser();
    await user.click(await screen.findByText("consumer"));
    await user.click(screen.getByRole("button", { name: "Analyse" }));
    const banner = await screen.findByRole("alert");
    expect(banner.textContent).toContain("emrscope iam-policy");
    expect(banner.textContent).not.toMatch(/SSO session expired/);
  });

  it("shows the configure hint when no credentials are set up", async () => {
    mocked.getRuns.mockRejectedValue(new api.AuthRequiredError("aws configure sso", "no_credentials", 401));
    renderBrowser();
    const banner = await screen.findByRole("alert");
    expect(banner.textContent).toContain("aws configure sso");
    expect(banner.textContent).not.toMatch(/SSO session expired/);
  });
});
