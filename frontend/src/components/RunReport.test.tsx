import { act, render, screen, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { MemoryRouter, Route, Routes } from "react-router";
import { beforeEach, describe, expect, it, vi } from "vitest";
import * as api from "../api";
import { deepDetail, EVENT_LOG_FIX, R006, reducedDetail, summaries, visualDetail } from "../test/fixtures";
import RunReport from "./RunReport";
import CopilotDiagnosis, { ChatProvider } from "./CopilotDiagnosis";

vi.mock("../api", async (importOriginal) => {
  const actual = await importOriginal<typeof import("../api")>();
  return { ...actual, getResult: vi.fn(), diagnoseRun: vi.fn(), previewEvidence: vi.fn(),
    chatRun: vi.fn(), previewChat: vi.fn(), getSourceBranches: vi.fn(), getSourceLinks: vi.fn(),
    getStageDetail: vi.fn(), getDeployedSource: vi.fn(), getSourceFiles: vi.fn(), getExperimentPreview: vi.fn(),
    experimentRequest: vi.fn(), getBuildProgress: vi.fn(), getAiModels: vi.fn(), getSettings: vi.fn(),
    searchRepos: vi.fn(),
    getExperimentHistory: vi.fn(), resumeTrial: vi.fn() };
});

const mocked = vi.mocked(api);
const settings = {
  ai_provider: "copilot" as const, source_owner: "example-org", repo_template: "app-{name}", component_tag: "app_component",
  regions: ["us-west-2", "eu-central-1"], fixture_regions: ["us-west-2"],
};
beforeEach(() => { mocked.getSettings.mockResolvedValue(settings); });

async function selectExperimentBranch(user: ReturnType<typeof userEvent.setup>, panel: ReturnType<typeof within>, execution = false) {
  if (!execution) await user.selectOptions(panel.getByLabelText("Optimisation scope"), "stage");
  const branch = { name: "release/3.0.0", sha: "a".repeat(40) };
  mocked.getSourceBranches.mockResolvedValueOnce([branch]);
  mocked.getSourceLinks.mockResolvedValueOnce({});
  mocked.getSourceFiles.mockResolvedValueOnce({});
  await user.click(panel.getByRole("button", { name: "Load branches" }));
  await user.selectOptions(await panel.findByLabelText("GitHub branch"), branch.name);
  await panel.findByLabelText(/Send execution metrics.*release\/3\.0\.0/);
}

function renderReport(runKey = "j-ABC__s-XYZ", connection?: string) {
  return render(
    <MemoryRouter initialEntries={[`/runs/${runKey}`]}>
      <ChatProvider environment="test">
        <Routes>
          <Route path="/runs/:runKey" element={<RunReport connection={connection} />} />
        </Routes>
      </ChatProvider>
    </MemoryRouter>,
  );
}

describe("RunReport", () => {
  beforeEach(() => {
    mocked.getExperimentHistory.mockResolvedValue({ records: [], origins: [] });
    mocked.getResult.mockResolvedValue(deepDetail());
    mocked.getAiModels.mockResolvedValue(["model-one", "model-two"]);
  });

  it("names Claude in the consent wording when that is the provider", async () => {
    mocked.getSettings.mockResolvedValue({ ...settings, ai_provider: "anthropic" });
    render(<ChatProvider environment="x"><CopilotDiagnosis runKey="k" analysedAt="t" /></ChatProvider>);
    expect(await screen.findByRole("button", { name: "Send metrics to Claude" })).toBeTruthy();
    expect(screen.queryByText(/Copilot/)).toBeNull();
  });
  it("only asks Copilot on demand and allows retry after an error", async () => {
    const user = userEvent.setup();
    mocked.diagnoseRun.mockRejectedValueOnce(new Error("Copilot unavailable"))
      .mockResolvedValueOnce({ diagnosis: "Check stage 14", evidence: { errors: 2 } });
    mocked.previewEvidence.mockResolvedValueOnce({ errors: 1 });
    renderReport();
    const button = await screen.findByRole("button", { name: "Send metrics to Copilot" });
    await user.click(screen.getByText("Preview evidence locally"));
    expect(await screen.findByText(/"errors": 1/)).toBeTruthy();
    expect(mocked.diagnoseRun).not.toHaveBeenCalled();
    await user.click(button);
    expect(await screen.findByText("Copilot unavailable")).toBeTruthy();
    await user.click(button);
    expect(await screen.findByText("Check stage 14")).toBeTruthy();
    expect(screen.getByText(/"errors": 2/)).toBeTruthy();
    expect(mocked.diagnoseRun).toHaveBeenCalledWith("j-ABC__s-XYZ", false);
  });

  it("requires explicit selection for stack traces", async () => {
    const user = userEvent.setup();
    mocked.diagnoseRun.mockResolvedValueOnce({ diagnosis: "Check cause", evidence: {} });
    renderReport();
    await user.click(await screen.findByLabelText(/Include error messages/));
    await user.click(screen.getByText("Send metrics and stack traces to Copilot"));
    expect(mocked.diagnoseRun).toHaveBeenCalledWith("j-ABC__s-XYZ", true);
  });

  it("previews a question locally, passes follow-ups and excludes trace-enabled replies", async () => {
    const user = userEvent.setup();
    mocked.previewChat.mockResolvedValue({ requested_stages: [42] });
    mocked.chatRun.mockResolvedValueOnce({ diagnosis: "Stage 42 skew", evidence: {} })
      .mockResolvedValueOnce({ diagnosis: "Trace answer", evidence: {} })
      .mockResolvedValueOnce({ diagnosis: "Try sampling", evidence: {} });
    renderReport();
    const box = await screen.findByLabelText("Ask Copilot");
    await user.type(box, "Stage 42?");
    await user.click(screen.getByText("Preview evidence locally"));
    expect(await screen.findByText(/requested_stages/)).toBeTruthy();
    expect(mocked.chatRun).not.toHaveBeenCalled();
    await user.click(screen.getByText("Send question"));
    await screen.findByText("Stage 42 skew");
    await user.click(screen.getByLabelText(/Include error messages/));
    await user.type(box, "What failed?");
    await user.click(screen.getByText("Ask with stack traces"));
    await screen.findByText("Trace answer");
    await user.click(screen.getByLabelText(/Include error messages/));
    await user.type(box, "How can I verify?");
    await user.click(screen.getByText("Send question"));
    await screen.findByText("Try sampling");
    expect(mocked.chatRun.mock.calls[2][1].history).toEqual([
      { question: "Stage 42?", answer: "Stage 42 skew", traces: false },
    ]);
    await user.click(screen.getByText("Clear chat"));
    expect(screen.queryByText("Stage 42 skew")).toBeNull();
  });

  it("restores a chat only for the same execution and analysis when switching reports", async () => {
    const user = userEvent.setup();
    const panel = (key: string, time: string) => (
      <ChatProvider environment="dev">
        <CopilotDiagnosis key={key} runKey={key} analysedAt={time} />
      </ChatProvider>
    );
    mocked.chatRun.mockResolvedValueOnce({ diagnosis: "First execution only", evidence: {} });
    const { rerender } = render(panel("first", "t1"));
    await user.type(await screen.findByLabelText("Ask Copilot"), "What changed?");
    await user.click(screen.getByText("Send question"));
    await screen.findByText("First execution only");
    rerender(panel("second", "t1"));
    expect(screen.queryByText("First execution only")).toBeNull();
    rerender(panel("first", "t1"));
    expect(screen.getByText("First execution only")).toBeTruthy();
    rerender(panel("first", "t2"));
    expect(screen.queryByText("First execution only")).toBeNull();
  });

  it("shows the failure root cause, recommendations and merged config", async () => {
    renderReport();
    const rootCause = await screen.findByRole("region", { name: "Failure evidence" });
    expect(within(rootCause).getByText("Driver result size limit exceeded")).toBeTruthy();
    expect(within(rootCause).getByText(/Total size of serialized results/).tagName).toBe("CODE");
    expect(screen.getByText(/Enable dynamic allocation or raise spark.executor.instances/))
      .toBeTruthy();
    await userEvent.click(screen.getByRole("tab", { name: "Configuration" }));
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
    await user.click(await screen.findByRole("tab", { name: "Configuration" }));
    await user.click(await screen.findByRole("button", { name: "Copy" }));
    expect(writeText).toHaveBeenCalledWith(screen.getByLabelText("spark-defaults").textContent);
    expect(await screen.findByRole("button", { name: "Copied" })).toBeTruthy();
  });

  it("shows the header and groups findings by severity", async () => {
    renderReport();
    const header = await screen.findByRole("region", { name: "Run summary" });
    expect(screen.getByRole("heading", { name: "producer" })).toBeTruthy();
    expect(within(header).getByText("3.5.1")).toBeTruthy();
    expect(screen.getByText("Deep")).toBeTruthy();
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
    await userEvent.click(await screen.findByRole("button", { name: "Explore timeline and task distribution" }));
    expect(await screen.findByRole("region", { name: "Charts" })).toBeTruthy();
    expect(screen.getByRole("heading", { name: "Stage timeline" })).toBeTruthy();
  });

  it("hides charts without data and shows the doctor fix", async () => {
    mocked.getResult.mockResolvedValue(reducedDetail());
    renderReport();
    const reduced = await screen.findByRole("region", { name: "Spark metrics unavailable" });
    expect(within(reduced).getByText(EVENT_LOG_FIX)).toBeTruthy();
    expect(within(reduced).getByText("emrscope doctor j-ABC/s-XYZ")).toBeTruthy();
    expect(screen.getByText("Partial")).toBeTruthy();
    expect(screen.queryByRole("region", { name: "Charts" })).toBeNull();
    expect(screen.queryByRole("region", { name: "Run overview charts" })).toBeNull();
    expect(screen.queryByRole("region", { name: "Failure evidence" })).toBeNull();
    expect(screen.queryByRole("button", { name: "Explore timeline and task distribution" })).toBeNull();
  });

  it("charts available log counts and resource usage without Spark events", async () => {
    const detail = reducedDetail();
    detail.result.run.details = {
      driver_streams: { stderr: { duplicate_cache: 230 } },
      total: { storageGBHour: 0.211 }, billed: { storageGBHour: 0 },
    };
    mocked.getResult.mockResolvedValue(detail);
    renderReport();
    const overview = within(await screen.findByRole("region", { name: "Run overview charts" }));
    expect(overview.getByText("230")).toBeTruthy();
    expect(overview.getByText("0.211")).toBeTruthy();
    expect(overview.getByText("0")).toBeTruthy();
    expect(overview.queryByText("Error lines")).toBeNull();
    expect(screen.queryByText("Stage timeline")).toBeNull();
  });

  it("previews only on request and estimates replay without reloading on tab changes", async () => {
    const user = userEvent.setup();
    const detail = visualDetail();
    detail.result.run.state = "COMPLETED";
    detail.result.run.name = "Classifier";
    mocked.getResult.mockResolvedValue(detail);
    mocked.getExperimentPreview.mockResolvedValue({
      cluster: { id: "j-ABC", step: "s-XYZ", release: "emr-7.2.0", hours: 0.5, capacity: [], region: "us-west-2" },
      submission: { jar: "shared.jar", main_class: "Main", environment: "qa", parameters: {}, spark_overrides: {} },
      runs: [{ variant: "baseline", jar: "base.jar", output: "baseline/" },
        { variant: "candidate", jar: "candidate.jar", output: "candidate/" }],
      current_object: {}, warnings: ["Check the original build."],
    });
    renderReport(detail.result.run_key, "qa-tab");
    await screen.findByRole("region", { name: "Spark experiment" });
    expect(screen.queryByRole("tab", { name: "Experiment" })).toBeNull();
    expect(mocked.getExperimentPreview).not.toHaveBeenCalled();
    await user.click(screen.getByRole("button", { name: "Preview experiment" }));
    expect(mocked.getExperimentPreview).toHaveBeenCalledWith(detail.result.run_key, detail.result.analysed_at, "qa-tab", "us-west-2");
    expect(await screen.findByText("Check the original build.")).toBeTruthy();
    await user.type(screen.getByLabelText(/EC2 \+ EMR per cluster/), "12");
    await user.type(screen.getByLabelText(/Proposed timeout/), "45");
    await user.click(screen.getByRole("tab", { name: "Configuration" }));
    await user.click(screen.getByRole("tab", { name: "Overview" }));
    expect(screen.getByText(/One cluster for 45 min: \$9.00/)).toBeTruthy();
    expect(mocked.getExperimentPreview).toHaveBeenCalledTimes(1);
  });

  it("defaults to the entire execution and creates one diff only for selected opportunities", async () => {
    const user = userEvent.setup();
    const detail = visualDetail();
    detail.result.run.state = "COMPLETED";
    detail.result.run.name = "Producer";
    mocked.getResult.mockResolvedValue(detail);
    const option = { title: "Reuse scan", evidence: "Repeated scan", impact: "Less I/O", risk: "Memory",
      confidence: "medium" as const, stage_ids: [0, 1], paths: ["Read.scala", "Main.scala"] };
    const result = { scope: "execution" as const, diagnosis: "Repeated work", tag: null, usage: [],
      risk: "memory", rationale: "reuse" };
    mocked.experimentRequest.mockResolvedValueOnce({ ...result, analysis_id: "ranking",
      ranking_warning: "Skipped 'Unknown stage': stage IDs outside the hotspots: 999.",
      recommendations: [option, { ...option, title: "Reduce shuffle" }] })
      .mockResolvedValueOnce({ ...result, id: "test", diff: "--- a/Read.scala\n--- a/Main.scala", stage_id: 0,
        recommendations: [option] });
    renderReport(detail.result.run_key, "qa");
    const panel = within(await screen.findByRole("region", { name: "Spark experiment" }));
    expect(panel.queryByLabelText("Stage to investigate")).toBeNull();
    await selectExperimentBranch(user, panel, true);
    await user.click(panel.getByLabelText(/Send execution metrics.*across the repository/));
    await user.click(panel.getByRole("button", { name: /Analyse execution/ }));
    expect(mocked.experimentRequest.mock.lastCall?.[4].scope).toBe("execution");
    expect(mocked.experimentRequest.mock.lastCall?.[4].stage_id).toBeUndefined();
    const generate = await panel.findByRole("button", { name: /Generate reviewed diff/ });
    expect(panel.getByText(/Skipped 'Unknown stage'/)).toBeTruthy();
    expect(generate.hasAttribute("disabled")).toBe(true);
    await user.click(panel.getByLabelText(/Reuse scan/));
    await user.click(generate);
    expect(mocked.experimentRequest.mock.lastCall?.[4]).toMatchObject({ analysis_id: "ranking", selected: [0] });
    expect(await panel.findByRole("button", { name: /Approve diff/ })).toBeTruthy();
    expect(panel.queryByText(/Reduce shuffle/)).toBeNull();
  });

  it.each([false, true])("requires separate source, diff, launch and draft approvals (serverless=%s)", async serverless => {
    const user = userEvent.setup();
    const detail = visualDetail();
    detail.result.run.state = serverless ? "SUCCESS" : "COMPLETED";
    if (serverless) {
      detail.result.run.ref = { platform: "serverless", container_id: "00app", run_id: "00run" };
      detail.result.run_key = "00app__00run";
    }
    detail.result.run.name = "Producer";
    detail.result.run.tags = { app_component: "Producer" };
    detail.result.run.details.region = "eu-central-1";
    mocked.getResult.mockResolvedValue(detail);
    const plan: api.ExperimentPlan = {
      mode: serverless ? "serverless" : "replace", production: true, approval: "approved-plan",
      omitted_runner_fields: serverless ? [] : ["runner JAR", "runner properties"],
      runs: [], current_object: {}, warnings: [],
      cluster: { id: serverless ? "00app" : "j-ABC", step: serverless ? "00run" : "s-XYZ",
        state: serverless ? "STARTED" : "TERMINATED", region: "eu-central-1",
        capacity: [], hours: null, release: "emr-7.2.0" },
      submission: { jar: "shared.jar", main_class: "Main", environment: "prod-euc1", parameters: {}, spark_overrides: {} },
    };
    mocked.experimentRequest
      .mockResolvedValueOnce({ id: "trial", stage_id: 0, digest: "reviewed", diagnosis: "Repeated scan",
        risk: "Audit counts", tag: null, repo: "app-producer", branch: "release/3.0.0",
        rationale: "Avoid repeated reads", usage: [], diff: "-count()" })
      .mockResolvedValueOnce({ checksum: "built", progress: {
        builder: "local", state: "succeeded", elapsed_s: 10, lines: ["00:10  Candidate JAR verified"],
      } })
      .mockResolvedValueOnce({ ...plan, blockers: ["Missing JAR identity"] })
      .mockResolvedValueOnce(plan)
      .mockResolvedValueOnce({ cluster_id: "j-NEW", status: "running" })
      .mockResolvedValueOnce({ cluster_id: serverless ? "00app" : "j-NEW", job_id: serverless ? "00new" : undefined,
        status: "completed", baseline_s: 80, candidate_s: 60,
        cost_estimate: { baseline: 3.5, candidate: 4, basis: "Regional AWS pricing" },
        metrics: [{ tasks: 200, jobs: 1, failed_tasks: 0, billed_vCPUHour: 1.25 },
          { tasks: 100, jobs: 1, failed_tasks: 1, billed_vCPUHour: 1 }] })
      .mockResolvedValueOnce({ url: "https://github.com/example/pull/1" });
    renderReport(detail.result.run_key, "qa");
    const panel = within(await screen.findByRole("region", { name: "Spark experiment" }));
    const progress = within(panel.getByRole("navigation", { name: "Experiment progress" }));
    expect(progress.getByRole("button", { name: "Compare" }).hasAttribute("disabled")).toBe(true);
    await selectExperimentBranch(user, panel);
    const models = panel.getByRole("combobox", { name: "Copilot model ID" });
    await user.selectOptions(models, await panel.findByRole("option", { name: "model-two" }));
    const propose = panel.getByRole("button", { name: /Diagnose and propose/ });
    await user.click(propose);
    expect(panel.getByRole("alert").textContent).toContain("Nothing was sent");
    expect(mocked.experimentRequest).not.toHaveBeenCalled();
    await user.click(panel.getByLabelText(/Send execution metrics/));
    expect(panel.queryByRole("alert")).toBeNull();
    await user.click(propose);
    expect(mocked.experimentRequest.mock.lastCall?.[4].model).toBe("model-two");
    expect(mocked.experimentRequest.mock.lastCall?.[4].source).toMatchObject({ repo: "app-producer" });
    expect(await panel.findByText(/Next: review the diff/)).toBeTruthy();
    expect(panel.queryByRole("button", { name: /Generate another proposal|Diagnose and propose/ })).toBeNull();
    expect(panel.queryByLabelText(/Send execution metrics/)).toBeNull();
    await user.click(await panel.findByRole("button", { name: /Approve diff and run local/ }));
    expect(mocked.experimentRequest.mock.lastCall?.[4]).toEqual({ builder: "local", region: "eu-central-1" });
    await user.type(await panel.findByLabelText(/Experiment deadline/), "30");
    await user.click(panel.getByRole("button", { name: /Check launch/ }));
    const name = serverless ? /Run candidate on Serverless/ : /Create replacement cluster/;
    expect((await panel.findByRole("alert")).textContent).toContain("Missing JAR identity");
    expect(panel.getByRole("button", { name }).hasAttribute("disabled")).toBe(true);
    await user.click(panel.getByRole("button", { name: /Check launch/ }));
    const launch = await panel.findByRole("button", { name });
    if (serverless) expect(panel.queryByLabelText(/EC2 \+ EMR/)).toBeNull();
    expect(launch.hasAttribute("disabled")).toBe(true);
    await user.click(panel.getByLabelText(/I verified/));
    expect(launch.hasAttribute("disabled")).toBe(true);
    await user.type(panel.getByLabelText(/Production replay/), "prod-euc1");
    if (!serverless) {
      expect(launch.hasAttribute("disabled")).toBe(true);
      await user.click(panel.getByLabelText(/I approve direct Spark submission/));
    }
    await user.click(launch);
    expect(mocked.experimentRequest).toHaveBeenLastCalledWith(detail.result.run_key, "qa", "launch",
      expect.objectContaining({ digest: "reviewed" }), { minutes: 30, approval: "approved-plan",
        safe_replay: true, controlled: false, production: "prod-euc1", direct_submit: serverless ? undefined : true });
    await user.click(await panel.findByRole("button", { name: /Refresh experiment/ }));
    expect(await panel.findByText(serverless ? "-25.0% execution time" : "-25.0% step time")).toBeTruthy();
    const summary = within(panel.getByRole("region", { name: "Trial outcome" }));
    expect(summary.getByText("Not verified")).toBeTruthy();
    expect(summary.getByText("+14.3%")).toBeTruthy();
    const compare = progress.getByRole("button", { name: "Compare" });
    await user.click(compare);
    expect(document.activeElement?.id).toBe(compare.getAttribute("aria-controls"));
    const table = within(panel.getByRole("table", { name: "Experiment comparison" }));
    expect(table.getByRole("row", { name: /From zero regression/ })).toBeTruthy();
    expect(table.getByRole("row", { name: /80s 60s -25.0% improvement/ })).toBeTruthy();
    expect(table.queryByText("Jobs")).toBeNull();
    await user.click(panel.getByRole("button", { name: "Show 1 unchanged metric" }));
    expect(table.getByText("Jobs")).toBeTruthy();
    await user.click(panel.getByRole("button", { name: "Hide 1 unchanged metric" }));
    expect(table.queryByText("Jobs")).toBeNull();
    if (serverless) {
      expect(panel.getByText("Billed vCPU-hours")).toBeTruthy();
      expect(panel.getByText("-20.0%")).toBeTruthy();
    }
    expect(panel.getByText("-50.0%")).toBeTruthy();
    const publish = panel.getByRole("button", { name: /create draft PR to app-producer \/ release\/3.0.0/ });
    expect(panel.getByText("3.5 (est.)")).toBeTruthy();
    expect(panel.getByText(/mark unchecked items as not verified/)).toBeTruthy();
    expect(publish.hasAttribute("disabled")).toBe(false);
    if (serverless) {
      await user.type(panel.getByLabelText(/Baseline compute/), "3");
      expect(summary.getByText("3 (manual) → 4 (est.)")).toBeTruthy();
      await user.type(panel.getByLabelText(/Candidate compute/), "4");
      await user.click(panel.getByLabelText(/I verified comparable/));
      await user.click(panel.getByLabelText(/I verified equivalent/));
      expect(summary.getByText("Manually verified")).toBeTruthy();
    }
    await user.click(publish);
    expect(mocked.experimentRequest.mock.lastCall?.[4]).toMatchObject({
      baseline_cost: serverless ? 3 : null, candidate_cost: serverless ? 4 : null,
      inputs_verified: serverless, outputs_verified: serverless });
    const draft = await summary.findByRole("link", { name: /Open draft PR/ });
    await user.click(progress.getByRole("button", { name: "Draft PR" }));
    expect(document.activeElement).toBe(draft);
    localStorage.removeItem(`experiment:${detail.result.run_key}`);
  });

  it("recovers a partial candidate in expanded history without opening or resubmitting the trial", async () => {
    const user = userEvent.setup();
    const detail = visualDetail();
    detail.result.run.state = "COMPLETED";
    const key = detail.result.run_key;
    const comparison: api.Comparison = { cluster_id: "j-NEW", status: "completed", candidate_s: 60, baseline_s: 80,
      run_keys: [key, "j-NEW__s-NEW"], analysis: ["ready", "partial"], metrics: [{ tasks: 100 }, null] };
    const record: api.ExperimentRecord = { id: "9aee3166", run_key: key, stage_id: 56, status: "completed",
      created_at: "2026-12-17T07:39:01Z", monitor_only: true, submitted: true, legacy: true, digest: "reviewed",
      diagnosis: "", risk: "", rationale: "", usage: [], tag: null, comparison };
    mocked.getResult.mockResolvedValue(detail);
    mocked.getExperimentHistory.mockResolvedValue({ records: [record], origins: [] });
    mocked.experimentRequest.mockResolvedValueOnce({ ...comparison, analysis: ["ready", "pending"] })
      .mockResolvedValueOnce({ ...comparison, analysis: ["ready", "ready"], metrics: [{ tasks: 100 }, { tasks: 42 }] });
    renderReport(key, "qa");
    const history = within(await screen.findByRole("region", { name: "Experiment history" }));
    await user.click(history.getByText(/9aee3166/));
    const metrics = within(await history.findByRole("table", { name: "Experiment comparison" }));
    expect(metrics.getByRole("row", { name: "Tasks 100 — —" })).toBeTruthy();
    vi.useFakeTimers({ shouldAdvanceTime: true });
    try {
      await user.click(history.getByRole("button", { name: "Retry Spark analysis" }));
      expect(history.getByText(/Collecting Spark metrics/)).toBeTruthy();
      expect(mocked.experimentRequest).toHaveBeenCalledWith(key, "qa", "refresh", record, {});
      expect(mocked.resumeTrial).not.toHaveBeenCalled();
      await act(() => vi.advanceTimersByTimeAsync(5100));
    } finally {
      vi.useRealTimers();
    }
    expect(history.getByText("-58.0%")).toBeTruthy();
    expect(mocked.experimentRequest.mock.calls.map(call => call[2])).toEqual(["refresh", "status"]);
  });

  it("reopens a partial replay, retries only Spark analysis and saves an independent review", async () => {
    const user = userEvent.setup();
    const detail = visualDetail();
    detail.result.run.state = "COMPLETED";
    const key = detail.result.run_key;
    mocked.getResult.mockResolvedValue(detail);
    const record: api.ExperimentRecord = {
      id: "trial001", run_key: key, stage_id: 0, status: "completed", created_at: "2026-12-17T07:39:01Z",
      monitor_only: true, submitted: true, diagnosis: "Previous replay", risk: "", rationale: "", digest: "reviewed",
      usage: [], tag: null, comparison: { cluster_id: "j-NEW", status: "completed", candidate_s: 60, baseline_s: 80,
        run_keys: [key, "j-NEW__s-NEW"], analysis: ["ready", "partial"] },
    };
    mocked.getExperimentHistory.mockResolvedValue({ records: [record], origins: [] });
    mocked.resumeTrial.mockResolvedValue(record);
    mocked.experimentRequest.mockResolvedValueOnce({ ...record.comparison!, analysis: ["ready", "ready"],
      stage_impact: { confidence: "possible", reason: "Matching method", baseline: { stage_id: 0, tasks: 32 },
        metrics: { stage_id: 8, tasks: 12 } } })
      .mockResolvedValueOnce({ notes: "different inputs", inputs_verified: false, outputs_verified: false,
        outcome: "inconclusive", baseline_cost: null, candidate_cost: null });
    renderReport(key, "qa");
    const history = within(await screen.findByRole("region", { name: "Experiment history" }));
    await user.click(history.getByText(/trial001/));
    expect(history.getByRole("link", { name: /Candidate/ }).getAttribute("href")).toBe("/runs/j-NEW__s-NEW");
    await user.click(history.getByRole("button", { name: "Open experiment" }));
    const panel = within(screen.getByRole("region", { name: "Spark experiment" }));
    const draft = panel.getByRole("button", { name: "Draft PR" });
    expect(draft.hasAttribute("disabled")).toBe(true);
    expect(draft.hasAttribute("aria-controls")).toBe(false);
    await user.click(await panel.findByRole("button", { name: "Retry Spark analysis" }));
    expect(mocked.experimentRequest.mock.lastCall?.[2]).toBe("refresh");
    const stage = await panel.findByText(/Stage comparison 0/);
    expect(stage.closest("details")?.open).toBe(false);
    await user.click(stage);
    expect((await panel.findByRole("table", { name: "Stage comparison" })).textContent).toContain("-62.5%");
    await user.type(panel.getByLabelText("Private reviewer notes"), "different inputs");
    await user.click(panel.getByRole("button", { name: "Save review" }));
    expect(await panel.findByText("Review saved locally.")).toBeTruthy();
    expect(mocked.experimentRequest.mock.lastCall?.[4]).toMatchObject({ notes: "different inputs" });
    expect(panel.queryByRole("button", { name: /create draft PR/ })).toBeNull();
    const confirm = vi.spyOn(window, "confirm").mockReturnValueOnce(true);
    mocked.experimentRequest.mockResolvedValueOnce({ deleted: true });
    mocked.getExperimentHistory.mockResolvedValue({ records: [], origins: [] });
    await user.click(history.getByRole("button", { name: "Delete local record" }));
    expect(mocked.experimentRequest.mock.lastCall?.[2]).toBe("delete");
    confirm.mockRestore();
  });

  it("shows live Maven progress before the build finishes and keeps the final log on failure", async () => {
    const user = userEvent.setup();
    const detail = visualDetail();
    detail.result.run.state = "COMPLETED";
    mocked.getResult.mockResolvedValue(detail);
    let fail!: (e: Error) => void;
    mocked.experimentRequest.mockResolvedValueOnce({
      id: "building", stage_id: 0, digest: "digest", tag: null, diagnosis: "Scan", rationale: "Count",
      risk: "Check", usage: [], diff: "-count()",
    }).mockReturnValueOnce(new Promise((_, reject) => { fail = reject; }));
    mocked.getBuildProgress.mockResolvedValue({ checksum: null, progress: {
      builder: "local", state: "running", elapsed_s: 2, lines: ["00:02  Compiling sources"],
    } });
    renderReport(detail.result.run_key, "qa");
    const panel = within(await screen.findByRole("region", { name: "Spark experiment" }));
    await selectExperimentBranch(user, panel);
    await user.click(panel.getByLabelText(/Send execution metrics/));
    await user.click(panel.getByRole("button", { name: /Diagnose and propose/ }));
    await user.click(await panel.findByRole("button", { name: /Approve diff and run local/ }));
    expect(panel.getByRole("progressbar", { name: /Maven build/ })).toBeTruthy();
    expect(await panel.findByText(/Compiling sources/)).toBeTruthy();
    expect(panel.queryByText(/Working…/)).toBeNull();
    mocked.getBuildProgress.mockResolvedValue({ checksum: null, progress: {
      builder: "local", state: "failed", elapsed_s: 5, lines: ["00:05  Compilation failed"],
    } });
    fail(new Error("Maven exited with code 1"));
    expect(await panel.findByText(/Compilation failed/)).toBeTruthy();
    expect(panel.getByRole("alert").textContent).toContain("Maven exited");
    expect(panel.queryByRole("progressbar")).toBeNull();
    localStorage.removeItem(`experiment:${detail.result.run_key}`);
  });

  it("prioritises a tiny-task shuffle writer and distinguishes a local experiment from Copilot advice", async () => {
    const user = userEvent.setup();
    const detail = visualDetail();
    detail.result.run.state = "COMPLETED";
    detail.result.run.name = "Classifier";
    const data = summaries();
    data.stages[0].name = "save at Other.scala:22";
    data.stages[1].shuffle_write_bytes = 100;
    data.stages[1].app_frames = [{ file: "Writer.scala", line: 4, method: "write", class: "Writer" }];
    detail.result.summaries = data;
    detail.result.findings = [{ ...R006, rule_id: "S004", stage_id: 1 }];
    mocked.getResult.mockResolvedValue(detail);
    mocked.experimentRequest.mockResolvedValueOnce({
      id: "local", digest: "digest", stage_id: 1, tag: "v1", usage: [], diagnosis: "Attribution uncertain.",
      local_experiment: true, rationale: "Group inputs", risk: "Skew", diff: "+  .coalesce(n)",
    });
    renderReport(detail.result.run_key, "qa");
    const panel = within(await screen.findByRole("region", { name: "Spark experiment" }));
    await selectExperimentBranch(user, panel);
    await user.click(panel.getByLabelText(/Send execution metrics.*stage 1/));
    await user.click(panel.getByRole("button", { name: /Diagnose and propose/ }));
    expect(await panel.findByText(/not proposed by Copilot/)).toBeTruthy();
    expect(panel.getByText("Attribution uncertain.")).toBeTruthy();
    expect(panel.getByRole("button", { name: /Approve diff/ })).toBeTruthy();
    localStorage.removeItem(`experiment:${detail.result.run_key}`);
  });

  it("shows pending diagnosis, failure and a diagnosis-only retry for stage zero", async () => {
    const user = userEvent.setup();
    const detail = visualDetail();
    detail.result.run.state = "COMPLETED";
    detail.result.run.name = "Classifier";
    mocked.getResult.mockResolvedValue(detail);
    let fail!: (reason: Error) => void;
    mocked.experimentRequest.mockReturnValueOnce(new Promise((_, reject) => { fail = reject; }))
      .mockResolvedValueOnce({ stage_id: 0, diagnosis: "No reliable attribution", tag: "v1",
        usage: [], risk: "", rationale: "" });
    renderReport(detail.result.run_key, "qa");
    const panel = within(await screen.findByRole("region", { name: "Spark experiment" }));
    await selectExperimentBranch(user, panel);
    await user.click(panel.getByLabelText(/Send execution metrics/));
    const propose = panel.getByRole("button", { name: /Diagnose and propose/ });
    await user.click(propose);
    expect(panel.getByText(/Diagnosing stage 0 ·/)).toBeTruthy();
    expect(propose.hasAttribute("disabled")).toBe(true);
    fail(new Error("Copilot unavailable"));
    expect((await panel.findByRole("alert")).textContent).toContain("Copilot unavailable");
    await user.click(propose);
    expect(await panel.findByText(/Diagnosis complete. No code change to build/)).toBeTruthy();
    expect(panel.getByText("No reliable attribution")).toBeTruthy();
    expect(panel.queryByRole("button", { name: /Approve diff/ })).toBeNull();
  });

  it("requires a selected branch even when the deployed tag is missing", async () => {
    const user = userEvent.setup();
    const detail = visualDetail();
    detail.result.run.state = "COMPLETED";
    detail.result.run.name = "Classifier";
    detail.result.run.tags = { app_component: "Classifier" };
    mocked.getResult.mockResolvedValue(detail);
    const missing = new api.ApiError("No tag v3.0.0 in app-classifier", 404, null, null);
    const branch = { name: "release/3.0.0", sha: "b".repeat(40) };
    mocked.getDeployedSource.mockRejectedValueOnce(missing);
    mocked.getSourceBranches.mockResolvedValueOnce([branch]);
    mocked.getSourceLinks.mockResolvedValueOnce({});
    mocked.getSourceFiles.mockResolvedValueOnce({});
    mocked.experimentRequest.mockResolvedValueOnce({
      stage_id: 0, diagnosis: "No safe edit", tag: null, branch: branch.name, build_sha: branch.sha,
      usage: [], risk: "", rationale: "",
    });
    renderReport(detail.result.run_key, "qa");
    const panel = within(await screen.findByRole("region", { name: "Spark experiment" }));
    await user.selectOptions(panel.getByLabelText("Optimisation scope"), "stage");
    const propose = panel.getByRole("button", { name: /Diagnose and propose/ });
    await user.click(panel.getByLabelText(/Send execution metrics/));
    await user.click(propose);
    const load = await panel.findByRole("button", { name: "Load branches" });
    expect(load.closest("details")?.open).toBe(true);
    await user.click(load);
    await user.selectOptions(await panel.findByLabelText("GitHub branch"), branch.name);
    const consent = await panel.findByLabelText<HTMLInputElement>(/Send execution metrics.*release\/3\.0\.0/);
    expect(consent.checked).toBe(false);
    await user.click(consent);
    await user.click(propose);
    expect(mocked.experimentRequest.mock.lastCall?.[4].source).toEqual({ ...branch, commit_source: "branch", repo: "app-classifier" });
    expect(await panel.findByText(/verified against the deployed JAR/)).toBeTruthy();
  });

  it("shows tiles, the run timeline, finding charts and tabs when summaries exist", async () => {
    const user = userEvent.setup();
    mocked.getResult.mockResolvedValue(visualDetail());
    renderReport();
    expect(await screen.findByRole("region", { name: "Run health" })).toBeTruthy();
    expect(screen.getByRole("heading", { name: "Run timeline" })).toBeTruthy();
    expect(screen.getByRole("figure", { name: "Tasks against slots" })).toBeTruthy();
    await user.click(screen.getByRole("button", { name: "Hide Copilot" }));
    await user.click(screen.getByRole("button", { name: "Explore timeline and task distribution" }));
    expect(screen.getByRole("heading", { name: "Stage timeline" })).toBeTruthy();
    expect(screen.getByRole("heading", { name: "Running tasks and executors" })).toBeTruthy();
    await user.selectOptions(screen.getByLabelText("Zoom to stage"), "0");
    expect(screen.getByText(/Stage 0: 1 stage in this window/)).toBeTruthy();
    await user.click(screen.getByRole("button", { name: "Reset zoom" }));
    expect(screen.queryByRole("complementary", { name: "Copilot" })).toBeNull();
    const tabs = screen.getByRole("tablist", { name: "Run detail" });
    expect(within(tabs).getAllByRole("tab").map((t) => t.textContent))
      .toEqual(["Overview", "Jobs & Stages", "Executors", "Configuration"]);
    await user.click(within(tabs).getByRole("tab", { name: "Jobs & Stages" }));
    await user.click(screen.getByRole("button", { name: "Show stages for job 1" }));
    expect(screen.queryByRole("button", { name: "Stage 0 detail" })).toBeNull();
    expect(screen.getByRole("button", { name: "Stage 2 detail" })).toBeTruthy();
    await user.click(screen.getByRole("button", { name: "Show all stages" }));
    expect(screen.getByRole("button", { name: "Stage 0 detail" })).toBeTruthy();
    await user.click(within(tabs).getByRole("tab", { name: "Executors" }));
    expect(screen.getByRole("table", { name: "Executors" })).toBeTruthy();
  });

  it("searches the owner's repositories and only uses the one picked", async () => {
    const user = userEvent.setup();
    const detail = visualDetail();
    detail.result.run.name = "Nightly ETL";
    mocked.getResult.mockResolvedValue(detail);
    mocked.searchRepos.mockResolvedValue(["etl-jobs", "nightly-etl"]);
    renderReport();
    await user.click(await screen.findByRole("tab", { name: "Jobs & Stages" }));
    const input = screen.getByLabelText<HTMLInputElement>("Repository");
    await user.click(screen.getByRole("button", { name: "Search repositories" }));
    const picker = await screen.findByLabelText("Matching repositories");
    expect(input.value).toBe("app-nightly-etl");
    await user.selectOptions(picker, "etl-jobs");
    expect(input.value).toBe("etl-jobs");
  });

  it.each([
    ["Merger", "producer", "app-merger"],
    ["", "Nightly ETL-2.4.0", "app-nightly-etl"],
    ["exporter", "unmapped", "app-exporter"],
  ])("infers the repository from tag %s or run %s", async (tag, name, expected) => {
    const user = userEvent.setup();
    const detail = visualDetail();
    detail.result.run.tags = { app_component: tag };
    detail.result.run.name = name;
    mocked.getResult.mockResolvedValue(detail);
    renderReport();
    await user.click(await screen.findByRole("tab", { name: "Jobs & Stages" }));
    expect(screen.getByLabelText<HTMLInputElement>("Repository").value).toBe(expected);
  });

  it("maps the selected artifact branch to stage links and keeps the pin across tabs", async () => {
    const user = userEvent.setup();
    const sha = "a".repeat(40);
    const href = `https://github.com/example-org/app-producer/blob/${sha}/job.py#L10`;
    mocked.getResult.mockResolvedValue(visualDetail());
    mocked.getSourceBranches.mockResolvedValue([{ name: "release/qa", sha }]);
    mocked.getSourceLinks.mockResolvedValue({ 0: href });
    renderReport();
    await user.click(await screen.findByRole("tab", { name: "Jobs & Stages" }));
    expect(mocked.getSourceBranches).not.toHaveBeenCalled();
    await user.click(screen.getByText("Load branches"));
    expect(mocked.getSourceBranches).toHaveBeenCalledWith("app-producer");
    await user.selectOptions(await screen.findByLabelText("GitHub branch"), "release/qa");
    expect(mocked.getSourceLinks).toHaveBeenCalledWith("j-ABC__s-XYZ", "app-producer", sha);
    await user.click(screen.getByRole("tab", { name: "Overview" }));
    await user.click(screen.getByRole("tab", { name: "Jobs & Stages" }));
    expect(screen.getByRole("link", { name: "collect at job.py:10" }).getAttribute("href")).toBe(href);
    await user.clear(screen.getByLabelText("Repository"));
    expect(screen.queryByRole("link", { name: "collect at job.py:10" })).toBeNull();
  });

  it("opts into the opened stage's source, links candidate lines and isolates branch history", async () => {
    const user = userEvent.setup();
    const sha = "a".repeat(40);
    const href = `https://github.com/org/repo/blob/${sha}/job.py#L10`;
    mocked.getResult.mockResolvedValue(visualDetail());
    mocked.getStageDetail.mockRejectedValueOnce(new Error("Task cache missing"));
    mocked.getSourceBranches.mockResolvedValue([{ name: "main", sha }, { name: "next", sha: "b".repeat(40) }]);
    mocked.getSourceLinks.mockResolvedValue({ 0: href });
    mocked.chatRun.mockResolvedValueOnce({ diagnosis: "Check the join", evidence: { stage_source: {
      stage_id: 0, call_site_line: 10, nearby_candidates: [{ line: 6, operation: "join" }],
    } } });
    mocked.previewChat.mockResolvedValue({});
    renderReport();
    await user.click(await screen.findByRole("tab", { name: "Jobs & Stages" }));
    await user.click(screen.getByText("Load branches"));
    const branch = await screen.findByLabelText("GitHub branch");
    await user.selectOptions(branch, "main");
    await user.click(screen.getByRole("button", { name: "Stage 0 detail" }));
    const box = screen.getByLabelText("Ask Copilot");
    await user.type(box, "Which line caused this shuffle?");
    await user.click(screen.getByText("Preview evidence locally"));
    expect(mocked.previewChat.mock.lastCall?.[1].source).toBeUndefined();
    await user.click(screen.getByLabelText(/Enable source analysis/));
    await user.click(screen.getByText("Ask with source code"));
    expect(mocked.chatRun.mock.lastCall?.[1].source).toEqual({ repo: "app-producer", sha, stage_id: 0 });
    expect((await screen.findByText("join L6")).getAttribute("href")).toBe(href.replace("#L10", "#L6"));
    await user.selectOptions(branch, "next");
    await user.type(box, "How can I improve it?");
    await user.click(screen.getByText("Preview evidence locally"));
    expect(mocked.previewChat.mock.lastCall?.[1].source).toBeUndefined();
    await user.click(screen.getByLabelText(/Enable source analysis/));
    await user.click(screen.getByText("Preview evidence locally"));
    expect(mocked.previewChat.mock.lastCall?.[1].history).toEqual([]);
  });

  it("pins the deployed version tag and falls back to the branch picker on 404", async () => {
    const user = userEvent.setup();
    const tagSha = "c".repeat(40), branchSha = "a".repeat(40);
    mocked.getResult.mockResolvedValue(visualDetail());
    mocked.getStageDetail.mockRejectedValue(new Error("Task cache missing"));
    mocked.getDeployedSource.mockResolvedValueOnce(
      { version: "2.5.0", version_source: "app_version", tag: "v2.5.0", sha: tagSha });
    mocked.getSourceBranches.mockResolvedValue([{ name: "main", sha: branchSha }]);
    mocked.getSourceLinks.mockResolvedValue({});
    mocked.getSourceFiles.mockResolvedValue({});
    mocked.previewChat.mockResolvedValue({});
    renderReport();
    await user.click(await screen.findByRole("tab", { name: "Jobs & Stages" }));
    await user.click(screen.getByText("Load branches"));
    expect(await screen.findByText(/Deployed version v2\.5\.0 \(from app_version\)/)).toBeTruthy();
    expect(mocked.getDeployedSource).toHaveBeenCalledWith("j-ABC__s-XYZ", "app-producer");
    expect(mocked.getSourceLinks).toHaveBeenLastCalledWith("j-ABC__s-XYZ", "app-producer", tagSha);
    expect(mocked.getSourceFiles).toHaveBeenLastCalledWith("j-ABC__s-XYZ", "app-producer", tagSha);
    // The deployed pin is sent as a version tag for the server to verify.
    await user.click(screen.getByRole("button", { name: "Stage 0 detail" }));
    await user.type(screen.getByLabelText("Ask Copilot"), "Why is it slow?");
    await user.click(screen.getByLabelText(/Enable source analysis/));
    await user.click(screen.getByText("Preview evidence locally"));
    expect(mocked.previewChat.mock.lastCall?.[1].source).toEqual(
      { repo: "app-producer", sha: tagSha, stage_id: 0, commit_source: "version_tag" });
    // The branch picker still overrides it.
    await user.selectOptions(screen.getByLabelText("GitHub branch"), "main");
    expect(await screen.findByText(/Deployment match unverified/)).toBeTruthy();
    expect(mocked.getSourceLinks).toHaveBeenLastCalledWith("j-ABC__s-XYZ", "app-producer", branchSha);

    // No tag for the version: a note, and the branch picker as before.
    mocked.getDeployedSource.mockRejectedValueOnce(
      new api.ApiError("No tag v2.5.0 in app-producer", 404, null, null));
    await user.click(screen.getByText("Refresh branches"));
    expect(await screen.findByText("No tag v2.5.0 in app-producer. Pick a branch instead.")).toBeTruthy();
    const picker = screen.getByLabelText<HTMLSelectElement>("GitHub branch");
    expect(picker.value).toBe("");
    expect(within(picker).getByText("Select a branch")).toBeTruthy();
    await user.selectOptions(picker, "main");
    expect(await screen.findByText(/Deployment match unverified/)).toBeTruthy();
  });

  it("hides the tabs, timeline and finding charts without summaries", async () => {
    const detail = visualDetail();
    detail.result.summaries = {};
    mocked.getResult.mockResolvedValue(detail);
    renderReport();
    await screen.findByRole("region", { name: "Run summary" });
    expect(screen.queryByRole("tab", { name: "Jobs & Stages" })).toBeNull();
    expect(screen.queryByRole("heading", { name: "Run timeline" })).toBeNull();
    expect(screen.queryByRole("region", { name: "Run health" })).toBeNull();
    expect(screen.queryByRole("figure", { name: "Tasks against slots" })).toBeNull();
    // The finding text stays, and the Copilot panel is unaffected.
    expect(screen.getByText("Under-parallelised static allocation")).toBeTruthy();
    expect(await screen.findByRole("button", { name: "Send metrics to Copilot" })).toBeTruthy();
  });

  it("hides the visuals for a run that is not deep, even with summaries", async () => {
    // Streaming and Spark 2 runs have an event-log DB but no deep analysis.
    const detail = visualDetail();
    detail.result.deep = false;
    mocked.getResult.mockResolvedValue(detail);
    renderReport();
    await screen.findByRole("region", { name: "Run summary" });
    expect(screen.queryByRole("tab", { name: "Jobs & Stages" })).toBeNull();
    expect(screen.queryByRole("heading", { name: "Run timeline" })).toBeNull();
    expect(screen.queryByRole("heading", { name: "Stage timeline" })).toBeNull();
    expect(screen.queryByRole("region", { name: "Run health" })).toBeNull();
    expect(screen.queryByRole("figure", { name: "Tasks against slots" })).toBeNull();
    expect(screen.getByText("Under-parallelised static allocation")).toBeTruthy();
  });

  it("filters the effective config by key and value as the user types", async () => {
    const user = userEvent.setup();
    renderReport();
    await user.click(await screen.findByRole("tab", { name: "Configuration" }));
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
