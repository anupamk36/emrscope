import { act, render, screen, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { MemoryRouter, Route, Routes, useParams } from "react-router";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import * as api from "../api";
import { runs } from "../test/fixtures";
import JobBrowser from "./JobBrowser";

vi.mock("../api", async (importOriginal) => {
  const actual = await importOriginal<typeof import("../api")>();
  return {
    ...actual,
    getProfiles: vi.fn(),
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
  localStorage.clear();
  localStorage.setItem("emrscope.profile", "dca");
  mocked.getProfiles.mockResolvedValue({ profiles: ["dca", "other"], default_region: "eu-west-1" });
  mocked.getRuns.mockResolvedValue(runs);
});

afterEach(() => {
  vi.useRealTimers();
});

describe("JobBrowser", () => {
  it("renders rows from getRuns with the remembered profile", async () => {
    renderBrowser();
    expect(await screen.findByText("producer")).toBeTruthy();
    expect(screen.getByText("consumer")).toBeTruthy();
    expect(screen.getByText("j-ABC/s-XYZ")).toBeTruthy();
    expect(screen.getByText("2 critical")).toBeTruthy();
    expect(mocked.getRuns).toHaveBeenCalledWith(
      expect.objectContaining({ profile: "dca", region: "eu-west-1", platform: "all", since: "7d" }));
  });

  it("works with environment credentials when no profiles are configured", async () => {
    localStorage.clear();
    mocked.getProfiles.mockResolvedValue({ profiles: [], default_region: null });
    mocked.startAnalyze.mockResolvedValue({ job_id: "job4" });
    mocked.getJob.mockResolvedValue({
      job_id: "job4", ref: "00app/00run", status: "running", progress: [], run_key: null,
      error: null, hint: null, kind: null,
    });
    const user = userEvent.setup();
    renderBrowser();
    await screen.findByText("producer");
    const options = within(screen.getByLabelText("Profile")).getAllByRole("option");
    expect(options.map((o) => o.textContent)).toEqual(["Default credentials (environment)"]);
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
    mocked.getProfiles.mockResolvedValue({ profiles: ["dca"], default_region: null });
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

  it("suggests re-exporting credentials when the default chain has expired", async () => {
    localStorage.clear();
    mocked.getRuns.mockRejectedValue(new api.AuthRequiredError("aws sso login", "expired", 401));
    renderBrowser();
    const banner = await screen.findByRole("alert");
    expect(banner.textContent).toContain("Your AWS SSO session expired — run aws sso login");
    expect(banner.textContent).toContain(
      "or re-export fresh temporary credentials and restart emrscope ui");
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
      { ref: "00app/00run", profile: "dca", region: "eu-west-1", refresh: false });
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
      { ref: "j-ABC/s-XYZ", profile: "dca", region: "eu-west-1", refresh: true });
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

  it("shows the SSO login banner only for an expired session", async () => {
    mocked.getRuns.mockRejectedValue(
      new api.AuthRequiredError("aws sso login --profile dca", "expired", 401));
    renderBrowser();
    const banner = await screen.findByRole("alert");
    expect(banner.textContent).toContain("Your AWS SSO session expired — run aws sso login --profile dca");
    expect(banner.textContent).not.toContain("re-export");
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
