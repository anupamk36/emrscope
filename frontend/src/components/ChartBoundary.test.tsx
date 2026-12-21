import { render, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { MemoryRouter, Route, Routes } from "react-router";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import * as api from "../api";
import { R006, summaries, visualDetail } from "../test/fixtures";
import { ChatProvider } from "./CopilotDiagnosis";
import DiagnosisCard, { FINDING_CHARTS } from "./DiagnosisCard";
import RunReport from "./RunReport";

vi.mock("../api", async (importOriginal) => {
  const actual = await importOriginal<typeof import("../api")>();
  return { ...actual, getResult: vi.fn(), getSourceBranches: vi.fn(), getDeployedSource: vi.fn(),
    getSourceFiles: vi.fn(), getSourceLinks: vi.fn() };
});

// Charts that throw while rendering (not while their element is built).
function Boom(): never {
  throw new Error("bad evidence shape");
}
vi.mock("./HealthTiles", () => ({ default: () => <Boom /> }));
vi.mock("../charts/RunTimeline", () => ({ default: () => <Boom /> }));
vi.mock("./tabs/JobsTab", () => ({ default: () => <Boom /> }));

const mocked = vi.mocked(api);
const FALLBACK = "This chart could not be drawn";

describe("chart error boundary", () => {
  const original = FINDING_CHARTS.R006;
  beforeEach(() => {
    vi.spyOn(console, "error").mockImplementation(() => {});  // React reports caught errors
    mocked.getDeployedSource.mockRejectedValue(new api.ApiError("No tag", 404, null, null));
    mocked.getSourceBranches.mockResolvedValue([]);
  });
  afterEach(() => {
    FINDING_CHARTS.R006 = original;
    vi.restoreAllMocks();
  });

  it("keeps a finding's text when its chart throws while drawing", () => {
    FINDING_CHARTS.R006 = () => <Boom />;
    render(<DiagnosisCard finding={R006} summaries={summaries()} conf={{}} />);
    expect(screen.getByText(FALLBACK)).toBeTruthy();
    expect(screen.getByText(/most tasks queue/)).toBeTruthy();
  });

  it("keeps the rest of the report working when tiles, timeline or a tab throw", async () => {
    const user = userEvent.setup();
    mocked.getResult.mockResolvedValue(visualDetail());
    render(
      <MemoryRouter initialEntries={["/runs/j-ABC__s-XYZ"]}>
        <ChatProvider environment="test">
          <Routes><Route path="/runs/:runKey" element={<RunReport />} /></Routes>
        </ChatProvider>
      </MemoryRouter>,
    );
    // Health tiles and the run timeline fall back; the findings and their charts stay.
    expect(await screen.findAllByText(FALLBACK)).toHaveLength(2);
    expect(screen.getByRole("figure", { name: "Tasks against slots" })).toBeTruthy();
    await user.click(screen.getByRole("tab", { name: "Jobs & Stages" }));
    expect(screen.getByText(FALLBACK)).toBeTruthy();
    expect(screen.getByRole("table", { name: "Stages" })).toBeTruthy();
  });
});
