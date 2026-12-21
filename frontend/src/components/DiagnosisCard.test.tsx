import { render, screen, within } from "@testing-library/react";
import { describe, expect, it } from "vitest";
import { C003, R006, summaries } from "../test/fixtures";
import type { Finding } from "../types";
import DiagnosisCard from "./DiagnosisCard";

const conf = { "spark.executor.cores": "4" };

describe("DiagnosisCard", () => {
  it("draws tasks against slots for R006", () => {
    render(<DiagnosisCard finding={R006} summaries={summaries()} conf={conf} />);
    const chart = screen.getByRole("figure", { name: "Tasks against slots" });
    const table = within(chart).getByRole("table", { name: "Tasks against slots" });
    expect(within(table).getByText("600")).toBeTruthy();
    expect(within(table).getByText("8")).toBeTruthy();
    // The finding text stays beside the chart.
    expect(screen.getByText(/most tasks queue/)).toBeTruthy();
  });

  it("is text-only for an unmapped rule", () => {
    render(<DiagnosisCard finding={C003} summaries={summaries()} conf={conf} />);
    expect(screen.getByText("Adaptive query execution disabled")).toBeTruthy();
    expect(screen.queryByRole("figure")).toBeNull();
  });

  it("is text-only when the evidence it needs is missing", () => {
    const bare: Finding = { ...R006, evidence: {} };
    render(<DiagnosisCard finding={bare} summaries={summaries()} conf={conf} />);
    expect(screen.queryByRole("figure")).toBeNull();
  });

  it("draws no chart in reduced mode", () => {
    render(<DiagnosisCard finding={R006} summaries={null} conf={conf} />);
    expect(screen.queryByRole("figure")).toBeNull();
    expect(screen.getByText(/most tasks queue/)).toBeTruthy();
  });

  it("highlights the median against the max for task-time skew", () => {
    const s001: Finding = {
      rule_id: "S001", category: "skew", severity: "warning", title: "Task duration skew",
      detail: "Stage 1: max 90.0s vs median 1.0s", recommendation: "Salt hot keys.",
      evidence: { max_ms: 90_000, median_ms: 1000, p95_ms: 2000, ratio: 90, tasks: 20 },
      config_changes: {}, stage_id: 1,
    };
    render(<DiagnosisCard finding={s001} summaries={summaries()} conf={conf} />);
    const chart = screen.getByRole("figure", { name: "Task time spread in stage 1" });
    expect(within(chart).getByRole("table").textContent).toContain("1m 30s");
  });

  it("lists the SQL execution ids for a SQL finding", () => {
    const q001: Finding = {
      rule_id: "Q001", category: "sql", severity: "critical", title: "Cartesian join",
      detail: "CartesianProduct in SQL execution(s) 3, 7", recommendation: "Add a condition.",
      evidence: { node: "CartesianProduct", execution_ids: [3, 7] }, config_changes: {},
      stage_id: null,
    };
    render(<DiagnosisCard finding={q001} summaries={summaries()} conf={conf} />);
    const list = screen.getByRole("list", { name: "SQL executions" });
    expect(within(list).getAllByRole("listitem").map((li) => li.textContent))
      .toEqual(["3", "7"]);
  });
});
