// Shared chart pieces: the value-first tooltip, the table-view twin and axis styling.
import type { ReactNode } from "react";

/** Chart colours are CSS custom properties (styles.css), so light and dark swap in one place. */
export const COLOR = {
  series1: "var(--series-1)",
  series2: "var(--series-2)",
  rampLight: "var(--ramp-light)",
  rampStrong: "var(--ramp-strong)",
  surface: "var(--surface-1)",
  grid: "var(--grid)",
  axis: "var(--axis)",
  ink2: "var(--text-secondary)",
  hover: "var(--hover)",
};

export const AXIS_PROPS = {
  stroke: COLOR.axis,
  tick: { fill: COLOR.ink2, fontSize: 12 },
  tickLine: false,
};

export interface TipRow {
  label: string;
  value: string;
  /** Series colour for a short line key; omit for plain detail rows. */
  color?: string;
}

/** Tooltip body: values lead, labels follow; series keyed by a short stroke. */
export function TipBox({ title, rows }: { title: string; rows: TipRow[] }) {
  return (
    <div className="chart-tip">
      <div className="chart-tip-title">{title}</div>
      {rows.map((r) => (
        <div className="chart-tip-row" key={r.label}>
          {r.color && <span className="line-key" style={{ background: r.color }} aria-hidden="true" />}
          <strong>{r.value}</strong>
          <span>{r.label}</span>
        </div>
      ))}
    </div>
  );
}

export interface Column<T> {
  label: string;
  value: (row: T) => ReactNode;
  numeric?: boolean;
}

/** The table-view twin of a chart: every plotted value, readable without hover. */
export function TableView<T>({ caption, columns, rows, rowKey }: {
  caption: string;
  columns: Column<T>[];
  rows: T[];
  rowKey: (row: T, index: number) => string;
}) {
  return (
    <details className="table-view">
      <summary>Table view</summary>
      <div className="table-scroll">
        <table className="data-table" aria-label={caption}>
          <thead>
            <tr>
              {columns.map((c) => (
                <th key={c.label} scope="col" className={c.numeric ? "num" : ""}>{c.label}</th>
              ))}
            </tr>
          </thead>
          <tbody>
            {rows.map((r, i) => (
              <tr key={rowKey(r, i)}>
                {columns.map((c) => (
                  <td key={c.label} className={c.numeric ? "num" : ""}>{c.value(r)}</td>
                ))}
              </tr>
            ))}
          </tbody>
        </table>
      </div>
    </details>
  );
}

export function ChartCard({ title, subtitle, children }: {
  title: string;
  subtitle?: string;
  children: ReactNode;
}) {
  return (
    <figure className="chart-card">
      <h3>{title}</h3>
      {subtitle && <p className="chart-subtitle">{subtitle}</p>}
      {children}
    </figure>
  );
}
