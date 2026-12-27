// Shared chart pieces: the value-first tooltip, the table-view twin and axis styling.
import type { ReactNode } from "react";
import { Rectangle } from "recharts";
import type { BarShapeProps } from "recharts";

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
  /** De-emphasis gray: context bars beside the one the story is about. */
  deemph: "var(--deemph)",
  /** Wash for driver-only gaps (no task running). */
  gap: "var(--gap-fill)",
};

/** A "nice" step (1, 2, 2.5 or 5 times a power of ten) at least `raw`. */
export function niceStep(raw: number, integer = false): number {
  if (!(raw > 0)) return 1;
  const p = 10 ** Math.floor(Math.log10(raw));
  const f = raw / p;
  const m = f <= 1 ? 1 : f <= 2 ? 2 : f <= 2.5 && !integer ? 2.5 : f <= 5 ? 5 : 10;
  return integer ? Math.max(1, Math.round(m * p)) : m * p;
}

/** Round ticks from 0 to at least `max`, about `count` steps, in multiples of `unit`. */
export function niceTicks(max: number, { count = 4, unit = 1, integer = false } = {}): number[] {
  if (!(max > 0)) return [0, integer ? 1 : unit];
  const step = niceStep(max / unit / count, integer) * unit;
  const n = Math.max(1, Math.ceil(max / step - 1e-9));
  return Array.from({ length: n + 1 }, (_, i) => i * step);
}

const KIB = 1024;

/** The binary unit (B, KiB, MiB, GiB, TiB) that `bytes` is shown in. */
export function byteUnit(bytes: number): number {
  let unit = 1;
  while (bytes >= unit * KIB && unit < KIB ** 4) unit *= KIB;
  return unit;
}

/** Byte ticks on round values of the largest value's unit (0, 256 MiB, 512 MiB, ...). */
export function byteTicks(max: number): number[] {
  return niceTicks(max, { unit: byteUnit(max) });
}

const BYTE_NAMES = ["B", "KiB", "MiB", "GiB", "TiB"];

/** A byte tick without trailing zeros: "0", "512 MiB", "1.25 GiB". */
export function fmtByteTick(v: number): string {
  if (v === 0) return "0";
  const unit = byteUnit(v);
  const n = v / unit;
  return `${Number.isInteger(n) ? n : Number(n.toFixed(2))} ${BYTE_NAMES[Math.round(Math.log(unit) / Math.log(KIB))]}`;
}

/** Bar shape that paints each row with its own `fill` field (replaces the deprecated Cell). */
export function rowFillShape(props: BarShapeProps) {
  const fill = (props.payload as { fill?: string } | undefined)?.fill ?? props.fill;
  return <Rectangle {...props} fill={fill} />;
}

export interface LegendItem {
  label: string;
  color: string;
  /** "rect" for bars and areas (the default), "line" for lines, "wash" for shaded spans. */
  mark?: "rect" | "line" | "wash";
}

/** HTML legend above a chart: the swatch mirrors the mark; the label wears text ink. */
export function ChartLegend({ items }: { items: LegendItem[] }) {
  return (
    <ul className="chart-legend" aria-label="Legend">
      {items.map((it) => (
        <li key={it.label}>
          <span className={`legend-swatch legend-${it.mark ?? "rect"}`}
            style={{ background: it.color }} aria-hidden="true" />
          {it.label}
        </li>
      ))}
    </ul>
  );
}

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
export function TableView<T>({ caption, columns, rows, rowKey, label = "Table view" }: {
  caption: string;
  columns: Column<T>[];
  rows: T[];
  rowKey: (row: T, index: number) => string;
  /** The toggle's text; name the table when a chart has more than one. */
  label?: string;
}) {
  return (
    <details className="table-view">
      <summary>{label}</summary>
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

export function ChartCard({ title, subtitle, children, small = false }: {
  title: string;
  subtitle?: string;
  children: ReactNode;
  /** A small figure inside another card (a finding, a tab): h4 title, tighter spacing. */
  small?: boolean;
}) {
  const Title = small ? "h4" : "h3";
  return (
    <figure className={small ? "chart-card chart-card-small" : "chart-card"} aria-label={title}>
      <Title>{title}</Title>
      {subtitle && <p className="chart-subtitle">{subtitle}</p>}
      {children}
    </figure>
  );
}
