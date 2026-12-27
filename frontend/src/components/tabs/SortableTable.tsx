// A table whose column headers sort it. Numbers sort largest first on the first click, text
// A to Z; a second click reverses. Missing values always sort last. Long tables show the
// first PAGE rows until asked for all.
import { type ReactNode, useMemo, useState } from "react";

const PAGE = 200;

export interface SortColumn<T> {
  label: string;
  value: (row: T) => ReactNode;
  /** Sort key; omit for an unsortable column. */
  sort?: (row: T) => number | string | null;
  numeric?: boolean;
  /** Free text that may wrap (names, reasons); other cells stay on one line. */
  wrap?: boolean;
}

type Dir = "ascending" | "descending";

export function sortRows<T>(rows: T[], key: (row: T) => number | string | null, dir: Dir) {
  const sign = dir === "ascending" ? 1 : -1;
  return rows.map(r => ({ r, k: key(r) })).sort((a, b) => {
    if (a.k === null || b.k === null) return a.k === b.k ? 0 : a.k === null ? 1 : -1;
    const c = typeof a.k === "number" && typeof b.k === "number" ? a.k - b.k
      : String(a.k).localeCompare(String(b.k));
    return sign * c;
  }).map(x => x.r);
}

export default function SortableTable<T>({ caption, columns, rows, rowKey, onRowClick }: {
  caption: string;
  columns: SortColumn<T>[];
  rows: T[];
  rowKey: (row: T) => string;
  onRowClick?: (row: T) => void;
}) {
  const [sort, setSort] = useState<{ col: number; dir: Dir } | null>(null);
  const [all, setAll] = useState(false);
  const sorted = useMemo(() => {
    if (sort === null) return rows;
    return sortRows(rows, columns[sort.col].sort!, sort.dir);
  }, [rows, columns, sort]);
  const shown = all ? sorted : sorted.slice(0, PAGE);
  const click = (col: number) => setSort((cur) => cur?.col === col
    ? { col, dir: cur.dir === "ascending" ? "descending" : "ascending" }
    : { col, dir: columns[col].numeric ? "descending" : "ascending" });
  return (
    <div className="table-wrap tab-table">
      <table className="data-table" aria-label={caption}>
        <thead>
          <tr>
            {columns.map((c, i) => (
              <th key={c.label} scope="col" className={c.numeric ? "num" : ""}
                aria-sort={sort?.col === i ? sort.dir : undefined}>
                {c.sort ? (
                  <button type="button" className="sort-button" onClick={() => click(i)}>
                    {c.label}
                    <span className="sort-mark" aria-hidden="true">
                      {sort?.col === i ? (sort.dir === "ascending" ? " ▲" : " ▼") : ""}
                    </span>
                  </button>
                ) : c.label}
              </th>
            ))}
          </tr>
        </thead>
        <tbody>
          {shown.map((r) => (
            <tr key={rowKey(r)} className={onRowClick ? "clickable-row" : undefined}
              onClick={onRowClick ? () => onRowClick(r) : undefined}>
              {columns.map((c) => (
                <td key={c.label} className={c.numeric ? "num" : c.wrap ? "wrap-cell" : ""}>
                  {c.value(r)}
                </td>
              ))}
            </tr>
          ))}
        </tbody>
      </table>
      {shown.length < sorted.length && (
        <p className="table-more">
          Showing {shown.length.toLocaleString()} of {sorted.length.toLocaleString()} rows.{" "}
          <button type="button" onClick={() => setAll(true)}>Show all</button>
        </p>
      )}
    </div>
  );
}

/** A value with a thin inline bar, scaled to the column's largest value. */
export function InlineBar({ value, max, text }: { value: number | null; max: number; text: string }) {
  const pct = value === null || max <= 0 ? 0 : Math.max((value / max) * 100, value > 0 ? 1 : 0);
  return (
    <span className="cell-bar">
      <span className="cell-bar-text">{text}</span>
      <span className="cell-bar-track" aria-hidden="true">
        <span className="cell-bar-fill" style={{ width: `${pct}%` }} />
      </span>
    </span>
  );
}

export function maxOf<T>(rows: T[], f: (r: T) => number | null): number {
  return rows.reduce((m, r) => Math.max(m, f(r) ?? 0), 0);
}
