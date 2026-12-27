// Display formatting shared by the job browser, the report and the charts.

/** Milliseconds as "1h 2m", "5m 0s", "4.3s" or "120ms" (like emrscope.units.fmt_duration). */
export function fmtDuration(ms: number | null | undefined): string {
  if (ms === null || ms === undefined || !Number.isFinite(ms) || ms < 0) return "—";
  if (ms < 1000) return `${Math.round(ms)}ms`;
  const s = ms / 1000;
  if (s < 60) return `${s.toFixed(1)}s`;
  const totalS = Math.round(s);
  const h = Math.floor(totalS / 3600);
  const m = Math.floor((totalS % 3600) / 60);
  const sec = totalS % 60;
  return h > 0 ? `${h}h ${m}m` : `${m}m ${sec}s`;
}

export function durationBetween(start: string | null, end: string | null): number | null {
  if (!start || !end) return null;
  const ms = Date.parse(end) - Date.parse(start);
  return Number.isFinite(ms) ? ms : null;
}

export function fmtDateTime(iso: string | null): string {
  if (!iso) return "—";
  const d = new Date(iso);
  return Number.isNaN(d.getTime()) ? iso : d.toLocaleString();
}

const BYTE_UNITS = ["B", "KiB", "MiB", "GiB", "TiB"];

export function fmtBytes(n: number | null): string {
  if (n === null) return "—";
  let v = n;
  let i = 0;
  while (v >= 1024 && i < BYTE_UNITS.length - 1) {
    v /= 1024;
    i += 1;
  }
  return i === 0 ? `${v} B` : `${v.toFixed(1)} ${BYTE_UNITS[i]}`;
}

/** Axis tick in seconds: full numbers under 10,000, compact above. */
export function fmtSeconds(s: number): string {
  if (Math.abs(s) >= 10000) return `${(s / 1000).toFixed(0)}Ks`;
  return `${Number.isInteger(s) ? s.toLocaleString() : s.toFixed(1)}s`;
}

/** Any evidence or config value as plain text. */
export function fmtValue(v: unknown): string {
  if (v === null || v === undefined) return "—";
  if (typeof v === "string") return v;
  if (typeof v === "number" || typeof v === "boolean") return String(v);
  return JSON.stringify(v);
}

/** A 0..1 ratio as a whole percentage ("42%"), or "—". */
export function fmtPercent(ratio: number | null | undefined): string {
  if (ratio === null || ratio === undefined || !Number.isFinite(ratio)) return "—";
  return `${Math.round(ratio * 100)}%`;
}

/** A count in full ("1,284"), or "—". */
export function fmtCount(n: number | null | undefined): string {
  return n === null || n === undefined || !Number.isFinite(n) ? "—" : n.toLocaleString();
}

/** Auto-compact count for a stat tile: 1,284 / 12.9K / 4.2M. */
export function fmtCompact(n: number | null | undefined): string {
  if (n === null || n === undefined || !Number.isFinite(n)) return "—";
  if (Math.abs(n) < 10_000) return n.toLocaleString();
  if (Math.abs(n) < 1_000_000) return `${(n / 1000).toFixed(1)}K`;
  return `${(n / 1_000_000).toFixed(1)}M`;
}

const UNIT_BYTES: Record<string, number> = {
  k: 2 ** 10, m: 2 ** 20, g: 2 ** 30, t: 2 ** 40,
};

/** A Spark size setting ("1g", "512m", "2048") in bytes; null if unparseable. */
export function parseSparkBytes(value: string | null | undefined, defaultUnit = ""): number | null {
  if (value === null || value === undefined) return null;
  const m = value.trim().toLowerCase().match(/^(\d+(?:\.\d+)?)\s*([kmgt]?)b?$/);
  if (!m) return null;
  const unit = m[2] || defaultUnit;
  return Math.round(Number(m[1]) * (unit ? UNIT_BYTES[unit] : 1));
}
