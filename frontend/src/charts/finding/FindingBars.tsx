// The finding charts' workhorse: a few ranked horizontal bars on one baseline, the bar the
// finding is about in the series colour and the context bars in gray, with an optional
// dashed reference line (a limit or an average) that carries its name and number.
import { Bar, BarChart, CartesianGrid, LabelList, ReferenceLine, Tooltip, XAxis, YAxis } from "recharts";
import type { TooltipContentProps } from "recharts";
import { AXIS_PROPS, ChartCard, COLOR, niceTicks, rowFillShape, TableView, TipBox } from "../ChartParts";

const ROW_PX = 28;
const AXIS_BAND_PX = 36;

export interface BarRow {
  label: string;
  value: number;
  /** The bar the finding is about; the others are context. */
  highlight?: boolean;
  /** Extra tooltip and table text, such as a stage name. */
  detail?: string;
}

export interface Reference {
  label: string;
  value: number;
}

interface Plotted extends BarRow {
  fill: string;
  tip: string;
}

export default function FindingBars({ title, subtitle, rows, format, reference, labelWidth = 132,
  emphasis = true, ticks = (max: number) => niceTicks(max), tickFormat }: {
  title: string;
  subtitle?: string;
  rows: BarRow[];
  format: (v: number) => string;
  reference?: Reference | null;
  labelWidth?: number;
  /** false: one series, every bar in the series colour. */
  emphasis?: boolean;
  /** Round axis ticks from 0 to at least the largest value (bars and reference). */
  ticks?: (max: number) => number[];
  /** Axis tick text; defaults to `format`, with 0 as "0". */
  tickFormat?: (v: number) => string;
}) {
  // Leave room past a reference line for its centred label.
  const axisTicks = ticks(Math.max(...rows.map((r) => r.value), (reference?.value ?? 0) * 1.15));
  const tickText = tickFormat ?? ((v: number) => (v === 0 ? "0" : format(v)));
  const anyHighlight = rows.some((r) => r.highlight);
  // Label every bar of a short comparison; in a ranked list only the highlighted one.
  const labelAll = rows.length <= 3;
  const data: Plotted[] = rows.map((r) => ({
    ...r,
    fill: !emphasis || !anyHighlight || r.highlight ? COLOR.series1 : COLOR.deemph,
    tip: labelAll || r.highlight ? format(r.value) : "",
  }));
  const Tip = ({ active, payload }: TooltipContentProps) => {
    const row = active ? (payload?.[0]?.payload as Plotted | undefined) : undefined;
    if (!row) return null;
    return (
      <TipBox title={row.label} rows={[
        { label: row.detail ?? "value", value: format(row.value), color: row.fill },
        ...(reference ? [{ label: reference.label, value: format(reference.value) }] : []),
      ]} />
    );
  };
  return (
    <ChartCard small title={title} subtitle={subtitle}>
      <BarChart responsive layout="vertical" data={data} barCategoryGap={4}
        style={{ width: "100%", maxWidth: 640, height: rows.length * ROW_PX + AXIS_BAND_PX + (reference ? 16 : 0) }}
        margin={{ top: reference ? 20 : 4, right: 72, bottom: 4, left: 4 }}>
        <CartesianGrid horizontal={false} stroke={COLOR.grid} />
        <XAxis type="number" ticks={axisTicks} domain={[0, axisTicks[axisTicks.length - 1]]}
          tickFormatter={tickText} interval={0} {...AXIS_PROPS} />
        <YAxis type="category" dataKey="label" width={labelWidth} {...AXIS_PROPS} />
        <Tooltip content={Tip} cursor={{ fill: COLOR.hover }} isAnimationActive={false} />
        <Bar dataKey="value" name={title} barSize={16} radius={[0, 4, 4, 0]} minPointSize={2}
          shape={rowFillShape} isAnimationActive={false}>
          <LabelList dataKey="tip" position="right" fill={COLOR.ink2} fontSize={12} />
        </Bar>
        {reference && (
          <ReferenceLine x={reference.value} stroke={COLOR.ink2} strokeWidth={1.5}
            strokeDasharray="6 4"
            label={{ value: `${reference.label} ${format(reference.value)}`, position: "top",
              fill: COLOR.ink2, fontSize: 12 }} />
        )}
      </BarChart>
      <TableView caption={title} rows={[...rows, ...(reference ? [{ label: reference.label,
        value: reference.value, detail: "reference" }] : [])]} rowKey={(r) => r.label}
        columns={[
          { label: "", value: (r) => r.label },
          { label: "Value", value: (r) => format(r.value), numeric: true },
          ...(rows.some((r) => r.detail) || reference
            ? [{ label: "Note", value: (r: BarRow) => r.detail ?? "" }] : []),
        ]} />
    </ChartCard>
  );
}
