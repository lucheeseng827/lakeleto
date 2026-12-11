// chart — one chart of one answer (0.6, ADR-0003 item a). A SQL tab's result, or a cached run,
// drawn as a bar, line, scatter or histogram, by hand in SVG on viz.tsx's primitives: no chart
// library, as the app is embedded in the binary. Not a dashboard: no layout, inputs or sharing —
// those are dagpane's. The chart's settings live with its tab and its saved query.
// A chart is drawn from a list of series, each in a colour of the palette (ADR-0004, step 1).
// The list is the chart's own answer for now; saved queries laid over it come next.
import type { ReactNode } from "react";
import type { Bin, Column, Row } from "./api";
import {
  across, chartFits, continuous, DAY, defaultChart, evenBins, kindsFor, labelOf, nextChart, niceStep,
  legendOf, numberLabel, roundBins, scaleOf, seriesOf, slotColor, SLOTS, ticks, valueOf, type ChartKind,
  type ChartSpec, type ResultMode, type Slot,
} from "./chartmath";
import { Banner, Button, Select } from "./components";
import { HistogramDetail } from "./viz";

export type { ChartKind, ChartSpec, ResultMode, SavedViz, Slot } from "./chartmath";

interface Point { x: number; y: number; label: string; ylabel: string; }

const W = 760, H = 320, L = 64, R = 16, T = 12, B = 44;
const PW = W - L - R, PH = H - T - B;

/** One chart of `rows`, as `spec` says. `note` says how much of the answer the rows are. */
export function Chart({ spec, columns, rows, note }: { spec: ChartSpec; columns: Column[]; rows: Row[]; note?: string }) {
  const xCol = columns.find((c) => c.name === spec.x)!;
  const sx = scaleOf(xCol.data_type);
  const series = seriesOf(spec);
  const { color } = series[0];
  const legend = <Legend entries={legendOf(series)} />;
  if (spec.kind === "histogram") {
    const values = rows.map((r) => valueOf(r[spec.x], sx)).filter((v): v is number => v !== null);
    const label = labelOf(sx);
    const bins: Bin[] = sx === "number" ? roundBins(values) : evenBins(values, (e, step) => label(e, step));
    return (
      <figure style={{ margin: 0 }}>
        {bins.length ? <HistogramDetail bins={bins} total={values.length} width={W} height={H} color={color} />
          : <div style={caption}>No value of {spec.x} to draw.</div>}
        <Caption drawn={values.length} left={rows.length - values.length} what={spec.x} note={note} />
      </figure>
    );
  }
  const yCol = columns.find((c) => c.name === spec.y)!;
  const points: Point[] = [];
  rows.forEach((r, i) => {
    const y = valueOf(r[yCol.name], "number");
    const raw = r[xCol.name];
    const x = continuous(sx) ? valueOf(raw, sx) : i;
    if (y === null || x === null) return;
    points.push({ x, y, label: raw === null || raw === undefined ? "·" : String(raw), ylabel: String(r[yCol.name]) });
  });
  if (spec.kind === "line" && continuous(sx)) points.sort((a, b) => a.x - b.x);
  const left = rows.length - points.length;
  if (!points.length) {
    return <figure style={{ margin: 0 }}><div style={caption}>No row has both {spec.x} and {spec.y} to draw.</div><Caption drawn={0} left={left} what={`${spec.x} or ${spec.y}`} note={note} /></figure>;
  }

  // y: bars stand on zero, so their axis includes it; lines and points span their values.
  let ylo = Math.min(...points.map((p) => p.y)), yhi = Math.max(...points.map((p) => p.y));
  if (spec.kind === "bar") { ylo = Math.min(0, ylo); yhi = Math.max(0, yhi); }
  if (ylo === yhi) { ylo -= 1; yhi += 1; }
  // The axis runs from a tick to a tick, so the highest and lowest values sit under a label.
  const ystep = niceStep(yhi - ylo, 5);
  ylo = Math.floor(ylo / ystep) * ystep; yhi = Math.ceil(yhi / ystep) * ystep;
  const yat = across(ylo, yhi, ystep);
  const yAt = (v: number) => T + PH - ((v - ylo) / (yhi - ylo)) * PH;

  // x: a number or a time along a scale; categories (and bars) one band per row, in row order.
  const banded = spec.kind === "bar" || !continuous(sx);
  let xlo = 0, xhi = 1;
  if (!banded) {
    xlo = Math.min(...points.map((p) => p.x)); xhi = Math.max(...points.map((p) => p.x));
    if (xlo === xhi) { const pad = sx === "number" ? 1 : DAY; xlo -= pad; xhi += pad; }
    // A number axis runs from a tick to a tick, like y; a time axis spans its values.
    if (sx === "number") { const step = niceStep(xhi - xlo, 5); xlo = Math.floor(xlo / step) * step; xhi = Math.ceil(xhi / step) * step; }
  }
  const band = PW / points.length;
  const xAt = (p: Point, i: number) => (banded ? L + band * (i + 0.5) : L + ((p.x - xlo) / (xhi - xlo)) * PW);
  const xt = banded ? null : ticks(xlo, xhi, sx);
  const tip = (p: Point) => `${spec.x}: ${p.label}\n${spec.y}: ${p.ylabel}`;
  // Category labels: at most a dozen, evenly, each cut to fit.
  const every = Math.max(1, Math.ceil(points.length / 12));
  const short = (s: string) => (s.length > 14 ? s.slice(0, 13) + "…" : s);

  return (
    <figure style={{ margin: 0 }}>
      {legend}
      <svg viewBox={`0 0 ${W} ${H}`} width="100%" style={{ maxWidth: W, display: "block", fontFamily: "var(--font-mono)", fontSize: 10 }}
        role="img" aria-label={`${spec.kind} chart of ${spec.y} by ${spec.x}, ${points.length} points`}>
        {yat.map((t) => (
          <g key={"y" + t}>
            <line x1={L} x2={L + PW} y1={yAt(t)} y2={yAt(t)} stroke="var(--line)" />
            <text x={L - 6} y={yAt(t) + 3} textAnchor="end" fill="var(--muted)">{numberLabel(t, ystep)}</text>
          </g>
        ))}
        {spec.kind === "bar" && points.map((p, i) => {
          const y0 = yAt(0), y1 = yAt(p.y);
          return (
            <rect key={i} x={L + band * i + band * 0.1} width={Math.max(1, band * 0.8)} y={Math.min(y0, y1)} height={Math.max(1, Math.abs(y1 - y0))} fill={color}>
              <title>{tip(p)}</title>
            </rect>
          );
        })}
        {spec.kind === "line" && (
          <path d={points.map((p, i) => `${i ? "L" : "M"}${xAt(p, i).toFixed(1)},${yAt(p.y).toFixed(1)}`).join(" ")} fill="none" stroke={color} strokeWidth={2} />
        )}
        {(spec.kind === "scatter" || (spec.kind === "line" && points.length <= 300)) && points.map((p, i) => (
          <circle key={i} cx={xAt(p, i)} cy={yAt(p.y)} r={spec.kind === "scatter" ? 3.5 : 2.5} fill={color} opacity={spec.kind === "scatter" ? 0.7 : 1}>
            <title>{tip(p)}</title>
          </circle>
        ))}
        <line x1={L} x2={L + PW} y1={T + PH + 0.5} y2={T + PH + 0.5} stroke="var(--muted)" />
        {banded
          ? points.map((p, i) => (i % every === 0 ? (
            <text key={"x" + i} x={xAt(p, i)} y={H - B + 16} textAnchor="middle" fill="var(--muted)">{short(p.label)}</text>
          ) : null))
          : xt!.at.map((t) => {
            const x = L + ((t - xlo) / (xhi - xlo)) * PW;
            return x < L - 0.5 || x > L + PW + 0.5 ? null : (
              <g key={"x" + t}>
                <line x1={x} x2={x} y1={T + PH} y2={T + PH + 4} stroke="var(--muted)" />
                <text x={x} y={H - B + 16} textAnchor="middle" fill="var(--muted)">{xt!.label(t)}</text>
              </g>
            );
          })}
        <text x={L + PW / 2} y={H - 6} textAnchor="middle" fill="var(--fg)">{spec.x}</text>
        <text x={12} y={T + PH / 2} textAnchor="middle" fill="var(--fg)" transform={`rotate(-90 12 ${T + PH / 2})`}>{spec.y}</text>
      </svg>
      <Caption drawn={points.length} left={left} what={`${spec.x} or ${spec.y}`} note={note} />
    </figure>
  );
}

const caption = { color: "var(--muted)", fontSize: "var(--text-12)", marginTop: 6 } as const;

const swatch = (color: string) => (
  <span aria-hidden="true" style={{ display: "inline-block", width: 10, height: 10, borderRadius: 2, background: color, flex: "none" }} />
);

/** A swatch and a name for each series, above the plot, when there is more than one. The names are
 *  in the text colour: the swatch carries the series' colour. */
function Legend({ entries }: { entries: { color: string; label: string }[] }) {
  if (!entries.length) return null;
  return (
    <div role="list" aria-label="series" style={{ display: "flex", flexWrap: "wrap", gap: "4px 14px", margin: "0 0 6px", fontSize: "var(--text-12)", color: "var(--fg)" }}>
      {entries.map((e, i) => (
        <span key={i} role="listitem" style={{ display: "inline-flex", alignItems: "center", gap: 6 }}>{swatch(e.color)}{e.label}</span>
      ))}
    </div>
  );
}

/** What the chart is of: how many rows it draws, any left out, and how much of the answer it is. */
function Caption({ drawn, left, what, note }: { drawn: number; left: number; what: string; note?: string }) {
  return (
    <figcaption style={caption}>
      {drawn.toLocaleString()} row{drawn === 1 ? "" : "s"} drawn
      {left > 0 ? ` · ${left.toLocaleString()} left out, with no value of ${what}` : ""}
      {note ? ` · ${note}` : ""}
    </figcaption>
  );
}

const KINDS: { value: ChartKind; label: string }[] = [
  { value: "bar", label: "Bar" }, { value: "line", label: "Line" }, { value: "scatter", label: "Scatter" }, { value: "histogram", label: "Histogram" },
];

/** A result shown as its table or its chart, with the chart's settings above it. A chart whose
 *  columns this result doesn't have is not drawn wrong: the first chart that fits is drawn, and
 *  says so. */
export function ResultPane({ columns, rows, mode, chart, onMode, onChart, table, note }: {
  columns: Column[]; rows: Row[]; mode: ResultMode; chart?: ChartSpec | null;
  onMode: (m: ResultMode) => void; onChart: (c: ChartSpec) => void;
  /** The result as a table, drawn by the caller. */
  table: ReactNode;
  /** How much of the answer `rows` is, for the chart's caption (`the first 200 of 5,000 rows`). */
  note?: string;
}) {
  const fallback = defaultChart(columns);
  const kept = chart && chartFits(chart, columns) ? chart : null;
  const spec = kept ?? fallback;
  const numbers = columns.filter((c) => scaleOf(c.data_type) === "number");
  const drawable = kindsFor(columns);
  const kinds = KINDS.filter((k) => drawable.includes(k.value));
  const set = (p: Partial<ChartSpec>) => { if (spec) onChart(nextChart(spec, p, columns, fallback)); };
  return (
    <div>
      <div role="group" aria-label="show the result as" style={{ display: "inline-flex", gap: 4, margin: "6px 0" }}>
        <Button size="sm" variant={mode === "table" ? "primary" : "default"} onClick={() => onMode("table")}>Table</Button>
        <Button size="sm" variant={mode === "chart" ? "primary" : "default"} onClick={() => onMode("chart")}>Chart</Button>
      </div>
      {mode === "table" && table}
      {mode === "chart" && !spec && (
        <div style={caption}>Nothing to chart: the result has no number, date or time to draw.</div>
      )}
      {mode === "chart" && spec && (
        <div>
          {chart && !kept && (
            <Banner tone="warn" style={{ margin: "6px 0" }}>
              The chart's columns ({[chart.x, chart.y].filter(Boolean).join(", ")}) aren't in this result as a chart needs them, so its first chart is drawn instead.
            </Banner>
          )}
          <div style={{ display: "flex", gap: 8, alignItems: "center", flexWrap: "wrap", margin: "6px 0 10px" }}>
            <Select value={spec.kind} onChange={(v) => set({ kind: v as ChartKind })} options={kinds} title="chart kind" />
            <span style={{ color: "var(--muted)", fontSize: "var(--text-12)" }}>{spec.kind === "histogram" ? "of" : "x"}</span>
            <Select value={spec.x} onChange={(v) => set({ x: v })} title="the column along x"
              options={columns.filter((c) => spec.kind !== "histogram" || continuous(scaleOf(c.data_type))).map((c) => c.name)} />
            {spec.kind !== "histogram" && (<>
              <span style={{ color: "var(--muted)", fontSize: "var(--text-12)" }}>y</span>
              <Select value={spec.y ?? ""} onChange={(v) => set({ y: v })} title="the number up y" options={numbers.map((c) => c.name)} />
            </>)}
            <span style={{ color: "var(--muted)", fontSize: "var(--text-12)", display: "inline-flex", alignItems: "center", gap: 6 }}>colour {swatch(slotColor(spec.color))}</span>
            <Select value={spec.color ?? "s1"} onChange={(v) => set({ color: v as Slot })} title="the chart's colour"
              options={SLOTS.map((s) => ({ value: s.slot, label: s.name }))} />
          </div>
          {chartFits(spec, columns)
            ? <Chart spec={spec} columns={columns} rows={rows} note={note} />
            : <div style={caption}>Pick a number for y: this kind draws a number against {spec.x}.</div>}
        </div>
      )}
    </div>
  );
}

/** What part of the answer a result's `shown` rows are, for a chart's caption, or `undefined` when
 *  they are all of it: fewer rows than the query returned, or a query that stopped at its cap. */
export function answerNote(shown: number, total: number | null | undefined, truncated: boolean | null | undefined): string | undefined {
  const parts: string[] = [];
  if (total != null && shown < total) parts.push(`the first ${shown.toLocaleString()} of ${total.toLocaleString()} rows`);
  if (truncated) parts.push("the query stopped at its row cap, so these are the first rows of the answer");
  return parts.length ? parts.join("; ") : undefined;
}

