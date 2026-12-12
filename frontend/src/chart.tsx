// chart — one chart of one answer (0.6, ADR-0003 item a). A SQL tab's result, or a cached run,
// drawn as a bar, line, scatter or histogram, by hand in SVG on viz.tsx's primitives: no chart
// library, as the app is embedded in the binary. Not a dashboard: no layout, inputs or sharing —
// those are dagpane's. The chart's settings live with its tab and its saved query.
// A chart is drawn from a list of series, each in a colour of the palette (ADR-0004, step 1): its
// own answer, then up to four saved queries laid over it, each run when the tab runs (step 2).
import { useEffect, useState, type ReactNode } from "react";
import type { Bin, Column, Row } from "./api";
import {
  across, addLayer, answerOf, axisNameOf, chartFits, continuous, DAY, defaultChart, evenBins, kindsFor, labelOf, layerRefusal, layerSlots,
  LAYER_ROWS, LAYERS_MAX, layerXRefusal, legendOf, layersToRun, nextChart, niceStep, numberLabel, plotSeries, removeLayer, roundBins, scaleOf,
  seriesOf, slotColor, SLOTS, ticks, valueOf, type ChartKind, type ChartSpec, type Layer, type LayerAnswer,
  type Plotted, type ResultMode, type Series, type SeriesRows, type Slot,
} from "./chartmath";
import { Banner, Button, Select } from "./components";
import { HistogramDetail } from "./viz";

export type { ChartKind, ChartSpec, LayerAnswer, ResultMode, SavedViz, Slot } from "./chartmath";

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

/** A series to draw over the chart's own: its rows as a chart reads them, how it is named and
 *  coloured, and whether its answer had more rows than were drawn. */
interface Drawn { series: Series; rows: SeriesRows; longer: boolean; }

/** A chart of more than one series (ADR-0004, step 2): the chart's own answer and the saved
 *  queries laid over it, along one x and up one y. A chart of one series is `Chart`, drawn as it
 *  always was. Bars of a band stand side by side, in series order. */
function LayeredChart({ kind, drawn, note }: { kind: Exclude<ChartKind, "histogram">; drawn: Drawn[]; note?: string }) {
  const { banded, bands, series } = plotSeries(kind, drawn.map((d) => d.rows));
  const sx = scaleOf(drawn[0].rows.x.data_type);
  const marks = series.flatMap((p) => p.marks);
  const legend = <Legend entries={legendOf(drawn.map((d) => d.series))} />;
  const lines = <SeriesCaption drawn={drawn} plotted={series} note={note} />;
  if (!marks.length) {
    return <figure style={{ margin: 0 }}>{legend}<div style={caption}>No row of any series has both an x and a y to draw.</div>{lines}</figure>;
  }

  // y: as `Chart`, across every series.
  let ylo = Math.min(...marks.map((m) => m.y)), yhi = Math.max(...marks.map((m) => m.y));
  if (kind === "bar") { ylo = Math.min(0, ylo); yhi = Math.max(0, yhi); }
  if (ylo === yhi) { ylo -= 1; yhi += 1; }
  const ystep = niceStep(yhi - ylo, 5);
  ylo = Math.floor(ylo / ystep) * ystep; yhi = Math.ceil(yhi / ystep) * ystep;
  const yat = across(ylo, yhi, ystep);
  const yAt = (v: number) => T + PH - ((v - ylo) / (yhi - ylo)) * PH;

  // x: a band to each distinct value, or a scale spanning every series' values.
  let xlo = 0, xhi = 1;
  if (!banded) {
    xlo = Math.min(...marks.map((m) => m.x)); xhi = Math.max(...marks.map((m) => m.x));
    if (xlo === xhi) { const pad = sx === "number" ? 1 : DAY; xlo -= pad; xhi += pad; }
    if (sx === "number") { const step = niceStep(xhi - xlo, 5); xlo = Math.floor(xlo / step) * step; xhi = Math.ceil(xhi / step) * step; }
  }
  const band = PW / Math.max(1, bands.length);
  const xAt = (x: number) => (banded ? L + band * (x + 0.5) : L + ((x - xlo) / (xhi - xlo)) * PW);
  const xt = banded ? null : ticks(xlo, xhi, sx);
  const every = Math.max(1, Math.ceil(bands.length / 12));
  const short = (t: string) => (t.length > 14 ? t.slice(0, 13) + "…" : t);
  // Bars of a band: side by side in 80% of it, a 2px gap between neighbours where there is room.
  const k = drawn.length, group = band * 0.8, each = group / k, gap = each > 6 ? 2 : 0;
  const yNames = [...new Set(drawn.map((d) => d.rows.y.name))];
  const what = `${kind} chart of ${drawn.length} series by ${drawn[0].rows.x.name}, ${marks.length} points`;

  return (
    <figure style={{ margin: 0 }}>
      {legend}
      <svg viewBox={`0 0 ${W} ${H}`} width="100%" style={{ maxWidth: W, display: "block", fontFamily: "var(--font-mono)", fontSize: 10 }} role="img" aria-label={what}>
        {yat.map((t) => (
          <g key={"y" + t}>
            <line x1={L} x2={L + PW} y1={yAt(t)} y2={yAt(t)} stroke="var(--line)" />
            <text x={L - 6} y={yAt(t) + 3} textAnchor="end" fill="var(--muted)">{numberLabel(t, ystep)}</text>
          </g>
        ))}
        {series.map((p, j) => {
          const d = drawn[j], { color, label } = d.series;
          const tip = (m: Plotted["marks"][number]) => `${label}\n${d.rows.x.name}: ${m.label}\n${d.rows.y.name}: ${m.ylabel}`;
          return (
            <g key={j}>
              {kind === "bar" && p.marks.map((m, i) => {
                const y0 = yAt(0), y1 = yAt(m.y);
                return (
                  <rect key={i} x={L + band * m.x + band * 0.1 + each * j} width={Math.max(1, each - gap)} y={Math.min(y0, y1)} height={Math.max(1, Math.abs(y1 - y0))} fill={color}>
                    <title>{tip(m)}</title>
                  </rect>
                );
              })}
              {kind === "line" && (
                <path d={p.marks.map((m, i) => `${i ? "L" : "M"}${xAt(m.x).toFixed(1)},${yAt(m.y).toFixed(1)}`).join(" ")} fill="none" stroke={color} strokeWidth={2} />
              )}
              {(kind === "scatter" || (kind === "line" && p.marks.length <= 300)) && p.marks.map((m, i) => (
                <circle key={i} cx={xAt(m.x)} cy={yAt(m.y)} r={kind === "scatter" ? 3.5 : 2.5} fill={color} opacity={kind === "scatter" ? 0.7 : 1}
                  stroke="var(--bg)" strokeWidth={kind === "scatter" ? 1 : 0}>
                  <title>{tip(m)}</title>
                </circle>
              ))}
            </g>
          );
        })}
        <line x1={L} x2={L + PW} y1={T + PH + 0.5} y2={T + PH + 0.5} stroke="var(--muted)" />
        {banded
          ? bands.map((b, i) => (i % every === 0 ? (
            <text key={"x" + i} x={xAt(i)} y={H - B + 16} textAnchor="middle" fill="var(--muted)">{short(b)}</text>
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
        <text x={L + PW / 2} y={H - 6} textAnchor="middle" fill="var(--fg)">{drawn[0].rows.x.name}</text>
        {yNames.length === 1 && (
          <text x={12} y={T + PH / 2} textAnchor="middle" fill="var(--fg)" transform={`rotate(-90 12 ${T + PH / 2})`}>{yNames[0]}</text>
        )}
      </svg>
      {lines}
    </figure>
  );
}

/** A line for each series of a layered chart: how many of its rows it draws, those it leaves
 *  out and why, and how much of its answer the rows are. */
function SeriesCaption({ drawn, plotted, note }: { drawn: Drawn[]; plotted: Plotted[]; note?: string }) {
  return (
    <figcaption style={caption}>
      {drawn.map((d, j) => {
        const p = plotted[j], n = p.marks.length;
        const parts = [`${n.toLocaleString()} row${n === 1 ? "" : "s"} drawn`];
        if (p.empty) parts.push(`${p.empty.toLocaleString()} left out, with no value of ${d.rows.x.name} or ${d.rows.y.name}`);
        if (p.repeats) parts.push(`${p.repeats.toLocaleString()} left out, as an earlier row drew its ${d.rows.x.name}`);
        if (j === 0 && note) parts.push(note);
        if (d.longer) parts.push(`its answer was longer than ${LAYER_ROWS} rows, so these are its first`);
        return (
          <div key={j} style={{ display: "flex", gap: 6, alignItems: "baseline" }}>
            <span style={{ position: "relative", top: 1 }}>{swatch(d.series.color)}</span>
            <span><span style={{ color: "var(--fg)" }}>{d.series.label}</span>: {parts.join(" · ")}</span>
          </div>
        );
      })}
    </figcaption>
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

/** What a chart needs to lay saved queries over its answer (ADR-0004, step 2). */
export interface LayerProps {
  /** The workspace's saved queries, by id and name: those a layer can read. */
  queries: { id: string; name: string }[];
  /** Each saved query's last answer in this tab, by its id. */
  answers: Record<string, LayerAnswer>;
  /** Run these saved queries for the tab: each over its connection, else over the tab's source. */
  onRun: (ids: string[]) => void;
}

/** A chart without its layers, to draw its own answer as it was drawn before there were any. */
const ownOnly = ({ layers: _, ...spec }: ChartSpec): ChartSpec => spec;

/** A result shown as its table or its chart, with the chart's settings above it. A chart whose
 *  columns this result doesn't have is not drawn wrong: the first chart that fits is drawn, and
 *  says so. */
export function ResultPane({ columns, rows, mode, chart, onMode, onChart, table, note, layers }: {
  columns: Column[]; rows: Row[]; mode: ResultMode; chart?: ChartSpec | null;
  onMode: (m: ResultMode) => void; onChart: (c: ChartSpec) => void;
  /** The result as a table, drawn by the caller. */
  table: ReactNode;
  /** How much of the answer `rows` is, for the chart's caption (`the first 200 of 5,000 rows`). */
  note?: string;
  /** Saved queries laid over the chart. Absent where a chart draws its own answer only: a cached
   *  run's result, which is an answer kept, not a query run (ADR-0004 open question 6). */
  layers?: LayerProps;
}) {
  const fallback = defaultChart(columns);
  const kept = chart && chartFits(chart, columns) ? chart : null;
  const spec = kept ?? fallback;
  const numbers = columns.filter((c) => scaleOf(c.data_type) === "number");
  const drawable = kindsFor(columns);
  const kinds = KINDS.filter((k) => drawable.includes(k.value));
  const set = (p: Partial<ChartSpec>) => { if (spec) onChart(nextChart(spec, p, columns, fallback)); };
  const [adding, setAdding] = useState(false);
  // A layer runs when its chart is shown with no answer for it: after the tab's query runs (which
  // clears the answers), when the chart is first shown, and when a layer is added. A layer whose
  // saved query is gone is not run.
  const nameOf = (id: string) => layers?.queries.find((q) => q.id === id)?.name;
  const layered = mode === "chart" && layers && spec && spec.kind !== "histogram" ? spec.layers ?? [] : [];
  const want = layers ? layersToRun(layered, layers.answers, (id) => nameOf(id) !== undefined).join("\n") : "";
  useEffect(() => { if (want && layers) layers.onRun(want.split("\n")); }, [want]); // eslint-disable-line react-hooks/exhaustive-deps
  const xCol = spec ? columns.find((c) => c.name === spec.x) : undefined;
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
            {layers && spec.kind !== "histogram" && (
              <Button size="sm" onClick={() => setAdding(true)} disabled={adding || !layers.queries.length || (spec.layers?.length ?? 0) >= LAYERS_MAX}
                title={!layers.queries.length ? "save a query first: a layer is a saved query's answer, drawn over this chart"
                  : (spec.layers?.length ?? 0) >= LAYERS_MAX ? `a chart lays at most ${LAYERS_MAX} saved queries over its own answer`
                    : "lay a saved query's answer over this chart, along the same x"}>+ Layer</Button>
            )}
          </div>
          {adding && layers && xCol && spec.kind !== "histogram" && (
            <LayerPicker chartX={xCol} queries={layers.queries} answers={layers.answers} onRun={layers.onRun}
              onAdd={(l) => { setAdding(false); set({ layers: addLayer(spec, l) }); }} onCancel={() => setAdding(false)} />
          )}
          {chartFits(spec, columns)
            ? <LayersOver spec={spec} columns={columns} rows={rows} note={note} layers={layers} nameOf={nameOf} set={set} />
            : <div style={caption}>Pick a number for y: this kind draws a number against {spec.x}.</div>}
        </div>
      )}
    </div>
  );
}

/** The chart, with the saved queries laid over it that can be drawn, and under it a line for each
 *  layer: drawn, running, failed, refused or gone, each with its colour and a remove button. A
 *  layer that can't be drawn never stops the chart (ADR-0004 decision 3). */
function LayersOver({ spec, columns, rows, note, layers, nameOf, set }: {
  spec: ChartSpec; columns: Column[]; rows: Row[]; note?: string; layers?: LayerProps;
  nameOf: (id: string) => string | undefined; set: (p: Partial<ChartSpec>) => void;
}) {
  const all = spec.layers ?? [];
  if (!all.length) return <Chart spec={spec} columns={columns} rows={rows} note={note} />;
  const own = <Chart spec={ownOnly(spec)} columns={columns} rows={rows} note={note} />;
  const count = `${all.length} layer${all.length === 1 ? "" : "s"}`;
  if (!layers) return <>{own}<div style={caption}>This chart's {count} {all.length === 1 ? "is" : "are"} drawn when its query runs in a tab, not over a kept result: this is its own answer only.</div></>;
  if (spec.kind === "histogram") return <>{own}<div style={caption}>This chart's {count} {all.length === 1 ? "is" : "are"} not drawn on a histogram: change its kind to draw {all.length === 1 ? "it" : "them"}.</div></>;

  const xCol = columns.find((c) => c.name === spec.x)!;
  const yCol = columns.find((c) => c.name === spec.y)!;
  const named = seriesOf(spec, nameOf);
  const slots = layerSlots(spec);
  const drawn: Drawn[] = [{ series: named[0], rows: { x: xCol, y: yCol, rows }, longer: false }];
  const states = all.map((l, i): { text: string; tone: "muted" | "err" } => {
    const a = answerOf(layers.answers, l.query);
    if (nameOf(l.query) === undefined || (a && "gone" in a)) return { text: "the saved query it read is gone from this workspace", tone: "err" };
    if (!a || "busy" in a) return { text: "running…", tone: "muted" };
    if ("error" in a) return { text: `failed: ${a.error}`, tone: "err" };
    const why = layerRefusal(l, xCol, a.columns);
    if (why) return { text: `not drawn: ${why}`, tone: "err" };
    drawn.push({ series: named[i + 1], rows: { x: a.columns.find((c) => c.name === l.x)!, y: a.columns.find((c) => c.name === l.y)!, rows: a.rows }, longer: a.longer });
    return { text: "drawn", tone: "muted" };
  });
  const remove = (i: number) => set({ layers: removeLayer(spec, i) });
  const recolour = (i: number, color: Slot) => set({ layers: all.map((l, j) => (j === i ? { ...l, color } : l)) });
  return (
    <>
      {drawn.length > 1 ? <LayeredChart kind={spec.kind as Exclude<ChartKind, "histogram">} drawn={drawn} note={note} /> : own}
      <div role="list" aria-label="layers" style={{ display: "flex", flexDirection: "column", gap: 4, marginTop: 10 }}>
        {all.map((l, i) => (
          <div key={i} role="listitem" style={{ display: "flex", gap: 8, alignItems: "center", flexWrap: "wrap", fontSize: "var(--text-12)" }}>
            {swatch(slotColor(slots[i]))}
            <span style={{ color: "var(--fg)" }}>{l.label ?? nameOf(l.query) ?? "a saved query"}</span>
            <code style={{ color: "var(--muted)" }}>{l.x} → {l.y}</code>
            <span style={{ color: states[i].tone === "err" ? "var(--err-fg)" : "var(--muted)" }}>{states[i].text}</span>
            <Select value={slots[i]} onChange={(v) => recolour(i, v as Slot)} title="this layer's colour" style={{ padding: "1px 4px", fontSize: "var(--text-12)" }}
              options={SLOTS.map((s) => ({ value: s.slot, label: s.name }))} />
            <Button size="sm" onClick={() => remove(i)} title="take this layer off the chart (the saved query stays)">Remove</Button>
          </div>
        ))}
      </div>
    </>
  );
}

/** Picks a saved query to lay over a chart whose x is `chartX`: runs it, then offers the columns of
 *  its answer that lie along the chart's x, and its numbers for y. One that has none says why. */
function LayerPicker({ chartX, queries, answers, onRun, onAdd, onCancel }: {
  chartX: Column; queries: { id: string; name: string }[]; answers: Record<string, LayerAnswer>;
  onRun: (ids: string[]) => void; onAdd: (l: Layer) => void; onCancel: () => void;
}) {
  const [id, setId] = useState("");
  const [x, setX] = useState<string | null>(null);
  const [y, setY] = useState<string | null>(null);
  const a = id ? answerOf(answers, id) : undefined;
  // Asked again whenever it has no answer: a run of the tab clears the answers while this is open.
  const has = !id || a !== undefined;
  useEffect(() => { if (!has) onRun([id]); }, [id, has]); // eslint-disable-line react-hooks/exhaustive-deps
  const name = queries.find((q) => q.id === id)?.name ?? "";
  const cols = a && "columns" in a ? a.columns : null;
  const xs = cols ? cols.filter((c) => layerXRefusal(chartX, c) === null).map((c) => c.name) : [];
  const ys = cols ? cols.filter((c) => scaleOf(c.data_type) === "number").map((c) => c.name) : [];
  const xPick = x && xs.includes(x) ? x : xs.includes(chartX.name) ? chartX.name : xs[0];
  const yPick = y && ys.includes(y) ? y : ys.find((n) => n !== xPick) ?? ys[0];
  const say = (t: string) => <span style={{ color: "var(--muted)" }}>{t}</span>;
  let body: ReactNode = null;
  if (!id) body = say("A saved query's answer, drawn over this chart along its x.");
  else if (!a || "busy" in a) body = say(`Running ${name}…`);
  else if ("error" in a) body = say(`${name} failed: ${a.error}`);
  else if ("gone" in a) body = say("That saved query is gone from this workspace.");
  else if (!xs.length) body = say(`No column of its answer lies along the chart's x: ${chartX.name} is ${axisNameOf(chartX)}, and none of its ${cols!.length} columns is.`);
  else if (!ys.length) body = say("No column of its answer is a number to draw up y.");
  else body = (<>
    {say("x")}<Select value={xPick!} onChange={setX} options={xs} title={`a column of its answer that is ${axisNameOf(chartX)}, as the chart's x is`} />
    {say("y")}<Select value={yPick!} onChange={setY} options={ys} title="a number of its answer" />
    <Button size="sm" variant="primary" onClick={() => onAdd({ query: id, x: xPick!, y: yPick! })}>Add layer</Button>
  </>);
  return (
    <div role="group" aria-label="add a layer" style={{ display: "flex", gap: 8, alignItems: "center", flexWrap: "wrap", margin: "0 0 10px", fontSize: "var(--text-12)" }}>
      <Select value={id} onChange={(v) => { setId(v); setX(null); setY(null); }} title="the saved query to lay over the chart"
        options={[{ value: "", label: "a saved query…" }, ...queries.map((q) => ({ value: q.id, label: q.name }))]} />
      {body}
      <Button size="sm" onClick={onCancel}>Cancel</Button>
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

