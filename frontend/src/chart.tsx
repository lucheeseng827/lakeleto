// chart — one chart of one answer (0.6, ADR-0003 item a). A SQL tab's result, or a cached run,
// drawn as a bar, line, area, scatter, donut or histogram, by hand in SVG on viz.tsx's primitives:
// no chart library, as the app is embedded in the binary. A bar, line, area or point can be drawn
// in a look (a gradient, a hatch, dots, dashes, a glow) and a line in a curve: SVG defs of the
// series' own colour, which change how a mark is painted and no value it shows. Not a dashboard: no layout, inputs or sharing —
// those are dagpane's. The chart's settings live with its tab and its saved query.
// A chart is drawn from a list of series, each in a colour of the palette (ADR-0004, step 1): its
// own answer, then up to four saved queries laid over it, each run when the tab runs (step 2). Its
// own answer is one series, or one for each value of a column; bars and areas can stack (step 3).
import { useEffect, useId, useState, type ReactNode } from "react";
import type { Bin, Column, Row } from "./api";
import {
  across, addLayer, answerOf, arcPath, areaPathOf, asDrawn, axisNameOf, betweenPathOf, chartAsked, chartFits, continuous, curvesFor, DAY, defaultChart, donutSlices, evenBins, kindsFor, labelOf,
  layered, layerRefusal, layerSlots, LAYER_ROWS, LAYERS_MAX, layerXRefusal, legendOf, layersToRun, looksFor, nextChart, niceStep, numberLabel, pathOf,
  plotSeries, removeLayer, roundBins, scaleOf, seriesOf, slotColor, SLOTS, splitColumn, splitRows, stackable, stackTotal, ticks, valueOf, zeroBased, type ChartAsk, type ChartKind, type ChartSpec, type Curve,
  type Layer, type LayerAnswer, type Look, type Plotted, type ResultMode, type Series, type SeriesRows, type Slot,
} from "./chartmath";
import { Banner, Button, Select } from "./components";
import { HistogramDetail } from "./viz";

export type { ChartKind, ChartSpec, LayerAnswer, ResultMode, SavedViz, Slot } from "./chartmath";

interface Point { x: number; y: number; label: string; ylabel: string; }

const W = 760, H = 320, L = 64, R = 16, T = 12, B = 44;
const PW = W - L - R, PH = H - T - B;

/** A kind drawn along an x and up a y. */
type AxisKind = Exclude<ChartKind, "histogram" | "donut">;
/** A mark of a series where it is drawn: its centre, its hover text, and a bar's left edge. In a
 *  stack, `by` is the y it stands on; `filler` is a place an area passes through with no row there. */
interface Dot { cx: number; cy: number; tip: string; bx: number; by?: number; filler?: boolean; }

/** An id for a chart's SVG defs that no other chart on the page has. React's ids hold colons,
 *  which a `url(#…)` reference would need escaped. */
const useDefsId = () => "c" + useId().replace(/[^A-Za-z0-9_-]/g, "");

/** The defs a series' look needs, in its own colour: a gradient, a pattern or a filter, named
 *  `id`. The look is one of a fixed set of names and the colour a palette variable, so nothing
 *  the user typed is written here. */
function LookDefs({ id, kind, look, color, y0, span }: { id: string; kind: ChartKind; look?: Look; color: string; y0: number; span?: [number, number] }) {
  if (!look || look === "dashed") return null;
  if (look === "glow") {
    // In the plot's own units: a level line has a box of no height, which a filter sized by its
    // mark's box would draw as nothing.
    return (
      <filter id={id} filterUnits="userSpaceOnUse" x={0} y={0} width={W} height={H}>
        <feGaussianBlur in="SourceGraphic" stdDeviation={5} result="blur" />
        <feMerge><feMergeNode in="blur" /><feMergeNode in="blur" /><feMergeNode in="SourceGraphic" /></feMerge>
      </filter>
    );
  }
  if (look === "gradient") {
    // A bar fades along its own length, from its value's end to the baseline: down for a bar
    // above zero, up (the second gradient) for one below. An area fades towards its baseline
    // from both sides: from the top of the plot down to it, and from the bottom up to it, so
    // an area under zero is filled as one over it is. One in a stack fades over
    // `span`, from its furthest value to where it stands nearest zero, or those at the bottom of
    // the stack would be too faint to tell apart. (Its path is closed on the baseline, so the
    // path's own box is not that.)
    if (span) {
      return (
        <linearGradient id={id} gradientUnits="userSpaceOnUse" x1={0} y1={span[0]} x2={0} y2={span[1]}>
          <stop offset="0" style={{ stopColor: color, stopOpacity: 0.75 }} /><stop offset="1" style={{ stopColor: color, stopOpacity: 0.25 }} />
        </linearGradient>
      );
    }
    return kind === "bar" ? (<>
      <linearGradient id={id} x1="0" y1="0" x2="0" y2="1">
        <stop offset="0" style={{ stopColor: color, stopOpacity: 1 }} /><stop offset="1" style={{ stopColor: color, stopOpacity: 0.25 }} />
      </linearGradient>
      <linearGradient id={`${id}-below`} x1="0" y1="1" x2="0" y2="0">
        <stop offset="0" style={{ stopColor: color, stopOpacity: 1 }} /><stop offset="1" style={{ stopColor: color, stopOpacity: 0.25 }} />
      </linearGradient>
    </>) : (
      <linearGradient id={id} gradientUnits="userSpaceOnUse" x1={0} y1={T} x2={0} y2={T + PH}>
        <stop offset="0" style={{ stopColor: color, stopOpacity: 0.55 }} />
        <stop offset={Math.min(1, Math.max(0, (y0 - T) / PH))} style={{ stopColor: color, stopOpacity: 0.02 }} />
        <stop offset="1" style={{ stopColor: color, stopOpacity: 0.55 }} />
      </linearGradient>
    );
  }
  if (look === "hatched") {
    return (
      <pattern id={id} patternUnits="userSpaceOnUse" width={7} height={7} patternTransform="rotate(45)">
        <rect width={7} height={7} fill={color} opacity={0.14} />
        <line x1={0} y1={0} x2={0} y2={7} stroke={color} strokeWidth={2.5} />
      </pattern>
    );
  }
  return (
    <pattern id={id} patternUnits="userSpaceOnUse" width={7} height={7}>
      <rect width={7} height={7} fill={color} opacity={0.1} />
      <circle cx={3.5} cy={3.5} r={1.3} fill={color} />
    </pattern>
  );
}

/** One series' marks: bars from the baseline `y0`, a line or an area through its points in the
 *  chart's curve, points, each in the series' colour and the chart's look. With no look and no
 *  curve a bar, a line and a point are drawn as they were before there were any. */
function Marks({ kind, look, curve, id, color, dots, bw, y0, ring }: {
  kind: AxisKind; look?: Look; curve?: Curve; id: string; color: string; dots: Dot[]; bw: number; y0: number;
  /** Points ringed in the surface colour, to part those of several series. */
  ring?: boolean;
}) {
  const paint = look && look !== "dashed" && look !== "glow" ? `url(#${id})` : null;
  const glow = look === "glow" ? `url(#${id})` : undefined;
  const xy = dots.map((d) => ({ x: d.cx, y: d.cy }));
  const lined = kind === "line" || kind === "area";
  const stacked = dots.some((d) => d.by !== undefined);
  // A bar in a stack gives up a sliver at its foot, to part it from the one it stands on: its end
  // stays where the sum is.
  const bar = (d: Dot) => {
    const foot = d.by ?? y0, h = Math.abs(d.cy - foot), part = d.by !== undefined && d.by !== y0 && h > 5 ? 1.5 : 0;
    return { y: d.cy <= foot ? d.cy : foot + part, height: stacked ? h - part : Math.max(1, h) };
  };
  return (
    <g filter={glow}>
      {kind === "bar" && dots.map((d, i) => (
        <rect key={i} x={d.bx} width={Math.max(1, bw)} {...bar(d)}
          fill={paint ? (look === "gradient" && d.cy > (d.by ?? y0) ? `url(#${id}-below)` : paint) : color}
          stroke={look === "hatched" ? color : undefined}>
          <title>{d.tip}</title>
        </rect>
      ))}
      {kind === "area" && (stacked
        ? <path d={betweenPathOf(xy, dots.map((d) => ({ x: d.cx, y: d.by ?? y0 })), y0, curve)} fillRule="evenodd" fill={paint ?? color} fillOpacity={paint ? 1 : 0.5} stroke="none" />
        : <path d={areaPathOf(xy, y0, curve)} fill={paint ?? color} fillOpacity={paint ? 1 : 0.22} stroke="none" />)}
      {lined && <path d={pathOf(xy, curve)} fill="none" stroke={color} strokeWidth={2} strokeDasharray={look === "dashed" ? "7 5" : undefined} />}
      {(kind === "scatter" || (lined && dots.reduce((n, d) => n + (d.filler ? 0 : 1), 0) <= 300)) && dots.map((d, i) => (d.filler ? null :
        <circle key={i} cx={d.cx} cy={d.cy} r={kind === "scatter" ? 3.5 : 2.5} fill={color} opacity={kind === "scatter" ? 0.7 : 1}
          stroke={ring ? "var(--bg)" : undefined} strokeWidth={ring ? (kind === "scatter" ? 1 : 0) : undefined}>
          <title>{d.tip}</title>
        </circle>
      ))}
    </g>
  );
}

const share = (s: number) => `${(100 * s).toFixed(s < 0.1 ? 1 : 0)}%`;
const DR = 150, R1 = 132, R0 = 84;

/** A donut of `rows`: a slice to each row with a positive number, as its share of their sum, with
 *  the sum in the middle and every slice's name, number and share listed beside it. Past seven
 *  slices the smallest are one grey slice. Shares of a whole only: to compare close values, bars
 *  read better, and the kind select is one click away. */
function Donut({ spec, columns, rows, note }: { spec: ChartSpec; columns: Column[]; rows: Row[]; note?: string }) {
  const id = useDefsId();
  const xCol = columns.find((c) => c.name === spec.x)!, yCol = columns.find((c) => c.name === spec.y)!;
  const { slices, total, left } = donutSlices(xCol, yCol, rows);
  const leftOut = left > 0 ? ` · ${left.toLocaleString()} left out, with no ${spec.y} above zero: a slice has a size` : "";
  if (!slices.length) {
    return <figure style={{ margin: 0 }}><div style={caption}>No row has a {spec.y} above zero to draw a slice of.</div><figcaption style={caption}>0 rows drawn{leftOut}{note ? ` · ${note}` : ""}</figcaption></figure>;
  }
  const drawn = rows.length - left;
  const folded = slices[slices.length - 1].color === "var(--muted)" ? drawn - (slices.length - 1) : 0;
  const sum = total.toLocaleString(undefined, { maximumFractionDigits: 2 });
  return (
    <figure style={{ margin: 0 }}>
      <div style={{ display: "flex", gap: 24, alignItems: "center", flexWrap: "wrap" }}>
        <svg viewBox={`0 0 ${2 * DR} ${2 * DR}`} width={2 * DR} style={{ maxWidth: "100%", flex: "none", display: "block" }}
          role="img" aria-label={`donut chart of ${spec.y} by ${spec.x}, ${slices.length} slices of ${sum}`}>
          <defs><LookDefs id={id} kind="donut" look={spec.look} color="" y0={0} /></defs>
          {/* The glow is a filter in the plot's units, sized for the wide plot: here it need only cover the ring. */}
          <g filter={spec.look === "glow" ? `url(#${id})` : undefined}>
            {slices.map((s, i) => (
              <path key={i} d={arcPath(DR, DR, R0, R1, s.from, s.to)} fill={s.color} fillRule="evenodd" stroke="var(--bg)" strokeWidth={2} strokeLinejoin="round">
                <title>{`${spec.x}: ${s.label}\n${spec.y}: ${s.ylabel}\n${share(s.share)} of ${sum}`}</title>
              </path>
            ))}
          </g>
          <text x={DR} y={DR + 2} textAnchor="middle" fill="var(--fg)" style={{ fontFamily: "var(--font-sans)", fontSize: 24, fontWeight: 600 }}>{sum}</text>
          <text x={DR} y={DR + 22} textAnchor="middle" fill="var(--muted)" style={{ fontFamily: "var(--font-sans)", fontSize: 12 }}>{yCol.name.length > 22 ? yCol.name.slice(0, 21) + "…" : yCol.name}</text>
        </svg>
        <table style={{ borderCollapse: "collapse", fontSize: "var(--text-12)", color: "var(--fg)" }} aria-label={`the slices: ${spec.x}, ${spec.y} and share`}>
          <tbody>
            {slices.map((s, i) => (
              <tr key={i}>
                <td style={{ padding: "3px 8px 3px 0" }}>{swatch(s.color)}</td>
                <td style={{ padding: "3px 16px 3px 0", maxWidth: 260, overflow: "hidden", textOverflow: "ellipsis", whiteSpace: "nowrap" }} title={s.label}>{s.label}</td>
                <td style={{ padding: "3px 16px 3px 0", textAlign: "right", fontVariantNumeric: "tabular-nums" }}>{s.value.toLocaleString(undefined, { maximumFractionDigits: 2 })}</td>
                <td style={{ padding: "3px 0", textAlign: "right", color: "var(--muted)", fontVariantNumeric: "tabular-nums" }}>{share(s.share)}</td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
      <figcaption style={caption}>
        {drawn.toLocaleString()} row{drawn === 1 ? "" : "s"} drawn{folded ? `, the ${folded.toLocaleString()} smallest as one slice` : ""}{leftOut}{note ? ` · ${note}` : ""}
      </figcaption>
    </figure>
  );
}

/** One chart of `rows`, as `spec` says. `note` says how much of the answer the rows are. */
export function Chart({ spec, columns, rows, note }: { spec: ChartSpec; columns: Column[]; rows: Row[]; note?: string }) {
  const xCol = columns.find((c) => c.name === spec.x)!;
  const sx = scaleOf(xCol.data_type);
  const series = seriesOf(spec);
  const { color } = series[0];
  const legend = <Legend entries={legendOf(series)} />;
  const id = useDefsId();
  if (spec.kind === "donut") return <Donut spec={spec} columns={columns} rows={rows} note={note} />;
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
  const kind: AxisKind = spec.kind;
  if ((kind === "line" || kind === "area") && continuous(sx)) points.sort((a, b) => a.x - b.x);
  const left = rows.length - points.length;
  if (!points.length) {
    return <figure style={{ margin: 0 }}><div style={caption}>No row has both {spec.x} and {spec.y} to draw.</div><Caption drawn={0} left={left} what={`${spec.x} or ${spec.y}`} note={note} /></figure>;
  }

  // y: bars and areas stand on zero, so their axis includes it; lines and points span their values.
  let ylo = Math.min(...points.map((p) => p.y)), yhi = Math.max(...points.map((p) => p.y));
  if (zeroBased(kind)) { ylo = Math.min(0, ylo); yhi = Math.max(0, yhi); }
  if (ylo === yhi) { ylo -= 1; yhi += 1; }
  // The axis runs from a tick to a tick, so the highest and lowest values sit under a label.
  const ystep = niceStep(yhi - ylo, 5);
  ylo = Math.floor(ylo / ystep) * ystep; yhi = Math.ceil(yhi / ystep) * ystep;
  const yat = across(ylo, yhi, ystep);
  const yAt = (v: number) => T + PH - ((v - ylo) / (yhi - ylo)) * PH;

  // x: a number or a time along a scale; categories (and bars) one band per row, in row order.
  const banded = kind === "bar" || !continuous(sx);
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
      <svg viewBox={`0 0 ${W} ${H}`} width="100%" overflow="visible" style={{ maxWidth: W, display: "block", fontFamily: "var(--font-mono)", fontSize: 10 }}
        role="img" aria-label={`${kind} chart of ${spec.y} by ${spec.x}, ${points.length} points`}>
        <defs><LookDefs id={id} kind={kind} look={spec.look} color={color} y0={yAt(0)} /></defs>
        {yat.map((t) => (
          <g key={"y" + t}>
            <line x1={L} x2={L + PW} y1={yAt(t)} y2={yAt(t)} stroke="var(--line)" />
            <text x={L - 6} y={yAt(t) + 3} textAnchor="end" fill="var(--muted)">{numberLabel(t, ystep)}</text>
          </g>
        ))}
        <Marks kind={kind} look={spec.look} curve={spec.curve} id={id} color={color} bw={band * 0.8} y0={yAt(0)}
          dots={points.map((p, i) => ({ cx: xAt(p, i), cy: yAt(p.y), tip: tip(p), bx: L + band * i + band * 0.1 }))} />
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

/** A series of a chart of several: its rows as a chart reads them, how it is named and coloured,
 *  and whether its answer had more rows than were drawn. */
interface Drawn { series: Series; rows: SeriesRows; longer: boolean; }
/** A chart's own answer split into series by a column: the first `n` drawn, of the rows of `whole`,
 *  and the values and rows left out. */
interface SplitBy { by: string; n: number; whole: SeriesRows; left: { values: number; rows: number } | null; }

/** A chart of a list of series (ADR-0004): the chart's own answer, whole (step 2) or split by a
 *  column (step 3), and the saved queries laid over it, along one x and up one y. A chart of one
 *  series, not split, is `Chart`, drawn as it always was. Bars of a band stand side by side in
 *  series order, or, with `stack`, on each other. */
function LayeredChart({ kind, look, curve, stack, drawn, split, note }: {
  kind: AxisKind; look?: Look; curve?: Curve; stack?: boolean; drawn: Drawn[]; split?: SplitBy; note?: string;
}) {
  const id = useDefsId();
  const stacks = !!stack && stackable(kind);
  // The plot's y of a stacked area's furthest value from zero, and of its nearest edge to it.
  const spanOf = (ms: Plotted["marks"]): [number, number] => {
    const ends = ms.flatMap((m) => [m.y, m.base ?? 0]), below = ms.some((m) => m.y < (m.base ?? 0));
    const hi = Math.max(0, ...ends), lo = Math.min(...ends);
    return below ? [yAt(lo), yAt(Math.max(...ends))] : [yAt(hi), yAt(lo)];
  };
  const others = drawn.findIndex((d) => d.series.color === "var(--muted)");
  const { banded, bands, series, gaps } = plotSeries(kind, drawn.map((d) => d.rows), { stack: stacks, whole: split?.whole });
  const sx = scaleOf(drawn[0].rows.x.data_type);
  const marks = series.flatMap((p) => p.marks);
  // A split names its series even when there is one: its colour is of a value, not of the chart.
  const legend = <Legend entries={split ? drawn.map((d) => d.series) : legendOf(drawn.map((d) => d.series))} />;
  const lines = <SeriesCaption drawn={drawn} plotted={series} split={split} gaps={gaps} note={note} />;
  if (!marks.length) {
    return <figure style={{ margin: 0 }}>{legend}<div style={caption}>No row of any series has both an x and a y to draw.</div>{lines}</figure>;
  }

  // y: as `Chart`, across every series; of a stack, across the ends of its marks.
  let ylo = Infinity, yhi = -Infinity;
  for (const m of marks) { ylo = Math.min(ylo, m.y); yhi = Math.max(yhi, m.y); }
  if (zeroBased(kind)) { ylo = Math.min(0, ylo); yhi = Math.max(0, yhi); }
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
  // A stack has the whole width, and so has the one bar of a band when a split leaves each band one
  // (coloured by the column along x).
  const solo = stacks || (!!split && drawn.length === split.n && new Set(marks.map((m) => m.x)).size === marks.length);
  const k = solo ? 1 : drawn.length, group = band * 0.8, each = group / k, gap = !solo && each > 6 ? 2 : 0;
  const yNames = [...new Set(drawn.map((d) => d.rows.y.name))];
  const what = `${stacks ? "stacked " : ""}${kind} chart of ${drawn.length} series by ${drawn[0].rows.x.name}, ${marks.filter((m) => !m.filler).length} points`;

  return (
    <figure style={{ margin: 0 }}>
      {legend}
      <svg viewBox={`0 0 ${W} ${H}`} width="100%" overflow="visible" style={{ maxWidth: W, display: "block", fontFamily: "var(--font-mono)", fontSize: 10 }} role="img" aria-label={what}>
        <defs>{drawn.map((d, j) => <LookDefs key={j} id={`${id}-${j}`} kind={kind} look={look} color={d.series.color} y0={yAt(0)} span={stacks && kind === "area" ? spanOf(series[j].marks) : undefined} />)}</defs>
        {yat.map((t) => (
          <g key={"y" + t}>
            <line x1={L} x2={L + PW} y1={yAt(t)} y2={yAt(t)} stroke="var(--line)" />
            <text x={L - 6} y={yAt(t) + 3} textAnchor="end" fill="var(--muted)">{numberLabel(t, ystep)}</text>
          </g>
        ))}
        {/* The grey points of a split's others go under the coloured ones, which they would hide. */}
        {[...series.keys()].sort((a, b) => (kind === "scatter" ? Number(b === others) - Number(a === others) : 0)).map((j) => {
          const p = series[j], d = drawn[j], { color, label } = d.series;
          const tip = (m: Plotted["marks"][number]) => `${label}\n${d.rows.x.name}: ${m.label}\n${d.rows.y.name}: ${m.ylabel}${stacks ? `\nthe stack: ${stackTotal(m)}` : ""}`;
          return (
            <Marks key={j} kind={kind} look={look} curve={curve} id={`${id}-${j}`} color={color} bw={each - gap} y0={yAt(0)} ring
              dots={p.marks.map((m) => ({ cx: xAt(m.x), cy: yAt(m.y), tip: tip(m), bx: L + band * m.x + band * 0.1 + (solo ? 0 : each * j),
                ...(m.base !== undefined ? { by: yAt(m.base) } : {}), ...(m.filler ? { filler: true } : {}) }))} />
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
 *  out and why, and how much of its answer the rows are. The series of a split are one answer, and
 *  have one line. */
function SeriesCaption({ drawn, plotted, split, gaps, note }: { drawn: Drawn[]; plotted: Plotted[]; split?: SplitBy; gaps: number; note?: string }) {
  const rows = (n: number) => `${n.toLocaleString()} row${n === 1 ? "" : "s"}`;
  const own = plotted.slice(0, split?.n ?? 0), sum = (f: (p: Plotted) => number) => own.reduce((a, p) => a + f(p), 0);
  const x = drawn[0].rows.x.name;
  const whole: string[] = [];
  if (split) {
    whole.push(`${rows(sum((p) => p.drawn))} drawn, as ${split.n} series by ${split.by}`);
    if (split.left) whole.push(`${rows(split.left.rows)} left out, of the ${split.left.values.toLocaleString()} values of ${split.by} smallest in ${drawn[0].rows.y.name}: there are more than there are colours`);
    if (sum((p) => p.empty)) whole.push(`${sum((p) => p.empty).toLocaleString()} left out, with no value of ${x} or ${drawn[0].rows.y.name}`);
    if (sum((p) => p.repeats)) whole.push(`${sum((p) => p.repeats).toLocaleString()} left out, as an earlier row drew the same ${x === split.by ? x : `${x} and ${split.by}`}: add them up in the SQL to draw their sum`);
    if (note) whole.push(note);
  }
  return (
    <figcaption style={caption}>
      {split && <div>{whole.join(" · ")}</div>}
      {drawn.map((d, j) => {
        if (split && j < split.n) return null;
        const p = plotted[j];
        const parts = [`${rows(p.drawn)} drawn`];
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
      {gaps > 0 && <div>{gaps.toLocaleString()} value{gaps === 1 ? "" : "s"} of {x} {gaps === 1 ? "has" : "have"} no row in some series, which add{gaps === 1 ? "s" : ""} nothing to the stack there</div>}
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
  { value: "bar", label: "Bar" }, { value: "line", label: "Line" }, { value: "area", label: "Area" }, { value: "scatter", label: "Scatter" },
  { value: "donut", label: "Donut" }, { value: "histogram", label: "Histogram" },
];
const LOOK_NAMES: Record<Look, string> = { gradient: "Gradient", hatched: "Hatched", dotted: "Dotted", dashed: "Dashed", glow: "Glow" };
const CURVE_NAMES: Record<Curve, string> = { smooth: "Smooth", step: "Steps" };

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

/** What a chart draws, as one plot: several series, or its own answer as it always was. */
function Plot({ spec, columns, rows, note, laid }: { spec: ChartSpec; columns: Column[]; rows: Row[]; note?: string; laid: Laid }) {
  const { drawn, split } = laid;
  const gone = spec.series && layered(spec.kind) && !splitColumn(spec, columns);
  return (
    <>
      {spec.kind !== "histogram" && spec.kind !== "donut" && (split || drawn.length > 1)
        ? <LayeredChart kind={spec.kind} look={spec.look} curve={spec.curve} stack={spec.stack} drawn={drawn} split={split} note={note} />
        : <Chart spec={ownOnly(spec)} columns={columns} rows={rows} note={note} />}
      {gone && <div style={caption}>Not coloured by {spec.series}: this answer has no such column.</div>}
    </>
  );
}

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
  const laid = mode === "chart" && layers && spec && layered(spec.kind) ? spec.layers ?? [] : [];
  const want = layers ? layersToRun(laid, layers.answers, (id) => nameOf(id) !== undefined).join("\n") : "";
  useEffect(() => { if (want && layers) layers.onRun(want.split("\n")); }, [want]); // eslint-disable-line react-hooks/exhaustive-deps
  const xCol = spec ? columns.find((c) => c.name === spec.x) : undefined;
  const splitBy = spec ? splitColumn(spec, columns) : undefined;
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
            {curvesFor(spec.kind).length > 0 && (
              <Select value={spec.curve ?? ""} onChange={(v) => set({ curve: (v || undefined) as Curve | undefined })} title="how the line joins its points"
                options={[{ value: "", label: "Straight" }, ...curvesFor(spec.kind).map((c) => ({ value: c, label: CURVE_NAMES[c] }))]} />
            )}
            {looksFor(spec.kind).length > 0 && (
              <Select value={spec.look ?? ""} onChange={(v) => set({ look: (v || undefined) as Look | undefined })} title="how the marks are drawn: the values and the axes stay as they are"
                options={[{ value: "", label: "Plain" }, ...looksFor(spec.kind).map((l) => ({ value: l, label: LOOK_NAMES[l] }))]} />
            )}
            <span style={{ color: "var(--muted)", fontSize: "var(--text-12)" }}>{spec.kind === "histogram" ? "of" : spec.kind === "donut" ? "slices" : "x"}</span>
            <Select value={spec.x} onChange={(v) => set({ x: v })} title="the column along x"
              options={columns.filter((c) => spec.kind !== "histogram" || continuous(scaleOf(c.data_type))).map((c) => c.name)} />
            {spec.kind !== "histogram" && (<>
              <span style={{ color: "var(--muted)", fontSize: "var(--text-12)" }}>{spec.kind === "donut" ? "sized by" : "y"}</span>
              <Select value={spec.y ?? ""} onChange={(v) => set({ y: v })} title={spec.kind === "donut" ? "the number each slice is a share of" : "the number up y"} options={numbers.map((c) => c.name)} />
            </>)}
            {layered(spec.kind) && (splitBy || columns.some((c) => c.name !== spec.y)) && (<>
              <span style={{ color: "var(--muted)", fontSize: "var(--text-12)" }}>colour by</span>
              <Select value={splitBy?.name ?? ""} onChange={(v) => set({ series: v || undefined })} title="a column to draw a series for each value of"
                options={[{ value: "", label: "nothing" }, ...columns.filter((c) => c.name !== spec.y).map((c) => ({ value: c.name, label: c.name }))]} />
            </>)}
            {stackable(spec.kind) && (splitBy || (layers && (spec.layers?.length ?? 0) > 0)) && (
              <Select value={spec.stack ? "stack" : ""} onChange={(v) => set({ stack: v === "stack" })} title="how the series share the plot: stacked, a stack's height is their sum"
                options={[{ value: "", label: spec.kind === "bar" ? "Side by side" : "Overlaid" }, { value: "stack", label: "Stacked" }]} />
            )}
            {/* A donut's slices, and the series of a split, take the palette in order: no one colour to pick. */}
            {spec.kind !== "donut" && !splitBy && (<>
              <span style={{ color: "var(--muted)", fontSize: "var(--text-12)", display: "inline-flex", alignItems: "center", gap: 6 }}>colour {swatch(slotColor(spec.color))}</span>
              <Select value={spec.color ?? "s1"} onChange={(v) => set({ color: v as Slot })} title="the chart's colour"
                options={SLOTS.map((s) => ({ value: s.slot, label: s.name }))} />
            </>)}
            {layers && layered(spec.kind) && (
              <Button size="sm" onClick={() => setAdding(true)} disabled={adding || !layers.queries.length || (spec.layers?.length ?? 0) >= LAYERS_MAX}
                title={!layers.queries.length ? "save a query first: a layer is a saved query's answer, drawn over this chart"
                  : (spec.layers?.length ?? 0) >= LAYERS_MAX ? `a chart lays at most ${LAYERS_MAX} saved queries over its own answer`
                    : "lay a saved query's answer over this chart, along the same x"}>+ Layer</Button>
            )}
          </div>
          {adding && layers && xCol && layered(spec.kind) && (
            <LayerPicker chartX={xCol} queries={layers.queries} answers={layers.answers} onRun={layers.onRun}
              onAdd={(l) => { setAdding(false); set({ layers: addLayer(asDrawn(spec, columns), l) }); }} onCancel={() => setAdding(false)} />
          )}
          {chartFits(spec, columns)
            ? <LayersOver spec={spec} columns={columns} rows={rows} note={note} layers={layers} nameOf={nameOf} set={set} />
            : <div style={caption}>Pick a number for y: this kind draws a number against {spec.x}.</div>}
        </div>
      )}
    </div>
  );
}

interface Laid { drawn: Drawn[]; split?: SplitBy; states: { text: string; tone: "muted" | "err" }[]; }
/** What a chart draws: its own answer, whole or split by a column, then each layer's that can be,
 *  and what became of each layer. With no `answer` to ask, its own answer only. */
function laidOver(spec: ChartSpec, columns: Column[], rows: Row[], nameOf: (id: string) => string | undefined, answer: ((l: Layer) => LayerAnswer | undefined) | null): Laid {
  const xCol = columns.find((c) => c.name === spec.x)!;
  const yCol = columns.find((c) => c.name === spec.y)!;
  const named = seriesOf(asDrawn(spec, columns), nameOf);
  const whole = { x: xCol, y: yCol, rows };
  const by = splitColumn(spec, columns);
  const cut = by ? splitRows(spec, by, xCol, yCol, rows) : null;
  const drawn: Drawn[] = cut?.parts.length ? cut.parts.map((p) => ({ ...p, longer: false })) : [{ series: named[0], rows: whole, longer: false }];
  const split = by && cut?.parts.length ? { by: by.name, n: drawn.length, whole, left: cut.left } : undefined;
  const states = (answer ? spec.layers ?? [] : []).map((l, i): { text: string; tone: "muted" | "err" } => {
    const a = answer!(l);
    if (nameOf(l.query) === undefined || (a && "gone" in a)) return { text: "the saved query it read is gone from this workspace", tone: "err" };
    if (!a || "busy" in a) return { text: "running…", tone: "muted" };
    if ("unrun" in a) return { text: a.unrun, tone: "err" };
    if ("error" in a) return { text: `failed: ${a.error}`, tone: "err" };
    const why = layerRefusal(l, xCol, a.columns);
    if (why) return { text: `not drawn: ${why}`, tone: "err" };
    drawn.push({ series: named[i + 1], rows: { x: a.columns.find((c) => c.name === l.x)!, y: a.columns.find((c) => c.name === l.y)!, rows: a.rows }, longer: a.longer });
    return { text: "drawn", tone: "muted" };
  });
  return { drawn, split, states };
}

/** A saved chart drawn as it was saved, with nothing to change it by: in a note. A chart this
 *  answer hasn't the columns for is not drawn wrong: the first that fits is, and it says so. */
export function SavedChart({ chart, ask, columns, rows, note, nameOf, answer }: {
  chart?: ChartSpec; ask: ChartAsk; columns: Column[]; rows: Row[]; note?: string;
  nameOf: (id: string) => string | undefined; answer: (l: Layer) => LayerAnswer | undefined;
}) {
  const kept = chart && chartFits(chart, columns) ? chart : null;
  const other = kept ? null : chartAsked(columns, ask);
  const spec = kept ?? other?.spec;
  if (!spec) return <div style={caption}>There is nothing in this answer to draw: a chart needs a column of numbers. Its rows are there as a table.</div>;
  const laid = laidOver(spec, columns, rows, nameOf, layered(spec.kind) ? answer : null);
  return (
    <>
      {!kept && (chart || !other?.asked) && <div style={caption}>The chart asked for can't be drawn from this answer's columns, so this is one that can.</div>}
      <Plot spec={spec} columns={columns} rows={rows} note={note} laid={laid} />
      {laid.states.map((s, i) => (s.text === "drawn" ? null
        : <div key={i} style={{ ...caption, ...(s.tone === "err" ? { color: "var(--err-fg)" } : {}) }}>{nameOf(spec.layers![i].query) ?? "a layer"}: {s.text}</div>))}
    </>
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
  const own = <Plot spec={spec} columns={columns} rows={rows} note={note} laid={laidOver(spec, columns, rows, nameOf, null)} />;
  if (!all.length) return own;
  const count = `${all.length} layer${all.length === 1 ? "" : "s"}`;
  if (!layers) return <>{own}<div style={caption}>This chart's {count} {all.length === 1 ? "is" : "are"} drawn when its query runs in a tab, not over a kept result: this is its own answer only.</div></>;
  if (spec.kind === "histogram" || spec.kind === "donut") return <>{own}<div style={caption}>This chart's {count} {all.length === 1 ? "is" : "are"} not drawn on a {spec.kind}: change its kind to draw {all.length === 1 ? "it" : "them"}.</div></>;

  const slots = layerSlots(asDrawn(spec, columns));
  const laid = laidOver(spec, columns, rows, nameOf, (l) => answerOf(layers.answers, l.query));
  const remove = (i: number) => set({ layers: removeLayer(asDrawn(spec, columns), i) });
  const recolour = (i: number, color: Slot) => set({ layers: all.map((l, j) => (j === i ? { ...l, color } : l)) });
  return (
    <>
      <Plot spec={spec} columns={columns} rows={rows} note={note} laid={laid} />
      <div role="list" aria-label="layers" style={{ display: "flex", flexDirection: "column", gap: 4, marginTop: 10 }}>
        {all.map((l, i) => (
          <div key={i} role="listitem" style={{ display: "flex", gap: 8, alignItems: "center", flexWrap: "wrap", fontSize: "var(--text-12)" }}>
            {swatch(slotColor(slots[i]))}
            <span style={{ color: "var(--fg)" }}>{l.label ?? nameOf(l.query) ?? "a saved query"}</span>
            <code style={{ color: "var(--muted)" }}>{l.x} → {l.y}</code>
            <span style={{ color: laid.states[i].tone === "err" ? "var(--err-fg)" : "var(--muted)" }}>{laid.states[i].text}</span>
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
  else if ("unrun" in a) body = say(a.unrun);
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

