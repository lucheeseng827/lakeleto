// chartmath — the chart view's arithmetic, apart from React: how a column's values lie along an
// axis, where its ticks go and how they read, how values are binned, which chart a result gets
// first, and how a chart's settings change and are read back. chart.tsx draws with it; the API
// client's sample mode bins with it; test/chartmath.test.ts runs it under Node, as plain
// TypeScript with no build step, which is why it imports nothing but types.
import type { Bin, Column } from "./api";

export type ChartKind = "bar" | "line" | "scatter" | "histogram";
/** A colour of the chart palette: slot 1 to 8, `--series-1` to `--series-8` in styles.css, each
 *  defined for the light and the dark theme so a chart reads in both. Slot 1 is the accent. Only
 *  a slot is kept, never a colour the user typed: what is kept goes into the SVG. */
export type Slot = "s1" | "s2" | "s3" | "s4" | "s5" | "s6" | "s7" | "s8";
/** The palette in order, with the name each slot is picked by. The order is the one that keeps
 *  neighbouring colours apart for the common colour-vision deficiencies, in both themes. */
export const SLOTS: readonly { slot: Slot; name: string }[] = [
  { slot: "s1", name: "Blue" }, { slot: "s2", name: "Orange" }, { slot: "s3", name: "Aqua" }, { slot: "s4", name: "Yellow" },
  { slot: "s5", name: "Pink" }, { slot: "s6", name: "Green" }, { slot: "s7", name: "Violet" }, { slot: "s8", name: "Red" },
];
/** A chart's settings, kept with its tab and its saved query: its kind, the columns it draws, and
 *  the colour and legend name of its series. With no colour it is drawn in the accent, as every
 *  chart was before there was a palette. */
export interface ChartSpec { kind: ChartKind; x: string; y?: string; color?: Slot; label?: string; }
/** The longest legend name kept. */
export const LABEL_MAX = 80;
/** One set of marks on a chart, in one colour, named in the legend. A chart draws a list of them
 *  (ADR-0004); today the list is the chart's own answer, one series. */
export interface Series { kind: ChartKind; x: string; y?: string; color: string; label: string; }
/** The CSS colour a slot draws in; no slot draws in the accent. */
export const slotColor = (slot?: Slot) => (slot ? `var(--series-${slot.slice(1)})` : "var(--accent)");
/** The series `spec` draws. */
export function seriesOf(spec: ChartSpec): Series[] {
  return [{ kind: spec.kind, x: spec.x, ...(spec.y !== undefined ? { y: spec.y } : {}), color: slotColor(spec.color), label: spec.label ?? spec.y ?? spec.x }];
}
/** What the legend shows: a swatch and a name for each series when there is more than one. One
 *  series is named by its axes, so it has no legend. */
export function legendOf(series: Series[]): { color: string; label: string }[] {
  return series.length > 1 ? series.map(({ color, label }) => ({ color, label })) : [];
}
/** Whether a result shows as its table or its chart. */
export type ResultMode = "table" | "chart";
/** What a saved query keeps of how its result shows (`SavedQuery.viz`, opaque to the server). */
export interface SavedViz { view: ResultMode; chart?: ChartSpec; }

/** How a column's values lie along an axis. */
export type Scale = "number" | "time" | "date" | "clock" | "category";
const NUMERIC = /^(U?Int(8|16|32|64)|Float(16|32|64)|Decimal(128|256)?)\b/;
export function scaleOf(dataType: string): Scale {
  if (NUMERIC.test(dataType)) return "number";
  if (/^Date(32|64)\b/.test(dataType)) return "date";
  if (/^Timestamp\b/.test(dataType)) return "time";
  if (/^Time(32|64)\b/.test(dataType)) return "clock";
  return "category";
}
export const continuous = (s: Scale) => s !== "category";

/** A cell as a position on its axis: a number as itself, a date or timestamp as milliseconds since
 *  the epoch (one printed without a zone read as UTC, as Lakeleto prints it), a time of day as
 *  milliseconds since midnight. `null` for a cell with no value there. */
export function valueOf(v: unknown, s: Scale): number | null {
  if (v === null || v === undefined) return null;
  if (s === "number") {
    const n = typeof v === "number" ? v : typeof v === "string" && v.trim() !== "" ? Number(v) : NaN;
    return Number.isFinite(n) ? n : null;
  }
  if (typeof v !== "string") return null;
  const t = v.trim();
  if (s === "clock") {
    const m = /^(\d{1,2}):(\d{2})(?::(\d{2}(?:\.\d+)?))?/.exec(t);
    return m ? ((+m[1] * 60 + +m[2]) * 60 + (m[3] ? parseFloat(m[3]) : 0)) * 1000 : null;
  }
  if (s === "date" || s === "time") {
    // A date and a time apart by a space (`2026-07-13 09:12:04`) is the ISO form with a `T`; and a
    // timestamp printed without a zone is UTC, as Lakeleto prints one. `Date.parse` reads either
    // form without a zone as the browser's local time, which would move every point by its offset.
    let iso = t.replace(/^(\d{4}-\d{2}-\d{2}) (?=\d)/, "$1T");
    if (/T\d/.test(iso) && !/(Z|[+-]\d{2}(:?\d{2})?)$/i.test(iso)) iso += "Z";
    const ms = Date.parse(iso);
    return Number.isFinite(ms) ? ms : null;
  }
  return null;
}

const pad = (n: number) => String(n).padStart(2, "0");
export const SEC = 1000, MIN = 60 * SEC, HOUR = 60 * MIN, DAY = 24 * HOUR;
/** A position on a time axis as it reads at a tick `step` apart. */
function timeLabel(ms: number, s: Scale, step: number): string {
  const d = new Date(ms);
  if (s === "clock") return `${pad(d.getUTCHours())}:${pad(d.getUTCMinutes())}${step < MIN ? ":" + pad(d.getUTCSeconds()) : ""}`;
  const day = `${d.getUTCFullYear()}-${pad(d.getUTCMonth() + 1)}-${pad(d.getUTCDate())}`;
  if (s === "date" || step >= DAY) return day;
  return `${day} ${pad(d.getUTCHours())}:${pad(d.getUTCMinutes())}${step < MIN ? ":" + pad(d.getUTCSeconds()) : ""}`;
}
/** A number as an axis reads it at a tick `step` apart: to the step's decimal places, and large
 *  whole numbers compactly (1.2M). */
export function numberLabel(n: number, step: number): string {
  const places = Math.max(0, -Math.floor(Math.log10(step)));
  if (places === 0 && Math.abs(n) >= 1e6) return new Intl.NumberFormat(undefined, { notation: "compact", maximumFractionDigits: 1 }).format(n);
  return n.toLocaleString(undefined, { maximumFractionDigits: places });
}
export const labelOf = (s: Scale) => (n: number, step: number) => (s === "number" ? numberLabel(n, step) : timeLabel(n, s, step));

/** About `count` round steps (1, 2 or 5 times a power of ten) across `lo..hi`. */
export function niceStep(span: number, count: number): number {
  const raw = span / count;
  if (!(raw > 0) || !Number.isFinite(raw)) return 1;
  const p = 10 ** Math.floor(Math.log10(raw));
  return [1, 2, 5, 10].map((m) => m * p).find((w) => w >= raw) ?? raw;
}
/** Ticks a `step` apart across `lo..hi`, from `origin` (a week's ticks fall on Mondays). */
export function across(lo: number, hi: number, step: number, origin = 0): number[] {
  const at: number[] = [];
  for (let t = Math.ceil((lo - origin) / step) * step + origin; t <= hi + step * 1e-9 && at.length < 50; t += step) at.push(+t.toPrecision(12));
  return at;
}
/** Steps under a month, for times; a month or more goes by the calendar. */
const TIME_STEPS = [SEC, 5 * SEC, 15 * SEC, 30 * SEC, MIN, 5 * MIN, 15 * MIN, 30 * MIN, HOUR, 3 * HOUR, 6 * HOUR, 12 * HOUR,
  DAY, 2 * DAY, 7 * DAY, 14 * DAY];
const MONDAY = 4 * DAY; // 1970-01-05, the first Monday after the epoch
/** The smallest round number of years (1, 2 or 5 times a power of ten) that crosses `years` in
 *  at most `most` steps. */
function yearStep(years: number, most: number): number {
  for (let p = 1; p < 1e6; p *= 10) for (const m of [1, 2, 5]) if (years / (m * p) <= most) return m * p;
  return 1e6;
}
export interface Ticks { at: number[]; label: (t: number) => string; }
/** About `count` ticks across `lo..hi` on scale `s`, and how each reads: numbers at round steps,
 *  times at round steps up to two weeks, then on the first of every 1, 2, 3 or 6 months, or of a
 *  round number of years. Up to `count + 2` ticks, so a span just past a step isn't left with two. */
export function ticks(lo: number, hi: number, s: Scale, count = 5): Ticks {
  if (s === "number") {
    const step = niceStep(hi - lo, count);
    return { at: across(lo, hi, step), label: (t) => numberLabel(t, step) };
  }
  const most = count + 2;
  const step = TIME_STEPS.find((t) => (hi - lo) / t <= most && (s !== "date" || t >= DAY));
  if (step || s === "clock") {
    const st = step ?? niceStep(hi - lo, count);
    return { at: across(lo, hi, st, st % (7 * DAY) === 0 ? MONDAY : 0), label: (t) => timeLabel(t, s, st) };
  }
  // By the calendar: months counted from year 0, so a quarter starts in January, April, July or October.
  const a = new Date(lo), b = new Date(hi);
  const first = a.getUTCFullYear() * 12 + a.getUTCMonth(), last = b.getUTCFullYear() * 12 + b.getUTCMonth();
  const months = [1, 2, 3, 6].find((m) => (last - first) / m <= most) ?? 12 * yearStep((last - first) / 12, most);
  const at: number[] = [];
  for (let m = Math.ceil(first / months) * months; m <= last && at.length < 50; m += months) {
    const t = Date.UTC(Math.floor(m / 12), m % 12, 1);
    if (t >= lo && t <= hi) at.push(t);
  }
  const label = (t: number) => { const d = new Date(t); return months % 12 === 0 ? String(d.getUTCFullYear()) : `${d.getUTCFullYear()}-${pad(d.getUTCMonth() + 1)}`; };
  return { at, label };
}

/** Whether `spec` can be drawn from `columns`: its columns are there, and of kinds it can draw. */
export function chartFits(spec: ChartSpec, columns: Column[]): boolean {
  const x = columns.find((c) => c.name === spec.x);
  if (!x) return false;
  if (spec.kind === "histogram") return continuous(scaleOf(x.data_type));
  const y = columns.find((c) => c.name === spec.y);
  return !!y && scaleOf(y.data_type) === "number";
}

/** A first chart for `columns`: the first column that isn't a number along x (or the first column),
 *  and the first number beside it up y — a line over time, bars over categories, points over a
 *  number; a histogram when the result has one number only. `null` when nothing can be drawn. */
export function defaultChart(columns: Column[]): ChartSpec | null {
  if (!columns.length) return null;
  const x = columns.find((c) => scaleOf(c.data_type) !== "number") ?? columns[0];
  const y = columns.find((c) => c.name !== x.name && scaleOf(c.data_type) === "number");
  const sx = scaleOf(x.data_type);
  if (!y) return sx === "number" || continuous(sx) ? { kind: "histogram", x: x.name } : null;
  return { kind: sx === "category" ? "bar" : sx === "number" ? "scatter" : "line", x: x.name, y: y.name };
}

/** `values` binned as the server bins a numeric column: about √n bins of a round width (1, 2 or 5
 *  times a power of ten) from a multiple of it, at most 20, the last ending at the maximum.
 *  `print` writes an edge; by default to the width's decimal places. Sample mode's Profile and
 *  the chart view's histogram both draw from this. */
export function roundBins(values: number[], print?: (edge: number, width: number) => string): Bin[] {
  let lo = Infinity, hi = -Infinity;
  for (const v of values) { if (v < lo) lo = v; if (v > hi) hi = v; }
  if (!values.length) return [];
  const label = print ?? ((e: number, w: number) => e.toFixed(Math.max(0, -Math.floor(Math.log10(w)))));
  if (lo === hi) return [{ lo: print ? print(lo, 1) : String(lo), hi: print ? print(hi, 1) : String(hi), count: values.length }];
  const want = Math.min(20, Math.max(1, Math.ceil(Math.sqrt(values.length))));
  const raw = (hi - lo) / want, power = 10 ** Math.floor(Math.log10(raw));
  // The smallest round width that fits, and the next one past 20 bins.
  const fit = (w: number) => { const st = (hi - Math.floor(lo / w) * w) / w; return Math.max(1, Math.floor(st) + 1 - (Number.isInteger(st) && st > 0 ? 1 : 0)); };
  const width = [1, 2, 5, 10, 20, 50].map((m) => m * power).find((w) => w >= raw && fit(w) <= 20) ?? raw;
  const start = Math.floor(lo / width) * width;
  const bins = fit(width);
  const edge = (i: number) => (i === bins ? (print ? print(hi, width) : String(hi)) : label(start + i * width, width));
  const counts = new Array<number>(bins).fill(0);
  values.forEach((v) => { counts[Math.min(bins - 1, Math.max(0, Math.floor((v - start) / width)))] += 1; });
  return counts.map((count, i) => ({ lo: edge(i), hi: edge(i + 1), count }));
}

/** `values` (times, as milliseconds) in about √n even bins, at most 20, edges printed by `print`. */
export function evenBins(values: number[], print: (edge: number, step: number) => string): Bin[] {
  if (!values.length) return [];
  let lo = Infinity, hi = -Infinity;
  for (const v of values) { if (v < lo) lo = v; if (v > hi) hi = v; }
  if (lo === hi) return [{ lo: print(lo, DAY), hi: print(hi, DAY), count: values.length }];
  const bins = Math.min(20, Math.max(1, Math.ceil(Math.sqrt(values.length))));
  const step = (hi - lo) / bins;
  const counts = new Array<number>(bins).fill(0);
  values.forEach((v) => { counts[Math.min(bins - 1, Math.floor((v - lo) / step))] += 1; });
  return counts.map((count, i) => ({ lo: print(lo + i * step, step), hi: print(i === bins - 1 ? hi : lo + (i + 1) * step, step), count }));
}

const KIND_NAMES: readonly ChartKind[] = ["bar", "line", "scatter", "histogram"];

/** A chart's settings read back from storage — a tab's view or a saved query's `viz`, which the
 *  server keeps without reading and which an older or newer app may have written — or `undefined`
 *  when they are not settings this app can draw. A colour that isn't a palette slot, and a legend
 *  name that isn't text, are dropped and the rest is kept: the chart draws in the accent, named by
 *  its axes. Slot 1 is the accent, so it is kept as no colour. */
export function asChart(c: unknown): ChartSpec | undefined {
  if (!c || typeof c !== "object") return undefined;
  const o = c as Record<string, unknown>;
  if (!KIND_NAMES.includes(o.kind as ChartKind) || typeof o.x !== "string") return undefined;
  if (o.y !== undefined && typeof o.y !== "string") return undefined;
  const color = SLOTS.find((s) => s.slot === o.color && s.slot !== "s1")?.slot;
  const label = typeof o.label === "string" ? o.label.trim().slice(0, LABEL_MAX) : "";
  return {
    kind: o.kind as ChartKind, x: o.x, ...(typeof o.y === "string" ? { y: o.y } : {}),
    ...(color ? { color } : {}), ...(label ? { label } : {}),
  };
}

/** The kinds `columns` can draw: a histogram needs a number, date or time; the others a number up y. */
export function kindsFor(columns: Column[]): ChartKind[] {
  const spans = columns.some((c) => continuous(scaleOf(c.data_type)));
  const numbers = columns.some((c) => scaleOf(c.data_type) === "number");
  return KIND_NAMES.filter((k) => (k === "histogram" ? spans : numbers));
}

/** `spec` changed by `p` (a kind, an x, a y or a colour picked above the chart), made to fit
 *  `columns`. A histogram draws one column, a number, date or time: x if it is one, else the number
 *  that was up y. Leaving a histogram goes back to the result's first chart's columns (`fallback`).
 *  The others draw a number up y against x: x is kept, and y is the first other number if it isn't
 *  one. The colour and the legend name stay through any change; slot 1, the accent, is no colour. */
export function nextChart(spec: ChartSpec, p: Partial<ChartSpec>, columns: Column[], fallback: ChartSpec | null): ChartSpec {
  const numbers = columns.filter((c) => scaleOf(c.data_type) === "number");
  const spans = columns.filter((c) => continuous(scaleOf(c.data_type)));
  const next: ChartSpec = { ...spec, ...p };
  if (!next.color || next.color === "s1") delete next.color;
  if (next.kind === "histogram") {
    if (!spans.some((c) => c.name === next.x)) next.x = (spans.find((c) => c.name === spec.y) ?? spans[0] ?? { name: next.x }).name;
    delete next.y;
  } else if (spec.kind === "histogram" && !p.x && fallback?.y) {
    next.x = fallback.x; next.y = fallback.y;
  } else if (!numbers.some((c) => c.name === next.y)) {
    next.y = (numbers.find((c) => c.name !== next.x) ?? numbers[0])?.name;
  }
  return next;
}
