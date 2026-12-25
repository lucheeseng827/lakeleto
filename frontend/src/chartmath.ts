// chartmath — the chart view's arithmetic, apart from React: how a column's values lie along an
// axis, where its ticks go and how they read, how values are binned, which chart a result gets
// first, and how a chart's settings change and are read back. chart.tsx draws with it; the API
// client's sample mode bins with it; test/chartmath.test.ts runs it under Node, as plain
// TypeScript with no build step, which is why it imports nothing but types.
import type { Bin, Column, Row } from "./api";

export type ChartKind = "bar" | "line" | "area" | "scatter" | "donut" | "histogram";
/** How a chart's marks are drawn, when not plain: a fill fading to its baseline, a fill of
 *  diagonal lines or of dots, a dashed stroke, or a soft glow of the mark's own colour. A look
 *  changes no value and no axis; each kind has the ones that suit its marks ([`looksFor`]). */
export type Look = "gradient" | "hatched" | "dotted" | "dashed" | "glow";
/** How a line or an area joins its points, when not straight: a smooth curve that stays within
 *  the values it joins, or steps that hold each value across its place. */
export type Curve = "smooth" | "step";
const LOOKS: Record<ChartKind, readonly Look[]> = {
  bar: ["gradient", "hatched", "glow"], line: ["dashed", "glow"], area: ["gradient", "hatched", "dotted"],
  scatter: ["glow"], donut: ["glow"], histogram: [],
};
/** The looks `kind` can be drawn in, besides plain. */
export const looksFor = (kind: ChartKind): readonly Look[] => LOOKS[kind];
/** The curves `kind` can join its points by, besides straight. */
export const curvesFor = (kind: ChartKind): readonly Curve[] => (kind === "line" || kind === "area" ? ["smooth", "step"] : []);
/** Whether `kind`'s marks stand on zero, so its y axis includes it: a bar's length and an area's
 *  height are read from the baseline, and one cut off above zero overstates every difference. */
export const zeroBased = (kind: ChartKind) => kind === "bar" || kind === "area";
/** Whether `kind` draws saved queries laid over it: a chart along one x and up one y does. A
 *  histogram counts one column, and a donut's slices are shares of one answer. */
export const layered = (kind: ChartKind) => kind !== "histogram" && kind !== "donut";
/** Whether several series of `kind` can stand on each other: bars, and lines drawn filled. */
export const stackable = (kind: ChartKind) => kind === "bar" || kind === "area";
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
/** A saved query laid over a chart (ADR-0004, step 2): the query by its id, which survives a
 *  rename; the columns of its answer drawn along x and up y; and its series' colour and legend
 *  name. Only its SQL is read, never its own chart, so a layer has no layers. */
export interface Layer { query: string; x: string; y: string; color?: Slot; label?: string; }
/** A chart's settings, kept with its tab and its saved query: its kind, the columns it draws, the
 *  colour and legend name of its series, and the saved queries laid over it. With no colour it is
 *  drawn in the accent, as every chart was before there was a palette. `series` names a column that
 *  splits the answer into a series for each of its values ([`splitRows`]); `stack` stands the
 *  series of bars and areas on each other. Either is kept, and not drawn, on a kind that has none. */
export interface ChartSpec { kind: ChartKind; x: string; y?: string; series?: string; stack?: boolean; color?: Slot; label?: string; layers?: Layer[]; look?: Look; curve?: Curve; }
/** The longest legend name kept. */
export const LABEL_MAX = 80;
/** The most saved queries one chart lays over its own answer: four, five series in all, which the
 *  palette and the plot hold (ADR-0004 open question 1, taken as proposed). */
export const LAYERS_MAX = 4;
/** The rows of a layer's answer a chart draws: as many as the tab's preview. */
export const LAYER_ROWS = 200;
/** A layer's last answer, kept with its tab (never saved): its first [`LAYER_ROWS`] rows and whether
 *  it had more; why it failed; that the saved query it reads is gone; that it is running; or, in a
 *  note, that there is no answer to what it asks now, and why. */
export type LayerAnswer =
  | { columns: Column[]; rows: Row[]; longer: boolean }
  | { error: string }
  | { gone: true }
  | { unrun: string }
  | { busy: true };
/** The answer kept for the saved query `id`, or `undefined`. An own key only: an id comes from a
 *  workspace file and can be any text, `constructor` and `__proto__` among them. */
export function answerOf(answers: Record<string, LayerAnswer> | undefined, id: string): LayerAnswer | undefined {
  return answers && Object.prototype.hasOwnProperty.call(answers, id) ? answers[id] : undefined;
}
/** The chart's layers with `layer` added. Every layer's colour is kept as it is drawn now, the new
 *  one's being the next slot no series has, so a colour stays with its layer: removing or adding
 *  another never repaints it (colour follows the series, not its place). */
export function addLayer(spec: ChartSpec, layer: Layer): Layer[] {
  const layers = [...(spec.layers ?? []), layer];
  return pinned({ ...spec, layers });
}
/** The chart's layers without the `i`th, each other one keeping the colour it is drawn in now. */
export function removeLayer(spec: ChartSpec, i: number): Layer[] {
  return pinned(spec).filter((_, j) => j !== i);
}
const pinned = (spec: ChartSpec): Layer[] => {
  const slots = layerSlots(spec);
  return (spec.layers ?? []).map((l, i) => (l.color ? l : { ...l, color: slots[i] }));
};
/** The saved queries to run for a chart's layers: each one laid over it, once, that has no answer
 *  kept (a running one has) and is still in the workspace (`known`). After the tab's query runs,
 *  which clears the answers, that is every layer. */
export function layersToRun(layers: Layer[], answers: Record<string, LayerAnswer> | undefined, known: (id: string) => boolean): string[] {
  return [...new Set(layers.map((l) => l.query))].filter((id) => !answerOf(answers, id) && known(id));
}
/** One set of marks on a chart, in one colour, named in the legend. A chart draws a list of them
 *  (ADR-0004): its own answer, then each saved query laid over it. */
export interface Series { kind: ChartKind; x: string; y?: string; color: string; label: string; }
/** The CSS colour a slot draws in; no slot draws in the accent. */
export const slotColor = (slot?: Slot) => (slot ? `var(--series-${slot.slice(1)})` : "var(--accent)");
/** The slot each of `spec`'s layers draws in: its own colour if it has one, else the next slot that
 *  no series has, in palette order. The chart's own series has slot 1 (the accent) unless it has a
 *  colour. A layer the picker adds has its colour kept (`addLayer`); one with none, as an import
 *  may have, takes its slot by its place. Over a chart split by a column a layer takes the last
 *  free slot, not the first, so that adding one leaves the split's colours, from the front, alone. */
export function layerSlots(spec: ChartSpec): Slot[] {
  const layers = spec.layers ?? [];
  const taken = new Set<Slot>([...(spec.series ? [] : [spec.color ?? "s1" as Slot]), ...layers.flatMap((l) => (l.color ? [l.color] : []))]);
  const order = spec.series ? [...SLOTS].reverse() : SLOTS;
  return layers.map((l) => {
    if (l.color) return l.color;
    const free = order.find((s) => !taken.has(s.slot))?.slot ?? "s8";
    taken.add(free);
    return free;
  });
}
/** `spec` as an answer with `columns` draws it: with no split when the answer has not the column it
 *  splits by. The chart is then its own one series, and its colour is taken. */
export function asDrawn(spec: ChartSpec, columns: Column[]): ChartSpec {
  if (!spec.series || columns.some((c) => c.name === spec.series)) return spec;
  const { series: _, ...whole } = spec;
  return whole;
}
/** The series `spec` draws: its own, then one for each layer, in the chart's kind. A layer is named
 *  by its legend name, else by its saved query's name (`nameOf`), else by its y column. */
export function seriesOf(spec: ChartSpec, nameOf?: (query: string) => string | undefined): Series[] {
  const own: Series = { kind: spec.kind, x: spec.x, ...(spec.y !== undefined ? { y: spec.y } : {}), color: slotColor(spec.color), label: spec.label ?? spec.y ?? spec.x };
  if (!spec.layers?.length) return [own];
  const slots = layerSlots(spec);
  return [own, ...spec.layers.map((l, i) => ({
    kind: spec.kind, x: l.x, y: l.y, color: slotColor(slots[i]), label: l.label ?? nameOf?.(l.query) ?? l.y,
  }))];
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

/** The kind of axis a scale lies along, for laying one answer over another (ADR-0004 decision 4).
 *  A date and a timestamp lie along one axis, both being milliseconds since the epoch. */
export type AxisKind = "number" | "time" | "clock" | "text";
export const axisOf = (s: Scale): AxisKind => (s === "date" || s === "time" ? "time" : s === "category" ? "text" : s);
const AXIS_NAMES: Record<AxisKind, string> = { number: "a number", time: "a date or timestamp", clock: "a time of day", text: "text" };
/** What kind of axis `c` lies along, in words: `a date or timestamp`. */
export const axisNameOf = (c: Column) => AXIS_NAMES[axisOf(scaleOf(c.data_type))];
/** Why a layer's x column can't lie along the chart's x column, or `null` when it can. */
export function layerXRefusal(chartX: Column, layerX: Column): string | null {
  const a = axisOf(scaleOf(chartX.data_type)), b = axisOf(scaleOf(layerX.data_type));
  return a === b ? null : `${layerX.name} is ${AXIS_NAMES[b]}, and the chart's x (${chartX.name}) is ${AXIS_NAMES[a]}`;
}
/** Why `layer` can't be drawn over a chart whose x is `chartX`, from an answer of `columns` — a
 *  column gone, a y that isn't a number, an x along another kind of axis — or `null` when it can.
 *  Asked where the layer is picked, and again each time it is drawn, as its columns can change. */
export function layerRefusal(layer: Layer, chartX: Column, columns: Column[]): string | null {
  const x = columns.find((c) => c.name === layer.x);
  if (!x) return `its answer has no column ${layer.x}`;
  const y = columns.find((c) => c.name === layer.y);
  if (!y) return `its answer has no column ${layer.y}`;
  if (scaleOf(y.data_type) !== "number") return `${layer.y} is not a number`;
  return layerXRefusal(chartX, x);
}

/** A mark of a series: where it lies along x (its value, or its band's index) and up y, and how its
 *  x and y read in its hover text. In a stack, `base` is where it stands, `y` where it ends and
 *  `total` the sum of the stack; a `filler` is a point an area passes through where its series has
 *  no row, adding nothing, and is no row drawn. */
export interface Mark { x: number; y: number; label: string; ylabel: string; base?: number; total?: number; filler?: boolean; }
/** One series' marks, how many rows they draw (`drawn`), and the rows it left out: with no value
 *  along x or y (`empty`), and, in a band or a stack but not as a point, with an x value an earlier row of the series
 *  already drew (`repeats`). */
export interface Plotted { marks: Mark[]; drawn: number; empty: number; repeats: number; }
/** A series' answer as a chart reads it: the columns along x and up y, and the rows. `sumBy` is set
 *  on a series that stands for several, the smallest of a split: in a stack their numbers at one x
 *  are added, each value of the `sumBy` column being a series of its own as far as repeats go. */
export interface SeriesRows { x: Column; y: Column; rows: Row[]; sumBy?: string; }

/** The column that splits the chart's own answer into series, when it has one to draw by: `spec`
 *  names it, the answer has it, and the chart's kind draws more than one series. */
export function splitColumn(spec: ChartSpec, columns: Column[]): Column | undefined {
  return spec.series && layered(spec.kind) ? columns.find((c) => c.name === spec.series) : undefined;
}
/** A chart's own answer split by a column: a series for each value, and what was left out. */
export interface Split { parts: { series: Series; rows: SeriesRows }[]; left: { values: number; rows: number } | null; }
/** `rows` split into a series for each value of `by` (ADR-0004, open question 2). The values are in
 *  their own order, not the rows', and take the palette's colours in it, so an answer whose rows
 *  come in another order next time is coloured the same; rows with no value are a series, last.
 *  With more values than there are colours no layer has, the largest (by the sum of their sizes up
 *  y) keep a colour, one fewer than there are, and the others are one grey series: of all their
 *  points in a scatter, and of their sums in a stack. Bars, lines and areas that don't stack have no
 *  mark to stand for several series, since the chart adds nothing up there, so those are left out. */
export function splitRows(spec: ChartSpec, by: Column, x: Column, y: Column, rows: Row[]): Split {
  const groups = new Map<string | null, { rows: Row[]; size: number }>();
  for (const r of rows) {
    const raw = r[by.name], key = raw === null || raw === undefined ? null : String(raw);
    let g = groups.get(key);
    if (!g) groups.set(key, g = { rows: [], size: 0 });
    g.rows.push(r);
    g.size += Math.abs(valueOf(r[y.name], "number") ?? 0);
  }
  const numeric = scaleOf(by.data_type) === "number";
  const keys = [...groups.keys()].sort((a, b) => {
    if (a === null || b === null) return a === b ? 0 : a === null ? 1 : -1;
    return (numeric ? Number(a) - Number(b) : 0) || (a < b ? -1 : a > b ? 1 : 0);
  });
  const taken = new Set(layerSlots(spec));
  const free = SLOTS.filter((s) => !taken.has(s.slot));
  let kept = keys;
  if (keys.length > free.length) {
    const largest = keys.map((k, i) => ({ i, size: groups.get(k)!.size })).sort((a, b) => b.size - a.size || a.i - b.i);
    const keep = new Set(largest.slice(0, free.length - 1).map((l) => l.i));
    kept = keys.filter((_, i) => keep.has(i));
  }
  const named = (label: string, color: string): Series => ({ kind: spec.kind, x: x.name, y: y.name, color, label });
  const parts: Split["parts"] = kept.map((k, i) => ({
    series: named(k === null ? `no ${by.name}` : k.trim() ? k.slice(0, LABEL_MAX) : "(empty)", slotColor(free[i].slot)),
    rows: { x, y, rows: groups.get(k)!.rows },
  }));
  if (kept.length === keys.length) return { parts, left: null };
  const keep = new Set(kept), values = keys.length - kept.length;
  const others = rows.filter((r) => { const raw = r[by.name]; return !keep.has(raw === null || raw === undefined ? null : String(raw)); });
  const stacks = !!spec.stack && stackable(spec.kind);
  if (spec.kind !== "scatter" && !stacks) return { parts, left: { values, rows: others.length } };
  parts.push({ series: named(`${values} others`, "var(--muted)"), rows: { x, y, rows: others, ...(stacks ? { sumBy: by.name } : {}) } });
  return { parts, left: null };
}

/** The marks of several series on one chart of `kind` (ADR-0004 decision 4), the first being the
 *  chart's own answer. Along a continuous x (a line or points over a number or a time) each mark is
 *  at its value, and the axis spans every series'. Otherwise x is banded, a band to each distinct x
 *  value: the first series' values in their order, then each later series' new values in its
 *  order, sorted when the axis is a number or a time. A series draws the first of its rows for a
 *  band and counts the rest as left out: the chart does not add them up. (A chart of one series
 *  keeps one band to each row; this is for more than one.)
 *
 *  Several series that are one answer split come with it as `whole`, for the bands to be in its
 *  rows' order and not one series after another. With `stack`, the series stand on each other in
 *  their order, lined up by x value, those above zero up from it and those below down; `gaps` is how
 *  many x values some series has no row at, where it adds nothing. */
export function plotSeries(kind: ChartKind, all: SeriesRows[], opts: { stack?: boolean; whole?: SeriesRows } = {}): { banded: boolean; bands: string[]; series: Plotted[]; gaps: number } {
  const scale = scaleOf(all[0].x.data_type);
  const banded = kind === "bar" || !continuous(scale);
  const label = (raw: unknown) => (raw === null || raw === undefined ? "·" : String(raw));
  const stack = !!opts.stack && stackable(kind);
  const readOne = ({ x, y, rows, sumBy }: SeriesRows) => {
    const sx = scaleOf(x.data_type);
    const kept: { key: number | string; raw: unknown; y: number; ylabel: string; of: string }[] = [];
    let empty = 0;
    for (const r of rows) {
      const yv = valueOf(r[y.name], "number");
      const raw = r[x.name];
      const key = continuous(sx) ? valueOf(raw, sx) : raw === null || raw === undefined ? null : String(raw);
      if (yv === null || key === null) { empty += 1; continue; }
      kept.push({ key, raw, y: yv, ylabel: String(r[y.name]), of: sumBy === undefined ? "" : JSON.stringify(r[sumBy] ?? null) });
    }
    return { kept, empty };
  };
  const read = all.map(readOne);
  const byX = (a: Mark, b: Mark) => a.x - b.x;
  if (!banded && !stack) {
    return {
      banded, bands: [], gaps: 0, series: read.map(({ kept, empty }) => {
        const marks = kept.map((k) => ({ x: k.key as number, y: k.y, label: label(k.raw), ylabel: k.ylabel }));
        if (kind === "line" || kind === "area") marks.sort(byX);
        return { marks, drawn: marks.length, empty, repeats: 0 };
      }),
    };
  }
  const bands: { key: number | string; label: string }[] = [];
  const index = new Map<number | string, number>();
  // A value along x that only rows left out of the split have gets no band: empty, it reads as zero.
  const has = new Set(read.flatMap(({ kept }) => kept.map((k) => k.key)));
  for (const { kept } of [...(opts.whole ? [readOne(opts.whole)] : []), ...read]) {
    for (const k of kept) if (has.has(k.key) && !index.has(k.key)) { index.set(k.key, bands.length); bands.push({ key: k.key, label: label(k.raw) }); }
  }
  if (continuous(scale)) {
    bands.sort((a, b) => (a.key as number) - (b.key as number));
    bands.forEach((b, i) => index.set(b.key, i));
  }
  const series = read.map(({ kept, empty }): Plotted => {
    // Points can share a band, so none is left out for being there second.
    if (kind === "scatter") return { marks: kept.map((k) => ({ x: index.get(k.key)!, y: k.y, label: label(k.raw), ylabel: k.ylabel })), drawn: kept.length, empty, repeats: 0 };
    const seen = new Set<string>();
    const byKey = new Map<number | string, Mark>();
    let repeats = 0;
    for (const k of kept) {
      // Of a series that stands for several, each one's first row at an x is drawn: they are added.
      const id = typeof k.key + k.key + "\n" + k.of;
      if (seen.has(id)) { repeats += 1; continue; }
      seen.add(id);
      const m = byKey.get(k.key);
      if (m) { m.y += k.y; m.ylabel = sumLabel(m.y); continue; }
      byKey.set(k.key, { x: banded ? index.get(k.key)! : k.key as number, y: k.y, label: label(k.raw), ylabel: k.ylabel });
    }
    const marks = [...byKey.values()];
    if (kind === "line" || kind === "area") marks.sort(byX);
    return { marks, drawn: seen.size, empty, repeats };
  });
  const xs = bands.map((b, i) => (banded ? i : b.key as number));
  const gaps = stack ? standUp(kind, series, xs, bands.map((b) => b.label)) : 0;
  return { banded, bands: banded ? bands.map((b) => b.label) : [], series, gaps };
}
/** A sum as hover text gives it, without the last places a sum of fractions rounds to. */
const sumLabel = (n: number) => String(+n.toPrecision(12));
/** Stands each series' marks on those of the series before it, at each of `xs`: a value above zero
 *  on the ones above, one below zero under the ones below, so neither hides the other. An area
 *  passes through every x, at no height where its series has no row. Returns how many of `xs` some
 *  series has no row at. */
function standUp(kind: ChartKind, series: Plotted[], xs: number[], labels: string[]): number {
  const up = new Map<number, number>(), down = new Map<number, number>(), total = new Map<number, number>();
  const at = series.map((s) => new Map(s.marks.map((m) => [m.x, m] as const)));
  for (const s of series) for (const m of s.marks) total.set(m.x, (total.get(m.x) ?? 0) + m.y);
  series.forEach((s, j) => {
    const under = s.marks.reduce((a, m) => a + m.y, 0) < 0;
    const here = kind === "area" ? xs.map((x, i): Mark => at[j].get(x) ?? { x, y: 0, label: labels[i], ylabel: "", filler: true }) : s.marks;
    s.marks = here.map((m) => {
      const side = m.y < 0 || (m.y === 0 && under) ? down : up;
      const base = side.get(m.x) ?? 0, y = base + m.y;
      side.set(m.x, y);
      return { ...m, base, y, total: total.get(m.x) ?? 0 };
    });
  });
  return xs.filter((x) => at.some((m) => !m.has(x))).length;
}
/** The sum a stacked mark is part of, as hover text gives it. */
export const stackTotal = (m: Mark) => sumLabel(m.total ?? m.y);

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

/** What a chart is asked to be by name, over whatever answer it gets: any of a kind and columns. */
export interface ChartAsk { kind?: ChartKind; x?: string; y?: string; series?: string; stack?: boolean }
/** The chart of `columns` that `ask` names, what it leaves out filled in to fit; and whether that
 *  could be drawn. When it can't, the first chart that fits is given with `asked: false`, for the
 *  reader to be told. `spec` is null when nothing can be drawn. */
export function chartAsked(columns: Column[], ask: ChartAsk): { spec: ChartSpec | null; asked: boolean } {
  // A column asked to split the chart is not also what it first draws along x, where another can be.
  const plain = (ask.series ? defaultChart(columns.filter((c) => c.name !== ask.series)) : null) ?? defaultChart(columns);
  const first: ChartSpec | null = plain && { ...plain, ...(ask.series ? { series: ask.series } : {}), ...(ask.stack ? { stack: true } : {}) };
  if (!first || (!ask.kind && ask.x === undefined && ask.y === undefined)) return { spec: first, asked: true };
  if (ask.x === undefined && ask.y === undefined) {
    const spec = nextChart(first, { kind: ask.kind }, columns, first);
    return chartFits(spec, columns) ? { spec, asked: true } : { spec: first, asked: false };
  }
  const x = ask.x ?? (first.x !== ask.y ? first.x : columns.find((c) => c.name !== ask.y)?.name) ?? first.x;
  // Nor is it what is drawn up y, where another number can be.
  const numbers = columns.filter((c) => c.name !== x && scaleOf(c.data_type) === "number");
  const y = ask.y ?? (numbers.find((c) => c.name !== ask.series) ?? numbers[0])?.name;
  const scale = scaleOf(columns.find((c) => c.name === x)?.data_type ?? "");
  const kind = ask.kind ?? (y === undefined ? "histogram" : scale === "category" ? "bar" : scale === "number" ? "scatter" : "line");
  const spec: ChartSpec = { kind, x, ...(y !== undefined && kind !== "histogram" ? { y } : {}), ...(first.series ? { series: first.series } : {}), ...(first.stack ? { stack: true } : {}) };
  return chartFits(spec, columns) ? { spec, asked: true } : { spec: first, asked: false };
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

const KIND_NAMES: readonly ChartKind[] = ["bar", "line", "area", "scatter", "donut", "histogram"];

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
  const layers = asLayers(o.layers);
  // A look or a curve is one of this kind's names or it is dropped: the name picks what is drawn,
  // and is never itself written into the SVG.
  const look = looksFor(o.kind as ChartKind).find((l) => l === o.look);
  const curve = curvesFor(o.kind as ChartKind).find((c) => c === o.curve);
  return {
    kind: o.kind as ChartKind, x: o.x, ...(typeof o.y === "string" ? { y: o.y } : {}),
    ...(typeof o.series === "string" && o.series ? { series: o.series } : {}), ...(o.stack === true ? { stack: true } : {}),
    ...(color ? { color } : {}), ...(label ? { label } : {}), ...(layers.length ? { layers } : {}),
    ...(look ? { look } : {}), ...(curve ? { curve } : {}),
  };
}

/** The longest saved query id a layer keeps: an id is looked up, never shown or sent. */
const QUERY_ID_MAX = 200;
/** A chart's layers read back from storage: each a saved query's id and an x and a y column, with a
 *  colour only if it is a palette slot and a legend name only if it is text; anything else is
 *  dropped. At most [`LAYERS_MAX`] are kept, the first ones: settings that a workspace import or
 *  another app wrote are read here, not only those this app's picker made. */
function asLayers(v: unknown): Layer[] {
  if (!Array.isArray(v)) return [];
  const out: Layer[] = [];
  for (const l of v) {
    if (out.length === LAYERS_MAX) break;
    if (!l || typeof l !== "object") continue;
    const o = l as Record<string, unknown>;
    if (typeof o.query !== "string" || !o.query || o.query.length > QUERY_ID_MAX) continue;
    if (typeof o.x !== "string" || typeof o.y !== "string") continue;
    const color = SLOTS.find((s) => s.slot === o.color)?.slot;
    const label = typeof o.label === "string" ? o.label.trim().slice(0, LABEL_MAX) : "";
    out.push({ query: o.query, x: o.x, y: o.y, ...(color ? { color } : {}), ...(label ? { label } : {}) });
  }
  return out;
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
  // Layers stay through a change of kind or column: a histogram doesn't draw them, and a layer whose x
  // no longer fits the chart's is refused under the chart with the reason, until it is removed.
  if (next.layers && !next.layers.length) delete next.layers;
  // The column that splits the chart and the stacking stay too, for a kind that draws them.
  if (!next.series) delete next.series;
  if (!next.stack) delete next.stack;
  // A look and a curve stay through a change of kind when the new kind has them; plain and
  // straight are stored as nothing.
  if (!next.look || !looksFor(next.kind).includes(next.look)) delete next.look;
  if (!next.curve || !curvesFor(next.kind).includes(next.curve)) delete next.curve;
  if (next.kind === "histogram") {
    if (!spans.some((c) => c.name === next.x)) next.x = (spans.find((c) => c.name === spec.y) ?? spans[0] ?? { name: next.x }).name;
    delete next.y;
  } else if (spec.kind === "histogram" && !p.x && fallback?.y) {
    // What is filled in is not the column that splits the chart, where another can be.
    const beside = next.series ? defaultChart(columns.filter((c) => c.name !== next.series)) : null;
    const back = beside?.y ? beside : fallback;
    next.x = back.x; next.y = back.y;
  } else if (!numbers.some((c) => c.name === next.y)) {
    const free = numbers.filter((c) => c.name !== next.x);
    next.y = (free.find((c) => c.name !== next.series) ?? free[0] ?? numbers[0])?.name;
  }
  // Split by its own number, each series would be the marks of one height.
  if (next.series !== undefined && next.series === next.y) delete next.series;
  return next;
}

/** A point of a line, in the plot's own units. */
export interface XY { x: number; y: number; }
const at = (p: XY) => `${p.x.toFixed(1)},${p.y.toFixed(1)}`;
/** The SVG path through `points`, in their order: straight from each to the next; in steps that
 *  turn halfway between two points, so each value is level around its own x; or a smooth curve
 *  through every point. The smooth curve is a monotone cubic (Fritsch and Carlson's): between two
 *  points it never goes above the higher or below the lower, so it shows no peak or dip the data
 *  does not have. Two points at one x are joined straight. */
export function pathOf(points: XY[], curve?: Curve): string {
  if (!points.length) return "";
  const out = [`M${at(points[0])}`];
  if (curve === "step") {
    for (let i = 1; i < points.length; i++) {
      out.push(`H${((points[i - 1].x + points[i].x) / 2).toFixed(1)}`, `V${points[i].y.toFixed(1)}`);
    }
    if (points.length > 1) out.push(`H${points[points.length - 1].x.toFixed(1)}`);
    return out.join(" ");
  }
  if (curve !== "smooth" || points.length < 3) {
    for (let i = 1; i < points.length; i++) out.push(`L${at(points[i])}`);
    return out.join(" ");
  }
  const n = points.length;
  const dx: number[] = [], slope: number[] = [];
  for (let i = 0; i < n - 1; i++) {
    dx.push(points[i + 1].x - points[i].x);
    slope.push(dx[i] > 0 ? (points[i + 1].y - points[i].y) / dx[i] : 0);
  }
  // A tangent at each point: the mean of the slopes either side, flat at a peak or a dip, then
  // held to three times the smaller of them, which keeps each piece between its two ends.
  const m: number[] = [slope[0]];
  for (let i = 1; i < n - 1; i++) m.push(slope[i - 1] * slope[i] <= 0 ? 0 : (slope[i - 1] + slope[i]) / 2);
  m.push(slope[n - 2]);
  for (let i = 0; i < n - 1; i++) {
    if (slope[i] === 0) { m[i] = 0; m[i + 1] = 0; continue; }
    const a = m[i] / slope[i], b = m[i + 1] / slope[i];
    if (a < 0) m[i] = 0;
    if (b < 0) m[i + 1] = 0;
    const reach = Math.hypot(Math.max(0, a), Math.max(0, b));
    if (reach > 3) { m[i] = (3 * Math.max(0, a) / reach) * slope[i]; m[i + 1] = (3 * Math.max(0, b) / reach) * slope[i]; }
  }
  for (let i = 0; i < n - 1; i++) {
    const p = points[i], q = points[i + 1];
    if (dx[i] <= 0) { out.push(`L${at(q)}`); continue; }
    const third = dx[i] / 3;
    out.push(`C${at({ x: p.x + third, y: p.y + m[i] * third })} ${at({ x: q.x - third, y: q.y - m[i + 1] * third })} ${at(q)}`);
  }
  return out.join(" ");
}
/** The path of an area: the line through `points`, closed down to `base` (the y of the baseline)
 *  under its last and its first point. */
export function areaPathOf(points: XY[], base: number, curve?: Curve): string {
  if (!points.length) return "";
  const first = points[0], last = points[points.length - 1];
  return `${pathOf(points, curve)} L${last.x.toFixed(1)},${base.toFixed(1)} L${first.x.toFixed(1)},${base.toFixed(1)} Z`;
}

/** The path between the line through `top` and the one through `bottom`, two edges over the same x:
 *  the area of each down to `base`, to be filled by the even-odd rule, which leaves what only one
 *  of the two covers. The edge of two areas in a stack is then one path in both, in any curve. */
export function betweenPathOf(top: XY[], bottom: XY[], base: number, curve?: Curve): string {
  return `${areaPathOf(top, base, curve)} ${areaPathOf(bottom, base, curve)}`.trim();
}

/** The most slices of a donut that keep their own name and colour. Past it, the smallest are one
 *  grey slice: eight colours are what the palette holds apart, and a ring of thin slivers reads
 *  as none of them. */
export const DONUT_SLICES = 7;
/** A slice of a donut: a row's label and number, its share of the slices' sum, where it starts and
 *  ends round the ring (in turns, from twelve o'clock, clockwise), and its colour. */
export interface Slice { label: string; value: number; ylabel: string; share: number; from: number; to: number; color: string; }
/** A donut's slices: each row whose `y` is a number above zero, in row order, as its share of
 *  their sum. A slice has a size, so a zero, a negative or a missing number is left out and
 *  counted (`left`). Each slice takes the next palette colour. With more than [`DONUT_SLICES`] + 1
 *  rows, the largest [`DONUT_SLICES`] keep their place, name and colour, and the rest are one last
 *  slice in grey, named for how many they are. */
export function donutSlices(x: Column, y: Column, rows: Row[]): { slices: Slice[]; total: number; left: number } {
  const kept: { label: string; value: number; ylabel: string }[] = [];
  for (const r of rows) {
    const v = valueOf(r[y.name], "number");
    if (v === null || !(v > 0)) continue;
    const raw = r[x.name];
    kept.push({ label: raw === null || raw === undefined ? "·" : String(raw), value: v, ylabel: String(r[y.name]) });
  }
  const left = rows.length - kept.length;
  const total = kept.reduce((a, k) => a + k.value, 0);
  if (!kept.length) return { slices: [], total: 0, left };
  let shown = kept, others: typeof kept = [];
  if (kept.length > DONUT_SLICES + 1) {
    // The largest keep their place; of equal values, the earlier row does.
    const order = kept.map((k, i) => ({ v: k.value, i })).sort((a, b) => b.v - a.v || a.i - b.i);
    const keep = new Set(order.slice(0, DONUT_SLICES).map((o) => o.i));
    shown = kept.filter((_, i) => keep.has(i));
    others = kept.filter((_, i) => !keep.has(i));
  }
  const parts = shown.map((k, i) => ({ ...k, color: slotColor(SLOTS[i].slot) }));
  if (others.length) {
    const value = others.reduce((a, k) => a + k.value, 0);
    parts.push({ label: `${others.length} others`, value, ylabel: String(value), color: "var(--muted)" });
  }
  let from = 0;
  const slices = parts.map((p, i) => {
    // The last slice ends on the whole turn, whatever the shares before it rounded to.
    const to = i === parts.length - 1 ? 1 : from + p.value / total;
    const slice: Slice = { label: p.label, value: p.value, ylabel: p.ylabel, share: p.value / total, from, to, color: p.color };
    from = to;
    return slice;
  });
  return { slices, total, left };
}
/** The path of a ring segment about (`cx`, `cy`) between the radii `r0` and `r1`, from `from` to
 *  `to` turns clockwise from twelve o'clock. A whole turn is drawn as two halves: an arc from a
 *  point back to itself draws nothing. */
export function arcPath(cx: number, cy: number, r0: number, r1: number, from: number, to: number): string {
  if (to - from >= 1 - 1e-9) return `${arcPath(cx, cy, r0, r1, from, from + 0.5)} ${arcPath(cx, cy, r0, r1, from + 0.5, from + 1)}`;
  const pt = (r: number, t: number) => at({ x: cx + r * Math.sin(2 * Math.PI * t), y: cy - r * Math.cos(2 * Math.PI * t) });
  const large = to - from > 0.5 ? 1 : 0;
  return `M${pt(r1, from)} A${r1},${r1} 0 ${large} 1 ${pt(r1, to)} L${pt(r0, to)} A${r0},${r0} 0 ${large} 0 ${pt(r0, from)} Z`;
}
