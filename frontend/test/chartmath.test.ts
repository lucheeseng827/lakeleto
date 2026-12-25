// The chart view's arithmetic (src/chartmath.ts), under Node's own test runner: `npm test`. Node
// runs the TypeScript as it is, stripping its types, so there is no build step and no dependency.
//
// In a time zone well away from UTC, so that a timestamp read as local time, not as the UTC that
// Lakeleto prints, moves and fails here. Set before any date is made; Node reads TZ when it changes.
process.env.TZ = "Asia/Kolkata";

import assert from "node:assert/strict";
import { test } from "node:test";
import {
  addLayer, answerOf, arcPath, areaPathOf, asChart, asDrawn, chartAsked, betweenPathOf, chartFits, curvesFor, layersToRun, DAY, defaultChart, DONUT_SLICES, donutSlices, evenBins, kindsFor, LABEL_MAX,
  layered, layerRefusal, layerSlots, LAYERS_MAX, layerXRefusal, legendOf, looksFor, nextChart, pathOf, plotSeries, removeLayer, roundBins, seriesOf, SLOTS, splitColumn, splitRows, stackTotal,
  ticks, valueOf, zeroBased, type ChartSpec, type Layer,
} from "../src/chartmath.ts";

const col = (name: string, data_type: string) => ({ name, data_type, nullable: true });

test("the test runs away from UTC", () => {
  assert.notEqual(new Date(2026, 0, 1).getTimezoneOffset(), 0);
});

test("a timestamp without a zone is UTC, with a T or a space", () => {
  const utc = Date.UTC(2026, 6, 13, 9, 12, 4);
  assert.equal(valueOf("2026-07-13T09:12:04", "time"), utc);
  // The form the sample mode's events table prints, and a database's text often is.
  assert.equal(valueOf("2026-07-13 09:12:04", "time"), utc);
  assert.equal(valueOf("2026-07-13 09:12:04.250", "time"), utc + 250);
  assert.equal(valueOf("2026-07-13 09:12", "time"), Date.UTC(2026, 6, 13, 9, 12));
});

test("a timestamp with a zone keeps it", () => {
  assert.equal(valueOf("2026-07-13T09:12:04Z", "time"), Date.UTC(2026, 6, 13, 9, 12, 4));
  assert.equal(valueOf("2026-07-13T09:12:04+02:00", "time"), Date.UTC(2026, 6, 13, 7, 12, 4));
  assert.equal(valueOf("2026-07-13 09:12:04-05:00", "time"), Date.UTC(2026, 6, 13, 14, 12, 4));
});

test("a date is midnight UTC, a time of day is milliseconds since midnight", () => {
  assert.equal(valueOf("2026-07-13", "date"), Date.UTC(2026, 6, 13));
  assert.equal(valueOf("09:12:04", "clock"), ((9 * 60 + 12) * 60 + 4) * 1000);
  assert.equal(valueOf("09:12:04.5", "clock"), ((9 * 60 + 12) * 60 + 4.5) * 1000);
});

test("a cell with no value on the axis is null", () => {
  assert.equal(valueOf(null, "number"), null);
  assert.equal(valueOf("", "number"), null);
  assert.equal(valueOf("NaN", "number"), null);
  assert.equal(valueOf("12.5", "number"), 12.5);
  assert.equal(valueOf("not a date", "time"), null);
  assert.equal(valueOf(42, "time"), null);
});

test("number ticks are round steps inside the span", () => {
  const t = ticks(0, 550, "number");
  assert.deepEqual(t.at, [0, 200, 400]);
  assert.equal(t.label(400), (400).toLocaleString());
});

test("a few weeks of dates tick on Mondays", () => {
  const lo = Date.UTC(2024, 0, 1), hi = Date.UTC(2024, 1, 14);
  const t = ticks(lo, hi, "date");
  assert.ok(t.at.length >= 3 && t.at.length <= 7, `${t.at.length} ticks`);
  for (const at of t.at) assert.equal(new Date(at).getUTCDay(), 1, t.label(at));
  assert.equal(t.label(Date.UTC(2024, 0, 8)), "2024-01-08");
});

test("half a year ticks on the first of each month, labelled by month", () => {
  const t = ticks(Date.UTC(2024, 0, 1), Date.UTC(2024, 5, 24), "date");
  assert.deepEqual(t.at.map(t.label), ["2024-01", "2024-02", "2024-03", "2024-04", "2024-05", "2024-06"]);
  for (const at of t.at) assert.equal(new Date(at).getUTCDate(), 1);
});

test("a decade ticks on whole years", () => {
  const t = ticks(Date.UTC(2015, 3, 1), Date.UTC(2025, 8, 1), "time");
  assert.ok(t.at.length >= 3 && t.at.length <= 7, `${t.at.length} ticks`);
  for (const at of t.at) assert.match(t.label(at), /^\d{4}$/);
});

test("hours of timestamps tick at round times, labelled with the time", () => {
  const t = ticks(Date.UTC(2026, 6, 13, 9, 7), Date.UTC(2026, 6, 13, 14, 50), "time");
  assert.deepEqual(t.at.map(t.label).slice(0, 2), ["2026-07-13 10:00", "2026-07-13 11:00"]);
});

test("round bins hold every value, edge to edge, ending at the maximum", () => {
  const values = Array.from({ length: 100 }, (_, i) => i);
  const bins = roundBins(values);
  assert.equal(bins.reduce((a, b) => a + b.count, 0), 100);
  assert.ok(bins.length <= 20);
  assert.equal(bins[0].lo, "0");
  assert.equal(bins[bins.length - 1].hi, "99");
  for (let i = 1; i < bins.length; i++) assert.equal(bins[i].lo, bins[i - 1].hi);
  assert.deepEqual(roundBins([7, 7, 7]), [{ lo: "7", hi: "7", count: 3 }]);
  assert.deepEqual(roundBins([]), []);
});

test("even bins hold every value, the last ending at the maximum", () => {
  const values = Array.from({ length: 50 }, (_, i) => Date.UTC(2024, 0, 1) + i * DAY);
  const bins = evenBins(values, (e) => new Date(e).toISOString().slice(0, 10));
  assert.equal(bins.reduce((a, b) => a + b.count, 0), 50);
  assert.equal(bins[bins.length - 1].hi, "2024-02-19");
  assert.deepEqual(evenBins([5, 5], String), [{ lo: "5", hi: "5", count: 2 }]);
});

test("the first chart follows the columns", () => {
  assert.deepEqual(defaultChart([col("city", "Utf8"), col("orders", "Int64")]), { kind: "bar", x: "city", y: "orders" });
  assert.deepEqual(defaultChart([col("week", "Date32"), col("n", "Int64")]), { kind: "line", x: "week", y: "n" });
  assert.deepEqual(defaultChart([col("at", "Timestamp(Nanosecond, None)"), col("v", "Float64")]), { kind: "line", x: "at", y: "v" });
  assert.deepEqual(defaultChart([col("a", "Float64"), col("b", "Int32")]), { kind: "scatter", x: "a", y: "b" });
  assert.deepEqual(defaultChart([col("n", "Int64")]), { kind: "histogram", x: "n" });
  assert.deepEqual(defaultChart([col("d", "Date32")]), { kind: "histogram", x: "d" });
  assert.equal(defaultChart([col("s", "Utf8")]), null);
  assert.equal(defaultChart([]), null);
});

test("a chart fits when its columns are there, of kinds it can draw", () => {
  const cols = [col("city", "Utf8"), col("orders", "Int64"), col("week", "Date32")];
  assert.ok(chartFits({ kind: "bar", x: "city", y: "orders" }, cols));
  assert.ok(!chartFits({ kind: "bar", x: "city", y: "revenue" }, cols));
  assert.ok(!chartFits({ kind: "bar", x: "city", y: "week" }, cols));
  assert.ok(chartFits({ kind: "histogram", x: "week" }, cols));
  assert.ok(!chartFits({ kind: "histogram", x: "city" }, cols));
});

test("only the kinds the columns can draw are offered", () => {
  assert.deepEqual(kindsFor([col("s", "Utf8")]), []);
  assert.deepEqual(kindsFor([col("s", "Utf8"), col("d", "Date32")]), ["histogram"]);
  assert.deepEqual(kindsFor([col("s", "Utf8"), col("n", "Int64")]), ["bar", "line", "area", "scatter", "donut", "histogram"]);
});

test("changing the kind always lands on a chart that fits", () => {
  const cols = [col("city", "Utf8"), col("orders", "Int64"), col("revenue", "Float64")];
  const first = defaultChart(cols)!;
  const hist = nextChart(first, { kind: "histogram" }, cols, first);
  assert.deepEqual(hist, { kind: "histogram", x: "orders" });
  assert.ok(chartFits(hist, cols));
  const back = nextChart(hist, { kind: "bar" }, cols, first);
  assert.deepEqual(back, { kind: "bar", x: "city", y: "orders" });
  const line = nextChart(back, { kind: "line" }, cols, first);
  assert.deepEqual(line, { kind: "line", x: "city", y: "orders" });
  const y = nextChart(line, { y: "revenue" }, cols, first);
  assert.deepEqual(y, { kind: "line", x: "city", y: "revenue" });
  for (const s of [hist, back, line, y]) assert.ok(chartFits(s, cols), JSON.stringify(s));

  // One number and a date: leaving the histogram for bars draws the number against the date.
  const dated = [col("week", "Date32"), col("n", "Int64")];
  const h2 = nextChart({ kind: "line", x: "week", y: "n" }, { kind: "histogram" }, dated, defaultChart(dated));
  assert.deepEqual(h2, { kind: "histogram", x: "week" });
  const b2 = nextChart(h2, { kind: "bar" }, dated, defaultChart(dated));
  assert.deepEqual(b2, { kind: "bar", x: "week", y: "n" });
});

test("stored settings are read back only when this app can draw them", () => {
  const ok: ChartSpec = { kind: "bar", x: "city", y: "orders" };
  assert.deepEqual(asChart(ok), ok);
  assert.deepEqual(asChart({ kind: "histogram", x: "n" }), { kind: "histogram", x: "n" });
  assert.deepEqual(asChart({ ...ok, palette: ["a"] }), ok, "a key this app doesn't know is dropped");
  assert.equal(asChart({ kind: "pie", x: "city", y: "orders" }), undefined);
  assert.equal(asChart({ kind: "bar", x: 3, y: "orders" }), undefined);
  assert.equal(asChart({ kind: "bar", x: "city", y: 7 }), undefined);
  assert.equal(asChart(null), undefined);
  assert.equal(asChart("bar"), undefined);
});

test("a chart's colour is a palette slot, and its legend name is text", () => {
  const ok: ChartSpec = { kind: "bar", x: "city", y: "orders", color: "s3", label: "Orders" };
  assert.deepEqual(asChart(ok), ok);
  const base = { kind: "line", x: "day", y: "orders" };
  // Whatever isn't a slot is dropped, and the chart draws in the accent: a colour goes into the SVG.
  for (const color of ["#ff0000", "s9", "s0", "red", "var(--accent)", "url(#x)", 3, null]) {
    assert.deepEqual(asChart({ ...base, color }), base, `colour ${String(color)}`);
  }
  // Slot 1 is the accent, so it is kept as no colour, and a chart saved with it reads as one without.
  assert.deepEqual(asChart({ ...base, color: "s1" }), base);
  assert.deepEqual(asChart({ ...base, label: "  Orders a day  " }), { ...base, label: "Orders a day" });
  assert.deepEqual(asChart({ ...base, label: "   " }), base, "a blank name is no name");
  assert.deepEqual(asChart({ ...base, label: 42 }), base);
  assert.equal(asChart({ ...base, label: "x".repeat(500) })!.label!.length, LABEL_MAX);
  assert.equal(SLOTS.length, 8);
  assert.deepEqual(SLOTS.map((s) => s.slot), ["s1", "s2", "s3", "s4", "s5", "s6", "s7", "s8"]);
});

test("a colour stays through a change of kind or column, and slot 1 is no colour", () => {
  const cols = [col("day", "Date32"), col("orders", "Int64"), col("revenue", "Float64")];
  const spec: ChartSpec = { kind: "line", x: "day", y: "orders", color: "s5", label: "Orders" };
  assert.deepEqual(nextChart(spec, { kind: "bar" }, cols, null), { ...spec, kind: "bar" });
  assert.deepEqual(nextChart(spec, { y: "revenue" }, cols, null), { ...spec, y: "revenue" });
  const hist = nextChart(spec, { kind: "histogram" }, cols, null);
  assert.equal(hist.color, "s5");
  assert.equal(hist.y, undefined);
  assert.deepEqual(nextChart(spec, { color: "s1" }, cols, null), { kind: "line", x: "day", y: "orders", label: "Orders" });
  assert.equal(nextChart({ kind: "line", x: "day", y: "orders" }, { color: "s2" }, cols, null).color, "s2");
});

test("a chart is a list of series, and only more than one has a legend", () => {
  const plain = seriesOf({ kind: "bar", x: "city", y: "orders" });
  assert.deepEqual(plain, [{ kind: "bar", x: "city", y: "orders", color: "var(--accent)", label: "orders" }],
    "with no colour it draws in the accent, named by its y column, as every chart did");
  assert.deepEqual(seriesOf({ kind: "histogram", x: "amount", color: "s8" }),
    [{ kind: "histogram", x: "amount", color: "var(--series-8)", label: "amount" }]);
  assert.equal(seriesOf({ kind: "line", x: "day", y: "orders", label: "Orders a day" })[0].label, "Orders a day");
  assert.deepEqual(legendOf(plain), [], "one series is named by its axes");
  const two = [...plain, { kind: "line" as const, x: "city", y: "returns", color: "var(--series-2)", label: "returns" }];
  assert.deepEqual(legendOf(two), [{ color: "var(--accent)", label: "orders" }, { color: "var(--series-2)", label: "returns" }]);
});

// ---- layers: saved queries laid over a chart (ADR-0004, step 2) ----

test("a chart's layers are read back as saved query ids and columns, at most four", () => {
  const base = { kind: "line", x: "day", y: "orders" };
  const layer: Layer = { query: "q-tab-1", x: "day", y: "returns" };
  assert.deepEqual(asChart({ ...base, layers: [layer] }), { ...base, layers: [layer] });
  assert.deepEqual(asChart({ ...base, layers: [] }), base, "no layers is no key, as a chart had before");
  assert.deepEqual(asChart({ ...base, layers: "q-tab-1" }), base);
  // Anything that isn't a layer is dropped, and the rest are kept in order.
  const odd = [null, 3, "q", { query: "", x: "a", y: "b" }, { query: 7, x: "a", y: "b" }, { query: "q", x: "a" },
    { query: "q", x: "a", y: 2 }, { query: "q".repeat(201), x: "a", y: "b" }];
  assert.deepEqual(asChart({ ...base, layers: [...odd, layer] })!.layers, [layer]);
  // A colour only if it is a slot (slot 1 is a colour a layer can pick); a name only if it is text.
  assert.deepEqual(asChart({ ...base, layers: [{ ...layer, color: "s1", label: "  Returns " }] })!.layers,
    [{ ...layer, color: "s1", label: "Returns" }]);
  assert.deepEqual(asChart({ ...base, layers: [{ ...layer, color: "#f00", label: 9 }] })!.layers, [layer]);
  // More than four: the first four are kept, whoever wrote them.
  const many = Array.from({ length: 7 }, (_, i) => ({ query: `q-${i}`, x: "day", y: "n" }));
  assert.equal(LAYERS_MAX, 4);
  assert.deepEqual(asChart({ ...base, layers: many })!.layers!.map((l) => l.query), ["q-0", "q-1", "q-2", "q-3"]);
});

test("each layer takes the next slot no series has, and keeps a colour picked for it", () => {
  const l = (query: string, color?: Layer["color"]): Layer => ({ query, x: "day", y: "n", ...(color ? { color } : {}) });
  assert.deepEqual(layerSlots({ kind: "line", x: "day", y: "n", layers: [l("a"), l("b")] }), ["s2", "s3"]);
  // The chart's own colour and a layer's picked colour are taken; the others go round them.
  assert.deepEqual(layerSlots({ kind: "line", x: "day", y: "n", color: "s2", layers: [l("a"), l("b", "s3"), l("c")] }), ["s1", "s3", "s4"]);
  // A layer with no colour kept (as an import may have) takes its slot by its place.
  assert.deepEqual(layerSlots({ kind: "line", x: "day", y: "n", layers: [l("b"), l("c")] }), ["s2", "s3"]);
  assert.deepEqual(layerSlots({ kind: "line", x: "day", y: "n" }), []);
});

test("a chart with layers is its own series, then one for each layer, named by its query", () => {
  const spec: ChartSpec = { kind: "bar", x: "city", y: "orders", layers: [
    { query: "q-1", x: "town", y: "returns" }, { query: "q-2", x: "city", y: "refunds", label: "Refunds", color: "s5" }, { query: "q-gone", x: "city", y: "n" },
  ] };
  const names: Record<string, string> = { "q-1": "Returns by town", "q-2": "Refunds" };
  assert.deepEqual(seriesOf(spec, (id) => names[id]), [
    { kind: "bar", x: "city", y: "orders", color: "var(--accent)", label: "orders" },
    { kind: "bar", x: "town", y: "returns", color: "var(--series-2)", label: "Returns by town" },
    { kind: "bar", x: "city", y: "refunds", color: "var(--series-5)", label: "Refunds" },
    { kind: "bar", x: "city", y: "n", color: "var(--series-3)", label: "n" },
  ]);
  assert.equal(legendOf(seriesOf(spec, (id) => names[id])).length, 4, "more than one series has a legend");
  // With no layers a chart is drawn as it was: one series, no legend.
  const { layers: _, ...plain } = spec;
  assert.deepEqual(seriesOf(plain), [{ kind: "bar", x: "city", y: "orders", color: "var(--accent)", label: "orders" }]);
});

test("a layer's x lies along the chart's kind of axis, or it is refused with the reason", () => {
  const day = col("day", "Date32");
  assert.equal(layerXRefusal(day, col("at", "Timestamp(Microsecond, None)")), null, "a date and a timestamp share an axis");
  assert.equal(layerXRefusal(col("n", "Int64"), col("m", "Float64")), null);
  assert.equal(layerXRefusal(col("city", "Utf8"), col("town", "LargeUtf8")), null);
  assert.equal(layerXRefusal(col("t", "Time64(Microsecond)"), col("u", "Time32(Second)")), null);
  assert.equal(layerXRefusal(day, col("n", "Int64")), "n is a number, and the chart's x (day) is a date or timestamp");
  assert.equal(layerXRefusal(col("city", "Utf8"), col("n", "Int64")), "n is a number, and the chart's x (city) is text");
  assert.equal(layerXRefusal(day, col("t", "Time64(Microsecond)")), "t is a time of day, and the chart's x (day) is a date or timestamp");
  const cols = [col("day", "Date32"), col("n", "Int64"), col("name", "Utf8")];
  assert.equal(layerRefusal({ query: "q", x: "day", y: "n" }, day, cols), null);
  assert.equal(layerRefusal({ query: "q", x: "week", y: "n" }, day, cols), "its answer has no column week");
  assert.equal(layerRefusal({ query: "q", x: "day", y: "m" }, day, cols), "its answer has no column m");
  assert.equal(layerRefusal({ query: "q", x: "day", y: "name" }, day, cols), "name is not a number");
  assert.equal(layerRefusal({ query: "q", x: "n", y: "n" }, day, cols), "n is a number, and the chart's x (day) is a date or timestamp");
});

test("series along a continuous x are marked at their values, and a line in x order", () => {
  const x = col("at", "Int64"), y = col("v", "Int64");
  const { banded, bands, series } = plotSeries("line", [
    { x, y, rows: [{ at: 3, v: 30 }, { at: 1, v: 10 }, { at: null, v: 5 }] },
    { x: col("t", "Float64"), y: col("w", "Float64"), rows: [{ t: 2.5, w: 1 }, { t: 0.5, w: null }] },
  ]);
  assert.equal(banded, false);
  assert.deepEqual(bands, []);
  assert.deepEqual(series[0].marks.map((m) => [m.x, m.y]), [[1, 10], [3, 30]]);
  assert.equal(series[0].empty, 1);
  assert.deepEqual(series[1].marks.map((m) => [m.x, m.y]), [[2.5, 1]]);
  assert.equal(series[1].empty, 1);
  assert.equal(series[1].repeats, 0);
});

test("bars of several series share a band for each x value: the chart's own first, then each layer's new ones", () => {
  const city = col("city", "Utf8"), n = col("n", "Int64");
  const { banded, bands, series } = plotSeries("bar", [
    { x: city, y: n, rows: [{ city: "Oslo", n: 3 }, { city: "Lima", n: 5 }, { city: "Oslo", n: 9 }] },
    { x: col("town", "Utf8"), y: col("m", "Int64"), rows: [{ town: "Pune", m: 1 }, { town: "Oslo", m: 2 }, { town: null, m: 4 }] },
  ]);
  assert.equal(banded, true);
  assert.deepEqual(bands, ["Oslo", "Lima", "Pune"], "text keeps the order the values come in");
  assert.deepEqual(series[0].marks.map((m) => [m.x, m.y]), [[0, 3], [1, 5]], "a repeated x draws its first row, not a sum");
  assert.equal(series[0].repeats, 1);
  assert.deepEqual(series[1].marks.map((m) => [m.x, m.y]), [[2, 1], [0, 2]]);
  assert.equal(series[1].empty, 1);
});

test("bands over numbers and dates are sorted, and a date and a timestamp at its midnight share one", () => {
  const { bands, series } = plotSeries("bar", [
    { x: col("day", "Date32"), y: col("n", "Int64"), rows: [{ day: "2026-12-03", n: 3 }, { day: "2026-12-01", n: 1 }] },
    { x: col("at", "Timestamp(Millisecond, None)"), y: col("m", "Int64"), rows: [{ at: "2026-12-02 00:00:00", m: 2 }, { at: "2026-12-01 00:00:00", m: 7 }] },
  ]);
  assert.deepEqual(bands, ["2026-12-01", "2026-12-02 00:00:00", "2026-12-03"]);
  assert.deepEqual(series[0].marks.map((m) => [m.x, m.y]), [[2, 3], [0, 1]]);
  assert.deepEqual(series[1].marks.map((m) => [m.x, m.y]), [[1, 2], [0, 7]]);
  const nums = plotSeries("bar", [
    { x: col("k", "Int64"), y: col("v", "Int64"), rows: [{ k: 10, v: 1 }, { k: 2, v: 1 }] },
    { x: col("k", "Int64"), y: col("v", "Int64"), rows: [{ k: 5, v: 1 }] },
  ]);
  assert.deepEqual(nums.bands, ["2", "5", "10"]);
  // A line over text is banded too, and drawn in band order.
  const line = plotSeries("line", [
    { x: col("c", "Utf8"), y: col("v", "Int64"), rows: [{ c: "b", v: 2 }, { c: "a", v: 1 }] },
    { x: col("c", "Utf8"), y: col("v", "Int64"), rows: [{ c: "a", v: 5 }, { c: "b", v: 6 }] },
  ]);
  assert.equal(line.banded, true);
  assert.deepEqual(line.series[1].marks.map((m) => m.x), [0, 1]);
});

test("layers stay through a change of kind or column, and removing the last leaves no key", () => {
  const cols = [col("day", "Date32"), col("n", "Int64"), col("m", "Int64")];
  const layers: Layer[] = [{ query: "q-1", x: "day", y: "returns" }];
  const spec: ChartSpec = { kind: "line", x: "day", y: "n", layers };
  assert.deepEqual(nextChart(spec, { kind: "bar" }, cols, null).layers, layers);
  assert.deepEqual(nextChart(spec, { y: "m" }, cols, null).layers, layers);
  const hist = nextChart(spec, { kind: "histogram" }, cols, null);
  assert.deepEqual(hist.layers, layers, "kept, though a histogram doesn't draw them");
  assert.deepEqual(nextChart(hist, { kind: "line" }, cols, spec).layers, layers);
  assert.equal("layers" in nextChart(spec, { layers: [] }, cols, null), false);
});

test("a layer's answer is looked up by its own key, whatever text its saved query's id is", () => {
  const answers = { "q-1": { error: "boom" } } as const;
  assert.deepEqual(answerOf(answers, "q-1"), { error: "boom" });
  for (const id of ["constructor", "toString", "__proto__", "hasOwnProperty", "q-2"]) assert.equal(answerOf(answers, id), undefined, id);
  assert.equal(answerOf(undefined, "q-1"), undefined);
  const own = { ["__proto__"]: { gone: true } } as Record<string, { gone: true }>;
  assert.deepEqual(answerOf(own, "__proto__"), { gone: true }, "set as an own key, it is found");
});

test("a layer keeps its colour: adding or removing another never repaints it", () => {
  const base: ChartSpec = { kind: "line", x: "day", y: "n" };
  const l = (query: string): Layer => ({ query, x: "day", y: "n" });
  let spec: ChartSpec = { ...base, layers: addLayer(base, l("a")) };
  spec = { ...spec, layers: addLayer(spec, l("b")) };
  spec = { ...spec, layers: addLayer(spec, l("c")) };
  assert.deepEqual(spec.layers!.map((m) => m.color), ["s2", "s3", "s4"]);
  // Take off the first: the others keep their colours, and the next one added takes the free one.
  spec = { ...spec, layers: removeLayer(spec, 0) };
  assert.deepEqual(spec.layers!.map((m) => [m.query, m.color]), [["b", "s3"], ["c", "s4"]]);
  assert.deepEqual(seriesOf(spec).map((s) => s.color), ["var(--accent)", "var(--series-3)", "var(--series-4)"]);
  spec = { ...spec, layers: addLayer(spec, l("d")) };
  assert.deepEqual(spec.layers!.map((m) => [m.query, m.color]), [["b", "s3"], ["c", "s4"], ["d", "s2"]]);
  // A colour picked for the new layer is kept as picked.
  assert.equal(addLayer(spec, { ...l("e"), color: "s6" }).at(-1)!.color, "s6");
  // Layers read from an import with no colour are kept at the colour they are drawn in when one is removed.
  const imported: ChartSpec = { ...base, layers: [l("a"), l("b"), l("c")] };
  assert.deepEqual(removeLayer(imported, 1).map((m) => [m.query, m.color]), [["a", "s2"], ["c", "s4"]]);
});

test("a chart runs each layer's saved query once, when it has no answer and is still saved", () => {
  const l = (query: string, y = "n"): Layer => ({ query, x: "day", y });
  const layers = [l("q-1"), l("q-1", "m"), l("q-2"), l("q-gone"), l("constructor")];
  const known = (id: string) => id !== "q-gone";
  // After the tab's query runs the answers are cleared: every layer still saved runs, once.
  assert.deepEqual(layersToRun(layers, {}, known), ["q-1", "q-2", "constructor"]);
  assert.deepEqual(layersToRun(layers, undefined, known), ["q-1", "q-2", "constructor"]);
  // One running, one answered and one failed are not asked again.
  assert.deepEqual(layersToRun(layers, { "q-1": { busy: true }, "q-2": { error: "boom" } }, known), ["constructor"]);
  assert.deepEqual(layersToRun(layers, { "q-1": { columns: [], rows: [], longer: false }, "q-2": { gone: true }, constructor: { busy: true } }, known), []);
  assert.deepEqual(layersToRun([], {}, known), []);
});

// ---- kinds and looks added after 0.7: an area, a donut, and how a bar, line, area or point is drawn

test("an area and a donut are read back, and a pie still is not", () => {
  assert.deepEqual(asChart({ kind: "area", x: "week", y: "n" }), { kind: "area", x: "week", y: "n" });
  assert.deepEqual(asChart({ kind: "donut", x: "city", y: "orders" }), { kind: "donut", x: "city", y: "orders" });
  assert.equal(asChart({ kind: "pie", x: "city", y: "orders" }), undefined);
  const cols = [col("city", "Utf8"), col("orders", "Int64")];
  assert.ok(chartFits({ kind: "area", x: "city", y: "orders" }, cols));
  assert.ok(chartFits({ kind: "donut", x: "city", y: "orders" }, cols));
  assert.ok(!chartFits({ kind: "donut", x: "city", y: "city" }, cols), "a donut's slices are a number");
});

test("each kind has its own looks and curves, and plain is none", () => {
  assert.deepEqual(looksFor("bar"), ["gradient", "hatched", "glow"]);
  assert.deepEqual(looksFor("line"), ["dashed", "glow"]);
  assert.deepEqual(looksFor("area"), ["gradient", "hatched", "dotted"]);
  assert.deepEqual(looksFor("scatter"), ["glow"]);
  assert.deepEqual(looksFor("donut"), ["glow"]);
  assert.deepEqual(looksFor("histogram"), []);
  assert.deepEqual(curvesFor("line"), ["smooth", "step"]);
  assert.deepEqual(curvesFor("area"), ["smooth", "step"]);
  for (const k of ["bar", "scatter", "donut", "histogram"] as const) assert.deepEqual(curvesFor(k), [], k);
  // Bars and areas stand on zero; a donut and a histogram draw no layers.
  assert.deepEqual((["bar", "line", "area", "scatter", "donut", "histogram"] as const).filter(zeroBased), ["bar", "area"]);
  assert.deepEqual((["bar", "line", "area", "scatter", "donut", "histogram"] as const).filter(layered), ["bar", "line", "area", "scatter"]);
});

test("a look or a curve is kept only on a kind that draws it", () => {
  const bar: ChartSpec = { kind: "bar", x: "city", y: "orders", look: "hatched" };
  assert.deepEqual(asChart(bar), bar);
  assert.deepEqual(asChart({ kind: "line", x: "week", y: "n", look: "glow", curve: "smooth" }), { kind: "line", x: "week", y: "n", look: "glow", curve: "smooth" });
  // What this app can't draw is dropped and the rest is kept: the chart draws plain and straight.
  assert.deepEqual(asChart({ kind: "bar", x: "city", y: "orders", look: "dashed", curve: "step" }), { kind: "bar", x: "city", y: "orders" });
  assert.deepEqual(asChart({ kind: "line", x: "week", y: "n", look: "url(#x)", curve: 7 }), { kind: "line", x: "week", y: "n" });
  assert.deepEqual(asChart({ kind: "line", x: "week", y: "n", look: "plain", curve: "straight" }), { kind: "line", x: "week", y: "n" });

  // A change of kind keeps a look the new kind has, and drops one it has not.
  const cols = [col("week", "Date32"), col("n", "Int64")];
  const line: ChartSpec = { kind: "line", x: "week", y: "n", look: "glow", curve: "smooth", color: "s3" };
  assert.deepEqual(nextChart(line, { kind: "area" }, cols, null), { kind: "area", x: "week", y: "n", curve: "smooth", color: "s3" });
  assert.deepEqual(nextChart(line, { kind: "bar" }, cols, null), { kind: "bar", x: "week", y: "n", look: "glow", color: "s3" });
  assert.deepEqual(nextChart(line, { kind: "histogram" }, cols, null), { kind: "histogram", x: "week", color: "s3" });
  // Picking plain, or a straight line, stores nothing.
  assert.deepEqual(nextChart(line, { look: undefined, curve: undefined }, cols, null), { kind: "line", x: "week", y: "n", color: "s3" });
});

/** Every number in a path, in order. */
const numbers = (d: string) => (d.match(/-?\d+(\.\d+)?/g) ?? []).map(Number);

test("a straight line joins its points, and a step holds each value across its place", () => {
  const pts = [{ x: 0, y: 10 }, { x: 10, y: 0 }, { x: 30, y: 20 }];
  assert.equal(pathOf(pts), "M0.0,10.0 L10.0,0.0 L30.0,20.0");
  // A step turns halfway between two points, so each value is level around its own x.
  assert.equal(pathOf(pts, "step"), "M0.0,10.0 H5.0 V0.0 H20.0 V20.0 H30.0");
  assert.equal(pathOf([{ x: 4, y: 2 }], "smooth"), "M4.0,2.0");
  assert.equal(pathOf([]), "");
});

test("a smooth line passes through every point and never goes past the values it joins", () => {
  // A plateau between two zeros: a spline that overshot would rise above 10 or dip under 0.
  const pts = [{ x: 0, y: 0 }, { x: 10, y: 10 }, { x: 20, y: 10 }, { x: 30, y: 0 }, { x: 40, y: 0 }];
  const d = pathOf(pts, "smooth");
  assert.ok(d.startsWith("M0.0,0.0 C"), d);
  const segments = d.split(" C").slice(1).map(numbers);
  assert.equal(segments.length, pts.length - 1);
  segments.forEach((seg, i) => {
    const [x1, y1, x2, y2, x, y] = seg;
    assert.deepEqual([x, y], [pts[i + 1].x, pts[i + 1].y], "ends on the next point");
    const lo = Math.min(pts[i].y, pts[i + 1].y), hi = Math.max(pts[i].y, pts[i + 1].y);
    for (const cy of [y1, y2]) assert.ok(cy >= lo - 1e-9 && cy <= hi + 1e-9, `control y ${cy} outside ${lo}..${hi} in segment ${i}`);
    for (const cx of [x1, x2]) assert.ok(cx >= pts[i].x && cx <= pts[i + 1].x, `control x ${cx} in segment ${i}`);
  });
  // Two points at one x (two rows with the same time) are joined straight, with no NaN.
  const twice = pathOf([{ x: 0, y: 0 }, { x: 5, y: 4 }, { x: 5, y: 9 }, { x: 9, y: 1 }], "smooth");
  assert.ok(!/NaN|Infinity/.test(twice), twice);
});

test("an area is its line closed down to the baseline", () => {
  const pts = [{ x: 0, y: 10 }, { x: 10, y: 0 }];
  assert.equal(areaPathOf(pts, 50), "M0.0,10.0 L10.0,0.0 L10.0,50.0 L0.0,50.0 Z");
  assert.ok(areaPathOf(pts, 50, "step").endsWith(" L10.0,50.0 L0.0,50.0 Z"));
  assert.equal(areaPathOf([], 50), "");
});

test("a donut's slices are the rows with a positive number, in row order, each a share of their sum", () => {
  const x = col("city", "Utf8"), y = col("orders", "Int64");
  const rows = [{ city: "Pune", orders: 30 }, { city: "Oslo", orders: 0 }, { city: "Lima", orders: 50 }, { city: null, orders: 20 }, { city: "Rome", orders: -5 }, { city: "Kyiv", orders: null }];
  const { slices, total, left } = donutSlices(x, y, rows);
  assert.equal(total, 100);
  assert.equal(left, 3, "zero, negative and missing are left out: a slice has a size");
  assert.deepEqual(slices.map((s) => [s.label, s.value, s.share]), [["Pune", 30, 0.3], ["Lima", 50, 0.5], ["·", 20, 0.2]]);
  // Each slice starts where the last ended, and they go once round.
  assert.deepEqual(slices.map((s) => [s.from, s.to]), [[0, 0.3], [0.3, 0.8], [0.8, 1]]);
  // A colour to each slice, in palette order: the palette is the slices', so the chart's own colour is not used.
  assert.deepEqual(slices.map((s) => s.color), ["var(--series-1)", "var(--series-2)", "var(--series-3)"]);
  assert.deepEqual(donutSlices(x, y, []), { slices: [], total: 0, left: 0 });
});

test("past seven slices, the smallest are one slice named for how many they are", () => {
  const x = col("k", "Utf8"), y = col("v", "Int64");
  const values = [5, 40, 1, 30, 2, 20, 3, 10, 4, 25];
  const rows = values.map((v, i) => ({ k: `k${i}`, v }));
  const { slices, total } = donutSlices(x, y, rows);
  assert.equal(DONUT_SLICES, 7);
  assert.equal(total, 140);
  assert.equal(slices.length, DONUT_SLICES + 1);
  // The seven largest keep their row order and a palette colour each; the other three are last, in grey.
  assert.deepEqual(slices.slice(0, 7).map((s) => s.label), ["k0", "k1", "k3", "k5", "k7", "k8", "k9"]);
  const other = slices[7];
  assert.equal(other.label, "3 others");
  assert.equal(other.value, 1 + 2 + 3);
  assert.equal(other.color, "var(--muted)");
  assert.ok(!slices.slice(0, 7).some((s) => s.color === "var(--muted)"));
  assert.equal(new Set(slices.map((s) => s.color)).size, 8, "no two slices share a colour");
  assert.ok(Math.abs(slices.reduce((a, s) => a + s.share, 0) - 1) < 1e-9);
  assert.equal(slices[7].to, 1);
  // Exactly eight rows: the eighth is still one slice of its own name, not "1 others".
  const eight = donutSlices(x, y, rows.slice(0, 8)).slices;
  assert.equal(eight.length, 8);
  assert.ok(eight.every((s) => /^k\d$/.test(s.label)), eight.map((s) => s.label).join());
});

test("a slice is a ring segment, and a whole ring is two halves", () => {
  // A quarter, from twelve o'clock clockwise: out along the outer arc, back along the inner.
  const q = arcPath(100, 100, 40, 80, 0, 0.25);
  assert.equal(q, "M100.0,20.0 A80,80 0 0 1 180.0,100.0 L140.0,100.0 A40,40 0 0 0 100.0,60.0 Z");
  // More than half takes the large arc.
  assert.ok(arcPath(100, 100, 40, 80, 0, 0.75).includes("A80,80 0 1 1"));
  // One slice of the whole: an arc from a point to itself draws nothing, so it is drawn as two halves.
  const whole = arcPath(100, 100, 40, 80, 0, 1);
  assert.equal(whole.match(/A80,80/g)?.length, 2, whole);
  assert.ok(!/NaN/.test(whole));
});

test("an area's points lie in x's order, like a line's", () => {
  const x = col("n", "Int64"), y = col("v", "Int64");
  const rows = [{ n: 3, v: 1 }, { n: 1, v: 2 }, { n: 2, v: 3 }];
  for (const kind of ["line", "area"] as const) {
    const { banded, series } = plotSeries(kind, [{ x, y, rows }, { x, y, rows }]);
    assert.ok(!banded);
    assert.deepEqual(series[0].marks.map((m) => m.x), [1, 2, 3], kind);
  }
});

const REGION = col("region", "Utf8"), DAY_COL = col("day", "Date32"), N = col("n", "Int64");
const row = (day: string | null, region: string | null, n: number | null) => ({ day, region, n });
const names = (s: ReturnType<typeof splitRows>) => s.parts.map((p) => [p.series.label, p.series.color]);

test("a column splits an answer into a series for each value, coloured by the value and not by the rows' order", () => {
  const spec: ChartSpec = { kind: "line", x: "day", y: "n", series: "region" };
  const rows = [row("2026-01-01", "west", 1), row("2026-01-01", "east", 2), row("2026-01-02", null, 3), row("2026-01-02", "east", 4), row("2026-01-02", "", 5)];
  const s = splitRows(spec, REGION, DAY_COL, N, rows);
  const want = [["(empty)", "var(--series-1)"], ["east", "var(--series-2)"], ["west", "var(--series-3)"], ["no region", "var(--series-4)"]];
  assert.deepEqual(names(s), want);
  assert.equal(s.left, null);
  assert.deepEqual(s.parts[1].rows.rows.map((r) => r.n), [2, 4]);
  assert.deepEqual(names(splitRows(spec, REGION, DAY_COL, N, [...rows].reverse())), want);
  // Numbers in number order; and a value's text is only ever a label.
  assert.deepEqual(splitRows(spec, col("q", "Int64"), DAY_COL, N, [{ q: 10 }, { q: 9 }, { q: 100 }]).parts.map((p) => p.series.label), ["9", "10", "100"]);
  assert.deepEqual(splitRows(spec, REGION, DAY_COL, N, [{ region: "__proto__" }, { region: "constructor" }]).parts.map((p) => p.series.label), ["__proto__", "constructor"]);
});

test("past the palette the largest keep a colour, and the others are grey, summed in a stack, or left out", () => {
  // k0 to k9, k9 the largest; two x values each.
  const rows = Array.from({ length: 10 }, (_, i) => [row("2026-01-01", "k" + i, i + 1), row("2026-01-02", "k" + i, i + 1)]).flat();
  const at = (p: Partial<ChartSpec>) => splitRows({ kind: "bar", x: "day", y: "n", series: "region", ...p }, REGION, DAY_COL, N, rows);
  const kept = ["k3", "k4", "k5", "k6", "k7", "k8", "k9"];
  assert.deepEqual(at({}).parts.map((p) => p.series.label), kept);
  assert.deepEqual(at({}).left, { values: 3, rows: 6 });
  const points = at({ kind: "scatter" });
  assert.deepEqual(points.parts.at(-1)!.series, { kind: "scatter", x: "day", y: "n", color: "var(--muted)", label: "3 others" });
  assert.equal(points.parts.at(-1)!.rows.rows.length, 6);
  const stacked = at({ stack: true });
  // The same seven in the same colours, whether stacked or not.
  assert.deepEqual(names(stacked).slice(0, 7), names(at({})));
  const { series } = plotSeries("bar", stacked.parts.map((p) => p.rows), { stack: true });
  const others = series.at(-1)!;
  assert.deepEqual(others.marks.map((m) => [m.ylabel, m.y - m.base!]), [["6", 6], ["6", 6]], "1 + 2 + 3 at each x");
  assert.equal(others.drawn, 6, "six rows in two marks");
  assert.equal(others.marks[0].y, 55, "the top of the stack is the sum of every row at that x");
  // Eight values are eight colours, and nothing is grey.
  const eight = splitRows({ kind: "bar", x: "day", y: "n", series: "region" }, REGION, DAY_COL, N, rows.slice(0, 16));
  assert.deepEqual([eight.parts.length, eight.left], [8, null]);
});

test("a stack agrees with the sum of its rows, and values below zero stand under it", () => {
  const rows = [row("2026-01-02", "a", 3), row("2026-01-01", "a", 1), row("2026-01-01", "b", -4), row("2026-01-01", "c", 2), row("2026-01-02", "c", 0.1), row("2026-01-02", "c", 99), row("2026-01-02", "b", null)];
  const spec: ChartSpec = { kind: "bar", x: "day", y: "n", series: "region", stack: true };
  const whole = { x: DAY_COL, y: N, rows };
  const { bands, series, gaps } = plotSeries("bar", splitRows(spec, REGION, DAY_COL, N, rows).parts.map((p) => p.rows), { stack: true, whole });
  assert.deepEqual(bands, ["2026-01-01", "2026-01-02"]);
  const at = (j: number) => series[j].marks.map((m) => [m.x, m.base, m.y, stackTotal(m)]);
  assert.deepEqual(at(0), [[1, 0, 3, "3.1"], [0, 0, 1, "-1"]]);
  assert.deepEqual(at(1), [[0, 0, -4, "-1"]]);
  assert.deepEqual(at(2), [[0, 1, 3, "-1"], [1, 3, 3.1, "3.1"]]);
  assert.deepEqual(series.map((s) => [s.drawn, s.empty, s.repeats]), [[2, 0, 0], [1, 1, 0], [2, 0, 1]], "a repeated x is still not added up");
  assert.equal(gaps, 1, "b has no row on the 2nd");
});

test("a stacked area passes through every x, with no height where its series has no row", () => {
  const t = col("t", "Int64"), s = col("s", "Utf8");
  const rows = [{ t: 1, s: "a", n: 5 }, { t: 3, s: "a", n: 7 }, { t: 2, s: "b", n: 4 }, { t: 3, s: "b", n: 1 }, { t: 2, s: "c", n: -2 }];
  const parts = splitRows({ kind: "area", x: "t", y: "n", series: "s", stack: true }, s, t, N, rows).parts;
  const { banded, series, gaps } = plotSeries("area", parts.map((p) => p.rows), { stack: true });
  assert.equal(banded, false);
  assert.deepEqual(series[0].marks.map((m) => [m.x, m.base, m.y, !!m.filler]), [[1, 0, 5, false], [2, 0, 0, true], [3, 0, 7, false]]);
  assert.deepEqual(series[1].marks.map((m) => [m.x, m.base, m.y, !!m.filler]), [[1, 5, 5, true], [2, 0, 4, false], [3, 7, 8, false]]);
  assert.deepEqual(series[2].marks.map((m) => [m.x, m.base, m.y]), [[1, 0, 0], [2, 0, -2], [3, 0, 0]], "one below zero stays under it");
  assert.equal(series[0].drawn, 2);
  assert.equal(gaps, 3);
  // Lines and points don't stack, whatever the settings say.
  assert.equal(plotSeries("line", parts.map((p) => p.rows), { stack: true }).series[1].marks[0].base, undefined);
});

test("a split chart's bands are in its answer's order, not one series after another", () => {
  const city = col("city", "Utf8");
  const rows = [{ city: "Oslo", region: "b", n: 1 }, { city: "Lima", region: "a", n: 2 }, { city: "Oslo", region: "a", n: 3 }];
  const parts = splitRows({ kind: "bar", x: "city", y: "n", series: "region" }, REGION, city, N, rows).parts.map((p) => p.rows);
  assert.deepEqual(plotSeries("bar", parts, { whole: { x: city, y: N, rows } }).bands, ["Oslo", "Lima"]);
  // A band only rows left out of the split have is not there: standing empty, it would read as zero.
  assert.deepEqual(plotSeries("bar", parts.slice(1), { whole: { x: city, y: N, rows } }).bands, ["Oslo"]);
  // An area over text is drawn from its first band to its last, whatever order its rows are in.
  assert.deepEqual(plotSeries("area", parts, { whole: { x: city, y: N, rows } }).series[0].marks.map((m) => m.x), [0, 1]);
});

test("a layer over a split chart takes a colour from the end, and its own is not the split's", () => {
  const spec: ChartSpec = { kind: "line", x: "day", y: "n", series: "region", layers: [{ query: "q", x: "day", y: "m" }, { query: "r", x: "day", y: "m", color: "s1" }] };
  assert.deepEqual(layerSlots(spec), ["s8", "s1"]);
  assert.deepEqual(names(splitRows(spec, REGION, DAY_COL, N, [row(null, "a", 1), row(null, "b", 1)])), [["a", "var(--series-2)"], ["b", "var(--series-3)"]]);
  const many = Array.from({ length: 9 }, (_, i) => row("2026-01-01", "k" + i, 1));
  assert.equal(splitRows(spec, REGION, DAY_COL, N, many).parts.length, 5, "six colours are left: five and what is left out");
});

test("the split and the stack are read back, stay through a change of kind, and go when unset", () => {
  assert.deepEqual(asChart({ kind: "bar", x: "day", y: "n", series: "region", stack: true }), { kind: "bar", x: "day", y: "n", series: "region", stack: true });
  assert.deepEqual(asChart({ kind: "bar", x: "day", y: "n", series: 3, stack: "yes" }), { kind: "bar", x: "day", y: "n" });
  const cols = [DAY_COL, REGION, N, col("m", "Int64")], first = defaultChart(cols);
  const bar: ChartSpec = { kind: "bar", x: "day", y: "n", series: "region", stack: true };
  const pie = nextChart(bar, { kind: "donut" }, cols, first);
  assert.deepEqual([pie.series, pie.stack], ["region", true]);
  assert.equal(splitColumn(pie, cols), undefined, "a donut's slices are its rows");
  assert.deepEqual(nextChart(pie, { kind: "area" }, cols, first), { ...bar, kind: "area" });
  assert.deepEqual(nextChart(bar, { series: "", stack: false }, cols, first), { kind: "bar", x: "day", y: "n" });
  assert.equal("series" in nextChart({ ...bar, series: "m" }, { y: "m" }, cols, first), false);
  assert.equal(splitColumn({ ...bar, series: "gone" }, cols), undefined);
});

test("the edge two stacked areas share is one path in both, in every curve", () => {
  const a = [{ x: 0, y: 10 }, { x: 10, y: 4 }, { x: 20, y: 8 }], b = [{ x: 0, y: 30 }, { x: 10, y: 25 }, { x: 20, y: 28 }];
  for (const curve of [undefined, "smooth", "step"] as const) {
    assert.equal(betweenPathOf(a, b, 50, curve), `${areaPathOf(a, 50, curve)} ${areaPathOf(b, 50, curve)}`);
  }
});

test("a scatter over text draws every row, in a split, of its others too", () => {
  const rows = Array.from({ length: 10 }, (_, i) => ["a", "b"].map((city) => ({ city, region: "k" + i, n: i + 1 }))).flat();
  const { parts } = splitRows({ kind: "scatter", x: "city", y: "n", series: "region" }, REGION, col("city", "Utf8"), N, rows);
  const others = plotSeries("scatter", parts.map((p) => p.rows)).series.at(-1)!;
  assert.deepEqual([others.marks.length, others.drawn, others.repeats], [6, 6, 0]);
  assert.deepEqual(others.marks.map((m) => m.x), [0, 1, 0, 1, 0, 1]);
});

test("a layer the picker adds to a split chart keeps the last colour, and repaints none of the split's", () => {
  const spec: ChartSpec = { kind: "bar", x: "day", y: "n", series: "region" }, rows = [row(null, "a", 1), row(null, "b", 1)];
  const layers = addLayer(spec, { query: "q", x: "day", y: "m" });
  assert.equal(layers[0].color, "s8");
  assert.deepEqual(names(splitRows({ ...spec, layers }, REGION, DAY_COL, N, rows)), names(splitRows(spec, REGION, DAY_COL, N, rows)));
});

test("a split column the answer no longer has frees no colour: the chart and its layer still differ", () => {
  const spec: ChartSpec = { kind: "bar", x: "day", y: "n", color: "s8", series: "gone", layers: [{ query: "q", x: "day", y: "m" }] };
  const drawn = asDrawn(spec, [DAY_COL, N]);
  assert.equal("series" in drawn, false);
  assert.deepEqual(seriesOf(drawn).map((s) => s.color), ["var(--series-8)", "var(--series-1)"]);
  assert.equal(addLayer(asDrawn({ ...spec, layers: [] }, [DAY_COL, N]), { query: "q", x: "day", y: "m" })[0].color, "s1");
  // One it has is left as it is.
  const split = { ...spec, series: "region" };
  assert.equal(asDrawn(split, [DAY_COL, REGION, N]), split);
});

const REGION_NO = col("region", "Int64");
test("a number that splits the chart is not also drawn up y, unless it is the only one or is asked for", () => {
  const cols = [DAY_COL, REGION_NO, N];
  assert.deepEqual(chartAsked(cols, { x: "day", series: "region" }), { spec: { kind: "line", x: "day", y: "n", series: "region" }, asked: true });
  assert.equal(chartAsked(cols, { x: "day", y: "region", series: "region" }).spec!.y, "region");
  assert.equal(chartAsked([DAY_COL, REGION_NO], { x: "day", series: "region" }).spec!.y, "region");
});

test("a split by a number comes back from a histogram, with another number up y", () => {
  const cols = [DAY_COL, REGION_NO, N], first = defaultChart(cols), bar: ChartSpec = { kind: "bar", x: "day", y: "n", series: "region" };
  assert.equal(first!.y, "region", "the first chart would draw the split's own column");
  assert.deepEqual(nextChart(nextChart(bar, { kind: "histogram" }, cols, first), { kind: "bar" }, cols, first), bar);
  // Picked for y, it still stops being the split; and with no other number there is none to keep it for.
  assert.equal("series" in nextChart(bar, { y: "region" }, cols, first), false);
  const two = [DAY_COL, REGION_NO];
  assert.deepEqual(nextChart({ kind: "histogram", x: "day", series: "region" }, { kind: "bar" }, two, defaultChart(two)), { kind: "bar", x: "day", y: "region" });
});
