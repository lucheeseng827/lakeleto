// The chart view's arithmetic (src/chartmath.ts), under Node's own test runner: `npm test`. Node
// runs the TypeScript as it is, stripping its types, so there is no build step and no dependency.
//
// In a time zone well away from UTC, so that a timestamp read as local time, not as the UTC that
// Lakeleto prints, moves and fails here. Set before any date is made; Node reads TZ when it changes.
process.env.TZ = "Asia/Kolkata";

import assert from "node:assert/strict";
import { test } from "node:test";
import {
  asChart, chartFits, DAY, defaultChart, evenBins, kindsFor, LABEL_MAX, legendOf, nextChart, roundBins, seriesOf,
  SLOTS, ticks, valueOf, type ChartSpec,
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
  assert.deepEqual(kindsFor([col("s", "Utf8"), col("n", "Int64")]), ["bar", "line", "scatter", "histogram"]);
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
