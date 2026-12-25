// A saved query's result inside a note (src/liveblocks.ts): what a block's line says, and what
// running it asks the server. A note and the queries beside it can come in a bundle anyone sent.
import assert from "node:assert/strict";
import { test } from "node:test";
import { blockText, jobsOf, layerNow, LIVE_MAX, liveBlocksIn, parseLive, queryJob, runBlock, vizOf } from "../src/liveblocks.ts";
import type { LiveBlock } from "../src/liveblocks.ts";
import { chartAsked, chartFits } from "../src/chartmath.ts";
import type { RunRecord, WsConnection, WsSavedQuery } from "../src/api.ts";

const conn = (id: string, path: string): WsConnection => ({ id, label: id, path });
const query = (id: string, o: Partial<WsSavedQuery> = {}): WsSavedQuery => ({ id, name: id, sql: "SELECT 1", connection_id: "c1", ...o });
const ws = (saved_queries: WsSavedQuery[]) => ({ connections: [conn("c1", "data/{{day}}.csv")], saved_queries });
const same = (s: string) => s;

test("what a block's line says", () => {
  assert.deepEqual(parseLive("query=q-1"), { ref: { query: "q-1" }, unknown: [] });
  assert.deepEqual(parseLive('  query=q-1   view=chart kind=bar x=city y="unit price"  '), { ref: { query: "q-1" }, view: "chart", kind: "bar", x: "city", y: "unit price", unknown: [] });
  assert.deepEqual(parseLive('run=run-18f3 x="a \\"b\\" \\\\ c"'), { ref: { run: "run-18f3" }, x: 'a "b" \\ c', unknown: [] });
  // The plan's `run=manual`, a query run on a click, is what every query block is.
  assert.deepEqual(parseLive("query=q run=manual"), { ref: { query: "q" }, unknown: [] });
  // What a later app adds is said, and the rest still drawn.
  assert.deepEqual(parseLive("query=q as=low"), { ref: { query: "q" }, unknown: ["as"] });
});

test("a line that says nothing to draw says why", () => {
  for (const [info, why] of [["", /query=/], ["view=chart", /query=/], ["query=", /query=/], ["query=a run=b", /both/], ["query=a view=pie", /view/], ["query=a kind=pie", /kind/], ["query", /query=/], ['query="unclosed', /quote/], ["query=a query=b", /twice/]] as const) {
    const p = parseLive(info);
    assert.ok("error" in p && why.test(p.error), `${info}: ${JSON.stringify(p)}`);
  }
  const started = Date.now();
  parseLive('x="'.repeat(50_000)); parseLive("a=b ".repeat(50_000)); parseLive('query="' + "\\".repeat(50_000));
  assert.ok(Date.now() - started < 1_000);
});

test("the text the picker writes reads back as what was picked", () => {
  for (const ref of [{ query: "q-1" }, { run: "run-1" }, { query: 'odd "id" \\ with space' }]) {
    const [b] = liveBlocksIn("before\n\n" + blockText(ref, "chart") + "\nafter");
    assert.deepEqual(parseLive(b), { ref, view: "chart", unknown: [] });
  }
  assert.equal(liveBlocksIn("```lakeletox query=q\n```\n```sql\nSELECT 1\n```").length, 0);
  // A name that would end the fence's line does not write a second line.
  assert.equal(blockText({ query: "a\n```\n<b>" }).split("\n").length, 3);
});

test("running a block asks for its query over its own source, as it was saved, one row past what is drawn", () => {
  const q = query("q1", { sql: "SELECT * FROM t WHERE d = '{{day}}'", flatten: "all", json_path: "" });
  const resolve = (s: string) => s.replaceAll("{{day}}", "2026-01-01");
  const j = queryJob(ws([q]), "q1", resolve);
  assert.ok("req" in j);
  assert.deepEqual(j.req, { sql: "SELECT * FROM t WHERE d = '2026-01-01'", limit: 201, tables: [{ name: "t", path: "data/2026-01-01.csv", flatten: "all", json_path: "" }] });
  // Edited since, or over another day: not the answer on screen any more.
  const edited = queryJob(ws([{ ...q, sql: "SELECT 2" }]), "q1", resolve);
  assert.ok("req" in edited && edited.key === j.key && edited.sig !== j.sig);
  const later = queryJob(ws([q]), "q1", (s) => s.replaceAll("{{day}}", "2026-01-02"));
  assert.ok("req" in later && later.key === j.key && later.sig !== j.sig);
});

test("a block with nothing to run says so, and asks the server nothing", () => {
  const w = ws([query("gone-source", { connection_id: "c9" }), query("no-source", { connection_id: null })]);
  for (const [id, why] of [["deleted", /no longer in this workspace/], ["gone-source", /source .*gone/], ["no-source", /without a source/], ["constructor", /no longer/], ["__proto__", /no longer/]] as const) {
    const j = queryJob(w, id, same);
    assert.ok("notice" in j && why.test(j.notice), `${id}: ${JSON.stringify(j)}`);
  }
  assert.deepEqual(jobsOf(["query=deleted", "nonsense", "run=run-1"], w, same), []);
});

test("a pinned run shows what was kept, and never runs anything", () => {
  const run = (o: Partial<RunRecord>): RunRecord => ({ id: "r1", at_ms: 5, source_path: "a.csv", status: "ok", duration_ms: 1, cached: true, ...o });
  assert.deepEqual(runBlock([run({})], "r1"), { key: "r:r1", run: run({}) });
  assert.match((runBlock([], "r1") as { notice: string }).notice, /not in this workspace's history/);
  assert.match((runBlock([run({ cached: false })], "r1") as { notice: string }).notice, /result was not kept/);
});

test("running a note runs each query once, with the queries laid over its charts", () => {
  const layered = query("base", { viz: { view: "chart", chart: { kind: "bar", x: "a", y: "b", layers: [{ query: "over", x: "a", y: "b" }, { query: "loose", x: "a", y: "b" }, { query: "deleted", x: "a", y: "b" }] } } });
  const w = ws([layered, query("over"), query("loose", { connection_id: null }), query("other")]);
  const keys = (infos: string[]) => jobsOf(infos, w, same).map((j) => j.key);
  assert.equal(keys(["query=other", "query=other view=table", "query=other view=chart"]).length, 1);
  // A layer saved without a source is read over the chart's own, as in a tab.
  const jobs = jobsOf(["query=base", "query=over"], w, same);
  assert.equal(jobs.length, 3);
  assert.deepEqual(jobs.map((j) => j.req.tables![0].path), Array(3).fill("data/{{day}}.csv"));
  // Drawn as a table, its layers are not run.
  assert.equal(keys(["query=base view=table"]).length, 1);
});

test("a note runs no more than its first blocks, however many it holds", () => {
  const many = Array.from({ length: LIVE_MAX + 20 }, (_, i) => query("q" + i));
  assert.equal(jobsOf(many.map((q) => "query=" + q.id), ws(many), same).length, LIVE_MAX);
});

const COLS = [["city", "Utf8"], ["region", "Utf8"], ["n", "Int64"], ["profit", "Float64"], ["day", "Date32"]].map(([name, data_type]) => ({ name, data_type, nullable: true }));
/** The chart a block draws over `COLS`, as `SavedChart` picks it. */
const drawn = (info: string, q?: WsSavedQuery) => {
  const { chart, ask } = vizOf(parseLive(info) as LiveBlock, q);
  return chart && chartFits(chart, COLS) ? { spec: chart, asked: true } : chartAsked(COLS, ask);
};

test("the columns a block names are drawn when no chart was saved to change", () => {
  assert.deepEqual(drawn("query=q view=chart x=region y=profit"), { spec: { kind: "bar", x: "region", y: "profit" }, asked: true });
  assert.deepEqual(drawn("query=q x=day y=profit"), { spec: { kind: "line", x: "day", y: "profit" }, asked: true });
  assert.deepEqual(drawn("query=q x=n y=profit"), { spec: { kind: "scatter", x: "n", y: "profit" }, asked: true });
  // One of the two, or a kind, is kept, and the rest is what fits it.
  assert.deepEqual(drawn("query=q y=profit"), { spec: { kind: "bar", x: "city", y: "profit" }, asked: true });
  assert.deepEqual(drawn("query=q x=region"), { spec: { kind: "bar", x: "region", y: "n" }, asked: true });
  assert.deepEqual(drawn("query=q x=n"), { spec: { kind: "scatter", x: "n", y: "profit" }, asked: true });
  assert.deepEqual(drawn("query=q kind=line y=profit"), { spec: { kind: "line", x: "city", y: "profit" }, asked: true });
  assert.deepEqual(drawn("query=q kind=histogram x=profit"), { spec: { kind: "histogram", x: "profit" }, asked: true });
  assert.deepEqual(drawn("query=q view=chart"), { spec: { kind: "bar", x: "city", y: "n" }, asked: true });
});

test("a block that names a column which cannot be drawn is told so, not quietly given another", () => {
  for (const info of ["query=q x=nowhere y=profit", "query=q y=nowhere", "query=q y=region", "query=q kind=bar x=city y=nowhere"]) {
    assert.deepEqual(drawn(info), { spec: { kind: "bar", x: "city", y: "n" }, asked: false }, info);
  }
  assert.equal(chartAsked([COLS[0]], {}).spec, null);
});

test("a column up y is drawn over a saved histogram, which has none", () => {
  const q = query("q", { viz: { view: "chart", chart: { kind: "histogram", x: "n" } } as unknown as WsSavedQuery["viz"] });
  assert.deepEqual(drawn("query=q y=profit", q), { spec: { kind: "scatter", x: "n", y: "profit" }, asked: true });
  assert.deepEqual(drawn("query=q", q), { spec: { kind: "histogram", x: "n" }, asked: true });
});

test("a layer's answer is drawn only while it answers what the layer asks now", () => {
  const w = ws([query("q"), query("over", { sql: "SELECT '{{day}}'" })]), path = "data/mon.csv";
  const layer = { query: "over", x: "a", y: "b" }, at = (day: string) => (s: string) => s.replaceAll("{{day}}", day);
  const j = queryJob(w, "over", at("mon"), path);
  assert.ok("sig" in j);
  const answer = { columns: [], rows: [], longer: false };
  const held = new Map([[j.key, { sig: j.sig, at: 1, answer }]]);
  assert.equal(layerNow(held, w, layer, at("mon"), path), answer);
  // Its SQL, its source or a variable changed since: the rows held are of the old question.
  for (const [what, now] of [
    ["a variable", layerNow(held, w, layer, at("tue"), path)],
    ["its SQL", layerNow(held, ws([query("over", { sql: "SELECT 2" })]), layer, at("mon"), path)],
    ["its source", layerNow(held, { ...w, connections: [conn("c1", "other.csv")] }, layer, at("mon"), path)],
  ] as const) assert.ok(now && "unrun" in now && /changed since/.test(now.unrun), `${what}: ${JSON.stringify(now)}`);
  const never = layerNow(new Map(), w, layer, at("mon"), path);
  assert.ok(never && "unrun" in never && /not been run/.test(never.unrun));
  // Running is running, whatever was asked.
  assert.deepEqual(layerNow(new Map([[j.key, { sig: "old", at: 1, answer: { busy: true as const } }]]), w, layer, at("mon"), path), { busy: true });
});

test("a pinned run is not called missing before the history is read", () => {
  const n = runBlock(null, "r1");
  assert.ok("notice" in n && !/not in this workspace/.test(n.notice));
});

test("a block can split its chart by a column and stack it", () => {
  assert.deepEqual(parseLive('query=q series="wine colour" stack=true'), { ref: { query: "q" }, series: "wine colour", stack: true, unknown: [] });
  assert.match((parseLive("query=q stack=yes") as { error: string }).error, /stack= is true or false/);
  // The column that splits is not also what lies along x, while another can.
  assert.deepEqual(drawn("query=q series=city"), { spec: { kind: "bar", x: "region", y: "n", series: "city" }, asked: true });
  assert.deepEqual(drawn("query=q kind=area x=day series=region stack=true"), { spec: { kind: "area", x: "day", y: "n", series: "region", stack: true }, asked: true });
  const q = query("q", { viz: { view: "chart", chart: { kind: "bar", x: "city", y: "n", series: "region", stack: true } } as unknown as WsSavedQuery["viz"] });
  assert.deepEqual(drawn("query=q", q).spec, { kind: "bar", x: "city", y: "n", series: "region", stack: true });
  assert.deepEqual(drawn("query=q stack=false", q).spec, { kind: "bar", x: "city", y: "n", series: "region" });
});

test("stack= asks for a chart, true or false, and view= still decides", () => {
  const q = query("q", { viz: { view: "table" } as unknown as WsSavedQuery["viz"] }), view = (s: string) => vizOf(parseLive(s) as LiveBlock, q).view;
  assert.deepEqual([view("query=q"), view("query=q stack=true"), view("query=q stack=false"), view("query=q stack=false view=table")], ["table", "chart", "chart", "table"]);
});
