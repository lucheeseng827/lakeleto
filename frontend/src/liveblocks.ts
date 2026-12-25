// A result inside a note: a fenced block that names a saved query, or a past run.
//
//     ```lakeleto query=<saved query id> view=chart
//     ```
//     ```lakeleto run=<run id>
//     ```
//
// - `query=` shows what the query answers now. It runs when a person runs the note or the block,
//   never because the note was opened: a note, its queries and its sources can all have come in a
//   bundle someone sent, and opening one must not make the server connect to an address its writer
//   chose. So the plan's `run=manual` is what every block is, and is read as nothing more.
// - `run=` shows the result kept of a run, as it was that day, and runs nothing.
// - `view=` is `table` or `chart`, else as the query was saved. `kind=`, `x=` and `y=` say which
//   chart, over the saved one's. A value with a space in it is quoted.
//
// Pure, so `test/liveblocks.test.ts` runs it.
import type { QueryTable, RunRecord, WsConnection, WsSavedQuery } from "./api.ts";
import { asChart, layered, LAYER_ROWS, type ChartAsk, type ChartKind, type ChartSpec, type Layer, type LayerAnswer, type ResultMode, type SavedViz } from "./chartmath.ts";
import { parseMarkdown } from "./markdown.ts";

/** How many blocks of a note are live. The rest say so in their place. */
export const LIVE_MAX = 30;

export type LiveRef = { query: string } | { run: string };
export interface LiveBlock { ref: LiveRef; view?: ResultMode; kind?: ChartKind; x?: string; y?: string; series?: string; stack?: boolean; unknown: string[] }

const KINDS: readonly ChartKind[] = ["bar", "line", "area", "scatter", "donut", "histogram"];
const PAIR = /([A-Za-z_][\w-]*)=(?:"((?:[^"\\]|\\.)*)"|([^\s"]*))(?=\s|$)/y;

/** What a block's line says, or why it says nothing this app can draw. */
export function parseLive(info: string): LiveBlock | { error: string } {
  const said = new Map<string, string>();
  const s = info.trim();
  for (let i = 0; i < s.length; ) {
    if (/\s/.test(s[i])) { i++; continue; }
    PAIR.lastIndex = i;
    const m = PAIR.exec(s);
    if (!m) {
      if (s.indexOf('"', i) >= 0) return { error: "a quote in it is not closed" };
      return { error: "it is written as name=value: query=<a saved query> or run=<a past run>" };
    }
    if (said.has(m[1])) return { error: `it says ${m[1]}= twice` };
    said.set(m[1], m[2] !== undefined ? m[2].replace(/\\(.)/g, "$1") : m[3]);
    i = PAIR.lastIndex;
  }
  const query = said.get("query");
  const run = query && said.get("run") === "manual" ? undefined : said.get("run");
  if (query && run) return { error: "it names both a query and a run: one block shows one result" };
  if (!query && !run) return { error: "it needs query=<a saved query> or run=<a past run>" };
  const view = said.get("view"), kind = said.get("kind");
  if (view !== undefined && view !== "table" && view !== "chart") return { error: `view= is table or chart, not ${view}` };
  if (kind !== undefined && !KINDS.includes(kind as ChartKind)) return { error: `kind= is one of ${KINDS.join(", ")}, not ${kind}` };
  const x = said.get("x"), y = said.get("y"), series = said.get("series"), stack = said.get("stack");
  if (stack !== undefined && stack !== "true" && stack !== "false") return { error: `stack= is true or false, not ${stack}` };
  return {
    ref: query ? { query } : { run: run! },
    ...(view ? { view: view as ResultMode } : {}), ...(kind ? { kind: kind as ChartKind } : {}), ...(x ? { x } : {}), ...(y ? { y } : {}),
    ...(series ? { series } : {}), ...(stack ? { stack: stack === "true" } : {}),
    unknown: [...said.keys()].filter((k) => !["query", "run", "view", "kind", "x", "y", "series", "stack"].includes(k)),
  };
}

const value = (v: string) => (/^[^\s"\\`]+$/.test(v) ? v : `"${v.replace(/[\r\n]+/g, " ").replace(/(["\\])/g, "\\$1")}"`);

/** The block that shows `ref`, as the picker writes it into a note. */
export function blockText(ref: LiveRef, view?: ResultMode): string {
  const what = "query" in ref ? "query=" + value(ref.query) : "run=" + value(ref.run);
  return "```lakeleto " + what + (view ? " view=" + view : "") + "\n```\n";
}

/** The lines of a note's live blocks, in order. */
export const liveBlocksIn = (source: string): string[] => parseMarkdown(source).flatMap((b) => (b.t === "live" ? [b.info] : []));

/** A query to run for a note. `key` names it among the note's answers; `sig` is all that was asked,
 *  so an answer to another question (the query edited since, a variable changed) is told apart. */
export interface Job { key: string; sig: string; path: string; req: { sql: string; limit: number; tables: QueryTable[] } }
type Queries = { connections: WsConnection[]; saved_queries: WsSavedQuery[] };

/** What running a saved query asks, or why it cannot be run from a note. It reads its own source
 *  and no other. `over` is the source a layer saved without one is read over: its chart's. */
export function queryJob(ws: Queries, id: string, resolve: (s: string) => string, over?: string): Job | { notice: string } {
  const q = ws.saved_queries.find((x) => x.id === id);
  if (!q) return { notice: "The saved query this shows is no longer in this workspace." };
  const c = q.connection_id ? ws.connections.find((x) => x.id === q.connection_id) : null;
  if (q.connection_id && !c) return { notice: `The source “${q.name}” was saved with is gone from this workspace.` };
  const path = c ? resolve(c.path) : over;
  if (path === undefined) return { notice: `“${q.name}” was saved without a source, so a note cannot tell which table it reads. Open the table, save it with ★ Save source, and save the query again from that tab.` };
  const req = {
    sql: resolve(q.sql), limit: LAYER_ROWS + 1,
    tables: [{ name: "t", path, ...(c?.format && c.format !== "database" ? { format: c.format } : {}), ...(q.flatten ? { flatten: q.flatten } : {}), ...(q.json_path != null ? { json_path: q.json_path } : {}) }],
  };
  return { key: c ? "q:" + id : "q:" + JSON.stringify([id, path]), sig: JSON.stringify(req), path, req };
}

/** A pinned run's kept result, or why there is none. Known from the run history, so a line half
 *  typed asks the server nothing. `history` is null until this workspace's has been read. */
export function runBlock(history: RunRecord[] | null, id: string): { key: string; run: RunRecord } | { notice: string } {
  if (!history) return { notice: "This workspace's run history has not been read yet. If this stays, press refresh in the History panel." };
  const run = history.find((r) => r.id === id);
  if (!run) return { notice: "This run is not in this workspace's history." };
  if (!run.cached) return { notice: "This run's result was not kept: “Save result rows” in the History panel was off, or the workspace was imported since." };
  return { key: "r:" + id, run };
}

/** The answers a note's blocks have had, each with what exactly was asked. */
export type LiveAnswers = ReadonlyMap<string, { sig: string; at: number; answer: LayerAnswer }>;

/** What there is to draw for a layer of a block's chart: its answer, while it answers what the
 *  layer asks now. One edited since is not drawn as if it were current. `path` is the block's own
 *  source, which a layer saved without one is read over. */
export function layerNow(answers: LiveAnswers, ws: Queries, l: Layer, resolve: (s: string) => string, path: string): LayerAnswer {
  const job = queryJob(ws, l.query, resolve, path);
  if ("notice" in job) return { error: job.notice };
  const held = answers.get(job.key);
  if (!held) return { unrun: "it has not been run: run this block again" };
  if (held.sig !== job.sig && !("busy" in held.answer)) return { unrun: "not drawn: it, its source or a variable changed since it ran. Run this block again" };
  return held.answer;
}

/** How a block shows its result: as a table or a chart, and which chart. `ask` is what its line
 *  names, for when `chart` is not known before the answer's columns are, or doesn't fit them. */
export function vizOf(b: LiveBlock, q?: WsSavedQuery): { view: ResultMode; chart?: ChartSpec; ask: ChartAsk } {
  const saved = q?.viz as Partial<SavedViz> | null | undefined;
  const own = asChart(saved?.chart);
  const ask: ChartAsk = { ...(b.kind ? { kind: b.kind } : {}), ...(b.x ? { x: b.x } : {}), ...(b.y ? { y: b.y } : {}), ...(b.series ? { series: b.series } : {}), ...(b.stack !== undefined ? { stack: b.stack } : {}) };
  // A saved histogram has no y to change, so a column named for one asks for another kind.
  const over = own?.kind === "histogram" && b.y && !b.kind;
  if (over && ask.x === undefined) ask.x = own.x;
  const chart = over ? undefined : asChart({ ...own, ...ask });
  const view = b.view ?? (b.kind || b.x || b.y || b.series || b.stack !== undefined || saved?.view === "chart" ? "chart" : "table");
  return { view, ...(chart ? { chart } : {}), ask };
}

/** Everything running a note asks, each question once: its blocks' queries, and those laid over the
 *  charts among them. A block that cannot be run asks nothing. */
export function jobsOf(infos: string[], ws: Queries, resolve: (s: string) => string): Job[] {
  const jobs = new Map<string, Job>();
  for (const info of infos.slice(0, LIVE_MAX)) {
    const b = parseLive(info);
    if ("error" in b || !("query" in b.ref)) continue;
    const id = b.ref.query;
    const own = queryJob(ws, id, resolve);
    if ("notice" in own) continue;
    jobs.set(own.key, own);
    const { view, chart } = vizOf(b, ws.saved_queries.find((q) => q.id === id));
    if (view !== "chart" || !chart || !layered(chart.kind)) continue;
    for (const l of chart.layers ?? []) {
      const over = queryJob(ws, l.query, resolve, own.path);
      if (!("notice" in over)) jobs.set(over.key, over);
    }
  }
  return [...jobs.values()];
}
