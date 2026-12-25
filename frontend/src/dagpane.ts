// dagpane — a dagpane dashboard manifest for a saved query and its chart (0.6, ADR-0003 item d,
// "Open in dagpane"), or for a mart. Lakeleto answers one question at a time; a dashboard keeps
// answering it. A saved query's manifest reads its live result from Lakeleto's saved-query
// export, so each refresh runs the query again and an edit to the saved query reaches the
// dashboard without a new file. A mart's reads its `@latest` from `/v1/export`, so each promoted
// refresh of the mart reaches the dashboard the same way (D1, M3).
//
// Plain text out, no dependency and no React (chartmath.ts has none either): test/dagpane.test.ts runs it under Node, and its
// output is held to fixtures that `dagpane check` reads against a live server.
import type { Column, Engines } from "./api";
// The extension is written out so Node, which runs the tests without a bundler, finds the file.
import { chartFits, scaleOf, splitColumn, type ChartSpec } from "./chartmath.ts";
import { latestPath } from "./marts.ts";

/** What a manifest is made from. */
export interface DagpaneInput {
  /** Where Lakeleto answers, as this page reaches it: `http://127.0.0.1:7979`. */
  base: string;
  workspaceId: string;
  queryId: string;
  /** The saved query's name: the dashboard's title and the pane's. */
  name: string;
  /** The saved query's chart, when it has one. */
  chart?: ChartSpec | null;
  /** The columns the query answers with, to check the chart against and pick a pane by type. */
  columns: Column[];
  /** Whether the server wants a bearer token: then the manifest names `LAKELETO_TOKEN`. */
  token: boolean;
}

/** The environment variable a manifest names for the token. Never the token itself. */
export const TOKEN_ENV = "LAKELETO_TOKEN";
/** How often the dashboard re-reads the query while someone is viewing it, in seconds. */
export const REFRESH_SECS = 300;
/** The rows a table pane sends; dagpane says how many more there are. */
const TABLE_ROWS = 100;

/** A TOML basic string: `s` quoted, with what TOML requires escaped. */
export function tomlString(s: string): string {
  let out = '"';
  for (const ch of s) {
    const c = ch.codePointAt(0)!;
    if (ch === '"') out += '\\"';
    else if (ch === "\\") out += "\\\\";
    else if (ch === "\n") out += "\\n";
    else if (ch === "\r") out += "\\r";
    else if (ch === "\t") out += "\\t";
    else if (c < 0x20 || c === 0x7f) out += "\\u" + c.toString(16).padStart(4, "0");
    else out += ch;
  }
  return out + '"';
}

/** `s` on one line, for a comment: a newline in a name would end the comment, and TOML allows
 *  no other control character in one. */
const oneLine = (s: string) => s.replace(/[\u0000-\u001f\u007f]+/g, " ").trim();

/** The manifest's file name: the query's or the mart's name as letters, digits, `-` and `_`. */
export function manifestFileName(name: string, fallback = "lakeleto-query"): string {
  const stem = name.replace(/[^A-Za-z0-9_-]+/g, "-").replace(/^-+|-+$/g, "").slice(0, 80);
  return (stem || fallback) + ".dagpane.toml";
}

/** Where Lakeleto answers, without a trailing slash. */
const trimBase = (base: string) => base.replace(/\/+$/, "");

/** The saved query's export URL, which the manifest reads: Parquet, so the columns keep types. */
export function exportUrl(i: Pick<DagpaneInput, "base" | "workspaceId" | "queryId">): string {
  return `${trimBase(i.base)}/v1/workspaces/${encodeURIComponent(i.workspaceId)}/queries/${encodeURIComponent(i.queryId)}/export?fmt=parquet`;
}

/** The pane that draws the result, the step it needs first, and why it is not the saved chart
 *  when it is not. dagpane draws a bar, a line over numbers, dates or times, and a table: a line
 *  over text is bars in the result's order, and a scatter or a histogram is the table. */
export function paneFor(chart: ChartSpec | null | undefined, columns: Column[]):
  { pane: string; sortBy?: string; note?: string } {
  const table = `table = { max_rows = ${TABLE_ROWS} }`;
  if (!chart) return { pane: table, note: "The saved query has no chart, so the pane is its result as a table." };
  if (!chartFits(chart, columns)) {
    return { pane: table, note: `The saved chart's columns (${[chart.x, chart.y].filter(Boolean).join(", ")}) are not in the query's result as a chart needs them, so the pane is the result as a table.` };
  }
  // One series through the rows of several would join points that belong to different ones.
  const by = splitColumn(chart, columns);
  if (by) return { pane: table, note: `The saved chart has a series for each ${by.name}, which dagpane does not draw in one pane, so the pane is the result as a table.` };
  const x = tomlString(chart.x), y = tomlString(chart.y ?? "");
  const xScale = scaleOf(columns.find((c) => c.name === chart.x)!.data_type);
  switch (chart.kind) {
    case "bar":
      return { pane: `bar = { label_column = ${x}, value_column = ${y} }` };
    case "line":
      if (xScale === "number" || xScale === "date" || xScale === "time") {
        // dagpane draws a line's points in row order; the chart drew them in x's.
        return { pane: `line = { x_column = ${x}, y_column = ${y} }`, sortBy: chart.x };
      }
      return { pane: `bar = { label_column = ${x}, value_column = ${y} }`, note: `The saved chart is a line over ${chart.x}, which dagpane draws only over numbers, dates and times, so the pane is bars in the result's order.` };
    case "area":
      if (xScale === "number" || xScale === "date" || xScale === "time") {
        return { pane: `line = { x_column = ${x}, y_column = ${y} }`, sortBy: chart.x, note: "The saved chart is an area, which dagpane draws as a line: the pane is the line along its top." };
      }
      return { pane: `bar = { label_column = ${x}, value_column = ${y} }`, note: `The saved chart is an area over ${chart.x}, which dagpane draws only over numbers, dates and times, so the pane is bars in the result's order.` };
    case "donut":
      return { pane: `bar = { label_column = ${x}, value_column = ${y} }`, note: "The saved chart is a donut, which dagpane does not draw, so the pane is bars of the same numbers, in the result's order." };
    case "scatter":
      return { pane: table, note: "The saved chart is a scatter, which dagpane does not draw, so the pane is the result as a table." };
    case "histogram":
      return { pane: table, note: "The saved chart is a histogram, which dagpane does not draw, so the pane is the result as a table." };
  }
}

/** A dagpane manifest for the saved query: one source, the query's live result; one cell; one
 *  pane, its chart as dagpane draws it. */
export function dagpaneManifest(i: DagpaneInput): string {
  const file = manifestFileName(i.name);
  const { pane, sortBy, note } = paneFor(i.chart, i.columns);
  const lines: string[] = [
    `# A dagpane dashboard of the Lakeleto saved query "${oneLine(i.name)}", written by Lakeleto.`,
    "#",
    "# It reads the query's result from Lakeleto, which runs the query again each time: every",
    `# ${REFRESH_SECS / 60} minutes while someone is viewing it (refresh_secs), so the dashboard stays live,`,
    "# and an edit to the saved query reaches it without a new file. Lakeleto must be running.",
    "#",
    `#   dagpane check ${file}    reads the query once and says what is wrong`,
    `#   dagpane run ${file}      serves the dashboard at http://127.0.0.1:8787`,
    "#",
    "# dagpane needs the `http` feature to read a URL (cargo build --features http).",
  ];
  if (i.token) lines.push(...tokenLines());
  if (note) lines.push("#", ...wrapComment(note));
  lines.push(
    "",
    "[app]",
    `title = ${tomlString(i.name)}`,
    `subtitle = ${tomlString("Lakeleto saved query, live")}`,
    "",
    "[[source]]",
    'name = "query"',
    `http = { url = ${tomlString(exportUrl(i))}, format = "parquet"${i.token ? `, bearer_env = ${tomlString(TOKEN_ENV)}` : ""} }`,
    `refresh_secs = ${REFRESH_SECS}`,
    "",
    "[[cell]]",
    'name = "result"',
    'from = "query"',
  );
  if (sortBy) lines.push("[[cell.step]]", `sort = { column = ${tomlString(sortBy)} }`);
  lines.push(
    "",
    "[[pane]]",
    'cell = "result"',
    `title = ${tomlString(i.name)}`,
    pane,
    "",
  );
  return lines.join("\n");
}

/** What a mart's manifest is made from. */
export interface MartDagpaneInput {
  /** Where Lakeleto answers, as this page reaches it. */
  base: string;
  /** The mart's directory, as the server names it (`GET /v1/mart`'s `mart`). */
  mart: string;
  /** The mart's name: the dashboard's title and its pane's. */
  name: string;
  /** Whether the server wants a bearer token: then the manifest names `LAKELETO_TOKEN`. */
  token: boolean;
  /** The most rows this server's `/v1/export` holds (`limits.max_export_rows`). */
  exportRows: number;
  /** Whether an export past `exportRows` is refused rather than cut ([`exportIsWhole`]). */
  whole: boolean;
}

/** The URL a mart's dashboard reads: `<mart>@latest`, resolved by the server on each request,
 *  exported as Parquet so the columns keep their types. */
export function martExportUrl(i: Pick<MartDagpaneInput, "base" | "mart">): string {
  return `${trimBase(i.base)}/v1/export?fmt=parquet&path=${encodeURIComponent(latestPath(i.mart))}`;
}

/** `major.minor` as two numbers, or null when it is not that: `1.9` is before `1.14`, which a
 *  comparison of text or of a decimal would get wrong. */
/** Whether a server that states `protocol` speaks at least `major.minor`. One that states none, or
 *  something this page cannot read, does not. */
export function protocolAtLeast(protocol: string | undefined, major: number, minor: number): boolean {
  const p = protocolOf(protocol);
  return !!p && (p[0] > major || (p[0] === major && p[1] >= minor));
}

function protocolOf(protocol: string | undefined): [number, number] | null {
  const m = /^(\d+)\.(\d+)$/.exec(protocol ?? "");
  return m ? [Number(m[1]), Number(m[2])] : null;
}

/** Whether this server's `/v1/export` is the whole view or refused, never cut: a server at
 *  protocol 1.14 or later that writes its export itself. One that reads through another server
 *  (`--remote-url`, its read engine `remote`) hands on that server's export, which one before 1.14
 *  cuts without saying, and states its own protocol, not that server's. A server that states no
 *  protocol, or one this page cannot read, is taken for one before 1.14. */
export function exportIsWhole(caps: { protocol?: Engines["protocol"]; engine: Pick<Engines["engine"], "remote"> }): boolean {
  const v = protocolOf(caps.protocol);
  if (!v || caps.engine.remote) return false;
  return v[0] > 1 || (v[0] === 1 && v[1] >= 14);
}

/** The capabilities a mart's manifest is bounded by: `caps`, the server's answer when this page
 *  connected, or, when they state no export row bound, its answer asked again by `ask`. A server
 *  that reads through another states none while the far server leaves it unanswered, and states
 *  it again once that server answers; this page would otherwise keep the first answer until it
 *  reconnects. An ask that fails leaves `caps`, which then refuse as before. */
export async function capsForMart<C extends { limits?: { max_export_rows?: number } }>(
  caps: C,
  ask: () => Promise<C>,
): Promise<C> {
  if (caps.limits?.max_export_rows) return caps;
  try {
    return await ask();
  } catch {
    return caps;
  }
}

/** The most rows the mart's source takes, or null when no bound tells the whole mart from part
 *  of it. From a server whose export is whole or refused, the most an export holds: a mart of
 *  more is refused by the server. From one before, one under: an export of the most may be the
 *  first rows of a larger mart, since that server stops there without saying, so dagpane refuses
 *  it rather than show part of the mart as the whole of it; with a most of 1 there is no row under
 *  it (dagpane takes no `max_rows` of 0), so no bound could be right. */
export const martMaxRows = (exportRows: number, whole: boolean): number | null =>
  whole ? exportRows : exportRows >= 2 ? exportRows - 1 : null;

/** A dagpane manifest for a mart: one source, the mart's `@latest`, read again on each refresh,
 *  so a promoted refresh reaches the dashboard with no new file; one cell; one table pane, since a
 *  mart has no chart of its own. */
export function martDagpaneManifest(i: MartDagpaneInput): string {
  const file = manifestFileName(i.name, "lakeleto-mart");
  const maxRows = martMaxRows(i.exportRows, i.whole);
  if (maxRows === null) {
    throw new Error(`this server exports at most ${i.exportRows} row and does not refuse more, so no bound tells the whole mart from its first row`);
  }
  const most = i.exportRows.toLocaleString("en-US");
  const bound = i.whole
    ? [
      `# max_rows is the ${most} rows this Lakeleto exports at most. It refuses an export of a`,
      "# larger mart rather than cut it (protocol 1.14), so dagpane reads the whole mart or says",
      "# why it cannot.",
    ]
    : [
      `# max_rows is one under the ${most} rows this Lakeleto exports at most. An export`,
      "# that holds that many may be the first rows of a larger mart, so dagpane refuses it rather",
      "# than show part of the mart as the whole of it.",
    ];
  const lines: string[] = [
    `# A dagpane dashboard of the Lakeleto mart "${oneLine(i.name)}", written by Lakeleto.`,
    "#",
    "# It reads the mart's @latest: the newest version that passed its checks and is not",
    `# withdrawn, which Lakeleto resolves again on each read, every ${REFRESH_SECS / 60} minutes while someone is`,
    "# viewing it (refresh_secs). A refresh that is promoted reaches the dashboard with no new",
    "# file; one that fails its checks leaves it on the last good version. Lakeleto must be running.",
    "#",
    "# To show one version for good, as a pack does, name it in the url in place of @latest:",
    "# <mart>/v<UTC timestamp>.parquet.",
    "#",
    ...bound,
    "#",
    "# The pane is the mart as a table. To chart it, write bar = { label_column = \"...\",",
    "# value_column = \"...\" } or line = { x_column = \"...\", y_column = \"...\" } in its place.",
    "#",
    `#   dagpane check ${file}    reads the mart once and says what is wrong`,
    `#   dagpane run ${file}      serves the dashboard at http://127.0.0.1:8787`,
    "#",
    "# dagpane needs the `http` feature to read a URL (cargo build --features http).",
  ];
  if (i.token) lines.push(...tokenLines());
  lines.push(
    "",
    "[app]",
    `title = ${tomlString(i.name)}`,
    `subtitle = ${tomlString("Lakeleto mart, @latest")}`,
    "",
    "[[source]]",
    'name = "mart"',
    `http = { url = ${tomlString(martExportUrl(i))}, format = "parquet", max_rows = ${maxRows}${i.token ? `, bearer_env = ${tomlString(TOKEN_ENV)}` : ""} }`,
    `refresh_secs = ${REFRESH_SECS}`,
    "",
    "[[cell]]",
    'name = "latest"',
    'from = "mart"',
    "",
    "[[pane]]",
    'cell = "latest"',
    `title = ${tomlString(i.name)}`,
    `table = { max_rows = ${TABLE_ROWS} }`,
    "",
  );
  return lines.join("\n");
}

/** What a manifest says of the token when the server wants one. */
function tokenLines(): string[] {
  return [
    "#",
    `# This Lakeleto wants a token: set ${TOKEN_ENV} to it before either command. dagpane sends`,
    "# it in an Authorization header; it is never written here. Over a network, dagpane sends a",
    "# token only over https.",
  ];
}

/** `text` as `# ` comment lines of at most about 96 characters. */
function wrapComment(text: string): string[] {
  const out: string[] = [];
  let line = "#";
  for (const word of oneLine(text).split(" ")) {
    if (line.length + 1 + word.length > 96 && line !== "#") { out.push(line); line = "#"; }
    line += " " + word;
  }
  out.push(line);
  return out;
}
