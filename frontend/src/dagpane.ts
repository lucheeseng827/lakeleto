// dagpane — a dagpane dashboard manifest for a saved query and its chart (0.6, ADR-0003 item d,
// "Open in dagpane"). Lakeleto answers one question at a time; a dashboard keeps answering it.
// The manifest reads the query's live result from Lakeleto's saved-query export, so each refresh
// runs the query again and an edit to the saved query reaches the dashboard without a new file.
//
// Plain text out, no dependency and no React (chartmath.ts has none either): test/dagpane.test.ts runs it under Node, and its
// output is held to a fixture that `dagpane check` reads against a live server.
import type { Column } from "./api";
// The extension is written out so Node, which runs the tests without a bundler, finds the file.
import { chartFits, scaleOf, type ChartSpec } from "./chartmath.ts";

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

/** The manifest's file name: the query's name as letters, digits, `-` and `_`. */
export function manifestFileName(name: string): string {
  const stem = name.replace(/[^A-Za-z0-9_-]+/g, "-").replace(/^-+|-+$/g, "").slice(0, 80);
  return (stem || "lakeleto-query") + ".dagpane.toml";
}

/** The saved query's export URL, which the manifest reads: Parquet, so the columns keep types. */
export function exportUrl(i: Pick<DagpaneInput, "base" | "workspaceId" | "queryId">): string {
  return `${i.base.replace(/\/+$/, "")}/v1/workspaces/${encodeURIComponent(i.workspaceId)}/queries/${encodeURIComponent(i.queryId)}/export?fmt=parquet`;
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
  if (i.token) {
    lines.push(
      "#",
      `# This Lakeleto wants a token: set ${TOKEN_ENV} to it before either command. dagpane sends`,
      "# it in an Authorization header; it is never written here. Over a network, dagpane sends a",
      "# token only over https.",
    );
  }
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
