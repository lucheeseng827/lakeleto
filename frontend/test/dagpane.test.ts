// The dagpane manifest a saved query is opened in (src/dagpane.ts), under Node's test runner.
//
// test/fixtures/*.dagpane.toml are what it writes for two saved queries and a mart, held here byte
// for byte. The saved queries' passed `dagpane check` against a live Lakeleto serving those
// queries, with the workspace id the server minted put in for `ws-1`; the mart's, against a live
// Lakeleto serving a mart, with that mart's path and the server's port put in for
// `/srv/tables/marts/revenue` and 7979. After a deliberate change, rewrite them with
// UPDATE_FIXTURES=1 npm test, read the diff, and check them against dagpane again.
import assert from "node:assert/strict";
import { readFileSync, writeFileSync } from "node:fs";
import { test } from "node:test";
import {
  dagpaneManifest, exportUrl, manifestFileName, martDagpaneManifest, martExportUrl, martMaxRows, paneFor, tomlString,
  type DagpaneInput, type MartDagpaneInput,
} from "../src/dagpane.ts";

const col = (name: string, data_type: string) => ({ name, data_type, nullable: true });
const fixture = (name: string, text: string) => {
  const path = new URL(`./fixtures/${name}`, import.meta.url);
  if (process.env.UPDATE_FIXTURES) writeFileSync(path, text);
  assert.equal(text, readFileSync(path, "utf8"), `${name} changed: UPDATE_FIXTURES=1 npm test, then read the diff`);
};

const byCity: DagpaneInput = {
  base: "http://127.0.0.1:7979/",
  workspaceId: "ws-1",
  queryId: "q-revenue",
  name: "revenue by city",
  chart: { kind: "bar", x: "city", y: "revenue" },
  columns: [col("city", "Utf8"), col("orders", "Int64"), col("revenue", "Float64")],
  token: false,
};

const weekly: DagpaneInput = {
  base: "http://127.0.0.1:7979",
  workspaceId: "ws-1",
  queryId: "q-weekly",
  name: "orders by week",
  chart: { kind: "line", x: "week", y: "orders" },
  columns: [col("week", "Date32"), col("orders", "Int64")],
  token: true,
};

test("a bar chart is a bar pane over the query's live export", () => {
  fixture("revenue-by-city.dagpane.toml", dagpaneManifest(byCity));
});

test("a line over dates is a line pane, its points sorted by x; a token is named, never written", () => {
  const text = dagpaneManifest(weekly);
  fixture("orders-by-week.dagpane.toml", text);
  assert.match(text, /bearer_env = "LAKELETO_TOKEN"/);
  assert.match(text, /\[\[cell\.step\]\]\nsort = \{ column = "week" \}/);
});

test("the export URL is the saved query's, its ids encoded, in Parquet", () => {
  assert.equal(
    exportUrl({ base: "https://lake.example.com/", workspaceId: "w 1", queryId: "q/2" }),
    "https://lake.example.com/v1/workspaces/w%201/queries/q%2F2/export?fmt=parquet",
  );
});

test("what dagpane cannot draw is the result as a table, and the manifest says why", () => {
  const cols = [col("a", "Float64"), col("b", "Float64"), col("s", "Utf8")];
  for (const kind of ["scatter", "histogram"] as const) {
    const p = paneFor({ kind, x: "a", y: "b" }, cols);
    assert.equal(p.pane, "table = { max_rows = 100 }");
    assert.match(p.note!, new RegExp(`is a ${kind}, which dagpane does not draw`));
  }
  assert.match(paneFor(null, cols).note!, /has no chart/);
  const gone = paneFor({ kind: "bar", x: "city", y: "n" }, cols);
  assert.equal(gone.pane, "table = { max_rows = 100 }");
  assert.match(gone.note!, /\(city, n\) are not in the query's result/);
  // A line over text: bars, in the result's order, and no sort step.
  const text = paneFor({ kind: "line", x: "s", y: "a" }, cols);
  assert.equal(text.pane, 'bar = { label_column = "s", value_column = "a" }');
  assert.equal(text.sortBy, undefined);
  assert.match(text.note!, /only over numbers, dates and times/);
  // A line over a number or a timestamp: a line.
  assert.equal(paneFor({ kind: "line", x: "a", y: "b" }, cols).sortBy, "a");
  const ts = [col("at", "Timestamp(Nanosecond, None)"), col("v", "Int64")];
  assert.equal(paneFor({ kind: "line", x: "at", y: "v" }, ts).pane, 'line = { x_column = "at", y_column = "v" }');
});

test("names are TOML strings and one-line comments, whatever they hold", () => {
  assert.equal(tomlString('say "hi"\\now'), '"say \\"hi\\"\\\\now"');
  assert.equal(tomlString("a\nb\tc\u0001"), '"a\\nb\\tc\\u0001"');
  assert.equal(tomlString("café ☕"), '"café ☕"');
  const odd = dagpaneManifest({
    ...byCity,
    name: 'Q3 "final"\n# not a comment',
    chart: { kind: "bar", x: 'the "city"', y: "user.revenue" },
    columns: [col('the "city"', "Utf8"), col("user.revenue", "Float64")],
  });
  assert.match(odd, /^title = "Q3 \\"final\\"\\n# not a comment"$/m);
  assert.match(odd, /^bar = \{ label_column = "the \\"city\\"", value_column = "user\.revenue" \}$/m);
  // The name's newline is a space in the comment, not a line of TOML.
  assert.ok(!/^# not a comment/m.test(odd));
  // Nor does any other control character reach a comment, where TOML forbids it.
  const ctl = dagpaneManifest({ ...byCity, name: "a\u000bb\u0000c\u007fd" });
  for (const line of ctl.split("\n").filter((l) => l.startsWith("#"))) {
    assert.ok(!/[\u0000-\u0008\u000b-\u001f\u007f]/.test(line), JSON.stringify(line));
  }
  assert.match(ctl, /^title = "a\\u000bb\\u0000c\\u007fd"$/m);
  assert.equal(manifestFileName('Q3 "final"\n# not a comment'), "Q3-final-not-a-comment.dagpane.toml");
  assert.equal(manifestFileName("///"), "lakeleto-query.dagpane.toml");
});

const revenue: MartDagpaneInput = {
  base: "http://127.0.0.1:7979/",
  mart: "/srv/tables/marts/revenue",
  name: "revenue",
  token: true,
  exportRows: 1_000_000,
};

test("a mart is a table pane over its @latest, held under the export's most rows; a token is named, never written", () => {
  const text = martDagpaneManifest(revenue);
  fixture("revenue.mart.dagpane.toml", text);
  assert.match(text, /^http = \{ url = "http:\/\/127\.0\.0\.1:7979\/v1\/export\?fmt=parquet&path=%2Fsrv%2Ftables%2Fmarts%2Frevenue%40latest", format = "parquet", max_rows = 999999, bearer_env = "LAKELETO_TOKEN" \}$/m);
  assert.match(text, /^table = \{ max_rows = 100 \}$/m);
  const open = martDagpaneManifest({ ...revenue, token: false });
  assert.ok(!open.includes("LAKELETO_TOKEN"));
  assert.match(open, /format = "parquet", max_rows = 999999 \}$/m);
});

test("a mart's export URL reads <mart>@latest, its path encoded, whatever its slashes", () => {
  assert.equal(
    martExportUrl({ base: "https://lake.example.com", mart: "tables/marts/rev & co/" }),
    "https://lake.example.com/v1/export?fmt=parquet&path=tables%2Fmarts%2Frev%20%26%20co%40latest",
  );
  assert.equal(
    martExportUrl({ base: "http://h:1//", mart: "C:\\tables\\revenue" }),
    "http://h:1/v1/export?fmt=parquet&path=C%3A%5Ctables%5Crevenue%40latest",
  );
});

test("a mart named from the server's --root keeps its relative name, the mart that is the root included", () => {
  // As `GET /v1/mart` names a mart under `--root` (protocol 1.12); tests/marts.rs asks these URLs.
  assert.equal(
    martExportUrl({ base: "http://127.0.0.1:7979", mart: "marts/orders" }),
    "http://127.0.0.1:7979/v1/export?fmt=parquet&path=marts%2Forders%40latest",
  );
  assert.equal(
    martExportUrl({ base: "http://127.0.0.1:7979", mart: "." }),
    "http://127.0.0.1:7979/v1/export?fmt=parquet&path=.%40latest",
  );
});

test("a mart's source takes one row under the export's most, so a cut-off export is refused", () => {
  assert.equal(martMaxRows(1_000_000), 999_999);
  assert.equal(martMaxRows(250), 249);
  // dagpane takes no max_rows under 1.
  assert.equal(martMaxRows(1), 1);
  assert.match(martDagpaneManifest({ ...revenue, exportRows: 250 }), /max_rows = 249, /);
  assert.match(martDagpaneManifest({ ...revenue, exportRows: 250 }), /one under the 250 rows this Lakeleto exports at most/);
});

test("a mart's manifest is named for it, and its name is TOML wherever it goes", () => {
  assert.equal(manifestFileName("revenue", "lakeleto-mart"), "revenue.dagpane.toml");
  assert.equal(manifestFileName("☕", "lakeleto-mart"), "lakeleto-mart.dagpane.toml");
  const odd = martDagpaneManifest({ ...revenue, name: 'rev "q3"\n# not a comment' });
  assert.match(odd, /^title = "rev \\"q3\\"\\n# not a comment"$/m);
  assert.ok(!/^# not a comment/m.test(odd));
});
