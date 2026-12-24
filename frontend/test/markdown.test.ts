// A note's Markdown, read into a tree (src/markdown.ts). A note is untrusted text: a bundle is a
// file someone sends, and on a shared server a note is opened by everyone the workspace is
// shared with, signed in. So the tree has no node that can carry markup or a script, and a link
// is one only to a scheme on a short list. `npm test` runs this in lakeleto-ci.yml.
import assert from "node:assert/strict";
import { test } from "node:test";
import { linkTarget, parseMarkdown, textOf, type Block, type Inline } from "../src/markdown.ts";

const text = (s: string): Inline => ({ t: "text", text: s });
const para = (...children: Inline[]): Block => ({ t: "para", children });
/** Every node of a tree, flattened, for "no such node anywhere" checks. */
function nodes(blocks: Block[]): (Block | Inline)[] {
  const out: (Block | Inline)[] = [];
  const walk = (xs: Inline[]) => { for (const x of xs) { out.push(x); if ("children" in x) walk(x.children); } };
  for (const b of blocks) {
    out.push(b);
    if (b.t === "list") b.items.forEach(walk);
    else if ("children" in b) walk(b.children);
  }
  return out;
}
const links = (src: string) => nodes(parseMarkdown(src)).filter((n) => n.t === "link") as Extract<Inline, { t: "link" }>[];

test("the blocks a note is made of", () => {
  const src = [
    "# Revenue by city", "", "What *this* shows, and **why** it `matters`.", "second line of it", "",
    "- one", "- two with `code`", "", "1. first", "2) second", "", "> a quoted line", "> and more", "",
    "---", "", "```sql", "SELECT *", "FROM t  -- kept as typed", "```", "", "###### small",
  ].join("\n");
  assert.deepEqual(parseMarkdown(src), [
    { t: "heading", level: 1, children: [text("Revenue by city")] },
    para(text("What "), { t: "em", children: [text("this")] }, text(" shows, and "), { t: "strong", children: [text("why")] }, text(" it "), { t: "code", text: "matters" }, text(". second line of it")),
    { t: "list", ordered: false, items: [[text("one")], [text("two with "), { t: "code", text: "code" }]] },
    { t: "list", ordered: true, items: [[text("first")], [text("second")]] },
    { t: "quote", children: [text("a quoted line and more")] },
    { t: "rule" },
    { t: "code", lang: "sql", text: "SELECT *\nFROM t  -- kept as typed" },
    { t: "heading", level: 6, children: [text("small")] },
  ] satisfies Block[]);
  assert.deepEqual(parseMarkdown(""), []);
  assert.deepEqual(parseMarkdown("\n\n  \n"), []);
  // An unclosed fence runs to the end: what is typed stays visible while it is being typed.
  assert.deepEqual(parseMarkdown("```\nstill typing"), [{ t: "code", lang: "", text: "still typing" }]);
});

test("marks that are not marks stay as they were typed", () => {
  assert.deepEqual(parseMarkdown("snake_case_name and 2 * 3 * 4"), [para(text("snake_case_name and 2 * 3 * 4"))]);
  assert.deepEqual(parseMarkdown("a \\*literal\\* star and a lone ` tick"), [para(text("a *literal* star and a lone ` tick"))]);
  assert.deepEqual(parseMarkdown("**unclosed and [no link]"), [para(text("**unclosed and [no link]"))]);
  assert.deepEqual(parseMarkdown("#hashtag is not a heading"), [para(text("#hashtag is not a heading"))]);
});

test("links into the workspace", () => {
  assert.deepEqual(linkTarget("lakeleto:query/q-tab-1a2b-x7"), { kind: "query", id: "q-tab-1a2b-x7" });
  assert.deepEqual(linkTarget("lakeleto:conn/conn-9"), { kind: "conn", id: "conn-9" });
  assert.deepEqual(linkTarget("lakeleto:conn/conn-9#city"), { kind: "conn", id: "conn-9", column: "city" });
  assert.deepEqual(linkTarget("lakeleto:conn/conn-9#unit%20price"), { kind: "conn", id: "conn-9", column: "unit price" });
  assert.deepEqual(linkTarget("lakeleto:note/n-3"), { kind: "note", id: "n-3" });
  assert.deepEqual(linkTarget("lakeleto:run/run-18f3"), { kind: "run", id: "run-18f3" });
  assert.deepEqual(linkTarget("lakeleto:table/sample-data/orders.csv"), { kind: "table", path: "sample-data/orders.csv" });
  assert.deepEqual(linkTarget("lakeleto:table/a%20b/c.parquet"), { kind: "table", path: "a b/c.parquet" });
  assert.deepEqual(linkTarget("LAKELETO:query/q1"), { kind: "query", id: "q1" });
  // A kind this app does not know, an id that is not one, or nothing after the kind: no link.
  for (const bad of ["lakeleto:", "lakeleto:query/", "lakeleto:query", "lakeleto:drop/x", "lakeleto:query/a/b", "lakeleto:note/<x>", "lakeleto:table/", "lakeleto:table/%E0%A4%A", "lakeleto://query/q1"]) {
    assert.equal(linkTarget(bad), null, bad);
  }
  const [l] = links("See [the *revenue* query](lakeleto:query/q1) for it.");
  assert.deepEqual(l.to, { kind: "query", id: "q1" });
  assert.equal(textOf(l.children), "the revenue query");
});

test("a link goes only to http, https or mailto; anything else is the text that was typed", () => {
  assert.deepEqual(linkTarget("https://example.com/a?b=c#d"), { kind: "web", href: "https://example.com/a?b=c#d" });
  assert.deepEqual(linkTarget("HTTP://Example.com"), { kind: "web", href: "http://example.com/" });
  assert.deepEqual(linkTarget("mailto:ada@example.com"), { kind: "web", href: "mailto:ada@example.com" });
  const hostile = [
    "javascript:alert(1)", "JaVaScRiPt:alert(1)", "  javascript:alert(1)", "\tjavascript:alert(1)", "java\tscript:alert(1)",
    "java\nscript:alert(1)", "\u0001javascript:alert(1)", "&#106;avascript:alert(1)", "&#x6A;avascript:alert(1)", "javascript&colon;alert(1)",
    "data:text/html,<script>alert(1)</script>", "DATA:text/html;base64,PHNjcmlwdD4=", "vbscript:msgbox(1)", "file:///etc/passwd",
    "blob:https://example.com/x", "ftp://example.com/x", "//example.com/x", "/v1/workspaces", "relative/page", "#frag", "", "about:blank",
    "ws://example.com", "intent://x", "chrome://settings",
  ];
  for (const href of hostile) {
    assert.equal(linkTarget(href), null, JSON.stringify(href));
    const src = `[click me](${href})`;
    const tree = parseMarkdown(src);
    assert.equal(links(src).length, 0, JSON.stringify(href));
    if (!/[\n]/.test(href)) assert.equal(textOf((tree[0] as { children: Inline[] }).children), src, "shown as typed: " + JSON.stringify(href));
  }
});

test("markup, scripts and images are text: the tree has nothing else to hold them in", () => {
  const src = [
    "<script>alert(document.cookie)</script>", "",
    "<img src=x onerror=alert(1)> and <a href=\"javascript:alert(1)\">x</a>", "",
    "![tracking pixel](https://evil.example/p.gif?who=reader)", "",
    "<iframe src=\"https://evil.example\"></iframe> &lt;b&gt; &#60;script&#62;", "",
    "```html", "<script>alert(2)</script>", "```",
  ].join("\n");
  const tree = parseMarkdown(src);
  const kinds = new Set(nodes(tree).map((n) => n.t));
  for (const k of kinds) assert.ok(["para", "text", "code"].includes(k), "an unexpected node: " + k);
  assert.equal(links(src).length, 0, "an image is not a link, and nothing is fetched for it");
  // Everything typed is still there to read, character for character.
  const shown = tree.map((b) => (b.t === "code" ? b.text : textOf((b as { children: Inline[] }).children))).join("\n");
  for (const piece of ["<script>alert(document.cookie)</script>", "<img src=x onerror=alert(1)>", "![tracking pixel](https://evil.example/p.gif?who=reader)", "&lt;b&gt; &#60;script&#62;", "<script>alert(2)</script>"]) {
    assert.ok(shown.includes(piece), piece);
  }
  // The only strings a link can carry are the ones `linkTarget` made.
  for (const l of links("[a](https://ok.example) [b](lakeleto:note/n1) [c](javascript:alert(1))")) {
    assert.ok(l.to.kind === "web" ? /^https:/.test(l.to.href) : l.to.kind === "note");
  }
});

test("no note makes the reader slow: a mark repeated fifty thousand times is read in one pass", () => {
  // A note is read again at every keystroke, and on a shared server one person's note is
  // opened by everyone. Each of these took seconds, or a minute, when a mark's closer was
  // looked for again from every opener.
  const n = 50_000;
  const cases: Record<string, string> = {
    "a heading and a long run of spaces": "# a" + " ".repeat(n) + "b",
    "an opening star at every word": "*a ".repeat(n),
    "an opening underscore at every word": "_a ".repeat(n),
    "brackets before one link": "[".repeat(n) + "](x",
    "links that never close": "[a](".repeat(n),
    "a link's address that never ends, over and over": "[a](" + "(".repeat(n),
    "stars and nothing else": "*".repeat(n),
    "a rule that is not one": "-" + " ".repeat(n) + "x",
    "a quote of quotes": ">".repeat(n),
    "ticks": "`a".repeat(n),
  };
  for (const [name, src] of Object.entries(cases)) {
    const started = Date.now();
    const tree = parseMarkdown(src);
    const took = Date.now() - started;
    assert.ok(took < 1_000, `${name}: ${took} ms`);
    assert.ok(tree.length > 0, name);
  }
  // And what such a note says is still all there.
  assert.equal(textOf((parseMarkdown("*a ".repeat(1000))[0] as { children: Inline[] }).children), "*a ".repeat(1000).trim());
});

test("a heading keeps its words and drops its closing marks", () => {
  const h = (src: string) => { const b = parseMarkdown(src)[0]; return b.t === "heading" ? [b.level, textOf(b.children)] : null; };
  assert.deepEqual(h("## Title ##"), [2, "Title"]);
  assert.deepEqual(h("# C# and F#"), [1, "C# and F#"], "a # that is part of a word stays");
  assert.deepEqual(h("###   spaced   "), [3, "spaced"]);
  assert.deepEqual(h("# "), null);
  assert.deepEqual(h("####### seven"), null);
});

test("a link to a table is to a path: an address with a scheme is not followed from a note", () => {
  // A note can come from anyone, and can label a link anything. A click must not make the
  // server open a database or a bucket the note's writer chose.
  assert.deepEqual(linkTarget("lakeleto:table/sample-data/orders.csv"), { kind: "table", path: "sample-data/orders.csv" });
  assert.deepEqual(linkTarget("lakeleto:table/C%3A%5Cdata%5Corders.csv"), { kind: "table", path: "C:\\data\\orders.csv" });
  for (const bad of ["lakeleto:table/postgres%3A%2F%2Fhost%2Fdb", "lakeleto:table/s3%3A%2F%2Fbucket%2Fa%20b.parquet", "lakeleto:table/mysql://h/db?table=t", "lakeleto:table/sqlite:///tmp/x.db", "lakeleto:table/http://example.com/x.csv", "lakeleto:table/FILE:///etc/passwd",
    // The same behind whitespace and control characters, which a URL parser would strip.
    "lakeleto:table/%20s3%3A%2F%2Fbucket%2Fx", "lakeleto:table/%09https%3A%2F%2F127.0.0.1%2Fx.csv", "lakeleto:table/%00%20postgres://h/db", "lakeleto:table/s%0A3://bucket/x", "lakeleto:table/%C2%A0s3://bucket/x"]) {
    assert.equal(linkTarget(bad), null, bad);
  }
});

test("a long or strange note is read without hanging", () => {
  const big = "*".repeat(20_000) + "[".repeat(20_000) + "`".repeat(9_999) + "\n" + "> ".repeat(5_000) + "\n" + "- x\n".repeat(5_000);
  const started = Date.now();
  const tree = parseMarkdown(big);
  assert.ok(Date.now() - started < 2_000, `took ${Date.now() - started} ms`);
  assert.ok(tree.length > 0);
});

test("a link the picker writes for a name with brackets in it is a link", () => {
  // `Insert link` escapes the brackets of a name: a note titled `Part](x)` is written so.
  const [l] = links("See [Part\\](x)](lakeleto:note/n1).");
  assert.deepEqual(l?.to, { kind: "note", id: "n1" });
  assert.equal(textOf(l.children), "Part](x)");
  assert.equal(links("[a\\\\](lakeleto:note/n1)").length, 1, "an escaped backslash does not escape the bracket after it");
  const started = Date.now();
  parseMarkdown("[a\\](".repeat(50_000));
  assert.ok(Date.now() - started < 1_000, `took ${Date.now() - started} ms`);
});

test("a live block is its line, and an unfinished one does not take the rest of the note", () => {
  assert.deepEqual(parseMarkdown("a\n```lakeleto query=q1 view=chart\n```\nb"), [para(text("a")), { t: "live", info: "query=q1 view=chart" }, para(text("b"))]);
  // Being typed: the fence is not closed yet, and what follows is still read.
  assert.deepEqual(parseMarkdown("```lakeleto query=q\n\n# After"), [{ t: "live", info: "query=q" }, { t: "heading", level: 1, children: [text("After")] }]);
  assert.deepEqual(parseMarkdown("```lakeleto-old\nx\n```"), [{ t: "code", lang: "lakeleto-old", text: "x" }]);
  const started = Date.now();
  assert.equal(parseMarkdown("```lakeleto query=q\n".repeat(20_000)).length, 20_000);
  assert.ok(Date.now() - started < 1_000, `took ${Date.now() - started} ms`);
});
