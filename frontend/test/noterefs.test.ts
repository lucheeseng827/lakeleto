// What a workspace's notes are about (src/noterefs.ts): what each is attached to and links to, so
// a column, a source, a saved query or another note can list them. `npm test` runs this.
import assert from "node:assert/strict";
import { test } from "node:test";
import { anchorFor, anchorsOf, noteIndex, withAnchor, withoutAnchor } from "../src/noterefs.ts";
import type { WsConnection, WsNote } from "../src/api.ts";

const note = (id: string, body_md = "", more: Record<string, unknown> = {}): WsNote => ({ id, title: id, body_md, created_at_ms: 1, updated_at_ms: 1, ...more });
const conn = (id: string, path: string): WsConnection => ({ id, label: id, path });
const ids = (ns: WsNote[] | undefined) => (ns ?? []).map((n) => n.id);
const same = (s: string) => s;

test("a note attached to a column shows beside it, by its source or by its path", () => {
  const ws = { connections: [conn("c1", "data/people.csv")], notes: [
    note("by-source", "", { anchors: [{ conn: "c1", column: "city" }] }),
    note("by-path", "", { anchors: [{ path: "data/people.csv", column: "city" }] }),
    note("whole", "", { anchors: [{ conn: "c1" }] }),
    note("elsewhere", "", { anchors: [{ path: "data/other.csv", column: "city" }] }),
  ] };
  const ix = noteIndex(ws, same);
  // The same table opened from its saved source, and from the Files panel.
  for (const d of [ix.dataset("c1", "data/people.csv"), ix.dataset(null, "data/people.csv")]) {
    assert.deepEqual(ids(d.columns.get("city")), ["by-source", "by-path"]);
    assert.deepEqual(ids(d.whole), ["whole"]);
  }
  assert.deepEqual(ids(ix.dataset(null, "data/other.csv").columns.get("city")), ["elsewhere"]);
  assert.deepEqual([...ix.dataset(null, "data/none.csv").columns.keys()], []);
});

test("a link in a note's text counts as much as an attachment, once for each note", () => {
  const ws = { connections: [conn("c1", "data/people.csv")], notes: [
    note("n1", "The [city](lakeleto:conn/c1#city) column of [people](lakeleto:conn/c1), see [q](lakeleto:query/q1) and [again](lakeleto:query/q1).", { anchors: [{ conn: "c1", column: "city" }] }),
    note("n2", "- after [n1](lakeleto:note/n1)\n\n> and **[the query](lakeleto:query/q1)**\n\n[file](lakeleto:table/data%2Fpeople.csv)"),
    note("n3", "`[not a link](lakeleto:query/q1)` and\n\n```\n[nor this](lakeleto:query/q1)\n```"),
  ] };
  const ix = noteIndex(ws, same);
  assert.deepEqual(ids(ix.queries.get("q1")), ["n1", "n2"]);
  assert.deepEqual(ids(ix.notes.get("n1")), ["n2"]);
  const d = ix.dataset("c1", "data/people.csv");
  assert.deepEqual(ids(d.columns.get("city")), ["n1"]);
  assert.deepEqual(ids(d.whole), ["n1", "n2"]);
  // A source in the sidebar lists every note about it or any of its columns.
  assert.deepEqual(ids(ix.sources.get("c1")), ["n1", "n2"]);
});

test("a note that links to itself is not among the notes that link to it", () => {
  const ix = noteIndex({ connections: [], notes: [note("n1", "[me](lakeleto:note/n1)")] }, same);
  assert.deepEqual(ids(ix.notes.get("n1")), []);
});

test("paths are compared with the workspace's variables filled in", () => {
  const resolve = (s: string) => s.replace("{{day}}", "2026-01-01");
  const ws = { connections: [conn("c1", "in/{{day}}.csv")], notes: [note("n", "", { anchors: [{ conn: "c1", column: "x" }] })] };
  assert.deepEqual(ids(noteIndex(ws, resolve).dataset(null, "in/2026-01-01.csv").columns.get("x")), ["n"]);
});

test("a column named like an object's own property is a column", () => {
  const ix = noteIndex({ connections: [], notes: [note("n", "", { anchors: [{ path: "a.csv", column: "constructor" }, { path: "a.csv", column: "__proto__" }] })] }, same);
  assert.deepEqual([...ix.dataset(null, "a.csv").columns.keys()].sort(), ["__proto__", "constructor"]);
  assert.equal(ix.dataset(null, "a.csv").columns.get("toString"), undefined);
});

test("attachments are read from a note anyone may have written", () => {
  const bad = [null, 3, "x", {}, { conn: 5 }, { conn: "" }, { column: "x" }, { path: "" }, { conn: "c1", column: 7 }, []];
  assert.deepEqual(anchorsOf(note("n", "", { anchors: [...bad, { conn: "c1", column: "ok", extra: 1 }] })), [{ conn: "c1", column: "ok" }]);
  for (const anchors of [undefined, null, "x", {}, 4]) assert.deepEqual(anchorsOf(note("n", "", { anchors })), []);
  noteIndex({ connections: [], notes: [note("n", "", { anchors: "nonsense" })] }, same);
});

test("a note is attached by the saved source, or by a plain path; never by an address", () => {
  const cs = [conn("c1", "postgres://ada:secret@db/x?table=t")];
  assert.deepEqual(anchorFor(cs, "c1", "postgres://ada:secret@db/x?table=t", "city"), { conn: "c1", column: "city" });
  assert.deepEqual(anchorFor(cs, null, "data/people.csv", "city"), { path: "data/people.csv", column: "city" });
  assert.deepEqual(anchorFor(cs, null, "data/people.csv"), { path: "data/people.csv" });
  // Opened without its source, but the same table: the source, so no address is written.
  assert.deepEqual(anchorFor(cs, null, "postgres://ada:secret@db/x?table=t", "city"), { conn: "c1", column: "city" });
  // A note is read by everyone the workspace is shared with, and an address can hold a password.
  for (const p of ["postgres://ada:secret@db/y", "s3://bucket/x.parquet", " s3://bucket/x", "sqlite:///tmp/x.db"]) {
    assert.equal(anchorFor(cs, null, p, "city"), null, p);
  }
  // A source that was deleted since: by path, under the same rule.
  assert.deepEqual(anchorFor([], "gone", "data/people.csv", "city"), { path: "data/people.csv", column: "city" });
});

test("attaching twice is once, and taking one off leaves the rest and the note's other fields", () => {
  const n = note("n", "", { anchors: [{ conn: "c1", column: "a" }], colour: "red" });
  const two = { ...n, ...withAnchor(n, { conn: "c1", column: "b" }) };
  assert.deepEqual(anchorsOf(two), [{ conn: "c1", column: "a" }, { conn: "c1", column: "b" }]);
  assert.deepEqual(withAnchor(two, { conn: "c1", column: "b" }), {});
  const one = { ...two, ...withoutAnchor(two, { conn: "c1", column: "a" }) };
  assert.deepEqual(anchorsOf(one), [{ conn: "c1", column: "b" }]);
  assert.equal(one.colour, "red");
  // An attachment of a kind a later app adds is not dropped by this one.
  const later = note("n", "", { anchors: [{ dashboard: "d1" }, { conn: "c1" }] });
  assert.deepEqual(withoutAnchor(later, { conn: "c1" }).anchors, [{ dashboard: "d1" }]);
  assert.deepEqual(withAnchor(later, { conn: "c2" }).anchors, [{ dashboard: "d1" }, { conn: "c1" }, { conn: "c2" }]);
});

test("typing in one note reads only that note again", () => {
  const notes = Array.from({ length: 400 }, (_, i) => note("n" + i, "[q](lakeleto:query/q1) *a ".repeat(400)));
  const conns = [conn("c", "a.csv")];
  noteIndex({ connections: conns, notes }, same);
  const started = Date.now();
  for (let i = 0; i < 20; i++) {
    notes[0] = { ...notes[0], body_md: notes[0].body_md + "x" };
    noteIndex({ connections: conns, notes: [...notes] }, same);
  }
  assert.ok(Date.now() - started < 1_000, `took ${Date.now() - started} ms`);
});

test("a note that shows a query's result is about that query", () => {
  const ix = noteIndex({ connections: [], notes: [note("n1", "```lakeleto query=q1\n```"), note("n2", "```lakeleto run=q1\n```")] }, same);
  assert.deepEqual(ids(ix.queries.get("q1")), ["n1"]);
});
