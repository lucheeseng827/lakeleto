// What the app does when a workspace save is refused because someone else saved first
// (src/wsmerge.ts; protocol 1.15's `409`). The rule under test is the one N0 exists for: a
// refused save never ends in one writer's work replacing the other's. `npm test` runs this in
// lakeleto-ci.yml.
import assert from "node:assert/strict";
import { test } from "node:test";
import type { Workspace, WsConnection, WsSavedQuery, WsTab } from "../src/api.ts";
import { mergeWorkspace, retryDelay, sameItem, GIVE_UP_AFTER } from "../src/wsmerge.ts";

const conn = (id: string, o: Partial<WsConnection> = {}): WsConnection => ({ id, label: id, path: `/data/${id}.parquet`, ...o });
const query = (id: string, sql = "SELECT 1", o: Partial<WsSavedQuery> = {}): WsSavedQuery => ({ id, name: id, sql, ...o });
const tab = (id: string, sql = "SELECT * FROM t"): WsTab => ({ id, kind: "connection", ref_id: "", view: { v: 1, path: `/data/${id}.parquet`, sql } });
const doc = (o: Partial<Workspace> = {}): Workspace => ({
  id: "ws-1", name: "shared", created_at_ms: 1, updated_at_ms: 10, connections: [], saved_queries: [], tabs: [], ...o,
});
const ids = (xs: { id: string }[]) => xs.map((x) => x.id);

test("the walk that lost eight tabs: tabs added elsewhere stay, and so do mine", () => {
  // The app has the workspace open with one tab. Something else (the API, a second window) adds
  // eight. The app then saves a ninth of its own, holding the old version, and is refused.
  const base = doc({ tabs: [tab("t0")] });
  const theirs = doc({ updated_at_ms: 20, tabs: [tab("t0"), ...Array.from({ length: 8 }, (_, i) => tab(`api${i}`))] });
  const mine = doc({ tabs: [tab("t0"), tab("mine")] });
  const m = mergeWorkspace(base, mine, theirs);
  assert.deepEqual(ids(m.doc.tabs), ["t0", "api0", "api1", "api2", "api3", "api4", "api5", "api6", "api7", "mine"]);
  assert.equal(m.doc.updated_at_ms, 20, "the merge sits on the version it was handed");
  assert.equal(m.toSave, true, "my tab is not on the server yet");
  assert.equal(m.incoming, true, "the screen gains their tabs");
  assert.deepEqual(m.clashes, []);
});

test("nothing of mine to carry: the result is theirs, and there is nothing to save", () => {
  const base = doc({ connections: [conn("a")] });
  const theirs = doc({ updated_at_ms: 20, name: "renamed", connections: [conn("a"), conn("b")], saved_queries: [query("q")] });
  const m = mergeWorkspace(base, base, theirs);
  assert.deepEqual(m.doc, theirs);
  assert.equal(m.toSave, false);
  assert.equal(m.incoming, true);
});

test("nothing of theirs but the version: the result is mine on their version", () => {
  const base = doc({ connections: [conn("a")] });
  const mine = doc({ connections: [conn("a", { label: "renamed" })], saved_queries: [query("q")] });
  const m = mergeWorkspace(base, mine, doc({ updated_at_ms: 20, connections: [conn("a")] }));
  assert.equal(m.doc.connections[0].label, "renamed");
  assert.deepEqual(ids(m.doc.saved_queries), ["q"]);
  assert.equal(m.doc.updated_at_ms, 20);
  assert.equal(m.toSave, true);
  assert.equal(m.incoming, false, "nothing on screen changes");
});

test("each side's changes to different items are both kept", () => {
  const base = doc({ connections: [conn("a"), conn("b")], saved_queries: [query("q1"), query("q2")] });
  const mine = doc({ connections: [conn("a", { label: "mine" }), conn("b")], saved_queries: [query("q1"), query("q2")] });
  const theirs = doc({ updated_at_ms: 20, connections: [conn("a"), conn("b")], saved_queries: [query("q1"), query("q2", "SELECT 2")] });
  const m = mergeWorkspace(base, mine, theirs);
  assert.equal(m.doc.connections[0].label, "mine");
  assert.equal(m.doc.saved_queries[1].sql, "SELECT 2");
  assert.deepEqual(m.clashes, []);
});

test("both changed one item: mine is kept, and the clash is named so the app can say so", () => {
  const base = doc({ saved_queries: [query("q1", "SELECT 1", { name: "revenue" })] });
  const mine = doc({ saved_queries: [query("q1", "SELECT mine", { name: "revenue" })] });
  const theirs = doc({ updated_at_ms: 20, saved_queries: [query("q1", "SELECT theirs", { name: "revenue" })] });
  const m = mergeWorkspace(base, mine, theirs);
  assert.equal(m.doc.saved_queries[0].sql, "SELECT mine");
  assert.deepEqual(m.clashes, ["query “revenue”"]);
  // The same edit on both sides is no clash.
  const same = mergeWorkspace(base, mine, doc({ updated_at_ms: 20, saved_queries: mine.saved_queries }));
  assert.deepEqual(same.clashes, []);
  assert.equal(same.toSave, false);
});

test("a removal holds unless the other side edited what was removed", () => {
  const base = doc({ connections: [conn("keep"), conn("gone"), conn("edited")], tabs: [tab("t1"), tab("t2")] });
  // I remove `gone` and `edited`, and close t1. They edit `edited`, and close t2.
  const mine = doc({ connections: [conn("keep")], tabs: [tab("t2")] });
  const theirs = doc({ updated_at_ms: 20, connections: [conn("keep"), conn("gone"), conn("edited", { label: "theirs" })], tabs: [tab("t1")] });
  const m = mergeWorkspace(base, mine, theirs);
  assert.deepEqual(ids(m.doc.connections), ["keep", "edited"], "their edit outlives my removal; my other removal holds");
  assert.equal(m.doc.connections[1].label, "theirs");
  assert.deepEqual(ids(m.doc.tabs), [], "each side's closed tab stays closed");
  // And the other way: they removed what I edited, so my edit stays.
  const back = mergeWorkspace(base, doc({ connections: [conn("keep"), conn("gone", { label: "mine" }), conn("edited")], tabs: base.tabs }),
    doc({ updated_at_ms: 20, connections: [conn("keep"), conn("edited")], tabs: base.tabs }));
  assert.deepEqual(ids(back.doc.connections), ["keep", "edited", "gone"]);
  assert.equal(back.doc.connections[2].label, "mine");
});

test("the name and the variables merge like everything else", () => {
  const base = doc({ name: "shared", variables: [{ key: "city", value: "London" }, { key: "year", value: "2025" }] });
  const mine = doc({ name: "shared", variables: [{ key: "city", value: "Paris" }, { key: "year", value: "2025" }] });
  const theirs = doc({ updated_at_ms: 20, name: "theirs", variables: [{ key: "city", value: "London" }, { key: "year", value: "2026" }, { key: "new", value: "1" }] });
  const m = mergeWorkspace(base, mine, theirs);
  assert.equal(m.doc.name, "theirs", "I did not rename it, so their name stands");
  assert.deepEqual(m.doc.variables, [{ key: "city", value: "Paris" }, { key: "year", value: "2026" }, { key: "new", value: "1" }]);
  assert.equal(mergeWorkspace(base, { ...mine, name: "mine" }, theirs).doc.name, "mine");
  // No variables at all stays "no variables", as the server writes it.
  assert.equal(mergeWorkspace(doc(), doc(), doc({ updated_at_ms: 20 })).doc.variables, undefined);
});

test("an item is the same whatever order its keys come in, and whether a false or empty field is written", () => {
  // The server writes a document's keys in its own order and leaves out `false` and absent
  // fields; the app writes them as it built them. Neither is a change.
  assert.equal(sameItem({ id: "a", label: "x", pinned: false, description: null }, { label: "x", id: "a" }), true);
  assert.equal(sameItem({ view: { sort: null, sql: "s", filters: {} } }, { view: { filters: {}, sql: "s", flatten: undefined } }), true);
  assert.equal(sameItem({ id: "a", pinned: true }, { id: "a" }), false);
  assert.equal(sameItem({ id: "a", tags: [1, 2] }, { id: "a", tags: [2, 1] }), false);
  const base = doc({ connections: [conn("a")] });
  const theirs = doc({ updated_at_ms: 20, connections: [{ path: "/data/a.parquet", label: "a", id: "a", pinned: false }] });
  const m = mergeWorkspace(base, doc({ connections: [conn("a", { label: "mine" })] }), theirs);
  assert.deepEqual(m.clashes, [], "their copy only looks different");
});

/** A server holding one workspace under compare-and-set, as `PUT` with `If-Match` behaves. */
function server(start: Workspace) {
  let current = start;
  return {
    get: () => current,
    put(d: Workspace, version: number): { ok: true; saved: Workspace } | { ok: false; current: Workspace } {
      if (version !== current.updated_at_ms) return { ok: false, current };
      current = { ...d, updated_at_ms: current.updated_at_ms + 1 };
      return { ok: true, saved: current };
    },
  };
}
/** A client as the app is: the last document it synced, and the one on screen. */
function client(s: ReturnType<typeof server>) {
  const c = {
    base: s.get(), mine: s.get(), puts: 0,
    /** Save until taken, merging on each refusal. Returns how many requests it took. */
    sync(): number {
      for (let tries = 1; ; tries++) {
        assert.ok(tries <= GIVE_UP_AFTER, "a client must not ping-pong");
        if (sameItem(c.mine, c.base)) return tries - 1;
        c.puts++;
        const r = s.put(c.mine, c.base.updated_at_ms);
        if (r.ok) { c.base = r.saved; c.mine = r.saved; return tries; }
        const m = mergeWorkspace(c.base, c.mine, r.current);
        c.base = r.current; c.mine = m.doc;
        if (!m.toSave) return tries;
      }
    },
  };
  return c;
}

test("two apps on one workspace, taking turns, settle: every change survives and the saving stops", () => {
  const s = server(doc());
  const a = client(s), b = client(s);
  for (let round = 0; round < 6; round++) {
    a.mine = { ...a.mine, tabs: [...a.mine.tabs, tab(`a${round}`)] };
    assert.ok(a.sync() <= 2, "a refused save is one merge and one more save");
    b.mine = { ...b.mine, saved_queries: [...b.mine.saved_queries, query(`b${round}`)] };
    assert.ok(b.sync() <= 2);
  }
  // One more look each, with nothing new to say, and both hold what the server holds.
  a.mine = { ...a.mine, name: "done" }; a.sync();
  b.mine = { ...b.mine, connections: [conn("last")] }; b.sync();
  a.mine = { ...a.mine, variables: [{ key: "k", value: "v" }] }; a.sync();
  const end = s.get();
  assert.deepEqual(ids(end.tabs), ["a0", "a1", "a2", "a3", "a4", "a5"]);
  assert.deepEqual(ids(end.saved_queries), ["b0", "b1", "b2", "b3", "b4", "b5"]);
  assert.equal(end.name, "done");
  assert.deepEqual(ids(end.connections), ["last"]);
  assert.ok(sameItem(a.mine, end));
  // With nothing left to save, neither sends anything more: an app only talks when it has a
  // change, so b learns of a's last save at its own next one.
  const before = a.puts + b.puts;
  assert.equal(a.sync(), 0); assert.equal(b.sync(), 0);
  assert.equal(a.puts + b.puts, before);
  b.mine = { ...b.mine, tabs: [...b.mine.tabs, tab("b-last")] }; b.sync();
  assert.ok(sameItem(b.mine, s.get()), "and then holds everything");
  assert.deepEqual(b.mine.variables, [{ key: "k", value: "v" }]);
});

test("a save refused again and again waits longer each time, then gives up out loud", () => {
  assert.equal(retryDelay(0), 0, "the first merge saves at once");
  assert.ok(retryDelay(1) > 0);
  for (let n = 1; n < GIVE_UP_AFTER; n++) assert.ok(retryDelay(n + 1) >= retryDelay(n), `refusal ${n}`);
  assert.ok(retryDelay(GIVE_UP_AFTER - 1) <= 10_000, "never more than a few seconds between tries");
});

test("a person's own tabs, from two windows, merge as a workspace's tabs do", async () => {
  const { mergeTabs } = await import("../src/wsmerge.ts");
  const base = [tab("t0"), tab("t1")];
  // This window edits t0 and opens `mine`; the other closed t1 and opened eight.
  const mine = [tab("t0", "SELECT mine"), tab("t1"), tab("mine")];
  const theirs = [tab("t0"), ...Array.from({ length: 8 }, (_, i) => tab(`w${i}`))];
  const m = mergeTabs(base, mine, theirs);
  assert.deepEqual(ids(m.value), ["t0", "w0", "w1", "w2", "w3", "w4", "w5", "w6", "w7", "mine"]);
  assert.equal((m.value[0].view as { sql: string }).sql, "SELECT mine");
  assert.equal(m.toSave, true); assert.equal(m.incoming, true);
  // Never saved on the server (an empty base and theirs): mine, all of it, is what is saved.
  const first = mergeTabs([], mine, []);
  assert.deepEqual(first.value, mine);
  assert.equal(first.toSave, true); assert.equal(first.incoming, false);
  // Both windows closed everything: nothing to say, nothing to save.
  const closed = mergeTabs(base, [], []);
  assert.deepEqual(closed.value, []);
  assert.equal(closed.toSave, false);
});

test("notes merge like every other list, and a workspace with none on either side gains no key", () => {
  const note = (id: string, body = "", o: Record<string, unknown> = {}) => ({ id, title: id, body_md: body, created_at_ms: 1, updated_at_ms: 1, ...o });
  const base = doc({ notes: [note("n1", "as it was"), note("n2")] });
  // I rewrite n1 and add `mine`; they delete n2 and add `theirs`.
  const mine = doc({ notes: [note("n1", "my rewrite"), note("n2"), note("mine")] });
  const theirs = doc({ updated_at_ms: 20, notes: [note("n1", "as it was"), note("theirs")] });
  const m = mergeWorkspace(base, mine, theirs);
  assert.deepEqual(ids(m.doc.notes!), ["n1", "theirs", "mine"]);
  assert.equal(m.doc.notes![0].body_md, "my rewrite");
  assert.equal(m.toSave, true); assert.equal(m.incoming, true);
  assert.deepEqual(m.clashes, []);
  // Both rewrote one note: mine is kept, and it is named.
  const clash = mergeWorkspace(base, mine, doc({ updated_at_ms: 20, notes: [note("n1", "their rewrite"), note("n2")] }));
  assert.equal(clash.doc.notes![0].body_md, "my rewrite");
  assert.deepEqual(clash.clashes, ["note “n1” (the other version is kept beside it)"]);
  assert.equal(clash.doc.notes!.find((n) => n.id === "n1~other")!.body_md, "their rewrite");
  // A note added on one side only is a change to save, or to show.
  assert.equal(mergeWorkspace(doc(), doc({ notes: [note("a")] }), doc({ updated_at_ms: 20 })).toSave, true);
  assert.equal(mergeWorkspace(doc(), doc(), doc({ updated_at_ms: 20, notes: [note("a")] })).incoming, true);
  // A field of a note this app does not name comes through a merge.
  const kept = mergeWorkspace(doc(), doc(), doc({ updated_at_ms: 20, notes: [note("a", "", { anchors: [{ conn: "c1" }] })] }));
  assert.deepEqual(kept.doc.notes![0].anchors, [{ conn: "c1" }]);
  // Neither side knows of notes (a server from before them): the document gains no `notes` key.
  assert.equal("notes" in mergeWorkspace(doc(), doc(), doc({ updated_at_ms: 20 })).doc, false);
  // I removed the last note: an empty list, which is what tells the server to remove them.
  assert.deepEqual(mergeWorkspace(base, doc({ notes: [] }), doc({ updated_at_ms: 20, notes: base.notes })).doc.notes, []);
});

test("two people in one note: neither's text is lost, and it does not pile up", () => {
  const note = (id: string, body: string, title = "plan") => ({ id, title, body_md: body, created_at_ms: 1, updated_at_ms: 1 });
  const body = (w: Workspace, id: string) => (w.notes || []).find((n) => n.id === id)?.body_md;
  // One refused save: mine stays where I am typing, theirs is kept beside it and both are named.
  const base = doc({ notes: [note("n1", "as it was")] });
  const m = mergeWorkspace(base, doc({ notes: [note("n1", "B's paragraph")] }), doc({ updated_at_ms: 20, notes: [note("n1", "A's paragraph")] }));
  assert.equal(body(m.doc, "n1"), "B's paragraph");
  assert.equal(body(m.doc, "n1~other"), "A's paragraph");
  assert.equal(m.doc.notes!.find((n) => n.id === "n1~other")!.title, "plan (other version)");
  assert.equal(m.doc.notes!.length, 2);
  assert.deepEqual(m.clashes, ["note “plan” (the other version is kept beside it)"]);

  // The whole exchange, through a server: A saves, B saves over it, A comes back.
  const s = server(doc({ notes: [note("n1", "as it was")] }));
  const a = client(s), b = client(s);
  const type = (c: ReturnType<typeof client>, text: string) => { c.mine = { ...c.mine, notes: (c.mine.notes || []).map((n) => (n.id === "n1" ? { ...n, body_md: text } : n)) }; };
  type(a, "A wrote this"); a.sync();
  type(b, "B wrote this"); b.sync();
  // B's save was refused and merged. What A wrote is still on the server.
  const held = () => (s.get().notes || []).map((n) => n.body_md);
  assert.ok(held().includes("A wrote this") && held().includes("B wrote this"), held().join(" | "));
  // A, who was never told, changes something else and syncs: A is handed both.
  a.mine = { ...a.mine, name: "renamed by A" }; a.sync();
  const aSees = (a.mine.notes || []).map((n) => n.body_md);
  assert.ok(aSees.includes("A wrote this") && aSees.includes("B wrote this"), "A can still read what A wrote: " + aSees.join(" | "));

  // Both keep typing in it, turn after turn: one other version, never a pile of them.
  for (let round = 0; round < 6; round++) {
    type(a, `A, round ${round}`); a.sync();
    type(b, `B, round ${round}`); b.sync();
    assert.ok((s.get().notes || []).length <= 2, `round ${round}: ${(s.get().notes || []).map((n) => n.id)}`);
    const now = held();
    assert.ok(now.includes(`B, round ${round}`) && now.includes(`A, round ${round}`), `round ${round}: ${now.join(" | ")}`);
  }
  // They stop. One more look each and both hold the same two notes, and nothing more is sent.
  a.mine = { ...a.mine, name: "done" }; a.sync();
  b.mine = { ...b.mine, variables: [{ key: "k", value: "v" }] }; b.sync();
  a.mine = { ...a.mine, connections: [conn("c")] }; a.sync();
  assert.ok(sameItem(a.mine.notes, s.get().notes));
  assert.deepEqual(ids(s.get().notes!).sort(), ["n1", "n1~other"]);
  // An other version is itself a note: changed on both sides it keeps mine, and gets no copy.
  const c = mergeWorkspace(doc({ notes: [note("n1~other", "x")] }), doc({ notes: [note("n1~other", "mine")] }), doc({ updated_at_ms: 20, notes: [note("n1~other", "theirs")] }));
  assert.deepEqual(ids(c.doc.notes!), ["n1~other"]);
  assert.equal(body(c.doc, "n1~other"), "mine");
});
