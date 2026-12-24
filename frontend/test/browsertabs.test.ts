// Which tabs a workspace opens on when some were kept in this browser (src/browsertabs.ts): the
// server refused to take them, as it does from a person who may read but not write.
import assert from "node:assert/strict";
import { test } from "node:test";
import { browserTabsKey, packTabs, tabsToOpen } from "../src/browsertabs.ts";
import type { WsTab } from "../src/api.ts";

const tab = (id: string): WsTab => ({ id, kind: "connection", ref_id: "", view: { sql: id } });
const ids = (ts: WsTab[]) => ts.map((t) => t.id);

test("tabs a refused save left in the browser come back on reopening, over the server's older set", () => {
  // The server holds [A] at version 5. A save of [A, B] naming 5 was refused.
  const kept = packTabs([tab("A"), tab("B")], 5);
  const r = tabsToOpen({ tabs: [tab("A")], updated_at_ms: 5 }, kept, []);
  assert.deepEqual(ids(r.tabs), ["A", "B"]);
  assert.equal(r.defaults, false);
});

test("a set the server took later supersedes the browser's copy", () => {
  const kept = packTabs([tab("A"), tab("B")], 5);
  assert.deepEqual(ids(tabsToOpen({ tabs: [tab("C")], updated_at_ms: 9 }, kept, []).tabs), ["C"]);
});

test("a person who never saved opens on what the browser kept, else on the document's tabs", () => {
  const never = { tabs: null, updated_at_ms: 0 };
  assert.deepEqual(ids(tabsToOpen(never, packTabs([tab("B")], 0), [tab("doc")]).tabs), ["B"]);
  assert.deepEqual(ids(tabsToOpen(never, null, [tab("doc")]).tabs), ["doc"]);
  assert.equal(tabsToOpen(never, null, []).defaults, true, "a first open may start on a file");
});

test("every tab closed stays closed: no default tab is opened for a saved empty set", () => {
  assert.deepEqual(tabsToOpen({ tabs: [], updated_at_ms: 7 }, null, [tab("doc")]), { tabs: [], defaults: false, mode: "own", at: 7 });
  // Also when the closing is what the server refused.
  assert.deepEqual(tabsToOpen({ tabs: [tab("A")], updated_at_ms: 7 }, packTabs([], 7), []), { tabs: [], defaults: false, mode: "own", at: 7 });
});

test("a server that keeps no tabs per person: the document's, when this browser holds none", () => {
  assert.deepEqual(tabsToOpen(null, null, [tab("doc")]), { tabs: [tab("doc")], defaults: true, mode: "doc", at: 0 });
  assert.equal(tabsToOpen(null, "nonsense", []).mode, "doc");
});

test("private tabs stay private when the server stops keeping them: never into the document", () => {
  // The server took this person's tabs until its route went (a far server put back to an older
  // one). Opening again, they come from this browser and are kept there: "doc" would put a
  // draft's SQL in the document everyone reads, at the next save.
  const r = tabsToOpen(null, packTabs([tab("draft")], 5), [tab("doc")]);
  assert.deepEqual(r, { tabs: [tab("draft")], defaults: false, mode: "browser", at: 5 });
  assert.equal(tabsToOpen({ tabs: [], updated_at_ms: 5 }, null, []).mode, "own");
});

test("tabs in the browser are one person's: another caller has another key, or none", () => {
  const key = (caller?: string, ee?: boolean) => browserTabsKey({ caller, ee }, "ws-1");
  assert.notEqual(key("acme/alice", true), key("acme/vera", true));
  assert.notEqual(key("acme/alice", true), key("globex/alice", true));
  // No two pairs of caller and workspace share a key, whatever is in the names.
  assert.notEqual(browserTabsKey({ caller: "a.b" }, "c"), browserTabsKey({ caller: "a" }, "b.c"));
  // A plane that does not say who is calling: nothing is kept that the next person could read.
  assert.equal(key(undefined, true), null);
  // A server that tells no caller from another keeps one set for everyone, and so does this.
  assert.equal(typeof key(undefined, undefined), "string");
  assert.notEqual(key(undefined, undefined), key("", true));
});

test("a stored value that is not one of these is ignored", () => {
  for (const bad of ["", "nonsense", "[]", "{}", '{"at":"5","tabs":[]}', '{"at":5}', "null"]) {
    assert.deepEqual(ids(tabsToOpen({ tabs: [tab("A")], updated_at_ms: 5 }, bad, []).tabs), ["A"], bad);
  }
});
