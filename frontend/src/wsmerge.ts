// What the app does with a workspace save the server refused (protocol 1.15: a `PUT` whose
// `If-Match` names a version the workspace has left is a `409` carrying the current document).
//
// The refusal means someone else saved first. Sending my document again on their version
// would be the overwrite the precondition exists to stop, one request later. So my changes
// are carried onto their document, item by item, and that is what is saved next:
//
// - what only I changed is mine, what only they changed is theirs;
// - an item one side removed stays removed, unless the other side edited it: an edit is work,
//   and bringing an item back costs less than losing it;
// - an item both changed is mine, since it is on the screen of the person typing, and it is
//   named in `clashes` so the app can say which one.
//
// "Changed" is always against `base`, the last document this client and the server agreed on.
// Pure, so `test/wsmerge.test.ts` runs it under Node.
import type { Workspace, WsNote, WsTab } from "./api.ts";

/** What ends the id of the note that holds the other writer's version of a note both changed. */
export const OTHER_VERSION = "~other";

/** A value with its keys in one order and its empty fields gone, so two writings of one item
 *  compare equal. The server leaves out `false` and absent fields and orders keys its own way;
 *  the app writes `undefined`, `null` and `false` as it built them. */
function canon(v: unknown): unknown {
  if (Array.isArray(v)) return v.map((x) => (x === undefined ? null : canon(x)));
  if (v && typeof v === "object") {
    const out: Record<string, unknown> = {};
    for (const k of Object.keys(v as object).sort()) {
      const x = (v as Record<string, unknown>)[k];
      if (x === undefined || x === null || x === false) continue;
      out[k] = canon(x);
    }
    return out;
  }
  return v;
}

/** Whether two writings of an item say the same thing. */
export function sameItem(a: unknown, b: unknown): boolean {
  return JSON.stringify(canon(a)) === JSON.stringify(canon(b));
}

/** One list of the document, merged by each item's key. The result keeps their order, with what
 *  only I have after it: an order I changed is not carried over a refusal. */
function mergeList<T>(base: T[], mine: T[], theirs: T[], key: (t: T) => string, name: (t: T) => string, clashes: string[],
  /** Told of each item both sides changed, in place of naming it in `clashes`. */
  onClash?: (mine: T, theirs: T) => void): T[] {
  const clash = (my: T, their: T) => { if (onClash) onClash(my, their); else clashes.push(name(my)); };
  const index = (xs: T[]) => new Map(xs.map((x) => [key(x), x] as const));
  const b = index(base), m = index(mine), t = index(theirs);
  const out: T[] = [];
  for (const their of theirs) {
    const k = key(their);
    const was = b.get(k), my = m.get(k);
    if (my === undefined) {
      // New from them, or one I removed: that holds unless they edited it since.
      if (was === undefined || !sameItem(their, was)) out.push(their);
    } else if (was === undefined) {
      // Both made an item of this key. Mine is the one on screen.
      if (!sameItem(my, their)) clash(my, their);
      out.push(my);
    } else {
      const iChanged = !sameItem(my, was), theyChanged = !sameItem(their, was);
      if (iChanged && theyChanged && !sameItem(my, their)) clash(my, their);
      out.push(iChanged ? my : their);
    }
  }
  for (const my of mine) {
    const k = key(my);
    if (t.has(k)) continue;
    const was = b.get(k);
    // New from me, or one they removed: that holds unless I edited it since.
    if (was === undefined || !sameItem(my, was)) out.push(my);
  }
  return out;
}

export interface Merged {
  /** My changes on their document, at their version: what to show, and to save if `toSave`. */
  doc: Workspace;
  /** Items both sides changed, by name. Mine was kept for each. */
  clashes: string[];
  /** Whether `doc` holds anything the server does not: if not, there is nothing to send. */
  toSave: boolean;
  /** Whether `doc` holds anything my screen does not. */
  incoming: boolean;
}

const viewTitle = (v: unknown): string => {
  const t = v && typeof v === "object" ? (v as { title?: unknown; path?: unknown }) : {};
  return String(t.title || t.path || "untitled");
};

/**
 * Carry `mine` onto `theirs`, where `base` is the last document both sides agreed on.
 *
 * All three must be written the same way for their tabs: pass each through the app's own
 * tab round trip first, so a tab the app merely re-wrote does not count as one it changed.
 */
export function mergeWorkspace(base: Workspace, mine: Workspace, theirs: Workspace): Merged {
  const clashes: string[] = [];
  const variables = mergeList(base.variables ?? [], mine.variables ?? [], theirs.variables ?? [],
    (v) => v.key, (v) => `variable “${v.key}”`, clashes);
  const doc: Workspace = {
    ...theirs,
    name: sameItem(mine.name, base.name) ? theirs.name : mine.name,
    connections: mergeList(base.connections, mine.connections, theirs.connections,
      (c) => c.id, (c) => `source “${c.label}”`, clashes),
    saved_queries: mergeList(base.saved_queries, mine.saved_queries, theirs.saved_queries,
      (q) => q.id, (q) => `query “${q.name}”`, clashes),
    tabs: mergeList(base.tabs ?? [], mine.tabs ?? [], theirs.tabs ?? [],
      (t) => t.id, (t) => `tab “${viewTitle(t.view)}”`, clashes),
  };
  // As the server writes it: no `variables` key when there are none.
  if (variables.length > 0) doc.variables = variables; else delete doc.variables;
  // Notes are in the document only when one side knows of them: a workspace on a server from
  // before notes must not gain a key that server would drop.
  if (mine.notes !== undefined || theirs.notes !== undefined) {
    // A note both changed keeps mine where I am typing it, as every item does. But a note is
    // prose, and the other writer is not told theirs was replaced. So theirs is kept beside
    // it as one more note, "(other version)": one for each note, rewritten each time, so two
    // people typing in one note have each other's latest text and not a pile of copies.
    const others: WsNote[] = [];
    const notes = mergeList(base.notes ?? [], mine.notes ?? [], theirs.notes ?? [],
      (n) => n.id, (n) => `note “${n.title}”`, clashes, (my, their) => {
        // The kept copy itself, changed by both: no copy of a copy. Mine stays and theirs is
        // replaced, as for every other item, and the line at the top says so.
        if (my.id.endsWith(OTHER_VERSION)) { clashes.push(`note “${my.title}”`); return; }
        others.push({ ...their, id: my.id + OTHER_VERSION, title: `${their.title} (other version)`, pinned: false });
        clashes.push(`note “${my.title}” (the other version is kept beside it)`);
      });
    for (const other of others) {
      const at = notes.findIndex((n) => n.id === other.id);
      if (at >= 0) notes[at] = other;
      else notes.splice(notes.findIndex((n) => n.id + OTHER_VERSION === other.id) + 1, 0, other);
    }
    doc.notes = notes;
  } else delete doc.notes;
  if (!sameItem(mine.name, base.name) && !sameItem(theirs.name, base.name) && mine.name !== theirs.name) clashes.push("the workspace's name");
  const content = (w: Workspace) => ({ name: w.name, connections: w.connections, saved_queries: w.saved_queries, tabs: w.tabs, variables: w.variables ?? [], notes: w.notes ?? [] });
  return {
    doc, clashes,
    toSave: !sameItem(content(doc), content(theirs)),
    incoming: !sameItem(content(doc), content(mine)),
  };
}

/** Carry my open tabs onto theirs, where `base` is the tab list both last agreed on: the tabs
 *  of {@link mergeWorkspace}, for a person's own tab set (two windows of one person). All three
 *  lists must be written the same way, as there. */
export function mergeTabs(base: WsTab[], mine: WsTab[], theirs: WsTab[]): { value: WsTab[]; clashes: string[]; toSave: boolean; incoming: boolean } {
  const clashes: string[] = [];
  const value = mergeList(base, mine, theirs, (t) => t.id, (t) => `tab “${viewTitle(t.view)}”`, clashes);
  return { value, clashes, toSave: !sameItem(value, theirs), incoming: !sameItem(value, mine) };
}

/** How many refusals in a row before the app stops trying and says so. Two apps taking turns
 *  settle in one merge each (see the test), so this many means something keeps writing. */
export const GIVE_UP_AFTER = 6;

/** How long to wait before the save that follows the `n`th refusal in a row (from 0). The first
 *  merge saves at once; after that each wait doubles, so two apps that keep colliding drift
 *  apart instead of meeting again on every try. */
export function retryDelay(n: number): number {
  return n <= 0 ? 0 : Math.min(10_000, 400 * 2 ** (n - 1));
}
