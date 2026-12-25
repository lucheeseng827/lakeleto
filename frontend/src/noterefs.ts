// What a workspace's notes are about, so the things they are about can say so: a column in Schema
// and Profile, a source or a saved query in the sidebar, a note that others link to.
//
// A note is about something in one of two ways, and they count the same: it is *attached* to it
// (`anchors` on the note), or its text *links* to it (`lakeleto:conn/<id>#<column>` and the like).
// The server keeps `anchors` as it keeps every field of a note it does not name (protocol 1.17).
//
// A note is untrusted (see markdown.ts), so `anchors` is read as anyone may have written it, and an
// attachment is to a saved source or to a plain path. Never to an address with a scheme: everyone
// the workspace is shared with reads the note, and a database's address can hold its password.
// Pure, so `test/noterefs.test.ts` runs it.
import type { WsConnection, WsNote } from "./api.ts";
import { parseLive } from "./liveblocks.ts";
import { linkTarget, parseMarkdown, type Block, type Inline, type LinkTarget } from "./markdown.ts";

/** What a note is attached to: a saved source or a path, and a column of it or the whole. */
export type Anchor = { conn: string; column?: string } | { path: string; column?: string };

const text = (v: unknown): v is string => typeof v === "string" && v !== "";

/** A note's attachments, the ones that are any. */
export function anchorsOf(n: WsNote): Anchor[] {
  if (!Array.isArray(n.anchors)) return [];
  return (n.anchors as unknown[]).flatMap((a): Anchor[] => {
    if (!a || typeof a !== "object") return [];
    const { conn, path, column } = a as Record<string, unknown>;
    if (column !== undefined && !text(column)) return [];
    const at = column === undefined ? {} : { column };
    return text(conn) ? [{ conn, ...at }] : text(path) ? [{ path, ...at }] : [];
  });
}

const sameAnchor = (a: Anchor, b: Anchor) => JSON.stringify(anchorKey(a)) === JSON.stringify(anchorKey(b));
const anchorKey = (a: Anchor) => ["conn" in a ? "conn" : "path", "conn" in a ? a.conn : a.path, a.column ?? null];

const stored = (n: WsNote): unknown[] => (Array.isArray(n.anchors) ? n.anchors : []);

/** The change that attaches `n` to `a` too, empty when it already is. What is stored and is not an
 *  attachment this app knows stays: a later one may have written it. */
export function withAnchor(n: WsNote, a: Anchor): Partial<WsNote> {
  return anchorsOf(n).some((x) => sameAnchor(x, a)) ? {} : { anchors: [...stored(n), a] };
}
/** The change that takes `a` off `n`, and nothing else. */
export function withoutAnchor(n: WsNote, a: Anchor): Partial<WsNote> {
  return { anchors: stored(n).filter((x) => { const [y] = anchorsOf({ ...n, anchors: [x] }); return !y || !sameAnchor(y, a); }) };
}

/** A path as a note's link names a table, which is to a plain path only; null for an address. */
export const tableLink = (path: string): LinkTarget | null => linkTarget("lakeleto:table/" + encodeURIComponent(path));

/** What a note about this dataset (or one column of it) is attached to: its saved source when it
 *  has one, else its path. Null when all there is is an address: the source is saved first. */
export function anchorFor(connections: WsConnection[], connId: string | null, path: string, column?: string): Anchor | null {
  const at = column === undefined ? {} : { column };
  const c = connections.find((x) => x.id === connId) ?? connections.find((x) => x.path === path);
  if (c) return { conn: c.id, ...at };
  return tableLink(path) ? { path, ...at } : null;
}

/** The links in a note's text. */
function linksIn(blocks: Block[]): LinkTarget[] {
  const out: LinkTarget[] = [];
  const walk = (ns: Inline[]) => { for (const n of ns) { if (n.t === "link") out.push(n.to); if ("children" in n) walk(n.children); } };
  for (const b of blocks) { if (b.t === "list") b.items.forEach(walk); else if ("children" in b) walk(b.children); }
  return out;
}

type Refs = { anchors: Anchor[]; queries: string[]; notes: string[] };
// A note is replaced, never changed in place, so what one says is read once: a keystroke in one
// note does not read all the others again.
const read = new WeakMap<WsNote, Refs>();
function refsOf(n: WsNote): Refs {
  let r = read.get(n);
  if (!r) {
    r = { anchors: anchorsOf(n), queries: [], notes: [] };
    const blocks = parseMarkdown(typeof n.body_md === "string" ? n.body_md : "");
    for (const b of blocks) {
      if (b.t !== "live") continue;
      const live = parseLive(b.info);
      if (!("error" in live) && "query" in live.ref) r.queries.push(live.ref.query);
    }
    for (const to of linksIn(blocks)) {
      if (to.kind === "query") r.queries.push(to.id);
      else if (to.kind === "note") r.notes.push(to.id);
      else if (to.kind === "conn") r.anchors.push(to.column === undefined ? { conn: to.id } : { conn: to.id, column: to.column });
      else if (to.kind === "table") r.anchors.push({ path: to.path });
    }
    read.set(n, r);
  }
  return r;
}

/** The notes about one dataset: about the whole of it, and about each column. */
export interface DatasetNotes { whole: WsNote[]; columns: Map<string, WsNote[]> }

export interface NoteIndex {
  /** The notes that link to a saved query, or to another note, by its id. */
  queries: Map<string, WsNote[]>;
  notes: Map<string, WsNote[]>;
  /** The notes about a saved source or any column of it, by its id. */
  sources: Map<string, WsNote[]>;
  /** The notes about an open dataset, however it was opened: from its source or by its path. */
  dataset(connId: string | null, path: string): DatasetNotes;
}

/** Everything the workspace's notes are about, each note once under each thing, in the notes' own
 *  order. `resolve` fills in the workspace's variables, so a path is compared as it is read. */
export function noteIndex(ws: { connections: WsConnection[]; notes?: WsNote[] }, resolve: (s: string) => string): NoteIndex {
  const queries = new Map<string, WsNote[]>(), notes = new Map<string, WsNote[]>(), sources = new Map<string, WsNote[]>();
  // By where the data is: a source's notes are found when its file is opened from Files, and back.
  const byPath = new Map<string, DatasetNotes>();
  const pathOf = new Map(ws.connections.map((c) => [c.id, resolve(c.path)] as const));
  const connsAt = new Map<string, string[]>();
  for (const [id, p] of pathOf) connsAt.set(p, [...(connsAt.get(p) ?? []), id]);
  const add = (m: Map<string, WsNote[]>, k: string, n: WsNote) => {
    const l = m.get(k);
    if (!l) m.set(k, [n]); else if (l[l.length - 1] !== n) l.push(n);
  };
  for (const n of ws.notes ?? []) {
    const r = refsOf(n);
    for (const q of r.queries) add(queries, q, n);
    for (const o of r.notes) if (o !== n.id) add(notes, o, n);
    for (const a of r.anchors) {
      const path = "conn" in a ? pathOf.get(a.conn) : resolve(a.path);
      if (path === undefined) continue; // a source that is gone
      let d = byPath.get(path);
      if (!d) byPath.set(path, (d = { whole: [], columns: new Map() }));
      if (a.column !== undefined) add(d.columns, a.column, n);
      else if (d.whole[d.whole.length - 1] !== n) d.whole.push(n);
      for (const id of connsAt.get(path) ?? []) add(sources, id, n);
    }
  }
  const none: DatasetNotes = { whole: [], columns: new Map() };
  return { queries, notes, sources, dataset: (connId, path) => byPath.get(resolve(path)) ?? byPath.get(pathOf.get(connId ?? "") ?? "") ?? none };
}
