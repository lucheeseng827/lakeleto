// What the grid's row windows are, and which to read next: the part of `windows.ts` that is plain
// data and no React, so `test/windows.test.ts` can drive a whole scroll under Node and CI fails
// when the window fetch breaks. `windows.ts` keeps the state, the timers and the requests.
import type { Column, Filters, Row, RowsResp, Sort } from "./api";

/** Rows per request. */
export const WINDOW = 200;
/** Windows held at once (8,000 rows). Past that, the ones farthest from view are dropped. */
export const KEEP = 40;
/** Requests in flight at once. */
export const IN_FLIGHT = 2;
/** How long a window that couldn't be read waits before it is asked for again: this, doubled for
 *  each failure since, up to 30 seconds. */
export const RETRY_MS = 3000;
export const retryAfter = (tries: number) => Math.min(RETRY_MS * 2 ** (tries - 1), 30_000);

export interface RowQuery { path: string; sort: Sort | null; filters: Filters; flatten: boolean; jsonPath: string | null; }

/** The rows one query has read. */
export interface Read {
  query: RowQuery;
  /** Another way of reading the source: another table. */
  readKey: string;
  gen: number;
  columns: Column[];
  windows: Map<number, Row[]>;
  /** Windows that couldn't be read: when last, and how many times running. */
  failed: Map<number, { at: number; tries: number }>;
  /** The table's row count, when the server knows it. */
  total: number | null;
  /** What the server counted otherwise: a lower bound. */
  matched: number;
  /** Rows known to exist. */
  seen: number;
  /** Where the rows end, once a window came back short. */
  end: number | null;
  scanned: number;
  bounded: boolean;
}

/** What reads the source: another value is another table, whatever its sort and filters. */
export const readKeyOf = (q: RowQuery) => JSON.stringify([q.path, q.flatten, q.jsonPath]);

/** A read of `query` with its first window, `r`, in it. */
export function firstRead(query: RowQuery, gen: number, r: RowsResp): Read {
  const read: Read = {
    query, readKey: readKeyOf(query), gen, columns: r.columns, windows: new Map(), failed: new Map(),
    total: null, matched: 0, seen: 0, end: null, scanned: 0, bounded: false,
  };
  absorb(read, 0, r);
  return read;
}

/** Keep window `w`'s rows, and what the reply says about the table's length. */
export function absorb(read: Read, w: number, r: RowsResp) {
  read.windows.set(w, r.rows);
  read.failed.delete(w);
  if (!read.columns.length) read.columns = r.columns;
  read.scanned = r.scanned_rows;
  read.bounded = r.bounded;
  read.seen = Math.max(read.seen, r.offset + r.num_rows);
  if (r.total_known) read.total = r.matched_rows;
  else read.matched = Math.max(read.matched, r.matched_rows);
  // A short window is the last one. Windows are only asked for up to one past the rows already
  // seen, so it starts where those end, and its end is the table's.
  if (r.num_rows < WINDOW) read.end = Math.max(read.seen, r.offset + r.num_rows);
}

/** Window `w` couldn't be read at `now`: it waits longer each time before it is asked for again. */
export function fail(read: Read, w: number, now: number) {
  const tries = (read.failed.get(w)?.tries ?? 0) + 1;
  read.failed.set(w, { at: now, tries });
}

/** How many rows the grid spans for `read`, whether that is the table's count, and how many are
 *  known to exist. */
export function extent(read: Read): { count: number; exact: boolean; seen: number } {
  if (read.total != null) return { count: read.total, exact: true, seen: read.total };
  const seen = Math.max(read.seen, read.matched);
  if (read.bounded) return { count: seen, exact: false, seen };
  if (read.end != null) return { count: read.end, exact: true, seen: read.end };
  return { count: seen + WINDOW, exact: false, seen };
}

/** The row at `i`, once its window is read. */
export const rowAt = (read: Read, i: number): Row | undefined => read.windows.get(Math.floor(i / WINDOW))?.[i % WINDOW];

/** What window `w` is asked for with: the query, at the window's rows. */
export const windowRequest = (read: Read, w: number) => ({ ...read.query, offset: w * WINDOW, limit: WINDOW });

/** The windows to ask for now, for a grid showing rows [start, end) with `inflight` already asked
 *  for: those in view and the one after, nearest the middle first, held and asked-for ones
 *  skipped, as many as [`IN_FLIGHT`] allows. A window waiting out a failure is skipped until its
 *  wait ends; `wake` is when the soonest of those ends (`Infinity` for none). */
export function windowsToAsk(read: Read, [start, end]: [number, number], inflight: ReadonlySet<number>, now: number): { ask: number[]; wake: number } {
  const ask: number[] = [];
  let wake = Infinity;
  const { count } = extent(read);
  if (count === 0 || end <= start) return { ask, wake };
  const first = Math.floor(start / WINDOW);
  const last = Math.min(Math.floor((Math.min(end, count) - 1) / WINDOW) + 1, Math.floor((count - 1) / WINDOW));
  // Nearest the middle of the view first; the window after the view last, as a read-ahead.
  const mid = (first + last - 1) / 2;
  const order: number[] = [];
  for (let w = first; w <= last; w++) order.push(w);
  order.sort((a, b) => Math.abs(a - mid) - Math.abs(b - mid));
  for (const w of order) {
    if (inflight.size + ask.length >= IN_FLIGHT) break;
    if (read.windows.has(w) || inflight.has(w)) continue;
    const failed = read.failed.get(w);
    const ready = failed ? failed.at + retryAfter(failed.tries) : now;
    if (ready > now) { wake = Math.min(wake, ready); continue; }
    ask.push(w);
  }
  return { ask, wake };
}

/** Past [`KEEP`] windows, drop the farthest from rows [start, end). */
export function evictFarthest(read: Read, [start, end]: [number, number]) {
  const at = (start + end) / 2 / WINDOW;
  const far = [...read.windows.keys()].sort((a, b) => Math.abs(b - at) - Math.abs(a - at));
  for (const f of far) { if (read.windows.size <= KEEP) break; read.windows.delete(f); }
}
