// The grid's window fetch (src/windowplan.ts, driven by src/windows.ts), under Node's test runner:
// which windows a view asks for, what each asks the server for, where its rows land, how many are
// kept and when a failed one is asked for again. CI runs this (`npm test` in lakeleto-ci.yml), so a
// change that breaks the window fetch fails there, which is the clause FEATURE-QUEUE's
// `ci-dist-gate` and `grid-window` left open.
import assert from "node:assert/strict";
import { test } from "node:test";
import type { RowsResp } from "../src/api.ts";
import {
  absorb, evictFarthest, extent, fail, firstRead, IN_FLIGHT, KEEP, retryAfter, rowAt, WINDOW,
  windowRequest, windowsToAsk, type Read, type RowQuery,
} from "../src/windowplan.ts";

const query: RowQuery = { path: "/t.parquet", sort: null, filters: {}, flatten: false, jsonPath: null };
const columns = [{ name: "i", data_type: "Int64", nullable: false }];

/** A server over a table whose row `i` is `{ i }`: `rows` rows, its count known or not. */
function server(rows: number, totalKnown = true) {
  const asked: { offset: number; limit: number }[] = [];
  const serve = ({ offset, limit }: { offset: number; limit: number }): RowsResp => {
    asked.push({ offset, limit });
    const n = Math.max(0, Math.min(limit, rows - offset));
    return {
      columns, offset, num_rows: n, matched_rows: totalKnown ? rows : offset + n,
      total_known: totalKnown, scanned_rows: n, bounded: false,
      rows: Array.from({ length: n }, (_, k) => ({ i: offset + k })),
    };
  };
  return { serve, asked };
}

/** Scroll a grid showing `height` rows from `top`: ask for windows until none is left to ask for,
 *  as `windows.ts`'s pump does when each reply lands, with nothing failing. */
function scrollTo(read: Read, serve: (q: { offset: number; limit: number }) => RowsResp, top: number, height: number) {
  const view: [number, number] = [top, top + height];
  for (;;) {
    const { ask } = windowsToAsk(read, view, new Set(), 0);
    if (ask.length === 0) return;
    for (const w of ask) {
      absorb(read, w, serve(windowRequest(read, w)));
      evictFarthest(read, view);
    }
  }
}

test("a window asks the server for its own rows, and they land at their own indices", () => {
  const { serve } = server(10_000);
  const read = firstRead(query, 1, serve({ offset: 0, limit: WINDOW }));
  const req = windowRequest(read, 7);
  assert.equal(req.offset, 7 * WINDOW);
  assert.equal(req.limit, WINDOW);
  assert.equal(req.path, query.path, "the query travels with the window");
  absorb(read, 7, serve(req));
  for (const i of [1400, 1450, 1599]) assert.deepEqual(rowAt(read, i), { i });
  assert.equal(rowAt(read, 1600), undefined, "the next window is not read");
});

test("a view asks for its windows and the one after, nearest its middle first, two at a time", () => {
  const { serve } = server(50_000);
  const read = firstRead(query, 1, serve({ offset: 0, limit: WINDOW }));
  // Rows 10,000–10,400 are windows 50 and 51; 52 is the read-ahead.
  assert.deepEqual(windowsToAsk(read, [10_000, 10_400], new Set(), 0).ask, [50, 51]);
  assert.equal(IN_FLIGHT, 2);
  // One already asked for leaves one place, which goes to the next nearest.
  assert.deepEqual(windowsToAsk(read, [10_000, 10_400], new Set([50]), 0).ask, [51]);
  // Held windows are not asked for again.
  absorb(read, 50, serve(windowRequest(read, 50)));
  absorb(read, 51, serve(windowRequest(read, 51)));
  assert.deepEqual(windowsToAsk(read, [10_000, 10_400], new Set(), 0).ask, [52]);
  // Nothing past the table's last window.
  assert.deepEqual(windowsToAsk(read, [49_900, 50_100], new Set(), 0).ask, [249]);
});

test("scrolling end to end shows each row at its index, in bounded memory", () => {
  const rows = 30_000;
  const { serve, asked } = server(rows);
  const read = firstRead(query, 1, serve({ offset: 0, limit: WINDOW }));
  assert.deepEqual(extent(read), { count: rows, exact: true, seen: rows });
  const height = 40;
  for (let top = 0; top + height <= rows; top += 997) {
    scrollTo(read, serve, top, height);
    for (let i = top; i < top + height; i++) assert.deepEqual(rowAt(read, i), { i }, `row ${i} at the view from ${top}`);
    assert.ok(read.windows.size <= KEEP, `at most ${KEEP} windows held: ${read.windows.size}`);
  }
  for (const { offset, limit } of asked) {
    assert.equal(offset % WINDOW, 0, "a window starts on a window's first row");
    assert.equal(limit, WINDOW);
  }
});

test("past the windows kept, the farthest from view go", () => {
  const { serve } = server(100_000);
  const read = firstRead(query, 1, serve({ offset: 0, limit: WINDOW }));
  for (let w = 1; w <= KEEP + 5; w++) absorb(read, w, serve(windowRequest(read, w)));
  evictFarthest(read, [0, WINDOW]);
  assert.equal(read.windows.size, KEEP);
  assert.ok(read.windows.has(0) && read.windows.has(1), "the windows in view stay");
  assert.ok(!read.windows.has(KEEP + 5), "the farthest went");
});

test("a table whose count is not known spans one window past the rows seen, until a short one ends it", () => {
  const { serve } = server(1_050, false);
  const read = firstRead(query, 1, serve({ offset: 0, limit: WINDOW }));
  assert.deepEqual(extent(read), { count: 2 * WINDOW, exact: false, seen: WINDOW });
  scrollTo(read, serve, 0, 1_200);
  assert.deepEqual(extent(read), { count: 1_050, exact: true, seen: 1_050 });
  assert.deepEqual(rowAt(read, 1_049), { i: 1_049 });
});

test("a window that couldn't be read waits longer each time before it is asked for again", () => {
  const { serve } = server(10_000);
  const read = firstRead(query, 1, serve({ offset: 0, limit: WINDOW }));
  const view: [number, number] = [2_000, 2_100];
  fail(read, 10, 1_000);
  const first = windowsToAsk(read, view, new Set(), 1_000);
  assert.ok(!first.ask.includes(10), "not asked for while it waits");
  assert.equal(first.wake, 1_000 + retryAfter(1));
  assert.deepEqual(windowsToAsk(read, view, new Set(), 1_000 + retryAfter(1)).ask.includes(10), true);
  fail(read, 10, 5_000);
  assert.equal(windowsToAsk(read, view, new Set(), 5_000).wake, 5_000 + retryAfter(2));
  assert.ok(retryAfter(2) > retryAfter(1));
  absorb(read, 10, serve(windowRequest(read, 10)));
  assert.ok(!read.failed.has(10), "a window read is no longer waiting");
});
