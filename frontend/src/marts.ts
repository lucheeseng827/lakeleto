// What the mart tab says about a mart's versions, as pure functions: tested by Node's own test
// runner (test/marts.test.ts), with no build and no browser.
import type { MartCheck, MartVersion } from "./api";

/** A version's name, `v20261130T040000Z`, as the UTC second it was written:
 *  `2026-11-30 04:00:00 UTC`. `null` for a name that is not a version's. */
export function versionTime(version: string): string | null {
  const m = /^v(\d{4})(\d{2})(\d{2})T(\d{2})(\d{2})(\d{2})Z$/.exec(version);
  return m ? `${m[1]}-${m[2]}-${m[3]} ${m[4]}:${m[5]}:${m[6]} UTC` : null;
}

/** A time in milliseconds since the epoch, in UTC to the second, as Lakeleto prints times. One no
 *  date can hold (a record's corrupt field) is shown as the number it is, never thrown. */
export function utc(ms: number): string {
  const d = new Date(ms);
  return Number.isFinite(d.getTime())
    ? d.toISOString().replace("T", " ").replace(/\.\d{3}Z$/, " UTC")
    : String(ms);
}

/** The most versions `GET /v1/mart` lists at once (the server's `LISTED_AT_MOST`). */
export const MART_LIST_MAX = 1000;

/** What to ask for to see more of a mart's versions, when the listing holds fewer than there are
 *  and fewer than the server lists at most: all of them, or the newest it lists. */
export function moreVersions(shown: number, total: number): { limit: number; label: string } | null {
  if (shown >= total || shown >= MART_LIST_MAX) return null;
  const n = (x: number) => x.toLocaleString("en-US");
  return { limit: MART_LIST_MAX, label: total <= MART_LIST_MAX ? `Show all ${n(total)}` : `Show the newest ${n(MART_LIST_MAX)}` };
}

/** Where a version stands, as the tab labels it: `latest` for the one `@latest` resolves to, and
 *  otherwise the state the server gave, as it gave it, a state this app does not know included. */
export function stateLabel(v: MartVersion, latest: string | null): string {
  return v.state === "promoted" && v.version === latest ? "latest" : v.state;
}

/** What a state means, for the label's tooltip. Empty for one this app does not know. */
export function stateHint(label: string): string {
  switch (label) {
    case "latest": return "promoted, and what @latest resolves to: what dashboards reading the mart show";
    case "promoted": return "promoted: it passed its checks; a newer promoted version is @latest now";
    case "withdrawn": return "withdrawn: @latest no longer resolves to it, and it is still read by its name";
    case "unpromoted":
      return "failed its checks, or is still being checked. No server serves it, and a refused refresh "
        + "writes no record of why: the refresh's own report (create-table's output) says which check failed";
    default: return "";
  }
}

/** Whether the tab offers to open a version: all but an unpromoted one, which no server serves.
 *  A state this app does not know is offered, and the server refuses what it does not serve. */
export const canOpen = (v: MartVersion): boolean => v.state !== "unpromoted";

/** One check on one line: `contract pass (orders 1.0.0, partial)`. */
export function checkLine(c: MartCheck): string {
  const extra = [c.contract ? `${c.contract.id} ${c.contract.version}` : null, c.partial ? "partial" : null]
    .filter((x): x is string => !!x);
  return `${c.gate} ${c.status}` + (extra.length ? ` (${extra.join(", ")})` : "");
}

/** Where the version a promotion was checked against is: beside this one, in the same mart.
 *  `null` for a version with no promotion, or a mart's first, which was checked against nothing. */
export function baselinePath(v: MartVersion): string | null {
  const baseline = v.promotion?.baseline;
  if (!baseline) return null;
  const file = v.version + ".parquet";
  return v.path.endsWith(file) ? v.path.slice(0, v.path.length - file.length) + baseline + ".parquet" : null;
}

/** The path that reads a mart's latest promoted version. */
export const latestPath = (mart: string): string => mart.replace(/[\\/]+$/, "") + "@latest";

/** A size as a person reads it: `512 B`, `1.5 KB`, `2.0 MB`. */
export function sizeText(n?: number | null): string {
  if (n == null) return "";
  const u = ["B", "KB", "MB", "GB", "TB"];
  let v = n, i = 0;
  while (v >= 1024 && i < u.length - 1) { v /= 1024; i++; }
  return i ? `${v.toFixed(1)} ${u[i]}` : `${n} B`;
}
