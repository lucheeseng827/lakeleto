// What the connect dialog makes of a typed server address and of a server's first answer, as
// pure functions: tested by Node's own test runner (test/endpoint.test.ts), with no build and no
// browser.
import type { Engines } from "./api";

/** The page the dialog runs in: its origin (`"null"` for a `file://` page) and scheme. */
export interface Page { origin: string; protocol: string }

/** A typed address, read. `base` is what the HTTP client puts before `/v1/...`: `""` for this
 *  page's own server, else an origin with any path below it and no trailing slash. `origin` is
 *  the server a token typed beside it belongs to. */
export type Endpoint =
  | { ok: true; base: string; origin: string; sameOrigin: boolean; warning?: string }
  | { ok: false; error: string };

/** How the grid's export reaches the browser. `"link"` is navigated to, and streams to disk as
 *  the server writes it; `"fetch"` is fetched with the token in the Authorization header and
 *  handed over as a file once whole; `"here"` is written by the page from the rows it has (the
 *  sample data). A token never goes in a link's address, where the browser's history and any
 *  proxy's log keep it, so an export from a server that needs one is fetched, and from a plane,
 *  which takes no token in an address, always. */
export function exportVia(o: { live: boolean; plane: boolean; token: boolean }): "link" | "fetch" | "here" {
  if (!o.live) return "here";
  return o.plane || o.token ? "fetch" : "link";
}

/** A host that is this machine: `localhost` (and below it), `127.0.0.0/8`, `[::1]`. */
export function isLoopback(hostname: string): boolean {
  const h = hostname.toLowerCase();
  if (h === "localhost" || h.endsWith(".localhost") || h === "[::1]") return true;
  return /^127\.\d{1,3}\.\d{1,3}\.\d{1,3}$/.test(h);
}

const SCHEME = /^[a-z][a-z0-9+.-]*:\/\//i;

/** Reads the dialog's server field. Empty is this page's server, and a path (`/lakeleto`) is one
 *  below it. With no scheme, `http://` is assumed for this machine and `https://` for anywhere else. Only http and https are taken, and
 *  an address carrying a user, a query or a fragment is refused: a token goes in the token field,
 *  never in an address a browser keeps in its history. */
export function parseEndpoint(input: string, page: Page): Endpoint {
  const raw = input.trim();
  const pageServes = page.origin !== "null" && /^https?:$/.test(page.protocol);
  if (!raw) {
    return pageServes
      ? { ok: true, base: "", origin: page.origin, sameOrigin: true }
      : { ok: false, error: "This page was not served by a Lakeleto server: enter the server's address." };
  }
  let text = raw;
  if (text.startsWith("/") && !text.startsWith("//")) {
    if (!pageServes) return { ok: false, error: "This page was not served by a Lakeleto server: enter the server's whole address." };
    text = page.origin + text;
  } else if (text.startsWith("//")) {
    text = text.slice(2);
  }
  if (!SCHEME.test(text)) {
    const host = text.split(/[/?#]/, 1)[0].replace(/:\d*$/, "");
    text = (isLoopback(host) ? "http://" : "https://") + text;
  }
  const scheme = text.slice(0, text.indexOf(":")).toLowerCase();
  if (scheme !== "http" && scheme !== "https") {
    return { ok: false, error: `Only http and https servers can be reached, not ${scheme}.` };
  }
  const authority = text.slice(text.indexOf("://") + 3).split(/[/?#]/, 1)[0];
  if (authority.includes("@")) {
    return { ok: false, error: "Leave the user and password out of the address: a token goes in the token field." };
  }
  if (/[?#]/.test(text)) {
    return { ok: false, error: "Leave the query and fragment out of the address: a token goes in the token field." };
  }
  let url: URL;
  try {
    url = new URL(text);
  } catch {
    return { ok: false, error: `Not an address: ${raw}` };
  }
  if (!url.hostname) return { ok: false, error: `Not an address: ${raw}` };
  const loopback = isLoopback(url.hostname);
  if (page.protocol === "https:" && url.protocol === "http:" && !loopback) {
    return {
      ok: false,
      error: "This page was served over https, so the browser will not reach an http server from it. Use the server's https address.",
    };
  }
  const path = url.pathname.replace(/\/+$/, "");
  const sameOrigin = pageServes && url.origin === page.origin;
  const base = sameOrigin && !path ? "" : url.origin + path;
  const warning = url.protocol === "http:" && !loopback
    ? "Plain http: the token crosses the network unencrypted."
    : undefined;
  return { ok: true, base, origin: url.origin, sameOrigin, ...(warning ? { warning } : {}) };
}

/** Whether a token typed for the server at `tokenOrigin` may stay beside the address now typed.
 *  A token belongs to the server it was typed for: change the server and it is cleared, so a
 *  token is never sent somewhere other than where its owner meant it to go. */
export function tokenStays(tokenOrigin: string | null, endpoint: Endpoint): boolean {
  return endpoint.ok && tokenOrigin !== null && tokenOrigin === endpoint.origin;
}

/** Whether a server's answer to `/v1/engines` is a Lakeleto server's, not some other page that
 *  answered 200 (a web app's index page under the wrong path, a proxy's sign-in page). Its engine
 *  is named; `endpoints`, which the app reads as empty when absent, is a list when present. */
export function looksLikeLakeleto(body: unknown): body is Engines {
  if (!body || typeof body !== "object") return false;
  const b = body as { engine?: { engine?: unknown }; endpoints?: unknown };
  return !!b.engine && typeof b.engine.engine === "string" && (b.endpoints === undefined || Array.isArray(b.endpoints));
}

/** What the dialog shows of a server before anything is read from it. */
export function engineRows(caps: Engines): [string, string][] {
  const rows: [string, string][] = [];
  rows.push(["Server", caps.ee ? "Lakeleto Cloud plane" : "Lakeleto server"]);
  rows.push(["Version", caps.version || "not given"]);
  rows.push(["Engine", caps.engine.engine]);
  const formats = caps.engine.formats || [];
  rows.push(["Formats", formats.length ? formats.join(", ") : "none"]);
  rows.push(["SQL", caps.sql_available ? "yes" : "no"]);
  const l = caps.limits;
  if (l && (l.default_query_rows != null || l.max_query_rows != null)) {
    const parts: string[] = [];
    if (l.default_query_rows != null) parts.push(`${count(l.default_query_rows)} by default`);
    if (l.max_query_rows != null) parts.push(`at most ${count(l.max_query_rows)}`);
    rows.push(["Query rows", parts.join(", ")]);
  }
  if (l && (l.max_export_rows != null || l.max_export_bytes != null)) {
    const parts: string[] = [];
    if (l.max_export_rows != null) parts.push(`${count(l.max_export_rows)} rows`);
    if (l.max_export_bytes != null) parts.push(bytes(l.max_export_bytes));
    rows.push(["Export", `at most ${parts.join(", ")}`]);
  }
  rows.push(["Writes tables", caps.writes ? `yes, into ${caps.writes.dir}` : "no"]);
  return rows;
}

function count(n: number): string {
  return n.toLocaleString("en-US");
}
function bytes(n: number): string {
  const units = ["bytes", "KiB", "MiB", "GiB", "TiB"];
  let v = n; let i = 0;
  while (v >= 1024 && i < units.length - 1) { v /= 1024; i++; }
  return i === 0 ? `${n} bytes` : `${Number.isInteger(v) ? v : v.toFixed(1)} ${units[i]}`;
}

/** Why a check of a server failed, in words. `e` is what the check threw: an `ApiError` carries
 *  the `status` the server answered with; a `TypeError` is no answer the page may read; a
 *  `SyntaxError` is an answer that was not JSON; a `TimeoutError` is no answer in time. */
export function probeFailure(e: unknown, endpoint: { sameOrigin: boolean; origin: string }): string {
  const err = (e && typeof e === "object" ? e : {}) as { status?: unknown; name?: unknown; message?: unknown };
  const message = typeof err.message === "string" ? err.message : String(e);
  if (typeof err.status === "number") {
    if (err.status === 401) return "The server needs a token, or refused this one.";
    if (err.status === 403) return "This token may not read this server.";
    if (err.status === 404) return "No Lakeleto server answers at this address (404). Check the path.";
    return `The server answered ${err.status}: ${message}`;
  }
  if (err.name === "SyntaxError") return "Something answered, but not as a Lakeleto server would. Check the address.";
  if (err.name === "TimeoutError") return "No answer in time.";
  if (err.name === "NotLakeleto") return "Something answered, but not as a Lakeleto server would. Check the address.";
  if (endpoint.sameOrigin) return "No answer from this page's server.";
  return `No answer this page may read from ${endpoint.origin}. A Lakeleto server serves its own `
    + "web app and takes no requests from other pages (no CORS): open the server's own address instead.";
}
