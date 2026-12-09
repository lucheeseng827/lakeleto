// The deep links the web app opens: the contract in docs/CONFIG.md ("Deep links"), version 1.
//
// A link is `/?path=<reference>`, the reference percent-encoded whole, as `lakeleto open` and
// src/link.rs write it. test/fixtures/deep-links.json holds the cases every emitter and this reader
// agree on, and test/deeplink.test.ts reads each one back to its reference.

/** The contract's version. A version-1 link carries no `v`; one whose `v` is another opens nothing. */
export const DEEP_LINK_VERSION = 1;

/** The query parameters a deep link is made of, taken out of the address once it has been used. */
export const DEEP_LINK_PARAMS = ["path", "v"] as const;

/** What an address asks the app to open: a reference, or nothing; `error` when it asks in a way
 *  this app does not read. */
export interface DeepLink {
  path: string | null;
  error: string | null;
}

/** The deep link in a page address's query string (`location.search`). */
export function parseDeepLink(search: string): DeepLink {
  const qs = new URLSearchParams(search);
  const v = qs.get("v");
  if (v !== null && v !== String(DEEP_LINK_VERSION)) {
    // The value is shown only when it is a plain version number: an address is anyone's to write.
    const named = /^\d{1,4}$/.test(v) ? `a version ${v} deep link` : "a deep link of a version it does not know";
    return {
      path: null,
      error: `This address is ${named}, and this Lakeleto opens version ${DEEP_LINK_VERSION}: open it with a newer Lakeleto.`,
    };
  }
  const path = qs.get("path");
  return { path: path ? path : null, error: null };
}

/** `href` without the deep link's own parameters, every other one kept. */
export function withoutDeepLink(href: string): URL {
  const u = new URL(href);
  for (const p of DEEP_LINK_PARAMS) u.searchParams.delete(p);
  return u;
}
