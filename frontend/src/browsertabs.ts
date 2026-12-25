// Tabs kept in this browser, for a person the server takes no write from (their role, or a lapsed
// subscription, lets them read a workspace but not save to it), and which tabs a workspace opens
// on when both the browser and the server hold some. Pure, so `test/browsertabs.test.ts` runs it.
import type { TabSet, WsTab } from "./api.ts";

/** The tabs as the browser stores them, with the version of the server's set they were made
 *  over: the version the refused save named. */
export function packTabs(tabs: WsTab[], at: number): string {
  return JSON.stringify({ at, tabs });
}

function unpack(raw: string | null): { at: number; tabs: WsTab[] } | null {
  try {
    const v = JSON.parse(raw || "null") as { at?: unknown; tabs?: unknown } | null;
    return v && typeof v.at === "number" && Array.isArray(v.tabs) ? { at: v.at, tabs: v.tabs as WsTab[] } : null;
  } catch { return null; }
}

/** The key this browser keeps a person's tabs for a workspace under, or null when it must keep
 *  none. A browser is shared by whoever signs in there, and a tab holds a draft's SQL: so the key
 *  names the caller, as the server states them (`/v1/engines`' `caller`). A plane that does not
 *  say leaves nobody to keep them for. A server that tells no caller from another has one. */
export function browserTabsKey(caps: { caller?: string; ee?: boolean }, wsId: string): string | null {
  if (caps.caller === undefined) return caps.ee ? null : `lakeleto.tabs.one.${encodeURIComponent(wsId)}`;
  // JSON keeps the two names apart whatever is in them.
  return "lakeleto.tabs.of." + JSON.stringify([caps.caller, wsId]);
}

/** Where a workspace's open tabs are kept: see `tabsMode` in the app. */
export type TabsMode = "own" | "doc" | "browser";

/** What a workspace opens on, and where its tabs are kept from then on. `set` is the person's
 *  tabs on the server, null when it keeps none per person; `raw` is what this browser stored for
 *  them; `docTabs` is the document's own.
 *
 *  The browser's copy wins while the server's set is still the one it was made over: it is that
 *  set plus the changes the server refused. Once the server has taken a later one, that is newer.
 *
 *  On a server that keeps none, the tabs are the document's, which everyone reads. But a copy in
 *  the browser is of tabs that were this person's own, from before the server stopped keeping
 *  them, so those stay in the browser and never become the document's.
 *
 *  `defaults` is whether an empty result may start on a file or a source: only for a person who
 *  has never saved any, since a saved empty set is every tab closed. `at` is the version of the
 *  server's set these are over. */
export function tabsToOpen(set: TabSet | null, raw: string | null, docTabs: WsTab[]): { tabs: WsTab[]; defaults: boolean; mode: TabsMode; at: number } {
  const kept = unpack(raw);
  if (!set) {
    return kept ? { tabs: kept.tabs, defaults: false, mode: "browser", at: kept.at } : { tabs: docTabs, defaults: true, mode: "doc", at: 0 };
  }
  const own = { mode: "own" as const, at: set.updated_at_ms };
  if (kept && kept.at === set.updated_at_ms) return { tabs: kept.tabs, defaults: false, ...own };
  if (set.tabs) return { tabs: set.tabs, defaults: false, ...own };
  return { tabs: docTabs, defaults: true, ...own };
}
