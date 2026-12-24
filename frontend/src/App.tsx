// Lakeleto — the multi-tab workspace shell. Around the per-tab TableView it wires the workspace
// data plane (/v1/workspaces/*): a workspace switcher, saved connections + queries (grouped into
// folders), environment variables ({{var}}), a ⌘K command palette, keyboard shortcuts, the run
// history store, cached-result re-open, a two-run compare, a run-across-connections runner, and
// export/import. Open tabs + grid state persist through the store, so a reload restores the
// workbench. Falls back to an offline localStorage store + sample tables when no server answers.
import { useEffect, useMemo, useRef, useState, type CSSProperties } from "react";
import { ApiError, connectLakeleto, displayPath, LakeletoHttpClient, isDatabaseUri, isJsonSource, type Backend, type Conn, type Row, type RunRecord, type Workspace, type WorkspaceBundle, type WsConnection, type WsMeta, type WsSavedQuery } from "./api";
import { Banner, Button, Chip, InlineEdit } from "./components";
import { editedName, folderAndName, nextWorkspaceName } from "./naming";
import { TableView } from "./TableView";
import { MartView } from "./mart";
import { DriftView } from "./drift";
import { asChart, defaultChart, LAYER_ROWS, type LayerAnswer, type SavedViz } from "./chartmath";
import { capsForMart, dagpaneManifest, exportIsWhole, manifestFileName, martDagpaneManifest, martMaxRows, TOKEN_ENV } from "./dagpane";
import { buildDoc, docToTabs, HistoryPanel, newDataTab, newLauncherTab, newTabId, resolveVars, ResultView, Sidebar, TabStrip, WorkspaceBar, basename, type OpenTab } from "./workspace";
import { CommandPalette, CompareView, LauncherView, RowDetail, RunnerModal, type PaletteItem, type RunJob } from "./extras";
import { ConnectDialog } from "./connect";
import { parseDeepLink, withoutDeepLink } from "./deeplink";

/** A plausible table name for the "copy as INSERT" action.
 *
 *  A database URI carries the real answer in its `?table=` parameter, so that wins when present —
 *  `sqlite:///db?table=orders` names `orders`, not a mangled file stem. For a file source the
 *  stem is a starting point for a paste, not a lookup: a file has no table name to be right
 *  about, so anything non-identifier-ish folds to `_`. */
function tableNameFor(path: string): string {
  const m = path.match(/[?&]table=([^&#]+)/);
  if (m) {
    try {
      const t = decodeURIComponent(m[1]).trim();
      if (t) return t;
    } catch { /* malformed escape → fall through to the stem */ }
  }
  const stem = basename(path).replace(/\.[^.]+$/, "").replace(/[?#].*$/, "");
  const cleaned = stem.replace(/[^A-Za-z0-9_]+/g, "_").replace(/^_+|_+$/g, "");
  return cleaned || "t";
}

const qs = new URLSearchParams(location.search);
// A deep link (`/?path=<reference>`, the contract in src/deeplink.ts) — `lakeleto open <file>`
// points the browser at one, and so can a sibling tool. It is taken once, by the first workspace
// load: switching workspaces or reloading the page must not keep reopening it, so it is also
// dropped from the address bar once used. One this app does not read opens nothing and says why.
const linked = parseDeepLink(location.search);
let deepLink: string | null = linked.path;
let deepLinkError: string | null = linked.error;
const dropDeepLink = () => {
  try { history.replaceState(history.state, "", withoutDeepLink(location.href)); } catch { /* no history API */ }
};
// A token the app was opened with — `#token=` (a fragment, never sent to any server, so the way to
// share a link) or `?token=` (which the first request carries, so a proxy's access log may record
// it) — is taken once, kept in this tab's sessionStorage (so a reload still works), and removed from
// the address bar, so it does not linger in history, bookmarks or a copied link. Every request then
// carries it in the Authorization header. (The page is also served with
// `Referrer-Policy: no-referrer`, and index.html says the same, so it never leaves in a Referer.)
//
// A STORED token is only ever sent to this page's own origin. `?api=` can point the app at another
// server, and anyone can craft a link with one: restoring the stored token for it would hand this
// tab's credential to whatever origin the link named. So a token given for another origin (in the
// same link as `?api=`) is used for this page only and never stored, and a stored one is never
// restored for another origin.
const TOKEN_KEY = "lakeleto.token";
const apiParam = qs.get("api") || "";
const sameOrigin = (() => {
  if (!apiParam) return true;
  try { return new URL(apiParam, location.href).origin === location.origin; } catch { return false; }
})();
const initialToken = (() => {
  const hash = new URLSearchParams(location.hash.replace(/^#/, ""));
  const fromUrl = hash.get("token") || qs.get("token");
  let token = fromUrl || "";
  try {
    if (fromUrl && sameOrigin) sessionStorage.setItem(TOKEN_KEY, fromUrl);
    else if (!fromUrl && sameOrigin) token = sessionStorage.getItem(TOKEN_KEY) || "";
  } catch { /* storage blocked: the token lives for this page only */ }
  if (fromUrl) {
    try {
      const u = new URL(location.href);
      u.searchParams.delete("token");
      hash.delete("token");
      u.hash = hash.toString();
      history.replaceState(history.state, "", u);
    } catch { /* no history API */ }
  }
  return token;
})();
/** Where this page reaches Lakeleto, without any query or fragment the address carried (a token):
 *  the base a dagpane manifest reads from. `base` is the connection's (`""` for this page's own). */
const serverBase = (base: string | null) => {
  const api = base ? new URL(base, location.href) : null;
  return api ? api.origin + api.pathname.replace(/\/+$/, "") : location.origin;
};
/** Whether this connection sends a token, so a dashboard reading from it needs one too. */
const sendsToken = (conn: Conn) => conn.backend instanceof LakeletoHttpClient && !!conn.backend.token;
/** Hand `text` to the browser as a download named `file`. */
const downloadToml = (file: string, text: string) => {
  const url = URL.createObjectURL(new Blob([text], { type: "application/toml" }));
  const a = document.createElement("a"); a.href = url; a.download = file; a.click(); URL.revokeObjectURL(url);
};
/** What a manifest's download notice says to do next. */
const dagpaneNext = (file: string, token: boolean) =>
  (token ? `Set ${TOKEN_ENV} to this server's token, then run ` : "Run ")
  + `dagpane run ${file} (a dagpane built with --features http) and open http://127.0.0.1:8787. Lakeleto must be running for it to read.`;
const dirOf = (p: string) => { const i = Math.max(p.lastIndexOf("/"), p.lastIndexOf("\\")); return i > 0 ? p.slice(0, i) : "/data/warehouse"; };

interface RunnerCfg { open: boolean; title: string; sharedSql: string | null; jobs: RunJob[]; }

/** The page: the first connection (the address `?api=` names, else this page's server, with the
 *  token it was opened with), the connect dialog, and the workbench of whichever server it is
 *  connected to. Connecting elsewhere starts a new workbench, so nothing of the old server's
 *  (tabs, workspaces, history) stays on screen beside the new one. */
export function Root() {
  const [conn, setConn] = useState<Conn | null>(null);
  const [failed, setFailed] = useState<string | null>(null);
  const [dialog, setDialog] = useState(false);
  const [generation, setGeneration] = useState(0);
  useEffect(() => {
    connectLakeleto({ base: apiParam, token: initialToken }).then(setConn).catch((e) => {
      setFailed((e as Error).message);
      // Refused for want of a token (or for this one): ask for one where it can be typed.
      if (e instanceof ApiError && (e.status === 401 || e.status === 403)) setDialog(true);
    });
  }, []);
  const connected = (next: Conn, endpoint: { base: string; sameOrigin: boolean }, token: string) => {
    // What a reload needs: the address in `?api=` (never a token), and a token for this page's own
    // server in this tab's storage, as `#token=` keeps one. A token for another server is not kept.
    try {
      if (endpoint.sameOrigin) {
        if (token) sessionStorage.setItem(TOKEN_KEY, token); else sessionStorage.removeItem(TOKEN_KEY);
      }
    } catch { /* storage blocked: the token lives for this page only */ }
    try {
      const u = new URL(location.href);
      if (endpoint.base) u.searchParams.set("api", endpoint.base); else u.searchParams.delete("api");
      u.searchParams.delete("token");
      history.replaceState(history.state, "", u);
    } catch { /* no history API */ }
    setConn(next); setFailed(null); setDialog(false); setGeneration((g) => g + 1);
  };
  // The dialog opens on the server this page reaches, or on the one `?api=` named and that refused
  // it — never on this page's own when it was another that asked for a token.
  const seed = conn ? (conn.mode === "live" ? conn.base || "" : apiParam) : apiParam;
  const dlg = dialog ? <ConnectDialog current={conn} seed={seed} onConnected={connected} onClose={() => setDialog(false)} /> : null;
  if (!conn) {
    return (
      <>
        {failed
          ? <div style={{ padding: 24, display: "grid", gap: 12, maxWidth: 760 }}>
              <Banner tone="err">Could not connect to the Lakeleto server at {apiParam || location.origin}: {failed}</Banner>
              <div><Button onClick={() => setDialog(true)}>Connect to a server…</Button></div>
            </div>
          : <div style={{ padding: 24, color: "var(--muted)", fontFamily: "var(--font-mono)", fontSize: "var(--text-base)" }}>connecting to engine…</div>}
        {dlg}
      </>
    );
  }
  return <><App key={generation} conn={conn} onConnect={() => setDialog(true)} />{dlg}</>;
}

export function App({ conn, onConnect }: { conn: Conn; onConnect: () => void }) {
  // Whether this connection's page is still the one shown: `Root` mounts an App per connection,
  // so a handler that awaits the server checks this before it acts on the answer.
  const mounted = useRef(true);
  useEffect(() => {
    mounted.current = true;
    return () => { mounted.current = false; };
  }, []);

  const [workspaces, setWorkspaces] = useState<WsMeta[]>([]);
  const [wsId, setWsId] = useState<string | null>(null);
  const [ws, setWs] = useState<Workspace | null>(null);
  const [tabs, setTabs] = useState<OpenTab[]>([]);
  const [activeId, setActiveId] = useState<string | null>(null);
  const [closedTabs, setClosedTabs] = useState<OpenTab[]>([]);
  const [history, setHistory] = useState<RunRecord[]>([]);
  const [listing, setListing] = useState<import("./api").Listing | null>(null);
  const [showSidebar, setShowSidebar] = useState(true);
  const [showHistory, setShowHistory] = useState(true);
  const [historyBusy, setHistoryBusy] = useState(false);
  const [saving, setSaving] = useState(false);
  const [savedKey, setSavedKey] = useState<string | null>(null);
  const [err, setErr] = useState<string | null>(null);
  // What is being named or asked where it shows, in place of a browser dialog: the workspace's name
  // or its deletion, a tab's title, and the name a SQL tab's query is saved under.
  const [wsEditing, setWsEditing] = useState<"name" | "delete" | null>(null);
  const [renamingTab, setRenamingTab] = useState<string | null>(null);
  const [namingQuery, setNamingQuery] = useState(false);
  /** A line that something worked and what to do next, until the next action. */
  const [notice, setNotice] = useState<string | null>(null);
  const [paletteOpen, setPaletteOpen] = useState(false);
  // The row detail keeps the SOURCE it was opened from, not whatever tab is active when a copy
  // button is finally clicked — open a row, switch tabs, hit WHERE, and a render-time lookup
  // would quote for the wrong table in the wrong dialect.
  const [detailRow, setDetailRow] = useState<{ row: Row; path?: string } | null>(null);
  const [runner, setRunner] = useState<RunnerCfg | null>(null);
  // Whether a run's result rows are written to the workspace store. Kept in the browser rather
  // than in the workspace document on purpose: it is a choice about what this client sends, and a
  // setting whose whole point is "do not ship my rows anywhere" should not itself be synced.
  const [cacheResults, setCacheResults] = useState(false);
  const [compareSel, setCompareSel] = useState<RunRecord | null>(null);

  const backend: Backend | null = conn ? conn.backend : null;
  const active = tabs.find((t) => t.id === activeId) || null;
  // A query is named from its SQL view: the field closes when the tab or its view changes, as the
  // button it replaced is only there on a SQL view.
  useEffect(() => { setNamingQuery(false); }, [activeId, active?.sub]);
  const resolve = (s: string) => resolveVars(s, ws?.variables);
  const mutate = (fn: (w: Workspace) => Workspace) => setWs((w) => (w ? fn(w) : w));

  // Content-only fingerprint (excludes timestamps/id) — the autosave trigger. Memoized so the
  // full-workbench stringify runs only when ws/tabs actually change, not on every render.
  const keyOf = (w: Workspace, ts: OpenTab[]) =>
    JSON.stringify({ name: w.name, connections: w.connections, saved_queries: w.saved_queries, variables: w.variables || [], tabs: buildDoc(w, ts).tabs });
  const contentKey = useMemo(() => (ws ? keyOf(ws, tabs) : null), [ws, tabs]);

  const patchTab = (id: string, p: Partial<OpenTab>) => setTabs((ts) => ts.map((t) => (t.id === id ? { ...t, ...p } : t)));
  const addTab = (t: OpenTab) => { setTabs((ts) => [...ts, t]); setActiveId(t.id); };
  const closeTab = (id: string) => { layerRuns.current.delete(id); setTabs((ts) => {
    const closed = ts.find((t) => t.id === id);
    if (closed && closed.kind === "data") setClosedTabs((c) => [...c.slice(-9), closed]);
    const idx = ts.findIndex((t) => t.id === id);
    const next = ts.filter((t) => t.id !== id);
    if (activeId === id) { const na = next[idx] || next[idx - 1] || next[0] || null; setActiveId(na ? na.id : null); }
    return next;
  }); };
  const reopenClosed = () => setClosedTabs((c) => { if (!c.length) return c; const t = c[c.length - 1]; addTab({ ...t, id: newTabId(), sqlOut: null, sqlErr: null, sqlBusy: false, layerAnswers: undefined }); return c.slice(0, -1); });
  const renameTab = (id: string) => setRenamingTab(id);
  const finishTabRename = (id: string, typed: string | null) => {
    setRenamingTab(null);
    const t = tabs.find((x) => x.id === id); if (!t) return;
    const title = editedName(typed, t.title);
    if (title !== t.title) patchTab(id, { title });
  };
  const duplicateTab = () => { if (active && active.kind === "data") addTab({ ...active, id: newTabId(), title: active.title + " copy", sqlOut: null, sqlErr: null, layerAnswers: undefined }); };
  const switchTab = (dir: number) => { if (!tabs.length) return; const i = Math.max(0, tabs.findIndex((t) => t.id === activeId)); setActiveId(tabs[(i + dir + tabs.length) % tabs.length].id); };
  const reorderTabs = (fromId: string, toId: string) => setTabs((ts) => {
    if (fromId === toId) return ts;
    const from = ts.find((t) => t.id === fromId);
    if (!from) return ts;
    const rest = ts.filter((t) => t.id !== fromId);
    const i = rest.findIndex((t) => t.id === toId);
    rest.splice(i < 0 ? rest.length : i, 0, from);
    return rest;
  });

  const loadListingFor = (path: string) => backend && backend.list(dirOf(path)).then(setListing).catch(() => { /* ignore */ });
  const openDir = (d: string) => backend && backend.list(d).then((l) => { setListing(l); setErr(null); }).catch((e) => setErr((e as Error).message));

  // A whole-database URI (a DB URI with no `?table=`) has no single grid to show — browse its
  // tables instead of opening it as a table (which would error). Guarded HERE so every caller
  // (sidebar click, workspace auto-open, a persisted tab, the launcher) is covered.
  const isWholeDbUri = (p: string) => /^(sqlite|postgres|postgresql|mysql):\/\//i.test(p) && !/[?&]table=/.test(p);
  const openPath = (path: string, opts: { connId?: string | null; title?: string; flatten?: boolean; jsonPath?: string | null } = {}) => {
    setErr(null);
    if (isWholeDbUri(path)) { openDir(path); return; }
    // A caller that asks for a way of reading (a reopened run) gets a tab that reads that way. Left
    // out, either matches any tab; `jsonPath: null` asks for records detected, not given.
    const existing = tabs.find((t) => t.kind === "data" && t.path === path
      && (opts.flatten === undefined || !!t.flatten === opts.flatten)
      && (opts.jsonPath === undefined || (t.jsonPath ?? null) === opts.jsonPath));
    if (existing) { setActiveId(existing.id); if (opts.connId) patchTab(existing.id, { connId: opts.connId }); }
    else addTab(newDataTab(path, opts));
    loadListingFor(path);
  };
  // A mart's versions, in a tab of their own: one per mart, reused. Never persisted.
  const openMart = (path: string) => {
    setErr(null);
    const existing = tabs.find((t) => t.kind === "mart" && t.path === path);
    if (existing) { setActiveId(existing.id); return; }
    addTab({ id: newTabId(), kind: "mart", title: basename(path) + " · versions", path, sub: "Grid", sort: null, filters: {}, sql: "", connId: null });
  };
  // The schema drift across a directory's Parquet files, in a tab of its own: one per directory,
  // reused. Never persisted.
  const openDrift = (path: string) => {
    setErr(null);
    const existing = tabs.find((t) => t.kind === "drift" && t.path === path);
    if (existing) { setActiveId(existing.id); return; }
    addTab({ id: newTabId(), kind: "drift", title: basename(path.replace(/[\\/]+$/, "")) + " · drift", path, sub: "Grid", sort: null, filters: {}, sql: "", connId: null });
  };
  // A file opened from a tab that lists it (a mart's version or `@latest`, a file a drift names):
  // the sidebar stays where it is, rather than browsing into the file's directory. With
  // `diffWith`, on its Diff view, the form set to compare it with that version as the old side,
  // and nothing compared until asked.
  const openWithoutBrowsing = (path: string, title: string, diffWith?: string) => {
    setErr(null);
    const diff: Partial<OpenTab> = diffWith ? { sub: "Diff", diffWith, diffThisIsOld: false, diffOut: null, diffErr: null } : {};
    const existing = tabs.find((t) => t.kind === "data" && t.path === path && !t.flatten && t.jsonPath === undefined);
    if (existing) { setActiveId(existing.id); if (diffWith) patchTab(existing.id, diff); return; }
    addTab({ ...newDataTab(path, { title }), ...diff });
  };
  // `+` opens a launcher tab (a start page), not an arbitrary source.
  const openLauncher = () => addTab(newLauncherTab());
  // Launcher actions: create the chosen tab, then drop the launcher tab.
  const launcherOpenPath = (launcherId: string, path: string) => {
    openPath(path);
    setTabs((ts) => ts.filter((t) => t.id !== launcherId));
  };
  const launcherNewQuery = (launcherId: string, c: WsConnection) => {
    addTab(newDataTab(c.path, { sub: "SQL", connId: c.id, title: c.label }));
    setTabs((ts) => ts.filter((t) => t.id !== launcherId));
    loadListingFor(c.path);
  };

  const loadHistory = async (id: string) => {
    if (!backend) return;
    setHistoryBusy(true);
    try { setHistory(await backend.wsHistory(id)); } catch { /* ignore */ } finally { setHistoryBusy(false); }
  };

  const selectWorkspace = async (id: string) => {
    if (!backend) return;
    try {
      const w = await backend.wsGet(id);
      setWs(w); setWsId(id); setSavedKey(null); setCompareSel(null);
      let t = docToTabs(w);
      const conn0 = w.connections[0];
      // A deep link wins over whatever the workspace would open: the restored tabs stay, and the
      // linked source is the active one (its existing tab when it has one, else a new tab).
      if (deepLinkError) { setErr(deepLinkError); deepLinkError = null; dropDeepLink(); }
      const link = deepLink;
      if (link) {
        deepLink = null; dropDeepLink();
        // Autosave takes the first content after a load as already saved. Name the stored tabs as
        // that baseline instead, so a tab the link adds is a change and is saved like any other.
        setSavedKey(keyOf(w, t));
        if (isWholeDbUri(link)) {
          setTabs(t); setActiveId(t[0]?.id ?? null);
          backend.list(link).then(setListing).catch((e) => setErr((e as Error).message));
        } else {
          const hit = t.find((x) => x.kind === "data" && x.path === link);
          if (!hit) t = [...t, newDataTab(link)];
          setTabs(t); setActiveId((hit ?? t[t.length - 1]).id);
          loadListingFor(link);
        }
        loadHistory(id);
        return;
      }
      // Auto-open the first connection as a grid — but NOT a whole-database URI (it has no single
      // table; browse its tables instead so we don't open a tab that errors).
      if (t.length === 0 && conn0 && !isWholeDbUri(conn0.path)) t = [newDataTab(conn0.path, { connId: conn0.id })];
      setTabs(t); setActiveId(t[0]?.id ?? null);
      if (t[0]) loadListingFor(t[0].path);
      else if (conn0 && isWholeDbUri(conn0.path)) { backend.list(conn0.path).then(setListing).catch(() => { /* ignore */ }); }
      else {
        // Fresh workspace: show the server's default dir and auto-open its first data file so the
        // grid isn't empty on first load (no hardcoded sample path — works against any root).
        try {
          const l = await backend.list("");
          setListing(l);
          const first = l.entries.find((e) => e.kind === "file");
          if (first) addTab(newDataTab(first.path));
        } catch { /* no default listing */ }
      }
      loadHistory(id);
    } catch (e) { setErr((e as Error).message); }
  };

  const loadWorkspaces = async (be: Backend) => {
    try {
      let list = await be.wsList();
      if (list.length === 0) { const w = await be.wsCreate("My workspace"); list = await be.wsList(); setWorkspaces(list); await selectWorkspace(w.id); return; }
      setWorkspaces(list);
      await selectWorkspace(list[0].id);
    } catch (e) { setErr("Workspaces unavailable: " + (e as Error).message); }
  };

  useEffect(() => { loadWorkspaces(conn.backend); /* eslint-disable-next-line react-hooks/exhaustive-deps */ }, [conn]);

  // Debounced autosave: persist the workbench whenever its content (not timestamps) changes.
  useEffect(() => {
    if (!backend || !ws || !wsId || contentKey == null) return;
    if (savedKey === null) { setSavedKey(contentKey); return; }
    if (savedKey === contentKey) return;
    const h = setTimeout(() => {
      setSaving(true);
      backend.wsSave(wsId, buildDoc(ws, tabs)).then((saved) => { setWs(saved); setSavedKey(contentKey); })
        .catch((e) => setErr("Save failed: " + (e as Error).message)).finally(() => setSaving(false));
    }, 700);
    return () => clearTimeout(h);
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [contentKey]);

  // Restore the per-workspace choice when a workspace is opened, and persist changes to it.
  const cacheKey = wsId ? "lakeleto.cacheResults." + wsId : null;
  useEffect(() => {
    if (!cacheKey) return;
    try { setCacheResults(localStorage.getItem(cacheKey) === "1"); } catch { setCacheResults(false); }
  }, [cacheKey]);
  const toggleCacheResults = (v: boolean) => {
    setCacheResults(v);
    if (cacheKey) { try { localStorage.setItem(cacheKey, v ? "1" : "0"); } catch { /* private mode: session-only */ } }
  };

  const runSql = async (tabId: string, sql: string) => {
    const t = tabs.find((x) => x.id === tabId);
    if (!backend || !wsId || !t) return;
    patchTab(tabId, { sqlBusy: true, sqlErr: null });
    try {
      const resp = await backend.wsRun(wsId, { sql: resolve(sql), path: resolve(t.path), preview: 200, cache: cacheResults, flatten: t.flatten ? "all" : null, json_path: t.jsonPath ?? null });
      // A new answer clears the layers' (an answer still out for the old one is dropped when it
      // comes), so the chart runs them again with it.
      layerRuns.current.set(tabId, (layerRuns.current.get(tabId) ?? 0) + 1);
      patchTab(tabId, { sqlOut: resp, sqlErr: null, sqlBusy: false, layerAnswers: {} });
    } catch (e) { patchTab(tabId, { sqlErr: (e as Error).message, sqlOut: null, sqlBusy: false }); }
    loadHistory(wsId);
  };

  // ---- chart layers (ADR-0004, step 2) ----
  // A saved query laid over a tab's chart runs after the tab's own query, never in its place: each
  // over its connection, else over the tab's source, read as it was saved (flattened, at its
  // records path), through /v1/query: so it is not in the run history and never cached. It asks
  // for one row more than the chart draws, to know whether its answer was longer.
  const layerRuns = useRef(new Map<string, number>());
  const setLayerAnswer = (tabId: string, id: string, a: LayerAnswer) =>
    setTabs((ts) => ts.map((x) => (x.id === tabId ? { ...x, layerAnswers: { ...x.layerAnswers, [id]: a } } : x)));
  const runLayers = (tabId: string, ids: string[]) => {
    const t = tabs.find((x) => x.id === tabId);
    if (!t) return;
    const gen = layerRuns.current.get(tabId) ?? 0;
    for (const id of ids) {
      const q = ws?.saved_queries.find((x) => x.id === id);
      if (!q) { setLayerAnswer(tabId, id, { gone: true }); continue; }
      if (!backend) { setLayerAnswer(tabId, id, { error: "no server to run it on" }); continue; }
      // A query saved over a connection reads that connection only: if it is gone, the layer says
      // so rather than reading the tab's source under the query's name.
      const c = q.connection_id ? ws?.connections.find((x) => x.id === q.connection_id) : null;
      if (q.connection_id && !c) { setLayerAnswer(tabId, id, { error: "the connection it was saved with is gone from this workspace" }); continue; }
      const path = c?.path || t.path;
      setLayerAnswer(tabId, id, { busy: true });
      backend.query({
        sql: resolve(q.sql), limit: LAYER_ROWS + 1,
        tables: [{ name: "t", path: resolve(path), ...(q.flatten ? { flatten: q.flatten } : {}), ...(q.json_path != null ? { json_path: q.json_path } : {}) }],
      }).then(
        (r): LayerAnswer => ({ columns: r.columns, rows: r.rows.slice(0, LAYER_ROWS), longer: r.rows.length > LAYER_ROWS }),
        (e): LayerAnswer => ({ error: (e as Error).message }),
      ).then((a) => { if ((layerRuns.current.get(tabId) ?? 0) === gen) setLayerAnswer(tabId, id, a); });
    }
  };

  const openRunResultTab = (r: RunRecord) => {
    if (!backend || !wsId) return;
    // Reopened as it ran — a query over flattened columns cannot find them unflattened, nor one
    // over a records path its rows under detection (`""`, the whole document, is a path too).
    const flatten = !!r.flatten;
    const jsonPath = r.json_path ?? null;
    if (!r.cached) { if (r.sql) addTab(newDataTab(r.source_path, { sub: "SQL", sql: r.sql, title: basename(r.source_path), flatten, jsonPath })); else openPath(r.source_path, { flatten, jsonPath }); return; }
    const t: OpenTab = { id: newTabId(), kind: "result", title: "result · " + basename(r.source_path), path: r.source_path, sub: "Grid", sort: null, filters: {}, sql: "", connId: null, runId: r.id, run: r, result: null };
    addTab(t);
    backend.wsRunResult(wsId, r.id, 0, 500).then((res) => patchTab(t.id, { result: res })).catch((e) => patchTab(t.id, { resultErr: (e as Error).message }));
  };

  // Save a cached run as a NEW table, then open it like any other table: query → keep → query again.
  // The name a new table is offered under, from the table its rows came from, and what the field
  // beside it says about names.
  const newTableNameFor = (path: string) => {
    const base = basename(path).replace(/\.[^.]*$/, "").replace(/[^A-Za-z0-9_-]+/g, "_").replace(/^[^A-Za-z0-9]+/, "");
    return "results/" + (base || "result");
  };
  const tableNameHint = `a new table under ${conn?.caps?.writes?.dir ?? "the write directory"}: 1–3 parts split by /, of letters, digits, _ and -; a name taken is refused, never replaced`;
  const saveRunAsTable = async (t: OpenTab, name: string) => {
    const r = t.run;
    if (!backend?.wsSaveRunAsTable || !wsId || !r) return;
    if (!name.trim()) return;
    try {
      const created = await backend.wsSaveRunAsTable(wsId, r.id, name.trim());
      setErr(null);
      openPath(created.path, { title: created.name });
    } catch (e) { setErr("Save as table failed: " + (e as Error).message); }
  };

  // Save a SQL tab's whole result as a NEW table: the SQL runs again on the server, over the tab's
  // source read as the tab reads it (flattened, at its records path), and the table opens.
  const saveSqlAsTable = async (t: OpenTab, name: string) => {
    if (!backend?.createTable || t.kind !== "data") return;
    if (!name.trim()) return;
    // The result on screen, as its run read it: the SQL that ran (not the editor's, which may have
    // changed since), and the run's flattening and records path. The tab's path is the run's source;
    // the run's own record of it is redacted for a database and would not connect.
    const run = t.sqlOut?.run;
    const flatten = run && run.flatten !== undefined ? run.flatten : t.flatten ? "all" : null;
    const jsonPath = run && run.json_path !== undefined ? run.json_path : t.jsonPath;
    try {
      const created = await backend.createTable({
        name: name.trim(), sql: run?.sql ?? resolve(t.sql),
        tables: [{ name: "t", path: resolve(t.path), ...(flatten ? { flatten } : {}), ...(jsonPath != null ? { json_path: jsonPath } : {}) }],
      });
      setErr(null);
      openPath(created.path, { title: created.name });
    } catch (e) { setErr("Save as table failed: " + (e as Error).message); }
  };

  const onCompare = (r: RunRecord) => {
    if (!r.cached) { setErr("Only cached results can be compared."); return; }
    if (!compareSel) { setCompareSel(r); return; }
    if (compareSel.id === r.id) { setCompareSel(null); return; }
    openCompare(compareSel, r); setCompareSel(null);
  };
  const openCompare = (a: RunRecord, b: RunRecord) => {
    if (!backend || !wsId) return;
    const t: OpenTab = { id: newTabId(), kind: "compare", title: "compare A/B", path: "", sub: "Grid", sort: null, filters: {}, sql: "", connId: null, runA: a, runB: b, resultA: null, resultB: null };
    addTab(t);
    backend.wsRunResult(wsId, a.id, 0, 1000).then((res) => patchTab(t.id, { resultA: res })).catch((e) => patchTab(t.id, { resultErr: (e as Error).message }));
    backend.wsRunResult(wsId, b.id, 0, 1000).then((res) => patchTab(t.id, { resultB: res })).catch((e) => patchTab(t.id, { resultErr: (e as Error).message }));
  };

  // ---- runner (run across connections / run a folder) ----
  const execRun = async (sql: string, path: string, flatten?: boolean, jsonPath?: string | null) => {
    if (!backend || !wsId) throw new Error("no workspace");
    const resp = await backend.wsRun(wsId, { sql: resolve(sql), path: resolve(path), preview: 200, cache: cacheResults, flatten: flatten ? "all" : null, json_path: jsonPath ?? null });
    loadHistory(wsId);
    return resp;
  };
  const runAcross = () => {
    if (!active || active.kind !== "data" || !ws) return;
    if (!ws.connections.length) { setErr("Add a connection first to run across sources."); return; }
    setRunner({ open: true, title: "Run across connections", sharedSql: active.sql, jobs: ws.connections.map((c) => ({
      id: c.id, label: c.label, path: c.path, sql: active.sql, flatten: active.flatten,
      // A records path means something to a JSON source only; another source reads as it is.
      jsonPath: isJsonSource(resolve(c.path)) ? active.jsonPath : undefined,
    })) });
  };
  // The open tab's source, for a query that names none: a mart's tab has a directory no query
  // reads, and a launcher has none.
  const activeSource = active && active.kind !== "mart" && active.kind !== "drift" ? active.path : "";
  const runFolder = (folder: string) => {
    if (!ws) return;
    const jobs: RunJob[] = ws.saved_queries.filter((q) => q.folder === folder).map((q) => {
      const c = q.connection_id ? ws.connections.find((x) => x.id === q.connection_id) : null;
      return { id: q.id, label: q.name, path: c?.path || activeSource || ws.connections[0]?.path || "", sql: q.sql, flatten: !!q.flatten, jsonPath: q.json_path ?? undefined };
    }).filter((j) => j.path);
    if (!jobs.length) { setErr("No runnable queries in this folder — bind them to a connection."); return; }
    setRunner({ open: true, title: `Run folder: ${folder}`, sharedSql: null, jobs });
  };

  // ---- connection / saved-query actions ----
  // openPath handles a whole-database URI (no ?table=) by browsing its tables.
  const openConnection = (c: WsConnection) => openPath(c.path, { connId: c.id, title: c.label });
  const saveConnection = () => {
    if (!active || active.kind !== "data" || !ws) return;
    const exists = ws.connections.find((c) => c.path === active.path);
    if (exists) { patchTab(active.id, { connId: exists.id }); return; }
    // The record is tagged by scheme, so a database saved here reads as one in the sidebar.
    const isDb = isDatabaseUri(active.path);
    const c: WsConnection = { id: "conn-" + newTabId(), label: basename(active.path), path: active.path, format: isDb ? "database" : null };
    setWs({ ...ws, connections: [...ws.connections, c] });
    patchTab(active.id, { connId: c.id });
  };
  const openQuery = (q: WsSavedQuery) => {
    const c = q.connection_id && ws ? ws.connections.find((x) => x.id === q.connection_id) : null;
    const path = c?.path || activeSource || ws?.connections[0]?.path;
    if (!path) { setErr("This query has no source — open a source first."); return; }
    // A query saved with its chart reopens showing it; the chart is drawn once the query runs.
    const viz = q.viz as Partial<SavedViz> | null | undefined;
    addTab(newDataTab(path, { sub: "SQL", sql: q.sql, title: q.name, connId: c?.id ?? null, flatten: !!q.flatten, jsonPath: q.json_path ?? undefined,
      resultMode: viz?.view === "chart" ? "chart" : undefined, chart: asChart(viz?.chart) }));
  };
  const saveQuery = (typed: string | null) => {
    setNamingQuery(false);
    if (!active || active.kind !== "data" || !ws) return;
    const named = folderAndName(typed);
    if (!named) return;
    const { folder, name } = named;
    // A chart goes with the query: how its result shows, and the chart's settings when it has them.
    const viz: SavedViz | undefined = active.resultMode === "chart" ? { view: "chart", ...(active.chart ? { chart: active.chart } : {}) } : undefined;
    const q: WsSavedQuery = { id: "q-" + newTabId(), name, sql: active.sql, connection_id: active.connId, folder, flatten: active.flatten ? "all" : null, json_path: active.jsonPath ?? null,
      ...(viz ? { viz } : {}) };
    setWs({ ...ws, saved_queries: [...ws.saved_queries, q] });
  };

  // ---- workspace-level actions ----
  // A new workspace is made at once, under a name no other has, and its name opens for typing
  // where it shows; Escape keeps the name it was made with.
  const newWorkspace = async () => {
    if (!backend) return;
    const w = await backend.wsCreate(nextWorkspaceName(workspaces.map((x) => x.name)));
    setWorkspaces(await backend.wsList()); await selectWorkspace(w.id);
    setWsEditing("name");
  };
  const renameWorkspace = () => { if (ws) setWsEditing("name"); };
  const finishWorkspaceRename = (typed: string | null) => {
    setWsEditing(null);
    if (!ws) return;
    const name = editedName(typed, ws.name);
    if (name === ws.name) return;
    setWs({ ...ws, name });
    setWorkspaces((wss) => wss.map((w) => (w.id === ws.id ? { ...w, name } : w)));
  };
  const deleteWorkspace = () => { if (ws) setWsEditing("delete"); };
  const finishDeleteWorkspace = async (yes: boolean) => {
    setWsEditing(null);
    if (!yes || !backend || !wsId || !ws) return;
    await backend.wsDelete(wsId);
    const list = await backend.wsList(); setWorkspaces(list);
    if (list.length) await selectWorkspace(list[0].id);
    else { const w = await backend.wsCreate("My workspace"); setWorkspaces(await backend.wsList()); await selectWorkspace(w.id); }
  };
  // ---- "Open in dagpane": a dashboard that reads a saved query live (0.6, ADR-0003 item d) ----
  const dagpaneOffered = conn?.mode === "live"
    && !!conn.caps.endpoints?.some((e) => e.startsWith("GET /v1/workspaces/{id}/queries/{query_id}/export"));
  const openInDagpane = async (q: WsSavedQuery) => {
    if (!backend || !ws || !wsId) return;
    setNotice(null);
    const c = q.connection_id ? ws.connections.find((x) => x.id === q.connection_id) : null;
    if (!c) {
      setErr(`"${q.name}" names no connection, so a dashboard could not tell which table it reads. Save its source (★ Save source), open the source from Connections, and save the query again from that tab.`);
      return;
    }
    try {
      // The dashboard reads the query as the server has it: save what is not saved yet first.
      if (contentKey != null && savedKey !== contentKey) {
        const saved = await backend.wsSave(wsId, buildDoc(ws, tabs));
        setWs(saved); setSavedKey(contentKey);
      }
      // One row of the answer: the columns the chart is checked against, and proof it runs.
      const res = await backend.query({
        sql: resolve(q.sql), limit: 1,
        tables: [{ name: "t", path: resolve(c.path), format: c.format ?? null, flatten: q.flatten ?? null, json_path: q.json_path ?? null }],
      });
      // A query saved in chart mode with no chart of its own shows the first chart that fits.
      const viz = q.viz as Partial<SavedViz> | null | undefined;
      const chart = asChart(viz?.chart) ?? (viz?.view === "chart" ? defaultChart(res.columns) : null);
      const token = sendsToken(conn);
      const file = manifestFileName(q.name);
      downloadToml(file, dagpaneManifest({ base: serverBase(conn.base), workspaceId: wsId, queryId: q.id, name: q.name, chart, columns: res.columns, token }));
      setErr(null);
      setNotice(`Downloaded ${file}: a dagpane dashboard that reads "${q.name}" from this server each time it refreshes.\n` + dagpaneNext(file, token));
    } catch (e) { setErr("Open in dagpane failed: " + (e as Error).message); }
  };
  // ---- "Open in dagpane" from a mart: a dashboard that follows its @latest (D1, M3) ----
  // Nothing to read first: the manifest names the mart, and the server resolves @latest on each
  // read. Its source takes the most an export holds when the server refuses a larger one (protocol
  // 1.14, its own export), and one row under it from a server that cuts one, so a cut-off export is
  // refused. A server that does not say how many that is gets no manifest, nor one that cuts at a
  // single row, since no bound could be right. One that did not say when this page connected is
  // asked again first (`capsForMart`): one reading through another says again once its far server
  // answers.
  const openMartInDagpane = async (mart: string, name: string) => {
    const token = sendsToken(conn);
    const caps = await capsForMart(conn.caps, () => conn.backend.engines());
    // Another server connected while this one was asked (`Root` mounts an App per connection):
    // its manifest and notice are not the page's now.
    if (!mounted.current) return;
    const exportRows = caps.limits?.max_export_rows;
    if (!exportRows) {
      setNotice(null);
      setErr("Open in dagpane needs to know the most rows this server exports, and it does not say (no limits.max_export_rows in /v1/engines), so a dashboard could not tell an export cut at that many from the whole mart.");
      return;
    }
    const whole = exportIsWhole(caps);
    if (martMaxRows(exportRows, whole) === null) {
      setNotice(null);
      setErr(`Open in dagpane needs a bound under the most rows this server exports, ${exportRows}, since it cuts a larger export without saying (a server before protocol 1.14, or one reading through another server); there is none under ${exportRows}, so a dashboard could not tell the whole mart from its first row.`);
      return;
    }
    const file = manifestFileName(name, "lakeleto-mart");
    downloadToml(file, martDagpaneManifest({ base: serverBase(conn.base), mart, name, token, exportRows, whole }));
    setErr(null);
    setNotice(`Downloaded ${file}: a dagpane dashboard of ${name}@latest, which moves to each version a refresh promotes and stays on the last good one when a refresh fails its checks.\n` + dagpaneNext(file, token));
  };

  const exportWorkspace = async () => {
    if (!backend || !wsId) return;
    try {
      const bundle = await backend.wsExport(wsId);
      const url = URL.createObjectURL(new Blob([JSON.stringify(bundle, null, 2)], { type: "application/json" }));
      const a = document.createElement("a"); a.href = url;
      a.download = (bundle.workspace.name || "workspace").replace(/[^\w.-]+/g, "_") + ".lakeleto-workspace.json"; a.click(); URL.revokeObjectURL(url);
    } catch (e) { setErr((e as Error).message); }
  };
  const importWorkspace = async (file: File) => {
    if (!backend) return;
    // "Import" loads a *workspace bundle* (the .json from Export), NOT a data file. Guard the
    // common mistake — picking a .csv/.parquet here — with a clear message instead of a raw
    // "Unexpected token … is not valid JSON" from JSON.parse.
    const looksLikeData = /\.(csv|tsv|parquet|json?l|ndjson|arrow)$/i.test(file.name);
    let bundle: WorkspaceBundle;
    try {
      bundle = JSON.parse(await file.text()) as WorkspaceBundle;
    } catch {
      setErr(looksLikeData
        ? `"${file.name}" is a data file, not a workspace. To view data, open it from the file browser (or the address box) — "Import" only loads a workspace bundle exported via "Export".`
        : `"${file.name}" isn't valid JSON. "Import" expects a Lakeleto workspace bundle (the .json from "Export").`);
      return;
    }
    if (!bundle || typeof bundle !== "object" || !bundle.workspace || bundle.bundle_version == null) {
      setErr(`"${file.name}" is JSON but not a Lakeleto workspace bundle (no workspace / bundle_version). Use a file exported via "Export".`);
      return;
    }
    try {
      const w = await backend.wsImport(bundle);
      setWorkspaces(await backend.wsList()); await selectWorkspace(w.id);
    } catch (e) { setErr("Import failed: " + (e as Error).message); }
  };

  // ---- keyboard shortcuts (via a ref so the listener always sees fresh state) ----
  const kb = useRef<Record<string, () => void>>({});
  kb.current = {
    palette: () => setPaletteOpen((v) => !v),
    run: () => { if (active && active.kind === "data" && active.sub === "SQL") runSql(active.id, active.sql); },
    newTab: openLauncher, close: () => { if (activeId) closeTab(activeId); },
    prev: () => switchTab(-1), next: () => switchTab(1), reopen: reopenClosed,
    sidebar: () => setShowSidebar((v) => !v),
    esc: () => { setPaletteOpen(false); setDetailRow(null); setRunner(null); },
  };
  useEffect(() => {
    const onKey = (e: KeyboardEvent) => {
      const mod = e.metaKey || e.ctrlKey;
      const tag = (e.target as HTMLElement | null)?.tagName;
      const typing = tag === "INPUT" || tag === "TEXTAREA";
      const k = e.key.toLowerCase();
      if (mod && k === "k") { e.preventDefault(); kb.current.palette(); }
      else if (mod && e.key === "Enter") { e.preventDefault(); kb.current.run(); }
      else if (mod && k === "b" && !typing) { e.preventDefault(); kb.current.sidebar(); }
      else if (e.altKey && k === "t" && !typing) { e.preventDefault(); kb.current.newTab(); }
      else if (e.altKey && k === "w" && !typing) { e.preventDefault(); kb.current.close(); }
      else if (e.altKey && k === "r" && !typing) { e.preventDefault(); kb.current.reopen(); }
      else if (e.altKey && e.key === "ArrowLeft" && !typing) { e.preventDefault(); kb.current.prev(); }
      else if (e.altKey && e.key === "ArrowRight" && !typing) { e.preventDefault(); kb.current.next(); }
      else if (e.key === "Escape") { kb.current.esc(); }
    };
    window.addEventListener("keydown", onKey);
    return () => window.removeEventListener("keydown", onKey);
  }, []);

  const sqlAvailable = !!(conn.caps && conn.caps.sql_available);
  // The Diff view needs the server to answer `GET /v1/diff`. A server that does not (an older
  // `lakeleto serve`, or one serving part of /v1) says so by leaving it out of its endpoints.
  const canDiff = conn.mode === "live" && !!conn.backend.diff && (conn.caps.endpoints || []).some((e) => e.startsWith("GET /v1/diff"));
  // A mart's directory opens on its versions when the server lists them (protocol 1.6); before,
  // it is a folder, as any other.
  const martsOffered = conn.mode === "live" && !!conn.backend.mart && (conn.caps.endpoints || []).some((e) => e.startsWith("GET /v1/mart"));
  // A directory's schema drift, when the server answers `GET /v1/drift` (protocol 1.8).
  const driftOffered = conn.mode === "live" && !!conn.backend.drift && (conn.caps.endpoints || []).some((e) => e.startsWith("GET /v1/drift"));
  // The jobs beside a table, when the server has a lineage server to ask (protocol 1.10).
  const canLineage = conn.mode === "live" && !!conn.backend.lineage && (conn.caps.endpoints || []).some((e) => e.startsWith("GET /v1/lineage"));
  const engineName = conn.caps.engine.engine;
  const shellBar: CSSProperties = { display: "flex", gap: "var(--space-4)", alignItems: "center", padding: "var(--pad-toolbar)", borderBottom: "var(--border-hairline)", flex: "0 0 auto", flexWrap: "wrap" };

  // ---- command palette items ----
  const paletteItems: PaletteItem[] = [
    { icon: "＋", label: "New tab", hint: "Alt+T", run: openLauncher },
    { icon: "⧉", label: "Duplicate current tab", run: duplicateTab },
    { icon: "✎", label: "Rename current tab", run: () => activeId && renameTab(activeId) },
    ...(active?.kind === "data" && active.sub === "SQL" ? [{ icon: "▶", label: "Run across connections…", hint: "current SQL", run: runAcross }] : []),
    ...(closedTabs.length ? [{ icon: "↺", label: "Reopen closed tab", hint: "Alt+R", run: reopenClosed }] : []),
    { icon: "⤓", label: "Export workspace", run: exportWorkspace },
    ...(ws?.connections || []).map((c) => ({ icon: "▤", label: c.label, hint: displayPath(c.path), run: () => openConnection(c) })),
    ...(ws?.saved_queries || []).map((q) => ({ icon: "λ", label: (q.folder ? q.folder + "/" : "") + q.name, hint: q.sql.replace(/\s+/g, " "), run: () => openQuery(q) })),
    ...(listing && driftOffered ? [{ icon: "≋", label: "Schema drift of this folder", hint: displayPath(listing.dir), run: () => openDrift(listing.dir) }] : []),
    ...(listing?.entries || []).map((e) => (e.kind === "dir" && e.format === "mart" && martsOffered
      ? { icon: "◈", label: e.name, hint: displayPath(e.path) + " · mart", run: () => openMart(e.path) }
      : { icon: e.kind === "dir" ? "▸" : "▦", label: e.name, hint: displayPath(e.path), run: () => (e.kind === "dir" ? openDir(e.path) : openPath(e.path)) })),
    ...tabs.map((t) => ({ icon: "▦", label: "Tab: " + t.title, hint: displayPath(t.path), run: () => setActiveId(t.id) })),
  ];

  return (
    <>
      <WorkspaceBar conn={conn} engineName={engineName} sqlAvailable={sqlAvailable} onConnect={onConnect}
        workspaces={workspaces} wsId={wsId} onSelect={selectWorkspace} onNew={newWorkspace} onRename={renameWorkspace}
        onDelete={deleteWorkspace} onExport={exportWorkspace} onImport={importWorkspace} busy={saving}
        editing={wsEditing} onRenameDone={finishWorkspaceRename} onDeleteDone={finishDeleteWorkspace} />

      <TabStrip tabs={tabs} activeId={activeId} onSelect={setActiveId} onClose={closeTab} onNew={openLauncher} onRename={renameTab} onReorder={reorderTabs}
        renamingId={renamingTab} onRenameDone={finishTabRename} />

      <div style={shellBar}>
        <Button size="sm" onClick={() => setShowSidebar((v) => !v)} title="toggle the sidebar (⌘B)">☰ Sidebar</Button>
        <Button size="sm" onClick={saveConnection} disabled={!active || active.kind !== "data"} title="save this source as a connection">⭑ Save source</Button>
        {namingQuery && active && active.kind === "data" && active.sub === "SQL"
          ? <InlineEdit key={active.id} value={active.title} label="saved query name" action="Save" hint="folder/name files it in a folder" onDone={saveQuery} />
          : <Button size="sm" onClick={() => setNamingQuery(true)} disabled={!active || active.kind !== "data" || active.sub !== "SQL"} title="save the current SQL as a saved query">Save query</Button>}
        <Button size="sm" onClick={runAcross} disabled={!active || active.kind !== "data" || active.sub !== "SQL"} title="run this SQL across several connections">▶ Run across…</Button>
        <span style={{ flex: 1 }} />
        <Button size="sm" onClick={() => setPaletteOpen(true)} title="command palette (⌘K)">⌘K</Button>
        <Button size="sm" onClick={() => setShowHistory((v) => !v)} title="toggle run history">◷ History{history.length ? ` (${history.length})` : ""}</Button>
      </div>

      {err && <div style={{ padding: "var(--space-4) var(--gutter)" }}><Banner tone="err">{err}</Banner></div>}
      {notice && !err && (
        <div style={{ padding: "var(--space-4) var(--gutter)" }}>
          <Banner tone="info"><span>{notice}</span>{" "}
            <span role="button" tabIndex={0} aria-label="dismiss" style={{ cursor: "pointer", float: "right" }}
              onClick={() => setNotice(null)} onKeyDown={(e) => { if (e.key === "Enter") setNotice(null); }}>×</span>
          </Banner>
        </div>
      )}

      <div style={{ flex: "1 1 auto", display: "flex", minHeight: 0, overflow: "hidden" }}>
        {showSidebar && (
          <Sidebar ws={ws} listing={listing} mutate={mutate}
            onOpenConnection={openConnection} onOpenQuery={openQuery} onRunFolder={runFolder}
            onOpenFile={(p) => openPath(p)} onOpenDir={openDir} onOpenMart={martsOffered ? openMart : undefined} onOpenDrift={driftOffered ? openDrift : undefined}
            onOpenInDagpane={dagpaneOffered ? openInDagpane : undefined} />
        )}

        {active ? (
          active.kind === "launcher" ? (
            <LauncherView connections={ws?.connections || []}
              onOpenPath={(p) => launcherOpenPath(active.id, p)}
              onNewQuery={(c) => launcherNewQuery(active.id, c)}
              onBrowse={() => setPaletteOpen(true)} list={backend ? (d) => backend.list(d) : undefined} />
          ) : active.kind === "mart" ? <MartView key={active.id} backend={conn.backend} tab={active} canDiff={canDiff}
              onOpen={(p, title) => openWithoutBrowsing(p, title)} onDiff={(p, title, baseline) => openWithoutBrowsing(p, title, baseline)}
              onOpenInDagpane={conn.mode === "live" ? openMartInDagpane : undefined} />
          : active.kind === "drift" ? <DriftView key={active.id} backend={conn.backend} tab={active} onPatch={(p) => patchTab(active.id, p)}
              onOpenFile={(p, title) => openWithoutBrowsing(p, title)} />
          : active.kind === "compare" ? <CompareView tab={active} />
            : active.kind === "result" ? <ResultView key={active.id} tab={active} onOpenRow={(row) => setDetailRow({ row, path: active.path || undefined })}
                onSaveAsTable={conn.caps.writes && backend?.wsSaveRunAsTable ? (name) => saveRunAsTable(active, name) : undefined}
                tableName={newTableNameFor(active.run?.source_path ?? active.path)} tableHint={tableNameHint}
                onPatch={(p) => patchTab(active.id, p)} />
              : <TableView key={active.id} backend={conn.backend} conn={conn} tab={active} onPatch={(p) => patchTab(active.id, p)} onRunSql={(sql) => runSql(active.id, sql)} sqlAvailable={sqlAvailable} canDiff={canDiff} canLineage={canLineage} resolve={resolve} onOpenRow={(row) => setDetailRow({ row, path: active.path })}
                  onDrift={driftOffered ? openDrift : undefined}
                  layers={ws ? { queries: ws.saved_queries.map((q) => ({ id: q.id, name: q.name })), answers: active.layerAnswers ?? {}, onRun: (ids) => runLayers(active.id, ids) } : undefined}
                  onSaveAsTable={conn.caps.writes && backend?.createTable ? (name) => saveSqlAsTable(active, name) : undefined}
                  tableName={newTableNameFor(active.path)} tableHint={tableNameHint} />
        ) : (
          <main style={{ flex: "1 1 auto", display: "flex", alignItems: "center", justifyContent: "center", color: "var(--muted)", flexDirection: "column", gap: 10 }}>
            <div>No open tabs.</div>
            <Button variant="primary" onClick={openLauncher}>Open a source</Button>
            <Chip tone="neutral">or press ⌘K</Chip>
          </main>
        )}

        {detailRow && <RowDetail row={detailRow.row} table={detailRow.path ? tableNameFor(detailRow.path) : undefined}
          sourcePath={detailRow.path} onClose={() => setDetailRow(null)} />}

        {showHistory && (
          <HistoryPanel history={history} compareId={compareSel?.id ?? null} onOpenRun={openRunResultTab} onCompare={onCompare}
            cacheResults={cacheResults} onToggleCache={toggleCacheResults}
            onRefresh={() => wsId && loadHistory(wsId)} onClose={() => setShowHistory(false)} busy={historyBusy} />
        )}
      </div>

      <CommandPalette open={paletteOpen} items={paletteItems} onClose={() => setPaletteOpen(false)} />
      <RunnerModal open={!!runner?.open} title={runner?.title || ""} sharedSql={runner ? runner.sharedSql : null} jobs={runner?.jobs || []}
        exec={execRun} onOpenResult={openRunResultTab} onClose={() => setRunner(null)} />
    </>
  );
}
