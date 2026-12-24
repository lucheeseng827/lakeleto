// Workspace shell — multi-tab state model + the Postman-style chrome around the per-tab
// TableView: a workspace switcher, the open-tab strip, the sidebar (saved connections + queries +
// file tree), and the run-history panel. The client tab model round-trips through the backend
// `Tab.view` (opaque grid state), so open tabs + their sort/filter/sql survive a reload.
import { useEffect, useMemo, useState, type CSSProperties, type DragEvent as ReactDragEvent, type ReactNode, type SyntheticEvent } from "react";
import type { Conn, DiffReport, DriftReport, Filters, Row, RunRecord, RunResponse, Sort, Workspace, WsConnection, WsMeta, WsSavedQuery, WsVariable, QueryResp , WsNote } from "./api";
import { Button, Chip, filterRows, InlineConfirm, InlineEdit, LakeletoMark, Select, StatTable, TextInput, ThemeToggle } from "./components";
import { displayPath } from "./api";
import type { NoteIndex } from "./noterefs";
import { answerNote, ResultPane } from "./chart";
import { asChart, type ChartSpec, type LayerAnswer, type ResultMode } from "./chartmath";

const VAR_RE = /\{\{\s*([\w.-]+)\s*\}\}/g;
/** Substitute `{{key}}` with the workspace variable's value (client-side, Postman-style). Unknown
 *  keys are left verbatim so a missing variable is visible rather than silently blanked. */
export function resolveVars(text: string, vars?: WsVariable[]): string {
  if (!text || !vars || !vars.length) return text;
  const map: Record<string, string> = {};
  for (const v of vars) if (v.key) map[v.key] = v.value;
  return text.replace(VAR_RE, (m, k) => (k in map ? map[k] : m));
}
/** The `{{keys}}` referenced by a string (for highlighting unresolved ones). */
export function usedVars(text: string): string[] {
  const out = new Set<string>(); let m: RegExpExecArray | null;
  const re = new RegExp(VAR_RE);
  while ((m = re.exec(text || ""))) out.add(m[1]);
  return [...out];
}

/** A tab's view of its source. `Diff` is offered only by a server that answers `GET /v1/diff`, and
 *  `Lineage` only by one that has a lineage server to ask (`GET /v1/lineage`). */
export type SubView = "Grid" | "Schema" | "Profile" | "Diff" | "Lineage" | "SQL";

export interface OpenTab {
  id: string;
  /** `mart`: a mart's versions (`path` is its directory), never persisted. `drift`: the schema
   *  variants across a directory of Parquet files (`path` is the directory), never persisted. */
  /** `note`: a note of the workspace. `path` is the note's id, and the tab's own id is made from it
   *  (`noteTabId`), so two windows that open one note have one tab for it. Persisted by the id
   *  alone: its title is the note's. */
  kind: "data" | "result" | "compare" | "launcher" | "mart" | "drift" | "note";
  title: string;
  path: string;
  sub: SubView;
  sort: Sort | null;
  filters: Filters;
  sql: string;
  connId: string | null;
  /** Read struct columns as one column per field (`?flatten=all`), for the grid and the tab's SQL. */
  flatten?: boolean;
  /** The JSON records path the tab reads its source at (`/data`; `""` = the whole document), for
   *  the grid and the tab's SQL. Absent: the reader detects the records, as it does for any file. */
  jsonPath?: string;
  /** How the SQL tab's result shows (a result tab's too), and the chart's settings. Kept with the
   *  tab, and with a query saved from it. */
  resultMode?: ResultMode;
  chart?: ChartSpec;
  // transient (never persisted)
  sqlOut?: RunResponse | null;
  sqlErr?: string | null;
  sqlBusy?: boolean;
  /** The last answer of each saved query laid over the tab's chart, or picked to be, by its id.
   *  Cleared when the tab's query runs, so the layers run again with it. */
  layerAnswers?: Record<string, LayerAnswer>;
  /** The Diff view's form and its last report: what to compare this table with (a path, a URI,
   *  or `@<snapshot>` for this table at one), the key, how to take statistics, and which side this
   *  table is. Never persisted: a restored tab opens on its grid. */
  diffWith?: string;
  diffKey?: string;
  diffStats?: "auto" | "fast" | "scan";
  diffThisIsOld?: boolean;
  diffOut?: DiffReport | null;
  diffErr?: string | null;
  /** How the table was read (path, flatten, records path) for `diffOut`, and for `diffErr`: each
   *  is shown only while the tab still reads it that way. Kept apart, since a failed Compare
   *  leaves the last report as it was. */
  diffFor?: string;
  diffErrFor?: string;
  /** The Drift tab's: the file last asked to be the reference (its path below the directory; null
   *  for the variant the most files hold), the last report, the last error, and how long the last
   *  report took to come. Never persisted: a drift is asked again when its tab is. */
  driftRef?: string | null;
  driftOut?: DriftReport | null;
  driftErr?: string | null;
  driftMs?: number;
  /** A drift request is out for the tab: no other is asked until it answers. */
  driftBusy?: boolean;
  // result tab (opened from history)
  runId?: string;
  run?: RunRecord;
  result?: QueryResp | null;
  resultErr?: string | null;
  // compare tab (two cached runs, diffed)
  runA?: RunRecord;
  runB?: RunRecord;
  resultA?: QueryResp | null;
  resultB?: QueryResp | null;
}

let seq = 0;
// A part that differs between two apps open on one workspace. A refused save is merged by id
// (`wsmerge.ts`), so two apps that each make an item in the same millisecond must not mint the
// same id for them: the clock and a counter from zero alone would.
const session = Math.random().toString(36).slice(2, 7).padEnd(5, "0");
export const newTabId = () => `tab-${Date.now().toString(36)}-${session}${(seq++).toString(36)}`;
export const basename = (p: string) => { const i = Math.max(p.lastIndexOf("/"), p.lastIndexOf("\\")); return i >= 0 ? p.slice(i + 1) : p; };
const fmtInt = (n?: number | null) => (n == null ? "?" : Number(n).toLocaleString());
/** Durations, at the precision a person cares about: milliseconds while they are small enough to
 *  read, seconds once they are not, minutes once seconds stop being a number you scan. */
const fmtMs = (ms: number): string =>
  ms < 1000 ? `${Math.round(ms)} ms`
    : ms < 60_000 ? `${(ms / 1000).toFixed(ms < 10_000 ? 1 : 0)} s`
      : `${Math.floor(ms / 60_000)}m ${Math.round((ms % 60_000) / 1000)}s`;

export function agoStr(ms: number): string {
  const s = Math.max(0, Math.floor((Date.now() - ms) / 1000));
  if (s < 60) return s + "s ago";
  const m = Math.floor(s / 60); if (m < 60) return m + "m ago";
  const h = Math.floor(m / 60); if (h < 24) return h + "h ago";
  return Math.floor(h / 24) + "d ago";
}

const DEFAULT_SQL = "SELECT * FROM t LIMIT 20";
export function newDataTab(path: string, o: { connId?: string | null; sub?: SubView; sql?: string; title?: string; flatten?: boolean; jsonPath?: string | null;
  resultMode?: ResultMode; chart?: ChartSpec } = {}): OpenTab {
  return {
    id: newTabId(), kind: "data", title: o.title || basename(path), path,
    sub: o.sub || "Grid", sort: null, filters: {}, sql: o.sql || DEFAULT_SQL, connId: o.connId ?? null,
    flatten: o.flatten || undefined, jsonPath: o.jsonPath ?? undefined,
    resultMode: o.resultMode, chart: o.chart,
  };
}

/** A "launcher" tab — the start page shown by `+`: open a source or start a query on a saved
 * connection. Transient (never persisted; buildDoc keeps only `data` tabs). */
export function newLauncherTab(): OpenTab {
  return {
    id: newTabId(), kind: "launcher", title: "New tab", path: "",
    sub: "Grid", sort: null, filters: {}, sql: "", connId: null,
  };
}

// ---- persistence: open tabs <-> backend Workspace.tabs (opaque view state) ----
interface TabView { v: 1; path: string; sub: SubView; sort: Sort | null; filters: Filters; sql: string; title: string; flatten?: boolean; jsonPath?: string;
  resultMode?: ResultMode; chart?: ChartSpec; }

/** Whether a tab is saved with the others: a dataset or a note. The rest are this window's. */
export const isKept = (t: OpenTab) => t.kind === "data" || t.kind === "note";

export const noteTabId = (noteId: string) => "tab-" + noteId;
/** A tab on a note. Its title is filled in from the note, and follows it. */
export function newNoteTab(noteId: string, title = "Note"): OpenTab {
  return { id: noteTabId(noteId), kind: "note", title, path: noteId, sub: "Grid", sort: null, filters: {}, sql: "", connId: null };
}

export function buildDoc(ws: Workspace, tabs: OpenTab[]): Workspace {
  const persistable = tabs.filter(isKept);
  return {
    ...ws,
    tabs: persistable.map((t) => t.kind === "note" ? { id: t.id, kind: "note", ref_id: t.path, view: { v: 1 } } : ({
      id: t.id, kind: "connection", ref_id: t.connId || "",
      // A diff or a lineage is not kept, so a tab saved on one reopens on its grid — also on a
      // server, or in an older app, that has no such view.
      view: { v: 1, path: t.path, sub: t.sub === "Diff" || t.sub === "Lineage" ? "Grid" : t.sub, sort: t.sort, filters: t.filters, sql: t.sql, title: t.title, flatten: t.flatten || undefined, jsonPath: t.jsonPath,
        resultMode: t.resultMode, chart: t.chart } satisfies TabView,
    })),
  };
}

export function docToTabs(ws: Workspace): OpenTab[] {
  const out: OpenTab[] = [];
  for (const t of ws.tabs || []) {
    if (t.kind === "note") { if (t.ref_id) out.push(newNoteTab(t.ref_id)); continue; }
    const v = t.view as Partial<TabView> | null;
    if (!v || typeof v.path !== "string") continue;
    out.push({
      id: t.id || newTabId(), kind: "data", title: v.title || basename(v.path), path: v.path,
      sub: v.sub || "Grid", sort: v.sort ?? null, filters: v.filters || {}, sql: v.sql || DEFAULT_SQL,
      connId: t.ref_id || null, flatten: v.flatten === true,
      // `""` is a path (the whole document), so only a missing one means detected.
      jsonPath: typeof v.jsonPath === "string" ? v.jsonPath : undefined,
      resultMode: v.resultMode === "chart" ? "chart" : undefined,
      chart: asChart(v.chart),
    });
  }
  return out;
}

// ======================================================================
// Workspace bar — title, switcher, and workspace-level actions
// ======================================================================
export function WorkspaceBar({ conn, engineName, sqlAvailable, onConnect, workspaces, wsId, onSelect, onNew, onRename, onDelete, onExport, onImport, busy, editing, onRenameDone, onDeleteDone }: {
  conn: Conn; engineName: string; sqlAvailable: boolean;
  /** Opens the connect dialog. */
  onConnect?: () => void;
  workspaces: WsMeta[]; wsId: string | null;
  onSelect: (id: string) => void; onNew: () => void; onRename: () => void; onDelete: () => void;
  onExport: () => void; onImport: (file: File) => void; busy?: boolean;
  /** The workspace's name being typed where the switcher was, or its deletion being asked. */
  editing?: "name" | "delete" | null;
  onRenameDone?: (typed: string | null) => void; onDeleteDone?: (yes: boolean) => void;
}) {
  const current = workspaces.find((w) => w.id === wsId);
  const header: CSSProperties = { display: "flex", gap: "10px", alignItems: "center", flexWrap: "wrap", padding: "var(--pad-chrome)", borderBottom: "var(--border-hairline)", background: "var(--panel)", flex: "0 0 auto" };
  return (
    <header style={header}>
      <div style={{ display: "flex", gap: "8px", alignItems: "center" }}>
        <LakeletoMark size={22} />
        <div style={{ display: "flex", flexDirection: "column", lineHeight: 1.15 }}>
          <h1 style={{ fontSize: "var(--text-ui)", margin: 0, fontWeight: "var(--weight-h1)", whiteSpace: "nowrap" }}>
            Lakeleto
          </h1>
          {conn.caps.version && (
            <span style={{ color: "var(--muted)", fontSize: "var(--text-xs)", fontFamily: "var(--font-mono)" }}>v{conn.caps.version}</span>
          )}
        </div>
      </div>
      <span style={{ color: "var(--muted)", fontSize: "var(--text-12)" }}>workspace</span>
      {editing === "name" && current && onRenameDone
        ? <InlineEdit key={current.id} value={current.name} label="workspace name" width={180} onDone={onRenameDone} />
        : <Select value={wsId || ""} onChange={onSelect} options={workspaces.map((w) => ({ value: w.id, label: w.name }))} title="switch workspace" style={{ minWidth: 160 }} />}
      <Button size="sm" onClick={onNew} title="new workspace: made at once, its name ready to type">＋ New</Button>
      <Button size="sm" onClick={onRename} disabled={!wsId} title="rename this workspace">Rename</Button>
      <Button size="sm" onClick={onExport} disabled={!wsId} title="download this workspace as a portable bundle">Export</Button>
      <label style={{ display: "inline-flex" }} title="import a workspace bundle">
        <span style={{ font: "inherit", fontSize: "var(--text-12)", padding: "3px 8px", border: "var(--border-hairline)", borderColor: "var(--line)", borderRadius: "var(--radius-sm)", cursor: "pointer", background: "var(--bg)", color: "var(--fg)", whiteSpace: "nowrap" }}>Import</span>
        <input type="file" accept=".json,application/json" style={{ display: "none" }}
          onChange={(e) => { const f = e.target.files && e.target.files[0]; if (f) onImport(f); e.currentTarget.value = ""; }} />
      </label>
      {editing === "delete" && current && onDeleteDone
        ? <InlineConfirm question={`Delete "${current.name}", with its history and cached results?`} yes="Delete" onDone={onDeleteDone} />
        : <Button size="sm" onClick={onDelete} disabled={!wsId} title="delete this workspace">Delete</Button>}
      <span style={{ flex: 1 }} />
      {busy && <span style={{ color: "var(--muted)", fontSize: "var(--text-12)" }}>saving…</span>}
      <ThemeToggle />
      <Chip>{engineName}{sqlAvailable ? " · SQL" : ""}</Chip>
      <Chip tone={conn.mode === "live" ? "indigo" : "neutral"}
        title={conn.mode === "live" ? `connected to ${conn.base || location.origin}` : "no server reached — in-memory sample tables + a localStorage workspace store"}>
        {conn.mode === "live" ? "● live" : "○ sample data"}
      </Chip>
      {onConnect && <Button size="sm" onClick={onConnect} title="connect to another Lakeleto server, or this one with another token">Connect…</Button>}
    </header>
  );
}

// ======================================================================
// Tab strip — the open-tab bar
// ======================================================================
export function TabStrip({ tabs, activeId, onSelect, onClose, onNew, onRename, onReorder, renamingId, onRenameDone }: {
  tabs: OpenTab[]; activeId: string | null; onSelect: (id: string) => void; onClose: (id: string) => void; onNew: () => void; onRename?: (id: string) => void;
  onReorder?: (fromId: string, toId: string) => void;
  /** The tab whose title is being typed in place, and where the typing goes. */
  renamingId?: string | null; onRenameDone?: (id: string, typed: string | null) => void;
}) {
  const bar: CSSProperties = { display: "flex", alignItems: "stretch", gap: 0, borderBottom: "var(--border-hairline)", background: "var(--panel)", overflowX: "auto", flex: "0 0 auto" };
  const [dragId, setDragId] = useState<string | null>(null);
  const [overId, setOverId] = useState<string | null>(null);
  return (
    <div style={bar}>
      {tabs.map((t) => {
        const active = t.id === activeId;
        const isOver = onReorder && overId === t.id && dragId != null && dragId !== t.id;
        return (
          <div key={t.id} onClick={() => onSelect(t.id)} title={displayPath(t.path)}
            draggable={!!onReorder && renamingId !== t.id}
            onDragStart={() => onReorder && setDragId(t.id)}
            onDragEnd={() => { setDragId(null); setOverId(null); }}
            onDragOver={(e) => { if (onReorder && dragId && dragId !== t.id) { e.preventDefault(); if (overId !== t.id) setOverId(t.id); } }}
            onDrop={() => { if (onReorder && dragId) onReorder(dragId, t.id); setDragId(null); setOverId(null); }}
            style={{ display: "flex", alignItems: "center", gap: 6, padding: "6px 8px 6px 12px", cursor: onReorder ? "grab" : "pointer", whiteSpace: "nowrap",
              borderRight: "var(--border-hairline)", borderBottom: `var(--accent-underline) solid ${active ? "var(--accent)" : "transparent"}`,
              boxShadow: isOver ? "inset 2px 0 0 0 var(--accent)" : undefined,
              opacity: dragId === t.id ? 0.5 : 1,
              background: active ? "var(--bg)" : "transparent", color: active ? "var(--fg)" : "var(--muted)", fontSize: "var(--text-12)", maxWidth: 220 }}>
            <span style={{ opacity: 0.7 }}>{t.kind === "compare" ? "⇄" : t.kind === "result" ? "▤" : t.kind === "mart" ? "◈" : t.kind === "drift" ? "≋" : t.kind === "note" ? "✎" : t.sub === "SQL" ? "λ" : "▦"}</span>
            {renamingId === t.id && onRenameDone
              ? <InlineEdit value={t.title} label="tab title" width={150} onDone={(typed) => onRenameDone(t.id, typed)} />
              : <span style={{ overflow: "hidden", textOverflow: "ellipsis" }} onDoubleClick={(e) => { e.stopPropagation(); onRename && onRename(t.id); }} title="double-click to rename">{t.title}</span>}
            <span role="button" tabIndex={0} aria-label="close tab"
              onClick={(e) => { e.stopPropagation(); onClose(t.id); }}
              onKeyDown={(e) => { if (e.key === "Enter" || e.key === " ") { e.preventDefault(); e.stopPropagation(); onClose(t.id); } }}
              style={{ marginLeft: 2, padding: "0 4px", borderRadius: 4, color: "var(--muted)" }}>×</span>
          </div>
        );
      })}
      <button onClick={onNew} title="new tab" style={{ border: "none", background: "transparent", cursor: "pointer", color: "var(--muted)", padding: "0 12px", fontSize: "var(--text-ui)" }}>＋</button>
    </div>
  );
}

// ---- a hoverable sidebar row with optional pin / edit / delete actions ----
function SideRow({ icon, label, sub, onClick, onDelete, onPin, pinned, onEdit, editing, title, indent, extra, notes, onOpenNote }: {
  icon: string; label: string; sub?: string; onClick: () => void; onDelete?: () => void;
  onPin?: () => void; pinned?: boolean; onEdit?: () => void; title?: string; indent?: boolean;
  /** The description being typed in place, under the label. */
  editing?: { value: string; onDone: (typed: string | null) => void };
  /** One more action, shown on hover beside the others. */
  extra?: { glyph: string; lbl: string; on: () => void };
  /** The notes about it: how many, beside its name. One opens at a click; more are listed. */
  notes?: WsNote[]; onOpenNote?: (n: WsNote) => void;
}) {
  const [hover, setHover] = useState(false);
  const [listed, setListed] = useState(false);
  const about = onOpenNote ? notes ?? [] : [];
  const act = (fn?: () => void) => (e: SyntheticEvent) => { e.stopPropagation(); fn && fn(); };
  const IconBtn = ({ on, glyph, lbl, active }: { on?: () => void; glyph: string; lbl: string; active?: boolean }) =>
    on ? <span role="button" tabIndex={0} aria-label={lbl} title={lbl} onClick={act(on)}
      onKeyDown={(e) => { if (e.key === "Enter" || e.key === " ") { e.preventDefault(); act(on)(e); } }}
      style={{ color: active ? "var(--accent)" : "var(--muted)", padding: "0 3px" }}>{glyph}</span> : null;
  return (<>
    <div role="button" tabIndex={0} onClick={onClick} title={title}
      onKeyDown={(e) => { if (e.key === "Enter" || e.key === " ") { e.preventDefault(); onClick(); } }}
      onMouseEnter={() => setHover(true)} onMouseLeave={() => setHover(false)}
      style={{ display: "flex", gap: "var(--space-4)", alignItems: "center", padding: "3px 6px", paddingLeft: indent ? 18 : 6, borderRadius: 6, cursor: "pointer", fontSize: "var(--text-base)", background: hover ? "var(--hover)" : "transparent" }}>
      <span style={{ width: 14, textAlign: "center", color: "var(--muted)", flex: "0 0 auto" }}>{icon}</span>
      <span style={{ display: "flex", flexDirection: "column", overflow: "hidden", flex: 1 }}>
        <span style={{ overflow: "hidden", textOverflow: "ellipsis", whiteSpace: "nowrap" }}>{label}</span>
        {editing
          ? <InlineEdit value={editing.value} label="description" width="100%" onDone={editing.onDone} />
          : sub && <span style={{ color: "var(--muted)", fontSize: "var(--text-xs)", overflow: "hidden", textOverflow: "ellipsis", whiteSpace: "nowrap" }}>{sub}</span>}
      </span>
      {about.length > 0 && <IconBtn glyph={`✎${about.length}`} active={listed}
        lbl={about.length === 1 ? `open the note about ${label}: ${about[0].title}` : `${about.length} notes about ${label}`}
        on={() => (about.length === 1 ? onOpenNote!(about[0]) : setListed((v) => !v))} />}
      {(pinned || hover) && <IconBtn on={onPin} glyph={pinned ? "★" : "☆"} lbl={pinned ? "unpin" : "pin"} active={pinned} />}
      {hover && <IconBtn on={onEdit} glyph="✎" lbl="edit description" />}
      {hover && extra && <IconBtn on={extra.on} glyph={extra.glyph} lbl={extra.lbl} />}
      {hover && <IconBtn on={onDelete} glyph="×" lbl="remove" />}
    </div>
    {listed && about.length > 1 && about.map((n) => (
      <div key={n.id} role="button" tabIndex={0} onClick={() => onOpenNote!(n)}
        onKeyDown={(e) => { if (e.key === "Enter" || e.key === " ") { e.preventDefault(); onOpenNote!(n); } }}
        style={{ padding: "2px 6px 2px 32px", cursor: "pointer", fontSize: "var(--text-12)", color: "var(--muted)", overflow: "hidden", textOverflow: "ellipsis", whiteSpace: "nowrap" }}>✎ {n.title}</div>
    ))}
  </>);
}

/** A sidebar section: a collapsible header (click to toggle) with an optional drag handle so the
 * user can reorder sections. `drag` is omitted for non-reorderable uses. */
function Section({ title, action, children, collapsed, onToggle, drag }: {
  title: string; action?: ReactNode; children: ReactNode;
  collapsed?: boolean; onToggle?: () => void;
  drag?: {
    onDragStart: () => void; onDragEnd: () => void;
    onDragOver: (e: ReactDragEvent) => void; onDrop: () => void; isTarget?: boolean;
  };
}) {
  return (
    <div style={{ marginBottom: "var(--space-6)", borderRadius: 6, ...(drag?.isTarget ? { outline: "2px dashed var(--accent)", outlineOffset: 2 } : {}) }}
      onDragOver={drag?.onDragOver} onDrop={drag?.onDrop}>
      <div style={{ display: "flex", alignItems: "center", gap: 4, marginBottom: 4 }}>
        {drag && (
          <span draggable onDragStart={drag.onDragStart} onDragEnd={drag.onDragEnd} title="drag to reorder"
            style={{ cursor: "grab", color: "var(--muted)", fontSize: "var(--text-xs)", userSelect: "none", padding: "0 1px" }}>⠿</span>
        )}
        <span role="button" tabIndex={0} onClick={onToggle}
          onKeyDown={(e) => { if (e.key === "Enter" || e.key === " ") { e.preventDefault(); onToggle?.(); } }}
          title={collapsed ? "expand" : "collapse"}
          style={{ display: "flex", alignItems: "center", gap: 4, cursor: onToggle ? "pointer" : "default", fontSize: "var(--text-xs)", textTransform: "uppercase", letterSpacing: "0.06em", color: "var(--muted)", fontWeight: "var(--weight-semibold)" }}>
          <span style={{ fontSize: 9, width: 8, display: "inline-block" }}>{collapsed ? "▸" : "▾"}</span>{title}
        </span>
        <span style={{ flex: 1 }} />
        {action}
      </div>
      {!collapsed && children}
    </div>
  );
}

const hint: CSSProperties = { color: "var(--muted)", fontSize: "var(--text-xs)", padding: "2px 6px" };
const byPinned = <T extends { pinned?: boolean }>(a: T, b: T) => (b.pinned ? 1 : 0) - (a.pinned ? 1 : 0);

// ---- variables editor (Postman-style {{key}} environment) ----
function VariablesEditor({ variables, mutate }: { variables: WsVariable[]; mutate: (fn: (ws: Workspace) => Workspace) => void }) {
  const set = (i: number, patch: Partial<WsVariable>) => mutate((w) => ({ ...w, variables: (w.variables || []).map((v, j) => (j === i ? { ...v, ...patch } : v)) }));
  const del = (i: number) => mutate((w) => ({ ...w, variables: (w.variables || []).filter((_, j) => j !== i) }));
  const add = () => mutate((w) => ({ ...w, variables: [...(w.variables || []), { key: "", value: "" }] }));
  return (
    <div>
      {variables.length === 0 && <div style={hint}>Add a variable, then use <code>{"{{key}}"}</code> in any SQL or path.</div>}
      {variables.map((v, i) => (
        <div key={i} style={{ display: "flex", gap: 4, alignItems: "center", marginBottom: 3 }}>
          <TextInput value={v.key} onChange={(x) => set(i, { key: x })} placeholder="key" size="sm" style={{ flex: "0 0 40%" }} />
          <span style={{ color: "var(--muted)" }}>=</span>
          <TextInput value={v.value} onChange={(x) => set(i, { value: x })} placeholder="value" size="sm" />
          <span role="button" tabIndex={0} aria-label="remove variable" onClick={() => del(i)}
            onKeyDown={(e) => { if (e.key === "Enter" || e.key === " ") { e.preventDefault(); del(i); } }}
            style={{ color: "var(--muted)", padding: "0 3px", cursor: "pointer" }}>×</span>
        </div>
      ))}
      <Button size="sm" onClick={add} style={{ marginTop: 2 }}>＋ Variable</Button>
    </div>
  );
}

type ConnKind = "sqlite" | "postgres" | "mysql" | "file";
// Split a stored connection back into editable form fields (kind / path / table / label / desc).
function connToForm(c: WsConnection): { kind: ConnKind; path: string; table: string } {
  const m = /^(sqlite|postgres|postgresql|mysql):/i.exec(c.path);
  if (m) {
    const [base, qs] = c.path.split("?");
    const table = new URLSearchParams(qs || "").get("table") || "";
    const scheme = m[1].toLowerCase();
    if (scheme === "sqlite") return { kind: "sqlite", path: base.replace(/^sqlite:\/\/\/?/i, ""), table };
    return { kind: scheme === "mysql" ? "mysql" : "postgres", path: base, table };
  }
  return { kind: "file", path: c.path, table: "" };
}

// Add/edit connection form: a local file/URI, or a SQLite database (built into a
// `sqlite:///…?table=` URI). Shown inline in the Connections section via ＋ (add) or the ✎ on a
// row (edit its properties). `initial` prefills for editing.
function AddConnectionForm({ initial, onSubmit, onCancel }: {
  initial?: WsConnection | null;
  onSubmit: (c: { label: string; path: string; format?: string | null; description?: string | null }) => void;
  onCancel: () => void;
}) {
  const pre = initial ? connToForm(initial) : null;
  const [kind, setKind] = useState<ConnKind>(pre?.kind ?? "sqlite");
  const [path, setPath] = useState(pre?.path ?? "");
  const [table, setTable] = useState(pre?.table ?? "");
  const [label, setLabel] = useState(initial?.label ?? "");
  const [desc, setDesc] = useState(initial?.description ?? "");
  const isDb = kind !== "file";
  const submit = () => {
    const p = path.trim();
    if (!p) return;
    const description = desc.trim() || null;
    const withTable = (uri: string) => {
      const t = table.trim();
      return t && !/[?&]table=/.test(uri) ? uri + (uri.includes("?") ? "&" : "?") + "table=" + encodeURIComponent(t) : uri;
    };
    if (kind === "sqlite") {
      const file = p.replace(/\\/g, "/");
      // A non-sqlite URI pasted into the SQLite tab (e.g. s3:// / gs:// / az://) is a plain source,
      // not a SQLite file — don't wrap it in sqlite:///. (Handles the common mistake.)
      if (/^[a-z][a-z0-9+.-]*:\/\//i.test(file) && !/^sqlite:/i.test(file)) {
        onSubmit({ label: label.trim() || basename(file.split("?")[0]), path: file, format: null, description });
        return;
      }
      const uri = withTable(/^sqlite:/i.test(file) ? file : `sqlite:///${file.replace(/^\/+/, "")}`);
      onSubmit({ label: label.trim() || table.trim() || basename(file.split("?")[0]), path: uri, format: "database", description });
    } else if (kind === "postgres" || kind === "mysql") {
      const scheme = kind === "mysql" ? "mysql" : "postgres";
      const uri = withTable(/^(postgres|postgresql|mysql):\/\//i.test(p) ? p : `${scheme}://${p}`);
      onSubmit({ label: label.trim() || table.trim() || kind, path: uri, format: "database", description });
    } else {
      onSubmit({ label: label.trim() || basename(p), path: p, format: null, description });
    }
  };
  const lbl: CSSProperties = { fontSize: "var(--text-xs)", color: "var(--muted)", display: "block", marginBottom: 2 };
  const field: CSSProperties = { marginBottom: 6 };
  const pathLabel = kind === "sqlite" ? "Database file path" : kind === "file" ? "File path or URI" : "Connection URI";
  const pathPlaceholder = kind === "sqlite" ? "C:\\data\\app.db"
    : kind === "postgres" ? "postgres://user:{{PGPASS}}@host:5432/db"
    : kind === "mysql" ? "mysql://user:{{MYSQLPASS}}@host:3306/db"
    : "C:\\data\\file.parquet  ·  s3://bucket/x.parquet";
  return (
    <div style={{ border: "var(--border-hairline)", borderRadius: "var(--radius-sm)", padding: "var(--space-5)", marginBottom: 8, background: "var(--bg)" }}>
      <div style={{ display: "flex", gap: 3, marginBottom: 8 }}>
        {(["sqlite", "postgres", "mysql", "file"] as const).map((k) => (
          <button key={k} onClick={() => setKind(k)}
            style={{ flex: 1, padding: "4px 2px", fontSize: "var(--text-xs)", border: "var(--border-hairline)", borderRadius: "var(--radius-sm)", cursor: "pointer",
              background: kind === k ? "var(--accent)" : "var(--panel)", color: kind === k ? "var(--accent-fg)" : "var(--fg)" }}>
            {k === "sqlite" ? "SQLite" : k === "postgres" ? "Postgres" : k === "mysql" ? "MySQL" : "File"}
          </button>
        ))}
      </div>
      <div style={field}>
        <label style={lbl}>{pathLabel}</label>
        <TextInput value={path} onChange={setPath} placeholder={pathPlaceholder}
          onKeyDown={(e) => { if (e.key === "Enter") submit(); }} />
      </div>
      {(kind === "postgres" || kind === "mysql") && (
        <div style={{ ...lbl, marginTop: -2, marginBottom: 6 }}>
          Tip: put the password in a <code>{"{{VAR}}"}</code> and define it under Variables, so it isn't stored in the workspace file.
        </div>
      )}
      {isDb && (
        <div style={field}>
          <label style={lbl}>Table (optional — leave blank to browse tables)</label>
          <TextInput value={table} onChange={setTable} placeholder="orders" onKeyDown={(e) => { if (e.key === "Enter") submit(); }} />
        </div>
      )}
      <div style={field}>
        <label style={lbl}>Label (optional)</label>
        <TextInput value={label} onChange={setLabel} placeholder="my connection" onKeyDown={(e) => { if (e.key === "Enter") submit(); }} />
      </div>
      <div style={field}>
        <label style={lbl}>Description (optional)</label>
        <TextInput value={desc} onChange={setDesc} mono={false} placeholder="notes" onKeyDown={(e) => { if (e.key === "Enter") submit(); }} />
      </div>
      <div style={{ display: "flex", gap: 6, justifyContent: "flex-end", marginTop: 2 }}>
        <Button size="sm" onClick={onCancel}>Cancel</Button>
        <Button size="sm" variant="primary" disabled={!path.trim()} onClick={submit}>{initial ? "Save" : "Add"}</Button>
      </div>
    </div>
  );
}

// ======================================================================
// Sidebar — connections, saved queries (grouped into folders), variables, files
// ======================================================================
export function Sidebar({ ws, listing, mutate, onOpenConnection, onOpenQuery, onRunFolder, onOpenFile, onOpenDir, onOpenMart, onOpenDrift, onOpenInDagpane, onOpenNote, onNewNote, noteIndex }: {
  ws: Workspace | null;
  listing: { dir: string; parent?: string | null; entries: { name: string; path: string; kind: "dir" | "file"; size?: number | null; format?: string | null }[] } | null;
  mutate: (fn: (ws: Workspace) => Workspace) => void;
  onOpenConnection: (c: WsConnection) => void; onOpenQuery: (q: WsSavedQuery) => void;
  onRunFolder: (folder: string) => void;
  /** Write a dagpane dashboard for a saved query; absent when the server cannot serve one. */
  onOpenInDagpane?: (q: WsSavedQuery) => void;
  onOpenFile: (p: string) => void; onOpenDir: (d: string) => void;
  /** Open a mart's versions. Absent when the server lists none (before protocol 1.6, or offline):
   *  a mart's directory is then a folder, as any other. */
  onOpenMart?: (d: string) => void;
  /** Open the schema drift across a directory's Parquet files. Absent when the server answers no
   *  `GET /v1/drift` (before protocol 1.8, or offline). */
  onOpenDrift?: (d: string) => void;
  /** Open a note, and start a new one. Absent when the server keeps no notes (before protocol
   *  1.17): the section is then not shown, since a note written there would not be saved. */
  onOpenNote?: (n: WsNote) => void; onNewNote?: () => void;
  /** Which notes are about each source and saved query. */
  noteIndex: NoteIndex;
}) {
  const [collapsed, setCollapsed] = useState<Record<string, boolean>>({}); // saved-query FOLDER collapse (keyed by folder name)
  const [noteCollapsed, setNoteCollapsed] = useState<Record<string, boolean>>({}); // the same for notes
  const aside: CSSProperties = { flex: "0 0 260px", borderRight: "var(--border-hairline)", overflow: "auto", padding: "var(--space-5)", background: "var(--panel)", display: "flex", flexDirection: "column" };

  // --- reorderable + collapsible sidebar sections (persisted) ---
  // Files is first by default — it's the "browse to your data" entry point.
  const DEFAULT_ORDER = ["files", "connections", "queries", "notes", "variables"];
  const [order, setOrder] = useState<string[]>(() => {
    try {
      const s = JSON.parse(localStorage.getItem("lakeleto-sidebar-order") || "null");
      // A saved order from before a section existed keeps its order and gains the section
      // where the default has it, after the one before it there.
      if (Array.isArray(s)) {
        const kept = s.filter((x): x is string => DEFAULT_ORDER.includes(x)).filter((x, i, a) => a.indexOf(x) === i);
        for (const id of DEFAULT_ORDER) {
          if (kept.includes(id)) continue;
          const before = DEFAULT_ORDER[DEFAULT_ORDER.indexOf(id) - 1];
          kept.splice(before ? kept.indexOf(before) + 1 : 0, 0, id);
        }
        return kept;
      }
    } catch { /* ignore */ }
    return DEFAULT_ORDER;
  });
  const [secCollapsed, setSecCollapsed] = useState<Record<string, boolean>>(() => {
    try { return JSON.parse(localStorage.getItem("lakeleto-sidebar-collapsed") || "{}"); } catch { return {}; }
  });
  const [dragId, setDragId] = useState<string | null>(null);
  const [overId, setOverId] = useState<string | null>(null);
  useEffect(() => { try { localStorage.setItem("lakeleto-sidebar-order", JSON.stringify(order)); } catch { /* ignore */ } }, [order]);
  useEffect(() => { try { localStorage.setItem("lakeleto-sidebar-collapsed", JSON.stringify(secCollapsed)); } catch { /* ignore */ } }, [secCollapsed]);
  const toggleSec = (id: string) => setSecCollapsed((c) => ({ ...c, [id]: !c[id] }));
  const reorder = (from: string, to: string) => {
    if (from === to) return;
    setOrder((o) => { const a = o.filter((x) => x !== from); const i = a.indexOf(to); a.splice(i < 0 ? a.length : i, 0, from); return a; });
  };
  const connections = ws?.connections || [];
  const queries = ws?.saved_queries || [];
  const variables = ws?.variables || [];

  // The row whose description is being typed in place.
  const [editingDesc, setEditingDesc] = useState<string | null>(null);
  const editDesc = (kind: "conn" | "query", id: string, d: string | null) => {
    setEditingDesc(null);
    if (d == null) return;
    const val = d.trim() || null;
    if (kind === "conn") mutate((w) => ({ ...w, connections: w.connections.map((c) => (c.id === id ? { ...c, description: val } : c)) }));
    else mutate((w) => ({ ...w, saved_queries: w.saved_queries.map((q) => (q.id === id ? { ...q, description: val } : q)) }));
  };
  const pinConn = (id: string) => mutate((w) => ({ ...w, connections: w.connections.map((c) => (c.id === id ? { ...c, pinned: !c.pinned } : c)) }));
  const delConn = (id: string) => mutate((w) => ({ ...w, connections: w.connections.filter((c) => c.id !== id) }));
  const pinQuery = (id: string) => mutate((w) => ({ ...w, saved_queries: w.saved_queries.map((q) => (q.id === id ? { ...q, pinned: !q.pinned } : q)) }));
  const delQuery = (id: string) => mutate((w) => ({ ...w, saved_queries: w.saved_queries.filter((q) => q.id !== id) }));
  // Notes, pinned first and then by folder, as saved queries are. Removing the last leaves an
  // empty list, which is what tells the server there are none: a missing key would keep them.
  const notes = [...(ws?.notes || [])].sort((a, b) => Number(!!b.pinned) - Number(!!a.pinned));
  const pinNote = (id: string) => mutate((w) => ({ ...w, notes: (w.notes || []).map((n) => (n.id === id ? { ...n, pinned: !n.pinned } : n)) }));
  const delNote = (id: string) => mutate((w) => ({ ...w, notes: (w.notes || []).filter((n) => n.id !== id) }));
  const noteFolders = new Map<string, WsNote[]>();
  const looseNotes: WsNote[] = [];
  for (const n of notes) { if (n.folder) noteFolders.set(n.folder, [...(noteFolders.get(n.folder) || []), n]); else looseNotes.push(n); }
  const noteRow = (n: WsNote, indent?: boolean) => (
    <SideRow key={n.id} icon="✎" label={n.title} indent={indent} onClick={() => onOpenNote?.(n)}
      onDelete={() => delNote(n.id)} onPin={() => pinNote(n.id)} pinned={!!n.pinned}
      title={n.body_md.slice(0, 200) || "an empty note"} />
  );

  // Add/edit-connection form (a file path or a database URI) shown inline in the Connections section.
  const [addingConn, setAddingConn] = useState(false);
  const [editingConn, setEditingConn] = useState<WsConnection | null>(null);
  type ConnForm = { label: string; path: string; format?: string | null; description?: string | null };
  const addConn = (c: ConnForm) => {
    const conn: WsConnection = { id: "conn-" + newTabId(), label: c.label, path: c.path, format: c.format ?? null, description: c.description ?? null };
    mutate((w) => ({ ...w, connections: [...w.connections, conn] }));
    setAddingConn(false);
    onOpenConnection(conn);
  };
  const updateConn = (id: string, c: ConnForm) => {
    mutate((w) => ({ ...w, connections: w.connections.map((x) => (x.id === id ? { ...x, label: c.label, path: c.path, format: c.format ?? null, description: c.description ?? null } : x)) }));
    setEditingConn(null);
  };

  // group queries by folder (undefined → ungrouped, rendered first)
  const folders = new Map<string, WsSavedQuery[]>();
  const ungrouped: WsSavedQuery[] = [];
  for (const q of [...queries].sort(byPinned)) {
    if (q.folder) { if (!folders.has(q.folder)) folders.set(q.folder, []); folders.get(q.folder)!.push(q); }
    else ungrouped.push(q);
  }
  const queryRow = (q: WsSavedQuery, indent?: boolean) => (
    <SideRow key={q.id} icon="λ" label={q.name} sub={q.description || undefined} indent={indent} notes={noteIndex.queries.get(q.id)} onOpenNote={onOpenNote}
      onClick={() => onOpenQuery(q)} onDelete={() => delQuery(q.id)} onPin={() => pinQuery(q.id)} pinned={q.pinned}
      onEdit={() => setEditingDesc(q.id)} title={q.sql}
      editing={editingDesc === q.id ? { value: q.description || "", onDone: (d) => editDesc("query", q.id, d) } : undefined}
      extra={onOpenInDagpane ? { glyph: "◫", lbl: "open in dagpane: download a dashboard that reads this query live", on: () => onOpenInDagpane(q) } : undefined} />
  );

  // Each section rendered by id, so the order can be reordered + persisted.
  const sections: Record<string, { title: string; body: ReactNode; action?: ReactNode }> = {
    files: {
      title: `Files${listing ? ` · ${listing.entries.filter((e) => e.kind === "dir").length} dirs / ${listing.entries.filter((e) => e.kind === "file").length} files` : ""}`,
      action: listing && onOpenDrift ? (
        <span role="button" tabIndex={0} aria-label="schema drift of this folder"
          title="Schema drift: the columns each of this folder's Parquet files holds, from their footers, and which ones differ"
          onClick={(e) => { e.stopPropagation(); onOpenDrift(listing.dir); }}
          onKeyDown={(e) => { if (e.key === "Enter" || e.key === " ") { e.preventDefault(); e.stopPropagation(); onOpenDrift(listing.dir); } }}
          style={{ cursor: "pointer", color: "var(--muted)", fontSize: "var(--text-ui)", lineHeight: 1, padding: "0 2px" }}>≋</span>
      ) : undefined,
      body: listing ? (
        <div>
          {listing.parent != null && (
            <SideRow icon="↑" label=".. (up a folder)" onClick={() => onOpenDir(listing.parent!)} title={listing.parent} />
          )}
          {listing.entries.map((e) => (e.kind === "dir" && e.format === "mart" && onOpenMart
            ? <SideRow key={e.path} icon="◈" label={e.name} sub="mart — click for its versions"
                onClick={() => onOpenMart(e.path)} title={displayPath(e.path)} />
            : <SideRow key={e.path} icon={e.kind === "dir" ? "▸" : "▦"} label={e.name}
                sub={e.kind === "dir" ? "folder — click to open" : undefined}
                onClick={() => (e.kind === "dir" ? onOpenDir(e.path) : onOpenFile(e.path))} title={displayPath(e.path)}
                extra={e.kind === "dir" && onOpenDrift ? { glyph: "≋", lbl: "schema drift: the columns each of this folder's Parquet files holds, from their footers", on: () => onOpenDrift(e.path) } : undefined} />
          ))}
          {listing.entries.length === 0 && listing.parent == null && <div style={hint}>Empty folder.</div>}
        </div>
      ) : <div style={hint}>Start the server with a folder — <code>serve --root your-folder</code> — to browse files here.</div>,
    },
    connections: {
      title: `Connections (${connections.length})`,
      action: (
        <span role="button" tabIndex={0} title="add a connection (file or database)"
          onClick={(e) => { e.stopPropagation(); setEditingConn(null); setAddingConn((v) => !v); }}
          onKeyDown={(e) => { if (e.key === "Enter" || e.key === " ") { e.preventDefault(); setEditingConn(null); setAddingConn((v) => !v); } }}
          style={{ cursor: "pointer", color: "var(--muted)", fontSize: "var(--text-ui)", lineHeight: 1, padding: "0 2px" }}>＋</span>
      ),
      body: (
        <>
          {(addingConn || editingConn) && (
            <AddConnectionForm initial={editingConn}
              onSubmit={editingConn ? (c) => updateConn(editingConn.id, c) : addConn}
              onCancel={() => { setAddingConn(false); setEditingConn(null); }} />
          )}
          {connections.length === 0 && !addingConn && <div style={hint}>Add a source with ＋, or save one with ⭑ in a tab.</div>}
          {[...connections].sort(byPinned).map((c) => (
            <SideRow key={c.id} icon={c.format === "database" ? "🗄" : "▤"} label={c.label} notes={noteIndex.sources.get(c.id)} onOpenNote={onOpenNote}
              sub={c.description || (c.format === "database" ? "database" : undefined)}
              onClick={() => onOpenConnection(c)} onDelete={() => delConn(c.id)} onPin={() => pinConn(c.id)} pinned={c.pinned}
              onEdit={() => { setAddingConn(false); setEditingConn(c); }} title={displayPath(c.path)} />
          ))}
        </>
      ),
    },
    queries: {
      title: `Saved queries (${queries.length})`,
      body: (
        <>
          {queries.length === 0 && <div style={hint}>Save a query from the SQL tab (name it <code>folder/name</code> to group it).</div>}
          {ungrouped.map((q) => queryRow(q))}
          {[...folders.entries()].map(([folder, qs]) => {
            const open = !collapsed[folder];
            return (
              <div key={folder}>
                <div style={{ display: "flex", alignItems: "center", gap: 4, padding: "3px 6px", cursor: "pointer", borderRadius: 6 }}>
                  <span role="button" tabIndex={0} onClick={() => setCollapsed((c) => ({ ...c, [folder]: open }))}
                    onKeyDown={(e) => { if (e.key === "Enter" || e.key === " ") { e.preventDefault(); setCollapsed((c) => ({ ...c, [folder]: open })); } }}
                    style={{ flex: 1, display: "flex", gap: 4, alignItems: "center", color: "var(--muted)", fontSize: "var(--text-12)" }}>
                    <span>{open ? "▾" : "▸"}</span><span>▦ {folder}</span><span>({qs.length})</span>
                  </span>
                  <span role="button" tabIndex={0} aria-label="run all in folder" title="run every query in this folder"
                    onClick={() => onRunFolder(folder)} onKeyDown={(e) => { if (e.key === "Enter") onRunFolder(folder); }}
                    style={{ color: "var(--muted)", padding: "0 3px", cursor: "pointer" }}>▶</span>
                </div>
                {open && qs.map((q) => queryRow(q, true))}
              </div>
            );
          })}
          {queries.length > 0 && <div style={{ ...hint, marginTop: 2 }}>Right-click a query row's ▶… use “Run across” from ⌘K.</div>}
        </>
      ),
    },
    notes: {
      title: `Notes (${notes.length})`,
      action: onNewNote ? (
        <span role="button" tabIndex={0} aria-label="new note" title="Write a note in this workspace"
          onClick={(e) => { e.stopPropagation(); onNewNote(); }}
          onKeyDown={(e) => { if (e.key === "Enter" || e.key === " ") { e.preventDefault(); e.stopPropagation(); onNewNote(); } }}
          style={{ cursor: "pointer", color: "var(--muted)", padding: "0 4px" }}>＋</span>
      ) : undefined,
      body: (
        <>
          {notes.length === 0 && <div style={hint}>Write what a query shows and why, in Markdown, with links to the queries and sources it is about. Title one <code>folder/title</code> to group it.</div>}
          {looseNotes.map((n) => noteRow(n))}
          {[...noteFolders.entries()].map(([folder, ns]) => {
            const key = "note:" + folder, open = !noteCollapsed[folder];
            return (
              <div key={key}>
                <div role="button" tabIndex={0} onClick={() => setNoteCollapsed((c) => ({ ...c, [folder]: open }))}
                  onKeyDown={(e) => { if (e.key === "Enter" || e.key === " ") { e.preventDefault(); setNoteCollapsed((c) => ({ ...c, [folder]: open })); } }}
                  style={{ display: "flex", gap: 4, alignItems: "center", padding: "3px 6px", cursor: "pointer", color: "var(--muted)", fontSize: "var(--text-12)" }}>
                  <span>{open ? "▾" : "▸"}</span><span>✎ {folder}</span><span>({ns.length})</span>
                </div>
                {open && ns.map((n) => noteRow(n, true))}
              </div>
            );
          })}
        </>
      ),
    },
    variables: {
      title: `Variables (${variables.length})`,
      body: <VariablesEditor variables={variables} mutate={mutate} />,
    },
  };

  return (
    <aside style={aside}>
      {order.filter((id) => sections[id] && (id !== "notes" || onOpenNote)).map((id) => (
        <Section key={id} title={sections[id].title} action={sections[id].action}
          collapsed={!!secCollapsed[id]} onToggle={() => toggleSec(id)}
          drag={{
            onDragStart: () => setDragId(id),
            onDragEnd: () => { setDragId(null); setOverId(null); },
            onDragOver: (e) => { e.preventDefault(); if (dragId && dragId !== id && overId !== id) setOverId(id); },
            onDrop: () => { if (dragId) reorder(dragId, id); setDragId(null); setOverId(null); },
            isTarget: overId === id && dragId != null && dragId !== id,
          }}>
          {sections[id].body}
        </Section>
      ))}
    </aside>
  );
}

// ======================================================================
// History panel — the workspace run store
// ======================================================================
/** What this workspace has actually done, computed from the run history already on screen.
 *
 *  No new endpoint and no new state: `RunRecord` carries `at_ms`, `status`, `row_count` and
 *  `duration_ms`, and the history call already returns them. The panel listed those runs one by
 *  one and never added them up, which is the one question you cannot answer by reading a list —
 *  "is this getting slower, and what is the slow one".
 */
function UsageSummary({ history }: { history: RunRecord[] }) {
  const stats = useMemo(() => {
    if (!history.length) return null;
    const ok = history.filter((r) => r.status === "ok");
    const rows = ok.reduce((a, r) => a + (r.row_count || 0), 0);
    const ms = history.reduce((a, r) => a + (r.duration_ms || 0), 0);
    // Slowest *successful* run: a failure's duration measures how long it took to give up, which
    // is not the same quantity and would sit at the top of the list for the wrong reason.
    const slowest = ok.reduce<RunRecord | null>(
      (best, r) => (!best || r.duration_ms > best.duration_ms ? r : best), null);
    return { runs: history.length, failed: history.length - ok.length, rows, ms, slowest };
  }, [history]);
  if (!stats) return null;
  const cell: CSSProperties = { display: "flex", flexDirection: "column", gap: 1 };
  const num: CSSProperties = { fontFamily: "var(--font-mono)", fontSize: "var(--text-12)", color: "var(--fg)" };
  const cap: CSSProperties = { fontSize: "var(--text-xs)", color: "var(--muted)" };
  return (
    <div style={{ padding: "8px var(--space-4)", borderBottom: "var(--border-hairline)", display: "flex", flexDirection: "column", gap: 6 }}>
      <div style={{ display: "flex", gap: 14 }}>
        <div style={cell}>
          <span style={num}>{fmtInt(stats.runs)}{stats.failed > 0 && <span style={{ color: "var(--err-fg)" }}> ({stats.failed} failed)</span>}</span>
          <span style={cap}>runs</span>
        </div>
        <div style={cell}>
          <span style={num}>{fmtInt(stats.rows)}</span>
          <span style={cap}>rows read</span>
        </div>
        <div style={cell}>
          <span style={num}>{fmtMs(stats.ms)}</span>
          <span style={cap}>total time</span>
        </div>
      </div>
      {stats.slowest && (
        <div style={{ ...cap, overflow: "hidden", textOverflow: "ellipsis", whiteSpace: "nowrap" }}
          title={stats.slowest.sql || stats.slowest.source_path}>
          slowest {fmtMs(stats.slowest.duration_ms)} ·{" "}
          <span style={{ fontFamily: "var(--font-mono)" }}>
            {stats.slowest.sql ? stats.slowest.sql.replace(/\s+/g, " ").trim() : "scan " + basename(stats.slowest.source_path)}
          </span>
        </div>
      )}
    </div>
  );
}

export function HistoryPanel({ history, onOpenRun, onCompare, compareId, onRefresh, onClose, busy, cacheResults, onToggleCache }: {
  history: RunRecord[]; onOpenRun: (r: RunRecord) => void; onCompare: (r: RunRecord) => void; compareId?: string | null;
  onRefresh: () => void; onClose: () => void; busy?: boolean;
  cacheResults: boolean; onToggleCache: (v: boolean) => void;
}) {
  const panel: CSSProperties = { flex: "0 0 300px", borderLeft: "var(--border-hairline)", overflow: "auto", background: "var(--panel)", display: "flex", flexDirection: "column" };
  return (
    <aside style={panel}>
      <div style={{ display: "flex", alignItems: "center", gap: 6, padding: "var(--pad-toolbar)", borderBottom: "var(--border-hairline)" }}>
        <span style={{ fontSize: "var(--text-xs)", textTransform: "uppercase", letterSpacing: "0.06em", color: "var(--muted)", fontWeight: "var(--weight-semibold)" }}>History</span>
        <span style={{ flex: 1 }} />
        <Button size="sm" onClick={onRefresh} title="refresh history">↻</Button>
        <Button size="sm" onClick={onClose} title="hide history">×</Button>
      </div>
      <UsageSummary history={history} />
      {/* Caching a run writes its full result to the workspace store, and the store may be remote —
          so this is off until asked for, and says plainly what turning it on does. */}
      <label style={{ display: "flex", alignItems: "center", gap: 6, padding: "6px var(--space-4)", borderBottom: "var(--border-hairline)", fontSize: "var(--text-xs)", color: "var(--muted)", cursor: "pointer" }}
        title={cacheResults
          ? "Results of new runs are saved to this workspace, so you can re-open and compare them. If this workspace syncs to a server, the rows are sent there."
          : "Runs are recorded in history, but their rows are not saved. Clicking a run reopens its query in a SQL tab, ready to run again."}>
        <input type="checkbox" checked={cacheResults} onChange={(e) => onToggleCache(e.target.checked)} />
        <span>Save result rows{cacheResults ? "" : " (off)"}</span>
      </label>
      <div style={{ padding: "var(--space-4)" }}>
        {busy && <div style={{ color: "var(--muted)", fontSize: "var(--text-xs)", padding: "4px 6px" }}>loading…</div>}
        {!busy && history.length === 0 && <div style={{ color: "var(--muted)", fontSize: "var(--text-xs)", padding: "4px 6px" }}>No runs yet. Run a query in a SQL tab.</div>}
        {!busy && history.length > 0 && !cacheResults && <div style={{ ...hint, color: "var(--muted)" }}>Result rows are not being saved — clicking a run reopens its query in a SQL tab.</div>}
        {compareId && <div style={{ ...hint, color: "var(--accent)" }}>compare: baseline A picked — click ⇄ on another cached run.</div>}
        {history.map((r) => {
          const ok = r.status === "ok";
          const isBase = compareId === r.id;
          return (
            <div key={r.id} style={{ padding: "6px 8px", borderRadius: 6, marginBottom: 4, border: "var(--border-hairline)", borderColor: isBase ? "var(--accent)" : "var(--line)" }}>
              <div style={{ display: "flex", alignItems: "center", gap: 6, fontSize: "var(--text-12)" }}>
                <span style={{ color: ok ? "var(--accent)" : "var(--err-fg)" }}>{ok ? "●" : "▲"}</span>
                <span role="button" tabIndex={0} onClick={() => onOpenRun(r)}
                  onKeyDown={(e) => { if (e.key === "Enter" || e.key === " ") { e.preventDefault(); onOpenRun(r); } }}
                  title={r.cached ? "open the cached result" : ok ? "open this query in a SQL tab" : r.error || "failed run"}
                  style={{ flex: 1, overflow: "hidden", textOverflow: "ellipsis", whiteSpace: "nowrap", fontFamily: "var(--font-mono)", cursor: "pointer" }}>
                  {r.sql ? r.sql.replace(/\s+/g, " ").trim() : "scan " + basename(r.source_path)}
                </span>
                {r.cached && <span role="button" tabIndex={0} aria-label="compare" title="pick for compare (A, then B)"
                  onClick={() => onCompare(r)} onKeyDown={(e) => { if (e.key === "Enter") onCompare(r); }}
                  style={{ color: isBase ? "var(--accent)" : "var(--muted)", cursor: "pointer", padding: "0 2px" }}>⇄</span>}
                {r.cached && <Chip style={{ fontSize: "var(--text-xs)", padding: "1px 6px" }}>cached</Chip>}
              </div>
              <div style={{ display: "flex", gap: 8, color: "var(--muted)", fontSize: "var(--text-xs)", marginTop: 3 }}>
                <span>{basename(r.source_path)}</span>
                <span style={{ flex: 1 }} />
                {ok ? <span>{fmtInt(r.row_count)} rows</span> : <span>error</span>}
                <span>{r.duration_ms}ms</span>
                <span>{agoStr(r.at_ms)}</span>
              </div>
            </div>
          );
        })}
      </div>
    </aside>
  );
}

// ======================================================================
// ResultView — a read-only grid over a cached run result (opened from history)
// ======================================================================
export function ResultView({ tab, onOpenRow, onSaveAsTable, tableName, tableHint, onPatch }: { tab: OpenTab; onOpenRow: (r: Row) => void;
  /** Present when the server writes new tables; the button shows only for a run known to be whole.
   * It is given the name typed in place, offered as `tableName`. */
  onSaveAsTable?: (name: string) => void; tableName?: string; tableHint?: string;
  /** Keeps the tab's table-or-chart choice and the chart's settings. */
  onPatch: (p: Partial<OpenTab>) => void }) {
  const [search, setSearch] = useState("");
  const [naming, setNaming] = useState(false);
  const pane: CSSProperties = { flex: "1 1 auto", minHeight: 0, display: "flex", flexDirection: "column" };
  const meta: CSSProperties = { padding: "var(--pad-toolbar)", borderBottom: "var(--border-hairline)", color: "var(--muted)", fontSize: "var(--text-12)", display: "flex", gap: 8, alignItems: "center", flexWrap: "wrap" };
  const r = tab.run;
  const rows = tab.result ? filterRows(tab.result.rows, search) : [];
  return (
    <main style={pane}>
      <div style={meta}>
        <Chip tone="neutral">cached result</Chip>
        <span style={{ fontFamily: "var(--font-mono)", overflow: "hidden", textOverflow: "ellipsis", whiteSpace: "nowrap", maxWidth: 420 }}>
          {r?.sql ? r.sql.replace(/\s+/g, " ").trim() : "scan " + (r ? basename(r.source_path) : "")}
        </span>
        <span style={{ flex: 1 }} />
        {tab.result && <div style={{ width: 180 }}><TextInput value={search} onChange={setSearch} placeholder="search…" size="sm" /></div>}
        {r && <span>{fmtInt(r.row_count)} rows · {r.duration_ms}ms · {agoStr(r.at_ms)}</span>}
        {onSaveAsTable && r?.cached && r.truncated === false && (naming
          ? <InlineEdit value={tableName ?? "results/result"} label="new table name" mono width={220} action="Save table" hint={tableHint}
              onDone={(name) => { setNaming(false); if (name != null) onSaveAsTable(name); }} />
          : <Button size="sm" onClick={() => setNaming(true)} title="write this result as a new Parquet table under the server's --write-dir (never replaces one)">Save as table…</Button>
        )}
        {onSaveAsTable && r?.cached && r.truncated === true && (
          <span title="the run stopped at its row cap, so its result is not the whole answer — run it again with a higher limit to save it">first {fmtInt(r.row_count)} rows only · not saveable</span>
        )}
      </div>
      {tab.resultErr && <div style={{ padding: "var(--gutter)", color: "var(--err-fg)", fontSize: "var(--text-base)" }}>{tab.resultErr}</div>}
      {!tab.resultErr && tab.result && (
        <div style={{ overflow: "auto", minHeight: 0, padding: "var(--gutter)" }}>
          <ResultPane columns={tab.result.columns} rows={tab.result.rows} mode={tab.resultMode ?? "table"} chart={tab.chart}
            onMode={(m) => onPatch({ resultMode: m })} onChart={(c) => onPatch({ chart: c })}
            note={answerNote(tab.result.rows.length, r?.row_count, r?.truncated)}
            table={<>
              <StatTable columns={tab.result.columns.map((c) => ({ key: c.name, label: c.name }))} rows={rows} onRowClick={onOpenRow} />
              {search.trim() !== "" && <div style={{ color: "var(--muted)", fontSize: "var(--text-xs)", marginTop: 6 }}>{fmtInt(rows.length)} of {fmtInt(tab.result.rows.length)} rows match “{search}”</div>}
            </>} />
        </div>
      )}
      {!tab.resultErr && !tab.result && <div style={{ padding: "var(--gutter)", color: "var(--muted)" }}>loading cached result…</div>}
    </main>
  );
}
