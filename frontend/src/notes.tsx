// A note: Markdown a person writes in a workspace, beside the queries it is about, with links
// into the workspace (protocol 1.17). This file draws the tree `markdown.ts` reads a note into,
// and the tab a note is edited in.
//
// Nothing here sets `innerHTML`. Every piece of a note reaches the page as a React text node or
// as one of the few elements below, and a link's address is one `linkTarget` made: so a note
// that holds markup or a script shows it as the text it is.
import { useEffect, useMemo, useRef, useState, type CSSProperties, type ReactNode, type SyntheticEvent } from "react";
import type { RunRecord, Workspace, WsNote } from "./api";
import { answerNote, SavedChart } from "./chart";
import type { Layer, LayerAnswer } from "./chartmath";
import { Button, StatTable } from "./components";
import { blockText, jobsOf, layerNow, LIVE_MAX, liveBlocksIn, parseLive, queryJob, runBlock, vizOf, type Job, type LiveAnswers } from "./liveblocks";
import { anchorsOf, tableLink, withAnchor, withoutAnchor, type Anchor, type DatasetNotes } from "./noterefs";
import { parseMarkdown, type Block, type Inline, type LinkTarget } from "./markdown";
import { folderAndName } from "./naming";

/** What a link into the workspace leads to, as the app holding the workspace knows it. */
export interface NoteLinks {
  /** What the link names, or null when it is no longer in the workspace. */
  resolve(to: Exclude<LinkTarget, { kind: "web" }>): string | null;
  follow(to: Exclude<LinkTarget, { kind: "web" }>): void;
}

const linkStyle: CSSProperties = { color: "var(--accent)", textDecoration: "underline", cursor: "pointer" };
const goneStyle: CSSProperties = { color: "var(--muted)", textDecoration: "line-through", cursor: "help" };
const codeStyle: CSSProperties = { fontFamily: "var(--font-mono)", fontSize: "0.92em", background: "var(--panel)", padding: "1px 4px", borderRadius: 4 };

function Inlines({ nodes, links }: { nodes: Inline[]; links: NoteLinks }): ReactNode {
  return nodes.map((n, i) => {
    switch (n.t) {
      case "text": return n.text;
      case "code": return <code key={i} style={codeStyle}>{n.text}</code>;
      case "strong": return <strong key={i}><Inlines nodes={n.children} links={links} /></strong>;
      case "em": return <em key={i}><Inlines nodes={n.children} links={links} /></em>;
      case "link": {
        const to = n.to;
        const label = <Inlines nodes={n.children} links={links} />;
        if (to.kind === "web") return <a key={i} href={to.href} target="_blank" rel="noopener noreferrer" style={linkStyle}>{label}</a>;
        const names = links.resolve(to);
        // A link to something deleted is a broken link, never an error.
        if (names === null) return <span key={i} style={goneStyle} title="What this link names is no longer in the workspace">{label}</span>;
        const go = () => links.follow(to);
        return (
          <span key={i} role="link" tabIndex={0} style={linkStyle} title={names} onClick={go}
            onKeyDown={(e) => { if (e.key === "Enter" || e.key === " ") { e.preventDefault(); go(); } }}>{label}</span>
        );
      }
    }
  });
}

const HEADING_SIZE = ["1.6em", "1.35em", "1.15em", "1em", "0.95em", "0.9em"];

/** What the app holds for a note's live blocks (`liveblocks.ts`). */
export interface LiveProps {
  ws: Workspace;
  /** The variables filled in, as a query is run. */
  resolve: (s: string) => string;
  /** This workspace's past runs; null until they have been read. */
  history: RunRecord[] | null;
  /** Each question's last answer, and what exactly was asked. */
  answers: LiveAnswers;
  /** Ask these, one after another. Absent without a server to ask. */
  onRun?: (jobs: Job[]) => void;
  /** Fetch a past run's kept result. */
  onLoad: (runId: string) => void;
}

/** One live block: whose result it is, a way to run it, and the result as a table or a chart.
 *  Anything it cannot show it says in its place, so a note reads on around it. */
function LiveResult({ info, live, links }: { info: string; live: LiveProps; links: NoteLinks }) {
  const b = parseLive(info);
  const ref = "error" in b ? null : b.ref;
  const queryId = ref && "query" in ref ? ref.query : null, runId = ref && "run" in ref ? ref.run : null;
  const kept = runId === null ? null : runBlock(live.history, runId);
  const held = kept && "key" in kept ? live.answers.get(kept.key) : undefined;
  const wanted = kept && "key" in kept && !held ? runId : null;
  const { onLoad } = live;
  // A kept result is only read, never run, so it is fetched as the note is shown.
  useEffect(() => { if (wanted) onLoad(wanted); }, [wanted, onLoad]);

  const frame: CSSProperties = { border: "var(--border-hairline)", borderRadius: "var(--radius-sm)", margin: "0.8em 0", overflow: "hidden" };
  const bar: CSSProperties = { display: "flex", alignItems: "center", gap: 8, flexWrap: "wrap", padding: "6px 10px", background: "var(--panel)", fontSize: "var(--text-12)", color: "var(--muted)" };
  const say = (text: string, err = false) => <div style={{ padding: 10, color: err ? "var(--err-fg)" : "var(--muted)", fontSize: "var(--text-12)" }}>{text}</div>;
  if ("error" in b) return <div data-live style={frame}>{say(`This block shows nothing: ${b.error}.`, true)}</div>;

  const q = queryId === null ? undefined : live.ws.saved_queries.find((x) => x.id === queryId);
  const job = queryId === null ? null : queryJob(live.ws, queryId, live.resolve);
  const notice = job && "notice" in job ? job.notice : kept && "notice" in kept ? kept.notice : null;
  if (notice) return <div data-live style={frame}>{say(notice)}</div>;
  const run = kept && "run" in kept ? kept.run : null;
  const at = job && "key" in job ? live.answers.get(job.key) : held;
  const a = at?.answer;
  const busy = !!a && "busy" in a;
  const ok = a && "rows" in a ? a : null;
  const stale = !!at && !busy && !!job && "sig" in job && at.sig !== job.sig;
  const { view, chart, ask } = vizOf(b, q);
  const jobs = job && "key" in job ? jobsOf([info], live.ws, live.resolve) : [];
  // A layer's answer: asked over its own source, or over this block's when it was saved without one.
  const layerAnswer = (l: Layer): LayerAnswer | undefined => (job && "path" in job ? layerNow(live.answers, live.ws, l, live.resolve, job.path) : undefined);
  const note = ok ? answerNote(ok.rows.length, run?.row_count, run?.truncated) ?? (ok.longer ? `the first ${ok.rows.length} rows` : undefined) : undefined;
  return (
    <div data-live style={frame}>
      <div style={bar}>
        {q ? <span role="link" tabIndex={0} title={q.sql} style={{ ...linkStyle, textDecoration: "none" }} onClick={() => links.follow({ kind: "query", id: q.id })}
          onKeyDown={(e) => { if (e.key === "Enter" || e.key === " ") { e.preventDefault(); links.follow({ kind: "query", id: q.id }); } }}>λ {q.name}</span>
          : run && <span role="link" tabIndex={0} title={run.sql ?? run.source_path} style={{ ...linkStyle, textDecoration: "none" }} onClick={() => links.follow({ kind: "run", id: run.id })}
            onKeyDown={(e) => { if (e.key === "Enter" || e.key === " ") { e.preventDefault(); links.follow({ kind: "run", id: run.id }); } }}>▤ {new Date(run.at_ms).toLocaleString()}</span>}
        <span>{run ? "kept result of a past run" : busy ? "running…" : at ? `ran ${new Date(at.at).toLocaleTimeString()}` : "not run yet"}</span>
        {stale && <span style={{ color: "var(--err-fg)" }}>the query, its source or a variable changed since: run it again</span>}
        {b.unknown.length > 0 && <span>not read here: {b.unknown.join(", ")}</span>}
        <span style={{ flex: 1 }} />
        {!run && live.onRun && <Button size="sm" disabled={busy} onClick={() => live.onRun!(jobs)}>{at ? "Run again" : "Run"}</Button>}
        {run && a && "error" in a && <Button size="sm" onClick={() => onLoad(run.id)}>Try again</Button>}
      </div>
      {a && "error" in a && say(a.error, true)}
      {ok && (
        <div style={{ padding: 10, overflow: "auto", maxHeight: view === "table" ? 360 : undefined }}>
          {view === "chart"
            ? <SavedChart chart={chart} ask={ask} columns={ok.columns} rows={ok.rows} note={note}
                nameOf={(id) => live.ws.saved_queries.find((x) => x.id === id)?.name} answer={layerAnswer} />
            : <><StatTable columns={ok.columns.map((c) => ({ key: c.name, label: c.name }))} rows={ok.rows} />
                {note && <div style={{ color: "var(--muted)", fontSize: "var(--text-xs)", marginTop: 6 }}>{note}</div>}</>}
        </div>
      )}
    </div>
  );
}

/** A note's Markdown, drawn. */
export function Markdown({ source, links, live }: { source: string; links: NoteLinks; live: LiveProps }) {
  const blocks = useMemo(() => parseMarkdown(source), [source]);
  const order = useMemo(() => new Map<Block, number>(blocks.filter((b) => b.t === "live").map((b, i) => [b, i])), [blocks]);
  const nth = (b: Block) => order.get(b) ?? 0;
  const block = (b: Block, i: number): ReactNode => {
    switch (b.t) {
      case "heading": {
        const style: CSSProperties = { fontSize: HEADING_SIZE[b.level - 1], fontWeight: 600, margin: "0.9em 0 0.4em", lineHeight: 1.25 };
        return <div key={i} role="heading" aria-level={b.level} style={style}><Inlines nodes={b.children} links={links} /></div>;
      }
      case "para": return <p key={i} style={{ margin: "0.6em 0", lineHeight: 1.55 }}><Inlines nodes={b.children} links={links} /></p>;
      case "list": {
        const items = b.items.map((it, j) => <li key={j} style={{ margin: "0.2em 0", lineHeight: 1.5 }}><Inlines nodes={it} links={links} /></li>);
        const style: CSSProperties = { margin: "0.6em 0", paddingLeft: "1.6em" };
        return b.ordered ? <ol key={i} style={style}>{items}</ol> : <ul key={i} style={style}>{items}</ul>;
      }
      case "quote": return <blockquote key={i} style={{ margin: "0.6em 0", padding: "2px 12px", borderLeft: "3px solid var(--border)", color: "var(--muted)" }}><Inlines nodes={b.children} links={links} /></blockquote>;
      case "code": return <pre key={i} style={{ ...codeStyle, padding: "10px 12px", overflow: "auto", margin: "0.6em 0", whiteSpace: "pre" }} data-lang={b.lang || undefined}>{b.text}</pre>;
      case "live": return nth(b) < LIVE_MAX ? <LiveResult key={i} info={b.info} live={live} links={links} />
        : <div key={i} style={{ color: "var(--muted)", fontSize: "var(--text-12)", margin: "0.8em 0" }}>A note shows its first {LIVE_MAX} results; this one is past them.</div>;
      case "rule": return <hr key={i} style={{ border: 0, borderTop: "var(--border-hairline)", margin: "1em 0" }} />;
    }
  };
  if (blocks.length === 0) return <div style={{ color: "var(--muted)" }}>Nothing written yet.</div>;
  return <div data-note-rendered style={{ fontSize: "var(--text-14)", overflowWrap: "anywhere" }}>{blocks.map(block)}</div>;
}

/** A name as a link's label: the brackets a label is closed by are escaped. */
const asLabel = (s: string) => s.replace(/([\\[\]])/g, "\\$1");

/** A note's title as a small link, with the start of its text to read on hover. */
function NoteChip({ note, onOpen }: { note: WsNote; onOpen: (n: WsNote) => void }) {
  const go = (e: SyntheticEvent) => { e.stopPropagation(); onOpen(note); };
  return (
    <span role="link" tabIndex={0} title={note.body_md.slice(0, 300) || "an empty note"} onClick={go}
      onKeyDown={(e) => { if (e.key === "Enter" || e.key === " ") { e.preventDefault(); go(e); } }}
      style={{ ...linkStyle, textDecoration: "none", fontFamily: "var(--font-sans)", fontSize: "var(--text-12)", maxWidth: 220, overflow: "hidden", textOverflow: "ellipsis", whiteSpace: "nowrap" }}>✎ {note.title}</span>
  );
}

export interface DatasetNotesProps {
  about: DatasetNotes;
  onOpen: (n: WsNote) => void;
  /** Start a note about the dataset, or one column of it. Null when it cannot be named in a note
   *  yet: it was opened by an address, and is not a saved source. */
  onAdd: ((column?: string) => void) | null;
}

function AddNote({ what, onAdd }: { what: string; onAdd: (() => void) | null }) {
  const off = !onAdd;
  return (
    <button type="button" disabled={off} aria-label={`write a note about ${what}`}
      title={off ? "Save this source first (★ Save source): a note is read by everyone in the workspace, so it does not hold a database or bucket address" : `Write a note about ${what}`}
      onClick={(e) => { e.stopPropagation(); onAdd?.(); }}
      style={{ font: "inherit", fontSize: "var(--text-12)", border: 0, background: "transparent", color: "var(--muted)", cursor: off ? "not-allowed" : "pointer", opacity: off ? 0.5 : 1, padding: "0 4px" }}>＋</button>
  );
}

/** The notes about one column, beside its name in Schema and Profile. */
export function ColumnNotes({ about, onOpen, onAdd, column }: DatasetNotesProps & { column: string }) {
  return (
    <span style={{ display: "inline-flex", gap: 8, alignItems: "center" }}>
      {(about.columns.get(column) ?? []).map((n) => <NoteChip key={n.id} note={n} onOpen={onOpen} />)}
      <AddNote what={column} onAdd={onAdd && (() => onAdd(column))} />
    </span>
  );
}

/** The notes about the dataset as a whole, above its columns. */
export function DatasetNotesLine({ about, onOpen, onAdd }: DatasetNotesProps) {
  return (
    <div style={{ display: "flex", flexWrap: "wrap", gap: 8, alignItems: "center", marginBottom: 8, color: "var(--muted)", fontSize: "var(--text-12)" }}>
      <span>notes:</span>
      {about.whole.map((n) => <NoteChip key={n.id} note={n} onOpen={onOpen} />)}
      <AddNote what="this dataset" onAdd={onAdd && (() => onAdd())} />
    </div>
  );
}

type Mode = "split" | "edit" | "read";

/** The tab a note is written and read in. */
export function NoteView({ note, ws, onPatch, links, linkedFrom, onOpen, live }: {
  note: WsNote | null; ws: Workspace;
  onPatch: (p: Partial<WsNote>) => void; links: NoteLinks;
  /** The other notes that link to this one. */
  linkedFrom: WsNote[]; onOpen: (n: WsNote) => void;
  live: LiveProps;
}) {
  const jobs = useMemo(() => jobsOf(note ? liveBlocksIn(note.body_md) : [], live.ws, live.resolve), [note?.body_md, live.ws, live.resolve]);
  const [mode, setMode] = useState<Mode>("split");
  const area = useRef<HTMLTextAreaElement>(null);
  // The title as it is typed, `folder/title`, until it is left: then it is split and kept.
  const [typed, setTyped] = useState<string | null>(null);
  if (!note) {
    return <div style={{ flex: 1, padding: "var(--space-6)", color: "var(--muted)" }}>This note is no longer in the workspace.</div>;
  }
  const shownTitle = note.folder ? `${note.folder}/${note.title}` : note.title;
  const keepTitle = () => {
    const t = folderAndName(typed);
    setTyped(null);
    if (!t) return;
    if (t.name !== note.title || (t.folder ?? null) !== (note.folder ?? null)) onPatch({ title: t.name, folder: t.folder, updated_at_ms: Date.now() });
  };
  const insert = (text: string) => {
    const el = area.current;
    const at = el ? el.selectionStart : note.body_md.length, to = el ? el.selectionEnd : note.body_md.length;
    onPatch({ body_md: note.body_md.slice(0, at) + text + note.body_md.slice(to), updated_at_ms: Date.now() });
    // Put the caret after what was inserted, once the new text is in the box.
    setTimeout(() => { if (el) { el.focus(); el.selectionStart = el.selectionEnd = at + text.length; } }, 0);
  };
  const others = (ws.notes || []).filter((n) => n.id !== note.id);
  const pinned = (live.history ?? []).filter((r) => r.cached).slice(0, 20);
  const running = jobs.some((j) => { const a = live.answers.get(j.key)?.answer; return !!a && "busy" in a; });
  const about = anchorsOf(note);
  const free = ws.connections.filter((c) => !about.some((a) => "conn" in a && a.conn === c.id && a.column === undefined));
  const patch = (p: Partial<WsNote>) => { if (Object.keys(p).length > 0) onPatch({ ...p, updated_at_ms: Date.now() }); };
  const chip = (a: Anchor) => {
    const to: LinkTarget | null = "conn" in a ? { kind: "conn", id: a.conn, ...(a.column === undefined ? {} : { column: a.column }) } : tableLink(a.path);
    const source = "conn" in a ? ws.connections.find((c) => c.id === a.conn)?.label : a.path;
    const name = (source ?? "a source that was removed") + (a.column === undefined ? "" : " · " + a.column);
    const go = to && to.kind !== "web" && source !== undefined ? () => links.follow(to) : null;
    return (
      <span key={JSON.stringify(a)} style={{ display: "inline-flex", alignItems: "center", gap: 2, background: "var(--panel)", borderRadius: 6, padding: "1px 4px 1px 8px" }}>
        {go ? <span role="link" tabIndex={0} style={{ ...linkStyle, textDecoration: "none" }} onClick={go}
          onKeyDown={(e) => { if (e.key === "Enter" || e.key === " ") { e.preventDefault(); go(); } }}>{name}</span> : <span style={source === undefined ? goneStyle : undefined}>{name}</span>}
        <button type="button" aria-label={`detach from ${name}`} title="Detach" onClick={() => patch(withoutAnchor(note, a))}
          style={{ font: "inherit", border: 0, background: "transparent", color: "var(--muted)", cursor: "pointer", padding: "0 4px" }}>×</button>
      </span>
    );
  };
  const pane: CSSProperties = { flex: 1, minWidth: 0, minHeight: 0, overflow: "auto", padding: "var(--space-5) var(--space-6)" };
  const tab = (m: Mode, label: string) => (
    <span role="button" tabIndex={0} aria-pressed={mode === m} onClick={() => setMode(m)}
      onKeyDown={(e) => { if (e.key === "Enter" || e.key === " ") { e.preventDefault(); setMode(m); } }}
      style={{ padding: "3px 10px", cursor: "pointer", borderRadius: 6, fontSize: "var(--text-12)", background: mode === m ? "var(--panel)" : "transparent", color: mode === m ? "var(--text)" : "var(--muted)" }}>{label}</span>
  );
  return (
    <div style={{ flex: 1, minWidth: 0, display: "flex", flexDirection: "column", minHeight: 0 }}>
      <div style={{ display: "flex", alignItems: "center", gap: 8, padding: "var(--space-4) var(--space-6)", borderBottom: "var(--border-hairline)" }}>
        <input aria-label="note title" value={typed ?? shownTitle} placeholder="folder/title"
          onChange={(e) => setTyped(e.target.value)} onBlur={keepTitle}
          onKeyDown={(e) => { if (e.key === "Enter") (e.target as HTMLInputElement).blur(); if (e.key === "Escape") setTyped(null); }}
          style={{ flex: 1, minWidth: 120, font: "inherit", fontWeight: 600, fontSize: "var(--text-16)", border: 0, background: "transparent", color: "var(--text)", outline: "none" }} />
        <select aria-label="insert a link" value="" title="Insert a link to a saved query, a source or another note"
          onChange={(e) => { const [kind, id, name] = JSON.parse(e.target.value) as [string, string, string]; insert(`[${asLabel(name)}](lakeleto:${kind}/${id})`); }}
          style={{ font: "inherit", fontSize: "var(--text-12)", maxWidth: 160 }}>
          <option value="" disabled>Insert link…</option>
          {ws.saved_queries.length > 0 && <optgroup label="Saved queries">{ws.saved_queries.map((q) => <option key={q.id} value={JSON.stringify(["query", q.id, q.name])}>{q.name}</option>)}</optgroup>}
          {ws.connections.length > 0 && <optgroup label="Sources">{ws.connections.map((c) => <option key={c.id} value={JSON.stringify(["conn", c.id, c.label])}>{c.label}</option>)}</optgroup>}
          {others.length > 0 && <optgroup label="Notes">{others.map((n) => <option key={n.id} value={JSON.stringify(["note", n.id, n.title])}>{n.title}</option>)}</optgroup>}
        </select>
        {(ws.saved_queries.length > 0 || pinned.length > 0) && (
          <select aria-label="insert a result" value="" title="Show a saved query's table or chart in the note, or the kept result of a past run"
            onChange={(e) => {
              const [kind, id] = JSON.parse(e.target.value) as ["query" | "run", string];
              const at = area.current?.selectionStart ?? note.body_md.length;
              const q = ws.saved_queries.find((x) => x.id === id);
              insert((at > 0 && note.body_md[at - 1] !== "\n" ? "\n" : "") + blockText(kind === "query" ? { query: id } : { run: id }, kind === "query" && vizOf({ ref: { query: id }, unknown: [] }, q).view === "chart" ? "chart" : undefined));
            }}
            style={{ font: "inherit", fontSize: "var(--text-12)", maxWidth: 160 }}>
            <option value="" disabled>Insert result…</option>
            {ws.saved_queries.length > 0 && <optgroup label="Saved queries, run from the note">{ws.saved_queries.map((q) => <option key={q.id} value={JSON.stringify(["query", q.id])}>{q.name}</option>)}</optgroup>}
            {pinned.length > 0 && <optgroup label="Past runs, as they were">{pinned.map((r) => <option key={r.id} value={JSON.stringify(["run", r.id])}>{new Date(r.at_ms).toLocaleString()} · {(r.sql ?? r.source_path).replace(/\s+/g, " ").slice(0, 60)}</option>)}</optgroup>}
          </select>
        )}
        {jobs.length > 0 && live.onRun && (
          <Button size="sm" disabled={running} onClick={() => live.onRun!(jobs)} title="run every saved query this note shows, one after another">{running ? "Running…" : "▶ Run note"}</Button>
        )}
        <span style={{ display: "flex", gap: 2 }}>{tab("edit", "Write")}{tab("split", "Both")}{tab("read", "Read")}</span>
      </div>
      {(about.length > 0 || free.length > 0 || linkedFrom.length > 0) && (
        <div style={{ display: "flex", flexWrap: "wrap", alignItems: "center", gap: 8, padding: "6px var(--space-6)", borderBottom: "var(--border-hairline)", fontSize: "var(--text-12)", color: "var(--muted)" }}>
          {(about.length > 0 || free.length > 0) && <span>about:</span>}
          {about.map(chip)}
          {free.length > 0 && (
            <select aria-label="attach to a source" value="" title="Show this note with a source. For one column, use ＋ beside it in Schema or Profile"
              onChange={(e) => patch(withAnchor(note, { conn: e.target.value }))} style={{ font: "inherit", maxWidth: 160 }}>
              <option value="" disabled>Attach to…</option>
              {free.map((c) => <option key={c.id} value={c.id}>{c.label}</option>)}
            </select>
          )}
          {linkedFrom.length > 0 && <><span style={{ marginLeft: 8 }}>linked from:</span>{linkedFrom.map((n) => <NoteChip key={n.id} note={n} onOpen={onOpen} />)}</>}
        </div>
      )}
      <div style={{ flex: 1, minHeight: 0, display: "flex" }}>
        {mode !== "read" && (
          <textarea ref={area} aria-label="note text" value={note.body_md} spellCheck
            placeholder={"Write in Markdown.\n\n# A heading\nSome *emphasis*, a `column`, and a link from “Insert link…” above."}
            onChange={(e) => onPatch({ body_md: e.target.value, updated_at_ms: Date.now() })}
            style={{ ...pane, resize: "none", border: 0, borderRight: mode === "split" ? "var(--border-hairline)" : 0, outline: "none", background: "transparent", color: "var(--text)", fontFamily: "var(--font-mono)", fontSize: "var(--text-13)", lineHeight: 1.55 }} />
        )}
        {mode !== "edit" && <div style={pane}><Markdown source={note.body_md} links={links} live={live} /></div>}
      </div>
    </div>
  );
}

/** A title for a new note that no note has yet. */
export function nextNoteTitle(notes: readonly WsNote[]): string {
  const taken = new Set(notes.map((n) => n.title.trim().toLowerCase()));
  if (!taken.has("untitled")) return "Untitled";
  for (let n = 2; ; n++) if (!taken.has(`untitled ${n}`)) return `Untitled ${n}`;
}
