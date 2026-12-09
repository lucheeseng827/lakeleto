// PathInput — the "Open a source" box, with the folder typed so far listed under it. The listing
// is `/v1/list`, so it shows only what the server may read (its `--root`); a folder is read once
// per box and kept. ↑/↓ choose, Tab completes, Enter opens a file or goes into a folder, Escape
// closes the list. A URI is not listed (pathsuggest.ts says why).
import { useEffect, useRef, useState, type CSSProperties, type KeyboardEvent } from "react";
import type { Entry, Listing } from "./api";
import { TextInput } from "./components";
import { listedFor, listingError, matching, picked, splitTyped, suggestsFor } from "./pathsuggest.ts";

type Read = { entries: Entry[] } | { error: string };

export function PathInput({ value, onChange, onSubmit, list, placeholder }: {
  value: string;
  onChange: (v: string) => void;
  /** Open this path. */
  onSubmit: (path: string) => void;
  /** Lists a folder (`Backend.list`); without it the box is a plain text field. */
  list?: (dir: string) => Promise<Listing>;
  placeholder?: string;
}) {
  const [open, setOpen] = useState(false);
  const [sel, setSel] = useState(-1);
  const [reads, setReads] = useState<Record<string, Read>>({});
  const listRef = useRef<HTMLDivElement>(null);
  // The caller may pass a new function each render; a ref keeps that from restarting the read.
  const lister = useRef(list);
  lister.current = list;
  const { dir, prefix } = splitTyped(value);
  const listed = !!list && suggestsFor(value);

  // Read the folder typed, once, a moment after typing stops in it.
  useEffect(() => {
    if (!open || !listed || dir in reads) return;
    let live = true;
    const t = setTimeout(() => {
      lister.current!(dir)
        // A listing of another folder than the one asked for (a stand-in backend's fallback) has
        // entries whose names would be joined to the wrong folder: offer none.
        .then((l) => ({ entries: listedFor(dir, l.dir) ? l.entries : [] }))
        .catch((e) => ({ error: listingError((e as Error).message) }))
        .then((r) => { if (live) setReads((m) => ({ ...m, [dir]: r })); });
    }, 120);
    return () => { live = false; clearTimeout(t); };
  }, [open, listed, dir, reads]);

  const read = reads[dir];
  const items = read && "entries" in read ? matching(read.entries, prefix) : [];
  useEffect(() => { setSel(-1); }, [dir, prefix]);
  useEffect(() => {
    if (sel >= 0) listRef.current?.querySelector(`[data-i="${sel}"]`)?.scrollIntoView({ block: "nearest" });
  }, [sel]);

  const take = (e: Entry) => {
    const next = picked(value, e);
    onChange(next);
    if (e.kind === "dir") setOpen(true);
    else { setOpen(false); onSubmit(next); }
  };
  const onKeyDown = (e: KeyboardEvent<HTMLInputElement>) => {
    const shown = open && listed && items.length > 0;
    if (e.key === "ArrowDown" || e.key === "ArrowUp") {
      e.preventDefault();
      if (!open) { setOpen(true); return; }
      if (!items.length) return;
      const step = e.key === "ArrowDown" ? 1 : -1;
      setSel((s) => (s + step + items.length) % items.length);
    } else if (e.key === "Tab" && shown && (prefix || sel >= 0)) {
      // Completes the entry chosen, or the first match of a name begun; a Tab with nothing begun
      // moves focus as usual.
      e.preventDefault();
      const it = items[Math.max(sel, 0)];
      onChange(picked(value, it));
    } else if (e.key === "Enter") {
      if (shown && sel >= 0) take(items[sel]);
      else { const p = value.trim(); if (p) { setOpen(false); onSubmit(p); } }
    } else if (e.key === "Escape") {
      setOpen(false);
    } else if (!open) {
      setOpen(true);
    }
  };

  const id = "path-suggestions";
  const status = !listed ? null
    : !read ? "Reading the folder…"
    : "error" in read ? read.error
    : !items.length ? (prefix ? `Nothing in this folder starts with or contains "${prefix}".` : "This folder has no data files or folders.")
    : null;

  return (
    <div style={{ position: "relative" }}>
      <TextInput value={value} onChange={(v) => { onChange(v); setOpen(true); }} placeholder={placeholder} onKeyDown={onKeyDown}
        onFocus={() => setOpen(true)} onBlur={() => setOpen(false)}
        inputProps={{ role: "combobox", "aria-expanded": open && listed, "aria-controls": id, "aria-autocomplete": "list",
          "aria-activedescendant": sel >= 0 ? `${id}-${sel}` : undefined, autoComplete: "off" }} />
      {open && listed && (
        <div ref={listRef} id={id} role="listbox" style={pop}>
          <div style={head} title={dir || "the server's folder"}>{dir ? dir : "The server's folder"}</div>
          {items.map((e, i) => (
            <div key={e.path} id={`${id}-${i}`} data-i={i} role="option" aria-selected={i === sel}
              // mousedown, not click: a click would blur the box first and close the list under it.
              onMouseDown={(ev) => { ev.preventDefault(); take(e); }} onMouseEnter={() => setSel(i)}
              style={{ ...row, background: i === sel ? "var(--hover)" : undefined }}>
              <span style={{ width: 14, color: e.kind === "dir" ? "var(--accent)" : "var(--muted)" }}>{e.kind === "dir" ? "▸" : "·"}</span>
              <span style={{ flex: 1, overflow: "hidden", textOverflow: "ellipsis", whiteSpace: "nowrap" }}>{e.name}{e.kind === "dir" ? "/" : ""}</span>
              {e.kind === "file" && <span style={meta}>{[e.format, size(e.size)].filter(Boolean).join(" · ")}</span>}
            </div>
          ))}
          {status && <div style={{ ...row, color: "var(--muted)", cursor: "default" }}>{status}</div>}
        </div>
      )}
    </div>
  );
}

const size = (n?: number | null) => {
  if (n == null) return "";
  const u = ["B", "KB", "MB", "GB", "TB"];
  let i = 0, v = n;
  while (v >= 1024 && i < u.length - 1) { v /= 1024; i += 1; }
  return `${i ? v.toFixed(v < 10 ? 1 : 0) : v} ${u[i]}`;
};
const pop: CSSProperties = {
  position: "absolute", top: "calc(100% + 4px)", left: 0, right: 0, zIndex: 20, maxHeight: 280, overflow: "auto",
  background: "var(--panel)", border: "var(--border-hairline)", borderRadius: "var(--radius-md)", boxShadow: "0 8px 24px rgba(0,0,0,0.25)",
  fontFamily: "var(--font-mono)", fontSize: "var(--text-12)",
};
const head: CSSProperties = { padding: "6px 10px", color: "var(--muted)", fontSize: "var(--text-xs)", borderBottom: "var(--border-hairline)", overflow: "hidden", textOverflow: "ellipsis", whiteSpace: "nowrap" };
const row: CSSProperties = { display: "flex", alignItems: "center", gap: 8, padding: "5px 10px", cursor: "pointer", color: "var(--fg)" };
const meta: CSSProperties = { color: "var(--muted)", fontSize: "var(--text-xs)", whiteSpace: "nowrap" };
