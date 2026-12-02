// DriftView — the schema variants across a directory of Parquet files (`GET /v1/drift`, protocol
// 1.8), as `lakeleto drift` reports them, read from the files' footers with no row read. First what
// fails a read of the directory (each column its files give more than one type, the files that
// give each, and where they sit), then each variant: its files, rows and partitions, and how its
// columns differ from the reference's. Any file opens in a tab of its own, and any file can be made
// the reference, which asks again. It reads, never writes.
//
// The report lives on the tab, so another tab and back keeps it; an error is shown above the last
// report, which names the file it compared with. One request runs at a time, and it is never
// abandoned: a drift holds one of the server's places for a diff until it ends, whether or not
// anyone waits for it, so leaving the tab lets it finish and land on the tab, and nothing here
// asks while one is out. Nothing asks again by itself after a refusal (429, 413): the server's
// words are shown as they are, with a button to ask again.
import { Fragment, useEffect, useRef, useState, type CSSProperties } from "react";
import { displayPath, type Backend, type DriftFile } from "./api";
import { Banner, Button, Chip } from "./components";
import {
  askedNote, conflictFiles, diffLines, FILES_PAGE, filesByVariant, foundLabel, memberPath, partitionText, plural,
  rangeText, referenceHow, summaryLine, thousands,
} from "./drifts";
import { sizeText } from "./marts";
import type { OpenTab } from "./workspace";

/** A directory's name: the last part of its path. */
const dirName = (path: string) => path.replace(/[\\/]+$/, "").split(/[\\/]/).pop() || path;

/** How long a request took, as a person reads it. */
const took = (ms: number) => (ms < 1000 ? `${Math.round(ms)} ms` : `${(ms / 1000).toFixed(1)} s`);

const KIND_TONE: Record<string, "warn" | "indigo" | "neutral"> = { retyped: "warn", added: "indigo", dropped: "indigo", order: "neutral" };

export function DriftView({ backend, tab, onPatch, onOpenFile }: {
  backend: Backend; tab: OpenTab;
  onPatch: (p: Partial<OpenTab>) => void;
  /** Open one of the directory's files, by its full path, in a tab titled `title`. */
  onOpenFile: (path: string, title: string) => void;
}) {
  // The file last asked to be the reference; the report says which one it compared with.
  const ref = tab.driftRef ?? null;
  const report = tab.driftOut ?? null;
  const err = tab.driftErr ?? null;
  // A request out for this tab, from this view or from one shown before it.
  const busy = !!tab.driftBusy;
  const [open, setOpen] = useState<Record<number, number>>({});
  // How many of a column's files giving one type are listed, by column and type; absent is closed.
  const [openTypes, setOpenTypes] = useState<Record<string, number>>({});
  // Set at once, before the tab's flag comes back: a second click in the same moment asks nothing.
  const asking = useRef(false);

  const load = (nextRef: string | null) => {
    if (!backend.drift || busy || asking.current) return;
    asking.current = true;
    const started = performance.now();
    // The last refusal goes as the next asks: kept, it would read as this one's, its note naming
    // the reference now asked for.
    onPatch({ driftRef: nextRef, driftBusy: true, driftErr: null });
    // Patched by the tab's id, so an answer that comes after the view has gone still lands.
    backend.drift(tab.path, nextRef)
      .then((r) => onPatch({ driftOut: r, driftErr: null, driftMs: performance.now() - started, driftBusy: false }))
      .catch((e) => onPatch({ driftErr: (e as Error).message, driftBusy: false }))
      .finally(() => { asking.current = false; });
  };
  // Asked once when the tab has nothing to show and nothing out; never again by itself.
  useEffect(() => {
    if (!report && !err && !busy) load(ref);
  }, []);

  const byVariant = report ? filesByVariant(report) : [];
  const name = dirName(tab.path);
  const openFile = (f: { path: string }) => onOpenFile(memberPath(tab.path, f.path), f.path);

  const pane: CSSProperties = { flex: "1 1 auto", minHeight: 0, overflow: "auto", padding: "var(--gutter)" };
  const row: CSSProperties = { display: "flex", gap: 8, alignItems: "center", flexWrap: "wrap", marginBottom: 8 };
  const muted: CSSProperties = { color: "var(--muted)", fontSize: "var(--text-12)" };
  const mono: CSSProperties = { fontFamily: "var(--font-mono)" };
  const h: CSSProperties = { margin: "18px 0 6px", fontSize: "var(--text-base)", fontWeight: "var(--weight-semibold)" };
  const cell: CSSProperties = { textAlign: "left", padding: "6px 10px", borderBottom: "var(--border-hairline)", whiteSpace: "nowrap", verticalAlign: "top" };
  const th: CSSProperties = { ...cell, background: "var(--panel)", fontWeight: "var(--weight-semibold)" };
  const link: CSSProperties = { ...mono, font: "inherit", fontFamily: "var(--font-mono)", border: "none", background: "transparent", padding: 0, color: "var(--accent)", cursor: "pointer", textAlign: "left" };

  /** A file by its path below the directory, opening it in a tab. */
  const fileLink = (f: { path: string }) => (
    <button type="button" style={link} onClick={() => openFile(f)} title={`Open ${displayPath(memberPath(tab.path, f.path))}`}>{f.path}</button>
  );

  /** A variant's files, a page at a time, each with what its footer says. */
  const fileRows = (files: DriftFile[], v: number) => {
    const shown = open[v] ?? FILES_PAGE;
    return (
      <div style={{ display: "grid", gap: 2 }}>
        <table style={{ borderCollapse: "collapse", fontSize: "var(--text-12)" }}>
          <thead><tr>
            <th style={th}>file</th><th style={th}>partitions</th><th style={th}>rows</th><th style={th}>row groups</th>
            <th style={th}>size</th><th style={th}>required</th><th style={th} aria-label="actions" />
          </tr></thead>
          <tbody>
            {files.slice(0, shown).map((f) => {
              const isRef = report?.reference?.file === f.path;
              return (
                <tr key={f.path}>
                  <td style={cell}>{fileLink(f)}</td>
                  <td style={{ ...cell, ...mono }}>{partitionText(f.partitions)}</td>
                  <td style={cell}>{thousands(f.rows)}</td>
                  <td style={cell}>{thousands(f.row_groups)}</td>
                  <td style={{ ...cell, ...muted }}>{sizeText(f.bytes)}</td>
                  <td style={{ ...cell, ...muted, ...mono, whiteSpace: "normal", maxWidth: 260 }}>{(f.not_null ?? []).join(", ")}</td>
                  <td style={cell}>
                    {isRef
                      ? <Chip tone="neutral">the reference</Chip>
                      : <Button size="sm" disabled={busy} onClick={() => load(f.path)}
                          title="Compare every other file with this one: ask for the drift again with this file as the reference">
                          Use as reference
                        </Button>}
                  </td>
                </tr>
              );
            })}
          </tbody>
        </table>
        {files.length > shown && (
          <div style={row}>
            <span style={muted}>{thousands(shown)} of {plural(files.length, "file", "files")}.</span>
            <Button size="sm" onClick={() => setOpen((o) => ({ ...o, [v]: shown + FILES_PAGE }))}>Show {thousands(Math.min(FILES_PAGE, files.length - shown))} more</Button>
            <Button size="sm" onClick={() => setOpen((o) => ({ ...o, [v]: files.length }))}>Show all</Button>
          </div>
        )}
      </div>
    );
  };

  return (
    <main style={pane} aria-label={`schema drift across ${name}`}>
      <div style={row}>
        <span style={{ fontSize: "var(--text-ui)", fontWeight: "var(--weight-semibold)" }}>{name}</span>
        <Chip tone="neutral">drift</Chip>
        <span style={{ ...muted, ...mono }}>{displayPath(tab.path)}</span>
      </div>
      <div style={row}>
        {report && <span style={muted}>{summaryLine(report)}{tab.driftMs != null ? ` · answered in ${took(tab.driftMs)}` : ""}</span>}
        <Button size="sm" onClick={() => load(ref)} disabled={busy}
          title="Read the footers again: the files may have changed">{busy ? "Reading footers…" : report || err ? "Ask again" : "Read"}</Button>
      </div>
      {err && (() => {
        // A refused "Use as reference" leaves the earlier report shown: say which one was asked for.
        const note = askedNote(ref, report);
        return <Banner tone="err">{err}{note && <div style={{ marginTop: 6 }}>{note}</div>}</Banner>;
      })()}
      {report && (() => {
        const reference = report.reference;
        return (
          <>
            <div style={row}>
              {reference
                ? <>
                  <span style={muted}>Compared with</span>
                  <Chip>variant {reference.variant + 1}</Chip>
                  <button type="button" style={link} onClick={() => openFile({ path: reference.file })}>{reference.file}</button>
                  <span style={muted}>({referenceHow(reference.chosen)})</span>
                  {reference.chosen !== "most-files" && (
                    <Button size="sm" disabled={busy} onClick={() => load(null)}
                      title="Compare every file with the variant the most files hold">Compare with the most-held variant</Button>
                  )}
                </>
                : <span style={muted}>No file's footer could be read, so there is nothing to compare with.</span>}
            </div>
            <div style={row}>
              {report.found.length === 0
                ? <Chip tone="neutral">every file holds the same columns</Chip>
                : report.found.map((k) => <Chip key={k} tone={k === "type-change" || k === "unreadable" ? "warn" : "indigo"} title={`--fail-on ${k}`}>{foundLabel(k)}</Chip>)}
            </div>

            {report.conflicts.length > 0 && (
              <section aria-label="columns given more than one type">
                <h3 style={h}>A read of this folder fails: {plural(report.conflicts.length, "column has", "columns have")} more than one type</h3>
                <div style={{ ...muted, marginBottom: 6 }}>
                  Each type, the files that give it and where they sit. Rewrite the odd files, or read the folder without them.
                </div>
                {report.conflicts.map((c) => {
                  const files = conflictFiles(report, c);
                  return (
                    <div key={c.column} style={{ marginBottom: 10 }}>
                      <div style={{ ...row, marginBottom: 4 }}>
                        <span style={{ ...mono, fontWeight: "var(--weight-semibold)" }}>{c.column}</span>
                      </div>
                      <table style={{ borderCollapse: "collapse", fontSize: "var(--text-12)" }}>
                        <thead><tr>
                          <th style={th}>type</th><th style={th}>files</th><th style={th}>first file</th><th style={th}>its partitions</th>
                          <th style={th} aria-label="every file" />
                        </tr></thead>
                        <tbody>
                          {c.types.map((t, i) => {
                            const key = `${c.column}\u0000${t.data_type}`;
                            const first = files[i][0];
                            const listed = openTypes[key];
                            const all = listed != null;
                            return (
                              <Fragment key={t.data_type}>
                                <tr>
                                  <td style={{ ...cell, ...mono }}>{t.data_type}</td>
                                  <td style={cell}>{plural(t.files, "file", "files")}</td>
                                  <td style={cell}>{fileLink({ path: t.first_file })}</td>
                                  <td style={{ ...cell, ...mono }}>{first ? partitionText(first.partitions) : ""}</td>
                                  <td style={cell}>
                                    {t.files > 1 && (
                                      <Button size="sm" onClick={() => setOpenTypes((o) => { const n = { ...o }; if (all) delete n[key]; else n[key] = FILES_PAGE; return n; })}
                                        title={`Every file that gives ${c.column} as ${t.data_type}`}>{all ? "Hide the files" : `All ${thousands(t.files)}`}</Button>
                                    )}
                                  </td>
                                </tr>
                                {all && (
                                  <tr>
                                    <td style={cell} />
                                    <td colSpan={4} style={{ ...cell, whiteSpace: "normal" }}>
                                      <div style={{ display: "grid", gap: 2, maxHeight: 320, overflow: "auto" }}>
                                        {files[i].slice(0, listed).map((f) => (
                                          <div key={f.path}>{fileLink(f)}</div>
                                        ))}
                                      </div>
                                      {files[i].length > listed && (
                                        <div style={{ ...row, marginTop: 4, marginBottom: 0 }}>
                                          <span style={muted}>{thousands(listed)} of {plural(files[i].length, "file", "files")}.</span>
                                          <Button size="sm" onClick={() => setOpenTypes((o) => ({ ...o, [key]: listed + FILES_PAGE }))}>
                                            Show {thousands(Math.min(FILES_PAGE, files[i].length - listed))} more
                                          </Button>
                                          <Button size="sm" onClick={() => setOpenTypes((o) => ({ ...o, [key]: files[i].length }))}>Show all</Button>
                                        </div>
                                      )}
                                    </td>
                                  </tr>
                                )}
                              </Fragment>
                            );
                          })}
                        </tbody>
                      </table>
                    </div>
                  );
                })}
              </section>
            )}

            <section aria-label="schema variants">
              <h3 style={h}>{plural(report.variants.length, "variant", "variants")}{report.variants.length === 1 ? ": every file holds the same columns" : ""}</h3>
              <table style={{ borderCollapse: "collapse", fontSize: "var(--text-base)" }}>
                <thead><tr>
                  <th style={th} aria-label="files" />
                  <th style={th}>variant</th><th style={th}>files</th><th style={th}>rows</th><th style={th}>size</th>
                  <th style={th}>partitions</th><th style={th}>against the reference</th>
                </tr></thead>
                <tbody>
                  {report.variants.map((v, i) => {
                    const isRef = reference?.variant === i;
                    const shown = open[i] != null;
                    const lines = diffLines(v);
                    return (
                      <Fragment key={i}>
                        <tr>
                          <td style={{ ...cell, padding: "0 4px" }}>
                            <button type="button" aria-expanded={shown} aria-label={`${shown ? "hide" : "show"} the files of variant ${i + 1}`}
                              onClick={() => setOpen((o) => { const n = { ...o }; if (shown) delete n[i]; else n[i] = FILES_PAGE; return n; })}
                              style={{ font: "inherit", border: "none", background: "transparent", color: "var(--muted)", cursor: "pointer", padding: "6px 4px" }}>
                              {shown ? "⌄" : "›"}
                            </button>
                          </td>
                          <td style={cell}>
                            <span>variant {i + 1}</span>{isRef && <> <Chip>reference</Chip></>}
                          </td>
                          <td style={cell}>{thousands(v.files)}</td>
                          <td style={cell}>{thousands(v.rows)}</td>
                          <td style={{ ...cell, ...muted }}>{sizeText(v.bytes)}</td>
                          <td style={{ ...cell, ...mono, whiteSpace: "normal", maxWidth: 320 }}>{v.partitions.map(rangeText).join(", ")}</td>
                          <td style={{ ...cell, whiteSpace: "normal", minWidth: 260, maxWidth: 520 }}>
                            {isRef
                              ? <span style={{ ...muted, ...mono }}>{v.columns.map((c) => `${c.name} ${c.data_type}`).join(", ")}</span>
                              : lines.length === 0
                                ? <span style={muted}>the same columns</span>
                                : lines.map((l, j) => (
                                  <div key={j} style={{ display: "flex", gap: 6, alignItems: "baseline", margin: "1px 0" }}>
                                    <Chip tone={KIND_TONE[l.kind] ?? "neutral"}>{l.kind}</Chip>
                                    <span style={mono}>{l.text}</span>
                                  </div>
                                ))}
                          </td>
                        </tr>
                        {shown && (
                          <tr>
                            <td style={cell} />
                            <td colSpan={6} style={{ ...cell, whiteSpace: "normal" }}>
                              {fileRows(byVariant[i] ?? [], i)}
                            </td>
                          </tr>
                        )}
                      </Fragment>
                    );
                  })}
                </tbody>
              </table>
            </section>

            {report.unreadable.length > 0 && (
              <section aria-label="unreadable files">
                <h3 style={h}>{plural(report.unreadable.length, "file", "files")} whose footer could not be read</h3>
                <table style={{ borderCollapse: "collapse", fontSize: "var(--text-12)" }}>
                  <thead><tr><th style={th}>file</th><th style={th}>partitions</th><th style={th}>why</th></tr></thead>
                  <tbody>
                    {report.unreadable.map((u) => (
                      <tr key={u.path}>
                        <td style={{ ...cell, ...mono }}>{u.path}</td>
                        <td style={{ ...cell, ...mono }}>{partitionText(u.partitions)}</td>
                        <td style={{ ...cell, whiteSpace: "normal", maxWidth: 520 }}>{u.error}</td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </section>
            )}
          </>
        );
      })()}
    </main>
  );
}
