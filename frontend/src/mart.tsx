// MartView — a mart's versions (`GET /v1/mart`, protocol 1.6): newest first, where each stands, the
// record that promoted it and the checks it passed. It reads, never writes: it opens `@latest` or a
// version in a tab of its own, and a promoted version's Diff against the version it was checked
// against, the form filled and nothing read until Compare is pressed. Open in dagpane downloads a
// dashboard that reads `@latest`, so it follows each promoted refresh with no new file. Withdrawing
// a version is the command line's (`lakeleto create-table <mart> --withdraw <version>`).
import { Fragment, useCallback, useEffect, useRef, useState, type CSSProperties } from "react";
import { displayPath, type Backend, type MartListing, type MartVersion } from "./api";
import { Banner, Button, Chip } from "./components";
import { baselinePath, canOpen, checkLine, latestPath, moreVersions, sizeText, stateHint, stateLabel, utc, versionTime } from "./marts";
import type { OpenTab } from "./workspace";

/** How a state's chip looks: the latest stands out, an unpromoted version warns, and every other
 *  state, one this app does not know included, is plain. */
const tone = (label: string): "indigo" | "warn" | "neutral" =>
  label === "latest" ? "indigo" : label === "unpromoted" ? "warn" : "neutral";

/** A mart's name: the last part of its directory's path. */
const martName = (path: string) => path.replace(/[\\/]+$/, "").split(/[\\/]/).pop() || path;

export function MartView({ backend, tab, canDiff, onOpen, onDiff, onOpenInDagpane }: {
  backend: Backend; tab: OpenTab; canDiff: boolean;
  /** Open `path` (`@latest`, or a version's file) in a tab titled `title`. */
  onOpen: (path: string, title: string) => void;
  /** Open `path` on its Diff view, set to compare it with `baseline` as the old side. */
  onDiff: (path: string, title: string, baseline: string) => void;
  /** Download a dagpane dashboard of the mart at `mart`, named `name`, that reads its `@latest`.
   *  Absent when no dashboard could reach this server (a page reading files in the browser). */
  onOpenInDagpane?: (mart: string, name: string) => void;
}) {
  const [listing, setListing] = useState<MartListing | null>(null);
  const [err, setErr] = useState<string | null>(null);
  const [busy, setBusy] = useState(false);
  const [expanded, setExpanded] = useState<string | null>(null);
  // How many to ask for: the server's default (the newest hundred) until more is asked for.
  const [limit, setLimit] = useState<number | undefined>(undefined);
  // Only the newest request's answer is shown: a slow one answered after a Refresh is dropped.
  const seq = useRef(0);
  const load = useCallback(() => {
    if (!backend.mart) return;
    const mine = ++seq.current;
    setBusy(true);
    backend.mart(tab.path, limit)
      .then((l) => { if (mine === seq.current) { setListing(l); setErr(null); } })
      .catch((e) => { if (mine === seq.current) setErr((e as Error).message); })
      .finally(() => { if (mine === seq.current) setBusy(false); });
  }, [backend, tab.path, limit]);
  useEffect(() => { load(); }, [load]);

  const name = martName(tab.path);
  const pane: CSSProperties = { flex: "1 1 auto", minHeight: 0, overflow: "auto", padding: "var(--gutter)" };
  const row: CSSProperties = { display: "flex", gap: 8, alignItems: "center", flexWrap: "wrap", marginBottom: 8 };
  const muted: CSSProperties = { color: "var(--muted)", fontSize: "var(--text-12)" };
  const cell: CSSProperties = { textAlign: "left", padding: "6px 10px", borderBottom: "var(--border-hairline)", whiteSpace: "nowrap", verticalAlign: "top" };
  const th: CSSProperties = { ...cell, background: "var(--panel)", fontWeight: "var(--weight-semibold)" };
  const mono: CSSProperties = { fontFamily: "var(--font-mono)" };

  const versionTitle = (v: MartVersion) => `${name}/${v.version}`;

  return (
    <main style={pane} aria-label={`versions of the mart ${name}`}>
      <div style={row}>
        <span style={{ fontSize: "var(--text-ui)", fontWeight: "var(--weight-semibold)" }}>{name}</span>
        <Chip tone="neutral">mart</Chip>
        <span style={{ ...muted, ...mono }}>{displayPath(listing?.mart ?? tab.path)}</span>
      </div>
      <div style={row}>
        {listing && (listing.latest
          ? <>
            <span style={muted}>@latest is</span>
            <Chip title={versionTime(listing.latest) ?? undefined}>{listing.latest}</Chip>
            <Button variant="primary" size="sm" onClick={() => onOpen(latestPath(listing.mart), `${name}@latest`)}
              title="Open what @latest resolves to: the newest promoted version not withdrawn, read again on each request">
              Open @latest
            </Button>
            {onOpenInDagpane && (
              <Button size="sm" onClick={() => onOpenInDagpane(listing.mart, name)}
                title="Download a dagpane dashboard that reads @latest: it moves to each version a refresh promotes, with no new file">
                ◫ Open in dagpane
              </Button>
            )}
          </>
          : <>
            <Chip tone="warn" title="Nothing is promoted, or every promoted version is withdrawn">@latest names no version</Chip>
            {onOpenInDagpane && (
              <Button size="sm" disabled
                title="Nothing is promoted, so @latest names no version for a dashboard to read. Promote a refresh first">
                ◫ Open in dagpane
              </Button>
            )}
          </>)}
        <Button size="sm" onClick={load} disabled={busy}>{busy ? "Reading…" : "Refresh"}</Button>
      </div>
      {listing && listing.total > listing.versions.length && (() => {
        const more = moreVersions(listing.versions.length, listing.total);
        return (
          <div style={{ ...row, ...muted }}>
            <span>The newest {listing.versions.length.toLocaleString("en-US")} of its {listing.total.toLocaleString("en-US")} versions.</span>
            {more && <Button size="sm" disabled={busy} onClick={() => setLimit(more.limit)}>{more.label}</Button>}
          </div>
        );
      })()}
      {err && <Banner tone="err">{err}</Banner>}
      {listing && listing.versions.length === 0 && <div style={muted}>No version yet: the mart's first refresh writes one.</div>}
      {listing && listing.versions.length > 0 && (
        <table style={{ borderCollapse: "collapse", fontSize: "var(--text-base)" }}>
          <thead><tr>
            <th style={th} aria-label="details" />
            <th style={th}>version</th><th style={th}>state</th><th style={th} aria-label="actions" />
            <th style={th}>record</th><th style={th}>checked against</th><th style={th}>checks</th>
            <th style={th}>size</th>
          </tr></thead>
          <tbody>
            {listing.versions.map((v) => {
              const label = stateLabel(v, listing.latest);
              const baseline = baselinePath(v);
              const shown = expanded === v.version;
              const checks = v.promotion?.checks ?? [];
              return (
                <Fragment key={v.version}>
                  <tr>
                    <td style={{ ...cell, padding: "0 4px" }}>
                      <button type="button" aria-expanded={shown} aria-label={`${shown ? "hide" : "show"} what ${v.version} was checked by`}
                        onClick={() => setExpanded(shown ? null : v.version)}
                        style={{ font: "inherit", border: "none", background: "transparent", color: "var(--muted)", cursor: "pointer", padding: "6px 4px" }}>
                        {shown ? "⌄" : "›"}
                      </button>
                    </td>
                    <td style={cell}>
                      <div style={mono}>{v.version}</div>
                      <div style={muted}>{versionTime(v.version) ?? ""}</div>
                    </td>
                    <td style={cell}><Chip tone={tone(label)} title={stateHint(label) || undefined}>{label}</Chip></td>
                    <td style={cell}>
                      <span style={{ display: "inline-flex", gap: 6 }}>
                        <Button size="sm" disabled={!canOpen(v)} onClick={() => onOpen(v.path, versionTitle(v))}
                          title={canOpen(v) ? `Open ${v.version} by its name` : "An unpromoted version is served by no one: read it on the machine that holds it, with lakeleto head --unpromoted"}>
                          Open
                        </Button>
                        {canDiff && baseline && v.promotion?.baseline && (
                          <Button size="sm" onClick={() => onDiff(v.path, versionTitle(v), baseline)}
                            title={`Open ${v.version}'s Diff against ${v.promotion.baseline}, the version it was checked against`}>
                            Diff
                          </Button>
                        )}
                      </span>
                    </td>
                    <td style={{ ...cell, ...mono }}>{v.promotion ? `#${v.promotion.record}` : ""}</td>
                    <td style={{ ...cell, ...mono }}>{v.promotion ? v.promotion.baseline ?? <span style={muted}>nothing: the first</span> : ""}</td>
                    <td style={{ ...cell, ...muted, whiteSpace: "normal", minWidth: 220, maxWidth: 420 }}>{checks.map(checkLine).join(" · ")}</td>
                    <td style={{ ...cell, ...muted }}>{sizeText(v.bytes)}</td>
                  </tr>
                  {shown && (
                    <tr>
                      <td style={cell} />
                      <td colSpan={7} style={{ ...cell, whiteSpace: "normal" }}>
                        <Details v={v} label={label} muted={muted} mono={mono} />
                      </td>
                    </tr>
                  )}
                </Fragment>
              );
            })}
          </tbody>
        </table>
      )}
    </main>
  );
}

/** What a version's record says, gate by gate, or what its state means when it has none. */
function Details({ v, label, muted, mono }: { v: MartVersion; label: string; muted: CSSProperties; mono: CSSProperties }) {
  const p = v.promotion;
  const line: CSSProperties = { margin: "2px 0" };
  return (
    <div style={{ display: "grid", gap: 6, maxWidth: 900 }}>
      {!p && <div style={muted}>{stateHint(label) || `The server says ${v.version} is ${v.state}.`}</div>}
      {p && (
        <div style={muted}>
          Promoted {utc(p.promoted_at_ms)} as record #{p.record}, by Lakeleto {p.lakeleto_version},{" "}
          {p.baseline ? <>checked against <span style={mono}>{p.baseline}</span></> : "the mart's first, with nothing to check it against"}.
        </div>
      )}
      {v.withdrawn_at_ms != null && <div style={muted}>Withdrawn {utc(v.withdrawn_at_ms)}.</div>}
      {v.state === "withdrawn" && v.withdrawn_at_ms == null && <div style={muted}>Withdrawn; its marker does not say when.</div>}
      {p && (p.checks ?? []).length === 0 && <div style={muted}>Its record names no checks: it was written before records kept them.</div>}
      {p && (p.checks ?? []).map((c, i) => (
        <div key={i}>
          <div style={line}>
            <Chip tone="neutral">{c.gate}</Chip>{" "}
            <span style={{ fontWeight: "var(--weight-semibold)" }}>{c.status}</span>
            {c.partial && <> <Chip tone="warn" title="Part of what it was asked went unchecked, accepted with --allow-unenforced">partial</Chip></>}
            {" "}<span>{c.reason}</span>
          </div>
          {c.contract && (
            <div style={{ ...muted, ...line }}>
              contract <span style={mono}>{c.contract.id} {c.contract.version}</span>, model <span style={mono}>{c.contract.model}</span>
            </div>
          )}
          {(c.details ?? []).map((d, j) => <div key={j} style={{ ...muted, ...mono, ...line, paddingLeft: 12 }}>{d}</div>)}
        </div>
      ))}
    </div>
  );
}
