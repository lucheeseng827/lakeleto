// LineagePane — a table's Lineage view: the jobs that wrote it and the jobs that read it, as the
// lineage server `serve --lineage-from` names knows them (`GET /v1/lineage`). Asked when the view
// opens and again on Refresh; leaving the view, or opening another table, abandons the request and
// drops its answer. Every name in it came from that other server, so it is shown as text only.
import { useCallback, useEffect, useRef, useState, type CSSProperties } from "react";
import { type Backend, type LineageJob, type LineageNeighbours } from "./api";
import { Banner, Button, Chip, StatTable } from "./components";
import { consumersHeading, datasetName, emptySide, jobColumns, jobRows, SERVER } from "./lineages";

/** One tab's Lineage view. `path` is the tab's table, resolved. */
export function LineagePane({ backend, path }: { backend: Backend; path: string }) {
  const [answer, setAnswer] = useState<LineageNeighbours | null>(null);
  const [err, setErr] = useState<string | null>(null);
  const [busy, setBusy] = useState(false);
  const inFlight = useRef<AbortController | null>(null);

  const ask = useCallback(() => {
    if (!backend.lineage) return;
    inFlight.current?.abort();
    const c = new AbortController();
    inFlight.current = c;
    setBusy(true);
    setErr(null);
    backend.lineage(path, c.signal).then(
      (a) => { if (inFlight.current === c) { setAnswer(a); setErr(null); } },
      (e: unknown) => { if (inFlight.current === c) { setAnswer(null); setErr(e instanceof Error ? e.message : String(e)); } },
    ).finally(() => { if (inFlight.current === c) { inFlight.current = null; setBusy(false); } });
  }, [backend, path]);

  useEffect(() => {
    setAnswer(null);
    ask();
    return () => { const c = inFlight.current; inFlight.current = null; c?.abort(); };
  }, [ask]);

  const pane: CSSProperties = { flex: "1 1 auto", minHeight: 0, overflow: "auto", padding: "var(--gutter)" };
  const heading: CSSProperties = { fontSize: "var(--text-13, 13px)", fontWeight: "var(--weight-semibold)", margin: "16px 0 6px" };
  const muted: CSSProperties = { color: "var(--muted)", fontSize: "var(--text-12)" };
  const side = (a: LineageNeighbours, which: "producers" | "consumers") => {
    const empty = emptySide(a, which);
    if (empty != null) return <div style={muted}>{empty}</div>;
    const rows = jobRows((which === "producers" ? a.producers : a.consumers) as LineageJob[]);
    return <StatTable columns={jobColumns(rows)} rows={rows} />;
  };

  return (
    <div style={pane}>
      <div style={{ display: "flex", gap: 8, alignItems: "center", flexWrap: "wrap" }}>
        <Button size="sm" onClick={ask} disabled={busy}>{busy ? "Asking…" : "Refresh"}</Button>
        {answer && <Chip tone="neutral" title="the lineage server this Lakeleto asks">{SERVER[answer.from]}</Chip>}
        {answer && <span style={{ ...muted, fontFamily: "var(--font-mono)" }} title="the table's name in the OpenLineage events Lakeleto sends">{datasetName(answer.dataset)}</span>}
      </div>
      {err && <Banner tone="err" style={{ marginTop: 10 }}>{err}</Banner>}
      {answer && !answer.known && (
        <Banner tone="info" style={{ marginTop: 10 }}>
          {SERVER[answer.from]} has no record of this table: no job it knows has written or read it under this name.
        </Banner>
      )}
      {answer && (
        <>
          <div style={heading}>Written by</div>
          {side(answer, "producers")}
          <div style={heading}>{consumersHeading(answer)}</div>
          {side(answer, "consumers")}
          {answer.notes.map((n, i) => <div key={i} style={{ ...muted, marginTop: 8 }}>{n}</div>)}
        </>
      )}
    </div>
  );
}
