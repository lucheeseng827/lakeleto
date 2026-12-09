// The connect dialog: a server's address, a token kept out of the address bar, and what the
// server says of itself (`/v1/engines`) shown before anything is read from it. The rules it
// follows — what an address may be, when a token is cleared, what a failed check means — are in
// ./endpoint, tested without a browser.
import { useEffect, useRef, useState, type CSSProperties } from "react";
import { LakeletoHttpClient, liveConn, type Conn, type Engines } from "./api";
import { Banner, Button, TextInput } from "./components";
import { engineRows, looksLikeLakeleto, parseEndpoint, probeFailure, tokenStays, type Endpoint } from "./endpoint";

const overlay: CSSProperties = { position: "fixed", inset: 0, background: "rgba(0,0,0,0.35)", display: "flex", zIndex: 60 };
const label: CSSProperties = { display: "block", fontSize: "var(--text-12)", color: "var(--muted)", margin: "10px 0 4px" };
const hint: CSSProperties = { fontSize: "var(--text-xs)", color: "var(--muted)", marginTop: 4 };

/** What a check found: the client that asked and the answer it got, for one address and token. */
interface Checked { key: string; client: LakeletoHttpClient; base: string; caps: Engines; sameOrigin: boolean }

const page = () => ({ origin: location.origin, protocol: location.protocol });
const keyOf = (e: Endpoint, token: string) => (e.ok ? e.base + "\n" + token : "");

/** The dialog. `onConnected` gets the connection that was checked (its client, not a new one),
 *  the address it was checked at and the token typed, so the caller keeps what a reload needs. */
export function ConnectDialog({ current, seed, onConnected, onClose }: {
  current: Conn | null;
  /** The address the field starts at: the server this page is connected to, or the one it tried
   *  and was refused by, so a token typed next goes where the person was trying to reach. */
  seed: string;
  onConnected: (conn: Conn, endpoint: { base: string; sameOrigin: boolean }, token: string) => void;
  onClose: () => void;
}) {
  const [address, setAddress] = useState(seed);
  const [token, setToken] = useState("");
  const [tokenOrigin, setTokenOrigin] = useState<string | null>(null);
  const [note, setNote] = useState<string | null>(null);
  const [checking, setChecking] = useState(false);
  const [failure, setFailure] = useState<string | null>(null);
  const [checked, setChecked] = useState<Checked | null>(null);
  const inflight = useRef<AbortController | null>(null);

  const endpoint = parseEndpoint(address, page());
  const key = keyOf(endpoint, token);
  const fresh = !!checked && checked.key === key;

  useEffect(() => () => { const s = inflight.current; inflight.current = null; s?.abort(); }, []);

  // Anything typed makes an earlier check's answer stale: the check in flight is dropped.
  const changed = () => { inflight.current?.abort(); inflight.current = null; setChecking(false); setFailure(null); };
  const typeAddress = (v: string) => {
    setAddress(v);
    changed();
    const next = parseEndpoint(v, page());
    if (token && !tokenStays(tokenOrigin, next)) {
      setToken(""); setTokenOrigin(null);
      setNote("The token was cleared: it was typed for another server.");
    }
  };
  const typeToken = (v: string) => {
    setToken(v); setNote(null); changed();
    setTokenOrigin(v && endpoint.ok ? endpoint.origin : null);
  };

  const check = async () => {
    if (!endpoint.ok) return;
    inflight.current?.abort();
    const stop = new AbortController();
    inflight.current = stop;
    setChecking(true); setFailure(null); setChecked(null);
    const client = new LakeletoHttpClient({ base: endpoint.base, token });
    try {
      const caps = await client.engines({ timeoutMs: 10_000, signal: stop.signal });
      if (!looksLikeLakeleto(caps)) throw Object.assign(new Error("not a Lakeleto answer"), { name: "NotLakeleto" });
      if (stop.signal.aborted) return;
      setChecked({ key, client, base: endpoint.base, caps, sameOrigin: endpoint.sameOrigin });
    } catch (e) {
      if (stop.signal.aborted && inflight.current !== stop) return;
      setFailure(probeFailure(e, endpoint));
    } finally {
      if (inflight.current === stop) { inflight.current = null; setChecking(false); }
    }
  };
  const connect = () => {
    if (!checked || !fresh) return;
    onConnected(liveConn(checked.client, checked.base, checked.caps), { base: checked.base, sameOrigin: checked.sameOrigin }, token);
  };

  return (
    <div style={overlay} onClick={onClose}>
      <div role="dialog" aria-modal="true" aria-label="Connect to a server" onClick={(e) => e.stopPropagation()}
        onKeyDown={(e) => { if (e.key === "Escape") onClose(); }}
        style={{ margin: "auto", width: "min(560px, 94vw)", maxHeight: "86vh", background: "var(--bg)", border: "var(--border-hairline)", borderRadius: "var(--radius-lg)", boxShadow: "var(--shadow-popover)", display: "flex", flexDirection: "column", overflow: "hidden" }}>
        <div style={{ display: "flex", alignItems: "center", gap: 8, padding: "var(--pad-chrome)", borderBottom: "var(--border-hairline)" }}>
          <strong>Connect to a server</strong>
          <span style={{ flex: 1 }} />
          <Button size="sm" onClick={onClose} title="close (Esc)">×</Button>
        </div>
        <form style={{ padding: "var(--gutter)", overflow: "auto" }} autoComplete="off" onSubmit={(e) => e.preventDefault()}
          onKeyDown={(e) => {
            // Enter takes the next step: check what was typed, then connect to what was checked.
            if (e.key !== "Enter" || !(e.target instanceof HTMLInputElement)) return;
            e.preventDefault();
            if (fresh) connect(); else if (endpoint.ok && !checking) void check();
          }}>
          <label style={label} htmlFor="lk-connect-address">Server</label>
          <TextInput value={address} onChange={typeAddress} placeholder={`empty: this page's server (${location.host || "none"})`}
            inputProps={{ id: "lk-connect-address", autoFocus: true, autoComplete: "off", "aria-invalid": !endpoint.ok }} />
          {!endpoint.ok && <div style={{ ...hint, color: "var(--err-fg)" }}>{endpoint.error}</div>}
          {endpoint.ok && endpoint.warning && <div style={{ ...hint, color: "var(--warn-fg)" }}>{endpoint.warning}</div>}

          <label style={label} htmlFor="lk-connect-token">Token</label>
          <TextInput value={token} onChange={typeToken} disabled={!endpoint.ok} placeholder="none"
            inputProps={{ id: "lk-connect-token", type: "password", autoComplete: "off" }} />
          <div style={hint}>
            Sent only to this server, in the Authorization header (and, for a file download from a
            Lakeleto server that is not a plane, in the download's address). Change the server and it is cleared.
            {endpoint.ok && endpoint.sameOrigin
              ? " Kept in this tab, so a reload stays connected."
              : " Not kept: another server's token lives for this page only."}
          </div>
          {note && <div style={{ ...hint, color: "var(--warn-fg)" }}>{note}</div>}

          <div style={{ display: "flex", gap: 8, alignItems: "center", marginTop: 14 }}>
            <Button variant={fresh ? "default" : "primary"} disabled={!endpoint.ok || checking} onClick={() => void check()}>{checking ? "Checking…" : "Check"}</Button>
            <Button variant="primary" disabled={!fresh} onClick={connect}
              title={fresh ? "open this server's workspaces" : "check the server first"}>Connect</Button>
            <span style={{ flex: 1 }} />
            {current && <span style={{ ...hint, marginTop: 0 }}>Connecting replaces this server's open tabs.</span>}
          </div>

          {failure && <Banner tone="err" style={{ marginTop: 12 }}>{failure}</Banner>}
          {checked && fresh && (
            <div style={{ marginTop: 12 }} aria-label="what the server says">
              <table style={{ borderCollapse: "collapse", width: "100%", fontSize: "var(--text-12)" }}>
                <tbody>
                  {engineRows(checked.caps).map(([k, v]) => (
                    <tr key={k} style={{ borderTop: "var(--border-hairline)" }}>
                      <th scope="row" style={{ textAlign: "left", fontWeight: "normal", color: "var(--muted)", padding: "4px 8px 4px 0", whiteSpace: "nowrap", verticalAlign: "top" }}>{k}</th>
                      <td style={{ padding: "4px 0", fontFamily: "var(--font-mono)", wordBreak: "break-word" }}>{v}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
              <div style={hint}>Nothing has been read from this server yet. Connect opens its workspaces.</div>
            </div>
          )}
        </form>
      </div>
    </div>
  );
}
