//! The `remote` engine: the over-HTTP seam, behind the same [`Engine`] trait.
//!
//! This is the load-bearing answer to "local engine or hosted engine first?" — it is *not* a
//! separate product, it is one more `Engine`. Because the (future) UI holds a
//! `Box<dyn Engine>`, pointing Lakeleto at another machine is a config change, not a rewrite.
//!
//! **What this speaks to today.** Any server that serves the [`crate::api`] `/v1/*` contract —
//! a self-hosted `lakeleto serve` on a workstation, a jump box, or a box that can see a data
//! lake this laptop cannot; and any hosted plane that chooses to speak part of the same
//! contract. A server may serve only *part* of it; this client discovers that the ordinary way,
//! as a `404` or `501` carrying the server's own message (see [`RemoteEngine::send`]). Note in
//! particular that `schema` and `profile` are separate endpoints from the row methods, so a
//! server can answer one and not the other. Nothing here is a claim about any hosted product.
//!
//! **The server resolves its own refs.** `path` is an **opaque string** to this client: it is
//! forwarded verbatim and interpreted by the peer, which is the only side that knows what its
//! own refs mean and the only side that can read the bytes. That is why
//! [`Source::unresolved`](crate::source::Source::unresolved) exists — a ref bound for a remote
//! engine must not be resolved against *this* filesystem — and why a source that carries no
//! locally-determined format is sent with **no `format=` parameter at all**, leaving the
//! inference to the server. A caller that does know the format still passes it, and it still
//! travels as the explicit override the contract says it is.
//!
//! **A server may impose limits this contract does not.** Row windows are already the server's
//! to bound (`limit` is clamped by its `max_query_rows`), and the same goes for anything else a
//! multi-tenant peer has to defend: a hosted plane may, for example, cap how many tables one
//! `POST /v1/query` may register, or refuse paths that are not its own governed refs. Those
//! arrive as an ordinary `4xx` carrying the server's own message; this client neither mirrors
//! nor pre-checks them, because it cannot know which peer it is talking to.
//!
//! Feature-gated (`--features remote`). Wire mapping (trait ⇄ HTTP), against the same
//! [`crate::api`] contract a local `lakeleto serve` speaks (`format=` is present only when the
//! client resolved one):
//!
//! | trait method | request | response |
//! |---|---|---|
//! | `schema` | `GET /v1/schema?path=&format=` | JSON [`TableSchema`] |
//! | `profile` | `GET /v1/profile?path=&format=&scan=&distributions=` | JSON [`TableProfile`] |
//! | `preview` | `GET /v1/preview?path=&format=&limit=` | **Arrow IPC stream** |
//! | `query` / `query_capped` | `POST /v1/query` `{sql, tables[], limit?}` | **Arrow IPC stream** |
//! | `query_stream` | `POST /v1/query` `{sql, tables[], limit?, stream: true}` | **Arrow IPC stream**, read a message at a time |
//! | `scan` | `GET /v1/rows?path=&format=&offset=&limit=&sort=&desc=&filter=&cols=` | **Arrow IPC stream**, counts in `X-Lakeleto-*` headers |
//! | `stats` | `GET /v1/stats?path=&format=&filter=` | JSON [`TableProfile`] |
//! | `files` | `GET /v1/files?path=&format=` (protocol `1.9`) | JSON [`TableFiles`] |
//! | [`Peer::export`] / [`Peer::export_head`] | `GET`/`HEAD /v1/export?path=&format=&fmt=&sort=&desc=&filter=&cols=` | the export's bytes, read whole, and its labels |
//!
//! Rows travel as an uncompressed Arrow IPC **stream** ([`crate::render::to_arrow_ipc`] /
//! [`crate::render::from_arrow_ipc`]), requested with
//! `Accept: application/vnd.apache.arrow.stream`. That codec is the reason the row methods are
//! implementable at all: the JSON body those endpoints return by default is a *rendering* — an
//! `Int64` past 2^53, a decimal, a timestamp and a nested list all come back as something a
//! client has to guess at, and a zero-row window loses its columns entirely. Arrow gives the
//! remote engine the same `RowBatch` the local reader produces, types intact, so everything
//! above the trait — the grid, `--output`, profiling — behaves identically whoever read the
//! bytes. JSON stays the default for browsers; Arrow is the engine-to-engine codec.

use std::io::Read;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use arrow_array::RecordBatch;

use super::{
    Capabilities, Engine, FilterSpec, NamedSource, Peer, PeerExport, PeerLimits, ProfileOptions,
    RowBatch, RowStream, ScanResult, ScanSpec, TableFiles, TableProfile, TableSchema,
};
use crate::context::RequestContext;
use crate::error::{EngineError, Result};
use crate::source::{is_database_uri, Format, Source};

/// The media type that asks a Lakeleto server for rows as an Arrow IPC stream.
const ARROW_STREAM_MIME: &str = "application/vnd.apache.arrow.stream";

/// Largest response body this engine will read back from a server, in bytes.
///
/// This buffers bytes it did not produce, sent by a machine it does not run. Without a cap the
/// peer decides how much of *this* client's memory to spend, and
/// [`RemoteEngine::send`] has to read the body before it can act on the status — the server's
/// `{"error": …}` message is *in* that body — so an error response would be buffered as
/// unconditionally as a result. `reqwest`'s blocking client carries a 30-second default timeout,
/// which bounds how *long* a hostile peer can take but says nothing about how large it gets.
///
/// The number. The windows this engine asks for are bounded by the server before they are
/// encoded — `/v1/preview` and `POST /v1/query` clamp to its `max_query_rows` (100,000 on a
/// `lakeleto serve`, advertised on `GET /v1/engines`) — and 100k rows of Arrow IPC is a few
/// megabytes for an ordinary table and tens of megabytes for a very wide one. 256 MiB leaves an
/// order of magnitude of headroom over any legitimate window and still fits in a laptop's spare
/// memory. It sits deliberately between the two caps already in the tree — the 128 MiB
/// `MAX_RESULT_UPLOAD_BYTES` and the 512 MiB `MAX_EXPORT_BYTES` — because what crosses this wire
/// is a result *window*, not a bulk export: a caller who wants the latter should be using
/// `GET /v1/export` and writing a file. A client pointed at a server with larger row limits can
/// raise it with [`RemoteEngine::with_max_response_bytes`].
///
/// **Not the only such client.** `workspace_remote::RemoteStore` — the other HTTP client in this
/// crate, behind the same `remote` feature and pointed at a server the user likewise does not
/// run — still buffers `get_bytes` responses with no cap of its own. That is a real gap, not a
/// distinction: it is simply outside this change, which is the engine seam. Cap it there too
/// before either client is aimed at anything untrusted.
const MAX_RESPONSE_BYTES: usize = 256 * 1024 * 1024;

/// How long [`RemoteEngine::capabilities`] waits for `GET /v1/engines`. The answer is a few
/// hundred bytes the server has to hand, and the accessor can't fail, so a server slower than
/// this is reported as capabilities unknown rather than holding up the caller.
const CAPABILITIES_TIMEOUT: Duration = Duration::from_secs(5);

/// How long a server that let `GET /v1/engines` wait the whole of [`CAPABILITIES_TIMEOUT`]
/// unanswered is left unasked by a caller that has an answer to give without it. Without it, a
/// server that holds the request and never answers costs every such caller that wait, and a
/// near server's `/v1/engines` two of them. A server that refuses at once costs a round trip,
/// not a wait, and is asked again at once, as one warming up should be.
const UNANSWERED_WINDOW: Duration = Duration::from_secs(30);

/// The most of a refusal's body read for the server's message. A message is a sentence; a body
/// past this is not one, and the refusal says its status instead. Apart from the response cap,
/// which holds what was asked for: a refusal says what the server said however small that cap.
const REFUSAL_BODY_BYTES: usize = 64 * 1024;

/// The `?path=` / `?format=` pair every `/v1/*` read takes — with `format` **omitted** when the
/// client never resolved one.
///
/// A [`Source`] built by [`Source::unresolved`] deliberately carries no format: the caller named
/// a ref only the server can interpret, so the server infers the format the same way it does for
/// any of its own paths. Sending a placeholder instead would be worse than sending nothing — the
/// contract treats `format` as an explicit **override**, so a guess here becomes an instruction
/// there, and the peer would be told to misread its own bytes.
/// Refuse a source whose URI carries a connection credential, before any of it reaches the wire.
///
/// Every path below sends `source.uri()` verbatim, because the peer has to resolve the string — so
/// a database source would hand its password to another server as a query parameter or a JSON
/// field, and land it in that server's request log. This used to be stated as a caveat on
/// `wire_params` and left to caller discipline; a caveat is not a control, and the only way for a
/// reader to know it holds is for the code to enforce it.
///
/// Both tests matter. `Format::Database` catches a source the caller resolved explicitly, and
/// [`is_database_uri`] catches the case the format check alone would miss: a `postgres://…` ref
/// passed with no `--format` at all, which stays [`Source::unresolved`] and keeps `Format`'s
/// default.
fn refuse_database_source(source: &Source) -> Result<()> {
    if source.format == Format::Database || is_database_uri(&source.uri()) {
        return Err(EngineError::Forbidden(
            "the remote engine will not read a database source: its URI carries the connection \
             credential, and the peer resolves the path verbatim, so sending it would disclose \
             that credential to another server"
                .to_string(),
        ));
    }
    Ok(())
}

fn wire_params(source: &Source) -> Vec<(&'static str, String)> {
    // `uri`, not `display`: the peer has to resolve this string, so it travels verbatim. A
    // database URI must never get this far — `refuse_database_source` above rejects it at every
    // entry point, which is what makes sending `uri()` here safe.
    let mut params = vec![("path", source.uri())];
    if !source.is_unresolved() {
        params.push(("format", source.format.to_string()));
    }
    // An explicit records path and flattening are the caller's choices, like an explicit format:
    // they travel.
    if let Some(json_path) = &source.json_path {
        params.push(("json_path", json_path.clone()));
    }
    if let Some(flatten) = source.flatten {
        params.push(("flatten", flatten.as_param()));
    }
    params
}

/// What a server says about itself at `GET /v1/engines`: the part a client acts on.
#[derive(Debug, Clone, serde::Deserialize)]
#[non_exhaustive]
pub struct ServerInfo {
    /// The server's Lakeleto version.
    #[serde(default)]
    pub version: Option<String>,
    /// The `/v1` contract it speaks (see [`crate::protocol`]). `None` from a server that
    /// predates versioning, which speaks a subset of `1.0`.
    #[serde(default)]
    pub protocol: Option<String>,
    /// What its read engine does.
    pub engine: Capabilities,
    /// What each of its engines does. Empty from a server that predates the list.
    #[serde(default)]
    pub engines: Vec<Capabilities>,
    /// Whether it runs SQL over files.
    #[serde(default)]
    pub sql_available: bool,
    /// The bounds it keeps to. `None` from a server that states none.
    #[serde(default)]
    pub limits: Option<ServerLimits>,
}

/// The part of a server's `limits` (at `GET /v1/engines`) a client acts on: what its export
/// holds. Each is `None` where it is not said, as a hosted plane, which serves no export, says
/// neither.
#[derive(Debug, Clone, Default, serde::Deserialize)]
#[non_exhaustive]
pub struct ServerLimits {
    /// The most rows its `GET /v1/export` holds: past it, refused from protocol `1.14`, and
    /// before that cut without saying so.
    #[serde(default)]
    pub max_export_rows: Option<usize>,
    /// The most bytes its export may be before it is refused.
    #[serde(default)]
    pub max_export_bytes: Option<usize>,
}

/// A client for a server speaking the Lakeleto `/v1/*` HTTP contract (`lakeleto serve`).
pub struct RemoteEngine {
    endpoint: String,
    token: Option<String>,
    client: reqwest::blocking::Client,
    max_response_bytes: usize,
    /// What the server said at `GET /v1/engines`, once it has said it.
    server: Mutex<Option<Arc<ServerInfo>>>,
    /// The most [`Self::ask_bounded`] waits for `GET /v1/engines` ([`CAPABILITIES_TIMEOUT`]).
    capabilities_timeout: Duration,
    /// How long a server that let an ask wait the whole of `capabilities_timeout` unanswered is
    /// left unasked ([`UNANSWERED_WINDOW`]).
    unanswered_window: Duration,
    /// When an ask last waited the whole of `capabilities_timeout` unanswered, while no answer
    /// is kept.
    unanswered_since: Mutex<Option<Instant>>,
}

impl RemoteEngine {
    pub fn new(endpoint: impl Into<String>, token: Option<String>) -> Self {
        Self {
            endpoint: endpoint.into(),
            token,
            client: reqwest::blocking::Client::new(),
            max_response_bytes: MAX_RESPONSE_BYTES,
            server: Mutex::new(None),
            capabilities_timeout: CAPABILITIES_TIMEOUT,
            unanswered_window: UNANSWERED_WINDOW,
            unanswered_since: Mutex::new(None),
        }
    }

    /// What the server says about itself at `GET /v1/engines`: its version, the protocol it
    /// speaks, and what its engines do. Asked once and kept; asked again after a failure, since a
    /// server that was down may be up. Asked here whatever [`Self::ask_bounded`] leaves alone, by
    /// a caller that has no answer without it (`files`, `lakeleto engines --remote-url`); an
    /// answer ends that window.
    pub fn server(&self, ctx: &RequestContext) -> Result<Arc<ServerInfo>> {
        if let Some(info) = self.lock_server().clone() {
            return Ok(info);
        }
        let url = self.url("v1/engines");
        let body = self.send(ctx, self.client.get(&url), &url)?;
        let info: ServerInfo = serde_json::from_slice(&body)
            .map_err(|e| EngineError::Remote(format!("decoding response from {url}: {e}")))?;
        let info = Arc::new(info);
        *self.lock_server() = Some(info.clone());
        *self.lock_unanswered() = None;
        Ok(info)
    }

    fn lock_unanswered(&self) -> std::sync::MutexGuard<'_, Option<Instant>> {
        self.unanswered_since
            .lock()
            .unwrap_or_else(|p| p.into_inner())
    }

    fn lock_server(&self) -> std::sync::MutexGuard<'_, Option<Arc<ServerInfo>>> {
        self.server.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// The server this engine sends its requests to, as it was given.
    pub fn endpoint(&self) -> &str {
        &self.endpoint
    }

    /// Override the response byte cap ([`MAX_RESPONSE_BYTES`]).
    ///
    /// For a caller that knows its server's row limits are higher than a stock `lakeleto serve`'s
    /// — and for the tests, which would otherwise have to move a quarter of a gigabyte to prove
    /// the cap exists at all.
    pub fn with_max_response_bytes(mut self, bytes: usize) -> Self {
        self.max_response_bytes = bytes;
        self
    }

    /// Override how long this engine waits for `GET /v1/engines` where it has an answer to give
    /// without one ([`CAPABILITIES_TIMEOUT`]): its capabilities, its export limits, and whether
    /// its server answers `HEAD /v1/export`. A wait too long to represent (`Duration::MAX`) is
    /// none of the engine's own: the ask then runs under the caller's deadline, or the client's. For the tests, which would otherwise wait the whole
    /// of it for a server that does not answer, and for a caller whose server is known to be slow.
    pub fn with_capabilities_timeout(mut self, wait: Duration) -> Self {
        self.capabilities_timeout = wait;
        self
    }

    /// Override how long a server that left an ask unanswered for the whole capabilities timeout
    /// is left unasked ([`UNANSWERED_WINDOW`]). `Duration::ZERO` asks it each time.
    pub fn with_unanswered_window(mut self, window: Duration) -> Self {
        self.unanswered_window = window;
        self
    }

    /// [`Self::server`] for a caller that has an answer to give without one: waiting no longer
    /// than [`Self::with_capabilities_timeout`], or the caller's own deadline when that comes
    /// first. A server that let one such ask wait the whole of that unanswered is not asked again
    /// until [`Self::with_unanswered_window`] has passed: each caller in between is answered as
    /// one whose ask failed, at once. Only the whole wait counts: a caller whose own deadline came
    /// first, or that cancelled, learned nothing of the server, and a server that refused at once
    /// cost no wait.
    fn ask_bounded(&self, ctx: &RequestContext) -> Result<Arc<ServerInfo>> {
        if let Some(info) = self.lock_server().clone() {
            return Ok(info);
        }
        let since = *self.lock_unanswered();
        if let Some(since) = since.filter(|since| since.elapsed() < self.unanswered_window) {
            return Err(EngineError::Remote(format!(
                "{} left GET /v1/engines unanswered for {:?} {:?} ago, and is not asked again \
                 until {:?} after",
                self.endpoint,
                self.capabilities_timeout,
                since.elapsed(),
                self.unanswered_window
            )));
        }
        let whole = ctx
            .remaining()
            .is_none_or(|left| left >= self.capabilities_timeout);
        let wait = ctx.remaining().map_or(self.capabilities_timeout, |left| {
            left.min(self.capabilities_timeout)
        });
        let asked = self.server(&ctx.clone().with_timeout(wait));
        let unanswered = matches!(
            asked,
            Err(EngineError::Cancelled(crate::error::CancelReason::Deadline))
        );
        // Never over an answer another caller was given meanwhile, which [`Self::server`] keeps.
        if unanswered
            && whole
            && ctx.check().is_ok()
            && !self.unanswered_window.is_zero()
            && self.lock_server().is_none()
        {
            *self.lock_unanswered() = Some(Instant::now());
        }
        asked
    }

    /// NB: `path` is given **without** a leading slash (`"v1/preview"`), unlike
    /// [`crate::workspace_remote::RemoteStore`]'s equivalent. Passing one here yields `//v1/…`.
    fn url(&self, path: &str) -> String {
        format!("{}/{}", self.endpoint.trim_end_matches('/'), path)
    }

    /// Attach the bearer token, if this client has one.
    fn auth(&self, req: reqwest::blocking::RequestBuilder) -> reqwest::blocking::RequestBuilder {
        match &self.token {
            Some(token) => req.bearer_auth(token),
            None => req,
        }
    }

    /// Send, bound the body, and turn a non-2xx into an error carrying the **server's own**
    /// message. Every request this engine makes goes through here — there is no second path.
    ///
    /// Worth the few lines: every `/v1/*` failure answers `{"error": "…"}`, and `reqwest`'s
    /// `error_for_status` throws that body away. The case that matters most is a server built
    /// without the `sql` feature — `POST /v1/query` answers `501` with a body that says exactly
    /// which feature is missing and how to rebuild — which would otherwise reach the user as
    /// "HTTP status client error (501 Not Implemented)". An unauthorized request is the same
    /// story: the server says what is wrong with the token, and the status alone does not.
    ///
    /// The body is read under [`MAX_RESPONSE_BYTES`] in two steps, because a peer can withhold
    /// the information the first step needs: a declared `Content-Length` over the cap is refused
    /// before a single body byte is read, and the read itself is then bounded anyway so a
    /// chunked (or simply lying) response cannot go past it either.
    fn send(
        &self,
        ctx: &RequestContext,
        req: reqwest::blocking::RequestBuilder,
        url: &str,
    ) -> Result<Vec<u8>> {
        self.exchange(ctx, req, url).map(|(_, body)| body)
    }

    /// [`Self::send`], keeping the response's headers too: a grid window's counts travel there
    /// (`X-Lakeleto-Matched-Rows` and the rest), beside an Arrow body that is rows only.
    fn exchange(
        &self,
        ctx: &RequestContext,
        req: reqwest::blocking::RequestBuilder,
        url: &str,
    ) -> Result<(reqwest::header::HeaderMap, Vec<u8>)> {
        let resp = self.open(ctx, req, url)?;
        let headers = resp.headers().clone();
        Ok((headers, self.read_body(ctx, resp, url)?))
    }

    /// Send, and hand back a response whose status is a success with its body still unread:
    /// [`Self::exchange`] reads it whole, and [`Engine::query_stream`] a message at a time. A
    /// failure status is read here for the server's own message ([`Self::refusal`]).
    fn open(
        &self,
        ctx: &RequestContext,
        req: reqwest::blocking::RequestBuilder,
        url: &str,
    ) -> Result<reqwest::blocking::Response> {
        self.open_within(ctx, req, url, self.max_response_bytes)
    }

    /// [`Self::open`] under `cap` bytes, in place of [`Self::max_response_bytes`]: for an export,
    /// whose cap is also the asking server's own.
    fn open_within(
        &self,
        ctx: &RequestContext,
        req: reqwest::blocking::RequestBuilder,
        url: &str,
        cap: usize,
    ) -> Result<reqwest::blocking::Response> {
        let resp = self.dispatch(ctx, req, url)?;
        self.accept(ctx, resp, url, cap)
    }

    /// Send, under the context's deadline and in its trace, and hand back whatever the server
    /// answered, its status unread: [`Self::open_within`] judges it, and an export's `HEAD` looks
    /// at it first.
    fn dispatch(
        &self,
        ctx: &RequestContext,
        req: reqwest::blocking::RequestBuilder,
        url: &str,
    ) -> Result<reqwest::blocking::Response> {
        // Never open a connection for work whose answer is already unwanted.
        ctx.check()?;
        // A deadline becomes the request's own timeout, so it bounds the network wait rather
        // than only being noticed once the bytes are already back. `remaining()` is recomputed
        // per request, which is what makes an absolute deadline shared across several calls
        // behave as one budget instead of resetting for each.
        let req = match ctx.remaining() {
            Some(left) => req.timeout(left),
            None => req,
        };
        // The span this call is made in, as W3C's `traceparent`, so a traced server continues
        // the same trace under it; or, from a caller not recording, is told not to record
        // either. Only a server built with `otel` puts a span in the context; otherwise nothing
        // is sent. It is written from the parsed ids, never copied from the caller's header.
        let req = match ctx.span() {
            Some(span) => req.header("traceparent", span.traceparent()),
            None => req,
        };
        let resp = self.auth(req).send().map_err(|e| {
            // Prefer the context's explanation over the transport's: if the deadline is what
            // elapsed, "cancelled: the deadline for this request passed" is the true cause and
            // `Cancelled` is the variant a caller should branch on. A timeout with no deadline
            // set is the client's own configured timeout and stays a transport error.
            if e.is_timeout() && ctx.deadline().is_some() {
                return EngineError::Cancelled(crate::error::CancelReason::Deadline);
            }
            EngineError::Remote(format!("request to {url} failed: {e}"))
        })?;
        Ok(resp)
    }

    /// `resp` if it is a success no larger, by what it declares, than `cap` bytes, its body
    /// unread; otherwise why not. A refusal is the server's ([`Self::refusal`]) whatever its
    /// length: the cap holds an answer, and a refusal is none.
    fn accept(
        &self,
        ctx: &RequestContext,
        resp: reqwest::blocking::Response,
        url: &str,
        cap: usize,
    ) -> Result<reqwest::blocking::Response> {
        if !resp.status().is_success() {
            return Err(self.refusal(ctx, resp, url));
        }
        if let Some(declared) = resp.content_length() {
            if declared > cap as u64 {
                return Err(EngineError::TooLarge(format!(
                    "{url}: response declares {declared} bytes, over this client's {cap}-byte \
                     cap — ask for a smaller window, or raise the cap"
                )));
            }
        }
        Ok(resp)
    }

    /// A refusal, saying what the server said: the `error` of its JSON body, read up to
    /// [`REFUSAL_BODY_BYTES`], or its status where the body says nothing readable (none, not
    /// JSON, past the budget, or cut off). Cancelled, if the deadline passed while reading it.
    fn refusal(
        &self,
        ctx: &RequestContext,
        mut resp: reqwest::blocking::Response,
        url: &str,
    ) -> EngineError {
        let status = resp.status();
        let mut body = Vec::new();
        let read = (&mut resp)
            .take(REFUSAL_BODY_BYTES as u64 + 1)
            .read_to_end(&mut body);
        if read.is_err() {
            if let Err(cancelled) = ctx.check() {
                return cancelled;
            }
        }
        let msg = (read.is_ok() && body.len() <= REFUSAL_BODY_BYTES)
            .then(|| serde_json::from_slice::<serde_json::Value>(&body).ok())
            .flatten()
            .and_then(|v| v.get("error").and_then(|e| e.as_str()).map(String::from))
            .unwrap_or_else(|| format!("HTTP {status}"));
        EngineError::Remote(format!("{url}: {msg}"))
    }

    /// A response's whole body, read under the byte cap.
    fn read_body(
        &self,
        ctx: &RequestContext,
        resp: reqwest::blocking::Response,
        url: &str,
    ) -> Result<Vec<u8>> {
        self.read_body_within(ctx, resp, url, self.max_response_bytes)
    }

    /// [`Self::read_body`] under `cap` bytes ([`Self::open_within`]).
    fn read_body_within(
        &self,
        ctx: &RequestContext,
        mut resp: reqwest::blocking::Response,
        url: &str,
        cap: usize,
    ) -> Result<Vec<u8>> {
        // One byte past the cap is exactly enough to tell "at the limit" from "over it", and
        // stops the transfer there rather than draining whatever the peer wants to send.
        let mut body = Vec::new();
        if let Err(e) = (&mut resp).take(cap as u64 + 1).read_to_end(&mut body) {
            // The request's timeout is the context's deadline, and it covers the body: a read
            // that failed because the deadline passed is that, as it is when sending.
            ctx.check()?;
            return Err(EngineError::Remote(format!(
                "reading response from {url}: {e}"
            )));
        }
        if body.len() > cap {
            return Err(EngineError::TooLarge(format!(
                "{url}: response exceeds this client's {cap}-byte cap — ask for a smaller \
                 window, or raise the cap"
            )));
        }
        Ok(body)
    }

    /// A `GET /v1/<path>?path=&format=` whose answer is a JSON document.
    ///
    /// Routed through [`Self::send`] like every other call, rather than through
    /// `error_for_status`: the doc above says why the server's `{"error": …}` body is the part
    /// worth keeping, and `schema`/`profile` have no more right to throw it away than the row
    /// methods do. It also means the byte cap covers metadata responses too.
    fn get_json<T: serde::de::DeserializeOwned>(
        &self,
        ctx: &RequestContext,
        path: &str,
        source: &Source,
        extra: &[(&str, String)],
    ) -> Result<T> {
        refuse_database_source(source)?;
        let url = self.url(path);
        let req = self
            .client
            .get(&url)
            .query(&wire_params(source))
            .query(extra);
        let body = self.send(ctx, req, &url)?;
        serde_json::from_slice(&body)
            .map_err(|e| EngineError::Remote(format!("decoding response from {url}: {e}")))
    }

    /// The row twin of [`Self::get_json`]: same `?path=&format=` shape, but asks for — and
    /// decodes — an Arrow IPC stream instead of a JSON rendering.
    fn get_arrow(
        &self,
        ctx: &RequestContext,
        path: &str,
        source: &Source,
        extra: &[(&str, String)],
    ) -> Result<RowBatch> {
        refuse_database_source(source)?;
        let url = self.url(path);
        let req = self
            .client
            .get(&url)
            .header(reqwest::header::ACCEPT, ARROW_STREAM_MIME)
            .query(&wire_params(source))
            .query(extra);
        let body = self.send(ctx, req, &url)?;
        crate::render::from_arrow_ipc(&body)
            .map_err(|e| EngineError::Remote(format!("decoding Arrow stream from {url}: {e}")))
    }

    /// Whether the server answers `HEAD /v1/export` without running the export: protocol `1.7`
    /// or later. One that says an earlier protocol, or none, or cannot be asked within
    /// [`CAPABILITIES_TIMEOUT`] (it has no `/v1/engines`, say), is taken as one from before. Only
    /// a deadline that passed, or a caller that cancelled, is an error.
    fn answers_export_head(&self, ctx: &RequestContext) -> Result<bool> {
        // Check the context before anything else: a kept answer is given without a request, so
        // a caller that cancelled, or whose deadline passed, would otherwise be answered.
        ctx.check()?;
        match self.ask_bounded(ctx) {
            Ok(server) => Ok(server
                .protocol
                .as_deref()
                .and_then(crate::protocol::parse)
                .is_some_and(|version| version >= (1, 7))),
            Err(_) => {
                ctx.check()?;
                Ok(false)
            }
        }
    }

    /// `GET` (or, with `head`, `HEAD`) `/v1/export` of `source` as `view` shows it, in `fmt`:
    /// one request, whose body is read whole under the lower of `max_bytes` and this client's
    /// cap, and whose labels are taken from the same answer. Only the labels [`PeerExport`]
    /// names are kept: nothing else the server sends reaches the asking server's client.
    fn export_exchange(
        &self,
        ctx: &RequestContext,
        head: bool,
        source: &Source,
        view: &ScanSpec,
        fmt: &str,
        max_bytes: usize,
    ) -> Result<PeerExport> {
        refuse_database_source(source)?;
        let view = crate::protocol::encode_export_query(view)?;
        let cap = max_bytes.min(self.max_response_bytes);
        let url = self.url("v1/export");
        let req = if head {
            self.client.head(&url)
        } else {
            self.client.get(&url)
        };
        let req = req
            .query(&wire_params(source))
            .query(&[("fmt", fmt)])
            .query(&view);
        let resp = self.dispatch(ctx, req, &url)?;
        // A server that refuses the method (`405`, or `501`, as a proxy in front of one may) has
        // said nothing of its table: no labels, as a dashboard takes such a refusal, rather than
        // a failure that would stop its refresh. A `501` is read so whatever it meant (a server
        // also says it of a table no engine there scans): the `GET` says which. Any other
        // refusal is the server's own.
        let refused_method = matches!(
            resp.status(),
            reqwest::StatusCode::METHOD_NOT_ALLOWED | reqwest::StatusCode::NOT_IMPLEMENTED
        );
        if head && refused_method {
            return Ok(PeerExport::default());
        }
        let resp = self.accept(ctx, resp, &url, cap)?;
        let label = |name: &str| {
            resp.headers()
                .get(name)
                .and_then(|v| v.to_str().ok())
                .map(str::to_string)
        };
        let etag = label("etag");
        let mart = label(crate::protocol::MART_HEADER);
        let provenance = label(crate::protocol::PROVENANCE_HEADER);
        let body = if head {
            Vec::new()
        } else {
            self.read_body_within(ctx, resp, &url, cap)?
        };
        Ok(PeerExport {
            body,
            etag,
            mart,
            provenance,
        })
    }

    /// `GET /v1/rows`: a grid window, its rows as an Arrow IPC stream and its counts as
    /// `X-Lakeleto-*` headers, the way both a `lakeleto serve` and a plane answer it.
    ///
    /// `spec` is encoded by [`crate::protocol::encode_scan_query`], which refuses, before
    /// anything is sent, a window the grammar would carry as another one: a filter on a column
    /// whose name holds `:`, say, or more rows than a server serves at a time (which it would cut
    /// short). A count that is missing or unreadable is an error, not a guess: the scrollbar is
    /// sized by them, and a server that sends rows without them is not speaking this contract.
    /// So is a window holding other than the rows its header says, or more than were asked for.
    fn get_window(
        &self,
        ctx: &RequestContext,
        source: &Source,
        spec: &ScanSpec,
    ) -> Result<ScanResult> {
        refuse_database_source(source)?;
        let window = crate::protocol::encode_scan_query(spec)?;
        let url = self.url("v1/rows");
        let req = self
            .client
            .get(&url)
            .header(reqwest::header::ACCEPT, ARROW_STREAM_MIME)
            .query(&wire_params(source))
            .query(&window);
        let (headers, body) = self.exchange(ctx, req, &url)?;
        let count = |name: &str| -> Result<String> {
            headers
                .get(name)
                .and_then(|v| v.to_str().ok())
                .map(str::to_string)
                .ok_or_else(|| {
                    EngineError::Remote(format!(
                        "{url}: the window came without its `{name}` header, which the grid sizes \
                         its scrollbar by"
                    ))
                })
        };
        let number = |name: &str| -> Result<usize> {
            let text = count(name)?;
            text.parse().map_err(|_| {
                EngineError::Remote(format!("{url}: `{name}: {text}` is not a count of rows"))
            })
        };
        let flag = |name: &str| -> Result<bool> {
            match count(name)?.as_str() {
                "true" => Ok(true),
                "false" => Ok(false),
                text => Err(EngineError::Remote(format!(
                    "{url}: `{name}: {text}` is neither `true` nor `false`"
                ))),
            }
        };
        let batch = crate::render::from_arrow_ipc(&body)
            .map_err(|e| EngineError::Remote(format!("decoding Arrow stream from {url}: {e}")))?;
        let num_rows = number("x-lakeleto-num-rows")?;
        if num_rows != batch.num_rows() {
            return Err(EngineError::Remote(format!(
                "{url}: the window says it holds {num_rows} rows and its body holds {}",
                batch.num_rows()
            )));
        }
        if num_rows > spec.limit {
            return Err(EngineError::Remote(format!(
                "{url}: a window of {num_rows} rows came back for {} asked",
                spec.limit
            )));
        }
        Ok(ScanResult {
            batch,
            matched_rows: number("x-lakeleto-matched-rows")?,
            total_known: flag("x-lakeleto-total-known")?,
            scanned_rows: number("x-lakeleto-scanned-rows")?,
            bounded: flag("x-lakeleto-bounded")?,
            offset: number("x-lakeleto-offset")?,
        })
    }

    /// `POST /v1/query` — [`Self::get_json`] is GET-only, and the SQL endpoint takes a body.
    ///
    /// [`NamedSource`] is not `Serialize` (it holds a resolved [`Source`]), so the body is built
    /// by hand from the fields the endpoint reads: the registered name, and the same path, format
    /// and read options [`wire_params`] sends for a single source.
    fn post_query(
        &self,
        ctx: &RequestContext,
        sql: &str,
        tables: &[NamedSource],
        limit: Option<usize>,
    ) -> Result<RowBatch> {
        let (url, req) = self.query_request(sql, tables, limit, false)?;
        let bytes = self.send(ctx, req, &url)?;
        crate::render::from_arrow_ipc(&bytes)
            .map_err(|e| EngineError::Remote(format!("decoding Arrow stream from {url}: {e}")))
    }

    /// The `POST /v1/query` request [`Self::post_query`] and [`Engine::query_stream`] send:
    /// `stream` asks a server to write its answer as it reads it. A server that does not stream
    /// (a plane, or one from before `stream`) ignores it and answers whole, in the same codec.
    fn query_request(
        &self,
        sql: &str,
        tables: &[NamedSource],
        limit: Option<usize>,
        stream: bool,
    ) -> Result<(String, reqwest::blocking::RequestBuilder)> {
        for named in tables {
            refuse_database_source(&named.source)?;
        }
        let tables: Vec<serde_json::Value> = tables
            .iter()
            .map(|n| {
                // The same keys `wire_params` sends, so a table here and a source there cannot
                // disagree about how it is read — an unresolved source still carries no `format`.
                let mut spec = serde_json::json!({ "name": n.name });
                for (key, value) in wire_params(&n.source) {
                    spec[key] = serde_json::json!(value);
                }
                spec
            })
            .collect();
        let mut body = serde_json::json!({ "sql": sql, "tables": tables });
        if let Some(limit) = limit {
            body["limit"] = serde_json::json!(limit);
        }
        if stream {
            body["stream"] = serde_json::json!(true);
        }
        let url = self.url("v1/query");
        let req = self
            .client
            .post(&url)
            .header(reqwest::header::ACCEPT, ARROW_STREAM_MIME)
            .json(&body);
        Ok((url, req))
    }
}

/// A `POST /v1/query` answer read as it arrives, a message at a time: the batches of a
/// [`RowStream`] from [`Engine::query_stream`].
///
/// The body is an Arrow IPC stream from a machine this client does not run, read off the socket
/// rather than out of a buffer the byte cap has already bounded, so its framing is read here and
/// checked before anything is allocated for a message: the lengths it declares are held against
/// the bytes the answer may still take ([`RemoteEngine::max_response_bytes`], the bound on a whole
/// answer), and a message that names a compression codec is refused
/// ([`crate::render::ipc_message_body_len`]). Only a message that passes is decoded, by the
/// functions arrow's own stream reader decodes with, and under `catch_unwind`, for the reason
/// [`crate::render::from_arrow_ipc`] gives. Not by arrow's push decoder: it finishes a message
/// whose body is empty (a schema, a batch of no rows) only once the next bytes arrive, so a
/// message handed to it whole could be left waiting for a message that never comes.
///
/// **An answer ends at its end-of-stream marker and nowhere else.** Arrow's own reader takes a
/// stream that stops between two messages as a shorter one; a server that stops streaming part
/// way, because its query failed or its stream ran out of time, leaves exactly that, and cuts
/// its response off besides. Either is an error here, so a result cut short cannot pass for the
/// whole of it. The rows are trimmed to the cap the caller asked for, which a server may have
/// raised (it serves one row at least).
struct Incoming {
    /// The response, until the stream is done with it: let go then, which hangs up.
    body: Option<std::io::BufReader<reqwest::blocking::Response>>,
    /// The stream's schema, once its first message has said it.
    schema: Option<arrow_schema::SchemaRef>,
    /// The dictionaries the stream has sent, by id, for the batches that use them.
    dictionaries: std::collections::HashMap<i64, arrow_array::ArrayRef>,
    url: String,
    ctx: RequestContext,
    /// Bytes the answer may still take.
    left: usize,
    /// Rows the caller may still be given; `None` for all the server sends.
    rows_left: Option<usize>,
    /// Rows handed over so far, counted so a caller adding them up never wraps round: a batch
    /// that would take the count past `usize::MAX` ends the answer in an error.
    rows: usize,
    /// The answer ended, at its marker or in an error: nothing more is read.
    done: bool,
}

impl Incoming {
    /// The schema, from the stream's first message: read before [`Engine::query_stream`] returns,
    /// so a body that is not an Arrow stream is an error from the call rather than from the first
    /// batch.
    fn schema(&mut self) -> Result<arrow_schema::SchemaRef> {
        while self.schema.is_none() {
            if self.done {
                return Err(self.malformed("the stream ended before its schema"));
            }
            if self.decode_next()?.is_some() {
                // A batch is refused before its schema, so this is never reached.
                return Err(self.malformed("a record batch came before the schema"));
            }
        }
        Ok(self
            .schema
            .clone()
            .expect("the loop above ends only with a schema"))
    }

    /// Read and decode one message: a batch, or `None` for a message that is not one (the
    /// schema, a dictionary) or the end-of-stream marker, which sets `done`.
    fn decode_next(&mut self) -> Result<Option<RecordBatch>> {
        let Some((meta, body)) = self.message()? else {
            self.done = true;
            return Ok(None);
        };
        let (schema, dictionaries) = (&mut self.schema, &mut self.dictionaries);
        let decoded = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            decode_message(&meta, body, schema, dictionaries)
        }));
        match decoded {
            Ok(Ok(batch)) => Ok(batch),
            Ok(Err(e)) => Err(self.malformed(&e.to_string())),
            Err(_) => Err(self.malformed(
                "the decoder panicked part-way through, which means the message metadata does \
                 not describe the bytes that follow it",
            )),
        }
    }

    /// The next message, its metadata and its body, its framing checked before either is read:
    /// `None` at the end-of-stream marker.
    fn message(&mut self) -> Result<Option<(Vec<u8>, Vec<u8>)>> {
        // Between two messages is where a caller that stopped wanting the answer is noticed.
        self.ctx.check()?;
        let mut length = [0u8; 4];
        match self.fill(&mut length)? {
            4 => {}
            0 => {
                return Err(EngineError::Remote(format!(
                    "{}: the result ended without its end-of-stream marker, so it was cut short",
                    self.url
                )))
            }
            _ => return Err(self.cut_inside()),
        }
        self.spend(4)?;
        if length == [0xff; 4] {
            // The continuation marker: the length is the next four bytes.
            self.exact(&mut length)?;
            self.spend(4)?;
        }
        let meta_len = i32::from_le_bytes(length);
        if meta_len == 0 {
            return Ok(None);
        }
        let meta_len =
            usize::try_from(meta_len).map_err(|_| self.malformed("negative metadata length"))?;
        self.spend(meta_len)?;
        let meta = self.bytes(meta_len)?;
        let body_len = crate::render::ipc_message_body_len(&meta)
            .map_err(|e| EngineError::Remote(format!("{}: {e}", self.url)))?;
        self.spend(body_len)?;
        let body = self.bytes(body_len)?;
        Ok(Some((meta, body)))
    }

    /// The next `n` bytes, held as they arrive rather than allocated from the declared length
    /// first: a peer that declares a large message and sends nothing costs nothing here.
    fn bytes(&mut self, n: usize) -> Result<Vec<u8>> {
        let mut got = Vec::with_capacity(n.min(64 * 1024));
        let Some(body) = self.body.as_mut() else {
            return Err(self.cut_inside());
        };
        if let Err(e) = body.take(n as u64).read_to_end(&mut got) {
            self.ctx.check()?;
            return Err(EngineError::Remote(format!(
                "reading response from {}: {e}",
                self.url
            )));
        }
        if got.len() < n {
            return Err(self.cut_inside());
        }
        Ok(got)
    }

    /// Take `bytes` from what the answer may still take, before they are read.
    fn spend(&mut self, bytes: usize) -> Result<()> {
        self.left = self.left.checked_sub(bytes).ok_or_else(|| {
            EngineError::TooLarge(format!(
                "{}: the result runs past this client's byte cap — ask for fewer rows, or raise \
                 the cap",
                self.url
            ))
        })?;
        Ok(())
    }

    /// Fill `buf` from the body, or as much of it as there is: the bytes read.
    fn fill(&mut self, buf: &mut [u8]) -> Result<usize> {
        let mut read = 0;
        let Some(body) = self.body.as_mut() else {
            return Ok(0);
        };
        while read < buf.len() {
            match body.read(&mut buf[read..]) {
                Ok(0) => break,
                Ok(n) => read += n,
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
                Err(e) => {
                    // The context's explanation first, as at the send: a deadline that passed
                    // mid-body is why the read timed out.
                    self.ctx.check()?;
                    return Err(EngineError::Remote(format!(
                        "reading response from {}: {e}",
                        self.url
                    )));
                }
            }
        }
        Ok(read)
    }

    fn exact(&mut self, buf: &mut [u8]) -> Result<()> {
        if self.fill(buf)? < buf.len() {
            return Err(self.cut_inside());
        }
        Ok(())
    }

    fn cut_inside(&self) -> EngineError {
        EngineError::Remote(format!(
            "{}: the result was cut off inside a message",
            self.url
        ))
    }

    fn malformed(&self, what: &str) -> EngineError {
        EngineError::Remote(format!("decoding Arrow stream from {}: {what}", self.url))
    }
}

/// One IPC message decoded as arrow's stream reader decodes it: the schema (the first message,
/// and only that one), a dictionary, or a batch, which is returned.
fn decode_message(
    meta: &[u8],
    body: Vec<u8>,
    schema: &mut Option<arrow_schema::SchemaRef>,
    dictionaries: &mut std::collections::HashMap<i64, arrow_array::ArrayRef>,
) -> std::result::Result<Option<RecordBatch>, arrow_schema::ArrowError> {
    use arrow_ipc::MessageHeader;
    use arrow_schema::ArrowError;
    let message = arrow_ipc::root_as_message(meta)
        .map_err(|e| ArrowError::ParseError(format!("unreadable message metadata ({e})")))?;
    let body = arrow_buffer::Buffer::from_vec(body);
    let unreadable = |what: &str| ArrowError::IpcError(format!("unreadable {what} message"));
    match message.header_type() {
        MessageHeader::Schema => {
            if schema.is_some() {
                return Err(ArrowError::IpcError("a second schema".to_string()));
            }
            let fb = message
                .header_as_schema()
                .ok_or_else(|| unreadable("schema"))?;
            *schema = Some(Arc::new(arrow_ipc::convert::fb_to_schema(fb)));
            Ok(None)
        }
        MessageHeader::RecordBatch => {
            let known = schema
                .clone()
                .ok_or_else(|| ArrowError::IpcError("a record batch before the schema".into()))?;
            let batch = message
                .header_as_record_batch()
                .ok_or_else(|| unreadable("record batch"))?;
            arrow_ipc::reader::read_record_batch(
                &body,
                batch,
                known,
                dictionaries,
                None,
                &message.version(),
            )
            .map(Some)
        }
        MessageHeader::DictionaryBatch => {
            let known = schema
                .as_deref()
                .ok_or_else(|| ArrowError::IpcError("a dictionary before the schema".into()))?;
            let dictionary = message
                .header_as_dictionary_batch()
                .ok_or_else(|| unreadable("dictionary"))?;
            arrow_ipc::reader::read_dictionary(
                &body,
                dictionary,
                known,
                dictionaries,
                &message.version(),
            )?;
            Ok(None)
        }
        MessageHeader::NONE => Ok(None),
        other => Err(ArrowError::IpcError(format!(
            "a message of type {other:?}, which a stream does not carry"
        ))),
    }
}

impl Iterator for Incoming {
    type Item = Result<RecordBatch>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            if self.done || self.rows_left == Some(0) {
                // Letting go of the response hangs up: a server that streams stops its query when
                // it sees that. So it is let go here, at the last of the rows asked for and at an
                // error, not when the caller drops the stream.
                self.body = None;
                return None;
            }
            match self.decode_next() {
                Ok(Some(batch)) => {
                    let batch = match &mut self.rows_left {
                        Some(left) => {
                            let batch = batch.slice(0, batch.num_rows().min(*left));
                            *left -= batch.num_rows();
                            batch
                        }
                        None => batch,
                    };
                    let Some(rows) = self.rows.checked_add(batch.num_rows()) else {
                        self.done = true;
                        self.body = None;
                        return Some(Err(self.malformed(crate::render::UNCOUNTABLE)));
                    };
                    self.rows = rows;
                    if self.rows_left == Some(0) {
                        self.body = None;
                    }
                    return Some(Ok(batch));
                }
                Ok(None) => continue,
                Err(e) => {
                    self.done = true;
                    self.body = None;
                    return Some(Err(e));
                }
            }
        }
    }
}

impl Engine for RemoteEngine {
    fn name(&self) -> &str {
        "remote"
    }

    /// What the server's engines do, as `GET /v1/engines` says.
    ///
    /// The formats, `profile`, `scan` and `filtered_stats` are the server's read engine's, the
    /// one that answers `/v1/rows` and `/v1/stats`, and `sql` is whether the server runs SQL. A
    /// server from before `scan` and `filtered_stats` were reported says neither, and is taken at
    /// its word: this client then sends no window it cannot be sure is served.
    ///
    /// The server is asked once, through [`Self::server`], and the answer is kept. One that
    /// doesn't answer within [`CAPABILITIES_TIMEOUT`], because it is down or serves only part of
    /// `/v1` as a hosted plane does, is reported as capabilities unknown: no formats, no SQL.
    /// Its methods still send their requests, and the server answers each in its own words.
    fn capabilities(&self) -> Capabilities {
        // Not "Lakeleto Cloud": this points at whatever speaks the `/v1/*` contract, which today
        // means a `lakeleto serve`. Naming the endpoint says more than a brand would.
        let engine = format!("remote (HTTP @ {})", self.endpoint);
        match self.ask_bounded(&RequestContext::detached()) {
            Ok(server) => Capabilities {
                engine,
                formats: server.engine.formats.clone(),
                sql: server.sql_available,
                profile: server.engine.profile,
                remote: true,
                scan: server.engine.scan,
                filtered_stats: server.engine.filtered_stats,
            },
            Err(_) => Capabilities {
                engine: format!("{engine}, capabilities unknown"),
                formats: Vec::new(),
                sql: false,
                profile: false,
                remote: true,
                scan: false,
                filtered_stats: false,
            },
        }
    }

    fn schema(&self, ctx: &RequestContext, source: &Source) -> Result<TableSchema> {
        self.get_json(ctx, "v1/schema", source, &[])
    }

    fn preview(&self, ctx: &RequestContext, source: &Source, limit: usize) -> Result<RowBatch> {
        self.get_arrow(ctx, "v1/preview", source, &[("limit", limit.to_string())])
    }

    fn profile(
        &self,
        ctx: &RequestContext,
        source: &Source,
        scan_limit: usize,
    ) -> Result<TableProfile> {
        self.profile_with(ctx, source, scan_limit, ProfileOptions::default())
    }

    fn profile_with(
        &self,
        ctx: &RequestContext,
        source: &Source,
        scan_limit: usize,
        with: ProfileOptions,
    ) -> Result<TableProfile> {
        // Forward the scan limit so `--fast` (scan=0, footer-stats) and `--scan N` reach the
        // server instead of silently falling back to the server's default scan.
        let mut params = vec![("scan", scan_limit.to_string())];
        // Asked for only when declined, so a default profile is the request it always was. A
        // peer from before protocol 1.4 ignores the parameter and computes them anyway; they
        // are dropped here, so the answer is the same whichever peer gave it.
        if !with.distributions {
            params.push(("distributions", "false".to_string()));
        }
        let mut profile: TableProfile = self.get_json(ctx, "v1/profile", source, &params)?;
        if !with.distributions {
            for column in &mut profile.columns {
                column.histogram = None;
                column.top_values = None;
            }
        }
        Ok(profile)
    }

    fn query(&self, ctx: &RequestContext, sql: &str, tables: &[NamedSource]) -> Result<RowBatch> {
        // No `limit` in the body: the server applies its own default and hard ceiling
        // (advertised on `GET /v1/engines` as `limits.default_query_rows` / `max_query_rows`).
        // A remote result is bounded by the plane, not by this client — the wire contract offers
        // no "give me everything", and inventing a large number here would only pretend it does.
        self.post_query(ctx, sql, tables, None)
    }

    fn query_capped(
        &self,
        ctx: &RequestContext,
        sql: &str,
        tables: &[NamedSource],
        cap: usize,
    ) -> Result<RowBatch> {
        // Push the cap into the request rather than trimming a default-sized result locally, so
        // the server can plan with it (a plan-level LIMIT on its SQL engine) and never
        // materialize — or transfer — rows this caller is going to throw away.
        self.post_query(ctx, sql, tables, Some(cap))
    }

    /// The query's batches as the server sends them, read a message at a time ([`Incoming`]).
    ///
    /// Asks the server to stream (`stream: true`), so a `lakeleto serve` writes each batch as
    /// its engine produces it; a server that does not stream answers whole, and the answer is
    /// read the same way. `cap` travels as the request's `limit`, as for `query_capped`, and
    /// `None` leaves the server's default, as for `query`. A cap of none still asks for one row,
    /// the fewest a server serves, so that the schema comes back; the rows are trimmed here.
    ///
    /// The deadline bounds the whole answer, not only its first byte: it is the request's own
    /// timeout, which covers the body, and it is checked again between messages, with the
    /// context's cancellation.
    fn query_stream(
        &self,
        ctx: &RequestContext,
        sql: &str,
        tables: &[NamedSource],
        cap: Option<usize>,
    ) -> Result<RowStream> {
        let limit = cap.map(|cap| cap.max(1));
        let (url, req) = self.query_request(sql, tables, limit, true)?;
        let resp = self.open(ctx, req, &url)?;
        let mut incoming = Incoming {
            body: Some(std::io::BufReader::with_capacity(64 * 1024, resp)),
            schema: None,
            dictionaries: std::collections::HashMap::new(),
            url,
            ctx: ctx.clone(),
            left: self.max_response_bytes,
            rows_left: cap,
            rows: 0,
            done: false,
        };
        let schema = incoming.schema()?;
        Ok(RowStream::new(schema, incoming))
    }

    /// [`Engine::query_stream`] reads a batch at a time: a server reading through this one holds
    /// one batch of the answer, not all of it.
    fn streams_incrementally(&self) -> bool {
        true
    }

    /// The grid's window, read by the server: [`Self::get_window`].
    fn scan(&self, ctx: &RequestContext, source: &Source, spec: &ScanSpec) -> Result<ScanResult> {
        self.get_window(ctx, source, spec)
    }

    /// The data files the server reads for `source`, as `GET /v1/files` says.
    ///
    /// A server from before the route (its protocol under `1.9`) is not asked: its files are
    /// unknown, as every server's were before, and a check gates on them as unknown rather than
    /// failing to list them.
    fn files(&self, ctx: &RequestContext, source: &Source) -> Result<TableFiles> {
        let server = self.server(ctx)?;
        let serves_files = server
            .protocol
            .as_deref()
            .and_then(crate::protocol::parse)
            .is_some_and(|version| version >= (1, 9));
        if !serves_files {
            return Ok(TableFiles::default());
        }
        self.get_json(ctx, "v1/files", source, &[])
    }

    /// The profile of the rows `filters` keep, as the server computes it at `GET /v1/stats`.
    ///
    /// With no filters it is the table's profile, asked of `GET /v1/profile`, which takes
    /// `scan_limit`. With filters `scan_limit` does not travel: `/v1/stats` takes no such
    /// parameter, and the server profiles as many matching rows as it profiles a table by default
    /// (`--scan` on a `lakeleto serve`). The filters are encoded as a grid window's are, and
    /// refused the same way.
    fn stats(
        &self,
        ctx: &RequestContext,
        source: &Source,
        filters: &[FilterSpec],
        scan_limit: usize,
    ) -> Result<TableProfile> {
        if filters.is_empty() {
            return self.profile(ctx, source, scan_limit);
        }
        let filters_only = ScanSpec {
            limit: crate::protocol::ROWS_DEFAULT_LIMIT,
            filters: filters.to_vec(),
            ..Default::default()
        };
        let params: Vec<(&str, String)> = crate::protocol::encode_scan_query(&filters_only)?
            .into_iter()
            .filter(|(key, _)| *key == "filter")
            .collect();
        self.get_json(ctx, "v1/stats", source, &params)
    }

    /// This engine reads through a server, which writes its own exports: [`Peer`].
    fn peer(&self) -> Option<&dyn Peer> {
        Some(self)
    }
}

/// A server reading through this engine hands on its server's export as that server wrote it,
/// rather than read the rows through a window: a window holds at most
/// [`crate::protocol::ROWS_MAX_LIMIT`] rows, and an export is the whole view.
///
/// | method | request | response |
/// |---|---|---|
/// | `export` | `GET /v1/export?path=&format=&fmt=&sort=&desc=&filter=&cols=` | the export's bytes, read whole under the cap |
/// | `export_head` | `HEAD /v1/export?…`, the same query, of a server at protocol `1.7` or later | its labels, no body; none from an older server, or one that refuses the method (`405`, `501`) |
/// | `export_limits` | `GET /v1/engines`, once ([`RemoteEngine::server`]) | `limits.max_export_rows` and `max_export_bytes` |
impl Peer for RemoteEngine {
    fn export(
        &self,
        ctx: &RequestContext,
        source: &Source,
        view: &ScanSpec,
        fmt: &str,
        max_bytes: usize,
    ) -> Result<PeerExport> {
        self.export_exchange(ctx, false, source, view, fmt, max_bytes)
    }

    /// Asked only of a server that answers it ([`Self::answers_export_head`]). One from before
    /// ran the whole export for a `HEAD`, so it is not asked, and the answer has no labels, which
    /// a dashboard reads as "it may have moved", and reads the rows. What this client refuses of
    /// any request it refuses first, before asking the server anything.
    fn export_head(
        &self,
        ctx: &RequestContext,
        source: &Source,
        view: &ScanSpec,
        fmt: &str,
        max_bytes: usize,
    ) -> Result<PeerExport> {
        refuse_database_source(source)?;
        crate::protocol::encode_export_query(view)?;
        if !self.answers_export_head(ctx)? {
            return Ok(PeerExport::default());
        }
        self.export_exchange(ctx, true, source, view, fmt, max_bytes)
    }

    /// What the server states, asked as [`Engine::capabilities`] asks it: once, waiting no more
    /// than [`CAPABILITIES_TIMEOUT`]. A server that does not answer, or states no row limit, has
    /// none known; the bytes are then this client's cap alone.
    fn export_limits(&self, ctx: &RequestContext) -> PeerLimits {
        let stated = self
            .ask_bounded(ctx)
            .ok()
            .and_then(|server| server.limits.clone())
            .unwrap_or_default();
        PeerLimits {
            max_rows: stated.max_export_rows,
            max_bytes: stated
                .max_export_bytes
                .map_or(self.max_response_bytes, |bytes| {
                    bytes.min(self.max_response_bytes)
                }),
        }
    }
}
