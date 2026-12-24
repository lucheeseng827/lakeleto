//! The `lakeleto serve` HTTP/JSON backend (`--features serve`).
//!
//! This is the API the Phase-2 localhost SPA calls, and — crucially — the **same contract**
//! the `RemoteEngine` (Lakeleto Cloud) client speaks (`GET /v1/schema`, `GET /v1/profile`,
//! …). Building it now means the endpoint surface exists before either the UI or the hosted
//! plane, so both are built against a fixed contract.
//!
//! Every handler holds an `Arc<dyn Engine>` and calls the trait — the server never knows
//! which backend answered. Engine calls run on `spawn_blocking` because they are synchronous
//! (and the DataFusion engine drives its own runtime); doing so keeps the async request
//! threads free and avoids nesting one runtime inside another.
//!
//! ## Endpoints
//! | Method | Path | Purpose |
//! |--------|------|---------|
//! | GET  | `/healthz` | liveness |
//! | GET  | `/v1/engines` | capabilities of the serving engine + endpoint list |
//! | GET  | `/v1/schema?path=&format=` | [`TableSchema`] |
//! | GET  | `/v1/info?path=&format=` | source info (format, size, rows, columns) |
//! | GET  | `/v1/preview?path=&limit=&format=` | first N rows as `{columns, rows}` (or Arrow, see below) |
//! | GET  | `/v1/profile?path=&scan=&format=&distributions=` | [`TableProfile`] |
//! | GET  | `/v1/rows?path=&offset=&limit=&sort=&desc=&filter=&cols=` | grid window (filter→sort→page→project; or Arrow, see below) |
//! | GET  | `/v1/stats?path=&filter=` | column profile over the *filtered* view |
//! | GET  | `/v1/export?path=&fmt=&sort=&filter=&cols=` | current view as a CSV/TSV/JSON/NDJSON/Parquet download (+ `lakeleto-provenance` for a table Lakeleto wrote, `lakeleto-mart` and a weak `ETag` for a mart's version) |
//! | HEAD | `/v1/export?path=&fmt=&sort=&filter=&cols=` | the `GET`'s headers and refusals, without reading a row or taking a query place |
//! | GET  | `/v1/list?dir=` | file browser: subdirs + readable data files |
//! | POST | `/v1/query` | `{sql, file?, tables[], limit?}` → `{columns, rows, capped}` (or Arrow, see below; needs `sql`) |
//! | GET/POST | `/v1/workspaces` | list / create a workspace (the "Postman" data plane) |
//! | GET/PUT/DELETE | `/v1/workspaces/{id}` | fetch / save / delete a workspace |
//! | GET/POST | `/v1/workspaces/{id}/history` | run history (newest first) / sync-append a record |
//! | POST | `/v1/workspaces/{id}/runs` | run SQL/scan (root-confined), record it, cache on `cache:true` |
//! | GET  | `/v1/workspaces/{id}/runs/{run_id}` | a window over a cached run result |
//! | PUT/GET/HEAD | `/v1/workspaces/{id}/runs/{run_id}/result` | raw Parquet result bytes (sync up/down); `HEAD` says whether there is one without reading it |
//! | GET/PUT | `/v1/workspaces/{id}/tabs` | the caller's open tabs, beside the document and under their own version |
//! | GET  | `/v1/workspaces/{id}/export` | download a portable [`WorkspaceBundle`] |
//! | POST | `/v1/workspaces/import` | import a bundle (always mints a fresh id) |
//! | POST | `/v1/tables` | `{name, sql?, file?, tables[]}` → write the result as a NEW table (needs `--write-dir`) |
//! | POST | `/v1/workspaces/{id}/runs/{run_id}/table` | `{name}` → save a cached, complete run as a NEW table (needs `--write-dir`) |
//! | GET  | `/` and any non-API path | the embedded SPA shell (with SPA fallback) |
//!
//! Workspace endpoints persist through a [`WorkspaceStore`] (the data-plane seam mirroring
//! [`Engine`]): a local JSON+Parquet store today, a cloud store behind the same contract later.
//!
//! ## Result encoding: JSON by default, Arrow IPC on request
//!
//! The three row-returning endpoints (`/v1/preview`, `/v1/rows`, `POST /v1/query`) answer with
//! their usual JSON body unless the request's `Accept` names the exact token
//! `application/vnd.apache.arrow.stream`, in which case the body is an uncompressed Arrow IPC
//! **stream** of the same rows and the counts the JSON body carries inline travel as
//! `X-Lakeleto-*` response headers (see [`wants_arrow`] and [`RowPayload`]).
//!
//! JSON is the default *and* the fallback for every ambiguous `Accept` — including the `*/*`
//! that browsers and `fetch()` send — so the SPA needs no change and no request can be answered
//! with bytes it did not ask for. There is no `406`: the IPC codec is compiled unconditionally,
//! so negotiation cannot fail and JSON always answers.
//!
//! ### Streaming (`POST /v1/query` with `"stream": true`)
//!
//! Over Arrow only, and opt-in. The body is written as the engine produces batches, so a result
//! larger than the server's memory has an answer and the first bytes leave before the last split is
//! read. Two things change with it, both because a stream commits to its headers before it knows
//! its content:
//!
//! - `X-Lakeleto-Capped` is replaced by `X-Lakeleto-Row-Cap`. `capped` is `rows >= cap`, and a
//!   client counting the rows it receives has the first term; the header gives it the second. The
//!   fact is preserved, it just arrives in the order a stream permits.
//! - A failure *after* the first byte can only end the stream, because the status line is spent. The
//!   plan is therefore opened before the response is built, so everything knowable up front —
//!   syntax, a missing column, a refused mutation — is still a status code with a message.
//!
//! It is refused, not silently buffered, over JSON: that body's `num_rows` and `capped` do not exist
//! until the last row is read, so honouring the flag there would mean returning a different
//! document.
//!
//! That makes Arrow the engine-to-engine codec: `RemoteEngine` (`--features remote`) reads rows
//! back over HTTP with their Arrow types intact, which a JSON rendering cannot do. Its peer is
//! whatever speaks this contract — another `lakeleto serve`, or a hosted plane serving part of
//! it. Partial service is normal and needs no negotiation: an unserved route answers `404`/`501`
//! carrying the server's own message, and `path` is the *server's* string to interpret, so a
//! peer whose refs name something other than its filesystem is equally within the contract.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use axum::{
    extract::{DefaultBodyLimit, Path as UrlPath, Query, RawQuery, Request, State},
    http::{header, HeaderMap, HeaderName, HeaderValue, StatusCode, Uri},
    middleware::{from_fn_with_state, map_response, Next},
    response::{IntoResponse, Response},
    routing::{get, post, put},
    Json, Router,
};
use rust_embed::RustEmbed;
use serde::{Deserialize, Serialize};

use crate::catalog::{Catalog, PathCatalog};
use crate::context::RequestContext;
use crate::engine::registry::{EngineRegistry, Need};
use crate::engine::{
    Capabilities, ColumnSchema, Engine, NamedSource, RowBatch, RowStream, ScanResult, ScanSpec,
    TableFiles, TableProfile, TableSchema,
};
use crate::error::{CancelReason, EngineError};
use crate::protocol::{PROTOCOL_HEADER, PROTOCOL_VERSION};
use crate::render::SourceInfo;
use crate::source::{DirListing, Flatten, RemoteProbe, Source};
use crate::table_out::{NewTable, Origin, OriginTable, WriteDir};
use crate::workspace::{RunRecord, RunStatus, Workspace, WorkspaceBundle, WorkspaceStore};

/// Which names a server with no token answers: its guard against DNS rebinding.
mod hosts;

/// `POST /v1/mcp`: MCP's streamable HTTP transport.
#[cfg(feature = "mcp")]
mod mcp_http;

/// Export view cap — the most rows `GET /v1/export` will materialize.
const EXPORT_CAP: usize = 1_000_000;

/// Export byte cap — the largest rendered `GET /v1/export` body we'll return. A companion to
/// [`EXPORT_CAP`] (rows): a wide table can blow past a reasonable memory/transfer budget long
/// before a million rows, so the response is bounded in bytes too and rejected (413) past this.
/// (End-to-end streaming would need a streaming-scan across the `Engine` trait — a later step.)
const MAX_EXPORT_BYTES: usize = 512 * 1024 * 1024;

/// Ad-hoc query cap — the most rows `POST /v1/query` will materialize into a JSON response.
///
/// The endpoint used to call [`Engine::query`], which is unbounded: a `SELECT *` over a large
/// table built the whole result in memory and then serialized every row into one JSON body, so a
/// single request could take the server down. [`Engine::query_capped`] pushes the bound *into the
/// plan* on the SQL engine (a plan-level `LIMIT`), so the rows are never materialized in the first
/// place. Callers that want less can ask for less via the body's `limit`; nobody can ask for more,
/// which is the point. `GET /v1/export` remains the way to pull a large result, bounded by
/// [`EXPORT_CAP`] and [`MAX_EXPORT_BYTES`] and rendered as a stream-shaped format rather than JSON.
const QUERY_CAP: usize = 100_000;

/// The most files `GET /v1/drift` reads the footers of: past it, `413`. The report holds an entry a
/// file (about 300 bytes of JSON) and is sent whole, so this bounds it near 30 MB; `lakeleto drift`
/// on the machine has no bound.
const DRIFT_FILES_CAP: usize = 100_000;

/// How many `GET /v1/diff`s and `GET /v1/drift`s run at once. A diff with exact statistics reads
/// both tables whole, a drift every footer of a directory, and a client that gives up stops
/// neither: what bounds the work is how many may run, and one asked for past it is refused (429)
/// rather than queued behind the others.
const DIFFS_AT_ONCE: usize = 2;

/// How many `GET /v1/lineage`s ask the lineage server at once. Each holds a blocking thread for up
/// to the lookup's 30-second bound (two requests to dagron) whether or not its client is still
/// there; one asked for past it is refused (429) rather than queued.
const LINEAGES_AT_ONCE: usize = 4;

/// How many requests that run a query over a source run at once: `POST /v1/query`, `GET
/// /v1/export`, a saved query's export, `POST /v1/tables` and a workspace run. Each holds its
/// answer in memory while it works — an export up to [`MAX_EXPORT_BYTES`] — so what bounds the
/// memory a busy server takes, a dashboard refreshing a saved query among them, is how many run.
/// One asked for past it waits [`QUERY_WAIT`] for a place, then is refused with 503. A streamed
/// query holds its place only while it opens ([`STREAMS_AT_ONCE`]). Each is given its share of
/// the SQL memory a server's queries may hold, unless `--sql-memory` says otherwise
/// ([`crate::engine::sql::SqlMemory::shared_by`]).
pub(crate) const QUERIES_AT_ONCE: usize = 4;

/// How many streamed answers (`POST /v1/query` with `stream: true`) are delivered at once. A
/// stream from an engine that reads as it writes ([`Engine::streams_incrementally`]) counts among
/// [`QUERIES_AT_ONCE`] only while it opens (its plan and first batch, where a sort or an aggregate
/// does its work), then is delivered as fast as its client reads, holding a blocking thread and
/// whatever its plan buffered. A client that stays connected and stops reading holds its stream's
/// place for [`STREAM_STALL`] at most, and this bounds how many can be held so meanwhile: one
/// asked for past it is refused at once with 503, before it takes a query's place, so stalled
/// readers never hold up other queries. A stream from an engine that answers whole keeps its
/// query's place too, until it is delivered.
const STREAMS_AT_ONCE: usize = 16;

/// How long a streamed answer waits for its client to take the next part of it. A client that
/// stays connected and reads none of it for this long has its stream cut: the read stops, which
/// drops its plan; its place among [`STREAMS_AT_ONCE`] comes back, and among [`QUERIES_AT_ONCE`]
/// for an engine that answers whole; and its response ends in an error, so what it read never
/// passes for the whole answer. Timed per write of at most [`STREAM_CHUNK`], so a client that
/// keeps reading steadily, however slowly, is not cut, however long its answer takes. Nor is a
/// stream bounded by a minimum rate or a total time: a client that keeps reading, slowly, keeps
/// its place for as long as its answer takes.
///
/// The default: `serve --stream-stall` sets another, from [`STREAM_STALL_MIN`] to
/// [`STREAM_STALL_MAX`].
pub const STREAM_STALL: std::time::Duration = std::time::Duration::from_secs(60);

/// The shortest stall time `serve --stream-stall` takes: one second. Shorter would cut a client
/// that pauses at all, a garbage-collecting one among them.
pub const STREAM_STALL_MIN: std::time::Duration = std::time::Duration::from_secs(1);

/// The longest stall time `serve --stream-stall` takes: an hour. A stalled reader holds one of
/// [`STREAMS_AT_ONCE`] places until it is up, so there is no "never": that would let 16 clients
/// that stop reading refuse every other stream for good.
pub const STREAM_STALL_MAX: std::time::Duration = std::time::Duration::from_secs(3600);

/// The longest `serve --stream-max-time` takes: a day.
pub const STREAM_MAX_TIME_MAX: std::time::Duration = std::time::Duration::from_secs(86_400);

/// How long a streamed answer waits for its client, and how long it may take in all.
///
/// The stall time bounds a client that **stops** reading. Nothing bounds one that keeps reading,
/// slowly, unless `max_time` does: a stream delivered for that long is cut as a stalled one is,
/// its places given back and its response left unfinished, however steadily its client reads.
/// Unset, as by default, a stream takes as long as its answer takes.
///
/// Built from [`StreamLimits::default`] with [`StreamLimits::with_stall`] and
/// [`StreamLimits::with_max_time`], so a limit added later is not a break for every caller.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct StreamLimits {
    /// How long one write waits for room in the response: `serve --stream-stall`.
    pub stall: std::time::Duration,
    /// How long a stream may be delivered in all, from its first write: `serve
    /// --stream-max-time`. `None`, the default, is no limit.
    pub max_time: Option<std::time::Duration>,
}

impl Default for StreamLimits {
    fn default() -> StreamLimits {
        StreamLimits {
            stall: STREAM_STALL,
            max_time: None,
        }
    }
}

impl StreamLimits {
    /// These limits, with `stall` as the stall time.
    #[must_use]
    pub fn with_stall(self, stall: std::time::Duration) -> StreamLimits {
        StreamLimits { stall, ..self }
    }

    /// These limits, with `max_time` as the most a stream may take, or no most time.
    #[must_use]
    pub fn with_max_time(self, max_time: Option<std::time::Duration>) -> StreamLimits {
        StreamLimits { max_time, ..self }
    }
}

/// The most a streamed answer hands its body at once. The Arrow IPC writer writes a batch's body
/// as one slice, megabytes for a wide or long batch, and the stall time is per write, so a client
/// that reads steadily but slowly needs each write small enough to take within it.
const STREAM_CHUNK: usize = 64 * 1024;

/// How long a query waits for a place among [`QUERIES_AT_ONCE`] before it is refused.
const QUERY_WAIT: std::time::Duration = std::time::Duration::from_secs(10);

/// The `Retry-After` a query refused for want of a place is sent, in seconds.
const QUERY_RETRY_AFTER: &str = "5";

/// The most rows of each kind — added, removed, changed — `GET /v1/diff` shows with `key`.
/// The counts are whole whatever this is; it bounds only the rows the report carries.
const DIFF_SAMPLE_CAP: usize = 100;

/// Default rows for `POST /v1/query` when the body names no `limit`. Deliberately well under
/// [`QUERY_CAP`]: the interactive caller is a grid or a REPL that shows a screenful, and one that
/// genuinely wants 100k rows can say so.
const QUERY_DEFAULT_LIMIT: usize = 10_000;

/// The embedded SPA shell (`frontend/dist/`). Served at `/` with SPA fallback so the UI is
/// bundled into the single `lakeleto` binary — no separate web server, works air-gapped.
#[derive(RustEmbed)]
#[folder = "frontend/dist/"]
struct Assets;

/// Endpoints advertised by `GET /v1/engines` (kept next to the routes so they stay in sync).
/// [`endpoints`] leaves out the ones this server's engines cannot answer.
const ENDPOINTS: &[&str] = &[
    "GET /healthz",
    "GET /v1/engines",
    "GET /v1/schema?path=&format=",
    "GET /v1/info?path=&format=",
    "GET /v1/files?path=&format=",
    "GET /v1/preview?path=&limit=&format=",
    "GET /v1/profile?path=&scan=&format=&distributions=",
    "GET /v1/rows?path=&offset=&limit=&sort=&desc=&filter=col:op:value&cols=a,b",
    "GET /v1/stats?path=&filter=col:op:value",
    "GET /v1/diff?left=&right=&key=&fast=&scan=&sample=&distributions=&shift_threshold=&format=",
    "GET /v1/drift?path=&ref=",
    "GET /v1/export?path=&fmt=csv|tsv|json|ndjson|parquet&sort=&filter=&cols=",
    "HEAD /v1/export?path=&fmt=csv|tsv|json|ndjson|parquet&sort=&filter=&cols=",
    "GET /v1/list?dir=",
    "GET /v1/mart?path=&limit=",
    "GET /v1/lineage?path=",
    "POST /v1/query",
    "GET|POST /v1/workspaces",
    "GET|PUT|DELETE /v1/workspaces/{id}",
    "GET|POST /v1/workspaces/{id}/history",
    "GET|PUT /v1/workspaces/{id}/tabs",
    "GET /v1/workspaces/{id}/export",
    "GET /v1/workspaces/{id}/queries/{query_id}/export?fmt=csv|tsv|json|ndjson|parquet",
    "POST /v1/workspaces/import",
    "POST /v1/workspaces/{id}/runs",
    "GET /v1/workspaces/{id}/runs/{run_id}?offset=&limit=",
    "PUT|GET /v1/workspaces/{id}/runs/{run_id}/result",
    "HEAD /v1/workspaces/{id}/runs/{run_id}/result",
    "POST /v1/tables",
    "POST /v1/workspaces/{id}/runs/{run_id}/table",
];

/// The endpoint that asks a lineage server about a table, advertised only by a server started with
/// `--lineage-from`.
const LINEAGE_ENDPOINT: &str = "GET /v1/lineage?path=";

/// MCP's streamable HTTP transport, advertised by a build with the `mcp` feature.
#[cfg(feature = "mcp")]
const MCP_ENDPOINT: &str = "POST /v1/mcp";

/// The endpoints that write a new table, advertised only by a server started with `--write-dir`.
const WRITE_ENDPOINTS: &[&str] = &[
    "POST /v1/tables",
    "POST /v1/workspaces/{id}/runs/{run_id}/table",
];

/// Shared server state: the engines, and what every request is confined, authorized and stored
/// by.
#[derive(Clone)]
pub struct AppState {
    /// The engines this server reads with, and which one answers what: the read engine for
    /// schema, preview, profile and info; the SQL engine for `POST /v1/query` and the grid's
    /// sorted and filtered windows; the database engine for every database table.
    engines: EngineRegistry,
    default_scan: usize,
    /// When set, `/v1/*` requires this bearer token (header always; `?token=` only on a loopback
    /// bind). The SPA + `/healthz` are exempt so the page can load and health checks stay open.
    token: Option<Arc<str>>,
    /// When set, `/v1/*` file access is confined to this (canonical) directory — reads/browse
    /// outside it are refused. Off by default (the local tool's "point at any file" behaviour).
    root: Option<Arc<PathBuf>>,
    /// Whether the server is bound to a loopback address. A `?token=` query credential is only
    /// honoured on loopback — over the network the header is required (a token in a URL leaks).
    loopback: bool,
    /// The names, beyond IP addresses and `localhost`, a request may be addressed to, when this
    /// server has no token (`--allowed-host`, and a name it was bound to). `None` when it has a
    /// token, which answers any name. See [`hosts`].
    hosts: Option<Arc<[String]>>,
    /// Persistent workspaces + query history + result cache (the "Postman" data plane). Behind the
    /// [`WorkspaceStore`] trait so a synced cloud store drops in later without a route change.
    store: Arc<dyn WorkspaceStore>,
    /// Where new tables are written, when this server writes any (`--write-dir`). `None` — the
    /// default — refuses both write endpoints with 403, so a server creates no table unless its
    /// operator said where. See [`crate::table_out`].
    write_dir: Option<Arc<WriteDir>>,
    /// The catalogs `/v1/list?dir=catalog://…` browses: the process's, as the engines read them.
    #[cfg(feature = "catalog")]
    catalogs: Arc<crate::catalog::Catalogs>,
    /// Where each `/v1/export` is sent as an OpenLineage run, when one is (`serve --openlineage`,
    /// or OPENLINEAGE_URL). `None`, the default, sends nothing.
    #[cfg_attr(not(feature = "openlineage"), allow(dead_code))]
    lineage: Option<ExportLineage>,
    /// The lineage server `GET /v1/lineage` asks which jobs wrote and read a table, when there is
    /// one (`serve --lineage-from`, or LAKELETO_LINEAGE_FROM). `None`, the default, answers 501.
    #[cfg_attr(not(feature = "openlineage"), allow(dead_code))]
    lineage_from: Option<Arc<LineageFrom>>,
    /// The lineage lookups running, at most [`LINEAGES_AT_ONCE`], held as diffs are.
    #[cfg_attr(not(feature = "openlineage"), allow(dead_code))]
    lineages: Arc<tokio::sync::Semaphore>,
    /// The diffs running, at most [`DIFFS_AT_ONCE`]: each holds a permit until its work ends,
    /// whether or not its client is still there.
    diffs: Arc<tokio::sync::Semaphore>,
    /// The queries running, at most [`QUERIES_AT_ONCE`], held the same way.
    queries: Arc<tokio::sync::Semaphore>,
    /// The streamed answers being delivered, at most [`STREAMS_AT_ONCE`].
    streams: Arc<tokio::sync::Semaphore>,
    /// The MCP tools `POST /v1/mcp` answers with: `lakeleto mcp`'s, reading through these engines
    /// under this root.
    #[cfg(feature = "mcp")]
    mcp: Arc<crate::mcp::Tools>,
    /// The MCP tool calls running, at most [`mcp_http::CALLS_AT_ONCE`], held as queries are, and
    /// the ones their clients may cancel.
    #[cfg(feature = "mcp")]
    mcp_calls: Arc<mcp_http::Calls>,
    /// How long a streamed answer waits for its client, and may take in all.
    streaming: StreamLimits,
}

/// Where a server sends its exports as OpenLineage runs: the endpoint `serve` was given.
#[cfg(feature = "openlineage")]
pub type Lineage = crate::lineage::Destination;

/// Where a server's export runs go: one thread that sends them in turn, fed by a queue of at most
/// [`EXPORT_RUNS_WAITING`]. An endpoint that is slow or down holds that one thread, never the
/// pool the reads run on, and a run that finds the queue full is dropped with a warning.
#[cfg(feature = "openlineage")]
#[derive(Clone)]
struct ExportLineage {
    to: Lineage,
    queue: std::sync::mpsc::SyncSender<QueuedExport>,
}

/// An export's run, waiting to be sent: what it read, and whether it was exported.
#[cfg(feature = "openlineage")]
struct QueuedExport {
    run: crate::lineage::Run,
    path: String,
    exported: bool,
}

/// How many export runs may wait to be sent.
#[cfg(feature = "openlineage")]
const EXPORT_RUNS_WAITING: usize = 64;

#[cfg(feature = "openlineage")]
impl ExportLineage {
    fn start(to: Lineage) -> ExportLineage {
        ExportLineage::with_capacity(to, EXPORT_RUNS_WAITING)
    }

    /// The sender, with room for `waiting` runs. Its thread ends with the last server holding it.
    fn with_capacity(to: Lineage, waiting: usize) -> ExportLineage {
        let (queue, runs) = std::sync::mpsc::sync_channel::<QueuedExport>(waiting);
        let spawned = std::thread::Builder::new()
            .name("lakeleto-openlineage".to_string())
            .spawn(move || {
                for queued in runs {
                    send_export_lineage(queued);
                }
            });
        if let Err(e) = spawned {
            crate::lineage::warn(&format!(
                "no export is sent to OpenLineage: its sender did not start: {e}"
            ));
        }
        ExportLineage { to, queue }
    }

    /// Queue `run`; `false` when it was dropped instead.
    fn offer(&self, run: QueuedExport) -> bool {
        use std::sync::mpsc::TrySendError;
        match self.queue.try_send(run) {
            Ok(()) => true,
            Err(TrySendError::Full(_)) => {
                crate::lineage::warn(&format!(
                    "an export's OpenLineage run is dropped: {EXPORT_RUNS_WAITING} already wait \
                     to be sent to {}",
                    self.to.shown()
                ));
                false
            }
            Err(TrySendError::Disconnected(_)) => false,
        }
    }
}

/// Without the `openlineage` feature a server sends nothing: no value of this exists.
#[cfg(not(feature = "openlineage"))]
#[derive(Clone)]
enum ExportLineage {}

/// Without the `openlineage` feature there is nowhere to send a run: no value of this exists.
#[cfg(not(feature = "openlineage"))]
#[derive(Debug, Clone)]
pub enum Lineage {}

/// The lineage server a server asks about a table: the one `serve --lineage-from` names.
#[cfg(feature = "openlineage")]
pub type LineageFrom = crate::lineage::read::Server;

/// Without the `openlineage` feature there is no lineage server to ask: no value of this exists.
#[cfg(not(feature = "openlineage"))]
#[derive(Debug, Clone)]
pub enum LineageFrom {}

/// Where a server sends traces of its `/v1` requests: the collector `serve --otlp-endpoint` names.
#[cfg(feature = "otel")]
pub type Traces = crate::otel::Endpoint;

/// Without the `otel` feature there is nowhere to send a trace: no value of this exists.
#[cfg(not(feature = "otel"))]
#[derive(Debug, Clone)]
pub enum Traces {}

impl AppState {
    /// The engine for `need`, or a refusal naming the feature this build lacks.
    fn engine(&self, need: Need<'_>) -> Result<Arc<dyn Engine>, ApiError> {
        self.engines.resolve(need).map_err(ApiError)
    }

    /// The [`RequestContext`] every engine call on this server is made under.
    ///
    /// Detached today — `serve` imposes no deadline and has no way to cancel — so behaviour is
    /// unchanged. It exists as a single function rather than ten `RequestContext::detached()`
    /// literals at the call sites because that is the difference between one edit and ten when
    /// the two obvious follow-ups land:
    ///
    /// - a `--request-timeout` flag, which becomes `.with_timeout(..)` here;
    /// - cancel-on-disconnect. The streaming query path already stops work when a client hangs up,
    ///   but by backpressure rather than through this context: the response channel closes, the
    ///   Arrow writer fails, and the `RowStream` is dropped along with its plan (see `BodyWriter`).
    ///   Routing that through a [`CancelToken`](crate::CancelToken) here instead would extend it to
    ///   the buffered endpoints, which still cannot notice — nothing observes a hangup while the
    ///   whole response is built before the first byte.
    ///
    /// The engines already honour both — the local reader checks per file and per batch, the
    /// SQL engine runs its query under a watchdog, the remote engine turns a deadline into its
    /// HTTP timeout — so what is missing is a server-side policy, not engine support.
    fn ctx(&self) -> RequestContext {
        // Confined to --root: each file a directory read opens is checked as it is opened.
        let ctx = RequestContext::detached().with_root(self.root.as_deref().map(PathBuf::as_path));
        // In the span of the request being answered, when it is traced (`--otlp-endpoint`), so
        // the engine's calls are recorded under it. Read here, on the request's task: a blocking
        // thread has no task to read it from.
        #[cfg(feature = "otel")]
        let ctx = match crate::otel::current() {
            Some(span) => ctx.with_span(span),
            None => ctx,
        };
        ctx
    }

    /// The catalog this server resolves and browses caller-supplied paths through: a
    /// [`PathCatalog`] under [`RemoteProbe::Ambient`].
    ///
    /// The posture is `Ambient`, and the reason is what `serve` is: a local explorer the operator
    /// ran on their own machine, against their own credentials, bound to loopback by default.
    /// There is no second principal for a probe to be confused about. With `--root` set the
    /// question does not arise at all — [`locate_within`] refuses every object-store and database
    /// URI before a read or a listing reaches the catalog, because `--root` is a local-filesystem
    /// gate.
    ///
    /// It is one function, and named, for the same reason [`AppState::ctx`] is: the posture of a
    /// multi-tenant server is [`RemoteProbe::VendedOnly`], and if that is ever what this becomes,
    /// this is the line that changes rather than ten call sites that each looked fine.
    fn catalog(&self) -> PathCatalog {
        PathCatalog::new(RemoteProbe::Ambient)
    }

    /// Resolve a caller-supplied path through [`AppState::catalog`], as this server's identity.
    fn resolve(&self, path: &str, read: &ReadAs) -> Result<Source, ApiError> {
        let flatten = match read.flatten.as_deref() {
            Some(value) => Flatten::parse(value)?,
            None => None,
        };
        Ok(self
            .catalog()
            .resolve(&self.ctx(), Path::new(path), read.format.as_deref())?
            .with_json_path(read.json_path.as_deref())?
            .with_flatten(flatten))
    }

    /// The source a request's `path` names, read as every route reads one: located and confined
    /// to `--root` ([`locate_within`]), resolved, and each file it reads confined too. With the
    /// path it is read from, which under `--root` is the root's when the request's was relative.
    ///
    /// Off the request threads: a directory is walked for what it holds.
    async fn confined(&self, path: &str, read: &ReadAs) -> Result<(String, Source), ApiError> {
        let (st, path, read) = (self.clone(), path.to_string(), read.clone());
        blocking(move || {
            let path = locate_within(&st.root, &path).map_err(|e| e.0)?;
            let source = st.resolve(&path, &read).map_err(|e| e.0)?;
            confine_members(&st.root, &source).map_err(|e| e.0)?;
            Ok((path, source))
        })
        .await
    }

    /// One side of `GET /v1/diff`, by the rule `lakeleto diff` reads its arguments by
    /// ([`crate::diff::side`]), as this server reads any path: confined to `--root` first, so that
    /// whether a name exists is never told for one outside it.
    ///
    /// Under `--root` a snapshot address is refused. A snapshot is read through its table's
    /// metadata at that snapshot, and an Iceberg snapshot's manifest list and manifests can name
    /// files anywhere: [`confine_members`] checks the files of the table as it is now, not those.
    fn diff_side(
        &self,
        reference: &str,
        read: &ReadAs,
    ) -> Result<(Source, Option<crate::snapshot::SnapshotRef>), ApiError> {
        let reference = &locate_within(&self.root, reference)?;
        // Refused before anything is resolved: a name that is not there whole and ends in a
        // snapshot is a snapshot address here, since --root refuses every URI above.
        if self.root.is_some() && !Path::new(reference).exists() {
            if let Some((_, at)) = crate::snapshot::split(reference) {
                return Err(snapshot_under_root(reference, &at));
            }
        }
        let (source, at) = crate::diff::side(
            Path::new(reference),
            read.format.as_deref(),
            false,
            |path, format| {
                let read = ReadAs {
                    format: format.map(str::to_string),
                    json_path: read.json_path.clone(),
                    flatten: read.flatten.clone(),
                };
                let source = self
                    .resolve(&path.to_string_lossy(), &read)
                    .map_err(|e| e.0)?;
                confine_members(&self.root, &source).map_err(|e| e.0)?;
                Ok(source)
            },
        )?;
        // What the check above must have caught; kept so a change to the rule cannot let one by.
        if let (Some(at), Some(_)) = (&at, &self.root) {
            return Err(snapshot_under_root(reference, at));
        }
        Ok((source, at))
    }
}

/// The refusal of a snapshot address on a server confined to `--root`.
fn snapshot_under_root(reference: &str, at: &crate::snapshot::SnapshotRef) -> ApiError {
    ApiError(EngineError::Forbidden(format!(
        "`{reference}` names a snapshot (`@{at}`), which is read through its table's metadata at \
         that snapshot; this server is confined to --root and does not confine those files. \
         Compare it with `lakeleto diff` where the table is"
    )))
}

/// A place for one more diff, or `None` when [`DIFFS_AT_ONCE`] are running.
fn admit_diff(diffs: &Arc<tokio::sync::Semaphore>) -> Option<tokio::sync::OwnedSemaphorePermit> {
    diffs.clone().try_acquire_owned().ok()
}

/// A place for one more query, waiting up to [`QUERY_WAIT`] for one; `None` when
/// [`QUERIES_AT_ONCE`] are still running then. The permit is held by the work, not the request,
/// so a client that gives up does not free its place before the work ends.
async fn admit_query(
    queries: &Arc<tokio::sync::Semaphore>,
) -> Option<tokio::sync::OwnedSemaphorePermit> {
    admit_within(queries, QUERY_WAIT).await
}

/// [`admit_query`], waiting `wait`.
async fn admit_within(
    queries: &Arc<tokio::sync::Semaphore>,
    wait: std::time::Duration,
) -> Option<tokio::sync::OwnedSemaphorePermit> {
    tokio::time::timeout(wait, queries.clone().acquire_owned())
        .await
        .ok()?
        .ok()
}

/// The answer to a query that found no place within [`QUERY_WAIT`]: 503, with `Retry-After`.
fn too_many_queries() -> Response {
    (
        StatusCode::SERVICE_UNAVAILABLE,
        [(header::RETRY_AFTER, QUERY_RETRY_AFTER)],
        Json(serde_json::json!({ "error": format!(
            "this server is already running {QUERIES_AT_ONCE} queries, and none finished within \
             {} s: try again shortly",
            QUERY_WAIT.as_secs()
        ) })),
    )
        .into_response()
}

/// The answer to a stream asked for while [`STREAMS_AT_ONCE`] are being delivered: 503, with
/// `Retry-After`.
fn too_many_streams() -> Response {
    (
        StatusCode::SERVICE_UNAVAILABLE,
        [(header::RETRY_AFTER, QUERY_RETRY_AFTER)],
        Json(serde_json::json!({ "error": format!(
            "this server is already delivering {STREAMS_AT_ONCE} streamed answers, some perhaps \
             to clients that stopped reading: try again shortly, or ask without `stream`"
        ) })),
    )
        .into_response()
}

/// The answer to a `GET /v1/lineage` past [`LINEAGES_AT_ONCE`].
#[cfg_attr(not(feature = "openlineage"), allow(dead_code))]
fn too_many_lineages() -> Response {
    (
        StatusCode::TOO_MANY_REQUESTS,
        Json(serde_json::json!({ "error": format!(
            "this server is already asking its lineage server about {LINEAGES_AT_ONCE} tables: \
             try again when one answers"
        ) })),
    )
        .into_response()
}

/// The answer to a diff asked for while [`DIFFS_AT_ONCE`] are running.
fn too_many_diffs() -> Response {
    (
        StatusCode::TOO_MANY_REQUESTS,
        Json(serde_json::json!({ "error": format!(
            "this server is already running {DIFFS_AT_ONCE} diffs and drifts (one a client \
             stopped waiting for still runs to its end): try again when one finishes"
        ) })),
    )
        .into_response()
}

/// Build the router. Exposed (not just `serve`) so it can be driven in tests without a socket.
pub fn router(
    engines: EngineRegistry,
    default_scan: usize,
    token: Option<String>,
    root: Option<PathBuf>,
    loopback: bool,
    store: Arc<dyn WorkspaceStore>,
) -> Router {
    router_with_writes(engines, default_scan, token, root, loopback, store, None)
}

/// [`router`], writing new tables under `write_dir` when it is given.
pub fn router_with_writes(
    engines: EngineRegistry,
    default_scan: usize,
    token: Option<String>,
    root: Option<PathBuf>,
    loopback: bool,
    store: Arc<dyn WorkspaceStore>,
    write_dir: Option<WriteDir>,
) -> Router {
    router_with_lineage(
        engines,
        default_scan,
        token,
        root,
        loopback,
        store,
        write_dir,
        None,
    )
}

/// [`router_with_writes`], sending each `/v1/export` as an OpenLineage run to `lineage` when it is
/// given.
#[allow(clippy::too_many_arguments)]
pub fn router_with_lineage(
    engines: EngineRegistry,
    default_scan: usize,
    token: Option<String>,
    root: Option<PathBuf>,
    loopback: bool,
    store: Arc<dyn WorkspaceStore>,
    write_dir: Option<WriteDir>,
    lineage: Option<Lineage>,
) -> Router {
    router_from(
        engines,
        default_scan,
        token,
        root,
        loopback,
        store,
        write_dir,
        lineage,
        None,
        StreamLimits::default(),
        no_names(),
    )
}

/// No names beyond IP addresses and `localhost`: what a server with no token answers when its
/// operator listed none.
fn no_names() -> Arc<[String]> {
    Arc::from(Vec::new())
}

/// [`router`], answering `GET /v1/lineage` from the lineage server `from` when it is given.
pub fn router_with_lineage_from(
    engines: EngineRegistry,
    default_scan: usize,
    token: Option<String>,
    root: Option<PathBuf>,
    loopback: bool,
    store: Arc<dyn WorkspaceStore>,
    from: Option<LineageFrom>,
) -> Router {
    router_from(
        engines,
        default_scan,
        token,
        root,
        loopback,
        store,
        None,
        None,
        from,
        StreamLimits::default(),
        no_names(),
    )
}

/// `limits`, when its stall time is from [`STREAM_STALL_MIN`] to [`STREAM_STALL_MAX`] and its most
/// time, if any, from a second to [`STREAM_MAX_TIME_MAX`]: the check [`serve`] makes before it binds
/// anything, so a library caller cannot get past the bounds `--stream-stall` and
/// `--stream-max-time` have.
fn limits_within_bounds(limits: &StreamLimits) -> crate::error::Result<()> {
    let stall = limits.stall;
    if !(STREAM_STALL_MIN..=STREAM_STALL_MAX).contains(&stall) {
        return Err(EngineError::Other(format!(
            "a stream stall time of {stall:?} is outside {}..={} seconds",
            STREAM_STALL_MIN.as_secs(),
            STREAM_STALL_MAX.as_secs()
        )));
    }
    if let Some(most) = limits.max_time {
        let least = std::time::Duration::from_secs(1);
        if !(least..=STREAM_MAX_TIME_MAX).contains(&most) {
            return Err(EngineError::Other(format!(
                "a stream's most time of {most:?} is outside 1..={} seconds",
                STREAM_MAX_TIME_MAX.as_secs()
            )));
        }
    }
    Ok(())
}

/// [`router_with_lineage`], with `streaming` in place of [`StreamLimits::default`]: what [`serve`]
/// builds. With no token, a request is answered only when addressed to an IP address,
/// `localhost` or one of `hosts` ([`hosts::guard`]).
#[allow(clippy::too_many_arguments)]
fn router_from(
    engines: EngineRegistry,
    default_scan: usize,
    token: Option<String>,
    root: Option<PathBuf>,
    loopback: bool,
    store: Arc<dyn WorkspaceStore>,
    write_dir: Option<WriteDir>,
    lineage: Option<Lineage>,
    lineage_from: Option<LineageFrom>,
    streaming: StreamLimits,
    hosts: Arc<[String]>,
) -> Router {
    #[cfg(feature = "mcp")]
    let mcp = mcp_http::tools(engines.clone(), root.clone(), default_scan);
    let state = AppState {
        engines,
        default_scan,
        hosts: token.is_none().then_some(hosts),
        token: token.map(Arc::from),
        root: root.map(Arc::new),
        loopback,
        store,
        write_dir: write_dir.map(Arc::new),
        #[cfg(feature = "catalog")]
        catalogs: crate::catalog::Catalogs::configured(),
        #[cfg(feature = "openlineage")]
        lineage: lineage.map(ExportLineage::start),
        #[cfg(not(feature = "openlineage"))]
        lineage: lineage.map(|never| match never {}),
        lineage_from: lineage_from.map(Arc::new),
        lineages: Arc::new(tokio::sync::Semaphore::new(LINEAGES_AT_ONCE)),
        diffs: Arc::new(tokio::sync::Semaphore::new(DIFFS_AT_ONCE)),
        queries: Arc::new(tokio::sync::Semaphore::new(QUERIES_AT_ONCE)),
        streams: Arc::new(tokio::sync::Semaphore::new(STREAMS_AT_ONCE)),
        #[cfg(feature = "mcp")]
        mcp,
        #[cfg(feature = "mcp")]
        mcp_calls: Arc::new(mcp_http::Calls::new(mcp_http::CALLS_AT_ONCE)),
        streaming,
    };
    routes(state)
}

/// The routes, over `state`.
fn routes(state: AppState) -> Router {
    let router = Router::new()
        .route("/healthz", get(healthz))
        .route("/v1/engines", get(engines))
        .route("/v1/schema", get(schema))
        .route("/v1/info", get(info))
        .route("/v1/files", get(files))
        .route("/v1/preview", get(preview))
        .route("/v1/profile", get(profile))
        .route("/v1/rows", get(rows))
        .route("/v1/stats", get(stats))
        .route("/v1/diff", get(diff))
        .route("/v1/drift", get(drift))
        .route("/v1/export", get(export).head(export_head))
        .route("/v1/list", get(list))
        .route("/v1/mart", get(mart))
        .route("/v1/lineage", get(lineage))
        .route("/v1/query", post(query));
    // An AI agent's tools, on MCP's streamable HTTP transport.
    #[cfg(feature = "mcp")]
    let router = router.route("/v1/mcp", post(mcp_http::answer));
    router
        // Workspaces (persistent Postman-style data plane).
        .route("/v1/workspaces", get(ws_list).post(ws_create))
        .route("/v1/workspaces/import", post(ws_import))
        .route(
            "/v1/workspaces/{id}",
            get(ws_get).put(ws_save).delete(ws_delete),
        )
        .route("/v1/workspaces/{id}/tabs", get(ws_tabs).put(ws_save_tabs))
        .route(
            "/v1/workspaces/{id}/history",
            get(ws_history).post(ws_history_append),
        )
        .route("/v1/workspaces/{id}/export", get(ws_export))
        .route(
            "/v1/workspaces/{id}/queries/{query_id}/export",
            get(ws_query_export).head(ws_query_export_head),
        )
        .route("/v1/workspaces/{id}/runs", post(ws_run))
        .route("/v1/workspaces/{id}/runs/{run_id}", get(ws_run_result))
        // Result sync: raw Parquet bytes of a cached result, up (PUT) and down (GET). This is
        // what lets a RemoteStore/cloud plane mirror the local cache byte-for-byte. The raised
        // body limit is scoped to this one route (uploads are parse-validated Parquet).
        .route(
            "/v1/workspaces/{id}/runs/{run_id}/result",
            put(ws_put_result)
                .get(ws_result_raw)
                .head(ws_result_head)
                .layer(DefaultBodyLimit::max(MAX_RESULT_UPLOAD_BYTES)),
        )
        // New tables: the one way to create a table, 403 unless the server has a `--write-dir`.
        .route("/v1/tables", post(create_table))
        .route(
            "/v1/workspaces/{id}/runs/{run_id}/table",
            post(ws_run_table),
        )
        // Everything else: embedded static assets, with SPA fallback to index.html.
        .fallback(spa)
        // Bearer-auth gate on /v1/* (no-op when no token is configured).
        .layer(from_fn_with_state(state.clone(), auth))
        // With no token, a request addressed to a name this server does not answer is refused
        // before anything else sees it: the UI and `/healthz` too.
        .layer(from_fn_with_state(state.clone(), hosts::guard))
        // Outermost, so every response says which protocol it speaks, a refusal included.
        .layer(map_response(protocol_header))
        .with_state(state)
}

/// Stamp a response with the protocol version this server speaks, so a client learns it from
/// whatever it asked first.
async fn protocol_header(mut response: Response) -> Response {
    response.headers_mut().insert(
        HeaderName::from_static(PROTOCOL_HEADER),
        HeaderValue::from_static(PROTOCOL_VERSION),
    );
    response
}

/// Require the configured bearer token on `/v1/*`. The token may arrive as
/// `Authorization: Bearer <t>` or, on a loopback bind, a `?token=<t>` query param, for a link
/// made by hand: this server's own page sends the header, and is opened with the token in its
/// fragment ([`append_token`]). Constant-time compared. An empty
/// token matches no request: [`serve`] refuses one, and a router built with one is shut.
async fn auth(State(st): State<AppState>, req: Request, next: Next) -> Response {
    if let Some(expected) = &st.token {
        if req.uri().path().starts_with("/v1/") {
            let ok = !expected.is_empty()
                && token_from(&req, st.loopback)
                    .map(|t| ct_eq(t.as_bytes(), expected.as_bytes()))
                    .unwrap_or(false);
            if !ok {
                return (
                    StatusCode::UNAUTHORIZED,
                    Json(serde_json::json!({
                        "error": "unauthorized — send the bearer token as `Authorization: Bearer …` (the `?token=` query form is accepted only on a loopback bind)"
                    })),
                )
                    .into_response();
            }
        }
    }
    next.run(req).await
}

/// The bearer token carried by a request. The `Authorization: Bearer` header is always honoured;
/// the `?token=` query param is honoured **only on a loopback bind** (`allow_query`), because a
/// token in a URL leaks through browser history, shell history, and proxy/access logs.
fn token_from(req: &Request, allow_query: bool) -> Option<String> {
    if let Some(h) = req
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
    {
        if let Some(t) = h.strip_prefix("Bearer ") {
            return Some(t.trim().to_string());
        }
    }
    if !allow_query {
        return None;
    }
    let pairs = serde_urlencoded::from_str::<Vec<(String, String)>>(req.uri().query()?).ok()?;
    pairs
        .into_iter()
        .find(|(k, _)| k == "token")
        .map(|(_, v)| v)
}

/// Length-checked constant-time byte comparison (avoids leaking token length via early exit
/// beyond what the length check already reveals).
fn ct_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (x, y) in a.iter().zip(b) {
        diff |= x ^ y;
    }
    diff == 0
}

/// Serve embedded assets; fall back to `index.html` for client-side routes. API namespaces
/// (`/v1/*`, `/healthz`) are handled above, so a miss there must 404 as JSON — never the SPA.
async fn spa(uri: Uri) -> Response {
    let path = uri.path().trim_start_matches('/');
    if path == "healthz" || path.starts_with("v1/") {
        return (
            StatusCode::NOT_FOUND,
            Json(serde_json::json!({ "error": format!("no such endpoint: /{path}") })),
        )
            .into_response();
    }
    let asset = if path.is_empty() { "index.html" } else { path };
    if let Some(file) = Assets::get(asset) {
        return asset_response(asset, &file.data);
    }
    // Unknown path → hand the SPA its index.html so client-side routing can take over.
    match Assets::get("index.html") {
        Some(file) => asset_response("index.html", &file.data),
        None => (StatusCode::NOT_FOUND, "no UI bundled\n").into_response(),
    }
}

fn asset_response(path: &str, body: &[u8]) -> Response {
    let mime = match path.rsplit('.').next() {
        Some("html") => "text/html; charset=utf-8",
        Some("js") | Some("mjs") => "text/javascript; charset=utf-8",
        Some("css") => "text/css; charset=utf-8",
        Some("json") => "application/json",
        Some("svg") => "image/svg+xml",
        Some("ico") => "image/x-icon",
        Some("png") => "image/png",
        Some("woff2") => "font/woff2",
        _ => "application/octet-stream",
    };
    ([(header::CONTENT_TYPE, mime)], body.to_vec()).into_response()
}

/// Bind `addr` and serve until Ctrl-C. Owns its own multi-thread Tokio runtime so the
/// synchronous [`crate::cli::run`] can call it directly. When `open_url` is set (`lakeleto open`),
/// the browser is launched once the socket is bound. `streaming` is how long a streamed answer waits
/// for its client and may take in all ([`StreamLimits::default`] unless `--stream-stall` or
/// `--stream-max-time` says otherwise), held to the bounds those flags have. `traces` is the
/// collector each `/v1` request is sent to as a trace, when there is one (`--otlp-endpoint`).
/// `allowed_hosts` are the names, beyond IP addresses and `localhost`, a request to a server with
/// no token may be addressed to (`--allowed-host`); the name in `addr`, if it has one, is added.
// The stream settings travel together as `StreamLimits`; the rest are positional, each an
// independent operator choice the callers spell out.
#[allow(clippy::too_many_arguments)]
pub fn serve(
    addr: &str,
    engines: EngineRegistry,
    default_scan: usize,
    open_url: Option<String>,
    token: Option<String>,
    root: Option<PathBuf>,
    store: Option<Arc<dyn WorkspaceStore>>,
    write_dir: Option<WriteDir>,
    lineage: Option<Lineage>,
    lineage_from: Option<LineageFrom>,
    streaming: StreamLimits,
    traces: Option<Traces>,
    allowed_hosts: &[String],
) -> crate::error::Result<()> {
    // A blank token is refused, as `flight` refuses one: a server that was meant to need a token
    // does not start open to anyone who sends `Authorization: Bearer ` with nothing after it.
    if token.as_deref().is_some_and(|t| t.trim().is_empty()) {
        return Err(EngineError::Other(
            "the token is empty (--token or LAKELETO_TOKEN): give it a value, or leave both out \
             to serve without one"
                .to_string(),
        ));
    }
    limits_within_bounds(&streaming)?;
    let mut hosts = hosts::names(allowed_hosts).map_err(EngineError::Other)?;
    hosts.extend(hosts::bind_name(addr));
    let hosts_note = (token.is_none() && !hosts.is_empty()).then(|| hosts.join(", "));
    let root_note = root.as_ref().map(|r| r.display().to_string());
    // A server writes only where it can also read: a table it could not then open would be a
    // write nobody can check, and `--root` is the operator's statement of what this server reaches.
    if let (Some(r), Some(w)) = (&root, &write_dir) {
        if !w.path().starts_with(r) {
            return Err(EngineError::Other(format!(
                "--write-dir {} is outside --root {}: new tables must be written where this \
                 server can read them",
                w.path().display(),
                r.display()
            )));
        }
    }
    let write_dir = write_dir.map(|w| w.with_max_bytes(MAX_TABLE_BYTES as u64));
    let write_note = write_dir.as_ref().map(|w| w.path().display().to_string());
    // The workspace store: the caller's override (e.g. a RemoteStore syncing to another server
    // or Lakeleto Cloud), else the on-disk default under $LAKELETO_HOME.
    let store: Arc<dyn WorkspaceStore> = match store {
        Some(s) => s,
        None => Arc::new(crate::workspace::LocalStore::open()?),
    };
    let lineage_note = lineage.as_ref().map(lineage_url);
    let lineage_from_note = lineage_from.as_ref().map(lineage_from_shown);
    #[cfg(feature = "otel")]
    let traces_note = traces.as_ref().map(|to| to.url().to_string());
    #[cfg(not(feature = "otel"))]
    let traces_note: Option<String> = traces.map(|never| match never {});
    #[cfg(feature = "otel")]
    let tracer = traces.map(crate::otel::Tracer::start).transpose()?;
    #[cfg(feature = "otel")]
    let engines = match &tracer {
        Some(tracer) => crate::otel::instrument(engines, tracer),
        None => engines,
    };
    // Bound before the router is made, so whether a `?token=` is taken comes from the address the
    // socket has, as `flight` decides it, and not from how `--addr` spells it.
    let (listener, loopback) = listen(addr)?;
    let app = router_from(
        engines,
        default_scan,
        token.clone(),
        root,
        loopback,
        store,
        write_dir,
        lineage,
        lineage_from,
        streaming,
        Arc::from(hosts),
    );
    #[cfg(feature = "otel")]
    let app = match &tracer {
        Some(tracer) => crate::otel::traced(app, tracer.clone()),
        None => app,
    };
    // A non-loopback bind with no token is an open API on the network — warn loudly.
    if token.is_none() && !loopback {
        eprintln!("lakeleto: WARNING binding {addr} (non-loopback) with no --token — the API is unauthenticated");
        if write_note.is_some() {
            eprintln!(
                "lakeleto: WARNING and --write-dir lets anyone who reaches it write new tables"
            );
        }
    }
    if let Some(r) = &root_note {
        eprintln!("lakeleto: /v1/* file access confined to --root {r}");
    }
    if let Some(w) = &write_note {
        eprintln!(
            "lakeleto: new tables may be written under --write-dir {w} (never replacing one)"
        );
    }
    if let Some(to) = &lineage_note {
        eprintln!("lakeleto: each /v1/export is sent as an OpenLineage run to {to}");
    }
    if let Some(from) = &lineage_from_note {
        eprintln!("lakeleto: GET /v1/lineage asks {from} which jobs wrote and read a table");
    }
    if let Some(to) = &traces_note {
        eprintln!("lakeleto: each /v1 request is sent as a trace to {to} (OTLP/HTTP)");
    }
    if let Some(names) = &hosts_note {
        eprintln!(
            "lakeleto: with no --token, requests are answered when addressed to an IP address, \
             localhost, or {names}"
        );
    }
    if streaming.stall != STREAM_STALL {
        eprintln!(
            "lakeleto: a streamed query whose client reads none of it for {} s is cut \
             (--stream-stall)",
            streaming.stall.as_secs()
        );
    }
    if let Some(most) = streaming.max_time {
        eprintln!(
            "lakeleto: a streamed query still being delivered after {} s is cut \
             (--stream-max-time)",
            most.as_secs()
        );
    }
    // Precompute the URL to open (`lakeleto open`) or print (`lakeleto serve` + token), with the token
    // appended so the browser authenticates. Done before the async move so `token` isn't
    // borrowed and moved at once.
    let browser_url = open_url.map(|u| append_token(&u, token.as_deref()));
    let serve_hint = if token.is_some() && browser_url.is_none() {
        Some(append_token(&format!("http://{addr}/"), token.as_deref()))
    } else {
        None
    };
    let require_note = token.is_some();

    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .map_err(|e| EngineError::Other(format!("build server runtime: {e}")))?;
    let served = rt.block_on(async move {
        let listener = tokio::net::TcpListener::from_std(listener)
            .map_err(|e| EngineError::Other(format!("bind {addr}: {e}")))?;
        eprintln!("lakeleto: listening on http://{addr}  (Ctrl-C to stop)");
        if require_note {
            eprintln!("lakeleto: bearer token required on /v1/*");
        }
        if let Some(url) = browser_url {
            open_browser(&url);
        } else if let Some(url) = serve_hint {
            eprintln!("lakeleto: open {url}");
        }
        axum::serve(listener, app)
            .with_graceful_shutdown(shutdown_signal())
            .await
            .map_err(|e| EngineError::Other(format!("server: {e}")))?;
        Ok::<(), EngineError>(())
    });
    // The last spans, sent before the process ends, for as long as a collector answering in time
    // would take.
    #[cfg(feature = "otel")]
    if let Some(tracer) = tracer {
        tracer.flush(TRACES_FLUSH);
    }
    served
}

/// How long a stopping server waits for its last spans to be sent.
#[cfg(feature = "otel")]
const TRACES_FLUSH: std::time::Duration = std::time::Duration::from_secs(5);

/// `base` with the token, when there is one, in its fragment (`#token=`), which the page reads and
/// takes out of its address. A browser never sends a fragment, so the token reaches no server's
/// or proxy's log, and the page sends it only in the `Authorization` header.
fn append_token(base: &str, token: Option<&str>) -> String {
    match token {
        Some(t) => format!("{base}#token={}", encode_query(t)),
        None => base.to_string(),
    }
}

/// The socket [`serve`] listens on, bound now, and whether its address is loopback. That is read
/// back from the socket, so a name is judged by the address it resolved to, not by how it is
/// spelled (`localhost.example.com` is not loopback because it starts with `localhost`), and an
/// IPv4 address mapped into IPv6 is judged as the IPv4 one.
fn listen(addr: &str) -> crate::error::Result<(std::net::TcpListener, bool)> {
    let failed = |e: std::io::Error| EngineError::Other(format!("bind {addr}: {e}"));
    let listener = std::net::TcpListener::bind(addr).map_err(failed)?;
    // Tokio takes the socket over; it must not block.
    listener.set_nonblocking(true).map_err(failed)?;
    let bound = listener.local_addr().map_err(failed)?;
    Ok((listener, bound.ip().to_canonical().is_loopback()))
}

/// A request's path as this server reads it ([`crate::confine::locate`]: under `--root` a relative
/// path is the root's), refused by [`crate::confine::entry`] before it is resolved when it is
/// outside the root. What is read is the path this returns, never the one asked with.
fn locate_within(root: &Option<Arc<PathBuf>>, path: &str) -> Result<String, ApiError> {
    let root = root.as_deref().map(PathBuf::as_path);
    let path = crate::confine::locate(root, path);
    crate::confine::entry(root, &path).map_err(ApiError)?;
    Ok(path)
}

/// [`crate::confine::members`]: refuse a source that reads any file outside `--root`.
fn confine_members(root: &Option<Arc<PathBuf>>, source: &Source) -> Result<(), ApiError> {
    crate::confine::members(root.as_deref().map(PathBuf::as_path), source).map_err(ApiError)
}

/// Reject an export whose rendered body exceeds `max` bytes (→ 413). Extracted so the boundary
/// and the `TooLarge` mapping stay covered even though a real 512 MiB body is impractical to
/// materialize in a test.
fn export_cap_check(len: usize, max: usize) -> Result<(), EngineError> {
    if len > max {
        return Err(EngineError::TooLarge(format!(
            "export is {len} bytes, over the {max}-byte cap — narrow the view (filters / fewer \
             columns) or export a smaller window"
        )));
    }
    Ok(())
}

/// Default browse dir for `/v1/list`: the confinement root when one is set, else the cwd.
fn default_dir(root: &Option<Arc<PathBuf>>) -> String {
    match root {
        Some(r) => r.display().to_string(),
        None => ".".to_string(),
    }
}

async fn shutdown_signal() {
    let _ = tokio::signal::ctrl_c().await;
}

/// Best-effort browser launch. Never fails the server — on error we just print the URL so the
/// user can open it manually (e.g. headless / CI, where there is no browser).
pub(crate) fn open_browser(url: &str) {
    let (cmd, args): (&str, &[&str]) = if cfg!(target_os = "macos") {
        ("open", &[])
    } else if cfg!(target_os = "windows") {
        ("cmd", &["/C", "start", ""])
    } else {
        ("xdg-open", &[])
    };
    let launched = std::process::Command::new(cmd)
        .args(args)
        .arg(url)
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
        .is_ok();
    if launched {
        eprintln!("lakeleto: opening {url}");
    } else {
        eprintln!("lakeleto: open {url} in your browser");
    }
}

/// Percent-encode a query-parameter value. It lives with the deep links it writes.
pub use crate::link::encode_query;

// ---- request / response wire types ----------------------------------------------------

/// How a request asks for its source to be read, beyond where it is — the options every read
/// endpoint shares. One struct, `#[serde(flatten)]`ed into each request, so a new option is a field
/// here and a line in [`AppState::resolve`] rather than another argument at every call site.
///
/// Every field is a string on purpose: a flattened struct is deserialized from buffered values, and
/// a query string's buffered values are all text, so a number here would never parse.
#[derive(Deserialize, Default, Clone)]
struct ReadAs {
    #[serde(default)]
    format: Option<String>,
    /// JSON records path (see `Source::json_path`).
    #[serde(default)]
    json_path: Option<String>,
    /// Struct flattening: `all`, a number of levels, or `none` (see `Source::flatten`).
    #[serde(default)]
    flatten: Option<String>,
}

#[derive(Deserialize)]
struct SourceQuery {
    path: String,
    #[serde(flatten)]
    read: ReadAs,
}

#[derive(Deserialize)]
struct PreviewQuery {
    path: String,
    #[serde(flatten)]
    read: ReadAs,
    limit: Option<usize>,
}

#[derive(Deserialize)]
struct ProfileQuery {
    path: String,
    #[serde(flatten)]
    read: ReadAs,
    scan: Option<usize>,
    /// `false` leaves out each column's distribution (protocol 1.4): what a remote `diff` asks
    /// for, since it reads only counts and ranges. A string, as [`ReadAs`]'s fields are.
    distributions: Option<String>,
}

#[derive(Deserialize)]
struct QueryBody {
    sql: String,
    #[serde(default)]
    file: Option<String>,
    #[serde(default)]
    tables: Vec<TableSpec>,
    /// Max rows to return, clamped to [`QUERY_CAP`]; [`QUERY_DEFAULT_LIMIT`] when absent.
    #[serde(default)]
    limit: Option<usize>,
    /// Stream the result instead of buffering it — see [`query`].
    ///
    /// Opt-in rather than the default because it changes the response's shape, not just its
    /// timing: `x-lakeleto-capped` is replaced by [`H_ROW_CAP`], and a failure that happens after
    /// the first byte can only end the stream rather than change the status. Existing clients are
    /// unaffected by a field they do not send.
    #[serde(default)]
    stream: bool,
}

#[derive(Deserialize)]
struct TableSpec {
    name: String,
    path: String,
    #[serde(flatten)]
    read: ReadAs,
}

#[derive(Serialize)]
struct RowsResponse {
    columns: Vec<ColumnSchema>,
    num_rows: usize,
    rows: Vec<serde_json::Value>,
    /// True when the result filled the requested cap, so there may be more rows the caller is not
    /// seeing. Conservative by construction: a result that happens to be exactly `cap` rows long
    /// reports `true` even though nothing was dropped. Saying "there may be more" when there is
    /// not is a smaller error than the reverse, which is the silent truncation this replaces.
    /// Always `false` on the paths that window explicitly (`/v1/preview`, `/v1/rows`).
    #[serde(default)]
    capped: bool,
}

/// `GET /v1/rows` response: the row window plus counts to drive the virtual scrollbar.
#[derive(Serialize)]
struct RowsWindow {
    columns: Vec<ColumnSchema>,
    offset: usize,
    num_rows: usize,
    /// Total rows to size the scrollbar to (see `total_known`).
    matched_rows: usize,
    /// Whether `matched_rows` is exact (else the UI treats it as a lower bound and grows).
    total_known: bool,
    scanned_rows: usize,
    /// True when sort/filter ran over a capped working set (partial result for huge files).
    bounded: bool,
    rows: Vec<serde_json::Value>,
}

/// The bounds this server will enforce, stated up front so a client can show them before it hits
/// one instead of explaining a rejection afterwards.
///
/// These live on the response rather than on [`Capabilities`], despite `Capabilities` being the
/// other thing `/v1/engines` returns: they are properties of *this server* (its caps, its
/// edition), not of the engine that reads the files, and an `Engine` implementation has no
/// business knowing what the HTTP layer's export cap is. `sql_available` and `ee` are here for
/// the same reason.
#[derive(Serialize)]
struct Limits {
    /// Max rows `GET /v1/export` holds ([`EXPORT_CAP`]): a view of more is refused, never cut.
    /// Through a remote engine, the far server's, which writes the export (and, before protocol
    /// `1.14`, stops at it without saying); absent when it does not say, since no number here
    /// would be the one its export keeps to.
    #[serde(skip_serializing_if = "Option::is_none")]
    max_export_rows: Option<usize>,
    /// Max bytes that rendered export may occupy before it is refused ([`MAX_EXPORT_BYTES`]).
    /// Through a remote engine, the lowest of that, the far server's, and the engine's own cap.
    max_export_bytes: usize,
    /// Max rows `POST /v1/query` will return ([`QUERY_CAP`]).
    max_query_rows: usize,
    /// Rows `POST /v1/query` returns when the request names no `limit` ([`QUERY_DEFAULT_LIMIT`]).
    default_query_rows: usize,
    /// Max rows a workspace run will execute and cache ([`WORKSPACE_RUN_CAP`]).
    max_run_rows: usize,
    /// Simultaneous database connections a workspace may hold; `null` means unlimited, which is
    /// what every build reports now. Kept on the wire so a client that reads it, such as an older
    /// web app that capped 0.6 builds at two, sees no cap rather than a missing field.
    max_db_connections: Option<usize>,
}

#[derive(Serialize)]
struct EnginesResponse {
    /// The running binary's version (from `CARGO_PKG_VERSION`) — the SPA shows it in the header
    /// so a user can see which Lakeleto they're talking to.
    version: &'static str,
    /// The `/v1` contract this server speaks, as `major.minor`. See [`crate::protocol`].
    protocol: &'static str,
    /// What the read engine does. Kept beside `engines` for clients that read only this.
    engine: Capabilities,
    /// What every engine this server has does: the read engine, then the SQL and database
    /// engines when there are any.
    engines: Vec<Capabilities>,
    sql_available: bool,
    /// Whether this is the Lakeleto Cloud (EE) edition. Off in the open-source binary; an `ee`
    /// build flips it, which lifts the OSS connection cap in the UI. The real EE capabilities live
    /// behind the hosted plane — this flag just tells the SPA which limits to apply.
    ee: bool,
    limits: Limits,
    endpoints: Vec<&'static str>,
    /// Present only when this server writes new tables (`--write-dir`); absent means it does not,
    /// and the client should offer no "save as table".
    #[serde(skip_serializing_if = "Option::is_none")]
    writes: Option<WritesInfo>,
}

/// Where a server writes new tables, and how big one may be.
#[derive(Serialize)]
struct WritesInfo {
    /// The write directory, canonical: new tables are `<dir>/<name>.parquet`.
    dir: String,
    /// Most rows a table written by this server may hold ([`TABLE_ROW_CAP`]).
    max_rows: usize,
    /// Most bytes it may occupy on disk ([`MAX_TABLE_BYTES`]).
    max_bytes: usize,
}

// ---- result encoding (JSON | Arrow IPC) -----------------------------------------------

/// The media type that selects the Arrow IPC stream arm.
const ARROW_STREAM_MIME: &str = "application/vnd.apache.arrow.stream";

// Sidecar counts for the Arrow arm. The JSON bodies carry these inline; the Arrow body is *only*
// the rows, so the same numbers travel as response headers (canonically spelled
// `X-Lakeleto-Offset` etc. — declared lowercase because that is what `HeaderName::from_static`
// accepts, and HTTP field names are case-insensitive either way).
//
// Headers rather than Arrow schema `custom_metadata` on purpose: schema metadata round-trips
// into the decoded batch, so the schema a client reads back would no longer equal the schema the
// server read, and every later `RecordBatch::try_new` against the original schema would fail.
// Counts are transport facts about one response; they do not belong in the data's type.
const H_OFFSET: &str = "x-lakeleto-offset";
const H_NUM_ROWS: &str = "x-lakeleto-num-rows";
const H_MATCHED_ROWS: &str = "x-lakeleto-matched-rows";
const H_TOTAL_KNOWN: &str = "x-lakeleto-total-known";
const H_SCANNED_ROWS: &str = "x-lakeleto-scanned-rows";
const H_BOUNDED: &str = "x-lakeleto-bounded";
const H_CAPPED: &str = "x-lakeleto-capped";
/// The effective row cap, sent on a **streaming** query response in place of [`H_CAPPED`].
///
/// `capped` is `num_rows >= cap`, and a streaming response cannot know `num_rows` before its first
/// byte — headers are long gone by then. But the client can compute it: it counts the rows it
/// receives, and this header tells it the only other term. So no information is lost, it just
/// arrives in the order a stream permits. (A client that sent an explicit `limit` already knew the
/// cap; this is for the one that relied on the server default.)
const H_ROW_CAP: &str = "x-lakeleto-row-cap";

/// Does this request want Arrow IPC instead of JSON?
///
/// True only when `Accept` lists the exact [`ARROW_STREAM_MIME`] token. Everything else — an
/// absent header, `*/*`, `application/json`, anything unrecognised — is JSON, because `*/*` is
/// what browsers and `fetch()` send and answering those with a binary body would break every
/// web client. Each comma-separated entry is compared on its media-type portion only, with any
/// `;q=`/parameter suffix stripped, ASCII-case-insensitively.
///
/// Deliberately returns a `bool` and never a "not acceptable" error: `arrow-ipc` is compiled
/// unconditionally (see Cargo.toml), so negotiation cannot fail, and JSON is a valid answer to
/// any `Accept`. No handler here returns `406`.
fn wants_arrow(headers: &HeaderMap) -> bool {
    let Some(accept) = headers.get(header::ACCEPT).and_then(|v| v.to_str().ok()) else {
        return false;
    };
    accept.split(',').any(|entry| {
        entry
            .split(';')
            .next()
            .unwrap_or("")
            .trim()
            .eq_ignore_ascii_case(ARROW_STREAM_MIME)
    })
}

/// `"true"`/`"false"` — the wire spelling of a sidecar boolean.
fn hv_bool(b: bool) -> HeaderValue {
    HeaderValue::from_static(if b { "true" } else { "false" })
}

/// A count as a header value. Infallible for a `usize` — the decimal spelling is always
/// header-safe — so the `unwrap_or` never fires and does not need a story.
fn hv_usize(n: usize) -> HeaderValue {
    HeaderValue::from_str(&n.to_string()).unwrap_or_else(|_| HeaderValue::from_static("0"))
}

/// One row-returning response body, already encoded.
///
/// Both arms are serialized on the blocking worker, right beside the engine call that produced
/// the batch: rendering a window (JSON *or* IPC) is real CPU work and does not belong on an
/// async request thread. The handler only picks which encoder runs and turns the bytes into a
/// response.
///
/// The Arrow body deliberately gets **no separate byte cap**, unlike `GET /v1/export`
/// ([`MAX_EXPORT_BYTES`]). Export is row-capped at a million and can therefore blow past any
/// sane byte budget while still being "in bounds"; these three endpoints are already bounded far
/// tighter at the row level before an engine runs (`/v1/preview` and `POST /v1/query` clamp to
/// [`QUERY_CAP`], `/v1/rows` clamps its `limit`), and the same rows are served over the JSON arm
/// with no byte cap either. A cap only on the binary arm would reject requests the JSON arm
/// answers, which is the wrong asymmetry.
enum RowPayload<T> {
    /// The default: the same JSON body the endpoint has always returned, byte for byte.
    Json(T),
    /// Arrow IPC stream bytes, plus the counts the JSON body would have carried inline.
    Arrow(Vec<u8>, Vec<(&'static str, HeaderValue)>),
}

impl<T: Serialize> IntoResponse for RowPayload<T> {
    fn into_response(self) -> Response {
        match self {
            RowPayload::Json(body) => Json(body).into_response(),
            RowPayload::Arrow(bytes, counts) => {
                let mut headers = HeaderMap::with_capacity(counts.len() + 1);
                headers.insert(
                    header::CONTENT_TYPE,
                    HeaderValue::from_static(ARROW_STREAM_MIME),
                );
                for (name, value) in counts {
                    headers.insert(HeaderName::from_static(name), value);
                }
                (headers, bytes).into_response()
            }
        }
    }
}

// ---- handlers -------------------------------------------------------------------------

async fn healthz() -> &'static str {
    "ok\n"
}

async fn engines(State(st): State<AppState>) -> Result<Json<EnginesResponse>, ApiError> {
    // Asked on a blocking worker: a remote engine answers by asking its server.
    let registry = st.engines.clone();
    let ctx = st.ctx();
    let (engine, engines, export) = blocking(move || {
        let engines: Vec<Capabilities> = registry
            .engines()
            .iter()
            .map(|engine| engine.capabilities())
            .collect();
        // An export is scanned by the read engine; through a remote one, the far server writes it,
        // and holds it to its own limits, and the engine reads it under its own byte cap.
        let export = match registry.engines()[0].peer() {
            Some(peer) => {
                let far = peer.export_limits(&ctx);
                (far.max_rows, far.max_bytes.min(MAX_EXPORT_BYTES))
            }
            None => (Some(EXPORT_CAP), MAX_EXPORT_BYTES),
        };
        Ok((engines[0].clone(), engines, export))
    })
    .await?;
    Ok(Json(EnginesResponse {
        version: env!("CARGO_PKG_VERSION"),
        protocol: PROTOCOL_VERSION,
        engine,
        engines,
        sql_available: st.engines.has_sql(),
        ee: cfg!(feature = "ee"),
        limits: Limits {
            max_export_rows: export.0,
            max_export_bytes: export.1,
            max_query_rows: QUERY_CAP,
            default_query_rows: QUERY_DEFAULT_LIMIT,
            max_run_rows: WORKSPACE_RUN_CAP,
            max_db_connections: None,
        },
        endpoints: endpoints(
            &st.engines,
            st.write_dir.is_some(),
            st.lineage_from.is_some(),
        ),
        writes: st.write_dir.as_ref().map(|w| WritesInfo {
            dir: w.path().display().to_string(),
            max_rows: TABLE_ROW_CAP,
            max_bytes: MAX_TABLE_BYTES,
        }),
    }))
}

/// Whether `endpoint` runs SQL, so a server with no SQL or database engine leaves it out.
fn runs_sql(endpoint: &str) -> bool {
    endpoint == "POST /v1/query" || endpoint.starts_with("GET /v1/workspaces/{id}/queries/")
}

/// The endpoints this server answers: [`ENDPOINTS`], less those that run SQL (`POST /v1/query`,
/// a saved query's export) when it has no engine to run SQL on, which would answer each with a
/// 501, less the [`WRITE_ENDPOINTS`] when it has no `--write-dir`, which would answer every
/// write with a 403, and less [`LINEAGE_ENDPOINT`] when it has no `--lineage-from`, which would
/// answer with a 501. A build with the `mcp` feature adds [`MCP_ENDPOINT`].
fn endpoints(engines: &EngineRegistry, writes: bool, lineage: bool) -> Vec<&'static str> {
    #[allow(unused_mut)]
    let mut endpoints: Vec<&'static str> = ENDPOINTS
        .iter()
        .copied()
        .filter(|endpoint| !runs_sql(endpoint) || engines.can_query())
        .filter(|endpoint| writes || !WRITE_ENDPOINTS.contains(endpoint))
        .filter(|endpoint| lineage || *endpoint != LINEAGE_ENDPOINT)
        .collect();
    #[cfg(feature = "mcp")]
    endpoints.push(MCP_ENDPOINT);
    endpoints
}

async fn schema(
    State(st): State<AppState>,
    Query(q): Query<SourceQuery>,
) -> Result<Json<TableSchema>, ApiError> {
    let (_, source) = st.confined(&q.path, &q.read).await?;
    let engine = st.engine(Need::Read(&source))?;
    let ctx = st.ctx();
    Ok(Json(blocking(move || engine.schema(&ctx, &source)).await?))
}

/// `GET /v1/files`: the data files the read engine reads for a table, how many, their bytes and
/// when the table last changed, as far as it can tell without reading a row ([`TableFiles`]).
/// What `lakeleto check` gates its files and freshness on, for a check run through this server.
async fn files(
    State(st): State<AppState>,
    Query(q): Query<SourceQuery>,
) -> Result<Json<TableFiles>, ApiError> {
    let (_, source) = st.confined(&q.path, &q.read).await?;
    let engine = st.engine(Need::Read(&source))?;
    let ctx = st.ctx();
    Ok(Json(blocking(move || engine.files(&ctx, &source)).await?))
}

/// `GET /v1/info`: what `lakeleto info -o json` prints, in the same [`SourceInfo`] shape, with an
/// object in a store sized by a `HEAD`.
async fn info(
    State(st): State<AppState>,
    Query(q): Query<SourceQuery>,
) -> Result<Json<SourceInfo>, ApiError> {
    let (_, source) = st.confined(&q.path, &q.read).await?;
    // Local files answer from the filesystem; a remote object answers from a `HEAD`. Both are
    // cheap and neither reads data — an unknown size here used to mean "this URI is remote".
    let size_bytes = if source.is_remote() {
        #[cfg(feature = "object-store")]
        {
            let uri = source.path.to_string_lossy().to_string();
            // As whoever the context says, else as the process — the same ambient posture, and the
            // same reason, as `AppState::resolve`. A `HEAD` is a read; it is performed as somebody.
            let opts = st.ctx().store_options_or_env().into_owned();
            blocking(move || Ok(crate::objstore::object_size_with(&uri, &opts))).await?
        }
        #[cfg(not(feature = "object-store"))]
        {
            None
        }
    } else {
        // A table that is a directory is sized by the files under it, which is a walk.
        let path = source.path.clone();
        blocking(move || Ok(crate::source::size_on_disk(&path))).await?
    };
    let format = source.format.to_string();
    let catalog = source.is_catalog();
    let path = shown_path(&st.root, source.display());
    let engine = st.engine(Need::Read(&source))?;
    let engine_name = engine.name().to_string();
    let ctx = st.ctx();
    let schema = blocking(move || engine.schema(&ctx, &source)).await?;
    Ok(Json(SourceInfo {
        path,
        // A catalog's table is in the format its read reports (`ducklake`, `iceberg`).
        format: Some(if catalog {
            schema.format.clone()
        } else {
            format
        }),
        engine: engine_name,
        size_bytes,
        row_count: schema.row_count,
        columns: schema.columns.len(),
        credentials: schema.credentials,
    }))
}

async fn preview(
    State(st): State<AppState>,
    headers: HeaderMap,
    Query(q): Query<PreviewQuery>,
) -> Result<Response, ApiError> {
    let (_, source) = st.confined(&q.path, &q.read).await?;
    // Bound a caller-supplied limit above by the same ceiling `POST /v1/query` enforces — otherwise
    // `?limit=999999999` materialises the whole table. Only the upper bound is clamped, so
    // `limit=0` (an explicit "no rows" probe) keeps returning zero rows; the absent-value default
    // (a screenful) is already small and left untouched.
    let limit = q.limit.map(|n| n.min(QUERY_CAP)).unwrap_or(50);
    let engine = st.engine(Need::Read(&source))?;
    let ctx = st.ctx();
    let arrow = wants_arrow(&headers);
    let payload = blocking(move || {
        let rb = engine.preview(&ctx, &source, limit)?;
        if arrow {
            // The window here is explicit, so `capped` is always false — but it is still emitted,
            // so an Arrow client reads the same fields off the response as a JSON one.
            let counts = vec![(H_CAPPED, hv_bool(false))];
            Ok(RowPayload::Arrow(crate::render::to_arrow_ipc(&rb)?, counts))
        } else {
            Ok(RowPayload::Json(rows_response(rb)?))
        }
    })
    .await?;
    Ok(payload.into_response())
}

async fn profile(
    State(st): State<AppState>,
    Query(q): Query<ProfileQuery>,
) -> Result<Json<TableProfile>, ApiError> {
    let (_, source) = st.confined(&q.path, &q.read).await?;
    // A caller-supplied `?scan=` is bounded above by the query ceiling so it can't ask the profiler
    // to walk an unbounded number of rows; the operator-configured default (trusted) is left as-is.
    // Only the upper bound is clamped — `scan=0` is the footer-statistics fast path (see
    // `LocalReaderEngine::profile`), so a lower clamp would silently disable it.
    let scan = q.scan.map(|n| n.min(QUERY_CAP)).unwrap_or(st.default_scan);
    let with = crate::engine::ProfileOptions {
        distributions: match q.distributions.as_deref() {
            None | Some("" | "true" | "1") => true,
            Some("false" | "0") => false,
            Some(other) => {
                return Err(ApiError(EngineError::Other(format!(
                    "`distributions` is true or false, not `{other}`"
                ))))
            }
        },
    };
    let engine = st.engine(Need::Read(&source))?;
    let ctx = st.ctx();
    Ok(Json(
        blocking(move || engine.profile_with(&ctx, &source, scan, with)).await?,
    ))
}

async fn query(
    State(st): State<AppState>,
    // The `HeaderMap` extractor MUST come before the body-consuming `Json` one: axum lets only
    // the last argument consume the request body, so the two swapped will not compile.
    headers: HeaderMap,
    Json(body): Json<QueryBody>,
) -> Result<Response, ApiError> {
    // Confine every table a query would register to the server root (when set) — gated before the
    // source resolves *and* before requiring the SQL engine, so an out-of-root path is refused
    // regardless of the build.
    let mut named = Vec::new();
    if let Some(f) = &body.file {
        let (_, source) = st.confined(f, &ReadAs::default()).await?;
        named.push(NamedSource {
            name: "t".to_string(),
            source,
        });
    }
    for t in &body.tables {
        let (_, source) = st.confined(&t.path, &t.read).await?;
        named.push(NamedSource {
            name: t.name.clone(),
            source,
        });
    }
    if named.is_empty() {
        return Err(ApiError(EngineError::Other(
            "no tables — provide `file` or a non-empty `tables` array".to_string(),
        )));
    }

    // A database table goes to the database engine, which runs the SQL against the first table's
    // connection; files go to the SQL engine.
    let engine = st.engine(Need::Query(&named))?;
    let sql = body.sql.clone();
    let cap = body
        .limit
        .unwrap_or(QUERY_DEFAULT_LIMIT)
        .clamp(1, QUERY_CAP);
    let ctx = st.ctx();
    let arrow = wants_arrow(&headers);
    // Only over Arrow IPC, and refused rather than silently buffered. The JSON body is an object
    // with aggregate fields (`num_rows`, `capped`) that are not knowable until the end, so
    // "streaming JSON" would have to be a different document — a wire change disguised as a flag.
    // The IPC stream format, by contrast, *is* a schema message followed by batch messages:
    // streaming it is what it was designed for. Refused before a place is taken.
    if body.stream && !arrow {
        return Err(ApiError(EngineError::Other(format!(
            "`stream: true` needs `Accept: {ARROW_STREAM_MIME}` — the JSON body reports \
             aggregate counts that do not exist until the last row is read"
        ))));
    }
    // A stream's place in delivery is taken first, and at once or not at all: one refused for
    // want of it takes no query's place, and waits for none. One that then waits for a query's
    // place holds its delivery place while it waits: it is a stream on its way, and the 16 bound
    // the streams a server has in hand, waiting or delivered.
    let delivery = if body.stream {
        match st.streams.clone().try_acquire_owned() {
            Ok(delivery) => Some(delivery),
            Err(_) => return Ok(too_many_streams()),
        }
    } else {
        None
    };
    let Some(permit) = admit_query(&st.queries).await else {
        return Ok(too_many_queries());
    };
    if let Some(place) = delivery {
        let delivery = Delivery {
            place,
            stall: st.streaming.stall,
            max_time: st.streaming.max_time,
        };
        return stream_query(engine, ctx, sql, named, cap, permit, delivery).await;
    }
    let payload = blocking(move || {
        let _permit = permit;
        let rb = engine.query_capped(&ctx, &sql, &named, cap)?;
        if arrow {
            // Same conservative rule the JSON body uses: a result that exactly fills the cap
            // reports `capped` even when nothing was actually dropped.
            let counts = vec![(H_CAPPED, hv_bool(rb.num_rows() >= cap))];
            Ok(RowPayload::Arrow(crate::render::to_arrow_ipc(&rb)?, counts))
        } else {
            let mut resp = rows_response(rb)?;
            resp.capped = resp.num_rows >= cap;
            Ok(RowPayload::Json(resp))
        }
    })
    .await?;
    Ok(payload.into_response())
}

/// A [`std::io::Write`] that hands each chunk to axum's response body.
///
/// The Arrow IPC writer is synchronous and the response body is asynchronous, so this is the
/// join between them: the writer runs on a blocking thread and each write waits for room in the
/// body's channel, which applies the backpressure — a slow client simply makes the next write
/// wait, and the query stops producing while it does.
///
/// **A write waits for room [`STREAM_STALL`] at most.** A client that stays connected and reads
/// nothing makes it wait that long, and then fail with `TimedOut`: the stream is cut, as when the
/// client hangs up, and its places come back. Each write hands the body [`STREAM_CHUNK`] at most
/// (the IPC writer's `write_all` writes the rest next) and is timed on its own, so a client that
/// keeps reading steadily, however slowly, is not cut.
///
/// **A closed receiver is cancel-on-disconnect, and it arrives for free.** When the client hangs
/// up, axum drops the body, the channel closes, this returns `BrokenPipe`, the IPC writer fails,
/// and `stream_query` stops pulling — which drops the `RowStream`, the DataFusion stream and the
/// physical plan. The gap document lists cancel-on-disconnect as blocked on the streaming seam,
/// and this is why: nothing could notice a hangup while the whole response was built before the
/// first byte.
struct BodyWriter {
    tx: tokio::sync::mpsc::Sender<axum::body::Bytes>,
    /// The server's runtime, whose timer the wait for room runs on.
    runtime: tokio::runtime::Handle,
    stall: std::time::Duration,
    /// When the stream has had its most time, and how much that was ([`StreamLimits::max_time`]):
    /// a write waits no later than this, and none starts after it.
    deadline: Option<(std::time::Instant, std::time::Duration)>,
}

impl BodyWriter {
    /// The error a stream past its most time ends in.
    fn over_time(most: std::time::Duration) -> std::io::Error {
        std::io::Error::new(
            std::io::ErrorKind::TimedOut,
            format!(
                "this result took longer than {most:?} to deliver, the most a stream may take, \
                 so it was cut"
            ),
        )
    }
}

impl std::io::Write for BodyWriter {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        // The wait for room: the stall time, or what is left of the most time if that is no more,
        // and then a wait that runs out is the most time's, not a stall.
        let (wait, by_deadline) = match self.deadline {
            Some((at, most)) => {
                let left = at.saturating_duration_since(std::time::Instant::now());
                if left.is_zero() {
                    return Err(BodyWriter::over_time(most));
                }
                (left.min(self.stall), left <= self.stall)
            }
            None => (self.stall, false),
        };
        let n = buf.len().min(STREAM_CHUNK);
        let chunk = axum::body::Bytes::copy_from_slice(&buf[..n]);
        match self
            .runtime
            .block_on(tokio::time::timeout(wait, self.tx.send(chunk)))
        {
            Ok(Ok(())) => Ok(n),
            Ok(Err(_)) => Err(std::io::Error::new(
                std::io::ErrorKind::BrokenPipe,
                "the client stopped reading this result",
            )),
            Err(_) => match self.deadline {
                Some((_, most)) if by_deadline => Err(BodyWriter::over_time(most)),
                _ => Err(std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    format!(
                        "the client read none of this result for {:?}, so it was cut",
                        self.stall
                    ),
                )),
            },
        }
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// A streamed answer's place among [`STREAMS_AT_ONCE`], how long it waits for its client
/// ([`STREAM_STALL`]), and how long it may take in all ([`StreamLimits::max_time`]).
struct Delivery {
    place: tokio::sync::OwnedSemaphorePermit,
    stall: std::time::Duration,
    max_time: Option<std::time::Duration>,
}

/// How a streamed answer's writer ended, for its body to tell an answer sent whole from one that
/// stopped early.
#[derive(Default)]
struct Ending {
    /// Its last batch and its end-of-stream marker were sent.
    whole: std::sync::atomic::AtomicBool,
    /// Why it stopped early, when it did.
    why: std::sync::Mutex<Option<String>>,
}

impl Ending {
    fn stopped(&self, why: impl std::fmt::Display) {
        *self.why.lock().unwrap_or_else(|e| e.into_inner()) = Some(why.to_string());
    }

    /// What the body ends in once the writer is gone: nothing more for an answer sent whole, and
    /// otherwise an error.
    fn end(&self) -> Option<std::io::Error> {
        if self.whole.load(std::sync::atomic::Ordering::SeqCst) {
            return None;
        }
        let why = self
            .why
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
            .unwrap_or_else(|| "the result stopped before its last batch".to_string());
        Some(std::io::Error::other(why))
    }
}

/// `POST /v1/query` with `stream: true` — an Arrow IPC body written as the engine produces it.
///
/// The plan is opened **before** the response is built, on a blocking thread, so a syntax error or
/// a missing column is still a 4xx with a message. Only once that succeeds does a body exist, and
/// from then on a failure can only end the stream early: the status line is already sent. The body
/// then ends in an error, so the response is cut off rather than finished, and an Arrow reader also
/// sees a stream with no end-of-stream marker and reports it as truncated. That is the honest
/// signal available at that point — and the reason planning happens first is to make it the rare
/// one.
///
/// Not gated on `sql`: the engine behind this is whichever one the handler picked, and a backend
/// that cannot produce incrementally takes the trait's buffered default — the response still
/// streams out of the buffer, which is a smaller win but not a different contract.
async fn stream_query(
    engine: Arc<dyn Engine>,
    ctx: RequestContext,
    sql: String,
    named: Vec<NamedSource>,
    cap: usize,
    // A query's place, held while the plan opens: its first batch is computed then, which is
    // where a sort or an aggregate does its work.
    permit: tokio::sync::OwnedSemaphorePermit,
    // A place among [`STREAMS_AT_ONCE`], held until the last batch is written, the client is
    // gone, or it reads nothing for the stall time.
    delivery: Delivery,
) -> Result<Response, ApiError> {
    // The opening holds the query's place, and frees it when it ends, on the blocking pool: a
    // client that hangs up while it runs drops this future, not that work. An engine that
    // answers whole has the answer in memory until it is delivered, so its stream keeps the place
    // until then, as any query that holds its answer does.
    let incremental = engine.streams_incrementally();
    let opened = blocking(move || {
        let stream = engine.query_stream(&ctx, &sql, &named, Some(cap))?;
        let held = if incremental {
            drop(permit);
            None
        } else {
            Some(permit)
        };
        Ok((stream.schema().clone(), stream, delivery, held))
    })
    .await?;
    let (schema, stream, delivery, held) = opened;

    // Two chunks in flight: enough that the writer is not woken per batch, small enough that a
    // client that stops reading stops the query rather than buying it a buffer to fill.
    let (tx, mut rx) = tokio::sync::mpsc::channel::<axum::body::Bytes>(2);
    let ending = Arc::new(Ending::default());
    let ended = ending.clone();
    let runtime = tokio::runtime::Handle::current();
    tokio::task::spawn_blocking(move || {
        let Delivery {
            place: _place,
            stall,
            max_time,
        } = delivery;
        let _held = held;
        // The most time runs from here, the stream's first write: the time it takes to plan and
        // open is the query's, and the four query places bound that.
        let deadline = max_time.map(|most| (std::time::Instant::now() + most, most));
        // Nothing here waits on the client but a write, and a write waits the stall time at most:
        // a stream that stops for any reason says why in `ended` and returns, which closes the
        // channel and gives its places back.
        let body = BodyWriter {
            tx,
            runtime,
            stall,
            deadline,
        };
        let mut writer = match arrow_ipc::writer::StreamWriter::try_new(body, schema.as_ref()) {
            Ok(w) => w,
            Err(e) => return ended.stopped(e),
        };
        for batch in stream {
            // A stream past its most time stops between batches, too: an engine slow to produce
            // them holds the place as long as a client slow to read them.
            if let Some((at, most)) = deadline {
                if std::time::Instant::now() >= at {
                    return ended.stopped(BodyWriter::over_time(most));
                }
            }
            let outcome = batch
                .map_err(|e| e.to_string())
                .and_then(|b| writer.write(&b).map_err(|e| e.to_string()));
            if let Err(e) = outcome {
                return ended.stopped(e);
            }
        }
        // The end-of-stream marker. Its absence is exactly how a reader tells a complete result
        // from an abandoned one, so it must not be skipped on the happy path.
        match writer.finish() {
            Ok(()) => ended.whole.store(true, std::sync::atomic::Ordering::SeqCst),
            Err(e) => ended.stopped(e),
        }
    });

    // What was sent, then, once the writer is gone, an error unless it sent the answer whole: a
    // response that stopped early is cut off, never finished, so it cannot pass for the whole one.
    let mut ending = Some(ending);
    let body =
        axum::body::Body::from_stream(futures::stream::poll_fn(move |cx| match rx.poll_recv(cx) {
            std::task::Poll::Ready(Some(chunk)) => std::task::Poll::Ready(Some(Ok(chunk))),
            std::task::Poll::Ready(None) => {
                std::task::Poll::Ready(ending.take().and_then(|e| e.end()).map(Err))
            }
            std::task::Poll::Pending => std::task::Poll::Pending,
        }));
    Response::builder()
        .header(header::CONTENT_TYPE, ARROW_STREAM_MIME)
        .header(H_ROW_CAP, hv_usize(cap))
        .body(body)
        .map_err(|e| ApiError(EngineError::Other(e.to_string())))
}

/// `GET /v1/rows` — the grid's windowed scan: filter → sort → `offset`/`limit`.
async fn rows(
    State(st): State<AppState>,
    headers: HeaderMap,
    RawQuery(q): RawQuery,
) -> Result<Response, ApiError> {
    let params = parse_scan_params(&q.unwrap_or_default())?;
    let (_, source) = st.confined(&params.path, &params.read).await?;
    let spec = params.spec;
    let registry = st.engines.clone();
    let ctx = st.ctx();
    let arrow = wants_arrow(&headers);
    let payload = blocking(move || {
        let engine = registry.resolve(Need::Scan(&source, &spec))?;
        let res = engine.scan(&ctx, &source, &spec)?;
        if arrow {
            // Every count [`RowsWindow`] carries inline — the virtual scrollbar needs all of
            // them, and the IPC body carries rows only.
            let counts = vec![
                (H_OFFSET, HeaderValue::from(res.offset)),
                (H_NUM_ROWS, HeaderValue::from(res.batch.num_rows())),
                (H_MATCHED_ROWS, HeaderValue::from(res.matched_rows)),
                (H_TOTAL_KNOWN, hv_bool(res.total_known)),
                (H_SCANNED_ROWS, HeaderValue::from(res.scanned_rows)),
                (H_BOUNDED, hv_bool(res.bounded)),
            ];
            Ok(RowPayload::Arrow(
                crate::render::to_arrow_ipc(&res.batch)?,
                counts,
            ))
        } else {
            Ok(RowPayload::Json(rows_window(res)?))
        }
    })
    .await?;
    Ok(payload.into_response())
}

/// `GET /v1/stats` — column profile over the current *filtered* view (grid filters applied).
async fn stats(
    State(st): State<AppState>,
    RawQuery(q): RawQuery,
) -> Result<Json<TableProfile>, ApiError> {
    let params = parse_scan_params(&q.unwrap_or_default())?;
    let (_, source) = st.confined(&params.path, &params.read).await?;
    let filters = params.spec.filters;
    let scan = st.default_scan;
    let engine = st.engine(Need::Read(&source))?;
    let ctx = st.ctx();
    Ok(Json(
        blocking(move || engine.stats(&ctx, &source, &filters, scan)).await?,
    ))
}

/// `GET /v1/diff`: what changed between `left` and `right`, as `lakeleto diff -o json` prints it
/// (the same [`crate::diff::DiffReport`], `version: 1`). `left` is the table compared from, the old
/// one or the reference; `right` the one compared with. Either may be `<table>@<snapshot>`.
///
/// - `key` (repeated, or comma-separated): compare the rows too, matched by these columns; needs
///   the SQL engine.
/// - `fast`: statistics from Parquet footers, with no row read; `scan`: from the first N rows of
///   each side (at most the query cap). Without either, statistics are exact when this server
///   runs SQL. They conflict, as on the command line.
/// - `sample`: with `key`, how many rows of each kind to show (default 5, at most
///   [`DIFF_SAMPLE_CAP`]).
/// - `format`, `json_path` and `flatten` apply to both sides, as the command's flags do.
///
/// Nothing is sent as an OpenLineage run: a diff asked for in the web app is looking, not a step
/// in a pipeline. Through a remote engine it is refused, as `lakeleto diff --remote-url` is. At
/// most [`DIFFS_AT_ONCE`] run at once; another is refused with 429.
async fn diff(State(st): State<AppState>, RawQuery(q): RawQuery) -> Result<Response, ApiError> {
    use crate::diff::{DiffOptions, StatsMode};
    let bad = |what: String| ApiError(EngineError::Other(what));
    let mut left = None;
    let mut right = None;
    let mut key: Vec<String> = Vec::new();
    let mut fast = false;
    let mut scan = None;
    let mut sample = None;
    let mut distributions = false;
    let mut threshold = None;
    let mut read = ReadAs::default();
    for (name, value) in decode_pairs(&q.unwrap_or_default())? {
        let number = |value: &str| {
            value
                .parse::<usize>()
                .map_err(|_| bad(format!("`{name}` is a count of rows, not `{value}`")))
        };
        match name.as_str() {
            "left" => left = Some(value),
            "right" => right = Some(value),
            "key" => key.extend(
                value
                    .split(',')
                    .map(str::trim)
                    .filter(|c| !c.is_empty())
                    .map(str::to_string),
            ),
            "fast" => {
                fast = match value.as_str() {
                    "" | "true" | "1" => true,
                    "false" | "0" => false,
                    other => return Err(bad(format!("`fast` is true or false, not `{other}`"))),
                }
            }
            "scan" => match number(&value)? {
                0 => return Err(bad("`scan` takes one row or more".to_string())),
                n => scan = Some(n.min(QUERY_CAP)),
            },
            "sample" => sample = Some(number(&value)?.min(DIFF_SAMPLE_CAP)),
            "distributions" => {
                distributions = match value.as_str() {
                    "" | "true" | "1" => true,
                    "false" | "0" => false,
                    other => {
                        return Err(bad(format!(
                            "`distributions` is true or false, not `{other}`"
                        )))
                    }
                }
            }
            "shift_threshold" => match value.parse::<f64>() {
                Ok(t) if t > 0.0 && t <= 1.0 => threshold = Some(t),
                _ => {
                    return Err(bad(format!(
                        "`shift_threshold` is above 0 and at most 1, not `{value}`"
                    )))
                }
            },
            "format" => read.format = Some(value),
            "json_path" => read.json_path = Some(value),
            "flatten" => read.flatten = Some(value),
            _ => {}
        }
    }
    let (Some(left), Some(right)) = (left, right) else {
        return Err(bad("a diff needs `left` and `right`".to_string()));
    };
    if fast && scan.is_some() {
        return Err(bad(
            "`fast` and `scan` ask for different statistics: give one".to_string(),
        ));
    }
    if fast && distributions {
        return Err(bad(
            "`distributions` reads every value it compares, and `fast` reads none: give one"
                .to_string(),
        ));
    }
    if threshold.is_some() && !distributions {
        return Err(bad(
            "`shift_threshold` is for `distributions`: give both, or neither".to_string(),
        ));
    }
    if sample.is_some() && key.is_empty() {
        return Err(bad(
            "`sample` shows rows compared by `key`: give a key".to_string()
        ));
    }
    let sides = st.clone();
    let ((left, left_at), (right, right_at)) = blocking(move || {
        Ok((
            sides.diff_side(&left, &read).map_err(|e| e.0)?,
            sides.diff_side(&right, &read).map_err(|e| e.0)?,
        ))
    })
    .await?;
    for side in [&left, &right] {
        if st.engine(Need::Read(side))?.name() == "remote" {
            return Err(ApiError(EngineError::UnsupportedOperation {
                engine: "remote".to_string(),
                op: "diff two tables".to_string(),
                hint: "run `lakeleto diff` where the tables are".to_string(),
            }));
        }
    }
    let opts = DiffOptions {
        stats: match (fast, scan) {
            (true, _) => StatsMode::Footer,
            (false, Some(n)) => StatsMode::Sample(n),
            (false, None) => StatsMode::Auto,
        },
        key,
        sample_rows: sample.unwrap_or(crate::diff::SAMPLE_ROWS),
        distributions: distributions.then(|| threshold.unwrap_or(crate::shift::DEFAULT_THRESHOLD)),
    };
    let Some(permit) = admit_diff(&st.diffs) else {
        return Ok(too_many_diffs());
    };
    let engines = st.engines.clone();
    let ctx = st.ctx();
    let report = blocking(move || {
        // Held by the work, not the request: a client that gives up does not free its place.
        let _permit = permit;
        crate::diff::diff_snapshots(
            &ctx,
            &engines,
            (&left, left_at.as_ref()),
            (&right, right_at.as_ref()),
            &opts,
        )
    })
    .await?;
    Ok(Json(report).into_response())
}

/// `GET /v1/drift`: the schema variants across a directory of Parquet files, as `lakeleto drift
/// -o json` prints them (the same [`crate::drift::DriftReport`], `format_version: 1`), read from
/// their footers with no row read.
///
/// - `path`: the directory. It is confined to `--root` as any read is, each of its files included.
/// - `ref`: the file the others are compared with, by its path below the directory; without it,
///   the variant the most files hold. It is matched against the directory's own files, so it
///   opens nothing they do not.
///
/// An object-store prefix is refused, as `lakeleto drift` refuses one, and so is a read through a
/// remote engine. A drift takes one of the [`DIFFS_AT_ONCE`] places a diff takes, before its
/// directory is listed; another is refused with 429.
async fn drift(State(st): State<AppState>, RawQuery(q): RawQuery) -> Result<Response, ApiError> {
    let mut path = None;
    let mut reference = None;
    for (name, value) in decode_pairs(&q.unwrap_or_default())? {
        match name.as_str() {
            "path" => path = Some(value),
            "ref" => reference = Some(value),
            _ => {}
        }
    }
    let Some(path) = path else {
        return Err(ApiError(EngineError::Other(
            "a drift needs `path`, a directory of Parquet files".to_string(),
        )));
    };
    let path = locate_within(&st.root, &path)?;
    if crate::source::is_object_uri(&path) {
        return Err(ApiError(crate::drift::remote_refused(&path)));
    }
    // Taken before the directory is resolved: resolving and confining it list and canonicalize
    // every file, work a place bounds and the async workers never do.
    let Some(permit) = admit_diff(&st.diffs) else {
        return Ok(too_many_diffs());
    };
    let root = st.root.clone();
    let mut report = blocking(move || {
        // Held by the work, not the request: a client that gives up does not free its place.
        let _permit = permit;
        let source = st.resolve(&path, &ReadAs::default()).map_err(|e| e.0)?;
        confine_members(&st.root, &source).map_err(|e| e.0)?;
        if st.engine(Need::Read(&source)).map_err(|e| e.0)?.name() == "remote" {
            return Err(EngineError::UnsupportedOperation {
                engine: "remote".to_string(),
                op: "read a dataset's drift".to_string(),
                hint: "run `lakeleto drift` where the files are".to_string(),
            });
        }
        crate::drift::drift_at_most(&st.ctx(), &source, reference.as_deref(), DRIFT_FILES_CAP)
    })
    .await?;
    // Under `--root`, the dataset is named from the root, as a client names it back.
    report.dataset = shown_path(&root, report.dataset);
    Ok(Json(report).into_response())
}

/// `GET /v1/export` — the current view (same sort/filter) as a downloadable CSV/JSON/Parquet.
///
/// The whole view or refused ([`whole_view`]): past [`EXPORT_CAP`] rows, or sorted or filtered
/// over part of its table, it is a 413, never the rows read, which a dashboard or a spreadsheet
/// would take for the whole of it.
///
/// Through a remote engine, the far server's own export of the view, handed on whole or refused
/// ([`crate::engine::Peer::export`]): no window holds a whole table.
async fn export(State(st): State<AppState>, RawQuery(q): RawQuery) -> Result<Response, ApiError> {
    let mut params = parse_scan_params(&q.unwrap_or_default())?;
    let fmt = params.fmt.clone().unwrap_or_else(|| "csv".to_string());
    // Export the whole current view, not just the visible window: one row past the most an export
    // holds, to tell a view of that many from a larger one. No engine clamps a scan's limit below
    // it; one that did would export a cut view again, which the tests at and past the bound, on
    // the local and the SQL routes, are there to catch.
    params.spec.offset = 0;
    params.spec.limit = EXPORT_CAP + 1;
    let (path, source) = st.confined(&params.path, &params.read).await?;
    // What the lineage run names; nothing else wants it.
    #[cfg(not(feature = "openlineage"))]
    let _ = path;
    // Before the lineage run starts: an export refused for want of a place read nothing.
    let Some(permit) = admit_query(&st.queries).await else {
        return Ok(too_many_queries());
    };
    // A run from here on: an export refused before its source resolved read nothing.
    #[cfg(feature = "openlineage")]
    let lineage = st.lineage.clone().map(|sender| {
        let run = crate::lineage::Run::start(sender.to.clone());
        (sender, run, path.clone())
    });
    let spec = params.spec;
    let registry = st.engines.clone();
    let ctx = st.ctx();

    let exported = blocking(move || {
        let _permit = permit;
        let engine = registry.resolve(Need::Scan(&source, &spec))?;
        // Read through another server: that server's export, as it wrote it and with what it says
        // of its table, read whole or refused. A window holds at most a few thousand rows, so the
        // rows cannot come through one; and the table is that server's, so are its labels. It is
        // asked in the format this export names (`jsonl` as `ndjson`), so the media type said
        // here is the one asked for, never one the other server sends.
        if let Some(peer) = engine.peer() {
            let (mime, ext) = export_kind(&fmt);
            let mut far = peer.export(&ctx, &source, &spec, ext, MAX_EXPORT_BYTES)?;
            let body = std::mem::take(&mut far.body);
            return Ok((body, mime, ext, ExportLabels::of_peer(far)));
        }
        // Before the rows, as a `HEAD` tells them. A promotion landing in between makes a
        // validator that names these rows' version under a later generation, which the next
        // `HEAD` differs from: a client reads once more, and never keeps rows it should not.
        let labels = export_labels(&source);
        let scanned = engine.scan(&ctx, &source, &spec)?;
        whole_view(&scanned)?;
        let out = export_body(&scanned.batch, &fmt)?;
        Ok::<_, EngineError>((out.0, out.1, out.2, labels))
    })
    .await;
    #[cfg(feature = "openlineage")]
    if let Some((sender, run, path)) = lineage {
        sender.offer(QueuedExport {
            run,
            path,
            exported: exported.is_ok(),
        });
    }
    let (body, mime, ext, labels) = exported?;
    Ok(export_response(mime, ext, labels, body.into()))
}

/// `HEAD /v1/export` — what the `GET` with the same query answers with, short of its rows: the
/// same refusals (a bad query, a path out of `--root`, a version not promoted, nothing to
/// resolve, a local table not there, no engine that scans it) and, when it would answer, the
/// same headers, a mart version's [`ETag`](export_etag) among them. It reads no row, takes no
/// query place and starts no lineage run: a dashboard asks one before each refresh to learn
/// whether the data moved, and reads the export only when it did. Answered by axum alone, a
/// `HEAD` ran the whole export and threw the body away.
///
/// What only reading finds, it does not: an export the `GET` would refuse as too large, a
/// filter on a column the table lacks, an object missing from a store. Its `HEAD` answers, and
/// the `GET` refuses.
///
/// Through a remote engine, the far server's `HEAD` answers, with its labels: the table is that
/// server's to look for. One from before protocol `1.7`, whose `HEAD` ran the whole export, is not
/// asked, and one that refuses the method has said nothing; either way the answer has no labels
/// ([`crate::engine::Peer::export_head`]), and a dashboard reads the rows.
async fn export_head(
    State(st): State<AppState>,
    RawQuery(q): RawQuery,
) -> Result<Response, ApiError> {
    let mut params = parse_scan_params(&q.unwrap_or_default())?;
    let fmt = params.fmt.clone().unwrap_or_else(|| "csv".to_string());
    // The `GET`'s spec, though no row is read: it picks the engine the `GET` would, and it is the
    // query a far server's `HEAD` is asked. So a `HEAD` refuses nothing only reading finds, past
    // the row cap included (`whole_view`); the `GET` does.
    params.spec.offset = 0;
    params.spec.limit = EXPORT_CAP + 1;
    let (_, source) = st.confined(&params.path, &params.read).await?;
    let spec = params.spec;
    let registry = st.engines.clone();
    let ctx = st.ctx();
    let (mime, ext) = export_kind(&fmt);
    let labels = blocking(move || {
        // The engine the `GET` would scan with: a source none here scans is refused here too.
        let engine = registry.resolve(Need::Scan(&source, &spec))?;
        // Read through another server: its `HEAD`, which says what its `GET` would, of a table
        // only it reads. One request, no row read and no query place, as here.
        if let Some(peer) = engine.peer() {
            let far = peer.export_head(&ctx, &source, &spec, ext, MAX_EXPORT_BYTES)?;
            return Ok(ExportLabels::of_peer(far));
        }
        // A table on this machine's disk that is not there is a 404, as the `GET`'s read finds;
        // one look, no read. What is not a path here is not looked for: an object in a store, a
        // catalog's table, a database's, or a path left for a peer to resolve. The `GET` alone
        // finds those missing.
        let on_disk = !source.is_remote()
            && !source.is_catalog()
            && !source.is_unresolved()
            && source.format != crate::source::Format::Database;
        if on_disk {
            std::fs::metadata(&source.path)?;
        }
        Ok::<_, EngineError>(export_labels(&source))
    })
    .await?;
    // No body, and a length it does not claim: an empty body of known size would be sent as
    // `content-length: 0`, which says the `GET`'s body is empty. One of unknown size sends none.
    let unsized_body = axum::body::Body::from_stream(futures::stream::empty::<
        Result<bytes::Bytes, std::convert::Infallible>,
    >());
    Ok(export_response(mime, ext, labels, unsized_body))
}

/// Refuses a view `scanned` for an export that it cannot show whole:
///
/// - one sorted or filtered over part of its table ([`ScanResult::bounded`]): in a build without
///   the SQL engine, which reads every file format the build reads, the local reader sorts and
///   filters a working set of the table's first rows, and the view of a larger table is then the
///   view of those rows;
/// - one of more than [`EXPORT_CAP`] rows, read with one more to tell.
fn whole_view(scanned: &ScanResult) -> Result<(), EngineError> {
    if scanned.bounded {
        return Err(EngineError::TooLarge(format!(
            "this view is sorted or filtered over the first {} rows of its table only, the most \
             this server sorts or filters without a SQL engine, so an export of it could be part \
             of the view — export it unsorted and unfiltered, or use a server built with SQL",
            scanned.scanned_rows
        )));
    }
    if scanned.batch.num_rows() > EXPORT_CAP {
        return Err(EngineError::TooLarge(format!(
            "the view has more than {EXPORT_CAP} rows, the most an export holds — filter it, or \
             query what you need"
        )));
    }
    Ok(())
}

/// What an export says about its table beside the rows. Each is information, never a reason to
/// refuse one: what cannot be read is not sent.
struct ExportLabels {
    /// [`crate::protocol::PROVENANCE_HEADER`]: where a table Lakeleto wrote came from.
    provenance: Option<String>,
    /// [`crate::protocol::MART_HEADER`]: which mart version it is, and whether it was withdrawn.
    mart: Option<String>,
    /// `ETag`, for a mart's version only: [`export_etag`].
    etag: Option<String>,
}

impl ExportLabels {
    /// What another server said of its table beside its export ([`crate::engine::Peer`]): the
    /// three labels, and nothing else it sent.
    fn of_peer(far: crate::engine::PeerExport) -> Self {
        ExportLabels {
            provenance: far.provenance,
            mart: far.mart,
            etag: far.etag,
        }
    }
}

/// The [`ExportLabels`] of an export of `source`, after its read was let through (confined, and
/// no unpromoted version), so that no label tells of a file the read would not have reached.
fn export_labels(source: &Source) -> ExportLabels {
    // A table Lakeleto wrote says where it came from, and the export passes that on. Only a
    // single local Parquet file can carry it; anything else, or a footer that will not read,
    // simply sends no header.
    let provenance = (source.format == crate::source::Format::Parquet && source.path.is_file())
        .then(|| {
            crate::table_out::read_provenance(&source.path)
                .ok()
                .flatten()
        })
        .flatten()
        .and_then(|p| p.header_value());
    // A mart's version says which it is, for a dashboard reading `@latest`. The read was let
    // through, and a server reads no unpromoted version, so no promotion record need be read to
    // say where it stands.
    let served = crate::mart::served_version(&source.path);
    let etag = served
        .as_ref()
        .and_then(|(version, state)| export_etag(&source.path, version, *state));
    let mart =
        served.map(|(version, state)| format!("version=\"{version}\", state=\"{}\"", state.name()));
    ExportLabels {
        provenance,
        mart,
        etag,
    }
}

/// The validator of an export of the mart version at `path`: weak, since a later Lakeleto may
/// encode the same rows in other bytes, and made of what the export depends on —
///
/// - the version, its state, and the file's length and modification time, so a version file put
///   back by hand is told apart;
/// - the mart's [generation](crate::mart::Mart::generation), so `<mart>@latest` falling back
///   to a version it named before never repeats a validator it gave then. A dashboard keeps the
///   validator it saw before it read the rows; without this, one that read a version promoted and
///   withdrawn between two of its refreshes would be told nothing had moved, and keep it.
///
/// `None` when any part cannot be read: no validator, so a client reads again.
fn export_etag(path: &Path, version: &str, state: crate::mart::State) -> Option<String> {
    let (promoted, withdrawn) = crate::mart::Mart::at(path.parent()?)?.generation().ok()?;
    let meta = std::fs::metadata(path).ok()?;
    let modified = meta
        .modified()
        .ok()?
        .duration_since(std::time::UNIX_EPOCH)
        .ok()?
        .as_nanos();
    Some(format!(
        "W/\"{version}.{}.r{promoted}.w{withdrawn}.{:x}.{modified:x}\"",
        state.name(),
        meta.len()
    ))
}

/// An export's answer: `body` (empty for a `HEAD`) as `mime`, named `lakeleto-export.<ext>`,
/// with its [`ExportLabels`].
fn export_response(
    mime: &str,
    ext: &str,
    labels: ExportLabels,
    body: axum::body::Body,
) -> Response {
    let headers = [
        (header::CONTENT_TYPE, mime.to_string()),
        (
            header::CONTENT_DISPOSITION,
            format!("attachment; filename=\"lakeleto-export.{ext}\""),
        ),
    ];
    let mut response = (headers, body).into_response();
    let mut put = |name: HeaderName, value: Option<String>| {
        if let Some(value) = value.and_then(|v| HeaderValue::from_str(&v).ok()) {
            response.headers_mut().insert(name, value);
        }
    };
    put(
        HeaderName::from_static(crate::protocol::PROVENANCE_HEADER),
        labels.provenance,
    );
    put(
        HeaderName::from_static(crate::protocol::MART_HEADER),
        labels.mart,
    );
    put(header::ETAG, labels.etag);
    response
}

/// The media type and file extension of an export in `fmt`, as [`export_body`] writes it.
fn export_kind(fmt: &str) -> (&'static str, &'static str) {
    match fmt {
        "parquet" => ("application/vnd.apache.parquet", "parquet"),
        "json" => ("application/json", "json"),
        "ndjson" | "jsonl" => ("application/x-ndjson", "ndjson"),
        "tsv" => ("text/tab-separated-values", "tsv"),
        _ => ("text/csv", "csv"),
    }
}

/// An export's body in `fmt` — `parquet`, `json`, `ndjson` (or `jsonl`), `tsv`, and `csv` for
/// anything else — with its media type and file extension. Bounded in bytes as well as rows: a
/// wide result can pass any sane budget well under [`EXPORT_CAP`] rows, and is refused past
/// [`MAX_EXPORT_BYTES`] rather than sent as a multi-GB body.
fn export_body(
    rb: &RowBatch,
    fmt: &str,
) -> Result<(Vec<u8>, &'static str, &'static str), EngineError> {
    use crate::render::Output;
    let (mime, ext) = export_kind(fmt);
    let bytes = match ext {
        "parquet" => crate::render::to_parquet(rb)?,
        "json" => crate::render::rows(rb, Output::Json)?.into_bytes(),
        // Newline-delimited JSON: the shape every log/ETL pipeline already consumes, and the
        // one JSON form that stays streamable when this handler eventually stops buffering.
        "ndjson" => crate::render::rows(rb, Output::Ndjson)?.into_bytes(),
        "tsv" => crate::render::rows(rb, Output::Tsv)?.into_bytes(),
        _ => crate::render::rows(rb, Output::Csv)?.into_bytes(),
    };
    export_cap_check(bytes.len(), MAX_EXPORT_BYTES)?;
    Ok((bytes, mime, ext))
}

/// The formats an export writes, by the names `fmt=` takes.
const EXPORT_FORMATS: &[&str] = &["csv", "tsv", "json", "ndjson", "jsonl", "parquet"];

/// `GET /v1/workspaces/{id}/queries/{query_id}/export?fmt=` — a saved query's result, run now, as
/// a download in the formats `/v1/export` writes. This is the URL a dashboard reads a saved query
/// at: each request runs the query again, so the dashboard is live, and the query's SQL never
/// appears in a URL or an access log; editing the saved query changes what the URL answers.
///
/// The query runs as its author ran it: over its connection's table as `t`, read with the
/// query's flattening and records path and the connection's format, with the workspace's
/// `{{variables}}` put into its SQL and the connection's path. A key no variable sets is a 400
/// naming it, never a query sent with `{{key}}` in it. The SQL goes through the engine's read-only
/// guard, as `POST /v1/query`'s does, and the source through the same `--root` confinement as
/// every read. The result is whole or refused: past [`EXPORT_CAP`] rows it is a 413, never the
/// first rows, since a dashboard showing part of an answer would not say so; and never from the
/// remote engine, whose peer caps rows without saying.
async fn ws_query_export(
    State(st): State<AppState>,
    UrlPath((id, query_id)): UrlPath<(String, String)>,
    RawQuery(q): RawQuery,
) -> Result<Response, ApiError> {
    let fmt = query_export_fmt(q)?;
    let SavedQueryRun {
        name,
        sql,
        path,
        read,
    } = saved_query_run(&st, &id, &query_id).await?;
    let file_stem = export_stem(&name);

    let (_, source) = st.confined(&path, &read).await?;
    let named = vec![NamedSource {
        name: "t".to_string(),
        source,
    }];
    let engine = st.engine(Need::Query(&named))?;
    if !proves_whole(engine.as_ref()) {
        return Err(ApiError(EngineError::UnsupportedOperation {
            engine: engine.name().to_string(),
            op: "export a saved query's result".to_string(),
            hint: "this engine's peer caps the rows it returns without saying so, so the export \
                   could be the first rows of the answer — read the query on that server instead"
                .to_string(),
        }));
    }
    let Some(permit) = admit_query(&st.queries).await else {
        return Ok(too_many_queries());
    };
    let ctx = st.ctx();
    let (body, mime, ext) = blocking(move || {
        let _permit = permit;
        let rb = engine.query_capped(&ctx, &sql, &named, EXPORT_CAP + 1)?;
        if rb.num_rows() > EXPORT_CAP {
            return Err(EngineError::TooLarge(format!(
                "the saved query's result has more than {EXPORT_CAP} rows, the most an export \
                 holds — aggregate or filter it in the query"
            )));
        }
        export_body(&rb, &fmt)
    })
    .await?;
    let headers = [
        (header::CONTENT_TYPE, mime.to_string()),
        (
            header::CONTENT_DISPOSITION,
            format!("attachment; filename=\"{file_stem}.{ext}\""),
        ),
        // Run anew on each request: a cache in between would serve an earlier answer.
        (header::CACHE_CONTROL, "no-store".to_string()),
    ];
    Ok((headers, body).into_response())
}

/// `HEAD` of a saved query's export: its headers, without running it. A dashboard asks this
/// before each refresh to learn whether the data moved; the answer carries no `ETag` or
/// `Last-Modified`, which says it cannot tell, so the dashboard reads the export — once — rather
/// than have this run the query only to send no body. Everything short of running it is checked
/// as a `GET` checks it — the saved query, its connection, its variables, its SQL — so a `HEAD`
/// does not answer 200 for an export the `GET` would refuse with a 400.
async fn ws_query_export_head(
    State(st): State<AppState>,
    UrlPath((id, query_id)): UrlPath<(String, String)>,
    RawQuery(q): RawQuery,
) -> Result<Response, ApiError> {
    let fmt = query_export_fmt(q)?;
    saved_query_run(&st, &id, &query_id).await?;
    let (mime, _) = export_kind(&fmt);
    let headers = [
        (header::CONTENT_TYPE, mime.to_string()),
        (header::CACHE_CONTROL, "no-store".to_string()),
    ];
    Ok(headers.into_response())
}

/// The `fmt` a saved query's export was asked for (`csv` when none was), refusing any other
/// parameter: the saved query decides what is read and how.
fn query_export_fmt(q: Option<String>) -> Result<String, ApiError> {
    let bad = |why: String| ApiError(EngineError::Other(why));
    let mut fmt = "csv".to_string();
    for (key, value) in decode_pairs(&q.unwrap_or_default())? {
        match key.as_str() {
            "fmt" if EXPORT_FORMATS.contains(&value.as_str()) => fmt = value,
            "fmt" => {
                return Err(bad(format!(
                    "`fmt={value}` is not a format an export writes — one of {}",
                    EXPORT_FORMATS.join(", ")
                )))
            }
            // The loopback form of the credential, which the auth layer has already read.
            "token" => {}
            other => {
                return Err(bad(format!(
                    "`{other}` is not a parameter of a saved query's export, which takes only \
                     `fmt`: the saved query decides what is read and how"
                )))
            }
        }
    }
    Ok(fmt)
}

/// Workspace `id` and its saved query `query_id`; a 404 naming whichever is missing.
async fn saved_query(
    st: &AppState,
    id: &str,
    query_id: &str,
) -> Result<(crate::workspace::Workspace, crate::workspace::SavedQuery), ApiError> {
    let store = st.store.clone();
    let ws_id = id.to_string();
    let ws = blocking(move || store.get(&ws_id)).await?;
    let query = ws
        .saved_queries
        .iter()
        .find(|s| s.id == query_id)
        .cloned()
        .ok_or_else(|| {
            ApiError(EngineError::Io(std::io::Error::new(
                std::io::ErrorKind::NotFound,
                format!("no saved query `{query_id}` in workspace `{id}`"),
            )))
        })?;
    Ok((ws, query))
}

/// What a saved query's export runs: the query's name, its SQL and its connection's path with
/// the workspace's variables put in, and how the table is read.
struct SavedQueryRun {
    name: String,
    sql: String,
    path: String,
    read: ReadAs,
}

/// Saved query `query_id` of workspace `id`, made ready to run as its author ran it: a 404 for a
/// workspace or query that is not there; a 400 for a query with no connection, a connection the
/// workspace no longer has, a `{{variable}}` none sets, or no SQL. Runs nothing.
async fn saved_query_run(
    st: &AppState,
    id: &str,
    query_id: &str,
) -> Result<SavedQueryRun, ApiError> {
    let bad = |why: String| ApiError(EngineError::Other(why));
    let (ws, query) = saved_query(st, id, query_id).await?;
    let connection = match &query.connection_id {
        None => {
            return Err(bad(format!(
                "the saved query `{}` names no connection, so nothing says which table it reads \
                 — save its source as a connection, open the source from it, and save the query \
                 again from that tab",
                query.name
            )))
        }
        Some(cid) => ws
            .connections
            .iter()
            .find(|c| &c.id == cid)
            .ok_or_else(|| {
                bad(format!(
                "the saved query `{}` reads connection `{cid}`, which workspace `{id}` no longer \
                 has",
                query.name
            ))
            })?,
    };
    let unset = |keys: Vec<String>| {
        bad(format!(
            "the saved query `{}` uses {}, which no variable of workspace `{id}` sets",
            query.name,
            keys.iter()
                .map(|k| format!("`{{{{{k}}}}}`"))
                .collect::<Vec<_>>()
                .join(", ")
        ))
    };
    let vars = &ws.variables;
    let sql = crate::workspace::resolve_vars(&query.sql, vars).map_err(unset)?;
    let path = crate::workspace::resolve_vars(&connection.path, vars).map_err(unset)?;
    if sql.trim().is_empty() {
        return Err(bad(format!("the saved query `{}` has no SQL", query.name)));
    }
    Ok(SavedQueryRun {
        name: query.name.clone(),
        sql,
        path,
        read: ReadAs {
            format: connection.format.clone(),
            json_path: query.json_path.clone(),
            flatten: query.flatten.clone(),
        },
    })
}

/// A download's file name for a saved query: its name with every run of characters other than
/// letters, digits, `-` and `_` made one `-`, or `lakeleto-query` when nothing is left.
fn export_stem(name: &str) -> String {
    let mut stem = String::new();
    for c in name.chars() {
        if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
            stem.push(c);
        } else if !stem.ends_with('-') {
            stem.push('-');
        }
    }
    let stem = stem.trim_matches('-');
    if stem.is_empty() {
        "lakeleto-query".to_string()
    } else {
        stem.chars().take(80).collect()
    }
}

/// Send an export as an OpenLineage run, on [`ExportLineage`]'s thread, off the response path:
/// naming a catalog table and posting the events can each wait on the network, and the download
/// waits for neither. Its input is the table it read. It names no output: the file is wherever
/// the browser saved it, which the server never learns. A failure to name or send is a warning on
/// stderr, and the export stands.
#[cfg(feature = "openlineage")]
fn send_export_lineage(queued: QueuedExport) {
    use crate::lineage::{self, Input, Outcome};
    let QueuedExport {
        run,
        path,
        exported,
    } = queued;
    // The browser's file has no name the server learns, so the job is named for what it read.
    {
        let dataset = match lineage::dataset(&RequestContext::detached(), &path, false) {
            Ok(dataset) => dataset,
            Err(why) => return lineage::warn(&format!("no OpenLineage event is sent: {why}")),
        };
        let outcome = match exported {
            true => Outcome::Complete,
            false => Outcome::Fail,
        };
        let inputs = [Input {
            dataset,
            facets: None,
        }];
        let job = lineage::Job {
            command: "export",
            named_for: None,
        };
        let events = run.events(&job, &inputs, &[], outcome);
        if let Err(why) = run.send(&events) {
            let to = run.destination().shown();
            lineage::warn(&format!("OpenLineage events not sent to {to}: {why}"));
        }
    }
}

/// `GET /v1/lineage?path=`: which jobs wrote the table `path` and which read it, as the lineage
/// server `--lineage-from` names knows them, by the name the OpenLineage events Lakeleto sends give
/// the table: `Neighbours`, as `lakeleto lineage -o json` prints them.
///
/// `path` is confined to `--root` as any table's is, and named as `/v1/export`'s run names it. No
/// row of it is read, and it need not be there: a table since removed can still have a record. A
/// server with no lineage server answers 501; one whose lineage server cannot be asked, or refuses,
/// answers 502 saying which and why. A dataset the lineage server has no record of is no error:
/// `known` is false.
async fn lineage(State(st): State<AppState>, RawQuery(q): RawQuery) -> Result<Response, ApiError> {
    let mut path = None;
    for (name, value) in decode_pairs(&q.unwrap_or_default())? {
        if name == "path" {
            path = Some(value);
        }
    }
    let Some(path) = path else {
        return Err(ApiError(EngineError::Other(
            "a lineage needs `path`, the table to ask about".to_string(),
        )));
    };
    let Some(from) = st.lineage_from.clone() else {
        return Err(ApiError(no_lineage_server()));
    };
    let path = locate_within(&st.root, &path)?;
    lineage_of(st, from, path).await
}

/// What a server with no `--lineage-from` says to `GET /v1/lineage`.
fn no_lineage_server() -> EngineError {
    EngineError::UnsupportedOperation {
        engine: "serve".to_string(),
        op: "ask a lineage server about a table".to_string(),
        hint: if cfg!(feature = "openlineage") {
            "start the server with --lineage-from marquez:<url> or dagron:<url>".to_string()
        } else {
            "this build has no `openlineage` feature".to_string()
        },
    }
}

#[cfg(feature = "openlineage")]
async fn lineage_of(
    st: AppState,
    from: Arc<LineageFrom>,
    path: String,
) -> Result<Response, ApiError> {
    let Ok(permit) = st.lineages.clone().try_acquire_owned() else {
        return Ok(too_many_lineages());
    };
    let ctx = st.ctx();
    let asked = blocking(move || {
        // Held until the lookup ends, whether or not the client is still waiting for it.
        let _permit = permit;
        // `why` names the table without a database URI's password; `path` would not.
        let dataset = crate::lineage::dataset(&ctx, &path, false)
            .map_err(|why| EngineError::Other(format!("no lineage name: {why}")))?;
        Ok(crate::lineage::read::lookup(&from, &dataset)
            .map_err(|why| format!("lineage from {}: {why}", from.shown())))
    })
    .await?;
    Ok(match asked {
        Ok(neighbours) => Json(neighbours).into_response(),
        // The lineage server's failure, not this one's: said as it is, not as an engine's.
        Err(why) => (
            StatusCode::BAD_GATEWAY,
            Json(serde_json::json!({ "error": why })),
        )
            .into_response(),
    })
}

#[cfg(not(feature = "openlineage"))]
async fn lineage_of(_: AppState, from: Arc<LineageFrom>, _: String) -> Result<Response, ApiError> {
    match *from {}
}

/// The lineage server a server asks, as it says so on start.
#[cfg(feature = "openlineage")]
fn lineage_from_shown(from: &LineageFrom) -> String {
    from.shown()
}

#[cfg(not(feature = "openlineage"))]
fn lineage_from_shown(from: &LineageFrom) -> String {
    match *from {}
}

/// The endpoint a server's exports are sent to, as it says so on start.
#[cfg(feature = "openlineage")]
fn lineage_url(to: &Lineage) -> String {
    to.shown().to_string()
}

#[cfg(not(feature = "openlineage"))]
fn lineage_url(to: &Lineage) -> String {
    match *to {}
}

/// `GET /v1/list?dir=` — the file browser: subdirs + readable data files.
async fn list(
    State(st): State<AppState>,
    RawQuery(q): RawQuery,
) -> Result<Json<DirListing>, ApiError> {
    let pairs = decode_pairs(&q.unwrap_or_default())?;
    let dir = pairs
        .iter()
        .find(|(k, _)| k == "dir")
        .map(|(_, v)| v.clone())
        .unwrap_or_else(|| default_dir(&st.root));
    // A database URI lists its tables instead of a directory — each table becomes a "file" entry
    // deep-linked with `?table=<name>`. Refused under `--root` (local-filesystem only), like an
    // object-store prefix.
    #[cfg(any(feature = "sqlite", feature = "postgres", feature = "mysql"))]
    if crate::source::is_database_uri(&dir) {
        if st.root.is_some() {
            return Err(ApiError(crate::confine::out_of_root()));
        }
        let ctx = st.ctx();
        let listing =
            tokio::task::spawn_blocking(move || crate::engine::database::table_listing(&ctx, &dir))
                .await
                .map_err(|e| ApiError(EngineError::Other(format!("worker task failed: {e}"))))?
                .map_err(ApiError)?;
        return Ok(Json(listing));
    }
    // Confine browsing to the root when set (also refuses object-store prefixes and catalogs —
    // `--root` is local-filesystem only). Uses the same pre-access gate as the read handlers.
    let dir = locate_within(&st.root, &dir)?;
    // A catalog reference lists the configured catalogs, a catalog's namespaces, or a namespace's
    // namespaces and tables: directories and files, so the browser walks it as it walks a disk.
    #[cfg(feature = "catalog")]
    if crate::catalog::is_catalog_uri(&dir) {
        let (catalogs, ctx) = (st.catalogs.clone(), st.ctx());
        let listing = blocking(move || {
            let reference = crate::catalog::CatalogRef::parse(&dir)?;
            Ok(catalogs.list(&ctx, &reference)?.listing)
        })
        .await?;
        return Ok(Json(listing));
    }
    let (catalog, ctx) = (st.catalog(), st.ctx());
    let listing = tokio::task::spawn_blocking(move || catalog.list(&ctx, Path::new(&dir)))
        .await
        .map_err(|e| ApiError(EngineError::Other(format!("worker task failed: {e}"))))?
        .map_err(ApiError)?;
    // Under `--root`, named from the root, as a client names a path back.
    let root = st.root.as_deref().map(PathBuf::as_path);
    Ok(Json(crate::confine::named_listing(listing, root)))
}

/// A path this server read, named from `--root` ([`crate::confine::named`]) when there is one, as
/// a client names it back; as read when there is none.
fn shown_path(root: &Option<Arc<PathBuf>>, path: String) -> String {
    match root.as_deref() {
        Some(root) => crate::confine::named(root, Path::new(&path))
            .map_or(path, |name| crate::confine::wire_name(&name)),
        None => path,
    }
}

/// How many of a mart's versions `GET /v1/mart` lists unless asked for more: the newest hundred.
const MART_VERSIONS_DEFAULT: usize = 100;

#[derive(Deserialize)]
struct MartQuery {
    path: String,
    #[serde(default)]
    limit: Option<usize>,
}

/// `GET /v1/mart?path=<a mart's directory>&limit=` — the mart's versions, newest first, each with
/// where it stands and the record that promoted it, and what `@latest` resolves to; the newest
/// `limit` (100 unless given, [`crate::mart::LISTED_AT_MOST`] at most), with how many there are in
/// all. Under `--root` the mart is confined as any path is, symlinks resolved, and it and its
/// versions are named relative to the root however they were asked for, as a client names them
/// back: a dagpane file written from this names the mart wherever the root is. It reads the mart's
/// records and markers and its versions' sizes, never a row, so it takes no query's place.
async fn mart(
    State(st): State<AppState>,
    Query(q): Query<MartQuery>,
) -> Result<Json<crate::mart::Listing>, ApiError> {
    let dir = PathBuf::from(locate_within(&st.root, &q.path)?);
    let limit = q.limit.unwrap_or(MART_VERSIONS_DEFAULT);
    let root = st.root.clone();
    let listing = blocking(move || match crate::mart::Mart::at(&dir) {
        Some(mart) => {
            crate::confine::mart(root.as_deref().map(PathBuf::as_path), &dir)?;
            Ok(named_from_root(mart.listing(limit)?, &dir, root.as_deref()))
        }
        None if !dir.exists() => Err(EngineError::Io(std::io::Error::new(
            std::io::ErrorKind::NotFound,
            format!("{} does not exist", dir.display()),
        ))),
        None => Err(EngineError::Other(format!(
            "{} is not a mart: it has no `{}` marker, which `lakeleto create-table <mart> \
             --version` writes",
            dir.display(),
            crate::mart::MARKER
        ))),
    })
    .await?;
    Ok(Json(listing))
}

/// `listing`, of the mart at `dir`, with the mart and its versions named relative to `root`: the
/// mart's own directory as the root sees it, symlinks resolved, and `.` for a mart that is the
/// root. As listed when there is no root, or when the mart can't be named under it, which
/// [`locate_within`] has already refused.
fn named_from_root(
    mut listing: crate::mart::Listing,
    dir: &Path,
    root: Option<&PathBuf>,
) -> crate::mart::Listing {
    let Some(root) = root else { return listing };
    let Some(name) = std::fs::canonicalize(dir)
        .ok()
        .and_then(|dir| dir.strip_prefix(root).ok().map(Path::to_path_buf))
    else {
        return listing;
    };
    let name = if name.as_os_str().is_empty() {
        PathBuf::from(".")
    } else {
        name
    };
    for version in &mut listing.versions {
        // Each version's file is in the mart's directory, as the listing named that.
        if let Ok(file) = Path::new(&version.path).strip_prefix(dir) {
            version.path = name.join(file).display().to_string();
        }
    }
    listing.mart = name.display().to_string();
    listing
}

// ---- workspaces (Postman-style data plane) --------------------------------------------

/// Most rows a `POST /v1/workspaces/:id/runs` will execute + cache for a single run.
const WORKSPACE_RUN_CAP: usize = 100_000;

/// Largest raw-Parquet result upload accepted by `PUT /v1/workspaces/:id/runs/:run_id/result`
/// (the sync path). Results are run-capped at [`WORKSPACE_RUN_CAP`] rows, so this is generous.
const MAX_RESULT_UPLOAD_BYTES: usize = 128 * 1024 * 1024;

#[derive(Deserialize)]
struct CreateWorkspace {
    name: String,
}

#[derive(Deserialize)]
struct RunRequest {
    /// SQL to run (source registered as table `t`); a raw scan of the source when absent/empty.
    #[serde(default)]
    sql: Option<String>,
    /// The source to read/query (path or object-store URI).
    path: String,
    #[serde(flatten)]
    read: ReadAs,
    /// Max rows to execute + cache (bounded by `WORKSPACE_RUN_CAP`).
    #[serde(default)]
    limit: Option<usize>,
    /// Rows to return inline in the response (the full result stays in the cache).
    #[serde(default)]
    preview: Option<usize>,
    /// Write the full result to the workspace store so the run can be re-opened later.
    ///
    /// **Opt-in, and deliberately so.** A query result is dataset content, and the store behind
    /// this handler is a trait: with a `RemoteStore` configured, caching a run uploads those rows
    /// off the machine. A tool whose promise is that the data never leaves cannot do that as an
    /// unasked-for default — so the caller states it, and the record's `cached` flag then reports
    /// what actually happened rather than what was intended.
    #[serde(default)]
    cache: Option<bool>,
}

#[derive(Serialize)]
struct RunResponse {
    run: RunRecord,
    columns: Vec<ColumnSchema>,
    num_rows: usize,
    rows: Vec<serde_json::Value>,
}

async fn ws_list(State(st): State<AppState>) -> Result<Json<serde_json::Value>, ApiError> {
    let store = st.store.clone();
    let metas = blocking(move || store.list()).await?;
    Ok(Json(serde_json::json!({ "workspaces": metas })))
}

async fn ws_create(
    State(st): State<AppState>,
    Json(body): Json<CreateWorkspace>,
) -> Result<Json<Workspace>, ApiError> {
    let name = body.name;
    let store = st.store.clone();
    Ok(Json(blocking(move || store.create(&name)).await?))
}

/// A workspace document with the `ETag` that names its version.
fn versioned<T: serde::Serialize>(status: StatusCode, ws: &Workspace, body: &T) -> Response {
    let mut resp = (status, Json(body)).into_response();
    if let Ok(tag) = HeaderValue::from_str(&crate::workspace::etag(ws)) {
        resp.headers_mut().insert(header::ETAG, tag);
    }
    resp
}

async fn ws_get(
    State(st): State<AppState>,
    UrlPath(id): UrlPath<String>,
) -> Result<Response, ApiError> {
    let store = st.store.clone();
    let ws = blocking(move || store.get(&id)).await?;
    Ok(versioned(StatusCode::OK, &ws, &ws))
}

/// The request's `If-Match`, as the versions it names ([`crate::workspace::if_match_versions`]).
/// Several header lines are one list. A value that is not text is as unreadable as any other.
fn if_match(headers: &HeaderMap) -> Result<Option<Vec<u64>>, EngineError> {
    let mut lines = Vec::new();
    for value in headers.get_all(header::IF_MATCH) {
        lines.push(value.to_str().map_err(|_| {
            EngineError::Other("If-Match is not text, so it names no workspace version".into())
        })?);
    }
    let joined = lines.join(", ");
    crate::workspace::if_match_versions((!lines.is_empty()).then_some(joined.as_str()))
}

/// `PUT /v1/workspaces/{id}`. With `If-Match` it is a compare-and-set: a save that names a
/// version the workspace is no longer at is a `409` carrying the current document, and writes
/// nothing. Without one it is taken, as it was before protocol `1.15`.
async fn ws_save(
    State(st): State<AppState>,
    UrlPath(id): UrlPath<String>,
    headers: HeaderMap,
    Json(ws): Json<Workspace>,
) -> Result<Response, ApiError> {
    let versions = if_match(&headers)?;
    let store = st.store.clone();
    let outcome =
        blocking(move || crate::workspace::save_or_current(&*store, &id, &ws, versions.as_deref()))
            .await?;
    Ok(match outcome {
        Ok(saved) => versioned(StatusCode::OK, &saved, &saved),
        Err(refused) => versioned(StatusCode::CONFLICT, &refused.current, &refused),
    })
}

async fn ws_delete(
    State(st): State<AppState>,
    UrlPath(id): UrlPath<String>,
) -> Result<Json<serde_json::Value>, ApiError> {
    let store = st.store.clone();
    blocking(move || store.delete(&id)).await?;
    Ok(Json(serde_json::json!({ "deleted": true })))
}

async fn ws_history(
    State(st): State<AppState>,
    UrlPath(id): UrlPath<String>,
) -> Result<Json<serde_json::Value>, ApiError> {
    let store = st.store.clone();
    let history = blocking(move || store.history(&id)).await?;
    Ok(Json(serde_json::json!({ "history": history })))
}

/// `GET /v1/workspaces/{id}/tabs`: the caller's open tabs for the workspace, with the `ETag`
/// a save of them names. This server tells no caller from another, so it keeps one set per
/// workspace.
async fn ws_tabs(
    State(st): State<AppState>,
    UrlPath(id): UrlPath<String>,
) -> Result<Response, ApiError> {
    let store = st.store.clone();
    let set = blocking(move || store.tabs(&id, crate::workspace::ONE_CALLER)).await?;
    Ok(tabs_response(StatusCode::OK, &set, &set))
}

fn tabs_response<T: serde::Serialize>(
    status: StatusCode,
    set: &crate::workspace::TabSet,
    body: &T,
) -> Response {
    let mut resp = (status, Json(body)).into_response();
    if let Ok(tag) = HeaderValue::from_str(&set.etag()) {
        resp.headers_mut().insert(header::ETAG, tag);
    }
    resp
}

/// The body of `PUT /v1/workspaces/{id}/tabs`.
#[derive(Deserialize)]
struct TabsBody {
    tabs: Vec<crate::workspace::Tab>,
}

/// `PUT /v1/workspaces/{id}/tabs`: replace the caller's open tabs. With `If-Match` it is the
/// compare-and-set a save of the workspace is: a stale one is a `409` with the tabs as they
/// are. The workspace document and its version are not touched.
async fn ws_save_tabs(
    State(st): State<AppState>,
    UrlPath(id): UrlPath<String>,
    headers: HeaderMap,
    Json(body): Json<TabsBody>,
) -> Result<Response, ApiError> {
    let versions = if_match(&headers)?;
    let store = st.store.clone();
    let outcome = blocking(move || {
        crate::workspace::save_tabs_or_current(
            &*store,
            &id,
            crate::workspace::ONE_CALLER,
            &body.tabs,
            versions.as_deref(),
        )
    })
    .await?;
    Ok(match outcome {
        Ok(saved) => tabs_response(StatusCode::OK, &saved, &saved),
        Err(refused) => tabs_response(StatusCode::CONFLICT, &refused.current, &refused),
    })
}

async fn ws_export(
    State(st): State<AppState>,
    UrlPath(id): UrlPath<String>,
) -> Result<Response, ApiError> {
    let store = st.store.clone();
    let bundle = blocking(move || {
        crate::workspace::export_with_tabs(&*store, &id, crate::workspace::ONE_CALLER)
    })
    .await?;
    let fname = sanitize_filename(&bundle.workspace.name);
    let body = serde_json::to_vec_pretty(&bundle)
        .map_err(|e| ApiError(EngineError::Other(e.to_string())))?;
    let headers = [
        (header::CONTENT_TYPE, "application/json".to_string()),
        (
            header::CONTENT_DISPOSITION,
            format!("attachment; filename=\"{fname}.lakeleto-workspace.json\""),
        ),
    ];
    Ok((headers, body).into_response())
}

async fn ws_import(
    State(st): State<AppState>,
    Json(bundle): Json<WorkspaceBundle>,
) -> Result<Json<Workspace>, ApiError> {
    let store = st.store.clone();
    // The bundle's tabs become the importer's own: see `import_with_tabs`.
    Ok(Json(
        blocking(move || {
            crate::workspace::import_with_tabs(&*store, &bundle, crate::workspace::ONE_CALLER)
        })
        .await?,
    ))
}

/// `POST /v1/workspaces/:id/runs` — run a query/scan, record it in history, cache its result.
async fn ws_run(
    State(st): State<AppState>,
    UrlPath(id): UrlPath<String>,
    Json(req): Json<RunRequest>,
) -> Result<Response, ApiError> {
    // Confine + resolve the source up front (same gate as the read handlers).
    let (_, source) = st.confined(&req.path, &req.read).await?;

    let sql = req.sql.filter(|s| !s.trim().is_empty());
    let cache = req.cache.unwrap_or(false);
    let cap = req.limit.unwrap_or(10_000).clamp(1, WORKSPACE_RUN_CAP);
    let preview_n = req.preview.unwrap_or(200).clamp(1, cap);
    // A database source goes to the database engine, for an SQL run and a plain one alike.
    let engine = match &sql {
        Some(_) => st.engine(Need::Query(&[NamedSource {
            name: "t".to_string(),
            source: source.clone(),
        }]))?,
        None => st.engine(Need::Read(&source))?,
    };
    let whole_known = proves_whole(engine.as_ref());
    let store = st.store.clone();
    let ctx = st.ctx();
    let source_path = source.display();
    let format = Some(source.format.to_string());
    // How the run read its source, recorded so its SQL can be run again against the rows and
    // columns it named.
    let flatten = source.flatten.map(|f| f.as_param());
    let json_path = source.json_path.clone();

    // An unknown workspace is a 404 before a place is taken, as well as before any engine work.
    {
        let (store, id) = (store.clone(), id.clone());
        blocking(move || store.get(&id)).await?;
    }
    let Some(permit) = admit_query(&st.queries).await else {
        return Ok(too_many_queries());
    };
    let resp = blocking(move || {
        let _permit = permit;
        // 404 a bad workspace id BEFORE any engine work — a run against a workspace that
        // doesn't exist must not execute the query (nor could its record be stored).
        store.get(&id)?;
        let started = std::time::Instant::now();
        // One row past the cap is asked for, so a result that fills it says there was more: the
        // difference between "the answer" and "the first `cap` rows of it", which a run saved
        // as a table must not blur.
        let result = match &sql {
            Some(q) => {
                let named = vec![NamedSource {
                    name: "t".to_string(),
                    source,
                }];
                // The cap is pushed into the engine (plan-level LIMIT on the SQL engine), so a
                // `SELECT *` over a huge table never materializes an unbounded result.
                engine.query_capped(&ctx, q, &named, cap + 1)
            }
            None => engine.preview(&ctx, &source, cap + 1),
        };
        let duration_ms = started.elapsed().as_millis() as u64;
        let mut rec = RunRecord {
            id: crate::workspace::new_run_id(),
            at_ms: crate::workspace::now_ms(),
            sql,
            source_path,
            format,
            status: RunStatus::Ok,
            error: None,
            row_count: None,
            duration_ms,
            cached: false,
            flatten,
            json_path,
            truncated: None,
        };
        match result {
            Ok(rb) => {
                let truncated = rb.num_rows() > cap;
                let rb = if truncated {
                    window_rowbatch(&rb, cap)
                } else {
                    rb
                };
                // More rows than the cap proves a cut; fewer proves the whole answer only when
                // the engine itself is not capped by a peer it cannot hear from. Unknown stays
                // unknown, which is what keeps such a run from being saved as a table.
                rec.truncated = (truncated || whole_known).then_some(truncated);
                rec.row_count = Some(rb.num_rows() as u64);
                // `cached` is set from what is about to be written, not from what was asked for,
                // so a history record never claims a result the store was never given.
                rec.cached = cache;
                store.append_run(&id, &rec, if cache { Some(&rb) } else { None })?;
                let RowsResponse {
                    columns,
                    num_rows,
                    rows,
                    ..
                } = rows_response(window_rowbatch(&rb, preview_n))?;
                Ok(RunResponse {
                    run: rec,
                    columns,
                    num_rows,
                    rows,
                })
            }
            Err(e) => {
                // Record the failure in history too, then surface the error to the client.
                rec.status = RunStatus::Error;
                rec.error = Some(e.to_string());
                store.append_run(&id, &rec, None)?;
                Err(e)
            }
        }
    })
    .await?;
    Ok(Json(resp).into_response())
}

/// `POST /v1/workspaces/:id/history` — sync: append a run record produced **elsewhere** (a
/// client that executed locally, or another Lakeleto instance). The record is stored verbatim;
/// its result bytes, if any, follow via `PUT …/runs/:run_id/result`.
async fn ws_history_append(
    State(st): State<AppState>,
    UrlPath(id): UrlPath<String>,
    Json(rec): Json<RunRecord>,
) -> Result<Json<RunRecord>, ApiError> {
    let store = st.store.clone();
    let echo = rec.clone();
    blocking(move || store.append_run(&id, &rec, None)).await?;
    Ok(Json(echo))
}

/// `PUT /v1/workspaces/:id/runs/:run_id/result` — sync upload: raw Parquet bytes of a run's
/// result (parse-validated before storage).
async fn ws_put_result(
    State(st): State<AppState>,
    UrlPath((id, run_id)): UrlPath<(String, String)>,
    body: axum::body::Bytes,
) -> Result<Json<serde_json::Value>, ApiError> {
    let store = st.store.clone();
    blocking(move || store.put_result_bytes(&id, &run_id, &body)).await?;
    Ok(Json(serde_json::json!({ "cached": true })))
}

/// `GET /v1/workspaces/:id/runs/:run_id/result` — sync download: the cached result's raw
/// Parquet bytes (the windowed-JSON view of the same result is the sibling route without
/// `/result`).
async fn ws_result_raw(
    State(st): State<AppState>,
    UrlPath((id, run_id)): UrlPath<(String, String)>,
) -> Result<Response, ApiError> {
    let store = st.store.clone();
    let bytes = blocking(move || store.run_result_bytes(&id, &run_id)).await?;
    Ok((
        [(header::CONTENT_TYPE, "application/vnd.apache.parquet")],
        bytes,
    )
        .into_response())
}

/// `HEAD /v1/workspaces/:id/runs/:run_id/result` — whether the run has a cached result, as
/// `RemoteStore::has_result` asks: answered from the store's `has_result`, so the result is not
/// read for it. `404`, as the download, when there is none. Only the status and `Content-Type`
/// are sent: no `Content-Length`, as the store is not asked the result's size.
async fn ws_result_head(
    State(st): State<AppState>,
    UrlPath((id, run_id)): UrlPath<(String, String)>,
) -> Result<Response, ApiError> {
    let store = st.store.clone();
    let (id2, run2) = (id.clone(), run_id.clone());
    if !blocking(move || store.has_result(&id2, &run2)).await? {
        return Err(ApiError(EngineError::Io(std::io::Error::new(
            std::io::ErrorKind::NotFound,
            format!("no cached result for run {run_id} in workspace {id}"),
        ))));
    }
    Ok([(header::CONTENT_TYPE, "application/vnd.apache.parquet")].into_response())
}

/// `GET /v1/workspaces/:id/runs/:run_id?offset=&limit=` — a window of a cached run result.
async fn ws_run_result(
    State(st): State<AppState>,
    UrlPath((id, run_id)): UrlPath<(String, String)>,
    RawQuery(q): RawQuery,
) -> Result<Json<RowsResponse>, ApiError> {
    let pairs = decode_pairs(&q.unwrap_or_default())?;
    let num = |k: &str, d: usize| {
        pairs
            .iter()
            .find(|(pk, _)| pk == k)
            .and_then(|(_, v)| v.parse().ok())
            .unwrap_or(d)
    };
    let offset = num("offset", 0);
    let limit = num("limit", 200).clamp(1, 10_000);
    let store = st.store.clone();
    let rb = blocking(move || store.run_result(&id, &run_id, offset, limit)).await?;
    Ok(Json(rows_response(rb).map_err(ApiError)?))
}

// ---- new tables (the one way to create one; see crate::table_out) --------------------

/// Most rows a table written by the server may hold. The server holds them in memory before
/// writing — a capped query or a cached run produces them whole — so this is the export cap, for
/// the export cap's reason. `lakeleto create-table` streams to disk and has no cap.
const TABLE_ROW_CAP: usize = EXPORT_CAP;

/// Most bytes a table written by the server may occupy on disk.
const MAX_TABLE_BYTES: usize = MAX_EXPORT_BYTES;

#[derive(Deserialize)]
struct CreateTableBody {
    /// The new table's name: `marts/revenue_by_city` becomes
    /// `<write-dir>/marts/revenue_by_city.parquet`.
    name: String,
    /// SQL whose result becomes the table. Absent or empty: a copy of the one table named.
    #[serde(default)]
    sql: Option<String>,
    /// A table registered as `t`, as on `POST /v1/query`.
    #[serde(default)]
    file: Option<String>,
    #[serde(default)]
    tables: Vec<TableSpec>,
}

#[derive(Deserialize)]
struct SaveRunBody {
    name: String,
}

/// Whether a result short of a cap from `engine` is the whole answer. Not from the remote engine:
/// its peer applies its own row caps and the response does not say when one cut it, so "fewer
/// rows than asked for" proves nothing there.
fn proves_whole(engine: &dyn Engine) -> bool {
    engine.name() != "remote"
}

/// The write directory, or the 403 a server without one answers every write with.
fn write_dir(st: &AppState) -> Result<Arc<WriteDir>, ApiError> {
    st.write_dir.clone().ok_or_else(|| {
        ApiError(EngineError::Forbidden(
            "this server does not write tables — start it with `--write-dir <DIR>` to allow \
             new tables to be written there"
                .to_string(),
        ))
    })
}

/// `POST /v1/tables` — run SQL over tables (or copy one table) and write the result as a NEW
/// table under `--write-dir`. 201 with the [`NewTable`]; 409 when the name is taken; 413 when the
/// result is over [`TABLE_ROW_CAP`] rows, which is refused rather than written short.
async fn create_table(
    State(st): State<AppState>,
    Json(body): Json<CreateTableBody>,
) -> Result<Response, ApiError> {
    let wd = write_dir(&st)?;
    // The name is checked before anything is read, so a bad name costs no query.
    wd.target(&body.name)?;
    let mut named = Vec::new();
    if let Some(f) = &body.file {
        let (_, source) = st.confined(f, &ReadAs::default()).await?;
        named.push(NamedSource {
            name: "t".to_string(),
            source,
        });
    }
    for t in &body.tables {
        let (_, source) = st.confined(&t.path, &t.read).await?;
        named.push(NamedSource {
            name: t.name.clone(),
            source,
        });
    }
    if named.is_empty() {
        return Err(ApiError(EngineError::Other(
            "no tables — provide `file` or a non-empty `tables` array".to_string(),
        )));
    }
    let sql = body.sql.filter(|s| !s.trim().is_empty());
    let engine = match &sql {
        Some(_) => st.engine(Need::Query(&named))?,
        None if named.len() == 1 => st.engine(Need::Read(&named[0].source))?,
        None => {
            return Err(ApiError(EngineError::Other(
                "without `sql` a new table is a copy of one table — name exactly one, or give \
                 the SQL that combines them"
                    .to_string(),
            )))
        }
    };
    if !proves_whole(engine.as_ref()) {
        return Err(ApiError(EngineError::UnsupportedOperation {
            engine: engine.name().to_string(),
            op: "write a new table from its result".to_string(),
            hint: "this engine's peer caps the rows it returns without saying so, so the table \
                   could be the first rows of the answer — write it on that server instead"
                .to_string(),
        }));
    }
    let from = Origin::Query {
        sql: sql.clone(),
        tables: named
            .iter()
            .map(|n| OriginTable {
                name: n.name.clone(),
                path: n.source.display(),
            })
            .collect(),
    };
    let Some(permit) = admit_query(&st.queries).await else {
        return Ok(too_many_queries());
    };
    let ctx = st.ctx();
    let name = body.name;
    let table = blocking(move || {
        let _permit = permit;
        let rb = match &sql {
            Some(q) => engine.query_capped(&ctx, q, &named, TABLE_ROW_CAP + 1)?,
            None => engine.preview(&ctx, &named[0].source, TABLE_ROW_CAP + 1)?,
        };
        if rb.num_rows() > TABLE_ROW_CAP {
            return Err(EngineError::TooLarge(format!(
                "the result has more than {TABLE_ROW_CAP} rows, the most a table written by the \
                 server may hold — aggregate or filter it, or write it with `lakeleto \
                 create-table`, which streams to disk"
            )));
        }
        let table = wd.write(&name, RowStream::from_batch(rb), from)?;
        eprintln!(
            "lakeleto: wrote new table {} ({} rows, {} bytes)",
            table.path, table.rows, table.bytes
        );
        Ok(table)
    })
    .await?;
    Ok((StatusCode::CREATED, Json(table)).into_response())
}

/// `POST /v1/workspaces/{id}/runs/{run_id}/table` — save a run's cached result as a NEW table.
///
/// Only a run that succeeded, was cached and is known to be whole: a run that stopped at its row
/// cap holds the first rows of an answer, and saved under a name it would read as the answer.
async fn ws_run_table(
    State(st): State<AppState>,
    UrlPath((id, run_id)): UrlPath<(String, String)>,
    Json(body): Json<SaveRunBody>,
) -> Result<(StatusCode, Json<NewTable>), ApiError> {
    let wd = write_dir(&st)?;
    wd.target(&body.name)?;
    let store = st.store.clone();
    let name = body.name;
    let table = blocking(move || {
        let rec = store
            .history(&id)?
            .into_iter()
            .find(|r| r.id == run_id)
            .ok_or_else(|| {
                EngineError::Io(std::io::Error::new(
                    std::io::ErrorKind::NotFound,
                    format!("no run `{run_id}` in workspace `{id}`"),
                ))
            })?;
        let refuse = |why: String| Err(EngineError::Other(why));
        if rec.status != RunStatus::Ok {
            return refuse(format!(
                "run `{run_id}` failed, so it has no result to save"
            ));
        }
        if !rec.cached {
            return refuse(format!(
                "run `{run_id}` did not cache its result — run it again with `cache: true` to \
                 save it as a table"
            ));
        }
        match rec.truncated {
            Some(false) => {}
            Some(true) => {
                return refuse(format!(
                    "run `{run_id}` stopped at its row cap after {} rows, so its result is not the \
                     whole answer — run it again with a higher `limit`, or write the query with \
                     `POST /v1/tables`, which refuses rather than shortens",
                    rec.row_count.unwrap_or(0)
                ))
            }
            None => {
                return refuse(format!(
                    "run `{run_id}` does not record whether its result is whole (it predates \
                     that record, or came from a writer that does not keep it) — run it again \
                     to save it as a table"
                ))
            }
        }
        let rows = rec.row_count.unwrap_or(0) as usize;
        let rb = store.run_result(&id, &run_id, 0, rows.max(1))?;
        if rb.num_rows() != rows {
            return refuse(format!(
                "run `{run_id}` recorded {rows} rows but its cached result holds {}",
                rb.num_rows()
            ));
        }
        let from = Origin::Run {
            workspace: id.clone(),
            run_id: run_id.clone(),
            sql: rec.sql.clone(),
            source: rec.source_path.clone(),
        };
        let table = wd.write(&name, RowStream::from_batch(rb), from)?;
        eprintln!(
            "lakeleto: wrote new table {} from run {run_id} ({} rows, {} bytes)",
            table.path, table.rows, table.bytes
        );
        Ok(table)
    })
    .await?;
    Ok((StatusCode::CREATED, Json(table)))
}

// ---- helpers --------------------------------------------------------------------------

/// First `n` rows of a [`RowBatch`] (across batches), for capping a run and its inline preview.
fn window_rowbatch(rb: &RowBatch, n: usize) -> RowBatch {
    let mut out = Vec::new();
    let mut taken = 0usize;
    for b in &rb.batches {
        if taken >= n {
            break;
        }
        let take = (n - taken).min(b.num_rows());
        out.push(b.slice(0, take));
        taken += take;
    }
    RowBatch {
        schema: rb.schema.clone(),
        batches: out,
    }
}

/// Sanitize a workspace name into a safe download filename component.
fn sanitize_filename(name: &str) -> String {
    let s: String = name
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() { c } else { '-' })
        .collect();
    let s = s.trim_matches('-').to_string();
    if s.is_empty() {
        "workspace".to_string()
    } else {
        s
    }
}

fn decode_pairs(qs: &str) -> Result<Vec<(String, String)>, ApiError> {
    serde_urlencoded::from_str::<Vec<(String, String)>>(qs)
        .map_err(|e| ApiError(EngineError::Other(format!("bad query string: {e}"))))
}

struct ScanParams {
    path: String,
    read: ReadAs,
    spec: ScanSpec,
    fmt: Option<String>,
}

/// Parse the shared `path/format/json_path/flatten/offset/limit/sort/desc/filter/cols/fmt` query
/// params into a [`ScanSpec`] — see [`crate::protocol::parse_scan_query`], which owns the grammar so
/// that every server speaking `/v1/rows` reads it the same way.
fn parse_scan_params(qs: &str) -> Result<ScanParams, ApiError> {
    let q = crate::protocol::parse_scan_query(&decode_pairs(qs)?)?;
    Ok(ScanParams {
        path: q.path,
        read: ReadAs {
            format: q.format,
            json_path: q.json_path,
            flatten: q.flatten,
        },
        spec: q.spec,
        fmt: q.fmt,
    })
}

/// Shape a [`ScanResult`] into the `GET /v1/rows` JSON body. Runs on the blocking worker (it
/// renders every cell through `arrow_json`), so it yields the plain struct and leaves the
/// response wrapping to the handler.
fn rows_window(res: ScanResult) -> Result<RowsWindow, EngineError> {
    let ScanResult {
        batch,
        matched_rows,
        total_known,
        scanned_rows,
        bounded,
        offset,
    } = res;
    let RowsResponse {
        columns,
        num_rows,
        rows,
        ..
    } = rows_response(batch)?;
    Ok(RowsWindow {
        columns,
        offset,
        num_rows,
        matched_rows,
        total_known,
        scanned_rows,
        bounded,
        rows,
    })
}

/// Run a synchronous engine call off the async request threads.
async fn blocking<T, F>(f: F) -> Result<T, ApiError>
where
    F: FnOnce() -> Result<T, EngineError> + Send + 'static,
    T: Send + 'static,
{
    tokio::task::spawn_blocking(f)
        .await
        .map_err(|e| ApiError(EngineError::Other(format!("worker task failed: {e}"))))?
        .map_err(ApiError)
}

fn rows_response(rb: RowBatch) -> Result<RowsResponse, EngineError> {
    let columns = rb
        .schema
        .fields()
        .iter()
        .map(|f| ColumnSchema {
            name: f.name().clone(),
            data_type: format!("{}", f.data_type()),
            nullable: f.is_nullable(),
        })
        .collect();
    let num_rows = rb.num_rows();
    let rows = crate::render::row_values(&rb)?;
    Ok(RowsResponse {
        columns,
        num_rows,
        rows,
        // The windowing callers set this themselves; `rows_response` only renders a batch and
        // cannot know whether the batch it was handed was clipped.
        capped: false,
    })
}

/// Maps an [`EngineError`] to an HTTP status + `{ "error": ... }` body.
struct ApiError(EngineError);

impl From<EngineError> for ApiError {
    fn from(e: EngineError) -> Self {
        ApiError(e)
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let status = match &self.0 {
            EngineError::UnsupportedFormat { .. } | EngineError::Other(_) => {
                StatusCode::BAD_REQUEST
            }
            EngineError::UnsupportedOperation { .. } => StatusCode::NOT_IMPLEMENTED,
            EngineError::Remote(_) => StatusCode::BAD_GATEWAY,
            EngineError::Forbidden(_) => StatusCode::FORBIDDEN,
            EngineError::TooLarge(_) => StatusCode::PAYLOAD_TOO_LARGE,
            EngineError::Conflict(_) => StatusCode::CONFLICT,
            // A deadline is a timeout the server imposed, which is what 408 says.
            EngineError::Cancelled(CancelReason::Deadline) => StatusCode::REQUEST_TIMEOUT,
            // 499 is nginx's "client closed request" — non-standard, but it is the status the
            // ecosystem reads as "nobody is waiting for this any more", which is exactly the
            // case. Unreachable from `serve` today: nothing here cancels a request, because
            // detecting a disconnect mid-response needs the streaming seam that does not exist
            // yet. It is reachable by an embedder holding a `CancelToken`, and by the paid plane.
            EngineError::Cancelled(CancelReason::Requested) => {
                StatusCode::from_u16(499).unwrap_or(StatusCode::REQUEST_TIMEOUT)
            }
            EngineError::Io(e) if e.kind() == std::io::ErrorKind::NotFound => StatusCode::NOT_FOUND,
            EngineError::Query(_) | EngineError::Arrow(_) | EngineError::Parquet(_) => {
                StatusCode::BAD_REQUEST
            }
            EngineError::Io(_) => StatusCode::INTERNAL_SERVER_ERROR,
        };
        (
            status,
            Json(serde_json::json!({ "error": self.0.to_string() })),
        )
            .into_response()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The page is opened with the token in its fragment, which no browser sends, encoded as a
    /// query value is, and with no token, as it is.
    #[test]
    fn the_page_is_opened_with_its_token_in_the_fragment() {
        assert_eq!(
            append_token("http://127.0.0.1:8080/", Some("a b+c&d")),
            "http://127.0.0.1:8080/#token=a%20b%2Bc%26d"
        );
        assert_eq!(
            append_token("http://127.0.0.1:8080/?path=/d/x.csv", Some("t")),
            "http://127.0.0.1:8080/?path=/d/x.csv#token=t"
        );
        assert_eq!(append_token("http://h/", None), "http://h/");
    }

    /// Whether `?token=` is taken is read from the address the socket bound, not from `--addr`'s
    /// spelling: a name is what it resolves to, and an IPv4-mapped IPv6 address is its IPv4 one.
    #[test]
    fn loopback_is_the_bound_address_not_its_spelling() {
        for (addr, loopback) in [
            ("127.0.0.1:0", true),
            ("127.0.0.2:0", true),
            ("localhost:0", true),
            ("0.0.0.0:0", false),
        ] {
            let (listener, judged) = listen(addr).unwrap();
            assert_eq!(judged, loopback, "{addr}");
            assert!(
                listener.local_addr().unwrap().port() != 0,
                "{addr} is bound"
            );
        }
        // Where the machine has IPv6.
        for (addr, loopback) in [
            ("[::1]:0", true),
            ("[::ffff:127.0.0.1]:0", true),
            ("[::]:0", false),
        ] {
            if let Ok((_, judged)) = listen(addr) {
                assert_eq!(judged, loopback, "{addr}");
            }
        }
        let err = listen("not-an-address").unwrap_err().to_string();
        assert!(err.starts_with("bind not-an-address:"), "{err}");
    }

    /// At most [`DIFFS_AT_ONCE`] diffs run: one more is refused with 429 saying why, until one of
    /// them ends and gives its place back.
    #[test]
    fn diffs_past_the_limit_are_refused_until_one_ends() {
        let diffs = Arc::new(tokio::sync::Semaphore::new(DIFFS_AT_ONCE));
        let running: Vec<_> = (0..DIFFS_AT_ONCE)
            .map(|_| admit_diff(&diffs).expect("a place"))
            .collect();
        assert!(admit_diff(&diffs).is_none(), "no place left");
        assert_eq!(too_many_diffs().status(), StatusCode::TOO_MANY_REQUESTS);
        drop(running);
        assert!(admit_diff(&diffs).is_some());
    }

    /// A drift takes one of the places a diff takes: with every one held, `/v1/drift` is refused
    /// with 429 before it reads a footer, and with one given back it answers. Under a root, as a
    /// server with `--root` runs, whose requests carry it to where each file is opened.
    #[tokio::test]
    async fn drifts_and_diffs_share_their_places() {
        let dir = tempfile::tempdir().unwrap();
        let root = std::fs::canonicalize(dir.path()).unwrap();
        let data = root.join("t");
        std::fs::create_dir_all(&data).unwrap();
        let schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "id",
            arrow_schema::DataType::Int64,
            true,
        )]));
        let batch = arrow_array::RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(arrow_array::Int64Array::from(vec![1_i64])) as arrow_array::ArrayRef],
        )
        .unwrap();
        let mut w = parquet::arrow::ArrowWriter::try_new(
            std::fs::File::create(data.join("a.parquet")).unwrap(),
            schema,
            None,
        )
        .unwrap();
        w.write(&batch).unwrap();
        w.close().unwrap();

        let diffs = Arc::new(tokio::sync::Semaphore::new(DIFFS_AT_ONCE));
        let state = AppState {
            engines: EngineRegistry::new(Arc::new(crate::LocalReaderEngine::default())),
            default_scan: 10,
            token: None,
            root: Some(Arc::new(root.clone())),
            loopback: true,
            hosts: None,
            store: Arc::new(crate::workspace::LocalStore::at(dir.path().join("home")).unwrap()),
            write_dir: None,
            #[cfg(feature = "catalog")]
            catalogs: crate::catalog::Catalogs::configured(),
            lineage: None,
            lineage_from: None,
            lineages: Arc::new(tokio::sync::Semaphore::new(LINEAGES_AT_ONCE)),
            diffs: diffs.clone(),
            queries: Arc::new(tokio::sync::Semaphore::new(QUERIES_AT_ONCE)),
            streams: Arc::new(tokio::sync::Semaphore::new(STREAMS_AT_ONCE)),
            #[cfg(feature = "mcp")]
            mcp: mcp_http::tools(
                EngineRegistry::new(Arc::new(crate::LocalReaderEngine::default())),
                None,
                10,
            ),
            #[cfg(feature = "mcp")]
            mcp_calls: Arc::new(mcp_http::Calls::new(mcp_http::CALLS_AT_ONCE)),
            streaming: StreamLimits::default(),
        };
        // Each request's reads carry the root down to where files are opened.
        assert_eq!(state.ctx().root(), Some(root.as_path()));
        let uri = format!(
            "/v1/drift?path={}",
            encode_query(&data.display().to_string())
        );
        let ask = || {
            let req = axum::http::Request::builder()
                .uri(&uri)
                .body(axum::body::Body::empty())
                .unwrap();
            tower::ServiceExt::oneshot(routes(state.clone()), req)
        };
        // Every place taken, as running diffs take them.
        let running: Vec<_> = (0..DIFFS_AT_ONCE)
            .map(|_| admit_diff(&diffs).expect("a place"))
            .collect();
        assert_eq!(ask().await.unwrap().status(), StatusCode::TOO_MANY_REQUESTS);
        // The place is taken before the directory is resolved, which lists every file: with none
        // free, a path that names nothing is refused for want of a place, not looked for.
        let missing = format!(
            "/v1/drift?path={}",
            encode_query(&root.join("missing").display().to_string())
        );
        let req = axum::http::Request::builder()
            .uri(&missing)
            .body(axum::body::Body::empty())
            .unwrap();
        let res = tower::ServiceExt::oneshot(routes(state.clone()), req)
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::TOO_MANY_REQUESTS);
        drop(running);
        let answer = ask().await.unwrap();
        assert_eq!(answer.status(), StatusCode::OK);
        // The dataset is named from the root, as it was asked for there.
        let body = axum::body::to_bytes(answer.into_body(), usize::MAX)
            .await
            .unwrap();
        let report: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(report["dataset"], "t", "{report}");
    }

    /// An engine that answers `query` with eight batches of 50 000 rows, big enough that an
    /// unread stream of them fills its channel: `columns` of them, each an `Int64` counting rows.
    /// Whether it says it streams as it reads is the test's.
    struct Answers {
        incremental: bool,
        columns: usize,
    }

    impl Answers {
        fn rows(incremental: bool) -> Answers {
            Answers {
                incremental,
                columns: 1,
            }
        }
    }

    impl Engine for Answers {
        fn name(&self) -> &str {
            "answers"
        }
        fn capabilities(&self) -> crate::Capabilities {
            crate::Capabilities {
                engine: "answers".into(),
                formats: vec![],
                sql: true,
                profile: false,
                remote: false,
                scan: false,
                filtered_stats: false,
            }
        }
        fn schema(&self, _: &RequestContext, _: &Source) -> crate::Result<crate::TableSchema> {
            unimplemented!("not exercised")
        }
        fn preview(&self, _: &RequestContext, _: &Source, _: usize) -> crate::Result<RowBatch> {
            unimplemented!("not exercised")
        }
        fn profile(
            &self,
            _: &RequestContext,
            _: &Source,
            _: usize,
        ) -> crate::Result<crate::TableProfile> {
            unimplemented!("not exercised")
        }
        fn query(&self, _: &RequestContext, _: &str, _: &[NamedSource]) -> crate::Result<RowBatch> {
            use arrow_array::{ArrayRef, Int64Array, RecordBatch};
            use arrow_schema::{DataType, Field, Schema};
            let schema = Arc::new(Schema::new(
                (0..self.columns)
                    .map(|c| Field::new(format!("c{c}"), DataType::Int64, false))
                    .collect::<Vec<_>>(),
            ));
            let batches = (0..8)
                .map(|b| {
                    let ids: ArrayRef = Arc::new(Int64Array::from(
                        (b * 50_000..(b + 1) * 50_000).collect::<Vec<_>>(),
                    ));
                    RecordBatch::try_new(schema.clone(), vec![ids; self.columns]).unwrap()
                })
                .collect();
            Ok(RowBatch { schema, batches })
        }
        fn streams_incrementally(&self) -> bool {
            self.incremental
        }
    }

    /// The local reader, counting the scans asked of it.
    struct CountsScans {
        inner: crate::LocalReaderEngine,
        scans: Arc<std::sync::atomic::AtomicUsize>,
    }

    impl Engine for CountsScans {
        fn name(&self) -> &str {
            self.inner.name()
        }
        fn capabilities(&self) -> crate::Capabilities {
            self.inner.capabilities()
        }
        fn schema(&self, ctx: &RequestContext, s: &Source) -> crate::Result<crate::TableSchema> {
            self.inner.schema(ctx, s)
        }
        fn preview(&self, ctx: &RequestContext, s: &Source, n: usize) -> crate::Result<RowBatch> {
            self.inner.preview(ctx, s, n)
        }
        fn profile(
            &self,
            ctx: &RequestContext,
            s: &Source,
            n: usize,
        ) -> crate::Result<crate::TableProfile> {
            self.inner.profile(ctx, s, n)
        }
        fn query(
            &self,
            ctx: &RequestContext,
            sql: &str,
            t: &[NamedSource],
        ) -> crate::Result<RowBatch> {
            self.inner.query(ctx, sql, t)
        }
        fn scan(
            &self,
            ctx: &RequestContext,
            s: &Source,
            spec: &crate::engine::ScanSpec,
        ) -> crate::Result<crate::engine::ScanResult> {
            self.scans.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            self.inner.scan(ctx, s, spec)
        }
    }

    /// A `HEAD` of an export answers with its headers at once, on a server whose every query place
    /// is taken, and reads no row: a dashboard asks one before each refresh. Its `GET` still scans,
    /// and waits for a place.
    #[tokio::test]
    async fn a_head_of_an_export_reads_no_row_and_takes_no_query_place() {
        use std::time::{Duration, Instant};
        let dir = tempfile::tempdir().unwrap();
        let csv = dir.path().join("t.csv");
        std::fs::write(&csv, "id\n1\n2\n").unwrap();
        let scans = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let state = |places: usize| AppState {
            engines: EngineRegistry::new(Arc::new(CountsScans {
                inner: crate::LocalReaderEngine::default(),
                scans: scans.clone(),
            })),
            default_scan: 10,
            token: None,
            root: None,
            loopback: true,
            hosts: None,
            store: Arc::new(crate::workspace::LocalStore::at(dir.path().join("home")).unwrap()),
            write_dir: None,
            #[cfg(feature = "catalog")]
            catalogs: crate::catalog::Catalogs::configured(),
            lineage: None,
            lineage_from: None,
            lineages: Arc::new(tokio::sync::Semaphore::new(LINEAGES_AT_ONCE)),
            diffs: Arc::new(tokio::sync::Semaphore::new(DIFFS_AT_ONCE)),
            queries: Arc::new(tokio::sync::Semaphore::new(places)),
            streams: Arc::new(tokio::sync::Semaphore::new(STREAMS_AT_ONCE)),
            #[cfg(feature = "mcp")]
            mcp: mcp_http::tools(
                EngineRegistry::new(Arc::new(crate::LocalReaderEngine::default())),
                None,
                10,
            ),
            #[cfg(feature = "mcp")]
            mcp_calls: Arc::new(mcp_http::Calls::new(mcp_http::CALLS_AT_ONCE)),
            streaming: StreamLimits::default(),
        };
        let uri = format!(
            "/v1/export?fmt=csv&path={}",
            encode_query(&csv.display().to_string())
        );
        let ask = |method: &str, places: usize| {
            let req = axum::http::Request::builder()
                .method(method)
                .uri(&uri)
                .body(axum::body::Body::empty())
                .unwrap();
            tower::ServiceExt::oneshot(routes(state(places)), req)
        };

        let started = Instant::now();
        let head = ask("HEAD", 0).await.unwrap();
        assert_eq!(head.status(), StatusCode::OK);
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "waited for a query place: {:?}",
            started.elapsed()
        );
        assert_eq!(head.headers()[header::CONTENT_TYPE], "text/csv");
        assert_eq!(
            scans.load(std::sync::atomic::Ordering::SeqCst),
            0,
            "a HEAD scanned"
        );

        let get = ask("GET", 1).await.unwrap();
        assert_eq!(get.status(), StatusCode::OK);
        assert_eq!(scans.load(std::sync::atomic::Ordering::SeqCst), 1);

        // On the wire, where hyper adds what the router leaves out: no length, which an empty
        // body of known size would claim (as `0`), and no chunked body either.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = routes(state(1));
        tokio::spawn(async move { axum::serve(listener, server).await });
        let request = format!("HEAD {uri} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n");
        let got = tokio::task::spawn_blocking(move || {
            use std::io::{Read, Write};
            let mut conn = std::net::TcpStream::connect(addr).unwrap();
            conn.set_read_timeout(Some(Duration::from_secs(10)))
                .unwrap();
            conn.write_all(request.as_bytes()).unwrap();
            let mut got = String::new();
            conn.read_to_string(&mut got).unwrap();
            got
        })
        .await
        .unwrap()
        .to_ascii_lowercase();
        assert!(got.starts_with("http/1.1 200"), "{got}");
        assert!(!got.contains("content-length"), "{got}");
        assert!(!got.contains("transfer-encoding"), "{got}");
    }

    /// A stream from an engine that reads as it writes gives its query's place back once it is
    /// open; one from an engine that answers whole keeps it while its answer is delivered. Either
    /// way its delivery place is held until its client goes, and both come back then.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn only_a_stream_read_as_it_is_written_gives_its_place_back_once_open() {
        use std::time::{Duration, Instant};
        for (incremental, held) in [(true, 0), (false, 1)] {
            let queries = Arc::new(tokio::sync::Semaphore::new(QUERIES_AT_ONCE));
            let streams = Arc::new(tokio::sync::Semaphore::new(STREAMS_AT_ONCE));
            let resp = stream_query(
                Arc::new(Answers::rows(incremental)),
                RequestContext::detached(),
                "SELECT id FROM t".into(),
                Vec::new(),
                1_000_000,
                queries.clone().try_acquire_owned().unwrap(),
                Delivery {
                    place: streams.clone().try_acquire_owned().unwrap(),
                    stall: STREAM_STALL,
                    max_time: None,
                },
            )
            .await
            .unwrap_or_else(|e| panic!("{}", e.0));
            assert_eq!(resp.status(), StatusCode::OK);
            assert_eq!(
                QUERIES_AT_ONCE - queries.available_permits(),
                held,
                "incremental: {incremental}"
            );
            assert_eq!(STREAMS_AT_ONCE - streams.available_permits(), 1);
            // The client goes: the writer's next send fails, and what it held comes back.
            drop(resp);
            let deadline = Instant::now() + Duration::from_secs(5);
            while queries.available_permits() < QUERIES_AT_ONCE
                || streams.available_permits() < STREAMS_AT_ONCE
            {
                assert!(
                    Instant::now() < deadline,
                    "incremental: {incremental}: not given back"
                );
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }
    }

    /// A stream of `answers` whose client waits `stall` at most, opened as the handler opens one:
    /// with a query's place from `queries` and a delivery place from `streams`.
    async fn open_stream(
        answers: Answers,
        stall: std::time::Duration,
        queries: &Arc<tokio::sync::Semaphore>,
        streams: &Arc<tokio::sync::Semaphore>,
    ) -> Response {
        open_stream_limited(answers, stall, None, queries, streams).await
    }

    /// [`open_stream`], with a most time.
    async fn open_stream_limited(
        answers: Answers,
        stall: std::time::Duration,
        max_time: Option<std::time::Duration>,
        queries: &Arc<tokio::sync::Semaphore>,
        streams: &Arc<tokio::sync::Semaphore>,
    ) -> Response {
        stream_query(
            Arc::new(answers),
            RequestContext::detached(),
            "SELECT id FROM t".into(),
            Vec::new(),
            1_000_000,
            queries.clone().try_acquire_owned().unwrap(),
            Delivery {
                place: streams.clone().try_acquire_owned().unwrap(),
                stall,
                max_time,
            },
        )
        .await
        .unwrap_or_else(|e| panic!("{}", e.0))
    }

    /// A client that stays connected and reads nothing has its stream cut once the stall time is
    /// up, and not before: its delivery place comes back, and its query's place too from an engine
    /// that answers whole. What it reads then ends in an error, never as a whole answer.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_stream_its_client_reads_nothing_of_is_cut_once_the_stall_time_is_up() {
        use std::time::{Duration, Instant};
        let stall = Duration::from_secs(2);
        for incremental in [true, false] {
            let queries = Arc::new(tokio::sync::Semaphore::new(QUERIES_AT_ONCE));
            let streams = Arc::new(tokio::sync::Semaphore::new(STREAMS_AT_ONCE));
            let opened = Instant::now();
            let resp = open_stream(Answers::rows(incremental), stall, &queries, &streams).await;
            // Nothing is read. Before the stall time is up, the stream keeps what it holds.
            tokio::time::sleep(stall / 4).await;
            assert_eq!(
                STREAMS_AT_ONCE - streams.available_permits(),
                1,
                "incremental: {incremental}: its delivery place, before the stall time"
            );
            assert_eq!(
                QUERIES_AT_ONCE - queries.available_permits(),
                usize::from(!incremental),
                "incremental: {incremental}: its query's place, before the stall time"
            );
            // Once it is up, both come back with the response still unread.
            let deadline = Instant::now() + Duration::from_secs(10);
            while queries.available_permits() < QUERIES_AT_ONCE
                || streams.available_permits() < STREAMS_AT_ONCE
            {
                assert!(
                    Instant::now() < deadline,
                    "incremental: {incremental}: not given back"
                );
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            assert!(
                opened.elapsed() >= stall,
                "incremental: {incremental}: given back before the stall time"
            );
            let err = axum::body::to_bytes(resp.into_body(), usize::MAX)
                .await
                .expect_err("a cut stream ends in an error");
            assert!(
                err.to_string().contains("read none of this result"),
                "incremental: {incremental}: {err}"
            );
        }
    }

    /// The stall time is per write, and a write is [`STREAM_CHUNK`] at most, however big the
    /// batch: a client that takes a chunk every fifth of the stall time, for longer than it in
    /// all, is never cut, and gets the whole answer.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_client_that_keeps_reading_slowly_is_never_cut() {
        use futures::StreamExt;
        use std::time::{Duration, Instant};
        let stall = Duration::from_secs(2);
        let queries = Arc::new(tokio::sync::Semaphore::new(QUERIES_AT_ONCE));
        let streams = Arc::new(tokio::sync::Semaphore::new(STREAMS_AT_ONCE));
        let resp = open_stream(Answers::rows(true), stall, &queries, &streams).await;
        let mut chunks = resp.into_body().into_data_stream();
        let mut bytes = Vec::new();
        let started = Instant::now();
        for _ in 0..6 {
            tokio::time::sleep(stall / 5).await;
            let chunk = chunks.next().await.expect("more to read").expect("not cut");
            assert!(chunk.len() <= STREAM_CHUNK, "a chunk of {}", chunk.len());
            bytes.extend_from_slice(&chunk);
        }
        assert!(
            started.elapsed() > stall,
            "read for longer than the stall time"
        );
        while let Some(chunk) = chunks.next().await {
            let chunk = chunk.expect("not cut");
            // A batch here is 400 000 bytes of values, which the IPC writer writes as one slice.
            assert!(chunk.len() <= STREAM_CHUNK, "a chunk of {}", chunk.len());
            bytes.extend_from_slice(&chunk);
        }
        let answer = crate::render::from_arrow_ipc(&bytes).expect("a whole IPC stream");
        assert_eq!(answer.num_rows(), 400_000);
        // The writer ends the stream as it goes, and its place goes with it a moment later, on
        // another thread: the last chunk can be read before the place is back.
        let deadline = Instant::now() + Duration::from_secs(10);
        while streams.available_permits() < STREAMS_AT_ONCE {
            assert!(
                Instant::now() < deadline,
                "its delivery place was not given back"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    /// With a most time, a client that keeps reading steadily, a chunk every tenth of a second and
    /// never near the stall time, is still cut once its stream has been delivered that long: its
    /// response ends in an error saying so, and its delivery place comes back. Without one it
    /// would have read the whole answer, as the test above does.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_client_that_reads_slowly_is_cut_once_the_stream_has_had_its_most_time() {
        use futures::StreamExt;
        use std::time::{Duration, Instant};
        let most = Duration::from_secs(1);
        let queries = Arc::new(tokio::sync::Semaphore::new(QUERIES_AT_ONCE));
        let streams = Arc::new(tokio::sync::Semaphore::new(STREAMS_AT_ONCE));
        // From before the stream opens, so the cut can't seem to come before the most time.
        let started = Instant::now();
        let resp = open_stream_limited(
            Answers::rows(true),
            Duration::from_secs(60),
            Some(most),
            &queries,
            &streams,
        )
        .await;
        let mut chunks = resp.into_body().into_data_stream();
        let mut read = 0usize;
        let cut = loop {
            tokio::time::sleep(Duration::from_millis(100)).await;
            match chunks.next().await {
                Some(Ok(chunk)) => read += chunk.len(),
                Some(Err(e)) => break e.to_string(),
                None => {
                    panic!("the whole answer ({read} bytes) was read: the stream was never cut")
                }
            }
            assert!(
                started.elapsed() < Duration::from_secs(10),
                "still reading after ten seconds: the stream was never cut"
            );
        };
        assert!(cut.contains("the most a stream may take"), "{cut}");
        assert!(
            started.elapsed() >= most,
            "cut after {:?}, before its most time",
            started.elapsed()
        );
        let deadline = Instant::now() + Duration::from_secs(10);
        while streams.available_permits() < STREAMS_AT_ONCE {
            assert!(
                Instant::now() < deadline,
                "its delivery place was not given back"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    /// Over a real connection: a client that sends its query and reads nothing has its stream cut
    /// once the stall time is up, its delivery place given back with the connection still open,
    /// and what it then reads is a response cut off — the connection closes without the last
    /// chunk, so it cannot pass for a finished one.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_stalled_connection_is_cut_and_its_response_left_unfinished() {
        use std::io::{Read, Write};
        use std::time::{Duration, Instant};
        let dir = tempfile::tempdir().unwrap();
        let csv = dir.path().join("t.csv");
        std::fs::write(&csv, "id\n1\n").unwrap();
        let home = tempfile::tempdir().unwrap();
        let stall = Duration::from_secs(2);
        let streams = Arc::new(tokio::sync::Semaphore::new(STREAMS_AT_ONCE));
        // 100 000 rows (the cap) of 20 `Int64` columns: 16 MB, far more than the sockets and the
        // server's buffers hold between them.
        let state = AppState {
            engines: EngineRegistry::new(Arc::new(crate::LocalReaderEngine::default())).with_sql(
                Arc::new(Answers {
                    incremental: true,
                    columns: 20,
                }),
            ),
            default_scan: 10,
            token: None,
            root: None,
            loopback: true,
            hosts: None,
            store: Arc::new(crate::workspace::LocalStore::at(home.path()).unwrap()),
            write_dir: None,
            #[cfg(feature = "catalog")]
            catalogs: crate::catalog::Catalogs::configured(),
            lineage: None,
            lineage_from: None,
            lineages: Arc::new(tokio::sync::Semaphore::new(LINEAGES_AT_ONCE)),
            diffs: Arc::new(tokio::sync::Semaphore::new(DIFFS_AT_ONCE)),
            queries: Arc::new(tokio::sync::Semaphore::new(QUERIES_AT_ONCE)),
            streams: streams.clone(),
            #[cfg(feature = "mcp")]
            mcp: mcp_http::tools(
                EngineRegistry::new(Arc::new(crate::LocalReaderEngine::default())),
                None,
                10,
            ),
            #[cfg(feature = "mcp")]
            mcp_calls: Arc::new(mcp_http::Calls::new(mcp_http::CALLS_AT_ONCE)),
            streaming: StreamLimits::default().with_stall(stall),
        };
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, routes(state)).await });

        // A small receive buffer, so the server's writes back up soon. Blocking from here: the
        // client only writes its request, then reads once the stream is cut.
        let socket = tokio::net::TcpSocket::new_v4().unwrap();
        socket.set_recv_buffer_size(4096).unwrap();
        let mut conn = socket.connect(addr).await.unwrap().into_std().unwrap();
        conn.set_nonblocking(false).unwrap();
        let body = serde_json::json!({
            "sql": "SELECT * FROM t", "file": csv, "limit": QUERY_CAP, "stream": true
        })
        .to_string();
        conn.write_all(
            format!(
                "POST /v1/query HTTP/1.1\r\nHost: {addr}\r\nAccept: {ARROW_STREAM_MIME}\r\n\
                 Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
                body.len()
            )
            .as_bytes(),
        )
        .unwrap();
        let deadline = Instant::now() + Duration::from_secs(10);
        while streams.available_permits() == STREAMS_AT_ONCE {
            assert!(Instant::now() < deadline, "the stream never started");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let started = Instant::now();
        tokio::time::sleep(stall / 4).await;
        assert_eq!(
            STREAMS_AT_ONCE - streams.available_permits(),
            1,
            "held while its client reads nothing, before the stall time"
        );
        while streams.available_permits() < STREAMS_AT_ONCE {
            assert!(Instant::now() < deadline, "not given back");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(
            started.elapsed() >= stall / 2,
            "given back long before the stall time"
        );

        conn.set_read_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        let got = tokio::task::spawn_blocking(move || {
            let mut got = Vec::new();
            conn.read_to_end(&mut got).map(|_| got)
        })
        .await
        .unwrap()
        .expect("the server closes the connection");
        let head = String::from_utf8_lossy(&got[..got.len().min(300)]).to_ascii_lowercase();
        assert!(head.starts_with("http/1.1 200"), "{head}");
        assert!(head.contains("transfer-encoding: chunked"), "{head}");
        assert!(
            !got.ends_with(b"\r\n0\r\n\r\n"),
            "the response was finished, as if the answer were whole"
        );
        assert!(got.len() < 16_000_000, "the whole answer was sent");
    }

    /// A server with no token answers a name its operator listed, as well as IP addresses and
    /// `localhost`, and refuses every other; with a token it answers any name. And `serve`
    /// refuses a listed name that is not a host name before it binds anything.
    #[tokio::test]
    async fn a_server_answers_the_names_it_was_given() {
        use axum::body::Body;
        use tower::ServiceExt;
        let home = tempfile::tempdir().unwrap();
        let app = |token: Option<&str>| {
            router_from(
                EngineRegistry::new(Arc::new(crate::LocalReaderEngine::default())),
                10,
                token.map(str::to_string),
                None,
                false,
                Arc::new(crate::workspace::LocalStore::at(home.path()).unwrap()),
                None,
                None,
                None,
                StreamLimits::default(),
                Arc::from(hosts::names(&["Lakeleto.Internal".to_string()]).unwrap()),
            )
        };
        let status = |app: Router, host: &'static str| async move {
            app.oneshot(
                Request::builder()
                    .uri("/healthz")
                    .header(header::HOST, host)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap()
            .status()
        };
        for host in [
            "lakeleto.internal:8080",
            "LAKELETO.internal.",
            "10.1.2.3:8080",
        ] {
            assert_eq!(status(app(None), host).await, StatusCode::OK, "{host}");
        }
        for host in ["other.internal:8080", "lakeleto.internal.evil.example"] {
            assert_eq!(
                status(app(None), host).await,
                StatusCode::FORBIDDEN,
                "{host}"
            );
        }
        assert_eq!(
            status(app(Some("s3cret")), "other.internal").await,
            StatusCode::OK
        );

        let refused = serve(
            "127.0.0.1:0",
            EngineRegistry::local(),
            10,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            StreamLimits::default(),
            None,
            &["*.internal".to_string()],
        )
        .unwrap_err()
        .to_string();
        assert!(refused.contains("--allowed-host"), "{refused}");
    }

    /// The stall time a server is built with is the one it cuts by: one built as `serve` builds it,
    /// with `--stream-stall 1`, cuts a client that reads nothing within seconds, where the default
    /// would hold it for a minute. And the check `serve` makes first takes no stall time outside
    /// its bounds.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_server_cuts_a_stalled_stream_by_the_stall_time_it_was_given() {
        use std::io::{Read, Write};
        use std::time::{Duration, Instant};
        let dir = tempfile::tempdir().unwrap();
        let csv = dir.path().join("t.csv");
        std::fs::write(&csv, "id\n1\n").unwrap();
        let home = tempfile::tempdir().unwrap();
        let app = router_from(
            EngineRegistry::new(Arc::new(crate::LocalReaderEngine::default())).with_sql(Arc::new(
                Answers {
                    incremental: true,
                    columns: 20,
                },
            )),
            10,
            None,
            None,
            true,
            Arc::new(crate::workspace::LocalStore::at(home.path()).unwrap()),
            None,
            None,
            None,
            StreamLimits::default().with_stall(Duration::from_secs(1)),
            no_names(),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await });

        let socket = tokio::net::TcpSocket::new_v4().unwrap();
        socket.set_recv_buffer_size(4096).unwrap();
        let mut conn = socket.connect(addr).await.unwrap().into_std().unwrap();
        conn.set_nonblocking(false).unwrap();
        let body = serde_json::json!({
            "sql": "SELECT * FROM t", "file": csv, "limit": QUERY_CAP, "stream": true
        })
        .to_string();
        conn.write_all(
            format!(
                "POST /v1/query HTTP/1.1\r\nHost: {addr}\r\nAccept: {ARROW_STREAM_MIME}\r\n\
                 Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
                body.len()
            )
            .as_bytes(),
        )
        .unwrap();
        // The client reads nothing for three seconds: three times the stall it was given, and a
        // twentieth of the default's.
        tokio::time::sleep(Duration::from_secs(3)).await;
        let started = Instant::now();
        conn.set_read_timeout(Some(Duration::from_secs(20)))
            .unwrap();
        let got = tokio::task::spawn_blocking(move || {
            let mut got = Vec::new();
            conn.read_to_end(&mut got).map(|_| got)
        })
        .await
        .unwrap()
        .expect("the server cut the stream and closed the connection");
        assert!(
            started.elapsed() < Duration::from_secs(15),
            "the stream ran on past the stall time it was given"
        );
        assert!(
            !got.ends_with(b"\r\n0\r\n\r\n"),
            "the response was finished, as if the answer were whole"
        );
        assert!(got.len() < 16_000_000, "the whole answer was sent");

        for outside in [
            Duration::ZERO,
            Duration::from_millis(999),
            STREAM_STALL_MAX + Duration::from_secs(1),
        ] {
            let limits = StreamLimits::default().with_stall(outside);
            let refused = limits_within_bounds(&limits).unwrap_err().to_string();
            assert!(refused.contains("stream stall"), "{refused}");
        }
        for within in [STREAM_STALL_MIN, STREAM_STALL, STREAM_STALL_MAX] {
            let limits = StreamLimits::default().with_stall(within);
            limits_within_bounds(&limits).unwrap();
        }
        // And the most time, when there is one: a second to a day.
        for (most, ok) in [
            (Duration::ZERO, false),
            (Duration::from_millis(999), false),
            (Duration::from_secs(1), true),
            (STREAM_MAX_TIME_MAX, true),
            (STREAM_MAX_TIME_MAX + Duration::from_secs(1), false),
        ] {
            let limits = StreamLimits::default().with_max_time(Some(most));
            assert_eq!(limits_within_bounds(&limits).is_ok(), ok, "{most:?}");
        }
    }

    /// At most [`QUERIES_AT_ONCE`] queries run. One more waits for a place and takes it as soon as
    /// one ends; past its wait with none ending it is refused with 503, `Retry-After` and why.
    #[tokio::test]
    async fn queries_past_the_limit_wait_then_are_refused() {
        use std::time::Duration;
        let wait = Duration::from_millis(200);
        let queries = Arc::new(tokio::sync::Semaphore::new(QUERIES_AT_ONCE));
        let mut running = Vec::new();
        for _ in 0..QUERIES_AT_ONCE {
            running.push(admit_within(&queries, wait).await.expect("a place"));
        }
        // A place that frees while one waits is taken.
        let waiting = tokio::spawn({
            let queries = queries.clone();
            async move { admit_within(&queries, Duration::from_secs(30)).await }
        });
        tokio::time::sleep(Duration::from_millis(50)).await;
        drop(running.pop());
        // Kept, so the place stays taken.
        running.push(waiting.await.unwrap().expect("the freed place was taken"));
        // None frees: refused once the wait is up.
        let started = std::time::Instant::now();
        assert!(admit_within(&queries, wait).await.is_none());
        assert!(started.elapsed() >= wait);
        let refused = too_many_queries();
        assert_eq!(refused.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(refused.headers()[header::RETRY_AFTER], QUERY_RETRY_AFTER);
        drop(running);
        assert!(admit_within(&queries, wait).await.is_some());
    }

    /// A server's export runs wait in a bounded queue: while the endpoint keeps the sender waiting,
    /// one more waits, and the next is dropped rather than held.
    #[cfg(feature = "openlineage")]
    #[test]
    fn export_runs_waiting_for_a_slow_endpoint_are_bounded() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let to = crate::lineage::Destination::parse(&format!(
            "http://{}/lineage",
            listener.local_addr().unwrap()
        ))
        .unwrap();
        let sender = ExportLineage::with_capacity(to.clone(), 1);
        let offer = || {
            sender.offer(QueuedExport {
                run: crate::lineage::Run::start(to.clone()),
                path: "/srv/orders.csv".to_string(),
                exported: true,
            })
        };
        assert!(offer(), "the first is sent");
        // The sender has it, and waits on an endpoint that never answers.
        let (_held, _) = listener.accept().unwrap();
        assert!(offer(), "one waits");
        assert!(!offer(), "the next is dropped");
    }

    /// `/v1/list?dir=catalog://` lists the catalogs this server is configured with, as directories
    /// the browser walks into, and a catalog reference is refused under `--root` before anything
    /// reaches a catalog.
    #[cfg(feature = "catalog")]
    #[tokio::test]
    async fn the_browser_lists_configured_catalogs_and_root_refuses_them() {
        use tower::ServiceExt;

        let home = tempfile::tempdir().unwrap();
        let state = |root: Option<PathBuf>| AppState {
            engines: EngineRegistry::new(Arc::new(crate::LocalReaderEngine::default())),
            default_scan: 10,
            token: None,
            root: root.map(Arc::new),
            loopback: true,
            hosts: None,
            store: Arc::new(crate::workspace::LocalStore::at(home.path()).unwrap()),
            write_dir: None,
            catalogs: Arc::new(
                crate::catalog::Catalogs::from_configs([
                    crate::catalog::CatalogConfig::new("prod")
                        .unwrap()
                        .with("uri", "https://catalog.example.com"),
                    crate::catalog::CatalogConfig::new("dev")
                        .unwrap()
                        .with("uri", "http://localhost:8181"),
                ])
                .unwrap(),
            ),
            lineage: None,
            lineage_from: None,
            lineages: Arc::new(tokio::sync::Semaphore::new(LINEAGES_AT_ONCE)),
            diffs: Arc::new(tokio::sync::Semaphore::new(DIFFS_AT_ONCE)),
            queries: Arc::new(tokio::sync::Semaphore::new(QUERIES_AT_ONCE)),
            streams: Arc::new(tokio::sync::Semaphore::new(STREAMS_AT_ONCE)),
            #[cfg(feature = "mcp")]
            mcp: mcp_http::tools(
                EngineRegistry::new(Arc::new(crate::LocalReaderEngine::default())),
                None,
                10,
            ),
            #[cfg(feature = "mcp")]
            mcp_calls: Arc::new(mcp_http::Calls::new(mcp_http::CALLS_AT_ONCE)),
            streaming: StreamLimits::default(),
        };
        let get = |root: Option<PathBuf>, uri: &str| {
            routes(state(root)).oneshot(
                axum::http::Request::builder()
                    .uri(uri)
                    .body(axum::body::Body::empty())
                    .unwrap(),
            )
        };

        let response = get(None, "/v1/list?dir=catalog%3A%2F%2F").await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let listing: serde_json::Value = serde_json::from_slice(&body).unwrap();
        let entries: Vec<(&str, &str, &str)> = listing["entries"]
            .as_array()
            .unwrap()
            .iter()
            .map(|e| {
                (
                    e["name"].as_str().unwrap(),
                    e["path"].as_str().unwrap(),
                    e["kind"].as_str().unwrap(),
                )
            })
            .collect();
        assert_eq!(
            entries,
            [
                ("dev", "catalog://dev/", "dir"),
                ("prod", "catalog://prod/", "dir")
            ]
        );

        let root = home.path().canonicalize().unwrap();
        for uri in [
            "/v1/list?dir=catalog%3A%2F%2F",
            "/v1/schema?path=catalog%3A%2F%2Fprod%2Fsales%2Forders",
        ] {
            let response = get(Some(root.clone()), uri).await.unwrap();
            assert_eq!(response.status(), StatusCode::FORBIDDEN, "{uri}");
        }
    }

    /// A request's `Accept`, or none at all.
    fn accept(value: Option<&str>) -> HeaderMap {
        let mut h = HeaderMap::new();
        if let Some(v) = value {
            h.insert(header::ACCEPT, HeaderValue::from_str(v).unwrap());
        }
        h
    }

    #[test]
    fn accept_defaults_to_json() {
        // The three ways a normal web client asks. `*/*` is what a browser `fetch()` sends and
        // is the load-bearing one: answering it with Arrow would break the whole SPA.
        assert!(!wants_arrow(&accept(None)));
        assert!(!wants_arrow(&accept(Some("*/*"))));
        assert!(!wants_arrow(&accept(Some("application/json"))));
        assert!(!wants_arrow(&accept(Some(
            "text/html,application/xhtml+xml,*/*;q=0.8"
        ))));
    }

    #[test]
    fn accept_selects_arrow_on_the_exact_token() {
        assert!(wants_arrow(&accept(Some(
            "application/vnd.apache.arrow.stream"
        ))));
        // Case-insensitive, whitespace- and q-tolerant, and found anywhere in the list.
        assert!(wants_arrow(&accept(Some(
            "application/vnd.apache.arrow.stream;q=1.0"
        ))));
        assert!(wants_arrow(&accept(Some(
            "application/json, application/vnd.apache.arrow.stream;q=0.9, */*;q=0.1"
        ))));
        assert!(wants_arrow(&accept(Some(
            "APPLICATION/VND.APACHE.ARROW.STREAM"
        ))));
    }

    #[test]
    fn accept_ignores_near_misses() {
        // A neighbouring Arrow media type is not this one: the *file* format is a different
        // codec, and a prefix match would hand it an IPC stream it cannot read.
        assert!(!wants_arrow(&accept(Some("application/vnd.apache.arrow"))));
        assert!(!wants_arrow(&accept(Some(
            "application/vnd.apache.arrow.file"
        ))));
        assert!(!wants_arrow(&accept(Some(
            "application/vnd.apache.arrow.stream.v2"
        ))));
        assert!(!wants_arrow(&accept(Some(
            "application/vnd.apache.parquet"
        ))));
    }

    #[test]
    fn export_cap_rejects_over_limit() {
        assert!(export_cap_check(100, 100).is_ok());
        assert!(matches!(
            export_cap_check(101, 100),
            Err(EngineError::TooLarge(_))
        ));
    }

    #[test]
    fn error_status_mapping_covers_forbidden_and_too_large() {
        assert_eq!(
            ApiError(EngineError::Forbidden("x".into()))
                .into_response()
                .status(),
            StatusCode::FORBIDDEN,
        );
        assert_eq!(
            ApiError(EngineError::TooLarge("x".into()))
                .into_response()
                .status(),
            StatusCode::PAYLOAD_TOO_LARGE,
        );
    }
}
