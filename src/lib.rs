//! # Lakeleto — the Postman of lakehouse tables
//!
//! An instant, local lakehouse-table explorer. Point Lakeleto at a `.parquet`/`.csv` and see its
//! schema, a clean row preview, and per-column profiles near-instantly — no signup, no
//! upload, no server, offline. (The default engine reads Parquet, CSV/TSV, JSON and Arrow IPC;
//! Iceberg and Delta tables, object stores and databases read behind features.) This is idea **#25
//! "Lakeleto"** from the idea map:
//! Low-Med MVP, "fastest to lovable," where **the engine is a commodity and the value is
//! the UX**.
//!
//! ## The one idea: an [`Engine`](engine::Engine) trait
//!
//! Because the engine is a commodity, Lakeleto is built around a single trait and the (future)
//! UI binds only to `Box<dyn Engine>`:
//!
//! - [`engine::local::LocalReaderEngine`] — the default, pure-Rust reader (arrow + parquet
//!   + csv). Always compiled; no C++ toolchain; the lean default build.
//! - `engine::sql::DataFusionEngine` (`--features sql`) — a real SQL planner over the same
//!   trait, with a read-only guard.
//! - `engine::remote::RemoteEngine` (`--features remote`) — the **Lakeleto Cloud**
//!   backend, *behind the same trait*. Not a separate product — one more `Engine`.
//!
//! That seam is the answer to "which engine do we build the UI on first?" — the **local**
//! one. Adding the hosted engine later is a new impl + a base-URL swap, not a rewrite. See
//! `the design notes`.

#[cfg(all(
    test,
    any(
        feature = "excel",
        feature = "xml",
        feature = "yaml",
        feature = "contracts"
    )
))]
mod alloc_watch;
#[cfg(feature = "serve")]
pub mod api;
pub mod catalog;
pub mod check;
/// `check` reports as the rows of a table: `create-table --check-report`.
#[cfg(feature = "parquet-out")]
pub mod check_table;
/// `lakeleto checksum`: a table's row count and the sum of its rows' digests, which a database can
/// compute for its own copy in SQL.
#[cfg(feature = "sql")]
pub mod checksum;
pub mod cli;
pub mod confine;
pub mod context;
#[cfg(feature = "contracts")]
pub mod contract_text;
/// The double-click launcher's port/reuse logic (see `bin/lakeleto-desktop.rs`).
#[cfg(feature = "serve")]
pub mod desktop;
pub mod diff;
/// `lakeleto drift`: the schema variants across the files of a Parquet dataset directory.
pub mod drift;
/// A service this process sends to (an OpenLineage endpoint, Pulse): the URL rule and the client.
#[cfg(any(feature = "openlineage", feature = "observe"))]
pub mod endpoint;
pub mod engine;
pub mod error;
/// `lakeleto flight`: the tables named on its command line, read-only, to Flight SQL clients.
#[cfg(feature = "flight")]
pub mod flight;
pub(crate) mod format;
#[cfg(feature = "iceberg")]
pub mod iceberg;
mod place;

/// Lakeleto's release repository, where its releases are tagged: what a report or an event names
/// as what wrote it.
pub(crate) const RELEASES: &str = "https://github.com/lucheeseng827/lakeleto";
/// PNG/ICO encoding for the installer icon sets (see `examples/gen_icons.rs`).
#[cfg(feature = "serve")]
pub mod icon;
pub(crate) mod int96;
/// OpenLineage events: a run of `check`, `diff` or an export, sent where one is asked for.
#[cfg(feature = "openlineage")]
pub mod lineage;
pub mod link;
/// Marts: a table refreshed by versions, none replaced, read by `@latest`.
pub mod mart;
/// `lakeleto mcp`: the tables, read-only, to an AI agent over the Model Context Protocol.
#[cfg(feature = "mcp")]
pub mod mcp;
#[cfg(feature = "object-store")]
pub mod objstore;
/// `lakeleto observe`: a table's row count, size and last change, sent to a Pulse monitor.
#[cfg(feature = "observe")]
pub mod observe;
/// OpenTelemetry traces from `serve`, sent to an OTLP collector when `--otlp-endpoint` names one.
#[cfg(feature = "otel")]
pub mod otel;
pub mod protocol;
pub mod render;
/// The row-digest spec `lakeleto checksum` computes by: one digest per row, the same on every
/// store that holds the row.
///
/// This directory is a copy. Its source is kept, and run against live engines, in the spec's own
/// repository: a change made here alone is overwritten by the next copy.
#[cfg(feature = "sql")]
pub mod row_digest;
pub mod shift;
pub mod snapshot;
pub mod source;
pub mod table_out;
/// W3C trace context: a span's place in a trace, as `traceparent` carries it.
pub mod trace;
pub mod workspace;
#[cfg(feature = "remote")]
pub mod workspace_remote;
pub(crate) mod zone;

pub use catalog::{Catalog, PathCatalog, TableHandle};
pub use context::{CancelToken, DbCredentials, RequestContext};
pub use engine::local::LocalReaderEngine;
pub use engine::registry::{EngineRegistry, Need};
pub use engine::{
    Capabilities, ColumnProfile, ColumnSchema, Engine, NamedSource, RowBatch, RowStream,
    TableProfile, TableSchema,
};
pub use error::{CancelReason, EngineError, Result};
pub use source::{Codec, Flatten, Format, RemoteProbe, Source};
