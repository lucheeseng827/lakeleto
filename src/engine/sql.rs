//! The `sql` engine: DataFusion behind the same [`Engine`] trait.
//!
//! Feature-gated (`--features sql`) because DataFusion is a heavy compile; the default
//! build stays lean. When present it gives Lakeleto a real SQL planner over every format the local
//! reader opens — Parquet files, CSV/TSV and Arrow IPC natively, JSON and compressed text streamed
//! through this crate's reader a pass per query ([`streamed`]), Iceberg and Delta tables and
//! directories of Parquet files planned through the local engine and read a data file at a time
//! (`planned`) —
//! `lakeleto query "SELECT ..."` — while `schema`/`head`/`profile` are expressed as SQL and
//! funnel back through the *same* [`profile_columns`](super::profile_columns) helper the
//! local engine uses, so stats never diverge between engines.

use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use datafusion::common::ScalarValue;
use datafusion::datasource::file_format::options::ArrowReadOptions;
use datafusion::datasource::file_format::DEFAULT_SCHEMA_INFER_MAX_RECORD;
use datafusion::datasource::listing::{ListingTable, ListingTableUrl};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::{
    cast, get_field, ident, lit, when, CsvReadOptions, Expr, ParquetReadOptions, SessionContext,
};
// `StreamExt::next` on the DataFusion batch stream — the streaming query path pulls one batch at a
// time rather than collecting.
use datafusion::object_store::{GetResultPayload, ObjectMeta, ObjectStore, ObjectStoreExt};
use datafusion::sql::parser::Statement as DfStatement;
use datafusion::sql::sqlparser::ast::Statement as SqlStatement;
#[cfg(feature = "flight")]
use datafusion::sql::{resolve::resolve_table_references, TableReference};
use futures::{StreamExt, TryStreamExt};

use self::positioned::Positioned;
use self::streamed::{retrying, retrying_with, At, Streams};
use super::flatten::{leaves, Leaf};
use super::{
    build_table_schema, profile_columns, profile_columns_with, truncate_batches, Capabilities,
    Engine, FilterOp, FilterSpec, NamedSource, ProfileOptions, RowBatch, RowStream, ScanResult,
    ScanSpec, SortSpec, TableFiles, TableProfile, TableSchema,
};
use crate::context::RequestContext;
use crate::error::{EngineError, Result};
use crate::format::codec::{Decompressed, Stored};
use crate::format::csv::{breaks_in_quotes, CSV};
use crate::format::{until_cancelled, Cache, FormatReader, Input, RemoteObject, SqlSupport};
use crate::row_digest::folded;
use crate::source::{Flatten, Format, Source};

#[cfg(any(feature = "iceberg", feature = "delta"))]
pub(crate) mod by_file;
mod deep;
mod far_dates;
mod memory;
mod nesting;
mod parquet_files;
pub(crate) mod planned;
mod positioned;
mod streamed;

pub use self::memory::{
    default_limit, machine_memory, set_sql_memory, sql_memory, SqlMemory, FALLBACK_LIMIT,
    LEAST_LIMIT,
};

/// Table `t` again, with each row's place in the source as a column of its own ([`Positioned`]).
const POSITIONED: &str = "t_positioned";

/// Normalize a local filesystem path into a form DataFusion's `ListingTableUrl` can parse.
///
/// On Windows, canonicalized paths (e.g. from `--root` confinement or `fs::canonicalize`) carry the
/// extended-length verbatim prefix `\\?\` (or `\\?\UNC\` for shares). DataFusion round-trips the path
/// through `Url::from_file_path`/`to_file_path`, which rejects that prefix — surfacing as the panic
/// `to_file_path() failed to produce an absolute Path`. Strip the prefix so the plain drive path is
/// used. On non-Windows this is a no-op (no such prefix ever appears).
fn datafusion_path(path: &str) -> String {
    if let Some(rest) = path.strip_prefix(r"\\?\UNC\") {
        format!(r"\\{rest}")
    } else if let Some(rest) = path.strip_prefix(r"\\?\") {
        rest.to_string()
    } else {
        path.to_string()
    }
}

/// The local file or directory at `path`, as DataFusion is told of it: what it reads by path, and
/// checks nothing of.
///
/// Under a root that is the path the check resolved, and not the one asked for: DataFusion takes `..`
/// out of a path as text, where the system follows links first. A name with `*`, `?` or `[` in it is
/// told as a URL where a file has it, or DataFusion would read whatever that matches as a pattern.
///
/// What DataFusion makes of that text can be another path, which nothing has checked: a name that is not
/// UTF-8 is told with U+FFFD in it, Windows takes a dot off the end of one, `/c|/` is read as a drive. So
/// under a root it is refused unless what DataFusion opens is what was checked.
fn datafusion_local(ctx: &RequestContext, path: &std::path::Path) -> Result<String> {
    let Some(root) = ctx.root() else {
        return datafusion_text(path);
    };
    let real = crate::confine::resolved(root, path)?;
    let told = datafusion_text(&real)?;
    let opened = datafusion_opens(&told).and_then(|path| std::fs::canonicalize(path).ok());
    if opened.as_ref() != Some(&real) {
        // Without the path: who asked for a link was not told where it leads.
        return Err(EngineError::Query(
            "the SQL engine can't read this: it can't be told this path exactly, as where a name in it is \
             not UTF-8 or has a control character"
                .to_string(),
        ));
    }
    Ok(told)
}

/// The path on this machine that DataFusion opens where it is told `told`, by its own steps: the URL it
/// makes of the text, and the path its store of local files makes of that.
fn datafusion_opens(told: &str) -> Option<std::path::PathBuf> {
    let url = datafusion::datasource::listing::ListingTableUrl::parse(told).ok()?;
    // Asked for something in it, since for a file whose name ends as `#1` the store gives no path, and a
    // folder of that name is read.
    let inside = url.prefix().clone().join("-");
    let mut path = datafusion::object_store::local::LocalFileSystem::new()
        .path_to_filesystem(&inside)
        .ok()?;
    (url.scheme() == "file" && path.pop()).then_some(path)
}

/// `real` as text for DataFusion: itself, or a URL where it would be taken for a pattern.
fn datafusion_text(real: &std::path::Path) -> Result<String> {
    let told = datafusion_path(&real.to_string_lossy());
    if !told.contains(['*', '?', '[']) || !real.exists() {
        return Ok(told);
    }
    let real = std::path::absolute(told)?;
    let url = if real.is_dir() {
        url::Url::from_directory_path(&real)
    } else {
        url::Url::from_file_path(&real)
    };
    url.map(String::from)
        .map_err(|()| EngineError::Query(format!("{} has no URL", real.display())))
}

/// The Tokio runtime the DataFusion engine drives its async reads on. It is a **process-wide
/// static** (never dropped) on purpose: an owned `Runtime` stored on the engine would be dropped
/// when the server's `AppState` drops at graceful shutdown — which happens *inside* the serve
/// runtime's async context — panicking with "Cannot drop a runtime in a context where blocking is
/// not allowed". A leaked static sidesteps that entirely. (Same pattern as `objstore::runtime`.)
fn runtime() -> &'static tokio::runtime::Runtime {
    static RT: std::sync::OnceLock<tokio::runtime::Runtime> = std::sync::OnceLock::new();
    RT.get_or_init(|| {
        // Sized to the machine, not to 1. DataFusion's whole parallelism story is
        // partition-level: `target_partitions` defaults to the available core count and the
        // physical plan fans a scan/filter/aggregate across that many partitions — but every
        // one of those partitions is a task on THIS runtime, so a single worker thread
        // serialized them back into one core. That was a pure loss: the work was already
        // planned in parallel and then executed one partition at a time.
        //
        // `available_parallelism` respects cgroup CPU limits, which is what a container wants;
        // it only errs on platforms that cannot report, hence the `unwrap_or(1)` floor back to
        // the previous behaviour rather than a guess.
        let workers = std::thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(1);
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(workers)
            .thread_stack_size(nesting::WORKER_STACK)
            .enable_all()
            .build()
            .expect("build tokio runtime for DataFusion engine")
    })
}

/// Wait on [`runtime`] for a query of the text `sql`, on a stack that is enough for it
/// ([`nesting`]): a query is planned, and its rows are asked for, on the thread that waits.
fn wait_for<T>(sql: &str, query: impl std::future::Future<Output = T>) -> T {
    nesting::on_stack(nesting::stack_for(sql), || runtime().block_on(query))
}

/// How often the watchdog below wakes to re-read the context while a query runs.
///
/// 50 ms is chosen against what it is racing: a run that is going to be cancelled is by
/// definition one that has already run long enough for somebody to give up on it, so the
/// latency of noticing costs nothing, while a shorter interval would wake the runtime during
/// every fast query for no benefit.
const CANCEL_POLL: std::time::Duration = std::time::Duration::from_millis(50);

/// Run `fut` to completion unless `ctx` says to stop first.
///
/// **What this genuinely buys, and what it does not.** Returning early drops `fut`, which drops
/// the DataFusion `RecordBatchStream` and with it the physical plan — so the scan stops pulling
/// and the operators are torn down. That is real cancellation of the pipeline, and it is
/// strictly more than the previous behaviour, which was none: a `block_on(collect())` ran to
/// completion no matter who had stopped waiting. What it does *not* promise is that every task
/// an operator spawned is dead the instant this returns; that is the operator's business, and
/// DataFusion's own `SpawnedTask` aborts on drop but a future operator need not. So: the query
/// is abandoned and its resources are released on the normal path, rather than "no work
/// continues, guaranteed".
///
/// A [`RequestContext::detached`] context skips the machinery entirely — no timer, no `select!`,
/// no extra wakeups — because it can never fire.
async fn guarded<T>(
    ctx: &RequestContext,
    fut: impl std::future::Future<Output = Result<T>>,
) -> Result<T> {
    if !ctx.is_bounded() {
        return fut.await;
    }
    // A deadline that has already passed must not start the query at all.
    ctx.check()?;
    tokio::pin!(fut);
    loop {
        tokio::select! {
            // Biased so a ready result always wins the race against the timer: the query
            // finishing is the outcome we want, and polling it first means a fast query never
            // pays for the watchdog.
            biased;
            done = &mut fut => return done,
            _ = tokio::time::sleep(CANCEL_POLL) => ctx.check()?,
        }
    }
}

/// A query's DataFusion error as this engine's. An error a table's reader raised under the query
/// keeps its own kind ([`planned::read_error`]); any other is the query's.
fn query_error(e: datafusion::error::DataFusionError) -> EngineError {
    if let Some(read) = planned::read_error(&e) {
        return read;
    }
    EngineError::Query(e.to_string())
}

/// DataFusion-backed engine. Reads run on the shared static [`runtime`] via `block_on`, so callers
/// use the same synchronous [`Engine`] API as the local engine (no `async` leaks across the seam).
pub struct DataFusionEngine {
    /// The identity this engine's remote (`s3://`, `gs://`, `az://`) reads fall back to when the
    /// *call* names none.
    ///
    /// This field used to be the identity, and the reasoning for that — "a field rather than a
    /// per-call argument because [`Engine`] is a stable object-safe trait shared by every backend
    /// and must not grow a cloud-specific parameter" — is why the per-call channel is one neutral
    /// [`RequestContext`] instead of a cloud-shaped argument. Identity now travels on it; see
    /// [`crate::context`] for the configuration-vs-identity rule that admits it.
    ///
    /// What is left here is a **default** for the single-identity case: [`Self::new`] sets
    /// `Some(from_env())`, which is what every existing caller gets. `None` is *no ambient
    /// default* — see [`Self::without_ambient_identity`], which is how a shared multi-tenant
    /// engine is built.
    #[cfg(feature = "object-store")]
    default_store_options: Option<crate::objstore::StoreOptions>,
    /// The catalogs a `catalog://` table is read through, handed to the local reader that loads
    /// it. The process's unless [`Self::with_catalogs`] says otherwise.
    #[cfg(feature = "catalog")]
    catalogs: std::sync::Arc<crate::catalog::Catalogs>,
    /// What one query may hold and where it spills, if not the process's ([`sql_memory`]).
    memory: Option<SqlMemory>,
}

impl DataFusionEngine {
    pub fn new() -> Self {
        // Touch the runtime so it is built eagerly (a bad build surfaces here, not mid-request).
        let _ = runtime();
        Self {
            #[cfg(feature = "object-store")]
            default_store_options: Some(crate::objstore::StoreOptions::from_env()),
            #[cfg(feature = "catalog")]
            catalogs: crate::catalog::Catalogs::configured(),
            memory: None,
        }
    }

    /// This engine, each query holding at most `memory` rather than the process's [`sql_memory`].
    pub fn with_sql_memory(mut self, memory: SqlMemory) -> Self {
        self.memory = Some(memory);
        self
    }

    /// What one query may hold and where it spills.
    fn memory(&self) -> SqlMemory {
        self.memory.clone().unwrap_or_else(sql_memory)
    }

    /// This engine, reading `catalog://` tables through `catalogs` rather than the process's.
    #[cfg(feature = "catalog")]
    pub fn with_catalogs(mut self, catalogs: std::sync::Arc<crate::catalog::Catalogs>) -> Self {
        self.catalogs = catalogs;
        self
    }

    /// An engine that falls back to `options` rather than to the environment when a call names no
    /// identity of its own.
    ///
    /// Prefer [`RequestContext::with_store_options`] for a per-caller identity — that is what lets
    /// one warm engine serve many tenants, and it is what the paid plane now does. This remains
    /// right for a process that reads as exactly one principal for its whole life.
    #[cfg(feature = "object-store")]
    pub fn with_store_options(options: crate::objstore::StoreOptions) -> Self {
        let _ = runtime();
        Self {
            default_store_options: Some(options),
            #[cfg(feature = "catalog")]
            catalogs: crate::catalog::Catalogs::configured(),
            memory: None,
        }
    }

    /// An engine with **no** ambient identity: a remote read is served only under an identity the
    /// [`RequestContext`] carries, and refused otherwise.
    ///
    /// The correct constructor for a shared, multi-tenant engine, and the reason one can now be
    /// shared at all. Defaulting to the environment instead would turn any bug that drops a
    /// tenant's vended credential into a successful read performed as the plane — the single
    /// outcome the credential seam exists to prevent.
    #[cfg(feature = "object-store")]
    pub fn without_ambient_identity() -> Self {
        let _ = runtime();
        Self {
            default_store_options: None,
            #[cfg(feature = "catalog")]
            catalogs: crate::catalog::Catalogs::configured(),
            memory: None,
        }
    }

    /// The fallback store configuration, if this engine has one. `None` means every remote read
    /// must bring its own identity.
    #[cfg(feature = "object-store")]
    pub fn default_store_options(&self) -> Option<&crate::objstore::StoreOptions> {
        self.default_store_options.as_ref()
    }

    /// The identity a remote read of `uri` runs under: the call's, else this engine's default,
    /// else a refusal. The twin of `LocalReaderEngine::identity`, and deliberately the same
    /// precedence — a query that registers one table through DataFusion and another through the
    /// local reader must resolve both the same way or it reads halves of itself as two principals.
    #[cfg(feature = "object-store")]
    fn identity<'a>(
        &'a self,
        ctx: &'a RequestContext,
        uri: &str,
    ) -> Result<&'a crate::objstore::StoreOptions> {
        if let Some(opts) = ctx.store_options() {
            return Ok(opts);
        }
        self.default_store_options.as_ref().ok_or_else(|| {
            EngineError::Forbidden(format!(
                "no credential identity for object-store read of `{uri}`: the request context \
                 carried none and this engine has no ambient default. Refusing rather than \
                 reading as the host process"
            ))
        })
    }

    /// Teach `ctx` how to reach the object store behind `path`, if `path` is a remote URI.
    ///
    /// A bare `SessionContext` knows only the local filesystem: `register_parquet("s3://…")`
    /// against one fails with "No suitable object store found for s3://…" before a single byte is
    /// fetched, which is why SQL over a bucket did not work at all. DataFusion resolves stores
    /// through a registry keyed by scheme+authority, so the fix is to put the store there first.
    ///
    /// The store comes from [`crate::objstore::store_for_url`] — the *same* builder, and the same
    /// [`crate::objstore::StoreOptions`], that every non-SQL read goes through. That is the point:
    /// a per-caller credential configured once reaches the SQL planner and the local reader
    /// identically, instead of SQL quietly keeping a second, ambient credential path.
    #[cfg(feature = "object-store")]
    fn register_remote_store(
        &self,
        ctx: &RequestContext,
        session: &SessionContext,
        path: &str,
    ) -> Result<()> {
        if !crate::source::is_object_uri(path) {
            return Ok(());
        }
        let url = url::Url::parse(path).map_err(|e| {
            EngineError::Query(format!("not a valid object-store URL `{path}`: {e}"))
        })?;
        let store = crate::objstore::store_for_url(path, self.identity(ctx, path)?)?;
        // Keyed on scheme + authority by DataFusion, so one registration serves every object in
        // the bucket; re-registering the same bucket replaces the entry, which is what a
        // re-registration with different options should do.
        session.register_object_store(&url, store);
        Ok(())
    }

    /// The object a streamed table reads from, looked up (a `HEAD`) under the same identity as every
    /// other remote read of this engine's: its version is fixed here, and every pass of a query
    /// asks for that version.
    #[cfg(feature = "object-store")]
    fn remote_object(
        &self,
        ctx: &RequestContext,
        source: &Source,
    ) -> Result<Arc<dyn RemoteObject>> {
        let uri = source.path.to_string_lossy();
        let opts = self.identity(ctx, uri.as_ref())?;
        Ok(Arc::new(crate::objstore::object_with(&uri, opts)?))
    }

    /// Whether DataFusion's own reader reads `source` as `reader` does: asked of the file, or of
    /// the object (its first bytes, in one request). A directory is a dataset DataFusion lists
    /// itself.
    fn reads_natively(
        &self,
        ctx: &RequestContext,
        source: &Source,
        reader: &dyn FormatReader,
    ) -> Result<bool> {
        if source.is_remote() {
            let object = self.remote_object(ctx, source)?;
            return reader.reads_natively(Input::Object(object.as_ref()));
        }
        if !source.path.is_file() {
            return Ok(true);
        }
        reader.reads_natively(Input::File(&source.path))
    }

    /// The types of every row of a delimited file, or object, as its reader has them. `None` of
    /// several files, which are for [`files_schema`].
    fn whole_schema(
        &self,
        ctx: &RequestContext,
        source: &Source,
        reader: &dyn FormatReader,
    ) -> Result<Option<SchemaRef>> {
        let local = self.local_reader();
        let opts = local.read_options(source);
        if source.is_remote() {
            let object = self.remote_object(ctx, source)?;
            let input = Input::Object(object.as_ref());
            return reader.whole_schema(ctx, input, &opts).map(Some);
        }
        if !source.path.is_file() {
            return Ok(None);
        }
        let input = Input::File(&source.path);
        reader.whole_schema(ctx, input, &opts).map(Some)
    }

    /// Without the `object-store` feature there is no store to look an object up in.
    #[cfg(not(feature = "object-store"))]
    fn remote_object(
        &self,
        _ctx: &RequestContext,
        _source: &Source,
    ) -> Result<Arc<dyn RemoteObject>> {
        Err(EngineError::missing_feature(
            "read an object-store URI",
            "object-store",
        ))
    }

    /// Without the `object-store` feature there is no store to register, so a remote URI gets the
    /// same targeted "rebuild with the feature" answer the local engine gives instead of
    /// DataFusion's opaque "No suitable object store found".
    #[cfg(not(feature = "object-store"))]
    fn register_remote_store(
        &self,
        _ctx: &RequestContext,
        _session: &SessionContext,
        path: &str,
    ) -> Result<()> {
        if crate::source::is_object_uri(path) {
            return Err(EngineError::missing_feature(
                "read an object-store URI",
                "object-store",
            ));
        }
        Ok(())
    }

    /// Register `table` on `session`. A streamed table joins `streams`, which notices when its
    /// file turns out wider than the schema it was registered with — see [`retrying`].
    fn register(
        &self,
        ctx: &RequestContext,
        session: &SessionContext,
        table: &NamedSource,
        streams: &Streams,
    ) -> Result<()> {
        // Refuse by the predicate `capabilities()` reports from, so the list a caller routes on
        // and the refusal it would get here cannot disagree.
        if !crate::engine::sql_registers(table.source.format) {
            return Err(EngineError::unsupported_format(table.source.format, "sql"));
        }
        // What this build cannot decompress, SQL refuses as the grid does.
        table.source.require_decodable()?;
        // A table in an archive is read in passes, as its member's inflated bytes: DataFusion
        // reads files by path.
        if let Some(member) = &table.source.member {
            let pass = crate::format::reader(table.source.format)
                .and_then(|reader| reader.passes())
                .ok_or_else(|| EngineError::unsupported_format(table.source.format, "sql"))?;
            let at = member_at(&table.source.path, member)?;
            streamed::register(ctx, session, table, pass, at, streams)?;
            return match table.source.flatten {
                Some(flatten) => self.flatten_view(ctx, session, &table.name, flatten),
                None => Ok(()),
            };
        }
        let reader = crate::format::reader(table.source.format);
        let mut support = reader.map(|reader| reader.sql(table.source.codec));
        // A delimited file in another dialect than its format's — `;`-separated, say — is read in
        // passes through the grid's reader, which reads it as it is: DataFusion's would split it
        // on the format's own delimiter.
        if let (Some(SqlSupport::Native), Some(reader)) = (support, reader) {
            if !self.reads_natively(ctx, &table.source, reader)? {
                support = reader.passes().map(SqlSupport::Streamed);
            }
        }
        if let Some(SqlSupport::Streamed(pass)) = support {
            let at = match table.source.codec {
                // Decompressed as each pass reads it, under the same cap as the grid's reads: a
                // pass that goes past it fails the query as `TooLarge` ([`retrying`]).
                Some(codec) => {
                    let stored = if table.source.is_remote() {
                        Stored::Object(self.remote_object(ctx, &table.source)?)
                    } else {
                        Stored::File(table.source.path.clone())
                    };
                    At::Decompressed(Arc::new(Decompressed::new(
                        stored,
                        codec,
                        crate::source::max_decompressed(),
                    )?))
                }
                None if table.source.is_remote() => {
                    At::Object(self.remote_object(ctx, &table.source)?)
                }
                None => At::File(table.source.path.clone()),
            };
            streamed::register(ctx, session, table, pass, at, streams)?;
            return match table.source.flatten {
                Some(flatten) => self.flatten_view(ctx, session, &table.name, flatten),
                None => Ok(()),
            };
        }
        // DataFusion's register_csv validates the path against CsvReadOptions.file_extension
        // (default ".csv") and rejects anything else — a `.tsv` (or `--format tsv` over any name)
        // errors with "File path '...' does not match the expected extension '.csv'". Tell it the
        // file's real extension so the delimiter-driven reader accepts it. An extensionless path
        // gets "" (ends_with("") is always true → no gate), which is what we want for an explicit
        // single file.
        // An Iceberg table — on this machine, in a store or behind a catalog, a DuckLake's
        // included — is planned once through the local engine, as the grid plans it, and read a
        // data file at a time as each query asks (`planned`). Lakeleto's reader rather than
        // `iceberg-datafusion`'s: that one reads through its own object-store clients, not as the
        // call's identity or with a catalog's vended credentials; `--root` is checked by planning
        // the table with this reader; and it cannot plan a DuckLake.
        #[cfg(feature = "iceberg")]
        if matches!(table.source.format, Format::Iceberg) {
            let planned = self.local_reader().plan_iceberg(ctx, &table.source)?;
            planned::register(session, table, Arc::new(planned), ctx)?;
            return match table.source.flatten {
                Some(flatten) => self.flatten_view(ctx, session, &table.name, flatten),
                None => Ok(()),
            };
        }
        // A Delta table likewise, on this machine or in a store: planned once by replaying its log,
        // as the grid plans it, and read a data file at a time (`planned`).
        #[cfg(feature = "delta")]
        if matches!(table.source.format, Format::Delta) {
            let planned = self.local_reader().plan_delta(ctx, &table.source)?;
            planned::register(session, table, Arc::new(planned), ctx)?;
            return match table.source.flatten {
                Some(flatten) => self.flatten_view(ctx, session, &table.name, flatten),
                None => Ok(()),
            };
        }
        // A directory of Parquet files on this machine likewise: laid out once, as the grid lays
        // it out — its files listed, the union of their columns read from their footers, the
        // `key=value` directories each sits under as text columns after them — and read a data
        // file at a time (`planned`). Not DataFusion's listing table: that one opens each file by
        // path, not confined to `--root` as it is opened, and takes partition columns only from a
        // directory laid out to the same depth throughout.
        if crate::engine::local::is_parquet_dataset(&table.source) {
            let planned = self.local_reader().plan_dataset(ctx, &table.source)?;
            planned::register(session, table, Arc::new(planned), ctx)?;
            return match table.source.flatten {
                Some(flatten) => self.flatten_view(ctx, session, &table.name, flatten),
                None => Ok(()),
            };
        }
        let path = if table.source.is_remote() {
            table.source.path.to_string_lossy().into_owned()
        } else {
            if table.source.path.is_dir() {
                crate::source::untangled(&table.source.path)?;
            }
            datafusion_local(ctx, &table.source.path)?
        };
        // Must precede the register_* call below: DataFusion resolves the store while *listing*
        // the URL, so a registry that does not yet know the bucket fails the registration itself.
        self.register_remote_store(ctx, session, &path)?;
        // One file is read whatever it is called: under a root it has the name that a link to it
        // resolved to, and DataFusion looks for its extension in that name and in the URL of it,
        // which write a space each in its own way. A folder, a pattern or a prefix in a store is of
        // files of which those with the extension it is asked for by are read, and of Parquet only
        // `.parquet`.
        let one = !table.source.is_remote() && table.source.path.is_file();
        let ext = match table.source.path.extension() {
            Some(ext) if !one => format!(".{}", ext.to_string_lossy()),
            _ => String::new(),
        };
        let delimited = matches!(table.source.format, Format::Csv | Format::Tsv);
        let delimiter = table.source.format.delimiter();
        let whole = match reader {
            Some(reader) if streams.is_whole() && delimited => {
                match self.whole_schema(ctx, &table.source, reader)? {
                    None => files_schema(ctx, session, &path, &ext, delimiter, usize::MAX)?,
                    found => found,
                }
            }
            _ => None,
        };
        // What a store has would be read in full twice to know.
        let uncut = delimited
            && (table.source.is_remote() || quoted_break(ctx, session, &path, &ext, delimiter)?);
        // Registration lists the table's files, which for a wide prefix is itself real I/O —
        // so it is guarded too, not just the query that follows.
        let register = |schema: Option<&Schema>| {
            runtime().block_on(guarded(ctx, async {
                match table.source.format {
                    Format::Parquet => {
                        let options = if one {
                            ParquetReadOptions::default().file_extension(&ext)
                        } else {
                            ParquetReadOptions::default()
                        };
                        parquet_files::register(session, &table.name, &path, options).await
                    }
                    // Never compressed here: a compressed file is read in passes, above.
                    Format::Csv | Format::Tsv => session
                        .register_csv(
                            &table.name,
                            &path,
                            CsvReadOptions {
                                schema,
                                newlines_in_values: uncut,
                                ..CsvReadOptions::default()
                            }
                            .delimiter(delimiter)
                            .file_extension(&ext),
                        )
                        .await
                        .map_err(|e| EngineError::Query(e.to_string())),
                    // DataFusion's own reader, which reads the file framing and the stream framing.
                    Format::Arrow => session
                        .register_arrow(
                            &table.name,
                            &path,
                            ArrowReadOptions {
                                file_extension: &ext,
                                ..ArrowReadOptions::default()
                            },
                        )
                        .await
                        .map_err(|e| EngineError::Query(e.to_string())),
                    other => Err(EngineError::unsupported_format(other, "sql")),
                }
            }))
        };
        if let Err(refused) = register(whole.as_deref()) {
            // DataFusion infers a delimited file's types in parts, and the store it has them from can cut a
            // row in two at a line break inside quotes (object_store 0.13). The grid's reader does not, and
            // says at which line of the file a row is of another length.
            let cut =
                matches!(&refused, EngineError::Query(why) if why.contains("unequal lengths"));
            if !(cut && delimited && whole.is_none()) {
                return Err(refused);
            }
            let rows = DEFAULT_SCHEMA_INFER_MAX_RECORD;
            let found = if table.source.is_remote() {
                let object = self.remote_object(ctx, &table.source)?;
                let text = until_cancelled(ctx, object.open(None)?);
                CSV.infer_from(text, rows, delimiter).map(Some)
            } else {
                files_schema(ctx, session, &path, &ext, delimiter, rows)
            };
            ctx.check()?;
            let found =
                found.map_err(|e| EngineError::Query(format!("table `{}`: {e}", table.name)))?;
            register(found.as_deref())?;
        }
        if one && table.source.format == Format::Parquet {
            let open = || crate::confine::open(ctx.root(), &table.source.path);
            if runtime().block_on(parquet_files::misses(session, &table.name, open))? {
                let query =
                    |e: datafusion::error::DataFusionError| EngineError::Query(e.to_string());
                session.deregister_table(&table.name).map_err(query)?;
                let planned = self.local_reader().plan_file(ctx, &table.source)?;
                planned::register(session, table, Arc::new(planned), ctx)?;
            }
        }
        match table.source.flatten {
            Some(flatten) => self.flatten_view(ctx, session, &table.name, flatten),
            None => Ok(()),
        }
    }

    /// Swap table `name` for a view of it with its struct columns flattened: the columns, names
    /// and nulls [`leaves`] gives every engine, as a projection DataFusion plans — so the table
    /// still streams, and a grid sort or filter still runs over all of it rather than a window.
    fn flatten_view(
        &self,
        ctx: &RequestContext,
        session: &SessionContext,
        name: &str,
        flatten: Flatten,
    ) -> Result<()> {
        runtime().block_on(guarded(ctx, async {
            let query = |e: datafusion::error::DataFusionError| EngineError::Query(e.to_string());
            let table = session.table(name).await.map_err(query)?;
            let schema = table.schema().as_arrow().clone();
            let columns = leaves(&schema, flatten)?;
            if columns.iter().all(|c| c.path.len() == 1) {
                return Ok(()); // no struct to spread
            }
            let columns = columns
                .iter()
                .map(leaf_expr)
                .collect::<datafusion::error::Result<Vec<_>>>()
                .map_err(query)?;
            let view = table.select(columns).map_err(query)?.into_view();
            session.deregister_table(name).map_err(query)?;
            session.register_table(name, view).map_err(query)?;
            Ok(())
        }))
    }

    /// The local reader this engine reads a table format with (Iceberg, Delta, a Parquet
    /// directory), under this engine's identity fallback and catalogs.
    fn local_reader(&self) -> crate::engine::local::LocalReaderEngine {
        // Hand this engine's FALLBACK down, `None` included. The caller's own identity already
        // reaches the local reader on `ctx`, so this is only about what happens when the call
        // named none — and the two engines have to agree on that, or a query joining a Parquet
        // table (registered through DataFusion) to an Iceberg one could resolve its two halves as
        // two different principals. Passing the default through, rather than letting
        // `LocalReaderEngine::default()` reinstate the environment, is what keeps them equal:
        // a plane engine built with no ambient identity must not acquire one here.
        #[cfg(feature = "object-store")]
        let local = match &self.default_store_options {
            Some(opts) => {
                crate::engine::local::LocalReaderEngine::default().with_store_options(opts.clone())
            }
            // Spelled out rather than defaulted: `LocalReaderEngine::default()` would reinstate
            // the environment here, and an engine built with no ambient identity must not acquire
            // one by being wrapped.
            None => crate::engine::local::LocalReaderEngine::default().without_ambient_identity(),
        };
        #[cfg(not(feature = "object-store"))]
        let local = crate::engine::local::LocalReaderEngine::default();
        #[cfg(feature = "catalog")]
        let local = local.with_catalogs(self.catalogs.clone());
        local
    }

    /// Register a single source as table `t` for the schema/head/profile helpers.
    fn session_for(
        &self,
        ctx: &RequestContext,
        source: &Source,
        streams: &Streams,
    ) -> Result<SessionContext> {
        let session = streams.session(&self.memory())?;
        self.register(
            ctx,
            &session,
            &NamedSource {
                name: "t".to_string(),
                source: source.clone(),
            },
            streams,
        )?;
        Ok(session)
    }

    /// A session with every one of `tables` registered.
    fn session_with(
        &self,
        ctx: &RequestContext,
        tables: &[NamedSource],
        streams: &Streams,
    ) -> Result<SessionContext> {
        let session = streams.session(&self.memory())?;
        for t in tables {
            self.register(ctx, &session, t, streams)?;
        }
        Ok(session)
    }

    /// A sorted window every run agrees on: rows by key, and rows with equal keys in the order the
    /// source holds them.
    ///
    /// The parallel plan cannot give that by itself. Its partitions' TopKs share one strict
    /// threshold filter, so which of several equal keys survive depends on which partition got
    /// there first; its merge breaks ties round-robin by poll count; and even one TopK orders equal
    /// keys its own way for each LIMIT, so a page two could repeat page one.
    ///
    /// A CSV or TSV is sorted by key and then by each row's place in the file, which its scan
    /// numbers as it reads ([`Positioned`]). No two rows share both, so the parallel plan has one
    /// right answer, in one pass whether or not a tie touches the window.
    ///
    /// Any other table is asked of the parallel plan first, for one row either side of the window.
    /// When no two adjacent keys in what comes back are equal, every row in the window holds a key
    /// no other row has, so it is the only right answer — and a sort by a column of distinct values
    /// (an id, a timestamp) stays as fast as it was. Only when a tie touches the window is it read
    /// again on one partition, ties broken by a row number taken in the source's order. Measured on
    /// 5 million rows and 4 cores, that second read cost ~1 s on a 146 MB CSV, when a CSV was read
    /// this way, and ~0.5 s on Parquet, which loses the TopK's pruning to the row number — as it
    /// would on every sort, tied or not, were its rows numbered ([`sorts_in_file_order`]).
    ///
    /// A `streamed` table skips the probe. Each read of it decodes the whole file on one thread,
    /// so the probe is a pass of its own that a tie would add to, rather than a parallel scan
    /// cheaper than the read on one partition.
    ///
    /// A window of any table that reaches past [`deep::DEEP`] rows is read in two passes instead,
    /// which keep a sample of the rows and a band around the window rather than every row up to
    /// its end ([`deep`]). They sort by the same key and place: the place a listing table's scan
    /// numbers on the parallel plan, or the one `row_number()` gives any other table's rows on one
    /// partition ([`Numbering`]). If `spill`, the first pass writes the rows it reads to disk and
    /// the second reads them back, rather than reading the table again: a streamed table's, which
    /// would decode its file again, and a CSV or TSV object's, which would download it again.
    ///
    /// Each read but a probe counts the rows that match, and says how many beside the window: the
    /// two passes in the first of them, a read in one pass by its TopK, which takes in every row
    /// that matches to keep the best of them, as its plan reports ([`rows_into_topk`]). A probe's
    /// TopK may take in fewer, as a Parquet scan under it skips row groups by the threshold it
    /// hands down.
    #[allow(clippy::too_many_arguments)]
    fn sorted_window(
        &self,
        ctx: &RequestContext,
        session: &SessionContext,
        columns: &[String],
        where_sql: &str,
        sort: &SortSpec,
        spec: &ScanSpec,
        read: SortedRead,
        spill: bool,
    ) -> Result<(RowBatch, Option<usize>)> {
        let taken = self.column_names(ctx, session)?;
        let key = quote_ident(&sort.column);
        let order = deep::order_sql(sort.descending);
        let numbering = deep::is_deep(spec.offset, spec.limit)
            .then(|| self.numbering(ctx, session))
            .transpose()?;
        let position = unused_name(&taken, "position");
        if read == SortedRead::InFileOrder || numbering == Some(Numbering::AsRead) {
            self.register_positioned(ctx, session, &position)?;
        }
        let position = quote_ident(&position);
        if let Some(numbering) = numbering {
            let key_alias = quote_ident(&unused_name(&taken, "key"));
            let numbered = match numbering {
                Numbering::AsRead => format!("{POSITIONED}{where_sql}"),
                Numbering::OnOnePartition => {
                    self.one_partition(ctx, session)?;
                    format!("(SELECT *, row_number() OVER () AS {position} FROM t{where_sql})")
                }
            };
            let keyed = format!("{key} AS {key_alias}, {position} FROM {numbered}");
            let band = format!("SELECT {}, {keyed}", select_list(columns));
            let found = wait_for(
                &band,
                guarded(
                    ctx,
                    deep::window(
                        session,
                        &format!("SELECT {keyed}"),
                        &band,
                        columns.len(),
                        sort.descending,
                        spec.offset,
                        spec.limit,
                        deep::SAMPLE,
                        spill,
                    ),
                ),
            )?;
            if let Some((window, matched)) = found {
                return Ok((window, Some(matched)));
            }
        }
        if read == SortedRead::InFileOrder {
            return self.collect_counted(
                ctx,
                session,
                &format!(
                    "SELECT {} FROM {POSITIONED}{where_sql} ORDER BY {key} {order}, {position} \
                     LIMIT {} OFFSET {}",
                    select_list(columns),
                    spec.limit,
                    spec.offset
                ),
            );
        }
        if read == SortedRead::Probed {
            let lead = spec.offset.min(1);
            let key_alias = unused_name(&taken, "key");
            let probe = self.collect_sql(
                ctx,
                session,
                &format!(
                    "SELECT {}, {key} AS {} FROM t{where_sql} ORDER BY {key} {order} LIMIT {} \
                     OFFSET {}",
                    select_list(columns),
                    quote_ident(&key_alias),
                    spec.limit + lead + 1,
                    spec.offset - lead
                ),
            )?;
            if let Some(window) = untied_window(probe, &key_alias, lead, spec.limit, columns.len())?
            {
                return Ok((window, None));
            }
        }
        self.one_partition(ctx, session)?;
        let row = quote_ident(&unused_name(&taken, "row"));
        self.collect_counted(
            ctx,
            session,
            &format!(
                "SELECT {} FROM (SELECT *, row_number() OVER () AS {row} FROM t{where_sql}) \
                 ORDER BY {key} {order}, {row} LIMIT {} OFFSET {}",
                select_list(columns),
                spec.limit,
                spec.offset
            ),
        )
    }

    /// How a deep window over table `t` numbers its rows ([`Numbering`]): as read, if `t` is a
    /// listing table, and on one partition if not.
    fn numbering(&self, ctx: &RequestContext, session: &SessionContext) -> Result<Numbering> {
        runtime().block_on(guarded(ctx, async {
            let table = session
                .table_provider("t")
                .await
                .map_err(|e| EngineError::Query(e.to_string()))?;
            Ok(if table.is::<ListingTable>() {
                Numbering::AsRead
            } else {
                Numbering::OnOnePartition
            })
        }))
    }

    /// Register table `t` again as [`POSITIONED`], with each row's place in the source in a column
    /// called `name` that none of its own is ([`Positioned`]).
    fn register_positioned(
        &self,
        ctx: &RequestContext,
        session: &SessionContext,
        name: &str,
    ) -> Result<()> {
        runtime().block_on(guarded(ctx, async {
            let query = |e: datafusion::error::DataFusionError| EngineError::Query(e.to_string());
            let table = session.table_provider("t").await.map_err(query)?;
            session
                .register_table(POSITIONED, Arc::new(Positioned::new(table, name)))
                .map_err(query)?;
            Ok(())
        }))
    }

    /// Plan the rest of `session`'s queries on one partition, so a scan reads the source in its own
    /// order. The tables stay registered: nothing is read twice to get here.
    fn one_partition(&self, ctx: &RequestContext, session: &SessionContext) -> Result<()> {
        self.collect_sql(
            ctx,
            session,
            "SET datafusion.execution.target_partitions = 1",
        )?;
        Ok(())
    }

    /// The column names of table `t`, in order.
    fn column_names(&self, ctx: &RequestContext, session: &SessionContext) -> Result<Vec<String>> {
        runtime().block_on(guarded(ctx, async {
            let table = session
                .table("t")
                .await
                .map_err(|e| EngineError::Query(e.to_string()))?;
            Ok(table
                .schema()
                .fields()
                .iter()
                .map(|f| f.name().clone())
                .collect())
        }))
    }

    fn collect_sql(
        &self,
        ctx: &RequestContext,
        session: &SessionContext,
        sql: &str,
    ) -> Result<RowBatch> {
        let rows = guarded(ctx, async {
            let (schema, plan, task) = physical(session, sql, None).await?;
            let batches = datafusion::physical_plan::collect(plan, task)
                .await
                .map_err(query_error)?;
            Ok(RowBatch { schema, batches })
        });
        wait_for(sql, rows)
    }

    /// [`Self::collect_sql`] for a query that ends in a TopK, with how many rows the TopK took in
    /// ([`rows_into_topk`]).
    fn collect_counted(
        &self,
        ctx: &RequestContext,
        session: &SessionContext,
        sql: &str,
    ) -> Result<(RowBatch, Option<usize>)> {
        let rows = guarded(ctx, async {
            let (schema, plan, task) = physical(session, sql, None).await?;
            let batches = datafusion::physical_plan::collect(plan.clone(), task)
                .await
                .map_err(query_error)?;
            Ok((RowBatch { schema, batches }, rows_into_topk(&plan)))
        });
        wait_for(sql, rows)
    }
}

impl Default for DataFusionEngine {
    fn default() -> Self {
        Self::new()
    }
}

impl Engine for DataFusionEngine {
    fn name(&self) -> &str {
        "sql"
    }

    /// An Iceberg, a DuckLake or a Delta table's, planned and read as [`Self::register`] has it
    /// planned and read. A flattened one is a view, which has no files.
    #[cfg(any(feature = "iceberg", feature = "delta"))]
    fn file_sums(
        &self,
        ctx: &RequestContext,
        source: &Source,
        only: &[String],
        known: &super::KnownSums,
    ) -> Result<super::FileSums> {
        match source.format {
            #[cfg(feature = "iceberg")]
            Format::Iceberg if source.flatten.is_none() => by_file::sums(
                ctx,
                &self.local_reader().plan_iceberg(ctx, source)?,
                only,
                known,
            ),
            #[cfg(feature = "delta")]
            Format::Delta if source.flatten.is_none() => by_file::sums(
                ctx,
                &self.local_reader().plan_delta(ctx, source)?,
                only,
                known,
            ),
            _ => Err(EngineError::UnsupportedOperation {
                engine: self.name().to_string(),
                op: format!("take the checksum of {} by its files", source.display()),
                hint: "an Iceberg, Delta or DuckLake table, not flattened, has metadata that says \
                       what each of its files adds; of anything else every row is read, without \
                       `--state`"
                    .to_string(),
            }),
        }
    }

    /// A table format's metadata is the local reader's to describe: the same one this engine
    /// reads the format's rows with.
    fn metadata(
        &self,
        ctx: &RequestContext,
        source: &Source,
        at: Option<&crate::snapshot::SnapshotRef>,
    ) -> Result<crate::snapshot::TableMetadata> {
        self.local_reader().metadata(ctx, source, at)
    }

    /// The files this engine reads are the local reader's: it plans every table through it.
    fn files(&self, ctx: &RequestContext, source: &Source) -> Result<TableFiles> {
        self.local_reader().files(ctx, source)
    }

    fn capabilities(&self) -> Capabilities {
        Capabilities {
            engine: "sql (DataFusion)".to_string(),
            // Not `readable_formats()`: that is the local reader's set, and this one is what
            // `register` accepts — the list the API routes grid windows on. Today they coincide.
            formats: crate::engine::sql_readable_formats(),
            sql: true,
            profile: true,
            remote: false,
            // `scan` is overridden (WHERE / ORDER BY / LIMIT+OFFSET pushed into DataFusion), and
            // `stats` is built on it, so the caller's filters are applied, not dropped.
            scan: true,
            filtered_stats: true,
        }
    }

    fn schema(&self, ctx: &RequestContext, source: &Source) -> Result<TableSchema> {
        // Registering reads no rows, so nothing here can widen.
        let session = self.session_for(ctx, source, &Streams::default())?;
        let arrow_schema = runtime().block_on(guarded(ctx, async {
            let df = session
                .table("t")
                .await
                .map_err(|e| EngineError::Query(e.to_string()))?;
            Ok::<SchemaRef, EngineError>(Arc::new(df.schema().as_arrow().clone()))
        }))?;
        Ok(build_table_schema(source, self.name(), None, &arrow_schema))
    }

    fn preview(&self, ctx: &RequestContext, source: &Source, limit: usize) -> Result<RowBatch> {
        retrying(ctx, |streams| {
            let session = self.session_for(ctx, source, streams)?;
            let rb = self.collect_sql(ctx, &session, &format!("SELECT * FROM t LIMIT {limit}"))?;
            Ok(RowBatch {
                schema: rb.schema,
                batches: truncate_batches(rb.batches, limit),
            })
        })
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
        if scan_limit == 0 {
            // scan==0 is the "footer-stats, no scan" fast path — the renderer treats
            // `scanned_rows == 0` as exact footer-derived stats. The SQL engine has no footer
            // path, so `LIMIT 0` would render an empty scan as if it were an exact profile.
            return Err(EngineError::Query(
                "`--fast` footer-only profiling is not supported by the sql engine; drop \
                 `--fast` (or use the default local engine) to profile via a scan"
                    .to_string(),
            ));
        }
        let rb = retrying(ctx, |streams| {
            let session = self.session_for(ctx, source, streams)?;
            self.collect_sql(
                ctx,
                &session,
                &format!("SELECT * FROM t LIMIT {scan_limit}"),
            )
        })?;
        let scanned_rows = rb.num_rows() as u64;
        let columns = profile_columns_with(&rb.schema, &rb.batches, with)?;
        Ok(TableProfile {
            source: source.display(),
            engine: self.name().to_string(),
            row_count: None,
            scanned_rows,
            columns,
        })
    }

    fn query(&self, ctx: &RequestContext, sql: &str, tables: &[NamedSource]) -> Result<RowBatch> {
        // Lakeleto is an *explorer*: user SQL must never mutate. Reject anything that isn't a
        // read query (guard ported from module_62/src/sql.rs).
        ensure_read_only(sql)?;
        retrying(ctx, |streams| {
            let session = self.session_with(ctx, tables, streams)?;
            self.collect_sql(ctx, &session, sql)
        })
    }

    /// Bounded query with the cap pushed **into the plan** (`DataFrame::limit`), so a
    /// `SELECT *` over a huge table materializes at most `cap` rows instead of buffering the
    /// full result and trimming afterwards.
    fn query_capped(
        &self,
        ctx: &RequestContext,
        sql: &str,
        tables: &[NamedSource],
        cap: usize,
    ) -> Result<RowBatch> {
        ensure_read_only(sql)?;
        retrying(ctx, |streams| {
            let session = self.session_with(ctx, tables, streams)?;
            let rows = guarded(ctx, async {
                let (schema, plan, task) = physical(&session, sql, Some(cap)).await?;
                let batches = datafusion::physical_plan::collect(plan, task)
                    .await
                    .map_err(query_error)?;
                Ok(RowBatch { schema, batches })
            });
            wait_for(sql, rows)
        })
    }

    /// The plan is pulled a batch at a time ([`DataFusionEngine::open_stream`]).
    fn streams_incrementally(&self) -> bool {
        true
    }

    /// [`Engine::query_capped`] without buffering the answer — the real one, see [`RowStream`].
    ///
    /// The plan is built, the stream opened and its first batch pulled **synchronously**, before
    /// returning, so a bad query is an `Err` from this call rather than a surprise in the first
    /// `next()`. A caller that got `Ok` has a schema and a running plan. Pulling the first batch is
    /// also what lets a streamed table that widened its schema be planned again ([`retrying`]):
    /// until a batch has reached the caller, nothing would be handed over twice.
    ///
    /// Each `next()` then drives one batch under [`guarded`], which is what makes the deadline and
    /// the cancellation *better* here than on the buffered path rather than merely preserved: on
    /// `query_capped` the watchdog races one long `collect()`, so cancelling drops a result that
    /// was entirely unbuilt. Here everything already handed to the caller has been delivered, and
    /// stopping costs only the batch in flight. Streaming and cancellation are the same mechanism
    /// seen from two sides: both need the work to be divisible.
    ///
    /// The cap stays pushed into the plan (`DataFrame::limit`), so `SELECT *` over a huge table is
    /// bounded by the planner and not by the consumer remembering to stop pulling.
    fn query_stream(
        &self,
        ctx: &RequestContext,
        sql: &str,
        tables: &[NamedSource],
        cap: Option<usize>,
    ) -> Result<RowStream> {
        ensure_read_only(sql)?;
        retrying(ctx, |streams| {
            self.open_stream(ctx, sql, tables, cap, false, streams)
        })
    }

    fn every_row(
        &self,
        ctx: &RequestContext,
        source: &Source,
        only: &[String],
    ) -> Result<RowStream> {
        let table = NamedSource {
            name: "t".to_string(),
            source: source.clone(),
        };
        retrying_with(Streams::whole, ctx, |streams| {
            let session = self.session_with(ctx, std::slice::from_ref(&table), streams)?;
            let columns = runtime().block_on(guarded(ctx, async {
                let table = session.table("t").await;
                table.map_err(|e| EngineError::Query(e.to_string()))
            }))?;
            let names = named(columns.schema().as_arrow(), only)?;
            let sql = format!("SELECT {} FROM t", names.join(", "));
            Self::rows_in(ctx, session, &sql, None)
        })
    }

    /// [`Engine::query_stream`] planned on one partition ([`DataFusionEngine::one_partition`]):
    /// a file's rows front to back, and a table of several files one file after another, in the
    /// order its plan lists them (a directory's by path, an Iceberg or Delta table's by its
    /// metadata), so the order the grid shows them unsorted.
    fn query_stream_in_order(
        &self,
        ctx: &RequestContext,
        sql: &str,
        tables: &[NamedSource],
    ) -> Result<RowStream> {
        ensure_read_only(sql)?;
        retrying(ctx, |streams| {
            self.open_stream(ctx, sql, tables, None, true, streams)
        })
    }

    /// Grid scan with the filter/sort/window/projection **pushed into DataFusion** — WHERE,
    /// ORDER BY with LIMIT/OFFSET, and a `count(*)` for the exact match total. A sorted window
    /// holds only the rows up to its end (a TopK), or past [`deep::DEEP`] a sample and a band
    /// around it, never every row. Unlike the local engine this is *not* bounded by a working set,
    /// so sort/filter over files larger than `scan_cap` is correct and complete. (A free SQL
    /// query's sort with no LIMIT is DataFusion's external sort, which spills past `--sql-memory`:
    /// see `sql/memory.rs`.)
    fn scan(&self, ctx: &RequestContext, source: &Source, spec: &ScanSpec) -> Result<ScanResult> {
        retrying(ctx, |streams| self.scan_with(ctx, source, spec, streams))
    }

    /// Column statistics over the *filtered* view: the filters go through [`Engine::scan`] (a
    /// `WHERE` pushed into DataFusion), and the first `scan_limit` matching rows are profiled.
    /// `row_count` is the exact number of matching rows, from the scan's `count(*)`. With no
    /// filters this is [`Engine::profile`].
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
        if scan_limit == 0 {
            // The footer-only path cannot apply a filter, and the sql engine has none anyway.
            return Err(EngineError::Query(
                "filtered statistics need a scan; `scan=0` (footer-only) cannot apply a filter"
                    .to_string(),
            ));
        }
        let spec = ScanSpec {
            offset: 0,
            limit: scan_limit,
            sort: None,
            filters: filters.to_vec(),
            projection: None,
        };
        let res = self.scan(ctx, source, &spec)?;
        let columns = profile_columns(&res.batch.schema, &res.batch.batches)?;
        Ok(TableProfile {
            source: source.display(),
            engine: self.name().to_string(),
            row_count: res.total_known.then_some(res.matched_rows as u64),
            scanned_rows: res.batch.num_rows() as u64,
            columns,
        })
    }
}

impl DataFusionEngine {
    /// [`Engine::query_stream`] once: plan `sql` over `tables`, open its stream and pull the first
    /// batch — on one partition if `in_order` ([`Engine::query_stream_in_order`]).
    fn open_stream(
        &self,
        ctx: &RequestContext,
        sql: &str,
        tables: &[NamedSource],
        cap: Option<usize>,
        in_order: bool,
        streams: &Streams,
    ) -> Result<RowStream> {
        let session = self.session_with(ctx, tables, streams)?;
        if in_order {
            self.one_partition(ctx, &session)?;
        }
        Self::rows_in(ctx, session, sql, cap)
    }

    /// The rows of `sql` over the tables of `session`, at most `cap` of them, a batch at a time.
    fn rows_in(
        ctx: &RequestContext,
        session: SessionContext,
        sql: &str,
        cap: Option<usize>,
    ) -> Result<RowStream> {
        let opened = guarded(ctx, async {
            let (schema, plan, task) = physical(&session, sql, cap).await?;
            let stream = datafusion::physical_plan::execute_stream(plan, task)
                .map_err(|e| EngineError::Query(e.to_string()))?;
            Ok((schema, stream))
        });
        let (schema, stream) = wait_for(sql, opened)?;
        let mut stream = nesting::Deep::new(stream, nesting::stack_to_read(sql));
        let mut first = next_batch(ctx, &mut stream)?;

        // `session` is moved into the closure and kept alive for as long as the stream is pulled.
        // Dropping it at the end of this function would tear down the registered tables and the
        // runtime env the plan is still reading through — the plan holds what it needs, but the
        // object stores registered on the session's `RuntimeEnv` are reached *through* it, so an
        // `s3://` query would start failing partway. Holding it here is the lifetime the streaming
        // shape requires and the buffered one did not.
        let ctx = ctx.clone();
        let mut done = first.is_none();
        Ok(RowStream::new(
            schema,
            std::iter::from_fn(move || {
                if let Some(batch) = first.take() {
                    return Some(Ok(batch));
                }
                if done {
                    return None;
                }
                let _keep_session_alive = &session;
                match next_batch(&ctx, &mut stream) {
                    Ok(Some(b)) => Some(Ok(b)),
                    Ok(None) => {
                        done = true;
                        None
                    }
                    // One error, then the stream ends. Returning `Some(Err(..))` forever would make
                    // `for b in stream` an infinite loop on a failure — the kind of bug that only
                    // shows up under the conditions you least want an infinite loop in.
                    Err(e) => {
                        done = true;
                        Some(Err(e))
                    }
                }
            }),
        ))
    }

    /// [`Engine::scan`] once, over a table registered in `streams`.
    fn scan_with(
        &self,
        ctx: &RequestContext,
        source: &Source,
        spec: &ScanSpec,
        streams: &Streams,
    ) -> Result<ScanResult> {
        // The grid pages by re-running this query at a new OFFSET, which is only right if every run
        // puts every row in the same place — and DataFusion's parallel plan promises no order
        // beyond the ORDER BY. Unsorted, it delivers rows in whatever order its partitions finish;
        // sorted, it leaves ties to timing. Each window is pinned down below.
        let session = self.session_for(ctx, source, streams)?;
        let where_sql = build_where(&spec.filters);

        // A count has no order, so it keeps the parallel plan. A table read in passes is counted
        // while its window is read: each is a pass over the file on one thread, so side by side
        // the two take about as long as one. Sorted, it is counted by its window's own pass, which
        // numbers every row that matches — for an object in a store, a pass of the count's own
        // would download it twice. So is a sorted CSV or TSV, by the one pass that sorts it in
        // file order, which takes in every row that matches to keep the best of them; and a
        // window deep into any table, by the first of the two passes that read it ([`deep`]). Any
        // other table is counted first: its plan already spreads across every core, and two at
        // once measured slower than one after the other (a tied sort over a 146 MB CSV, 1.8 s
        // against 2.4 s).
        let read = if streams.any() {
            SortedRead::Streamed
        } else if sorts_in_file_order(source) {
            SortedRead::InFileOrder
        } else {
            SortedRead::Probed
        };
        let count_sql = format!("SELECT count(*) AS c FROM t{where_sql}");
        let count = match &spec.sort {
            Some(_) if read != SortedRead::Probed || deep::is_deep(spec.offset, spec.limit) => {
                Count::ByWindow
            }
            None if read == SortedRead::Streamed => {
                Count::Running(self.spawn_sql(ctx, &session, &count_sql)?)
            }
            _ => Count::Taken(self.collect_sql(ctx, &session, &count_sql)?),
        };

        let columns = match &spec.projection {
            Some(cols) if !cols.is_empty() => cols.clone(),
            _ => self.column_names(ctx, &session)?,
        };
        let (batch, counted) = match &spec.sort {
            // One partition reads the source in its own order.
            None => {
                self.one_partition(ctx, &session)?;
                let window = self.collect_sql(
                    ctx,
                    &session,
                    &format!(
                        "SELECT {} FROM t{where_sql} LIMIT {} OFFSET {}",
                        select_list(&columns),
                        spec.limit,
                        spec.offset
                    ),
                )?;
                (window, None)
            }
            Some(sort) => {
                let spill = read.keeps_first_pass(source);
                self.sorted_window(ctx, &session, &columns, &where_sql, sort, spec, read, spill)?
            }
        };
        let matched = match count {
            Count::Taken(rows) => count_value(&rows),
            Count::Running(running) => count_value(&running.join(ctx)?),
            // Passes whose plans do not say how many rows they took in are followed by a count.
            Count::ByWindow => match counted {
                Some(n) => n,
                None => count_value(&self.collect_sql(ctx, &session, &count_sql)?),
            },
        };
        Ok(ScanResult {
            batch,
            matched_rows: matched,
            total_known: true,
            scanned_rows: matched,
            bounded: false,
            offset: spec.offset,
        })
    }

    /// Plan `sql` on `session` and start it on the runtime, for [`Running::join`] to collect, so
    /// that another query can run meanwhile. It is planned before this returns, so a setting a
    /// later query changes ([`Self::one_partition`]) does not reach it.
    fn spawn_sql(
        &self,
        ctx: &RequestContext,
        session: &SessionContext,
        sql: &str,
    ) -> Result<Running> {
        let (schema, plan, task) = wait_for(sql, guarded(ctx, physical(session, sql, None)))?;
        let task = runtime().spawn(datafusion::physical_plan::collect(plan, task));
        Ok(Running { schema, task })
    }
}

/// A query running in the background ([`DataFusionEngine::spawn_sql`]). Dropped without being
/// joined — the query beside it failed, or its caller gave up — it is aborted, which drops its
/// plan and so stops any pass it was making.
struct Running {
    schema: SchemaRef,
    task: tokio::task::JoinHandle<datafusion::error::Result<Vec<RecordBatch>>>,
}

impl Running {
    /// Its rows, once it finishes, under `ctx`'s deadline and cancellation.
    fn join(mut self, ctx: &RequestContext) -> Result<RowBatch> {
        let batches = runtime().block_on(guarded(ctx, async {
            (&mut self.task)
                .await
                .map_err(|e| EngineError::Query(e.to_string()))?
                .map_err(query_error)
        }))?;
        Ok(RowBatch {
            schema: self.schema.clone(),
            batches,
        })
    }
}

impl Drop for Running {
    /// Abort the query if it is still running: nothing is left to read its rows.
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// How a sorted grid window over a table is read ([`DataFusionEngine::sorted_window`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SortedRead {
    /// In one parallel pass, by key and then by each row's place in the file: a CSV or TSV
    /// ([`sorts_in_file_order`]).
    InFileOrder,
    /// A parallel probe, then a read on one partition when a tie touches the window.
    Probed,
    /// A read on one partition alone: a streamed table is read a pass on one thread anyway.
    Streamed,
}

impl SortedRead {
    /// Whether a deep window over `source`, read this way, keeps what its first pass reads on disk
    /// for the second to read back, rather than reading the table twice ([`deep`]): where reading
    /// it again costs more. A streamed table's pass decodes its file on one thread, and a CSV or
    /// TSV object's downloads it. A local file's is a parallel read of a file the page cache
    /// holds, and a Parquet object's first pass downloads only the columns it sorts and filters by.
    fn keeps_first_pass(self, source: &Source) -> bool {
        self == SortedRead::Streamed || (self == SortedRead::InFileOrder && source.is_remote())
    }
}

/// How a deep window numbers table `t`'s rows in the source's order, for its two passes to break
/// ties by ([`deep`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Numbering {
    /// As the parallel scan reads them ([`Positioned`]): a listing table's — a CSV, TSV or Parquet
    /// file's — which DataFusion reads in order, a range at a time.
    AsRead,
    /// By `row_number()` on one partition, as a probe's tie is read: any other table's. A streamed
    /// table is read on one thread anyway. A view, as a flattened table is, may deal its rows out
    /// among partitions above the scan, before any numbering on top of it sees them; and a table
    /// read a data file at a time (`planned`) deals its files out among partitions in runs, so
    /// only one partition reads them all in the table's order.
    OnOnePartition,
}

/// A grid window's count of the rows that match it ([`DataFusionEngine::scan_with`]).
enum Count {
    /// Taken before the window was read.
    Taken(RowBatch),
    /// Running while the window is read.
    Running(Running),
    /// Taken by the sorted window's own passes, which see every row that matches
    /// ([`DataFusionEngine::sorted_window`]).
    ByWindow,
}

/// How many rows the TopK in `plan` took in, once `plan` has run, as the operator under it reports
/// sending them. A sort reads all it is sent, a TopK as much as a full sort, which is every row
/// that matches unless something under it dropped rows by the threshold a TopK hands down: a
/// Parquet scan under a probe does ([`sorts_in_file_order`]), but no window function or numbered
/// scan lets it past, so a read that numbers its rows takes in every one. `None` if the plan has
/// no sort — a sort by a key the filter holds to one value is planned away, and its read stops at
/// the window — or the operator under it does not report.
fn rows_into_topk(plan: &Arc<dyn ExecutionPlan>) -> Option<usize> {
    match plan.downcast_ref::<SortExec>() {
        Some(sort) => sort.input().metrics()?.output_rows(),
        None => plan.children().into_iter().find_map(rows_into_topk),
    }
}

/// Where SQL reads the table `member` of the archive at `archive` from.
#[cfg(feature = "zip")]
fn member_at(archive: &std::path::Path, member: &str) -> Result<At> {
    Ok(At::Member(Arc::new(
        crate::format::archive::Member::open_in(
            archive,
            member,
            crate::source::max_decompressed(),
        )?,
    )))
}

/// A build without `zip` has no table in an archive to read.
#[cfg(not(feature = "zip"))]
fn member_at(archive: &std::path::Path, _member: &str) -> Result<At> {
    Err(crate::format::archive::needs_zip(archive))
}

/// Whether a sorted window over `source` is read in file order: in one pass, by key and then by
/// each row's place in the file ([`Positioned`]). Numbering its rows keeps a TopK's threshold from
/// the scan, which a CSV or TSV scan has no use for anyway; a Parquet scan skips row groups by it,
/// so numbering would cost it that on every sort to save the pass only a tie needs. (A deep window
/// numbers a Parquet file's rows all the same: its two passes have no TopK — [`Numbering`].)
fn sorts_in_file_order(source: &Source) -> bool {
    matches!(source.format, Format::Csv | Format::Tsv | Format::Text)
}

/// `sql` planned on `session` as far as a physical plan — at most `cap` rows of it, if given — with
/// its output schema and the task context to run it in.
///
/// Split from running it because DataFusion checks a query's types while it plans it, after
/// [`SessionContext::sql`] has returned: a failure anywhere here is the query's planning, not its
/// rows, and is noted for a table it streams to be checked before the error is final
/// ([`streamed::planning_failed`]).
///
/// The schema is the physical plan's, the one its batches are built to. The DataFrame's own
/// schema is the plan before DataFusion coerces its types, so it can name a type no batch has:
/// `SELECT id FROM t UNION ALL SELECT 2.5` declares `id`'s type there, and every batch is
/// `Float64`. A writer that encodes batches against the declared schema (Parquet, Arrow IPC, a
/// new table) then refuses the result. What the two still differ in is nullability: a union's
/// column may be null when either side's can, while each side's batches say what that side says.
async fn physical(
    session: &SessionContext,
    sql: &str,
    cap: Option<usize>,
) -> Result<(SchemaRef, Arc<dyn ExecutionPlan>, Arc<TaskContext>)> {
    let unplanned = |e: datafusion::error::DataFusionError| {
        streamed::planning_failed(session, &e);
        EngineError::Query(e.to_string())
    };
    // What `SessionContext::sql` does, with a look at how deep the query nests before each step.
    let mut statements = nesting::parsed(sql)?;
    let (Some(statement), true) = (statements.pop_front(), statements.is_empty()) else {
        return Err(EngineError::Query("not one SQL statement".to_string()));
    };
    let plan = session.state().statement_to_plan(statement).await;
    let plan = nesting::measured(plan.map_err(unplanned)?)?;
    let mut df = session
        .execute_logical_plan(plan)
        .await
        .map_err(unplanned)?;
    // An EXPLAIN is a plan's description, whose rows its plan bounds, and DataFusion plans one
    // only at the root: a limit above it fails to plan.
    let explain = matches!(
        df.logical_plan(),
        datafusion::logical_expr::LogicalPlan::Explain(_)
    );
    if let (Some(cap), false) = (cap, explain) {
        df = df.limit(0, Some(cap)).map_err(unplanned)?;
    }
    let task = Arc::new(df.task_ctx());
    let plan = df.create_physical_plan().await.map_err(unplanned)?;
    Ok((plan.schema(), plan, task))
}

/// The next batch of `stream`, under `ctx`'s deadline and cancellation; `None` at its end.
fn next_batch(
    ctx: &RequestContext,
    stream: &mut nesting::Deep<SendableRecordBatchStream>,
) -> Result<Option<RecordBatch>> {
    stream.with(|stream| {
        runtime().block_on(guarded(ctx, async {
            match stream.next().await {
                Some(Ok(b)) => Ok(Some(b)),
                // Past `retrying`, which maps a refusal of memory for the rest of the query.
                Some(Err(e)) => Err(memory::or_out_of_memory(query_error(e))),
                None => Ok(None),
            }
        }))
    })
}

/// One flattened column as an expression over its top-level column — `user['geo']['lat']` — and
/// null wherever a struct above it is. `get_field` alone does not give that: it returns a child's
/// values as stored, and Arrow lets a null struct keep values in its children, which the local
/// engine (through `StructArray::flatten`) never shows.
fn leaf_expr(leaf: &Leaf<'_>) -> datafusion::error::Result<Expr> {
    let mut value = ident(leaf.path[0]);
    let mut parent_null: Option<Expr> = None;
    for (name, nullable) in leaf.path[1..].iter().zip(&leaf.nullable_parents) {
        if *nullable {
            let null = value.clone().is_null();
            parent_null = Some(match parent_null {
                Some(before) => before.or(null),
                None => null,
            });
        }
        value = get_field(value, *name);
    }
    let value = match parent_null {
        Some(null) => when(null, typed_null(leaf.field.data_type())).otherwise(value)?,
        None => value,
    };
    Ok(value.alias(leaf.field.name()))
}

/// A null of `data_type`, so both arms of a `CASE` agree on their type without coercion.
fn typed_null(data_type: &DataType) -> Expr {
    ScalarValue::try_from(data_type)
        .map(lit)
        .unwrap_or_else(|_| cast(lit(ScalarValue::Null), data_type.clone()))
}

/// The window out of a probe — `lead` rows before it, the window, then one row after — when no two
/// adjacent keys in the probe are equal, so every row in the window has a key of its own; `None`
/// when a tie touches the window, or its keys cannot be compared. `width` leading columns are the
/// window's; the key column after them is dropped.
fn untied_window(
    probe: RowBatch,
    key: &str,
    lead: usize,
    limit: usize,
    width: usize,
) -> Result<Option<RowBatch>> {
    let all = arrow_select::concat::concat_batches(&probe.schema, &probe.batches)
        .map_err(|e| EngineError::Query(e.to_string()))?;
    let Some(keys) = all.column_by_name(key) else {
        return Ok(None);
    };
    let Ok(cmp) = arrow_ord::ord::make_comparator(keys.as_ref(), keys.as_ref(), Default::default())
    else {
        return Ok(None);
    };
    if (1..all.num_rows()).any(|i| cmp(i - 1, i).is_eq()) {
        return Ok(None);
    }
    let start = lead.min(all.num_rows());
    let window = all
        .slice(start, limit.min(all.num_rows() - start))
        .project(&(0..width).collect::<Vec<_>>())
        .map_err(|e| EngineError::Query(e.to_string()))?;
    Ok(Some(RowBatch {
        schema: window.schema(),
        batches: vec![window],
    }))
}

/// `columns`, quoted, for a `SELECT`.
fn select_list(columns: &[String]) -> String {
    columns
        .iter()
        .map(|c| quote_ident(c))
        .collect::<Vec<_>>()
        .join(", ")
}

/// A column name for the scan's own use that none of `taken` has: `__lakeleto_{what}`, lengthened
/// until it is free.
fn unused_name(taken: &[String], what: &str) -> String {
    let mut name = format!("__lakeleto_{what}");
    while taken.contains(&name) {
        name.push('_');
    }
    name
}

/// The files that DataFusion lists at `path`, by name, and where they are. A folder gives them in any
/// order, which would tell what differs between two of them now one way round and now the other.
fn listed(
    ctx: &RequestContext,
    session: &SessionContext,
    path: &str,
    ext: &str,
) -> Result<(Arc<dyn ObjectStore>, Vec<ObjectMeta>)> {
    let query = |e: datafusion::error::DataFusionError| EngineError::Query(e.to_string());
    let state = session.state();
    let url = ListingTableUrl::parse(path).map_err(query)?;
    let store = state.runtime_env().object_store(&url).map_err(query)?;
    let mut files: Vec<ObjectMeta> = runtime().block_on(guarded(ctx, async {
        let files = url.list_all_files(&state, store.as_ref(), ext).await;
        files.map_err(query)?.try_collect().await.map_err(query)
    }))?;
    files.sort_by(|a, b| a.location.cmp(&b.location));
    Ok((store, files))
}

/// One of them, to be read through.
fn opened(
    ctx: &RequestContext,
    store: &dyn ObjectStore,
    file: &ObjectMeta,
) -> Result<std::fs::File> {
    let query = |e: datafusion::error::DataFusionError| EngineError::Query(e.to_string());
    let got = async { store.get(&file.location).await.map_err(|e| query(e.into())) };
    match runtime().block_on(guarded(ctx, got))?.payload {
        GetResultPayload::File(text, _) => Ok(text),
        // A prefix in a store is not read as one table of CSV files.
        _ => Err(EngineError::Query(format!(
            "{} is no file of this machine",
            file.location
        ))),
    }
}

/// Whether a value in the delimited files that DataFusion lists at `path` has a line break in its quotes, or
/// they are too small for it to matter. DataFusion shares files of 10 MB and more among the cores by
/// cutting them at line breaks, and would take that one for the end of a row.
fn quoted_break(
    ctx: &RequestContext,
    session: &SessionContext,
    path: &str,
    ext: &str,
    delimiter: u8,
) -> Result<bool> {
    /// A file as it was when it was looked through, which takes as long as reading it.
    type Seen = (String, u64, Option<i64>);
    static FOUND: Cache<(Vec<Seen>, u8), bool> = Cache::new();
    let (store, files) = listed(ctx, session, path, ext)?;
    let state = session.state();
    let cut_from = state.config_options().optimizer.repartition_file_min_size;
    if files.iter().map(|file| file.size).sum::<u64>() < cut_from as u64 {
        return Ok(true);
    }
    let version = |file: &ObjectMeta| {
        let modified = file.last_modified.timestamp_nanos_opt();
        (file.location.to_string(), file.size, modified)
    };
    let key = (files.iter().map(version).collect(), delimiter);
    if let Some(known) = FOUND.get(&key) {
        return Ok(known);
    }
    let mut found = false;
    for file in &files {
        let text = until_cancelled(ctx, opened(ctx, store.as_ref(), file)?);
        let one = breaks_in_quotes(text, delimiter);
        found = one.map_err(|e| ctx.check().err().unwrap_or(e.into()))?;
        if found {
            break;
        }
    }
    FOUND.put(key, found);
    Ok(found)
}

/// The types of the first `rows` rows of each of the delimited files that DataFusion lists at `path`: `None`
/// of no file.
///
/// The files must have the same columns in the same order. DataFusion takes the names of all of them
/// together and then a value by its place, so of `a,b` and `b,a` it gives one file's values the
/// other's names.
fn files_schema(
    ctx: &RequestContext,
    session: &SessionContext,
    path: &str,
    ext: &str,
    delimiter: u8,
    rows: usize,
) -> Result<Option<SchemaRef>> {
    let (store, files) = listed(ctx, session, path, ext)?;
    let mut whole: Option<(String, Vec<Field>)> = None;
    for file in files.into_iter().filter(|file| file.size > 0) {
        let name = file.location.filename().unwrap_or_default().to_string();
        // As a file by itself is read. DataFusion's own way takes a file in parts, and one whose parts have
        // times of other precisions for text.
        let text = until_cancelled(ctx, opened(ctx, store.as_ref(), &file)?);
        let schema = CSV.infer_from(text, rows, delimiter);
        let schema = schema.map_err(|e| ctx.check().err().unwrap_or(e))?;
        let Some((first, columns)) = &mut whole else {
            let columns = schema.fields().iter().map(|f| f.as_ref().clone());
            whole = Some((name, columns.collect()));
            continue;
        };
        let count = columns.len().max(schema.fields().len());
        for at in 0..count {
            let one = columns.get(at).map(|f| f.name().as_str());
            let other = schema.fields().get(at).map(|f| f.name().as_str());
            if one != other {
                let said = |name: Option<&str>| name.map_or("nothing".into(), |n| format!("`{n}`"));
                return Err(EngineError::Query(format!(
                    "the files are not of one table: column {} is {} in {first} and {} in {name}. \
                     Each needs the same columns in the same order",
                    at + 1,
                    said(one),
                    said(other)
                )));
            }
        }
        for (column, other) in columns.iter_mut().zip(schema.fields()) {
            let both = either(column.data_type(), other.data_type());
            *column = column.clone().with_data_type(both);
        }
    }
    Ok(whole.map(|(_, columns)| Arc::new(Schema::new(columns))))
}

/// The type of a CSV's column that has values of both, as it is for one file that has both.
fn either(one: &DataType, other: &DataType) -> DataType {
    use DataType::{Date32, Float64, Int64, Null, Timestamp, Utf8};
    let finer = |a: &TimeUnit, b: &TimeUnit| *a.max(b);
    match (one, other) {
        (a, b) if a == b => a.clone(),
        (Null, a) | (a, Null) => a.clone(),
        (Int64, Float64) | (Float64, Int64) => Float64,
        (Date32, Timestamp(unit, None)) | (Timestamp(unit, None), Date32) => Timestamp(*unit, None),
        (Timestamp(a, None), Timestamp(b, None)) => Timestamp(finer(a, b), None),
        _ => Utf8,
    }
}

/// The columns of `schema` that `only` names, quoted, or all of them when it names none. A column goes
/// by its name in any case, but where two differ in nothing else.
fn named(schema: &Schema, only: &[String]) -> Result<Vec<String>> {
    if only.is_empty() {
        return Ok(vec!["*".to_string()]);
    }
    let fields = || schema.fields().iter().map(|f| f.name());
    let one = |name: &String| {
        if let Some(it) = fields().find(|f| *f == name) {
            return Ok(quote_ident(it));
        }
        let mut alike = fields().filter(|f| folded(f) == folded(name));
        match (alike.next(), alike.next()) {
            (Some(it), None) => Ok(quote_ident(it)),
            (Some(a), Some(b)) => Err(EngineError::Query(format!(
                "the column `{name}` could be `{a}` or `{b}`"
            ))),
            (None, _) => Err(EngineError::Query(format!(
                "no column is named `{name}`; the table has {}",
                fields()
                    .map(|f| format!("`{f}`"))
                    .collect::<Vec<_>>()
                    .join(", ")
            ))),
        }
    };
    only.iter().map(one).collect()
}

/// `"ident"` with embedded quotes doubled — safe SQL identifier quoting.
fn quote_ident(s: &str) -> String {
    format!("\"{}\"", s.replace('"', "\"\""))
}

/// Escape the `LIKE` metacharacters in a filter value so it is matched **literally**, using
/// `esc` as the escape character.
///
/// The grid's filter box takes free text, and `%` and `_` are ordinary characters in it — a user
/// filtering a `discount` column for `50%` means those two characters, not "anything". Interpolated
/// raw, `%` becomes "match anything" and `_` becomes "match one character", so the SQL engines
/// answer a different question from the Arrow kernel path, which compares literally. Which answer a
/// user got would depend on how their binary was built.
///
/// The escape character itself is escaped first, or a value containing it would shift the meaning
/// of whatever follows.
fn like_escape(v: &str, esc: char) -> String {
    let mut out = String::with_capacity(v.len());
    for c in v.chars() {
        if c == esc || c == '%' || c == '_' {
            out.push(esc);
        }
        out.push(c);
    }
    out
}

/// DataFusion accepts **only** `\` as the `ESCAPE` character and errors on any other, so the
/// choice is made for us here. (The database builder uses `#` instead, for a reason spelled out
/// there: a backslash is itself special inside a MySQL string literal.) DataFusion does not treat
/// `\` as an escape inside a plain string literal, so a single backslash reaches `LIKE` intact.
const LIKE_ESC: char = '\\';

/// `'value'` with embedded quotes doubled — a SQL string literal. DataFusion coerces it to the
/// column's type for comparisons (so `"score" > '90'` works on a numeric column).
fn sql_str(v: &str) -> String {
    format!("'{}'", v.replace('\'', "''"))
}

fn build_where(filters: &[FilterSpec]) -> String {
    if filters.is_empty() {
        return String::new();
    }
    let parts: Vec<String> = filters
        .iter()
        .map(|f| {
            let id = quote_ident(&f.column);
            match f.op {
                // Cast to text first: the grid's "contains" box is applied to any column, but
                // `LIKE` only plans over Utf8 — DataFusion refuses to coerce e.g. Float64 to Utf8
                // ("There isn't a common type to coerce Float64 and Utf8 in LIKE expression").
                // CAST(col AS VARCHAR) makes substring search work on numeric/bool/temporal columns
                // too (NULLs cast to NULL → excluded, as expected).
                FilterOp::Contains => format!(
                    "CAST({id} AS VARCHAR) LIKE {} ESCAPE '{LIKE_ESC}'",
                    sql_str(&format!("%{}%", like_escape(&f.value, LIKE_ESC)))
                ),
                FilterOp::Eq => format!("{id} = {}", sql_str(&f.value)),
                FilterOp::Ne => format!("{id} <> {}", sql_str(&f.value)),
                FilterOp::Lt => format!("{id} < {}", sql_str(&f.value)),
                FilterOp::Le => format!("{id} <= {}", sql_str(&f.value)),
                FilterOp::Gt => format!("{id} > {}", sql_str(&f.value)),
                FilterOp::Ge => format!("{id} >= {}", sql_str(&f.value)),
                FilterOp::NotContains => format!(
                    "CAST({id} AS VARCHAR) NOT LIKE {} ESCAPE '{LIKE_ESC}'",
                    sql_str(&format!("%{}%", like_escape(&f.value, LIKE_ESC)))
                ),
                FilterOp::StartsWith => format!(
                    "CAST({id} AS VARCHAR) LIKE {} ESCAPE '{LIKE_ESC}'",
                    sql_str(&format!("{}%", like_escape(&f.value, LIKE_ESC)))
                ),
                FilterOp::EndsWith => format!(
                    "CAST({id} AS VARCHAR) LIKE {} ESCAPE '{LIKE_ESC}'",
                    sql_str(&format!("%{}", like_escape(&f.value, LIKE_ESC)))
                ),
                // Compared as text, matching the in-memory path: the grid's filter box is one
                // string, and splitting it into typed literals per column would make the two
                // engines disagree about `007` in an integer column.
                FilterOp::In => {
                    let members: Vec<String> = f
                        .value
                        .split(',')
                        .map(str::trim)
                        .filter(|m| !m.is_empty())
                        .map(sql_str)
                        .collect();
                    if members.is_empty() {
                        // An empty list matches nothing; `IN ()` is a syntax error in every dialect.
                        "1 = 0".to_string()
                    } else {
                        format!("CAST({id} AS VARCHAR) IN ({})", members.join(", "))
                    }
                }
                FilterOp::IsNull => format!("{id} IS NULL"),
                FilterOp::NotNull => format!("{id} IS NOT NULL"),
            }
        })
        .collect();
    format!(" WHERE {}", parts.join(" AND "))
}

fn count_value(rb: &RowBatch) -> usize {
    rb.batches
        .first()
        .and_then(|b| {
            b.column(0)
                .as_any()
                .downcast_ref::<arrow_array::Int64Array>()
        })
        .map(|a| {
            if a.is_empty() {
                0
            } else {
                a.value(0).max(0) as usize
            }
        })
        .unwrap_or(0)
}

/// The catalog and schema every query's tables are registered in, and so the names a qualified
/// reference to one of them uses (`lakeleto_tables.main.orders`). Neither is a name a configured
/// catalog can take, since those are letters, digits and `-`, so a client that lists catalogs (Flight
/// SQL's) can show configured ones beside them.
pub const CATALOG: &str = "lakeleto_tables";
pub const SCHEMA: &str = "main";

/// The tables that `sql` names, those of its own `WITH` left out.
#[cfg(feature = "flight")]
pub(crate) fn table_references(sql: &str) -> Result<Vec<TableReference>> {
    nesting::on_stack(nesting::stack_for(sql), || {
        let mut tables = Vec::new();
        for statement in &nesting::parsed(sql)? {
            let (named, _with) = resolve_table_references(statement, true)
                .map_err(|e| EngineError::Query(e.to_string()))?;
            tables.extend(named);
        }
        Ok(tables)
    })
}

/// Reject any SQL that is not a single read-only query. `COPY TO`, `CREATE`, any DML/DDL,
/// `EXPLAIN ANALYZE` (which executes), and multi-statement smuggling are all denied.
pub fn ensure_read_only(sql: &str) -> Result<()> {
    nesting::on_stack(nesting::stack_for(sql), || {
        let stmts = nesting::parsed(sql)?;
        if stmts.len() != 1 {
            return Err(EngineError::Query(format!(
                "exactly one SQL statement is allowed (got {})",
                stmts.len()
            )));
        }
        if !statement_is_read_only(&stmts[0]) {
            return Err(EngineError::Query(
                "only read queries are allowed — SELECT / WITH, or EXPLAIN (without ANALYZE)"
                    .to_string(),
            ));
        }
        Ok(())
    })
}

fn statement_is_read_only(stmt: &DfStatement) -> bool {
    match stmt {
        DfStatement::Statement(s) => matches!(s.as_ref(), SqlStatement::Query(_)),
        DfStatement::Explain(e) => !e.analyze && statement_is_read_only(&e.statement),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    #[cfg(unix)]
    use super::{datafusion_local, datafusion_opens};
    use super::{datafusion_path, ensure_read_only, DataFusionEngine};
    use crate::context::RequestContext;
    use crate::engine::Engine;
    use crate::error::EngineError;
    use crate::source::{Format, Source};

    /// `capabilities().formats` is what the API routes sorted and filtered grid windows on, so it
    /// has to agree with what `register` accepts, in both directions: a format it lists must
    /// register, and one it refuses must not be listed.
    #[test]
    fn capabilities_agree_with_what_register_accepts() {
        let dir = tempfile::tempdir().unwrap();
        // Pretty-printed, which DataFusion's own JSON reader cannot infer — this registers through
        // the local reader.
        let json = dir.path().join("t.json");
        std::fs::write(&json, "[\n  {\"id\": 1},\n  {\"id\": 2}\n]").unwrap();
        let csv = dir.path().join("t.csv");
        std::fs::write(&csv, "id\n1\n2\n").unwrap();

        let engine = DataFusionEngine::new();
        let formats = engine.capabilities().formats;
        let ctx = RequestContext::detached();

        for (format, path) in [(Format::Json, &json), (Format::Csv, &csv)] {
            assert!(
                formats.iter().any(|f| f == format.as_str()),
                "listed: {formats:?}"
            );
            let schema = engine
                .schema(&ctx, &Source::with_format(path, format))
                .expect("a listed format registers");
            assert_eq!(schema.columns.len(), 1, "{format}: {schema:?}");
        }

        // Not a file at all: never listed, and refused as a format.
        assert!(
            !formats.iter().any(|f| f == "database"),
            "listed: {formats:?}"
        );
        let db = Source::with_format("sqlite:///x.db?table=t", Format::Database);
        let err = engine.schema(&ctx, &db).unwrap_err();
        assert!(
            matches!(err, EngineError::UnsupportedFormat { .. }),
            "a database source should be refused as a format, got: {err}"
        );
    }

    /// Arrow lets a null struct keep values in its children, and `get_field` returns them as
    /// stored — so without the view's null guard a flattened field of a null struct would show a
    /// value that the local engine, and the struct itself, say is not there.
    #[test]
    fn a_flattened_field_of_a_null_struct_is_null() {
        use std::sync::Arc;

        use arrow_array::builder::NullBufferBuilder;
        use arrow_array::cast::AsArray;
        use arrow_array::{Array, ArrayRef, Int64Array, RecordBatch, StringArray, StructArray};
        use arrow_schema::{DataType, Field, Fields, Schema};
        use datafusion::datasource::MemTable;
        use datafusion::prelude::SessionContext;

        use crate::source::Flatten;

        let fields = Fields::from(vec![Field::new("name", DataType::Utf8, false)]);
        let mut valid = NullBufferBuilder::new(2);
        valid.append(true);
        valid.append(false);
        let user = StructArray::new(
            fields.clone(),
            vec![Arc::new(StringArray::from(vec!["Ada", "Ghost"])) as ArrayRef],
            valid.finish(),
        );
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("user", DataType::Struct(fields), true),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int64Array::from(vec![1, 2])), Arc::new(user)],
        )
        .unwrap();
        let session = SessionContext::new();
        let table = MemTable::try_new(schema, vec![vec![batch]]).unwrap();
        session.register_table("t", Arc::new(table)).unwrap();

        let engine = DataFusionEngine::new();
        let ctx = RequestContext::detached();
        let names = |sql: &str| -> Vec<Option<String>> {
            let rb = engine.collect_sql(&ctx, &session, sql).unwrap();
            rb.batches
                .iter()
                .flat_map(|b| {
                    let a = b.column(0).as_string::<i32>();
                    (0..a.len())
                        .map(|i| a.is_valid(i).then(|| a.value(i).to_string()))
                        .collect::<Vec<_>>()
                })
                .collect()
        };
        // The fixture really does hold a name under the null struct: a bare field access shows
        // it. (Should DataFusion start folding parent nulls in, this fails first — and the guard
        // in `leaf_expr` is then redundant rather than wrong.)
        let bare = names("SELECT get_field(\"user\", 'name') FROM t ORDER BY id");
        assert_eq!(bare, [Some("Ada".into()), Some("Ghost".into())]);

        engine
            .flatten_view(&ctx, &session, "t", Flatten::All)
            .unwrap();
        let flat = names(r#"SELECT "user.name" FROM t ORDER BY id"#);
        assert_eq!(flat, [Some("Ada".into()), None]);
    }

    /// P3: a bare `SessionContext` cannot reach a bucket at all — `register_parquet("s3://…")`
    /// fails with "No suitable object store found" before any byte moves — so these assert on the
    /// *registry*, which needs no credentials and no network.
    #[cfg(feature = "object-store")]
    mod remote_store {
        use datafusion::execution::object_store::ObjectStoreUrl;
        use datafusion::prelude::SessionContext;

        use super::DataFusionEngine;
        use crate::context::RequestContext;
        use crate::error::EngineError;
        use crate::objstore::{StoreCredentials, StoreOptions};

        fn bucket() -> ObjectStoreUrl {
            ObjectStoreUrl::parse("s3://bucket").unwrap()
        }

        /// A live provider for a family that is *not* S3. Nothing here makes a request: the point
        /// is that `objstore` rejects a mismatched provider instead of falling back to ambient
        /// credentials, which makes "was this identity actually used?" observable with no network
        /// and no credentials — an s3:// registration that errors mentioning GCS can only have
        /// gone through the options carrying this.
        fn gcs_provider() -> crate::objstore::StoreCredentials {
            let provider: object_store::gcp::GcpCredentialProvider = std::sync::Arc::new(
                object_store::StaticCredentialProvider::new(object_store::gcp::GcpCredential {
                    bearer: "not-a-real-token".to_string(),
                }),
            );
            StoreCredentials::Gcs(provider)
        }

        #[test]
        fn a_remote_url_gets_an_object_store_registered_on_the_session() {
            let session = SessionContext::new();
            // The bug, reproduced: nothing knows how to reach s3:// yet.
            assert!(session.runtime_env().object_store(bucket()).is_err());

            DataFusionEngine::new()
                .register_remote_store(
                    &RequestContext::detached(),
                    &session,
                    "s3://bucket/t.parquet",
                )
                .unwrap();
            assert!(session.runtime_env().object_store(bucket()).is_ok());
        }

        #[test]
        fn a_local_path_registers_nothing() {
            let session = SessionContext::new();
            DataFusionEngine::new()
                .register_remote_store(&RequestContext::detached(), &session, "/data/t.parquet")
                .unwrap();
            assert!(session.runtime_env().object_store(bucket()).is_err());
        }

        #[test]
        fn registration_goes_through_the_engines_own_store_options() {
            // A provider for the wrong family is rejected by `objstore`, so seeing that error come
            // back out of the SQL path proves the SQL engine resolves its store through the same
            // seam — and therefore that a per-caller credential will reach the planner — rather
            // than keeping a second, ambient credential path of its own.
            let provider: object_store::aws::AwsCredentialProvider = std::sync::Arc::new(
                object_store::StaticCredentialProvider::new(object_store::aws::AwsCredential {
                    key_id: "AKIAEXAMPLE".to_string(),
                    secret_key: "TOP-SECRET-VALUE".to_string(),
                    token: None,
                }),
            );
            let engine = DataFusionEngine::with_store_options(
                StoreOptions::empty()
                    .with_scope("tenant-a")
                    .with_credentials(StoreCredentials::S3(provider)),
            );
            assert_eq!(
                engine.default_store_options().unwrap().scope_id(),
                "tenant-a"
            );

            let session = SessionContext::new();
            let err = engine
                .register_remote_store(
                    &RequestContext::detached(),
                    &session,
                    "gs://bucket/t.parquet",
                )
                .unwrap_err();
            assert!(err.to_string().contains("S3"), "{err}");
        }

        /// The precedence rule, stated once in `identity` and asserted here: the call wins, then
        /// the engine's default, then a refusal.
        #[test]
        fn the_calls_identity_wins_over_the_engines_default() {
            let engine = DataFusionEngine::with_store_options(
                StoreOptions::empty().with_scope("engine-default"),
            );
            assert_eq!(
                engine
                    .identity(&RequestContext::detached(), "s3://b/t")
                    .unwrap()
                    .scope_id(),
                "engine-default"
            );

            let ctx = RequestContext::detached()
                .with_store_options(StoreOptions::empty().with_scope("tenant-a"));
            assert_eq!(
                engine.identity(&ctx, "s3://b/t").unwrap().scope_id(),
                "tenant-a"
            );
        }

        /// The override is a replacement, not a merge — and it is observable all the way down at
        /// the store builder, not just in the resolver.
        ///
        /// The engine's default would fail this registration (a GCS provider cannot sign for
        /// s3://). The call supplies credential-free options, and the registration succeeds. If
        /// the two were merged — or if the default were consulted at all once the call spoke —
        /// the GCS provider would still be in play and this would error. Merging is the dangerous
        /// reading: it would produce a third principal that neither the operator nor the caller
        /// asked to read as.
        #[test]
        fn a_calls_identity_replaces_the_default_rather_than_merging_with_it() {
            let engine = DataFusionEngine::with_store_options(
                StoreOptions::empty().with_credentials(gcs_provider()),
            );
            let session = SessionContext::new();
            let err = engine
                .register_remote_store(
                    &RequestContext::detached(),
                    &session,
                    "s3://bucket/t.parquet",
                )
                .unwrap_err();
            assert!(err.to_string().contains("GCS"), "{err}");

            // Credential-free, and saying so: an S3 read under options that name nothing is
            // refused rather than signed as the host's role.
            let ctx = RequestContext::detached().with_store_options(
                StoreOptions::empty().with_config("aws_skip_signature", "true"),
            );
            let session = SessionContext::new();
            engine
                .register_remote_store(&ctx, &session, "s3://bucket/t.parquet")
                .expect("the call's credential-free identity replaces the engine's GCS provider");
            assert!(session.runtime_env().object_store(bucket()).is_ok());
        }

        /// An engine built for many tenants refuses a remote read it has no identity for, and the
        /// refusal is a 403 rather than a read performed as the host. Losing a vended credential
        /// has to fail loudly; succeeding as the plane is the one outcome the seam exists to stop.
        #[test]
        fn without_an_ambient_identity_an_unattributed_remote_read_is_refused() {
            let engine = DataFusionEngine::without_ambient_identity();
            assert!(engine.default_store_options().is_none());

            let session = SessionContext::new();
            let err = engine
                .register_remote_store(
                    &RequestContext::detached(),
                    &session,
                    "s3://bucket/t.parquet",
                )
                .unwrap_err();
            assert!(
                matches!(err, EngineError::Forbidden(_)),
                "expected a refusal, got {err:?}"
            );
            // Nothing was registered: the refusal precedes the store build, so no request is
            // ever signed with the wrong identity.
            assert!(session.runtime_env().object_store(bucket()).is_err());

            // ...and the same engine serves the same URL once the call brings an identity (here
            // one that signs nothing, for a public bucket).
            let ctx = RequestContext::detached().with_store_options(
                StoreOptions::empty().with_config("aws_skip_signature", "true"),
            );
            engine
                .register_remote_store(&ctx, &session, "s3://bucket/t.parquet")
                .unwrap();
            assert!(session.runtime_env().object_store(bucket()).is_ok());
        }

        /// A local path needs no identity, so an engine with no ambient default still reads one.
        /// Otherwise a plane configured with `--compute-local-root` and no credential vendor
        /// would refuse work that involves no object store at all.
        #[test]
        fn a_local_path_needs_no_identity_even_with_no_ambient_default() {
            let session = SessionContext::new();
            DataFusionEngine::without_ambient_identity()
                .register_remote_store(&RequestContext::detached(), &session, "/data/t.parquet")
                .unwrap();
        }
    }

    /// Without the feature there is no store to register, so the SQL path must say so rather than
    /// letting DataFusion fail with "No suitable object store found".
    #[cfg(not(feature = "object-store"))]
    #[test]
    fn a_remote_url_without_the_feature_names_the_missing_feature() {
        use datafusion::prelude::SessionContext;
        let err = DataFusionEngine::new()
            .register_remote_store(
                &crate::context::RequestContext::detached(),
                &SessionContext::new(),
                "s3://bucket/t.parquet",
            )
            .unwrap_err();
        assert!(err.to_string().contains("object-store"), "{err}");
    }

    #[test]
    fn strips_windows_verbatim_prefix() {
        // A canonicalized Windows path (from `--root` or fs::canonicalize) reaching the SQL engine
        // must lose its `\\?\` prefix, else DataFusion's ListingTableUrl panics with
        // "to_file_path() failed to produce an absolute Path".
        assert_eq!(
            datafusion_path(r"\\?\C:\data\orders.parquet"),
            r"C:\data\orders.parquet"
        );
        assert_eq!(
            datafusion_path(r"\\?\UNC\server\share\t.csv"),
            r"\\server\share\t.csv"
        );
        // Plain paths (the non-Windows case, and already-clean Windows paths) pass through.
        assert_eq!(datafusion_path("/home/u/t.parquet"), "/home/u/t.parquet");
        assert_eq!(datafusion_path(r"C:\data\t.csv"), r"C:\data\t.csv");
    }

    /// Under a root a file and a folder of any name that the engine can be told are read as themselves,
    /// and `datafusion_opens` says which path it would open instead where it can't be.
    #[cfg(unix)]
    #[test]
    fn under_a_root_the_engine_is_told_only_what_it_opens() {
        let base = tempfile::tempdir().unwrap();
        let root = std::fs::canonicalize(base.path()).unwrap();
        let ctx = RequestContext::detached().with_root(Some(&root));
        for name in [
            "a.csv",
            "a b",
            "a%20b",
            "%2e%2e",
            "a#b",
            "a?b",
            "a[1]",
            "*",
            "a:b",
            "c|",
            "c:",
            "a\\b",
            "a.",
            "a ",
            "caf\u{e9}",
            "caf\u{fffd}",
            "{a,b}",
            "a=1",
            "~",
            "file:",
            "x#1",
        ] {
            for path in [root.join("dir").join(name), root.join(name)] {
                std::fs::create_dir_all(&path).unwrap();
                let told =
                    datafusion_local(&ctx, &path).unwrap_or_else(|e| panic!("{name:?}: {e}"));
                assert_eq!(datafusion_opens(&told).as_ref(), Some(&path), "{told}");
                std::fs::remove_dir(&path).unwrap();
                std::fs::write(&path, "v\n1\n").unwrap();
                let told =
                    datafusion_local(&ctx, &path).unwrap_or_else(|e| panic!("{name:?}: {e}"));
                assert_eq!(datafusion_opens(&told).as_ref(), Some(&path), "{told}");
                std::fs::remove_file(&path).unwrap();
            }
        }
        // A letter and `|` first in a path is a drive to the URL it is made: no path under the root.
        let drive = datafusion_opens("/c|/data/t.csv").unwrap();
        assert_ne!(drive, std::path::Path::new("/c|/data/t.csv"));
    }

    #[test]
    fn profile_rejects_scan_zero() {
        // scan==0 is the footer-stats fast path (renderer treats scanned_rows==0 as exact); the
        // SQL engine has no footer path, so it must reject rather than return an empty LIMIT 0.
        let csv = concat!(env!("CARGO_MANIFEST_DIR"), "/examples/people.csv");
        let source = Source::with_format(csv, Format::Csv);
        let err = DataFusionEngine::new()
            .profile(&RequestContext::detached(), &source, 0)
            .unwrap_err();
        assert!(matches!(err, EngineError::Query(_)), "got: {err}");
        // A positive scan limit still profiles fine.
        assert!(DataFusionEngine::new()
            .profile(&RequestContext::detached(), &source, 100)
            .is_ok());
    }

    #[test]
    fn stats_apply_the_filters_rather_than_drop_them() {
        use crate::engine::{FilterOp, FilterSpec};
        let csv = concat!(env!("CARGO_MANIFEST_DIR"), "/examples/people.csv");
        let source = Source::with_format(csv, Format::Csv);
        let engine = DataFusionEngine::new();
        let ctx = RequestContext::detached();
        assert!(engine.capabilities().filtered_stats);

        let filters = vec![FilterSpec {
            column: "city".into(),
            op: FilterOp::Eq,
            value: "London".into(),
        }];
        let p = engine.stats(&ctx, &source, &filters, 100).unwrap();
        assert_eq!(p.row_count, Some(2), "two Londoners match");
        assert_eq!(p.scanned_rows, 2);
        let city = p.columns.iter().find(|c| c.name == "city").unwrap();
        assert_eq!(city.distinct, 1, "only the filtered rows are profiled");

        // No filters is a plain profile; scan=0 cannot apply a filter.
        assert_eq!(
            engine.stats(&ctx, &source, &[], 100).unwrap().scanned_rows,
            8
        );
        assert!(engine.stats(&ctx, &source, &filters, 0).is_err());
    }

    /// A table's files are the ones the local reader reads for it: the plane's `GET /v1/files`
    /// is answered by this engine, and a check through it gates on them.
    #[test]
    fn a_tables_files_are_the_local_readers() {
        let csv = concat!(env!("CARGO_MANIFEST_DIR"), "/examples/people.csv");
        let source = Source::with_format(csv, Format::Csv);
        let ctx = RequestContext::detached();
        let files = DataFusionEngine::new().files(&ctx, &source).unwrap();
        assert_eq!(
            files,
            crate::engine::local::LocalReaderEngine::default()
                .files(&ctx, &source)
                .unwrap()
        );
        assert_eq!(files.files, Some(1), "not vacuous: {files:?}");
    }

    #[test]
    fn contains_filter_casts_column_to_text() {
        use super::build_where;
        use crate::engine::{FilterOp, FilterSpec};
        // "contains" must plan over any column type — cast to VARCHAR so LIKE doesn't fail
        // coercing a numeric column against a text pattern.
        let w = build_where(&[FilterSpec {
            column: "amount_usd".into(),
            op: FilterOp::Contains,
            value: "12".into(),
        }]);
        assert_eq!(
            w,
            r#" WHERE CAST("amount_usd" AS VARCHAR) LIKE '%12%' ESCAPE '\'"#
        );
    }

    #[test]
    fn like_metacharacters_in_a_filter_value_are_matched_literally() {
        use super::build_where;
        use crate::engine::{FilterOp, FilterSpec};
        // A user filtering for `50%` means those two characters. Unescaped, `%` becomes "match
        // anything" and the SQL path answers a different question from the Arrow path.
        let w = build_where(&[FilterSpec {
            column: "discount".into(),
            op: FilterOp::Contains,
            value: "50%_".into(),
        }]);
        assert_eq!(
            w,
            r#" WHERE CAST("discount" AS VARCHAR) LIKE '%50\%\_%' ESCAPE '\'"#
        );
    }

    #[test]
    fn contains_filter_matches_numeric_rows() {
        // End-to-end: a substring filter over a numeric column returns rows instead of erroring.
        let csv = concat!(env!("CARGO_MANIFEST_DIR"), "/examples/people.csv");
        let source = Source::with_format(csv, Format::Csv);
        use crate::engine::{FilterOp, FilterSpec, ScanSpec};
        let spec = ScanSpec {
            limit: 100,
            filters: vec![FilterSpec {
                column: "score".into(), // numeric column in people.csv (id,name,city,score,active)
                op: FilterOp::Contains,
                value: "3".into(),
            }],
            ..ScanSpec::default()
        };
        // The point is that planning succeeds (no type-coercion error), not the exact count.
        DataFusionEngine::new()
            .scan(&RequestContext::detached(), &source, &spec)
            .unwrap();
    }

    #[test]
    fn reads_tsv_via_sql_engine() {
        // DataFusion rejected non-.csv extensions ("does not match the expected extension
        // '.csv'"); the sql engine must read a .tsv (tab-delimited) file.
        let tsv = concat!(env!("CARGO_MANIFEST_DIR"), "/examples/mini.tsv");
        let source = Source::with_format(tsv, Format::Tsv);
        let eng = DataFusionEngine::new();
        let schema = eng.schema(&RequestContext::detached(), &source).unwrap();
        // Tab-split gives the 4 real columns, not one giant column.
        assert_eq!(schema.columns.len(), 4, "schema: {schema:?}");
        let rb = eng
            .query(
                &RequestContext::detached(),
                "SELECT count(*) AS c FROM t",
                &[crate::engine::NamedSource {
                    name: "t".into(),
                    source,
                }],
            )
            .unwrap();
        assert_eq!(rb.num_rows(), 1);
    }

    /// Of any size: for its types a file is cut in parts of a few KB, and for the cores in larger ones from
    /// 10 MB on. One that has no such break still is.
    #[test]
    fn a_line_break_inside_quotes_ends_no_row() {
        use crate::engine::NamedSource;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("t.csv");
        let table = [NamedSource {
            name: "t".into(),
            source: Source::with_format(&path, Format::Csv),
        }];
        let eng = DataFusionEngine::new();
        let ask = |sql: &str| {
            let rows = eng.query(&RequestContext::detached(), sql, &table).unwrap();
            arrow_cast::pretty::pretty_format_batches(&rows.batches)
                .unwrap()
                .to_string()
        };
        for (rows, value) in [
            (3_000u64, "\"12 Long Street\nBerlin\""),
            (600_000, "\"5\"\" x\ny\""),
            (600_000, "\"5\"\" x y\""),
        ] {
            let mut text = String::from("id,of,at\n");
            for row in 0..rows {
                text += &format!("{row},some,{value}\n");
            }
            std::fs::write(&path, &text).unwrap();
            let told = ask("SELECT count(*) || ' ' || sum(id) || ' ' || count(DISTINCT at) FROM t");
            let sum = rows * (rows - 1) / 2;
            assert!(told.contains(&format!(" {rows} {sum} 1 ")), "{told}");
            let shared = !ask("EXPLAIN SELECT * FROM t").contains("file_groups={1 group");
            let cores = std::thread::available_parallelism().map_or(1, |n| n.get());
            let apart = text.len() > 10 << 20 && !value.contains('\n');
            assert_eq!(shared, apart && cores > 1, "{rows} of {value:?}");
        }
    }

    /// What is refused for another reason still is, and by a message that says where.
    #[test]
    fn a_csv_of_rows_of_other_lengths_is_refused_by_the_line() {
        use crate::engine::NamedSource;
        let dir = tempfile::tempdir().unwrap();
        let eng = DataFusionEngine::new();
        let ask = |files: &[(&str, &str)]| {
            let folder = tempfile::tempdir_in(dir.path()).unwrap();
            for (name, text) in files {
                std::fs::write(folder.path().join(name), text).unwrap();
            }
            let table = [NamedSource {
                name: "t".into(),
                source: Source::with_format(folder.path(), Format::Csv),
            }];
            let sql = "SELECT count(DISTINCT id) || ' of ' || count(*) AS c FROM t";
            match eng.query(&RequestContext::detached(), sql, &table) {
                Ok(rows) => arrow_cast::pretty::pretty_format_batches(&rows.batches)
                    .unwrap()
                    .to_string(),
                Err(e) => e.to_string(),
            }
        };
        let row = |i: usize| format!("{i},\"12 Long Street\nBerlin\"\n");
        let good =
            |of: std::ops::Range<usize>| "id,at\n".to_string() + &of.map(row).collect::<String>();
        let (one, two) = (good(0..900), good(900..1_800));
        let told = ask(&[("a.csv", &one), ("b.csv", &two)]);
        assert!(told.contains(" 1800 of 1800 "), "{told}");
        let told = ask(&[("a.csv", &format!("{one}900,x,y\n"))]);
        assert!(
            told.contains("table `t`: ") && told.contains("line 1802"),
            "{told}"
        );
        let told = ask(&[("a.csv", &one), ("b.csv", &two.replace("id,at", "at,id"))]);
        assert!(told.contains("the files are not of one table"), "{told}");
        // A file that ends within a value, and one column of two types.
        let told = ask(&[("a.csv", "id,at\n1,x\n2,\"some te")]);
        assert!(told.contains("unterminated string"), "{told}");
        let told = ask(&[("a.csv", "id\n2024-01-02\n"), ("b.csv", "id\n7\n")]);
        assert!(told.contains("merge schema"), "{told}");
    }

    /// A capped query of an EXPLAIN describes its plan, as an uncapped one does: the cap goes on
    /// a query's rows, and an EXPLAIN's plan must stay at the root.
    #[test]
    fn a_capped_explain_describes_its_plan() {
        use crate::engine::NamedSource;
        use crate::source::Source;
        let dir = tempfile::tempdir().unwrap();
        let csv = dir.path().join("t.csv");
        std::fs::write(&csv, "v\n1\n2\n3\n").unwrap();
        let table = [NamedSource {
            name: "t".into(),
            source: Source::detect(&csv).unwrap(),
        }];
        let eng = DataFusionEngine::new();
        let ctx = RequestContext::detached();
        let plan = eng
            .query_stream(&ctx, "EXPLAIN SELECT v FROM t", &table, Some(1))
            .unwrap()
            .collect_batch()
            .unwrap();
        assert!(plan.num_rows() > 0);
        // A query's rows are still capped.
        let rows = eng
            .query_stream(&ctx, "SELECT v FROM t", &table, Some(1))
            .unwrap()
            .collect_batch()
            .unwrap();
        assert_eq!(rows.num_rows(), 1);
    }

    /// The TopK a sorted window ends in hands the threshold its best rows set to the scan under
    /// it. A Parquet scan takes it, to skip row groups by; a CSV or TSV scan does not, so it loses
    /// nothing when its rows are numbered for a sort in file order, which keeps the threshold from
    /// the scan. `sorts_in_file_order` has to say which.
    #[test]
    fn a_topk_hands_its_threshold_to_a_parquet_scan_but_not_to_a_csv_one() {
        use crate::engine::NamedSource;
        use crate::source::{Format, Source};
        use arrow_array::{ArrayRef, Int64Array, RecordBatch};
        use std::sync::Arc;
        let dir = tempfile::tempdir().unwrap();
        let csv = dir.path().join("t.csv");
        std::fs::write(&csv, "v\n1\n2\n3\n").unwrap();
        let tsv = dir.path().join("t.tsv");
        std::fs::write(&tsv, "v\tw\n1\ta\n2\tb\n3\tc\n").unwrap();
        let parquet = dir.path().join("t.parquet");
        let v: ArrayRef = Arc::new(Int64Array::from(vec![1, 2, 3]));
        let batch = RecordBatch::try_from_iter([("v", v)]).unwrap();
        let file = std::fs::File::create(&parquet).unwrap();
        let mut writer = parquet::arrow::ArrowWriter::try_new(file, batch.schema(), None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();

        let eng = DataFusionEngine::new();
        let ctx = RequestContext::detached();
        for (path, format) in [
            (csv, Format::Csv),
            (tsv, Format::Tsv),
            (parquet, Format::Parquet),
        ] {
            let source = Source::with_format(&path, format);
            let table = [NamedSource {
                name: "t".into(),
                source: source.clone(),
            }];
            let plan = eng
                .query(
                    &ctx,
                    "EXPLAIN SELECT v FROM t ORDER BY v DESC LIMIT 2",
                    &table,
                )
                .unwrap();
            let shown = datafusion::arrow::util::pretty::pretty_format_batches(&plan.batches)
                .unwrap()
                .to_string();
            let scan_takes_it = shown.contains("DynamicFilter");
            assert_eq!(
                super::sorts_in_file_order(&source),
                !scan_takes_it,
                "{format:?}:\n{shown}"
            );
        }
    }

    /// A deep window keeps what its first pass reads on disk where reading the table again costs
    /// more: a streamed table's, decoded on one thread, and a CSV or TSV object's, downloaded. Not
    /// a local file's, nor a Parquet object's, whose first pass reads only the columns it sorts
    /// and filters by.
    #[test]
    fn a_deep_window_keeps_its_first_pass_where_reading_again_costs_more() {
        use super::SortedRead;
        let local = Source::with_format("t.csv", Format::Csv);
        let object = Source::with_format("s3://bucket/t.csv", Format::Csv);
        for (read, source, keeps) in [
            (SortedRead::Streamed, &local, true),
            (SortedRead::Streamed, &object, true),
            (SortedRead::InFileOrder, &local, false),
            (SortedRead::InFileOrder, &object, true),
            (SortedRead::Probed, &local, false),
            (SortedRead::Probed, &object, false),
        ] {
            assert_eq!(
                read.keeps_first_pass(source),
                keeps,
                "{read:?} over {}",
                source.uri()
            );
        }
    }

    /// A deep window numbers a file's rows as its parallel scan reads them — a CSV's, a Parquet
    /// file's — and any other table's on one partition: a streamed NDJSON file's, a view's
    /// flattening one, and a Parquet directory's, read a data file at a time.
    #[test]
    fn a_deep_window_numbers_a_files_rows_as_read_and_any_other_tables_on_one_partition() {
        use super::{Numbering, Streams};
        use crate::source::Flatten;
        use arrow_array::{ArrayRef, Int64Array, RecordBatch};
        use std::sync::Arc;
        let dir = tempfile::tempdir().unwrap();
        let csv = dir.path().join("t.csv");
        std::fs::write(&csv, "v\n1\n2\n").unwrap();
        let ndjson = dir.path().join("t.ndjson");
        std::fs::write(&ndjson, "{\"v\": 1}\n{\"v\": 2}\n").unwrap();
        let nested = dir.path().join("nested.ndjson");
        std::fs::write(&nested, "{\"v\": {\"w\": 1}}\n").unwrap();
        let parquet = |path: &std::path::Path| {
            let v: ArrayRef = Arc::new(Int64Array::from(vec![1, 2]));
            let batch = RecordBatch::try_from_iter([("v", v)]).unwrap();
            let file = std::fs::File::create(path).unwrap();
            let mut writer =
                parquet::arrow::ArrowWriter::try_new(file, batch.schema(), None).unwrap();
            writer.write(&batch).unwrap();
            writer.close().unwrap();
        };
        let file = dir.path().join("t.parquet");
        parquet(&file);
        let parts = dir.path().join("parts.parquet");
        std::fs::create_dir(&parts).unwrap();
        parquet(&parts.join("part-0.parquet"));

        let eng = DataFusionEngine::new();
        let ctx = RequestContext::detached();
        let flattened = Source::detect(&nested)
            .unwrap()
            .with_flatten(Some(Flatten::All));
        for (source, numbering) in [
            (Source::detect(&csv).unwrap(), Numbering::AsRead),
            (Source::detect(&file).unwrap(), Numbering::AsRead),
            (Source::detect(&ndjson).unwrap(), Numbering::OnOnePartition),
            (flattened, Numbering::OnOnePartition),
            (Source::detect(&parts).unwrap(), Numbering::OnOnePartition),
        ] {
            let session = eng.session_for(&ctx, &source, &Streams::default()).unwrap();
            let numbered = eng.numbering(&ctx, &session).unwrap();
            assert_eq!(numbered, numbering, "{}", source.path.display());
        }
    }

    #[test]
    fn allows_read_queries() {
        assert!(ensure_read_only("SELECT 1").is_ok());
        assert!(ensure_read_only("WITH a AS (SELECT 1) SELECT * FROM a").is_ok());
        assert!(ensure_read_only("EXPLAIN SELECT 1").is_ok());
        // DataFusion's own parser reads comments, so a query that opens with one is a read.
        assert!(ensure_read_only("-- revenue\nSELECT 1").is_ok());
        assert!(ensure_read_only("/* revenue */ SELECT 1").is_ok());
        assert!(ensure_read_only("-- not a read\nDROP TABLE t").is_err());
    }

    #[test]
    fn rejects_writes_and_smuggling() {
        for bad in [
            "INSERT INTO t VALUES (1)",
            "DROP TABLE t",
            "CREATE TABLE x AS SELECT 1",
            "COPY (SELECT 1) TO 'x.parquet'",
            "EXPLAIN ANALYZE SELECT 1",
            "SELECT 1; DROP TABLE t",
        ] {
            assert!(ensure_read_only(bad).is_err(), "should reject: {bad}");
        }
    }
}

#[cfg(test)]
mod stream_tests {
    use super::DataFusionEngine;
    use crate::context::{CancelToken, RequestContext};
    use crate::engine::{Engine, NamedSource, RowStream};
    use crate::error::{CancelReason, EngineError};
    use crate::source::{Format, Source};

    /// Rows enough for DataFusion to produce several batches (its default batch size is 8192), so
    /// "incremental" has something to be incremental over.
    const ROWS: usize = 30_000;

    fn csv_source(dir: &std::path::Path) -> Source {
        let path = dir.join("t.csv");
        let mut body = String::from("id,name\n");
        for i in 0..ROWS {
            body.push_str(&format!("{i},row-{i}\n"));
        }
        std::fs::write(&path, body).unwrap();
        Source::with_format(&path, Format::Csv)
    }

    fn named(source: Source) -> Vec<NamedSource> {
        vec![NamedSource {
            name: "t".to_string(),
            source,
        }]
    }

    fn drain(stream: RowStream) -> (usize, usize) {
        let mut rows = 0;
        let mut batches = 0;
        for b in stream {
            let b = b.expect("batch");
            rows += b.num_rows();
            batches += 1;
        }
        (rows, batches)
    }

    /// The stream and the buffered path agree — and the stream really arrives in pieces, which is
    /// the precondition for everything else here meaning anything.
    #[test]
    fn a_streamed_query_returns_the_same_rows_in_more_than_one_batch() {
        let dir = tempfile::tempdir().unwrap();
        let src = csv_source(dir.path());
        let eng = DataFusionEngine::new();
        let ctx = RequestContext::detached();

        let buffered = eng
            .query(&ctx, "SELECT id, name FROM t", &named(src.clone()))
            .unwrap();
        let (rows, batches) = drain(
            eng.query_stream(&ctx, "SELECT id, name FROM t", &named(src), None)
                .unwrap(),
        );

        assert_eq!(rows, ROWS);
        assert_eq!(rows, buffered.num_rows());
        assert!(
            batches > 1,
            "{ROWS} rows arrived as {batches} batch(es) — nothing below can distinguish streaming \
             from buffering unless the result is actually divisible"
        );
    }

    /// The schema is known before any row is, which is what an Arrow IPC writer and a CSV header
    /// both need in order to emit their first byte.
    #[test]
    fn the_schema_is_available_before_the_first_batch() {
        let dir = tempfile::tempdir().unwrap();
        let src = csv_source(dir.path());
        let stream = DataFusionEngine::new()
            .query_stream(
                &RequestContext::detached(),
                "SELECT id, name FROM t",
                &named(src),
                None,
            )
            .unwrap();
        let fields: Vec<&str> = stream
            .schema()
            .fields()
            .iter()
            .map(|f| f.name().as_str())
            .collect();
        assert_eq!(fields, vec!["id", "name"]);
    }

    /// **The test that separates a streaming engine from a buffering one.**
    ///
    /// The token is cancelled *after* the first batch has been received. A buffering
    /// implementation cannot fail this way: its whole result — every batch — exists before the
    /// first `next()` returns, so a cancellation arriving here comes too late to affect anything
    /// and the caller sees all of it. Getting rows, then a refusal, is only possible if the plan
    /// was still running when the caller was already holding output.
    ///
    /// It is also the honest statement of what the deadline buys on this path that it could not
    /// buy on `query_capped`: there, cancelling discards a result that was entirely unbuilt; here,
    /// everything already delivered is kept and only the batch in flight is lost.
    #[test]
    fn cancelling_after_the_first_batch_keeps_it_and_stops_the_rest() {
        let dir = tempfile::tempdir().unwrap();
        let src = csv_source(dir.path());
        let token = CancelToken::new();
        let ctx = RequestContext::detached().with_cancel(token.clone());

        let mut stream = DataFusionEngine::new()
            .query_stream(&ctx, "SELECT id, name FROM t", &named(src), None)
            .unwrap();

        let first = stream
            .next()
            .expect("a batch before any cancellation")
            .expect("the first batch is a real batch");
        assert!(first.num_rows() > 0);

        token.cancel();

        // The next pull refuses rather than continuing to produce.
        let after = stream.next().expect("a refusal, not end-of-stream");
        assert!(
            matches!(after, Err(EngineError::Cancelled(CancelReason::Requested))),
            "expected a cancellation, got {after:?}"
        );

        // And the stream is finished: one error, then nothing. A stream that kept yielding the
        // same error would turn `for b in stream` into an infinite loop.
        assert!(
            stream.next().is_none(),
            "an errored stream must end rather than repeat"
        );
    }

    /// A deadline already spent refuses before the plan is even built, so a caller that got `Ok`
    /// holds a live plan rather than a stream whose first pull is a foregone error.
    #[test]
    fn an_expired_deadline_refuses_at_open_time() {
        let dir = tempfile::tempdir().unwrap();
        let src = csv_source(dir.path());
        let ctx = RequestContext::detached()
            .with_deadline(std::time::Instant::now() - std::time::Duration::from_secs(1));
        let err = DataFusionEngine::new()
            .query_stream(&ctx, "SELECT id FROM t", &named(src), None)
            .expect_err("an expired deadline must not open a stream");
        assert!(
            matches!(err, EngineError::Cancelled(CancelReason::Deadline)),
            "got {err:?}"
        );
    }

    /// A cap is pushed into the plan, so it bounds what the *engine produces* rather than what the
    /// consumer remembers to stop pulling.
    #[test]
    fn a_cap_bounds_the_stream_and_none_does_not() {
        let dir = tempfile::tempdir().unwrap();
        let src = csv_source(dir.path());
        let eng = DataFusionEngine::new();
        let ctx = RequestContext::detached();

        let (capped, _) = drain(
            eng.query_stream(&ctx, "SELECT id FROM t", &named(src.clone()), Some(100))
                .unwrap(),
        );
        assert_eq!(capped, 100);

        let (uncapped, _) = drain(
            eng.query_stream(&ctx, "SELECT id FROM t", &named(src), None)
                .unwrap(),
        );
        assert_eq!(uncapped, ROWS);
    }

    /// The read-only guard applies to the streaming path too. It would be an odd way to lose it —
    /// a second entry point into the planner that forgot the rule the first one enforces.
    #[test]
    fn the_read_only_guard_still_refuses_a_mutation() {
        let dir = tempfile::tempdir().unwrap();
        let src = csv_source(dir.path());
        let err = DataFusionEngine::new()
            .query_stream(
                &RequestContext::detached(),
                "DELETE FROM t",
                &named(src),
                None,
            )
            .expect_err("a mutation must not stream either");
        assert!(matches!(err, EngineError::Query(_)), "got {err:?}");
    }

    /// A bad query is an error from `query_stream` itself, not a surprise in the first `next()`.
    #[test]
    fn a_planning_failure_is_returned_before_the_stream_exists() {
        let dir = tempfile::tempdir().unwrap();
        let src = csv_source(dir.path());
        let err = DataFusionEngine::new()
            .query_stream(
                &RequestContext::detached(),
                "SELECT no_such_column FROM t",
                &named(src),
                None,
            )
            .expect_err("planning must fail up front");
        assert!(matches!(err, EngineError::Query(_)), "got {err:?}");
    }
}
