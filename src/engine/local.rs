//! The default engine: a pure-Rust reader — Parquet (files, datasets, Iceberg, Delta) itself, and
//! every other format through the `crate::format` registry (arrow + parquet).
//!
//! No C++ toolchain, no async runtime, no server — this is what makes `cargo build`
//! lean and what a first-run user hits when they point Lakeleto at a file. It answers
//! `schema` / `head` / `profile` directly from Arrow. It has no query planner, so
//! `query()` falls through to the trait default (a helpful "use --features sql" error).

use std::fs::File;
use std::sync::Arc;

use arrow_array::{Array, ArrayRef, RecordBatch, RecordBatchReader, StringArray};
use arrow_cast::display::{ArrayFormatter, FormatOptions};
use arrow_ord::sort::sort_to_indices;
use arrow_schema::{DataType, Field, Schema as ArrowSchema, SchemaRef, SortOptions};
use parquet::arrow::arrow_reader::statistics::StatisticsConverter;
#[cfg(any(feature = "iceberg", feature = "delta"))]
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::arrow_reader::{ArrowReaderMetadata, ArrowReaderOptions};
use parquet::arrow::ProjectionMask;

use super::flatten::{flatten_rows, flatten_schema};
use super::{
    apply_scan, build_table_schema, filter_batches, profile_columns, profile_columns_with,
    project_rows, truncate_batches, Capabilities, ColumnProfile, Engine, FilterSpec,
    ProfileOptions, RowBatch, ScanResult, ScanSpec, TableFiles, TableProfile, TableSchema,
};
use crate::context::RequestContext;
#[cfg(all(feature = "iceberg", feature = "sql"))]
use crate::engine::sql::planned::stats_filter;
#[cfg(feature = "sql")]
use crate::engine::sql::planned::{Compare, PlannedTable, ScanColumns};
use crate::error::{EngineError, Result};
use crate::format::codec::{Decompressed, Stored};
use crate::format::{self, FileSchema, FormatReader, Input, ReadOptions, RemoteObject};
use crate::source::{Format, Source};

/// Read Parquet/CSV locally with the Arrow reader stack.
pub struct LocalReaderEngine {
    /// Rows sampled to infer a CSV schema.
    pub csv_infer_max: usize,
    /// Batch size for streaming reads.
    pub batch_size: usize,
    /// Max rows read into memory for a sort/filter grid scan (bounded working set).
    pub scan_cap: usize,
    /// The identity this engine's object-store reads fall back to when the *call* names none.
    ///
    /// Identity is per-caller, so it travels on the [`RequestContext`] and not here — see
    /// [`crate::context`] for the rule. What survives on the engine is a **default**, for the
    /// single-identity case that has no caller to ask: a CLI invocation reads as the process, and
    /// [`Default`] therefore sets `Some(from_env())`, which is what every existing caller gets.
    ///
    /// `None` means *no ambient default*, and is not the same as "the environment". It makes an
    /// object-store read with no identity in the context a [`EngineError::Forbidden`] rather than
    /// a read performed as the host — the posture a multi-tenant plane needs, where losing a
    /// vended credential must fail the read instead of quietly succeeding as the plane. See
    /// [`Self::without_ambient_identity`].
    #[cfg(feature = "object-store")]
    default_store_options: Option<crate::objstore::StoreOptions>,
    /// The catalogs a `catalog://` source is read through. [`Default`] is the process's
    /// ([`Catalogs::configured`](crate::catalog::Catalogs::configured)), read the first time a
    /// catalog reference is.
    #[cfg(feature = "catalog")]
    catalogs: Arc<crate::catalog::Catalogs>,
    /// How many Parquet footers the dataset reads have opened: the walk that lays a directory
    /// out, and each file a window reads. What the layout cache saves, counted where it is spent.
    footers_read: std::sync::atomic::AtomicUsize,
    /// Directory layouts already walked ([`Self::dataset_layout`]).
    layouts: std::sync::Mutex<LayoutCache>,
    /// Run once as the next walk starts: how a test changes a file between the stamp a call takes
    /// and the footers its walk reads.
    #[cfg(test)]
    before_walk: std::sync::Mutex<Option<Box<dyn FnOnce() + Send>>>,
}

impl Default for LocalReaderEngine {
    fn default() -> Self {
        Self {
            csv_infer_max: 1000,
            batch_size: 8192,
            scan_cap: 200_000,
            #[cfg(feature = "object-store")]
            default_store_options: Some(crate::objstore::StoreOptions::from_env()),
            #[cfg(feature = "catalog")]
            catalogs: crate::catalog::Catalogs::configured(),
            footers_read: std::sync::atomic::AtomicUsize::new(0),
            layouts: std::sync::Mutex::new(LayoutCache::default()),
            #[cfg(test)]
            before_walk: std::sync::Mutex::new(None),
        }
    }
}

impl LocalReaderEngine {
    /// What this engine calls itself in `/v1/engines` and `lakeleto engines`: the reader built
    /// into every build. Not a list of crates, which read as the formats it opens.
    pub const LABEL: &'static str = "local (built-in reader)";

    /// This engine, defaulting to `opts` rather than to the environment when a call names no
    /// identity of its own.
    ///
    /// Prefer [`RequestContext::with_store_options`] for a per-caller identity: that is what lets
    /// one engine serve many tenants. This sets the *fallback*, and is still the right call for a
    /// process that reads as exactly one principal for its whole life.
    #[cfg(feature = "object-store")]
    pub fn with_store_options(mut self, opts: crate::objstore::StoreOptions) -> Self {
        self.default_store_options = Some(opts);
        self
    }

    /// This engine with **no** ambient identity: an object-store read is served only if the
    /// [`RequestContext`] carries one, and refused with [`EngineError::Forbidden`] otherwise.
    ///
    /// What a shared, multi-tenant engine wants. The alternative — defaulting to the environment —
    /// turns any bug that drops a tenant's vended credential into a successful read performed as
    /// the host, which is the one outcome a credential seam exists to prevent. A loud 403 on a
    /// path that should never be taken is cheap; a silent read as the wrong principal is not.
    #[cfg(feature = "object-store")]
    pub fn without_ambient_identity(mut self) -> Self {
        self.default_store_options = None;
        self
    }

    /// This engine, reading `catalog://` sources through `catalogs` rather than the process's.
    #[cfg(feature = "catalog")]
    pub fn with_catalogs(mut self, catalogs: Arc<crate::catalog::Catalogs>) -> Self {
        self.catalogs = catalogs;
        self
    }

    /// The identity a remote read of `uri` runs under: the call's, else this engine's default,
    /// else a refusal.
    ///
    /// One function so the precedence is stated once. Called at the point of a remote read rather
    /// than up front, so a local read through an engine with no default is unaffected — a plane
    /// with a `--compute-local-root` still works with no credential vendor configured at all.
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
}

impl LocalReaderEngine {
    /// Resolve the Iceberg read plan for `source`, and where its data files are read from.
    ///
    /// A local table plans from disk. A table in an object store plans through the store, as the
    /// call's identity: its metadata and manifests are fetched, and its data files are then read
    /// by ranged requests through the same stores, so nothing is copied to disk.
    #[cfg(feature = "iceberg")]
    fn iceberg_plan(
        &self,
        #[cfg_attr(not(feature = "object-store"), allow(unused_variables))] ctx: &RequestContext,
        source: &Source,
    ) -> Result<(crate::iceberg::TablePlan, DataFiles)> {
        #[cfg(feature = "catalog")]
        if source.is_catalog() {
            let (plan, files, _) = self.catalog_plan(ctx, source)?;
            return Ok((plan, files));
        }
        #[cfg(feature = "object-store")]
        if source.is_remote() {
            let uri = source.path.to_string_lossy();
            let stores = crate::objstore::Stores::new(self.identity(ctx, uri.as_ref())?);
            let plan = crate::iceberg::plan_in_store(uri.as_ref(), &stores, ctx)?;
            return Ok((plan, DataFiles::Store(stores)));
        }
        Ok((crate::iceberg::plan(&source.path)?, DataFiles::Local))
    }

    /// Resolve the Delta read plan for `source`, and where its data files are read from: like
    /// [`Self::iceberg_plan`], from disk for a table on this machine, and for one in an object
    /// store through the store, as the call's identity — its log, the checkpoint the replay starts
    /// from, and then its data files by ranged requests. Nothing is copied to disk.
    #[cfg(feature = "delta")]
    fn delta_plan(
        &self,
        ctx: &RequestContext,
        source: &Source,
    ) -> Result<(crate::engine::delta::TablePlan, DataFiles)> {
        self.delta_plan_at(ctx, source, &crate::engine::delta::Want::default())
    }

    /// [`Self::delta_plan`] as `want` asks: at an older version, or with its files' statistics.
    /// The newest plan of a table on this machine is the memoized one.
    #[cfg(feature = "delta")]
    fn delta_plan_at(
        &self,
        #[cfg_attr(not(feature = "object-store"), allow(unused_variables))] ctx: &RequestContext,
        source: &Source,
        want: &crate::engine::delta::Want,
    ) -> Result<(crate::engine::delta::TablePlan, DataFiles)> {
        if source.is_remote() {
            #[cfg(feature = "object-store")]
            {
                let uri = source.path.to_string_lossy();
                let stores = crate::objstore::Stores::new(self.identity(ctx, uri.as_ref())?);
                let plan = crate::engine::delta::plan_in_store(uri.as_ref(), &stores, ctx, want)?;
                return Ok((plan, DataFiles::Store(stores)));
            }
            #[cfg(not(feature = "object-store"))]
            return Err(remote_unavailable(source));
        }
        let plan = if *want == crate::engine::delta::Want::default() {
            crate::engine::delta::plan(&source.path)?
        } else {
            crate::engine::delta::plan_at(&source.path, want)?
        };
        Ok((plan, DataFiles::Local))
    }

    /// A Delta plan's live row count: each file's rows as its `add` statistics record them, else
    /// its footer's, so a table whose log records them all is counted without opening a file.
    /// Exact: the plan refuses deletion vectors, the one way Delta deletes rows inside a file.
    #[cfg(feature = "delta")]
    fn delta_count(
        &self,
        ctx: &RequestContext,
        plan: &crate::engine::delta::TablePlan,
        files: &DataFiles,
    ) -> Result<u64> {
        let mut total: u64 = 0;
        for f in &plan.files {
            let rows = match f.num_records {
                Some(rows) => rows,
                None => {
                    // One check per file opened — a Delta table can name thousands.
                    ctx.check()?;
                    let file = files.open_at(&f.path, f.size)?;
                    file.metadata().file_metadata().num_rows().max(0) as u64
                }
            };
            total = total.saturating_add(rows);
        }
        Ok(total)
    }

    /// Read an `offset..offset+limit` window of a Delta plan: walk its live files, skipping whole
    /// files by the rows the log records (or, once a file is open, its footer's), and push the
    /// residual offset and limit into the Parquet reader (row-group skipping). Each file's batches
    /// are reordered to the table's schema, with its partition columns filled from its
    /// `partitionValues`. The schema is the log's, so a table with no files reads as no rows.
    #[cfg(feature = "delta")]
    fn read_delta(
        &self,
        ctx: &RequestContext,
        plan: &crate::engine::delta::TablePlan,
        files: &DataFiles,
        offset: usize,
        limit: usize,
    ) -> Result<(SchemaRef, Vec<arrow_array::RecordBatch>)> {
        let target = crate::engine::delta::schema(plan)?;
        let mut batches = Vec::new();
        let mut to_skip = offset;
        let mut remaining = limit;
        for f in &plan.files {
            // One check per data file — a Delta table can name thousands.
            ctx.check()?;
            if remaining == 0 {
                break;
            }
            // A file wholly before the window whose rows the log records is not opened: in an
            // object store, opening one is a request for its footer.
            if let Some(rows) = f.num_records {
                let rows = usize::try_from(rows).unwrap_or(usize::MAX);
                if to_skip >= rows {
                    to_skip -= rows;
                    continue;
                }
            }
            let file = files.open_at(&f.path, f.size)?;
            let frows = file.metadata().file_metadata().num_rows().max(0) as usize;
            if to_skip >= frows {
                to_skip -= frows; // whole file is before the window — skip it
                continue;
            }
            let want = remaining;
            let mut got = 0usize;
            file.read(
                ctx,
                RowsToRead {
                    batch_size: remaining.clamp(1, self.batch_size),
                    offset: to_skip,
                    limit: Some(remaining),
                    row_groups: None,
                    columns: None,
                },
                |b| {
                    got += b.num_rows();
                    batches.push(crate::engine::delta::project_file_batch(
                        &b, &target, plan, f,
                    )?);
                    Ok(got < want)
                },
            )?;
            remaining = remaining.saturating_sub(got);
            to_skip = 0;
        }
        Ok((target, batches))
    }

    /// Plan a table a catalog serves: load it through the catalog, as the call, and plan from the
    /// metadata the catalog handed over, or through the catalog's own planner (a DuckLake's). Also
    /// says whose credentials read the files, for a table in an object store: `vended`, `catalog`
    /// or `ambient`, and the format the table is in.
    ///
    /// A table whose files are in an object store is read through stores built from the
    /// credentials the catalog decided on. One whose files are on this machine, which a catalog
    /// serving its own disk hands out, is planned from disk.
    #[cfg(feature = "catalog")]
    fn catalog_plan(
        &self,
        ctx: &RequestContext,
        source: &Source,
    ) -> Result<(crate::iceberg::TablePlan, DataFiles, CatalogRead)> {
        let loaded = self.catalog_table(ctx, source)?;
        let format = loaded.format();
        match (loaded.how, loaded.place) {
            (Planned::By(planner), CatalogPlace::Store(stores, credentials)) => {
                let read = |path: &std::path::Path| stores.get(&path.to_string_lossy());
                let plan = planner
                    .plan(ctx, &read)
                    .map_err(|e| read_with(e, &loaded.reference, credentials))?;
                Ok((
                    plan,
                    DataFiles::Store(stores),
                    CatalogRead::new(Some(credentials), format),
                ))
            }
            (Planned::By(planner), CatalogPlace::Local(_)) => {
                let read = |path: &std::path::Path| {
                    std::fs::read(path)
                        .map(bytes::Bytes::from)
                        .map_err(EngineError::Io)
                };
                Ok((
                    planner.plan(ctx, &read)?,
                    DataFiles::Local,
                    CatalogRead::new(None, format),
                ))
            }
            (Planned::Metadata(metadata), CatalogPlace::Store(stores, credentials)) => {
                let plan =
                    crate::iceberg::plan_metadata_in_store(&loaded.table, &metadata, &stores, ctx)
                        .map_err(|e| read_with(e, &loaded.reference, credentials))?;
                Ok((
                    plan,
                    DataFiles::Store(stores),
                    CatalogRead::new(Some(credentials), format),
                ))
            }
            (Planned::Metadata(metadata), CatalogPlace::Local(dir)) => Ok((
                crate::iceberg::plan_metadata_local(&dir, &metadata)?,
                DataFiles::Local,
                CatalogRead::new(None, format),
            )),
        }
    }

    /// A table a catalog serves, described by its metadata at snapshot `at`: loaded as
    /// [`Self::catalog_plan`] loads it, with the same credentials. A table its catalog plans
    /// itself is described from the catalog's database alone, so no file is read.
    #[cfg(feature = "catalog")]
    fn catalog_describe(
        &self,
        ctx: &RequestContext,
        source: &Source,
        at: Option<&crate::snapshot::SnapshotRef>,
    ) -> Result<crate::snapshot::TableMetadata> {
        let reference = crate::catalog::CatalogRef::parse(&source.path.to_string_lossy())?;
        let handle = self.catalogs.load_table(ctx, &reference)?;
        if let Some(planner) = &handle.planner {
            return planner.describe(ctx, at);
        }
        let loaded = self.catalog_handle(ctx, reference, handle)?;
        let Planned::Metadata(metadata) = &loaded.how else {
            unreachable!("a handle with no planner is planned from its metadata")
        };
        match loaded.place {
            CatalogPlace::Store(stores, credentials) => crate::iceberg::describe_metadata_in_store(
                &loaded.table,
                metadata,
                &stores,
                ctx,
                at,
            )
            .map_err(|e| read_with(e, &loaded.reference, credentials)),
            CatalogPlace::Local(dir) => crate::iceberg::describe_metadata_local(&dir, metadata, at),
        }
    }

    /// Load a table through the catalog that serves it, as the call: its current metadata (or
    /// its catalog's planner), its root, and where its files are read from, with whose
    /// credentials.
    #[cfg(feature = "catalog")]
    fn catalog_table(&self, ctx: &RequestContext, source: &Source) -> Result<CatalogTable> {
        let reference = crate::catalog::CatalogRef::parse(&source.path.to_string_lossy())?;
        let handle = self.catalogs.load_table(ctx, &reference)?;
        self.catalog_handle(ctx, reference, handle)
    }

    /// [`Self::catalog_table`] for the handle its catalog returned.
    #[cfg(feature = "catalog")]
    fn catalog_handle(
        &self,
        ctx: &RequestContext,
        reference: crate::catalog::CatalogRef,
        handle: crate::catalog::TableHandle,
    ) -> Result<CatalogTable> {
        use crate::catalog::TableStorage;
        let location = handle.location.to_string_lossy().into_owned();
        let (how, table) = match &handle.planner {
            // The catalog plans the table, and its location is the table's directory.
            Some(planner) => (Planned::By(planner.clone()), location.clone()),
            None => {
                let metadata = handle.metadata.clone().ok_or_else(|| {
                    EngineError::Other(format!("{reference}: the catalog handed over no metadata"))
                })?;
                let table = table_root(&metadata, &location);
                (Planned::Metadata(metadata), table)
            }
        };
        if crate::source::is_object_uri(&location) {
            let options: std::borrow::Cow<'_, crate::objstore::StoreOptions> = match &handle.storage
            {
                Some(TableStorage::Vended(o) | TableStorage::Catalog(o)) => {
                    std::borrow::Cow::Borrowed(o)
                }
                Some(TableStorage::Ambient(pairs)) => std::borrow::Cow::Owned(
                    self.identity(ctx, &location)?
                        .clone()
                        .with_config_pairs(pairs.clone()),
                ),
                None => std::borrow::Cow::Borrowed(self.identity(ctx, &location)?),
            };
            let credentials = handle
                .storage
                .as_ref()
                .map_or("ambient", TableStorage::source);
            let stores = crate::objstore::Stores::new(&options);
            return Ok(CatalogTable {
                reference,
                how,
                table,
                place: CatalogPlace::Store(stores, credentials),
            });
        }
        let dir = local_path(&table).ok_or_else(|| EngineError::UnsupportedFormat {
            detail: format!(
                "{reference} is at {location}, which is neither on this machine nor in an object \
                 store Lakeleto reads"
            ),
        })?;
        Ok(CatalogTable {
            reference,
            how,
            table,
            place: CatalogPlace::Local(dir),
        })
    }

    /// [`Engine::metadata`] for an Iceberg table wherever it is: on this machine, in an object
    /// store, or behind a catalog, each read as the call's identity.
    #[cfg(feature = "iceberg")]
    fn iceberg_describe(
        &self,
        ctx: &RequestContext,
        source: &Source,
        at: Option<&crate::snapshot::SnapshotRef>,
    ) -> Result<crate::snapshot::TableMetadata> {
        #[cfg(feature = "catalog")]
        if source.is_catalog() {
            return self.catalog_describe(ctx, source, at);
        }
        #[cfg(feature = "object-store")]
        if source.is_remote() {
            let uri = source.path.to_string_lossy();
            let stores = crate::objstore::Stores::new(self.identity(ctx, uri.as_ref())?);
            return crate::iceberg::describe_in_store(uri.as_ref(), &stores, ctx, at);
        }
        crate::iceberg::describe_with_root(&source.path, ctx.root(), at)
    }

    /// The exact row count when the format carries one cheaply (a Parquet or Arrow footer,
    /// Iceberg/Delta metadata). A registry format that does not count rows — the text formats — is
    /// answered without opening the file: on every grid scroll, there is no count to learn from one.
    fn row_count(&self, ctx: &RequestContext, source: &Source) -> Result<Option<u64>> {
        if let Some(reader) = format::reader(source.format) {
            if !reader.counts_rows() {
                return Ok(None);
            }
            return self.with_input(ctx, source, reader, |input| reader.row_count(input));
        }
        Ok(self.open_schema(ctx, source)?.1)
    }

    /// How this engine reads a registry format's file, for `source` — and so how SQL reads one it
    /// streams, so the two agree on its schema.
    pub(crate) fn read_options<'a>(&self, source: &'a Source) -> ReadOptions<'a> {
        ReadOptions {
            batch_size: self.batch_size,
            csv_infer_rows: self.csv_infer_max,
            json_path: source.json_path.as_deref(),
        }
    }

    /// Hand a registry format's input to `f`: the file itself, or for an object-store source the
    /// object, under the call's identity — read as it arrives by a reader that
    /// [streams objects](FormatReader::streams_objects), so a read stops fetching where it stops
    /// reading, and otherwise fetched whole. A compressed file, local or remote, is handed over as
    /// its decompressed bytes, decompressed as they are read ([`Decompressed`]); a codec this build
    /// does not decode is refused here, before a byte is read.
    fn with_input<T>(
        &self,
        ctx: &RequestContext,
        source: &Source,
        reader: &dyn FormatReader,
        f: impl FnOnce(Input<'_>) -> Result<T>,
    ) -> Result<T> {
        source.require_decodable()?;
        // A table in a ZIP archive: the member's bytes, inflated as they are read.
        if let Some(member) = &source.member {
            return crate::format::archive::with_member(&source.path, member, f);
        }
        if let Some(codec) = source.codec {
            let stored = if source.is_remote() {
                Stored::Object(Arc::from(self.remote_object(ctx, source)?))
            } else {
                Stored::File(source.path.clone())
            };
            let object = Decompressed::new(stored, codec, crate::source::max_decompressed())?;
            return f(Input::Object(&object)).map_err(|e| object.or_too_large(e));
        }
        if source.is_remote() {
            if reader.streams_objects() {
                let object = self.remote_object(ctx, source)?;
                return f(Input::Object(object.as_ref()));
            }
            let bytes = self.fetch_remote(ctx, source)?;
            return f(Input::Bytes(&bytes));
        }
        f(Input::File(&source.path))
    }

    /// A registry format's schema, local or remote.
    fn file_schema(
        &self,
        ctx: &RequestContext,
        source: &Source,
        reader: &dyn FormatReader,
    ) -> Result<FileSchema> {
        self.with_input(ctx, source, reader, |input| {
            reader.schema(input, &self.read_options(source))
        })
    }

    /// Up to `row_limit` rows of a registry format, local or remote.
    fn file_rows(
        &self,
        ctx: &RequestContext,
        source: &Source,
        reader: &dyn FormatReader,
        row_limit: Option<usize>,
    ) -> Result<(SchemaRef, Vec<arrow_array::RecordBatch>)> {
        self.with_input(ctx, source, reader, |input| {
            reader.read(ctx, input, &self.read_options(source), row_limit)
        })
    }

    /// Open just the schema (+ a cheap row count when the format carries one).
    fn open_schema(
        &self,
        ctx: &RequestContext,
        source: &Source,
    ) -> Result<(SchemaRef, Option<u64>)> {
        if let Some(reader) = format::reader(source.format) {
            let schema = self.file_schema(ctx, source, reader)?.schema;
            return Ok((schema, self.row_count(ctx, source)?));
        }
        if source.is_remote() && !matches!(source.format, Format::Iceberg | Format::Delta) {
            return self.remote_schema(ctx, source);
        }
        if is_parquet_dataset(source) {
            return self.dataset_schema(ctx, source);
        }
        match source.format {
            Format::Parquet => {
                let file = File::open(&source.path)?;
                let builder = crate::int96::reader(file, None)?;
                let schema = builder.schema().clone();
                let rows = builder.metadata().file_metadata().num_rows();
                let row_count = if rows >= 0 { Some(rows as u64) } else { None };
                Ok((schema, row_count))
            }
            #[cfg(feature = "iceberg")]
            Format::Iceberg => {
                let (plan, files) = self.iceberg_plan(ctx, source)?;
                self.iceberg_schema_and_count(ctx, source, &plan, &files)
            }
            #[cfg(feature = "delta")]
            Format::Delta => {
                let (plan, files) = self.delta_plan(ctx, source)?;
                Ok((
                    crate::engine::delta::schema(&plan)?,
                    Some(self.delta_count(ctx, &plan, &files)?),
                ))
            }
            other => Err(EngineError::unsupported_format(other, self.name())),
        }
    }

    /// Read up to `row_limit` rows (all rows when `None`).
    fn read_batches(
        &self,
        ctx: &RequestContext,
        source: &Source,
        row_limit: Option<usize>,
    ) -> Result<(SchemaRef, Vec<arrow_array::RecordBatch>)> {
        if let Some(reader) = format::reader(source.format) {
            return self.file_rows(ctx, source, reader, row_limit);
        }
        if source.is_remote() && !matches!(source.format, Format::Iceberg | Format::Delta) {
            return self.remote_window(ctx, source, 0, row_limit.unwrap_or(usize::MAX));
        }
        if is_parquet_dataset(source) {
            return self.read_dataset_window(ctx, source, 0, row_limit.unwrap_or(usize::MAX));
        }
        match source.format {
            Format::Parquet => {
                let file = File::open(&source.path)?;
                let mut builder = crate::int96::reader(file, None)?;
                let schema = builder.schema().clone();
                let bs = row_limit
                    .map(|n| n.clamp(1, self.batch_size))
                    .unwrap_or(self.batch_size);
                builder = builder.with_batch_size(bs);
                if let Some(n) = row_limit {
                    builder = builder.with_limit(n);
                }
                let reader = builder.build().map_err(EngineError::parquet)?;
                let mut batches = Vec::new();
                let mut rows = 0usize;
                for b in reader {
                    ctx.check()?;
                    let b = b.map_err(EngineError::arrow)?;
                    rows += b.num_rows();
                    batches.push(b);
                    if row_limit.is_some_and(|n| rows >= n) {
                        break;
                    }
                }
                Ok((schema, batches))
            }
            #[cfg(feature = "iceberg")]
            Format::Iceberg => {
                self.read_window(ctx, source, 0, row_limit.unwrap_or(usize::MAX), None)
            }
            #[cfg(feature = "delta")]
            Format::Delta => {
                self.read_window(ctx, source, 0, row_limit.unwrap_or(usize::MAX), None)
            }
            other => Err(EngineError::unsupported_format(other, self.name())),
        }
    }

    /// Read a specific `offset..offset+limit` row window. Parquet pushes the offset/limit
    /// into the reader (row-group skipping); a registry format reads sequentially and slices;
    /// Iceberg walks the current snapshot's data files, skipping whole files by their footer row
    /// counts. `projection` (column names) is pushed into the Parquet reader so only those columns
    /// are decoded (the caller still reorders to the requested order); other formats read all
    /// columns.
    fn read_window(
        &self,
        ctx: &RequestContext,
        source: &Source,
        offset: usize,
        limit: usize,
        projection: Option<&[String]>,
    ) -> Result<(SchemaRef, Vec<arrow_array::RecordBatch>)> {
        if let Some(reader) = format::reader(source.format) {
            return self.with_input(ctx, source, reader, |input| {
                reader.window(ctx, input, &self.read_options(source), offset, limit)
            });
        }
        if source.is_remote() && !matches!(source.format, Format::Iceberg | Format::Delta) {
            return self.remote_window(ctx, source, offset, limit);
        }
        if is_parquet_dataset(source) {
            return self.read_dataset_window(ctx, source, offset, limit);
        }
        match source.format {
            Format::Parquet => {
                let file = File::open(&source.path)?;
                let mut builder = crate::int96::reader(file, None)?;
                // Column-projection push-down: decode only the requested columns.
                if let Some(cols) = projection.filter(|c| !c.is_empty()) {
                    let mask = ProjectionMask::columns(
                        builder.metadata().file_metadata().schema_descr(),
                        cols.iter().map(String::as_str),
                    );
                    builder = builder.with_projection(mask);
                }
                let bs = limit.clamp(1, self.batch_size);
                builder = builder.with_batch_size(bs);
                if offset > 0 {
                    builder = builder.with_offset(offset);
                }
                builder = builder.with_limit(limit);
                let reader = builder.build().map_err(EngineError::parquet)?;
                // Take the *projected* schema from the reader so it matches the decoded batches.
                let schema = reader.schema();
                let mut batches = Vec::new();
                let mut rows = 0usize;
                for b in reader {
                    ctx.check()?;
                    let b = b.map_err(EngineError::arrow)?;
                    rows += b.num_rows();
                    batches.push(b);
                    if rows >= limit {
                        break;
                    }
                }
                Ok((schema, batches))
            }
            #[cfg(feature = "iceberg")]
            Format::Iceberg => {
                let (plan, files) = self.iceberg_plan(ctx, source)?;
                let schema = self.iceberg_schema(source, &plan, &files)?;
                let batches =
                    self.read_iceberg(ctx, &plan, &files, &schema, offset, limit, None)?;
                Ok((schema, batches))
            }
            #[cfg(feature = "delta")]
            Format::Delta => {
                let (plan, files) = self.delta_plan(ctx, source)?;
                self.read_delta(ctx, &plan, &files, offset, limit)
            }
            other => Err(EngineError::unsupported_format(other, self.name())),
        }
    }

    /// The unified schema of a multi-file Parquet dataset (a directory of `.parquet` files): the
    /// union of every file's columns in first-seen order (all nullable, since a file may omit a
    /// column), plus the summed row count. A column that appears with **conflicting types** across
    /// files is a schema mismatch and errors — the cross-file schema diff.
    fn dataset_schema(
        &self,
        ctx: &RequestContext,
        source: &Source,
    ) -> Result<(SchemaRef, Option<u64>)> {
        let files = crate::source::parquet_files(&source.path)?;
        let layout = self.dataset_layout(ctx, source, &files)?;
        Ok((layout.full.clone(), layout.rows))
    }

    /// The physical layout of a multi-file Parquet dataset: the union of every file's data columns
    /// (first-seen order, all nullable) followed by the Hive-style partition columns parsed from
    /// `key=value` directory names (as `Utf8`, appended after the data columns). Conflicting types
    /// for a data column across files is an error. A partition key that collides with a real data
    /// column is dropped (the file's own column wins), so partition names never shadow data.
    /// Each file is opened through [`crate::confine::open`], confined to `ctx`'s root as it is
    /// opened.
    ///
    /// `files` are the directory's, as [`crate::source::list_parquet_files`] lists them: a read
    /// lists them once and reads the files it laid out, never a file listed after.
    ///
    /// A layout is walked once per directory as it stands and kept ([`LayoutCache`]): a later call
    /// whose listing names the same files, each the same size and last changed at the same time,
    /// for a caller confined to the same root, is given it without opening a footer. A file added,
    /// removed, renamed or rewritten walks again, and on Unix so does any change to a file's
    /// contents or permissions, which moves its status change time ([`FileStamp`]). Elsewhere a
    /// file rewritten in place within the clock's resolution and to the same size is not seen until
    /// something else changes. A layout is kept with the stamps of the files its walk opened.
    fn dataset_layout(
        &self,
        ctx: &RequestContext,
        source: &Source,
        files: &[std::path::PathBuf],
    ) -> Result<Arc<DatasetLayout>> {
        // A caller that has gone is told so, kept layout or not.
        ctx.check()?;
        let key = (
            ctx.root().map(std::path::Path::to_path_buf),
            source.path.clone(),
        );
        if let Some(stamp) = stamp_files(files) {
            if let Some(layout) = self.lock_layouts().get(&key, &stamp) {
                return Ok(layout);
            }
        }
        // Walked without the lock held: another dataset's window does not wait on this one. Kept
        // with the stamps of the files the walk opened, not of the listing before it: a file
        // replaced in between, then put back as it was, is not given the other version's layout.
        let (layout, read) = self.walk_dataset(ctx, source, files)?;
        let layout = Arc::new(layout);
        if let Some(read) = read {
            self.lock_layouts().put(key, read, layout.clone());
        }
        Ok(layout)
    }

    fn lock_layouts(&self) -> std::sync::MutexGuard<'_, LayoutCache> {
        self.layouts.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// [`Self::dataset_layout`]'s walk: every file's footer, opened once, and each opened file's
    /// [`FileStamp`] (none when one cannot be read, and the layout is then not kept).
    fn walk_dataset(
        &self,
        ctx: &RequestContext,
        source: &Source,
        files: &[std::path::PathBuf],
    ) -> Result<(DatasetLayout, Option<Vec<FileStamp>>)> {
        #[cfg(test)]
        if let Some(change) = self.before_walk.lock().unwrap().take() {
            change();
        }
        if files.is_empty() {
            return Err(EngineError::UnsupportedFormat {
                detail: format!("{} contains no .parquet files", source.display()),
            });
        }
        let mut fields: Vec<Field> = Vec::new();
        // The types that each of them has in the files, few of which have one of their own.
        let mut kinds: Vec<Vec<DataType>> = Vec::new();
        let mut index: std::collections::HashMap<String, usize> = std::collections::HashMap::new();
        let mut part_keys: Vec<String> = Vec::new();
        let mut total: i64 = 0;
        let mut file_rows: Vec<u64> = Vec::with_capacity(files.len());
        let mut read: Option<Vec<FileStamp>> = Some(Vec::with_capacity(files.len()));
        for f in files {
            self.footers_read
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let file = crate::confine::open(ctx.root(), f)?;
            // The file this footer is read from, not whatever the path names by the time the
            // layout is kept.
            match (file.metadata(), read.as_mut()) {
                (Ok(meta), Some(stamps)) => stamps.push(FileStamp::of(f, &meta)),
                _ => read = None,
            }
            let footer = ArrowReaderMetadata::load(&file, ArrowReaderOptions::new())
                .map_err(EngineError::parquet)?;
            let rows = footer.metadata().file_metadata().num_rows().max(0);
            total += rows;
            file_rows.push(rows as u64);
            for field in crate::int96::columns(&footer).iter() {
                let i = index.get(field.name()).copied().unwrap_or_else(|| {
                    index.insert(field.name().clone(), fields.len());
                    fields.push(field.as_ref().clone().with_nullable(true));
                    kinds.push(Vec::new());
                    kinds.len() - 1
                });
                if kinds[i].contains(field.data_type()) {
                    continue;
                }
                kinds[i].push(field.data_type().clone());
                let ty = crate::int96::agreed(&kinds[i]).map_err(|[one, here]| {
                    EngineError::UnsupportedFormat {
                        detail: format!(
                            "parquet dataset schema mismatch: column `{}` is `{one}` in one file \
                             but `{here}` in {}",
                            field.name(),
                            f.display()
                        ),
                    }
                })?;
                fields[i].set_data_type(ty);
            }
            // Discover partition keys from this file's `key=value` dirs (first-seen order).
            for (k, _) in crate::source::hive_partitions(f, &source.path) {
                if !index.contains_key(&k) && !part_keys.iter().any(|p| p == &k) {
                    part_keys.push(k);
                }
            }
        }
        // A key seen before a later file showed it to be a data column is that column too.
        part_keys.retain(|k| !index.contains_key(k));
        let data = Arc::new(ArrowSchema::new(fields.clone()));
        for k in &part_keys {
            fields.push(Field::new(k, DataType::Utf8, true));
        }
        let layout = DatasetLayout {
            full: Arc::new(ArrowSchema::new(fields)),
            data,
            part_keys,
            rows: (total >= 0).then_some(total as u64),
            file_rows,
        };
        Ok((layout, read))
    }

    /// Read a `offset..offset+limit` window from a multi-file Parquet dataset: walk the files in
    /// order (skipping whole files by their footer row counts), unify each file's batches to the
    /// dataset's union schema (reorder columns, null-fill any the file omits), and accumulate.
    fn read_dataset_window(
        &self,
        ctx: &RequestContext,
        source: &Source,
        offset: usize,
        limit: usize,
    ) -> Result<(SchemaRef, Vec<RecordBatch>)> {
        let files = crate::source::parquet_files(&source.path)?;
        let layout = self.dataset_layout(ctx, source, &files)?;
        let mut batches = Vec::new();
        let mut to_skip = offset;
        let mut remaining = limit;
        for (i, f) in files.iter().enumerate() {
            if remaining == 0 {
                break;
            }
            // Per file, not per row: a dataset can be thousands of files, and this is the
            // boundary at which abandoning the read costs nothing already read.
            ctx.check()?;
            // A file the window starts after is skipped by the row count its walk kept, unopened.
            let kept = layout.file_rows[i] as usize;
            if to_skip >= kept {
                to_skip -= kept;
                continue;
            }
            self.footers_read
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let file = crate::confine::open(ctx.root(), f)?;
            let mut builder = crate::int96::reader(file, Some(&layout.data))?;
            let frows = builder.metadata().file_metadata().num_rows().max(0) as usize;
            if to_skip >= frows {
                to_skip -= frows; // whole file precedes the window
                continue;
            }
            let bs = remaining.clamp(1, self.batch_size);
            builder = builder.with_batch_size(bs);
            if to_skip > 0 {
                builder = builder.with_offset(to_skip);
            }
            builder = builder.with_limit(remaining);
            let reader = builder.build().map_err(EngineError::parquet)?;
            // This file's Hive partition values — constant across all its rows.
            let parts = crate::source::hive_partitions(f, &source.path);
            let mut got = 0usize;
            for b in reader {
                ctx.check()?;
                let b = b.map_err(EngineError::arrow)?;
                got += b.num_rows();
                let unified = unify_batch(&b, &layout.data)?;
                batches.push(append_partition_cols(unified, &layout, &parts)?);
                if got >= remaining {
                    break;
                }
            }
            remaining = remaining.saturating_sub(got);
            to_skip = 0;
        }
        Ok((layout.full.clone(), batches))
    }

    /// Read a `offset..offset+limit` window from a (possibly pruned) Iceberg [`TablePlan`]:
    /// raw physical batches (delete-free fast path or the deletes filter path) unified to `schema`,
    /// all or some of [`Self::iceberg_schema`]'s columns, by evolution-aware projection. When
    /// `filters` is set (a filtered scan over a delete-free table), non-matching Parquet row groups
    /// are skipped *within* each file.
    #[cfg(feature = "iceberg")]
    #[allow(clippy::too_many_arguments)]
    fn read_iceberg(
        &self,
        ctx: &RequestContext,
        plan: &crate::iceberg::TablePlan,
        files: &DataFiles,
        schema: &SchemaRef,
        offset: usize,
        limit: usize,
        filters: Option<&[FilterSpec]>,
    ) -> Result<Vec<arrow_array::RecordBatch>> {
        // Deletes shift positions so they take the slower read-from-start path; delete-free
        // tables keep the footer-skip fast path (with row-group skipping when filtered).
        if plan.has_deletes() {
            self.read_iceberg_with_deletes(ctx, plan, files, schema, offset, limit)
        } else {
            self.read_iceberg_plain(ctx, plan, files, schema, offset, limit, filters)
        }
    }

    /// Profile a Parquet file from its **footer statistics** — no row scan. Row count, per-column
    /// null count, and min/max come straight from the column chunk statistics (aggregated across
    /// all row groups), so it is near-instant even on huge files. Distinct counts and samples need
    /// the data, so they are left unset (`scanned_rows == 0` marks a footer-derived profile).
    fn profile_from_footer(&self, source: &Source) -> Result<TableProfile> {
        if source.format != Format::Parquet || is_parquet_dataset(source) {
            return Err(EngineError::Other(format!(
                "footer-statistics profiling needs a single Parquet file (got {}); \
                 run `profile` without `--fast` to scan",
                if is_parquet_dataset(source) {
                    "a parquet dataset directory"
                } else {
                    source.format.as_str()
                }
            )));
        }
        let builder = crate::int96::reader(File::open(&source.path)?, None)?;
        let meta = builder.metadata().clone();
        let arrow_schema = builder.schema().clone();
        let parquet_schema = meta.file_metadata().schema_descr();
        let row_count = meta.file_metadata().num_rows().max(0) as u64;
        let row_groups: Vec<_> = meta.row_groups().iter().collect();

        let shown = flatten_schema(&arrow_schema, source.flatten)?;
        let mut columns = Vec::with_capacity(shown.fields().len());
        let mut any_stats = false;
        for field in shown.fields() {
            // Parquet's statistics API reaches top-level columns only, so a flattened struct's
            // fields get no footer stats — just as the struct column itself never had any.
            if arrow_schema.column_with_name(field.name()).is_none() {
                columns.push(ColumnProfile {
                    name: field.name().clone(),
                    data_type: format!("{}", field.data_type()),
                    null_count: 0,
                    // Not 0 nulls: none counted. A file of no rows has none to count.
                    null_count_known: row_count == 0,
                    null_fraction: 0.0,
                    distinct: 0,
                    distinct_capped: false,
                    min: None,
                    max: None,
                    sample: Vec::new(),
                    values: None,
                    histogram: None,
                    top_values: None,
                });
                continue;
            }
            let conv = StatisticsConverter::try_new(field.name(), &arrow_schema, parquet_schema)
                .map_err(EngineError::parquet)?;
            let nulls = conv
                .row_group_null_counts(row_groups.iter().copied())
                .map_err(EngineError::parquet)?;
            let mins = conv
                .row_group_mins(row_groups.iter().copied())
                .map_err(EngineError::parquet)?;
            let maxes = conv
                .row_group_maxes(row_groups.iter().copied())
                .map_err(EngineError::parquet)?;

            // Null count is exact only when every row group reported it — or there are no rows.
            let null_complete = row_count == 0 || (!nulls.is_empty() && nulls.null_count() == 0);
            let null_count: u64 = nulls.iter().flatten().sum();
            let min = array_extreme_str(&mins, false)?;
            let max = array_extreme_str(&maxes, true)?;
            if null_complete || min.is_some() || max.is_some() {
                any_stats = true;
            }
            columns.push(ColumnProfile {
                name: field.name().clone(),
                data_type: format!("{}", field.data_type()),
                null_count: if null_complete { null_count } else { 0 },
                null_count_known: null_complete,
                null_fraction: if null_complete && row_count > 0 {
                    null_count as f64 / row_count as f64
                } else {
                    0.0
                },
                distinct: 0,
                distinct_capped: false,
                min,
                max,
                sample: Vec::new(),
                values: None,
                histogram: None,
                top_values: None,
            });
        }
        if !any_stats {
            return Err(EngineError::Other(format!(
                "{} has no column statistics in its Parquet footer — \
                 run `profile` without `--fast` to scan",
                source.display()
            )));
        }
        Ok(TableProfile {
            source: source.display(),
            engine: self.name().to_string(),
            row_count: Some(row_count),
            scanned_rows: 0, // footer-derived: no rows scanned
            columns,
        })
    }

    /// Read a bounded working set (up to `cap` rows) for a filter/sort scan or `stats`. For an
    /// Iceberg source with filters, prune data files the filters cannot match (statistics
    /// skipping) and read only the survivors — so the bounded window covers the *relevant* files,
    /// not just the first `cap` rows of the whole table. Everything else reads the plain window.
    /// Returns `(schema, batches, rows_read)`.
    fn read_working_set(
        &self,
        ctx: &RequestContext,
        source: &Source,
        filters: &[FilterSpec],
        cap: usize,
    ) -> Result<(SchemaRef, Vec<arrow_array::RecordBatch>, usize)> {
        #[cfg(feature = "iceberg")]
        if source.format == Format::Iceberg && !filters.is_empty() {
            let (plan, files) = self.iceberg_plan(ctx, source)?;
            // The whole table's, whichever files the filters leave.
            let schema = self.iceberg_schema(source, &plan, &files)?;
            let (pruned, _) = crate::iceberg::prune(&plan, filters);
            let batches =
                self.read_iceberg(ctx, &pruned, &files, &schema, 0, cap, Some(filters))?;
            let scanned = batches.iter().map(|b| b.num_rows()).sum();
            return Ok((schema, batches, scanned));
        }
        let _ = filters;
        let (schema, batches) = self.read_window(ctx, source, 0, cap, None)?;
        let scanned = batches.iter().map(|b| b.num_rows()).sum();
        Ok((schema, batches, scanned))
    }

    /// An Iceberg plan's schema and live row count.
    #[cfg(feature = "iceberg")]
    fn iceberg_schema_and_count(
        &self,
        ctx: &RequestContext,
        source: &Source,
        plan: &crate::iceberg::TablePlan,
        files: &DataFiles,
    ) -> Result<(SchemaRef, Option<u64>)> {
        let schema = self.iceberg_schema(source, plan, files)?;
        Ok((schema, self.iceberg_count(ctx, plan, files)?))
    }

    /// The schema an Iceberg plan's rows are read in: the current one its metadata gives. Where the
    /// metadata declares none, or leaves a column's type to a data file, the first data file's
    /// footer is read for it ([`crate::iceberg::target_schema`]).
    #[cfg(feature = "iceberg")]
    fn iceberg_schema(
        &self,
        source: &Source,
        plan: &crate::iceberg::TablePlan,
        files: &DataFiles,
    ) -> Result<SchemaRef> {
        if let Some(schema) = plan.empty_schema() {
            return Ok(schema);
        }
        let first = plan
            .files
            .first()
            .ok_or_else(|| EngineError::UnsupportedFormat {
                detail: format!("iceberg table {} has no data files", source.display()),
            })?;
        if let Some(schema) = plan.metadata_schema() {
            return Ok(schema);
        }
        let file = files.open(plan, first)?;
        match &plan.schema {
            Some(schema) => crate::iceberg::target_schema(plan, schema, file.schema()),
            None => Ok(file.schema().clone()),
        }
    }

    /// An Iceberg plan's live row count: each data file's rows, less the positions its deletes
    /// remove. A file's rows are the count its manifest records, else its footer's, so a table
    /// whose manifests record them all is counted without opening a file.
    ///
    /// `None` when the table has equality deletes: which rows those remove is known only by
    /// reading the data.
    #[cfg(feature = "iceberg")]
    fn iceberg_count(
        &self,
        ctx: &RequestContext,
        plan: &crate::iceberg::TablePlan,
        files: &DataFiles,
    ) -> Result<Option<u64>> {
        if !plan.equality_deletes.is_empty() {
            return Ok(None);
        }
        let mut total: i64 = 0;
        for f in &plan.files {
            let rows = match f.manifest_rows() {
                Some(rows) => rows as i64,
                None => {
                    // One check per file opened — an Iceberg snapshot can name thousands.
                    ctx.check()?;
                    files.open(plan, f)?.metadata().file_metadata().num_rows()
                }
            };
            total += (rows - f.deletes.len() as i64).max(0);
        }
        Ok((total >= 0).then_some(total as u64))
    }

    /// A plain window of `source`, and the table's exact row count when it carries one cheaply
    /// (Parquet carries an exact total in its footer; CSV does not).
    ///
    /// An Iceberg or Delta table is planned once for both: for a table in an object store,
    /// planning is requests for its metadata and manifests, or its log, which the window and the
    /// count would otherwise each make.
    fn window_and_count(
        &self,
        ctx: &RequestContext,
        source: &Source,
        spec: &ScanSpec,
        proj: Option<&[String]>,
    ) -> Result<(SchemaRef, Vec<arrow_array::RecordBatch>, Option<u64>)> {
        #[cfg(feature = "iceberg")]
        if source.format == Format::Iceberg {
            let (plan, files) = self.iceberg_plan(ctx, source)?;
            let mut schema = self.iceberg_schema(source, &plan, &files)?;
            // Without a schema of the table's own, a file is read as it is.
            if let (Some(_), Some(names)) = (&plan.schema, proj) {
                schema = asked_for(&schema, names, source.flatten.is_some());
            }
            let (offset, limit) = (spec.offset, spec.limit);
            let batches = self.read_iceberg(ctx, &plan, &files, &schema, offset, limit, None)?;
            return Ok((schema, batches, self.iceberg_count(ctx, &plan, &files)?));
        }
        // A Delta table likewise: in a store, planning is requests for its log and checkpoint.
        #[cfg(feature = "delta")]
        if source.format == Format::Delta {
            let (plan, files) = self.delta_plan(ctx, source)?;
            let (schema, batches) = self.read_delta(ctx, &plan, &files, spec.offset, spec.limit)?;
            return Ok((schema, batches, Some(self.delta_count(ctx, &plan, &files)?)));
        }
        let (schema, batches) = self.read_window(ctx, source, spec.offset, spec.limit, proj)?;
        Ok((schema, batches, self.row_count(ctx, source)?))
    }

    /// Read a delete-free Iceberg table: walk the current snapshot's data files, skipping whole
    /// files by their footer row counts and pushing the residual offset/limit into the Parquet
    /// reader (row-group skipping). Returns batches of `schema`.
    #[cfg(feature = "iceberg")]
    #[allow(clippy::too_many_arguments)]
    fn read_iceberg_plain(
        &self,
        ctx: &RequestContext,
        plan: &crate::iceberg::TablePlan,
        files: &DataFiles,
        schema: &SchemaRef,
        offset: usize,
        limit: usize,
        filters: Option<&[FilterSpec]>,
    ) -> Result<Vec<arrow_array::RecordBatch>> {
        let mut batches = Vec::new();
        let mut to_skip = offset;
        let mut remaining = limit;
        for f in &plan.files {
            // One check per data file — an Iceberg snapshot can name thousands.
            ctx.check()?;
            // The window is full, so the files after it are not opened: in an object store, opening
            // one is a request for its footer.
            if remaining == 0 {
                break;
            }
            // Nor is a file wholly before the window whose manifest records its rows.
            if let Some(rows) = f.manifest_rows() {
                let rows = usize::try_from(rows).unwrap_or(usize::MAX);
                if to_skip >= rows {
                    to_skip -= rows;
                    continue;
                }
            }
            let file = files.open(plan, f)?;
            let frows = file.metadata().file_metadata().num_rows().max(0) as usize;
            if to_skip >= frows {
                to_skip -= frows; // whole file is before the window — skip it
                continue;
            }
            // In-file row-group skipping (filtered scans only; offset is 0 there, so the
            // footer-skip path above never fires and positions aren't disturbed).
            let selected = filters.and_then(|f| {
                crate::iceberg::select_row_groups(
                    file.metadata(),
                    file.schema(),
                    plan.schema.as_ref(),
                    f,
                )
            });
            let columns = columns_to_read(plan, f, file.schema(), schema, &[])?;
            let want = remaining;
            let mut got = 0usize;
            file.read(
                ctx,
                RowsToRead {
                    batch_size: remaining.clamp(1, self.batch_size),
                    offset: to_skip,
                    limit: Some(remaining),
                    row_groups: selected,
                    columns,
                },
                |b| {
                    got += b.num_rows();
                    batches.push(unify(plan, f, b, schema)?);
                    Ok(got < want)
                },
            )?;
            remaining = remaining.saturating_sub(got);
            to_skip = 0;
        }
        Ok(batches)
    }

    /// Read an Iceberg table that carries merge-on-read deletes. Each data file is read from the
    /// start; rows at deleted **physical positions** are dropped, then rows whose **equality**
    /// keys match an applicable equality-delete (one with a higher sequence number) are dropped;
    /// the surviving (logical) rows across files are accumulated until the `offset..offset+limit`
    /// window is covered, then sliced. Bounded by the window, like the CSV path.
    #[cfg(feature = "iceberg")]
    fn read_iceberg_with_deletes(
        &self,
        ctx: &RequestContext,
        plan: &crate::iceberg::TablePlan,
        files: &DataFiles,
        schema: &SchemaRef,
        offset: usize,
        limit: usize,
    ) -> Result<Vec<arrow_array::RecordBatch>> {
        let want = offset.saturating_add(limit);
        let mut logical: Vec<arrow_array::RecordBatch> = Vec::new();
        let mut got = 0usize;
        for entry in &plan.files {
            // One check per data file — an Iceberg snapshot can name thousands.
            ctx.check()?;
            // The window is covered, so the files after it are not opened.
            if got >= want {
                break;
            }
            let file = files.open(plan, entry)?;
            let eq = applicable_equality_deletes(plan, entry);
            let columns = columns_to_read(plan, entry, file.schema(), schema, &eq)?;
            let mut phys = 0i64;
            file.read(
                ctx,
                RowsToRead {
                    batch_size: self.batch_size,
                    offset: 0,
                    limit: None,
                    row_groups: None,
                    columns,
                },
                |b| {
                    let rows = b.num_rows();
                    let live = drop_positions(b, phys, &entry.deletes)?;
                    phys += rows as i64;
                    let live = apply_equality_deletes(plan, entry, live, &eq)?;
                    got += live.num_rows();
                    if live.num_rows() > 0 {
                        logical.push(unify(plan, entry, live, schema)?);
                    }
                    Ok(got < want)
                },
            )?;
        }
        Ok(super::window_batches(logical, offset, limit))
    }

    // --- object-store (s3://, gs://, az://) reads ------------------------------------------
    // BYO-credential reads over the same code paths as local files. Parquet is read with
    // ranged requests (larger-than-memory preserved); CSV and JSON stream. When the binary
    // lacks the `object-store` feature these return a targeted "rebuild with the feature"
    // error, so a URI never fails with an opaque filesystem message.

    /// Every read here goes through the `_with` wrapper under the identity
    /// [`Self::identity`] resolved, never the bare environment-reading one. That is not a
    /// stylistic preference: the bare wrappers are what this function used to call, so an engine
    /// built for one identity read plain remote Parquet, CSV and JSON as whatever principal the
    /// process carried, while only the Iceberg mirror honoured the caller.
    #[cfg(feature = "object-store")]
    fn remote_schema(
        &self,
        ctx: &RequestContext,
        source: &Source,
    ) -> Result<(SchemaRef, Option<u64>)> {
        let uri = source.path.to_string_lossy();
        let opts = self.identity(ctx, uri.as_ref())?;
        match source.format {
            Format::Parquet => crate::objstore::parquet_schema_with(&uri, opts),
            other => Err(EngineError::unsupported_format(other, self.name())),
        }
    }

    /// Fetch a whole object under the call's identity — what a registry format's reader that does
    /// not stream objects reads a remote file from.
    #[cfg(feature = "object-store")]
    fn fetch_remote(&self, ctx: &RequestContext, source: &Source) -> Result<Vec<u8>> {
        let uri = source.path.to_string_lossy();
        let opts = self.identity(ctx, uri.as_ref())?;
        crate::objstore::fetch_all_with(&uri, opts)
    }

    /// Look an object up under the call's identity, for a reader that streams objects to read
    /// as its bytes arrive.
    #[cfg(feature = "object-store")]
    fn remote_object(
        &self,
        ctx: &RequestContext,
        source: &Source,
    ) -> Result<Box<dyn RemoteObject>> {
        let uri = source.path.to_string_lossy();
        let opts = self.identity(ctx, uri.as_ref())?;
        Ok(Box::new(crate::objstore::object_with(&uri, opts)?))
    }

    #[cfg(feature = "object-store")]
    fn remote_window(
        &self,
        ctx: &RequestContext,
        source: &Source,
        offset: usize,
        limit: usize,
    ) -> Result<(SchemaRef, Vec<arrow_array::RecordBatch>)> {
        let uri = source.path.to_string_lossy();
        // Same identity for every format, resolved before the first byte — see `remote_schema`.
        let opts = self.identity(ctx, uri.as_ref())?;
        match source.format {
            Format::Parquet => {
                crate::objstore::parquet_window_with(&uri, offset, limit, self.batch_size, opts)
            }
            other => Err(EngineError::unsupported_format(other, self.name())),
        }
    }

    #[cfg(not(feature = "object-store"))]
    fn remote_schema(
        &self,
        _ctx: &RequestContext,
        source: &Source,
    ) -> Result<(SchemaRef, Option<u64>)> {
        Err(remote_unavailable(source))
    }

    #[cfg(not(feature = "object-store"))]
    fn fetch_remote(&self, _ctx: &RequestContext, source: &Source) -> Result<Vec<u8>> {
        Err(remote_unavailable(source))
    }

    /// Without the `object-store` feature there is no store to look an object up in.
    #[cfg(not(feature = "object-store"))]
    fn remote_object(
        &self,
        _ctx: &RequestContext,
        source: &Source,
    ) -> Result<Box<dyn RemoteObject>> {
        Err(remote_unavailable(source))
    }

    #[cfg(not(feature = "object-store"))]
    fn remote_window(
        &self,
        _ctx: &RequestContext,
        source: &Source,
        _offset: usize,
        _limit: usize,
    ) -> Result<(SchemaRef, Vec<arrow_array::RecordBatch>)> {
        Err(remote_unavailable(source))
    }
}

/// The data files `engine` reads for `source`, their bytes, and when the table last changed: an
/// Iceberg table's from its current snapshot, wherever it is (this machine, a store, a catalog),
/// as the call's identity; a Delta table's from its log, on this machine or in a store; a Parquet
/// directory's `.parquet` files, which are the files it reads; a single file's, or object's, from
/// itself. Nothing for what this engine reads no files for here.
fn table_files(
    #[cfg_attr(
        not(any(feature = "iceberg", feature = "object-store")),
        allow(unused_variables)
    )]
    engine: &LocalReaderEngine,
    #[cfg_attr(
        not(any(feature = "iceberg", feature = "object-store")),
        allow(unused_variables)
    )]
    ctx: &RequestContext,
    source: &Source,
) -> Result<TableFiles> {
    // A source nothing here resolved is another machine's to read, and a Delta table in a store
    // is one a build without `object-store` does not read.
    if source.is_unresolved()
        || (source.format == Format::Delta && source.is_remote() && !cfg!(feature = "object-store"))
    {
        return Ok(TableFiles::default());
    }
    #[cfg(feature = "iceberg")]
    if source.format == Format::Iceberg {
        let (plan, _) = engine.iceberg_plan(ctx, source)?;
        // A data file the reader skips (ORC, Avro) is still the table's, of a size not known.
        // Rows a catalog keeps in its own database are in no file.
        let skipped = plan.skipped_non_parquet as u64;
        let stored = || plan.files.iter().filter(|f| f.contents.is_none());
        let bytes = if skipped > 0 {
            None
        } else {
            stored().map(|f| f.size).sum()
        };
        return Ok(TableFiles {
            files: Some(stored().count() as u64 + skipped),
            bytes,
            updated_ms: plan.committed_ms,
        });
    }
    #[cfg(feature = "delta")]
    if source.format == Format::Delta {
        let (plan, _) = engine.delta_plan(ctx, source)?;
        return Ok(TableFiles {
            files: Some(plan.files.len() as u64),
            bytes: plan.files.iter().map(|f| f.size).sum(),
            updated_ms: plan.committed_ms,
        });
    }
    if source.is_catalog() || matches!(source.format, Format::Iceberg | Format::Delta) {
        return Ok(TableFiles::default());
    }
    if source.is_remote() {
        #[cfg(feature = "object-store")]
        {
            let uri = source.path.to_string_lossy();
            let (size, modified) =
                crate::objstore::object_meta_with(&uri, engine.identity(ctx, &uri)?)?;
            return Ok(TableFiles {
                files: Some(1),
                bytes: Some(size),
                updated_ms: Some(modified),
            });
        }
        #[cfg(not(feature = "object-store"))]
        return Ok(TableFiles::default());
    }
    if is_parquet_dataset(source) {
        return Ok(local_files(&crate::source::parquet_files(&source.path)?));
    }
    if source.path.is_file() {
        return Ok(local_files(std::slice::from_ref(&source.path)));
    }
    Ok(TableFiles::default())
}

/// These files on this machine: how many, their bytes, and the latest any was modified. Nothing
/// when one cannot be read: a count missing a file would understate.
fn local_files(files: &[std::path::PathBuf]) -> TableFiles {
    let (mut bytes, mut updated_ms) = (0u64, None::<i64>);
    for file in files {
        let Ok(meta) = std::fs::metadata(file) else {
            return TableFiles::default();
        };
        bytes = bytes.saturating_add(meta.len());
        let modified = meta
            .modified()
            .ok()
            .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
            .and_then(|d| i64::try_from(d.as_millis()).ok());
        if let Some(ms) = modified {
            updated_ms = Some(updated_ms.map_or(ms, |at| at.max(ms)));
        }
    }
    TableFiles {
        files: Some(files.len() as u64),
        bytes: Some(bytes),
        updated_ms,
    }
}

/// Is this source a directory of Parquet files (a multi-file dataset) rather than a single file?
pub(crate) fn is_parquet_dataset(source: &Source) -> bool {
    source.format == Format::Parquet && !source.is_remote() && source.path.is_dir()
}

/// The physical layout of a multi-file Parquet dataset: `data` columns (the union of file schemas)
/// followed by `part_keys` Hive partition columns. `full` = `data` ++ partition columns (`Utf8`),
/// and is what dataset reads return; `data` alone is the [`unify_batch`] target per file.
struct DatasetLayout {
    /// Data columns + partition columns — the full dataset schema.
    full: SchemaRef,
    /// Data columns only (the union of file schemas); the per-file unify target.
    data: SchemaRef,
    /// Hive partition column names, appended after the data columns in `full`.
    part_keys: Vec<String>,
    /// Summed row count across files, when known.
    rows: Option<u64>,
    /// Each file's row count from its footer, in the listing's order: what a window skips a file
    /// by without opening it.
    file_rows: Vec<u64>,
}

/// The most directory layouts one engine keeps: the least recently used goes first.
const LAYOUTS_KEPT: usize = 16;

/// A listed file as its layout's walk saw it: a listing that differs in any of these walks again.
#[derive(Debug, PartialEq, Eq)]
struct FileStamp {
    path: std::path::PathBuf,
    len: u64,
    modified: Option<std::time::SystemTime>,
    /// Where the system keeps the file (device, inode) and when its status last changed, to the
    /// nanosecond: another file put at the path, or a change to its permissions, which leaves its
    /// size and last change alone, changes these. No program sets the status change time.
    #[cfg(unix)]
    node: (u64, u64, i64, i64),
}

impl FileStamp {
    fn of(path: &std::path::Path, meta: &std::fs::Metadata) -> FileStamp {
        #[cfg(unix)]
        use std::os::unix::fs::MetadataExt;
        FileStamp {
            path: path.to_path_buf(),
            len: meta.len(),
            modified: meta.modified().ok(),
            #[cfg(unix)]
            node: (meta.dev(), meta.ino(), meta.ctime(), meta.ctime_nsec()),
        }
    }
}

/// Every listed file's [`FileStamp`], as its path names it now, or none when one cannot be read:
/// the walk then says what is wrong with the file.
fn stamp_files(files: &[std::path::PathBuf]) -> Option<Vec<FileStamp>> {
    files
        .iter()
        .map(|f| std::fs::metadata(f).ok().map(|m| FileStamp::of(f, &m)))
        .collect()
}

/// A kept layout's key: the root a caller is confined to, and the directory.
type LayoutKey = (Option<std::path::PathBuf>, std::path::PathBuf);

/// A kept layout: the [`FileStamp`]s of the files its walk opened, the layout, and when it
/// was last used.
type KeptLayout = (Vec<FileStamp>, Arc<DatasetLayout>, u64);

/// Directory layouts already walked, by [`LayoutKey`].
#[derive(Default)]
struct LayoutCache {
    kept: std::collections::HashMap<LayoutKey, KeptLayout>,
    tick: u64,
}

impl LayoutCache {
    /// The layout kept for `key`, if it was walked from a listing stamped `stamp`.
    fn get(&mut self, key: &LayoutKey, stamp: &[FileStamp]) -> Option<Arc<DatasetLayout>> {
        self.tick += 1;
        let tick = self.tick;
        let (kept, layout, used) = self.kept.get_mut(key)?;
        if kept.as_slice() != stamp {
            return None;
        }
        *used = tick;
        Some(layout.clone())
    }

    fn put(&mut self, key: LayoutKey, stamp: Vec<FileStamp>, layout: Arc<DatasetLayout>) {
        if self.kept.len() >= LAYOUTS_KEPT && !self.kept.contains_key(&key) {
            let oldest = self
                .kept
                .iter()
                .min_by_key(|(_, (_, _, used))| *used)
                .map(|(key, _)| key.clone());
            if let Some(oldest) = oldest {
                self.kept.remove(&oldest);
            }
        }
        self.tick += 1;
        self.kept.insert(key, (stamp, layout, self.tick));
    }
}

/// Append the constant Hive partition columns to a data batch already unified to `layout.data`,
/// producing a batch matching `layout.full`. Each partition column carries this file's value for
/// that key (repeated for every row), or nulls when the file's path lacks the key (a mixed-depth
/// layout). Identity when the dataset has no partition columns.
fn append_partition_cols(
    batch: RecordBatch,
    layout: &DatasetLayout,
    parts: &[(String, String)],
) -> Result<RecordBatch> {
    if layout.part_keys.is_empty() {
        return Ok(batch);
    }
    let n = batch.num_rows();
    let mut cols: Vec<ArrayRef> = batch.columns().to_vec();
    for key in &layout.part_keys {
        match parts.iter().find(|(k, _)| k == key) {
            Some((_, v)) => cols.push(Arc::new(StringArray::from(vec![v.clone(); n])) as ArrayRef),
            None => cols.push(arrow_array::new_null_array(&DataType::Utf8, n)),
        }
    }
    RecordBatch::try_new(layout.full.clone(), cols).map_err(EngineError::arrow)
}

/// Reorder/pad a data-file batch to the dataset's union `target` schema: each target column is
/// taken from the batch by name, or null-filled when the file omits it. Types already match by
/// construction (`dataset_schema` rejects conflicts), so no casting is needed.
fn unify_batch(batch: &RecordBatch, target: &SchemaRef) -> Result<RecordBatch> {
    let src = batch.schema();
    let n = batch.num_rows();
    let mut cols: Vec<ArrayRef> = Vec::with_capacity(target.fields().len());
    for tf in target.fields() {
        match src.index_of(tf.name()) {
            Ok(i) => cols.push(crate::int96::in_folder(batch.column(i), tf.data_type())),
            Err(_) => cols.push(arrow_array::new_null_array(tf.data_type(), n)),
        }
    }
    RecordBatch::try_new(target.clone(), cols).map_err(EngineError::arrow)
}

/// The min (`want_max=false`) or max (`want_max=true`) of a per-row-group statistics array,
/// formatted exactly as [`profile_columns`] formats scanned values (same `ArrayFormatter`, same
/// time zones), so a footer-derived profile reads identically to a scanned one. `None` when the
/// array is all-null; an error, as for a scanned profile, when it is in a time zone this build
/// cannot print.
fn array_extreme_str(arr: &ArrayRef, want_max: bool) -> Result<Option<String>> {
    if arr.is_empty() || arr.null_count() == arr.len() {
        return Ok(None);
    }
    // Sort with nulls last so the first index is the extreme non-null value.
    let opts = SortOptions {
        descending: want_max,
        nulls_first: false,
    };
    let Some(pos) = sort_to_indices(arr, Some(opts), None)
        .ok()
        .and_then(|idx| idx.values().first().copied())
    else {
        return Ok(None);
    };
    let arr = crate::zone::printable(arr)?;
    Ok(
        ArrayFormatter::try_new(arr.as_ref(), &FormatOptions::default())
            .ok()
            .map(|fmt| fmt.value(pos as usize).to_string()),
    )
}

/// Error for an object-store URI in a binary built without `--features object-store`.
#[cfg(not(feature = "object-store"))]
fn remote_unavailable(source: &Source) -> EngineError {
    EngineError::UnsupportedFormat {
        detail: format!(
            "{} is an object-store URI, but this binary was built without object-store support — \
             rebuild with `cargo build --features object-store`",
            source.display()
        ),
    }
}

/// A catalog table's root, which relative paths in its metadata resolve against: the `location`
/// its metadata names, when that is where its metadata file is (both in an object store, or both
/// on this machine), else the directory above the metadata file's `metadata/` directory.
#[cfg(feature = "catalog")]
pub(crate) fn table_root(metadata: &[u8], metadata_location: &str) -> String {
    let in_store = crate::source::is_object_uri;
    let named = serde_json::from_slice::<serde_json::Value>(metadata)
        .ok()
        .and_then(|m| m.get("location")?.as_str().map(str::to_string))
        .filter(|l| in_store(l) == in_store(metadata_location));
    named.unwrap_or_else(|| {
        let dir = metadata_location
            .rsplit_once('/')
            .map_or(metadata_location, |(dir, _)| dir);
        dir.strip_suffix("/metadata").unwrap_or(dir).to_string()
    })
}

/// A location on this machine as a path: a `file://` URI or a path. `None` for any other scheme.
#[cfg(feature = "catalog")]
fn local_path(location: &str) -> Option<std::path::PathBuf> {
    if location.starts_with("file:") {
        return url::Url::parse(location).ok()?.to_file_path().ok();
    }
    (!location.contains("://")).then(|| std::path::PathBuf::from(location))
}

/// `e`, saying which credentials the failed read used, since a failure to read a catalog table's
/// files is so often about whose credentials those were.
#[cfg(feature = "catalog")]
fn read_with(
    e: EngineError,
    reference: &crate::catalog::CatalogRef,
    credentials: &str,
) -> EngineError {
    let used = match credentials {
        "vended" => "credentials the catalog vended",
        "catalog" => "the storage keys configured for the catalog",
        _ => "this machine's own credentials, since the catalog vended none",
    };
    let note = format!("(reading {reference} with {used})");
    match e {
        EngineError::Forbidden(m) => EngineError::Forbidden(format!("{m} {note}")),
        EngineError::Other(m) => EngineError::Other(format!("{m} {note}")),
        EngineError::Remote(m) => EngineError::Remote(format!("{m} {note}")),
        other => other,
    }
}

/// A table loaded through its catalog: its current metadata and root, and where its files are.
#[cfg(feature = "catalog")]
struct CatalogTable {
    reference: crate::catalog::CatalogRef,
    how: Planned,
    /// The table's root, which relative paths in its metadata resolve against.
    table: String,
    place: CatalogPlace,
}

#[cfg(feature = "catalog")]
impl CatalogTable {
    /// The format the table is in, as reads report it.
    fn format(&self) -> &'static str {
        match &self.how {
            Planned::Metadata(_) => Format::Iceberg.as_str(),
            Planned::By(planner) => planner.format(),
        }
    }
}

/// How a catalog's table is planned: from the Iceberg metadata its catalog handed over, or by its
/// catalog (a DuckLake's).
#[cfg(feature = "catalog")]
enum Planned {
    Metadata(bytes::Bytes),
    By(std::sync::Arc<dyn crate::catalog::PlanTable>),
}

/// What a read of a catalog's table reports beside its rows: whose credentials read its files,
/// when they are in an object store, and the format it is in.
#[cfg(feature = "catalog")]
struct CatalogRead {
    credentials: Option<&'static str>,
    format: &'static str,
}

#[cfg(feature = "catalog")]
impl CatalogRead {
    fn new(credentials: Option<&'static str>, format: &'static str) -> CatalogRead {
        CatalogRead {
            credentials,
            format,
        }
    }
}

/// Where a catalog's table is read from: an object store, with whose credentials (`vended`,
/// `catalog` or `ambient`), or this machine.
#[cfg(feature = "catalog")]
enum CatalogPlace {
    Store(crate::objstore::Stores, &'static str),
    Local(std::path::PathBuf),
}

/// Where an Iceberg or Delta plan's data files are read from: this machine, or the object store
/// the table is in, by ranged requests, as the identity that planned it.
#[cfg(any(feature = "iceberg", feature = "delta"))]
enum DataFiles {
    Local,
    #[cfg(feature = "object-store")]
    Store(crate::objstore::Stores),
}

#[cfg(any(feature = "iceberg", feature = "delta"))]
impl DataFiles {
    /// Open one of an Iceberg plan's data files: its footer is read, its rows are not yet. A file
    /// the plan holds the bytes of (rows a catalog keeps itself) is read from them.
    #[cfg(feature = "iceberg")]
    fn open(
        &self,
        plan: &crate::iceberg::TablePlan,
        file: &crate::iceberg::DataFileEntry,
    ) -> Result<ParquetFile> {
        let options = crate::iceberg::reader_options();
        if let Some(bytes) = &file.contents {
            let builder =
                ParquetRecordBatchReaderBuilder::try_new_with_options(bytes.clone(), options);
            return Ok(ParquetFile::Memory(builder.map_err(EngineError::parquet)?));
        }
        self.open_with(&file.path, file.size, options, |footer| {
            plan.settled(footer)
        })
    }

    /// Open the data file at `path` (a URI, in a store), whose size the plan may record: its
    /// footer is read, its rows are not yet.
    #[cfg(feature = "delta")]
    fn open_at(&self, path: &std::path::Path, size: Option<u64>) -> Result<ParquetFile> {
        self.open_with(path, size, ArrowReaderOptions::new(), |footer| {
            crate::int96::settled(footer, None)
        })
    }

    /// Open the file at `path` with `options`, to be read as `settle` says once its footer is known.
    fn open_with(
        &self,
        path: &std::path::Path,
        size: Option<u64>,
        options: ArrowReaderOptions,
        settle: impl FnOnce(ArrowReaderMetadata) -> Result<ArrowReaderMetadata>,
    ) -> Result<ParquetFile> {
        #[cfg(not(feature = "object-store"))]
        let _ = size;
        match self {
            DataFiles::Local => {
                let file = File::open(path)?;
                let footer = ArrowReaderMetadata::load(&file, options);
                let footer = settle(footer.map_err(EngineError::parquet)?)?;
                Ok(ParquetFile::Local(
                    ParquetRecordBatchReaderBuilder::new_with_metadata(file, footer),
                ))
            }
            #[cfg(feature = "object-store")]
            DataFiles::Store(stores) => Ok(ParquetFile::Remote(stores.parquet(
                &path.to_string_lossy(),
                size,
                options,
                settle,
            )?)),
        }
    }
}

/// A Parquet data file opened for reading: from disk, or from an object store by ranged requests,
/// which fetch only the row groups and columns a read asks for.
#[cfg(any(feature = "iceberg", feature = "delta"))]
enum ParquetFile {
    Local(ParquetRecordBatchReaderBuilder<File>),
    /// A file whose bytes the plan holds: rows a DuckLake catalog keeps in its own database.
    #[cfg(feature = "iceberg")]
    Memory(ParquetRecordBatchReaderBuilder<bytes::Bytes>),
    #[cfg(feature = "object-store")]
    Remote(
        parquet::arrow::ParquetRecordBatchStreamBuilder<
            parquet::arrow::async_reader::ParquetObjectReader,
        >,
    ),
}

/// Which of a Parquet file's rows to read, set on its reader the same way wherever the file is.
#[cfg(any(feature = "iceberg", feature = "delta"))]
struct RowsToRead {
    batch_size: usize,
    offset: usize,
    limit: Option<usize>,
    row_groups: Option<Vec<usize>>,
    /// The file's top-level columns to read, by index: every column when `None`.
    columns: Option<Vec<usize>>,
}

#[cfg(any(feature = "iceberg", feature = "delta"))]
impl RowsToRead {
    fn apply<T>(
        self,
        mut builder: parquet::arrow::arrow_reader::ArrowReaderBuilder<T>,
    ) -> parquet::arrow::arrow_reader::ArrowReaderBuilder<T> {
        builder = builder.with_batch_size(self.batch_size);
        if self.offset > 0 {
            builder = builder.with_offset(self.offset);
        }
        if let Some(limit) = self.limit {
            builder = builder.with_limit(limit);
        }
        if let Some(row_groups) = self.row_groups {
            builder = builder.with_row_groups(row_groups);
        }
        if let Some(columns) = self.columns {
            let mask = ProjectionMask::roots(builder.parquet_schema(), columns);
            builder = builder.with_projection(mask);
        }
        builder
    }
}

#[cfg(any(feature = "iceberg", feature = "delta"))]
impl ParquetFile {
    /// The file's own Arrow schema. A Delta read takes the log's, and finds its columns in it.
    #[cfg(any(feature = "iceberg", all(feature = "delta", feature = "sql")))]
    fn schema(&self) -> &SchemaRef {
        match self {
            ParquetFile::Local(builder) => builder.schema(),
            #[cfg(feature = "iceberg")]
            ParquetFile::Memory(builder) => builder.schema(),
            #[cfg(feature = "object-store")]
            ParquetFile::Remote(builder) => builder.schema(),
        }
    }

    fn metadata(&self) -> &Arc<parquet::file::metadata::ParquetMetaData> {
        match self {
            ParquetFile::Local(builder) => builder.metadata(),
            #[cfg(feature = "iceberg")]
            ParquetFile::Memory(builder) => builder.metadata(),
            #[cfg(feature = "object-store")]
            ParquetFile::Remote(builder) => builder.metadata(),
        }
    }

    /// Read `rows`, handing each batch to `each` until it returns `false` or the rows run out.
    ///
    /// The call's deadline and cancellation are checked before each batch: from an object store,
    /// a batch can be a ranged request for a row group, so a read that stopped being wanted stops
    /// requesting rather than finishing the file.
    fn read(
        self,
        ctx: &RequestContext,
        rows: RowsToRead,
        mut each: impl FnMut(RecordBatch) -> Result<bool>,
    ) -> Result<()> {
        match self {
            ParquetFile::Local(builder) => {
                for batch in rows.apply(builder).build().map_err(EngineError::parquet)? {
                    ctx.check()?;
                    if !each(batch.map_err(EngineError::arrow)?)? {
                        break;
                    }
                }
            }
            #[cfg(feature = "iceberg")]
            ParquetFile::Memory(builder) => {
                for batch in rows.apply(builder).build().map_err(EngineError::parquet)? {
                    ctx.check()?;
                    if !each(batch.map_err(EngineError::arrow)?)? {
                        break;
                    }
                }
            }
            #[cfg(feature = "object-store")]
            ParquetFile::Remote(builder) => {
                use futures::StreamExt;
                let mut stream = rows.apply(builder).build().map_err(EngineError::parquet)?;
                loop {
                    ctx.check()?;
                    let Some(batch) = crate::objstore::block_on(stream.next()) else {
                        break;
                    };
                    if !each(batch.map_err(EngineError::parquet)?)? {
                        break;
                    }
                }
            }
        }
        Ok(())
    }
}

/// An Iceberg table planned once, for a reader that reads it a data file at a time: SQL's
/// ([`crate::engine::sql`]), which reads the files in partitions as each query asks for them.
///
/// Planned as the grid plans the table ([`LocalReaderEngine::iceberg_plan`]): from disk, through an
/// object store as the call's identity, or through a catalog, a DuckLake's own planner included.
/// Its files are read through the stores resolved then, never resolved again as they are read.
#[cfg(all(feature = "iceberg", feature = "sql"))]
pub(crate) struct PlannedIceberg {
    plan: crate::iceberg::TablePlan,
    files: DataFiles,
    /// The table's schema, by the rule the grid's read follows ([`Self::schema`]).
    schema: SchemaRef,
}

#[cfg(all(feature = "iceberg", feature = "sql"))]
impl LocalReaderEngine {
    /// Plan the Iceberg table `source` names for [`PlannedTable::read_file`], and settle its
    /// schema as the grid's read does ([`Self::iceberg_schema`]), which refuses a plan with no data
    /// files unless its metadata gives the whole schema.
    pub(crate) fn plan_iceberg(
        &self,
        ctx: &RequestContext,
        source: &Source,
    ) -> Result<PlannedIceberg> {
        let (plan, files) = self.iceberg_plan(ctx, source)?;
        let schema = self.iceberg_schema(source, &plan, &files)?;
        Ok(PlannedIceberg {
            plan,
            files,
            schema,
        })
    }
}

#[cfg(all(feature = "iceberg", feature = "sql"))]
impl PlannedTable for PlannedIceberg {
    /// The table's schema: the metadata's current one, its types the first data file's where the
    /// metadata maps none; or, when the metadata declares no schema, the first data file's own.
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    fn files(&self) -> usize {
        self.plan.files.len()
    }

    /// A value of the column's own kind, as the files' statistics can compare it
    /// ([`stats_filter`]).
    fn prunes(&self, compare: &Compare) -> bool {
        stats_filter(&self.schema, compare).is_some()
    }

    /// The data files the grid's filtered read would not skip by their statistics and partitions
    /// ([`crate::iceberg::keep_mask`]).
    fn may_match(&self, compares: &[Compare]) -> Vec<usize> {
        let filters: Vec<FilterSpec> = compares
            .iter()
            .filter_map(|c| stats_filter(&self.schema, c))
            .collect();
        if filters.is_empty() {
            return (0..self.plan.files.len()).collect();
        }
        crate::iceberg::keep_mask(&self.plan, &filters)
            .into_iter()
            .enumerate()
            .filter_map(|(i, keep)| keep.then_some(i))
            .collect()
    }

    /// Read data file `i`'s live rows of `columns`, `batch_size` to a batch, and hand them to
    /// `each` until it returns `false`. Returns whether it never did.
    ///
    /// Only the file's columns that `columns` and the deletes need are read: each of `columns`, and
    /// the key columns of each equality delete that applies to the file
    /// ([`applicable_equality_deletes`]), found by the table's rules
    /// ([`crate::iceberg::ColumnRules`]). A query of no columns reads only the row counts. A table whose
    /// metadata declares no schema reads each file as it reads its first: by position.
    ///
    /// The file is read from its first row, as the grid's read of a table with deletes reads it: the
    /// rows at the positions its positional deletes name are dropped, then the rows an equality
    /// delete that applies to the file matches. Each batch is then unified to `columns` by field id
    /// ([`crate::iceberg::project_batch`]): a file written under an older schema has its renamed
    /// columns found, its promoted types cast and the columns it predates filled.
    fn read_file(
        &self,
        ctx: &RequestContext,
        i: usize,
        batch_size: usize,
        columns: &ScanColumns,
        each: &mut dyn FnMut(RecordBatch) -> Result<bool>,
    ) -> Result<bool> {
        ctx.check()?;
        let entry = &self.plan.files[i];
        let eq = applicable_equality_deletes(&self.plan, entry);
        let file = self.files.open(&self.plan, entry)?;
        let keys = eq.iter().flat_map(|d| d.field_ids.iter().copied());
        // The file's columns to read, and — by position, for a table with no schema — where each
        // of `columns` is among them.
        let (read, at) = match &self.plan.schema {
            Some(_) => (
                crate::iceberg::file_columns(
                    &self.plan,
                    entry,
                    file.schema(),
                    &columns.schema,
                    keys,
                )?,
                None,
            ),
            None => {
                let width = file.schema().fields().len();
                if width != self.schema.fields().len() {
                    return Err(EngineError::Other(format!(
                        "iceberg data file {} has {width} columns, and the table's first has {}",
                        entry.path.display(),
                        self.schema.fields().len()
                    )));
                }
                let wanted: Vec<usize> = match &columns.indices {
                    Some(indices) => indices.clone(),
                    None => (0..width).collect(),
                };
                let mut read = crate::iceberg::file_columns(
                    &self.plan,
                    entry,
                    file.schema(),
                    &arrow_schema::Schema::empty(),
                    keys,
                )?;
                read.extend(&wanted);
                read.sort_unstable();
                read.dedup();
                let at: Vec<usize> = wanted
                    .iter()
                    .map(|w| read.partition_point(|r| r < w))
                    .collect();
                (read, Some(at))
            }
        };
        let mut phys = 0i64;
        let mut more = true;
        file.read(
            ctx,
            RowsToRead {
                batch_size: batch_size.max(1),
                offset: 0,
                limit: None,
                row_groups: None,
                columns: Some(read),
            },
            |batch| {
                let rows = batch.num_rows();
                let live = drop_positions(batch, phys, &entry.deletes)?;
                phys += rows as i64;
                let live = apply_equality_deletes(&self.plan, entry, live, &eq)?;
                if live.num_rows() == 0 {
                    more = each(RecordBatch::new_empty(columns.schema.clone()))?;
                    return Ok(more);
                }
                let live = match &at {
                    None => {
                        crate::iceberg::project_batch(&self.plan, entry, &live, &columns.schema)?
                    }
                    Some(at) => RecordBatch::try_new_with_options(
                        columns.schema.clone(),
                        at.iter().map(|&c| live.column(c).clone()).collect(),
                        &arrow_array::RecordBatchOptions::new()
                            .with_row_count(Some(live.num_rows())),
                    )
                    .map_err(EngineError::arrow)?,
                };
                more = each(live)?;
                Ok(more)
            },
        )?;
        Ok(more)
    }
}

#[cfg(all(feature = "iceberg", feature = "sql"))]
impl crate::engine::sql::by_file::KnownFiles for PlannedIceberg {
    fn id(&self) -> Option<&str> {
        self.plan.table_uuid.as_deref()
    }

    fn unread(&self) -> Option<String> {
        let n = self.plan.skipped_non_parquet;
        (n > 0).then(|| format!("{n} of the table's data files are not Parquet, and are not read"))
    }

    fn keys(&self, all: crate::engine::sql::by_file::Key) -> Vec<crate::engine::sql::by_file::Key> {
        // A table whose metadata has no schema is read by position, by its first file's.
        self.plan.file_keys(match &self.plan.schema {
            Some(_) => all,
            None => all.with(format!("{:?}", self.schema)),
        })
    }
}

/// A Delta table planned once, for a reader that reads it a data file at a time: SQL's
/// ([`crate::engine::sql`]), which reads the files in partitions as each query asks for them.
///
/// Planned as the grid plans the table ([`LocalReaderEngine::delta_plan`]): by replaying its log,
/// on this machine or in an object store as the call's identity. Its files are read through the
/// stores resolved then, never resolved again as they are read.
#[cfg(all(feature = "delta", feature = "sql"))]
pub(crate) struct PlannedDelta {
    plan: crate::engine::delta::TablePlan,
    files: DataFiles,
    /// The log's schema, partition columns in their places ([`crate::engine::delta::schema`]).
    schema: SchemaRef,
}

#[cfg(all(feature = "delta", feature = "sql"))]
impl LocalReaderEngine {
    /// Plan the Delta table `source` names for [`PlannedTable::read_file`]. Its schema is the
    /// log's, so a table with no live files reads as no rows of it, as the grid reads it. A table
    /// the replay refuses (deletion vectors, column mapping) is refused here, as the grid refuses
    /// it.
    pub(crate) fn plan_delta(&self, ctx: &RequestContext, source: &Source) -> Result<PlannedDelta> {
        let (plan, files) = self.delta_plan(ctx, source)?;
        let schema = crate::engine::delta::schema(&plan)?;
        Ok(PlannedDelta {
            plan,
            files,
            schema,
        })
    }
}

#[cfg(all(feature = "delta", feature = "sql"))]
impl PlannedDelta {
    /// The type of the partition column `compare` compares, when a file's partition value shows
    /// whether the comparison holds for its rows: the value is of the column's own type, and one
    /// whose values compare without question — a boolean, an integer, a string, a date, a
    /// timestamp or a decimal, never a float, whose NaN and signed zeros are not worth ruling a
    /// file out by.
    fn partition_type(&self, compare: &Compare) -> Option<&DataType> {
        let partition = self
            .plan
            .schema
            .fields
            .iter()
            .any(|f| f.is_partition && f.name == compare.column);
        if !partition {
            return None;
        }
        let dt = self
            .schema
            .field_with_name(&compare.column)
            .ok()?
            .data_type();
        let ordered = matches!(
            dt,
            DataType::Boolean
                | DataType::Int8
                | DataType::Int16
                | DataType::Int32
                | DataType::Int64
                | DataType::UInt8
                | DataType::UInt16
                | DataType::UInt32
                | DataType::UInt64
                | DataType::Utf8
                | DataType::Date32
                | DataType::Timestamp(..)
                | DataType::Decimal128(..)
        );
        (ordered && *dt == compare.value.data_type()).then_some(dt)
    }
}

#[cfg(all(feature = "delta", feature = "sql"))]
impl PlannedTable for PlannedDelta {
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    fn files(&self) -> usize {
        self.plan.files.len()
    }

    /// A comparison of a partition column with a value of the column's type
    /// ([`PlannedDelta::partition_type`]) rules out the files whose partition value it does not
    /// hold for.
    fn prunes(&self, compare: &Compare) -> bool {
        self.partition_type(compare).is_some()
    }

    /// The files whose partition values every comparison of a partition column holds for, as SQL
    /// compares the rows of the file, each of which holds the file's value: the value as a read of
    /// the file builds the column ([`crate::engine::delta::partition_array`]), null where the log
    /// has none or it does not read as the column's type, and a comparison with null holds for no
    /// row. Each distinct value is compared once.
    fn may_match(&self, compares: &[Compare]) -> Vec<usize> {
        let compares: Vec<(&Compare, &DataType)> = compares
            .iter()
            .filter_map(|compare| Some((compare, self.partition_type(compare)?)))
            .collect();
        let mut held: Vec<std::collections::HashMap<Option<&str>, bool>> =
            vec![Default::default(); compares.len()];
        (0..self.plan.files.len())
            .filter(|&i| {
                let file = &self.plan.files[i];
                compares
                    .iter()
                    .zip(held.iter_mut())
                    .all(|((compare, dt), held)| {
                        let value = file
                            .partition_values
                            .get(&compare.column)
                            .and_then(|v| v.as_deref());
                        *held.entry(value).or_insert_with(|| {
                            let cell = crate::engine::delta::partition_array(value, dt, 1);
                            compare.holds(&cell).unwrap_or(true)
                        })
                    })
            })
            .collect()
    }

    /// Data file `i` is read from its first row, as the grid's read of it, for the data columns of
    /// `columns` alone, found by name ([`crate::engine::delta::file_columns`]); a query of no
    /// column, or of partition columns only, reads the row counts. Each batch is put in the shape
    /// of `columns` ([`crate::engine::delta::project_file_batch`]): its partition columns filled
    /// from the file's `partitionValues`, a column the file predates filled with nulls.
    fn read_file(
        &self,
        ctx: &RequestContext,
        i: usize,
        batch_size: usize,
        columns: &ScanColumns,
        each: &mut dyn FnMut(RecordBatch) -> Result<bool>,
    ) -> Result<bool> {
        ctx.check()?;
        let entry = &self.plan.files[i];
        let file = self.files.open_at(&entry.path, entry.size)?;
        let read = crate::engine::delta::file_columns(file.schema(), &columns.schema, &self.plan);
        let mut more = true;
        file.read(
            ctx,
            RowsToRead {
                batch_size: batch_size.max(1),
                offset: 0,
                limit: None,
                row_groups: None,
                columns: Some(read),
            },
            |batch| {
                more = each(crate::engine::delta::project_file_batch(
                    &batch,
                    &columns.schema,
                    &self.plan,
                    entry,
                )?)?;
                Ok(more)
            },
        )?;
        Ok(more)
    }
}

#[cfg(all(feature = "delta", feature = "sql"))]
impl crate::engine::sql::by_file::KnownFiles for PlannedDelta {
    fn id(&self) -> Option<&str> {
        self.plan.table_id.as_deref()
    }

    /// Nothing: a table with a file this reader does not read is refused as it is planned.
    fn unread(&self) -> Option<String> {
        None
    }

    fn keys(&self, all: crate::engine::sql::by_file::Key) -> Vec<crate::engine::sql::by_file::Key> {
        let all = all.with(format!("{:?}", self.plan.schema));
        let key = |file: &crate::engine::delta::AddFile| {
            let crate::engine::delta::AddFile {
                path,
                partition_values,
                size,
                modified_ms,
                // Said of the rows, and not gone by in reading them. A checkpoint may drop them.
                num_records: _,
                stats: _,
            } = file;
            let values: std::collections::BTreeMap<_, _> = partition_values.iter().collect();
            all.clone()
                .with(path.as_os_str().as_encoded_bytes())
                .with(format!("{size:?} {modified_ms:?}"))
                .with(format!("{values:?}"))
        };
        self.plan.files.iter().map(key).collect()
    }
}

/// A directory of Parquet files laid out once, for a reader that reads it a data file at a time:
/// SQL's ([`crate::engine::sql`]), which reads the files in partitions as each query asks for them.
///
/// Laid out as the grid lays the directory out ([`LocalReaderEngine::dataset_layout`]): its files
/// listed once, every file's footer read for the union of their columns, and the `key=value`
/// directories each file sits under read for its partition columns. Each file is opened again as
/// it is read, confined to the call's root as it is opened.
#[cfg(feature = "sql")]
pub(crate) struct PlannedDataset {
    files: Vec<std::path::PathBuf>,
    /// Each file's `key=value` directories, outermost first ([`crate::source::hive_partitions`]).
    parts: Vec<Vec<(String, String)>>,
    layout: Arc<DatasetLayout>,
}

#[cfg(feature = "sql")]
impl LocalReaderEngine {
    /// Lay out the directory of Parquet files `source` names for [`PlannedTable::read_file`], as
    /// the grid lays it out. A directory with no Parquet file, or whose files give a column two
    /// types, is refused here, as the grid refuses it.
    pub(crate) fn plan_dataset(
        &self,
        ctx: &RequestContext,
        source: &Source,
    ) -> Result<PlannedDataset> {
        let files = crate::source::parquet_files(&source.path)?;
        let layout = self.dataset_layout(ctx, source, &files)?;
        let parts = files
            .iter()
            .map(|f| crate::source::hive_partitions(f, &source.path))
            .collect();
        Ok(PlannedDataset {
            files,
            parts,
            layout,
        })
    }

    /// Lay out the one file `source` names as [`Self::plan_dataset`] does a directory, but for its
    /// columns, which are as they are in it.
    pub(crate) fn plan_file(
        &self,
        ctx: &RequestContext,
        source: &Source,
    ) -> Result<PlannedDataset> {
        let file = crate::confine::open(ctx.root(), &source.path)?;
        let file = crate::int96::reader(file, None)?;
        let rows = file.metadata().file_metadata().num_rows().max(0) as u64;
        let layout = DatasetLayout {
            full: file.schema().clone(),
            data: file.schema().clone(),
            part_keys: Vec::new(),
            rows: Some(rows),
            file_rows: vec![rows],
        };
        Ok(PlannedDataset {
            files: vec![source.path.clone()],
            parts: vec![Vec::new()],
            layout: Arc::new(layout),
        })
    }
}

#[cfg(feature = "sql")]
impl PlannedDataset {
    /// Data file `i`'s value of partition column `key`: the value the directory named for `key`
    /// it sits under gives, or none when it sits under no such directory.
    fn partition_value(&self, i: usize, key: &str) -> Option<&str> {
        self.parts[i]
            .iter()
            .find(|(k, _)| k == key)
            .map(|(_, v)| v.as_str())
    }
}

#[cfg(feature = "sql")]
impl PlannedTable for PlannedDataset {
    fn schema(&self) -> &SchemaRef {
        &self.layout.full
    }

    fn files(&self) -> usize {
        self.files.len()
    }

    /// A comparison of a partition column with a string rules out the files whose directory's
    /// value it does not hold for: a partition column is text, and a string compares with it as
    /// text.
    fn prunes(&self, compare: &Compare) -> bool {
        self.layout.part_keys.contains(&compare.column)
            && compare.value.data_type() == DataType::Utf8
    }

    /// The files whose partition values every comparison of a partition column holds for, as SQL
    /// compares the rows of the file, each of which holds the file's value: the text of the
    /// directory it sits under, or null where it sits under none, and a comparison with null holds
    /// for no row. Each distinct value is compared once.
    fn may_match(&self, compares: &[Compare]) -> Vec<usize> {
        let compares: Vec<&Compare> = compares.iter().filter(|c| self.prunes(c)).collect();
        let mut held: Vec<std::collections::HashMap<Option<&str>, bool>> =
            vec![Default::default(); compares.len()];
        (0..self.files.len())
            .filter(|&i| {
                compares.iter().zip(held.iter_mut()).all(|(compare, held)| {
                    let value = self.partition_value(i, &compare.column);
                    *held.entry(value).or_insert_with(|| {
                        let cell: ArrayRef = Arc::new(StringArray::from(vec![value]));
                        compare.holds(&cell).unwrap_or(true)
                    })
                })
            })
            .collect()
    }

    /// Data file `i` is read from its first row, as the grid's read of it, for the data columns of
    /// `columns` it has alone, found by name; a query of no column, or of partition columns only,
    /// reads the row counts. Each batch is put in the shape of `columns`, as the grid's read puts
    /// it in the directory's: a data column the file lacks null, a partition column the text of
    /// the directory the file sits under, null where it sits under none.
    fn read_file(
        &self,
        ctx: &RequestContext,
        i: usize,
        batch_size: usize,
        columns: &ScanColumns,
        each: &mut dyn FnMut(RecordBatch) -> Result<bool>,
    ) -> Result<bool> {
        ctx.check()?;
        let data = self.layout.data.fields().len();
        let indices: Vec<usize> = match &columns.indices {
            Some(indices) => indices.clone(),
            None => (0..self.layout.full.fields().len()).collect(),
        };
        let file = crate::confine::open(ctx.root(), &self.files[i])?;
        let builder = crate::int96::reader(file, Some(&self.layout.data))?;
        let wanted: Vec<&str> = indices
            .iter()
            .filter(|&&j| j < data)
            .map(|&j| self.layout.data.field(j).name().as_str())
            .collect();
        let roots: Vec<usize> = builder
            .schema()
            .fields()
            .iter()
            .enumerate()
            .filter(|(_, f)| wanted.contains(&f.name().as_str()))
            .map(|(root, _)| root)
            .collect();
        let mask = ProjectionMask::roots(builder.parquet_schema(), roots);
        let reader = builder
            .with_projection(mask)
            .with_batch_size(batch_size.max(1))
            .build()
            .map_err(EngineError::parquet)?;
        for batch in reader {
            ctx.check()?;
            let batch = batch.map_err(EngineError::arrow)?;
            let n = batch.num_rows();
            let cells: Vec<ArrayRef> = indices
                .iter()
                .zip(columns.schema.fields())
                .map(|(&j, field)| {
                    if j < data {
                        return match batch.column_by_name(field.name()) {
                            Some(column) => crate::int96::in_folder(column, field.data_type()),
                            None => arrow_array::new_null_array(field.data_type(), n),
                        };
                    }
                    match self.partition_value(i, field.name()) {
                        Some(v) => Arc::new(StringArray::from(vec![v; n])) as ArrayRef,
                        None => arrow_array::new_null_array(&DataType::Utf8, n),
                    }
                })
                .collect();
            let batch = RecordBatch::try_new_with_options(
                columns.schema.clone(),
                cells,
                &arrow_array::RecordBatchOptions::new().with_row_count(Some(n)),
            )
            .map_err(EngineError::arrow)?;
            if !each(batch)? {
                return Ok(false);
            }
        }
        Ok(true)
    }
}

/// The equality deletes of `plan` that apply to data file `entry`: those with a strictly higher
/// sequence number (so rows re-inserted after a delete survive), written under an unpartitioned
/// spec or under the file's own spec and partition (so a delete written for one partition, or
/// under another spec, does not reach into this file): see
/// [`crate::iceberg::EqualityDelete::reaches`], which only skips a delete when it provably does not
/// apply.
#[cfg(feature = "iceberg")]
fn applicable_equality_deletes<'a>(
    plan: &'a crate::iceberg::TablePlan,
    entry: &crate::iceberg::DataFileEntry,
) -> Vec<&'a crate::iceberg::EqualityDelete> {
    plan.equality_deletes
        .iter()
        .filter(|d| d.reaches(entry, plan.single_partition_spec))
        .collect()
}

/// Drop the rows of `batch` whose **physical** position (`phys_start + row_index`) is in `del`
/// — merge-on-read positional deletes. Identity when nothing in this batch's range is deleted.
#[cfg(feature = "iceberg")]
fn drop_positions(
    batch: arrow_array::RecordBatch,
    phys_start: i64,
    del: &std::collections::BTreeSet<i64>,
) -> Result<arrow_array::RecordBatch> {
    if del.is_empty() {
        return Ok(batch);
    }
    let n = batch.num_rows();
    let mut any = false;
    let keep: Vec<bool> = (0..n)
        .map(|i| {
            let deleted = del.contains(&(phys_start + i as i64));
            any |= deleted;
            !deleted
        })
        .collect();
    if !any {
        return Ok(batch);
    }
    let mask = arrow_array::BooleanArray::from(keep);
    arrow_select::filter::filter_record_batch(&batch, &mask).map_err(EngineError::arrow)
}

/// `schema`'s columns that `names` asks for, or all of them when it names none: a name is a
/// column's, or, of a `flattened` one, of a field inside it (`user.geo.lat`).
#[cfg(feature = "iceberg")]
fn asked_for(schema: &SchemaRef, names: &[String], flattened: bool) -> SchemaRef {
    let within = |name: &str, column: &str| {
        let rest = name.strip_prefix(column);
        rest.is_some_and(|rest| {
            rest.is_empty() || (flattened && rest.starts_with(super::flatten::SEPARATOR))
        })
    };
    let asked = |f: &&arrow_schema::FieldRef| names.iter().any(|name| within(name, f.name()));
    let fields: Vec<_> = schema.fields().iter().filter(asked).cloned().collect();
    if fields.is_empty() {
        return schema.clone();
    }
    Arc::new(arrow_schema::Schema::new(fields))
}

/// The columns of data file `entry` that a read of its live rows into `schema` needs, those
/// `deletes` compare among them: every one when the metadata declares no schema to find them by.
#[cfg(feature = "iceberg")]
fn columns_to_read(
    plan: &crate::iceberg::TablePlan,
    entry: &crate::iceberg::DataFileEntry,
    file: &SchemaRef,
    schema: &SchemaRef,
    deletes: &[&crate::iceberg::EqualityDelete],
) -> Result<Option<Vec<usize>>> {
    if plan.schema.is_none() {
        return Ok(None);
    }
    let keys = deletes.iter().flat_map(|d| d.field_ids.iter().copied());
    crate::iceberg::file_columns(plan, entry, file, schema, keys).map(Some)
}

/// A batch of data file `entry` as `schema` has it: its columns matched by field id, promoted types
/// cast, and those the file leaves out filled. As it is when the metadata declares no schema.
#[cfg(feature = "iceberg")]
fn unify(
    plan: &crate::iceberg::TablePlan,
    entry: &crate::iceberg::DataFileEntry,
    batch: arrow_array::RecordBatch,
    schema: &SchemaRef,
) -> Result<arrow_array::RecordBatch> {
    match &plan.schema {
        Some(_) => crate::iceberg::project_batch(plan, entry, &batch, schema),
        None => Ok(batch),
    }
}

/// Drop the rows of `batch`, data file `entry`'s, matched by any applicable merge-on-read
/// **equality** delete — a row is deleted when, on a delete's equality field-ids, its encoded key
/// is in that delete's key set. Identity when no delete matches this batch.
#[cfg(feature = "iceberg")]
fn apply_equality_deletes(
    plan: &crate::iceberg::TablePlan,
    entry: &crate::iceberg::DataFileEntry,
    batch: arrow_array::RecordBatch,
    deletes: &[&crate::iceberg::EqualityDelete],
) -> Result<arrow_array::RecordBatch> {
    if deletes.is_empty() {
        return Ok(batch);
    }
    let n = batch.num_rows();
    let mut keep = vec![true; n];
    let mut any = false;
    for d in deletes {
        let keys = crate::iceberg::equality_keys(plan, entry, &batch, d)?;
        for (r, k) in keys.iter().enumerate() {
            if keep[r] && d.keys.contains(k) {
                keep[r] = false;
                any = true;
            }
        }
    }
    if !any {
        return Ok(batch);
    }
    let mask = arrow_array::BooleanArray::from(keep);
    arrow_select::filter::filter_record_batch(&batch, &mask).map_err(EngineError::arrow)
}

impl Engine for LocalReaderEngine {
    fn files(&self, ctx: &RequestContext, source: &Source) -> Result<TableFiles> {
        table_files(self, ctx, source)
    }

    fn metadata(
        &self,
        #[cfg_attr(
            not(any(feature = "iceberg", feature = "delta")),
            allow(unused_variables)
        )]
        ctx: &RequestContext,
        source: &Source,
        #[cfg_attr(
            not(any(feature = "iceberg", feature = "delta")),
            allow(unused_variables)
        )]
        at: Option<&crate::snapshot::SnapshotRef>,
    ) -> Result<crate::snapshot::TableMetadata> {
        let described: Result<crate::snapshot::TableMetadata> = match source.format {
            #[cfg(feature = "delta")]
            Format::Delta => {
                use crate::snapshot::SnapshotRef;
                let want = crate::engine::delta::Want {
                    version: match at {
                        Some(SnapshotRef::Id(v)) => Some(u64::try_from(*v).map_err(|_| {
                            EngineError::Other(format!("a Delta version is never negative: {v}"))
                        })?),
                        _ => None,
                    },
                    instant_ms: match at {
                        Some(SnapshotRef::At { ms, .. }) => Some(*ms),
                        _ => None,
                    },
                    stats: true,
                };
                let (plan, _) = self.delta_plan_at(ctx, source, &want)?;
                crate::engine::delta::describe(&plan)
            }
            #[cfg(feature = "iceberg")]
            Format::Iceberg => self.iceberg_describe(ctx, source, at),
            other => Err(EngineError::UnsupportedFormat {
                detail: format!(
                    "{} is {other}: a snapshot is compared by a table format's own metadata, \
                         which only an Iceberg or a Delta table keeps",
                    source.display()
                ),
            }),
        };
        let mut described = described?;
        described.source = source.display();
        // A catalog that plans its tables itself says what format they are in.
        if described.format.is_empty() {
            described.format = source.format.as_str().to_string();
        }
        described.engine = self.name().to_string();
        Ok(described)
    }

    fn name(&self) -> &str {
        "local"
    }

    fn capabilities(&self) -> Capabilities {
        Capabilities {
            engine: Self::LABEL.to_string(),
            formats: crate::engine::readable_formats(),
            sql: false,
            profile: true,
            remote: false,
            // Overrides both: `scan` at the Arrow-kernel windowed read below, and `stats`,
            // which filters before profiling rather than taking the filter-dropping default.
            scan: true,
            filtered_stats: true,
        }
    }

    fn schema(&self, ctx: &RequestContext, source: &Source) -> Result<TableSchema> {
        ctx.check()?;
        if let Some(reader) = format::reader(source.format) {
            // Say where the rows came from when the reader chose it, so an unwrapped
            // `{"data": [...]}` is never silent.
            let file = self.file_schema(ctx, source, reader)?;
            let schema = flatten_schema(&file.schema, source.flatten)?;
            let row_count = self.row_count(ctx, source)?;
            let mut ts = build_table_schema(source, self.name(), row_count, &schema);
            ts.records_path = file.records_path;
            ts.read_as = file.read_as;
            return Ok(ts);
        }
        #[cfg(feature = "catalog")]
        if source.is_catalog() {
            // Through the catalog, which also says whose credentials read the files (every read
            // of a catalog table reports it) and the format the table is in.
            let (plan, files, read) = self.catalog_plan(ctx, source)?;
            let (schema, row_count) = self.iceberg_schema_and_count(ctx, source, &plan, &files)?;
            let schema = flatten_schema(&schema, source.flatten)?;
            let mut ts = build_table_schema(source, self.name(), row_count, &schema);
            ts.credentials = read.credentials.map(str::to_string);
            ts.format = read.format.to_string();
            return Ok(ts);
        }
        let (schema, row_count) = self.open_schema(ctx, source)?;
        let schema = flatten_schema(&schema, source.flatten)?;
        Ok(build_table_schema(source, self.name(), row_count, &schema))
    }

    fn preview(&self, ctx: &RequestContext, source: &Source, limit: usize) -> Result<RowBatch> {
        let (schema, batches) = self.read_batches(ctx, source, Some(limit))?;
        let (schema, batches) =
            flatten_rows(schema, truncate_batches(batches, limit), source.flatten)?;
        Ok(RowBatch { schema, batches })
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
        ctx.check()?;
        // `scan_limit == 0` selects the near-instant footer-statistics path (Parquet only):
        // exact whole-file row count / null counts / min / max, no row scan (distinct + samples
        // are then not computed).
        if scan_limit == 0 {
            return self.profile_from_footer(source);
        }
        let row_count = self.row_count(ctx, source)?;
        let (schema, batches) = self.read_batches(ctx, source, Some(scan_limit))?;
        let (schema, batches) = flatten_rows(schema, batches, source.flatten)?;
        let scanned_rows = batches.iter().map(|b| b.num_rows() as u64).sum();
        let columns = profile_columns_with(&schema, &batches, with)?;
        Ok(TableProfile {
            source: source.display(),
            engine: self.name().to_string(),
            row_count,
            scanned_rows,
            columns,
        })
    }

    fn scan(&self, ctx: &RequestContext, source: &Source, spec: &ScanSpec) -> Result<ScanResult> {
        ctx.check()?;
        let proj = spec.projection.as_deref();
        if spec.is_plain_window() {
            // Fast path: read exactly the requested row window (offset + column projection
            // pushed into the Parquet reader), then reorder to the requested column order.
            // A flattened column's name is its Parquet leaf path (`user.geo.lat`), which is what
            // the reader's projection matches on, so pushing it down still selects that column.
            let (schema, batches, total) = self.window_and_count(ctx, source, spec, proj)?;
            let (schema, batches) = flatten_rows(schema, batches, source.flatten)?;
            let returned: usize = batches.iter().map(|b| b.num_rows()).sum();
            let total = total.map(|n| n as usize);
            Ok(ScanResult {
                batch: project_rows(RowBatch { schema, batches }, proj)?,
                matched_rows: total.unwrap_or(spec.offset + returned),
                total_known: total.is_some(),
                scanned_rows: returned,
                bounded: false,
                offset: spec.offset,
            })
        } else {
            // Sort/filter: read a bounded working set (Iceberg prunes non-matching files first),
            // then run Arrow kernels over it.
            let (schema, batches, scanned) =
                self.read_working_set(ctx, source, &spec.filters, self.scan_cap)?;
            let (schema, batches) = flatten_rows(schema, batches, source.flatten)?;
            let bounded = scanned >= self.scan_cap;
            let (window, matched) = apply_scan(&schema, &batches, spec)?;
            Ok(ScanResult {
                batch: project_rows(window, proj)?,
                matched_rows: matched,
                total_known: !bounded,
                scanned_rows: scanned,
                bounded,
                offset: spec.offset,
            })
        }
    }

    fn stats(
        &self,
        ctx: &RequestContext,
        source: &Source,
        filters: &[FilterSpec],
        scan_limit: usize,
    ) -> Result<TableProfile> {
        ctx.check()?;
        // Profile the *filtered* view over a bounded working set (Iceberg prunes files first).
        let (schema, batches, scanned) = self.read_working_set(ctx, source, filters, scan_limit)?;
        let (schema, batches) = flatten_rows(schema, batches, source.flatten)?;
        let scanned_rows = scanned as u64;
        let (fschema, fbatches) = filter_batches(&schema, &batches, filters)?;
        let columns = profile_columns(&fschema, &fbatches)?;
        let matched: u64 = fbatches.iter().map(|b| b.num_rows() as u64).sum();
        Ok(TableProfile {
            source: source.display(),
            engine: self.name().to_string(),
            row_count: Some(matched),
            scanned_rows,
            columns,
        })
    }
}

/// The credential seam, from the engine's side.
///
/// Every assertion here is offline and credential-free. `objstore` refuses a provider whose family
/// does not match the URI's scheme *before* it builds a store — a deliberate choice, because
/// silently dropping the mismatched provider would resolve the read against ambient credentials
/// and succeed as the wrong principal. That refusal is what makes "which identity did this read
/// actually use?" observable with no network and no AWS account: an `s3://` read that comes back
/// mentioning GCS can only have gone through options carrying a GCS provider.
#[cfg(all(test, feature = "object-store"))]
mod identity_tests {
    use super::*;
    use crate::objstore::{StoreCredentials, StoreOptions};

    fn gcs_creds() -> StoreCredentials {
        let provider: object_store::gcp::GcpCredentialProvider = std::sync::Arc::new(
            object_store::StaticCredentialProvider::new(object_store::gcp::GcpCredential {
                bearer: "not-a-real-token".to_string(),
            }),
        );
        StoreCredentials::Gcs(provider)
    }

    /// Options that are unmistakable in an error and usable nowhere: a GCS provider aimed at an
    /// `s3://` URI.
    fn tagged_identity() -> StoreOptions {
        StoreOptions::empty()
            .with_scope("tenant-a")
            .with_credentials(gcs_creds())
    }

    fn s3(format: Format) -> Source {
        let name = match format {
            Format::Parquet => "t.parquet",
            Format::Csv => "t.csv",
            Format::Json => "t.json",
            _ => unreachable!("only the three remote-readable formats are exercised here"),
        };
        Source::with_format(format!("s3://bucket/{name}"), format)
    }

    /// The bypass this change closed, asserted at every call site that had it.
    ///
    /// `LocalReaderEngine` held store options but handed them only to the Iceberg mirror; plain
    /// remote Parquet, CSV and JSON went through the environment-reading wrappers, so an engine
    /// built for one identity read them as whatever principal the process carried. Nothing live
    /// reached it — the only caller that set non-ambient options routed Iceberg — which is what
    /// made it a trap rather than an incident, and what would have made it silent when a caller
    /// finally arrived.
    ///
    /// Each assertion below fails if its call site goes back to the bare wrapper: the engine's own
    /// default here is the environment, so ignoring the context would attempt a real S3 request
    /// instead of refusing with a family mismatch.
    #[test]
    fn a_calls_identity_reaches_every_plain_remote_read() {
        let engine = LocalReaderEngine::default(); // default identity: the environment
        let ctx = RequestContext::detached().with_store_options(tagged_identity());

        for format in [Format::Parquet, Format::Csv, Format::Json] {
            let source = s3(format);

            // `remote_schema` — parquet_schema_with / fetch_all_with
            let err = engine.schema(&ctx, &source).unwrap_err();
            assert!(
                err.to_string().contains("GCS"),
                "schema({format:?}) did not read under the call's identity: {err}"
            );

            // `remote_window` — parquet_window_with / fetch_all_with
            let err = engine
                .preview(&ctx, &source, 10)
                .err()
                .expect("a preview under a mismatched identity must not succeed");
            assert!(
                err.to_string().contains("GCS"),
                "preview({format:?}) did not read under the call's identity: {err}"
            );
        }
    }

    /// The precedence rule, stated once in `identity` and asserted here.
    #[test]
    fn the_calls_identity_wins_over_the_engines_default() {
        let engine = LocalReaderEngine::default()
            .with_store_options(StoreOptions::empty().with_scope("engine-default"));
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

    /// An engine built for many tenants refuses a remote read it has no identity for, rather than
    /// performing it as the host. A dropped credential has to fail loudly — succeeding as the
    /// plane is the single outcome the seam exists to prevent — so this is a `Forbidden` (403),
    /// the same answer the plane's own credential gate gives when it cannot vend.
    #[test]
    fn without_an_ambient_identity_an_unattributed_remote_read_is_refused() {
        let engine = LocalReaderEngine::default().without_ambient_identity();
        let source = s3(Format::Parquet);

        let err = engine
            .schema(&RequestContext::detached(), &source)
            .unwrap_err();
        assert!(
            matches!(err, EngineError::Forbidden(_)),
            "expected a refusal, got {err:?}"
        );
        assert!(
            err.to_string().contains("s3://bucket/t.parquet"),
            "the refusal should name the read it refused: {err}"
        );

        // The same engine and the same URI, once the call brings an identity: now it gets as far
        // as resolving the store, which is how we know the refusal was about the identity and not
        // about the engine being unable to read s3:// at all.
        let ctx = RequestContext::detached().with_store_options(tagged_identity());
        let err = engine.schema(&ctx, &source).unwrap_err();
        assert!(err.to_string().contains("GCS"), "{err}");
    }

    /// A local path needs no identity, so an engine with no ambient default still reads one.
    /// Otherwise a plane configured with `--compute-local-root` and no credential vendor would
    /// refuse work that never touches an object store.
    #[test]
    fn a_local_read_needs_no_identity() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("t.csv");
        std::fs::write(&path, b"a,b\n1,2\n").unwrap();
        let source = Source::with_format(path, Format::Csv);
        let engine = LocalReaderEngine::default().without_ambient_identity();
        let schema = engine
            .schema(&RequestContext::detached(), &source)
            .expect("a local read must not need a credential identity");
        assert_eq!(schema.columns.len(), 2);
    }
}

#[cfg(all(test, feature = "catalog"))]
mod catalog_tests {
    use super::*;
    use crate::catalog::CatalogRef;

    /// Relative paths in a catalog table's metadata resolve against the `location` it names when
    /// that is in the same place as the metadata file, and otherwise against the directory above
    /// the metadata file's `metadata/`.
    #[test]
    fn a_catalog_tables_root_is_where_its_metadata_says_when_that_is_reachable() {
        let named = br#"{"location": "s3://b/warehouse/db/orders"}"#;
        assert_eq!(
            table_root(named, "s3://b/staging/orders/metadata/v2.metadata.json"),
            "s3://b/warehouse/db/orders"
        );
        // A catalog serving its own disk names a store location this machine doesn't read.
        assert_eq!(
            table_root(named, "/srv/wh/db/orders/metadata/v2.metadata.json"),
            "/srv/wh/db/orders"
        );
        assert_eq!(
            table_root(b"{}", "s3://b/w/t/metadata/v2.metadata.json"),
            "s3://b/w/t"
        );
    }

    #[test]
    fn a_local_location_is_a_path_and_a_store_location_is_not() {
        let dir = tempfile::tempdir().unwrap();
        let url = url::Url::from_file_path(dir.path()).unwrap().to_string();
        assert_eq!(local_path(&url).as_deref(), Some(dir.path()));
        assert_eq!(
            local_path("/srv/wh/t").as_deref(),
            Some(std::path::Path::new("/srv/wh/t"))
        );
        assert_eq!(local_path("s3://b/w/t"), None);
    }

    /// A failed read of a catalog table's files says whose credentials it used.
    #[test]
    fn a_failed_read_says_whose_credentials_it_used() {
        let reference = CatalogRef::parse("catalog://lab/db/orders").unwrap();
        let note = |credentials: &str| {
            read_with(
                EngineError::Forbidden("Access Denied".to_string()),
                &reference,
                credentials,
            )
            .to_string()
        };
        assert!(
            note("vended").contains(
                "Access Denied (reading catalog://lab/db/orders with credentials the catalog \
                 vended)"
            ),
            "{}",
            note("vended")
        );
        assert!(
            note("catalog").contains("with the storage keys configured for the catalog)"),
            "{}",
            note("catalog")
        );
        assert!(
            note("ambient").contains("with this machine's own credentials"),
            "{}",
            note("ambient")
        );
        let missing = read_with(
            EngineError::Io(std::io::Error::new(std::io::ErrorKind::NotFound, "gone")),
            &reference,
            "vended",
        );
        assert!(matches!(missing, EngineError::Io(_)), "{missing}");
        assert!(!missing.to_string().contains("reading"), "{missing}");
    }
}

#[cfg(test)]
mod layout_cache_tests {
    use std::path::Path;
    use std::sync::atomic::Ordering;

    use super::*;

    /// `files` Parquet files of `rows` rows each under `dir`, each an Int64 column `n` counting on
    /// from the file before: file `i` holds `i*rows ..`.
    fn write_dataset(dir: &Path, files: usize, rows: usize) {
        for i in 0..files {
            write_part(&dir.join(format!("part-{i:04}.parquet")), i * rows, rows);
        }
    }

    fn write_part(path: &Path, first: usize, rows: usize) {
        let schema = Arc::new(ArrowSchema::new(vec![Field::new(
            "n",
            DataType::Int64,
            false,
        )]));
        let n = arrow_array::Int64Array::from_iter_values((first..first + rows).map(|v| v as i64));
        let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(n)]).unwrap();
        let mut w = parquet::arrow::ArrowWriter::try_new(File::create(path).unwrap(), schema, None)
            .unwrap();
        w.write(&batch).unwrap();
        w.close().unwrap();
    }

    fn opened(engine: &LocalReaderEngine) -> usize {
        engine.footers_read.load(Ordering::Relaxed)
    }

    /// The first `n` value of a window, which says which rows it read.
    fn first_n(batches: &[RecordBatch]) -> i64 {
        batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<arrow_array::Int64Array>()
            .unwrap()
            .value(0)
    }

    /// Scrolling a directory of Parquet files a window at a time walks its footers once: each
    /// window then opens only the files it reads, skipping the ones before it by the row counts
    /// the walk kept. Here 40 files of 10 rows and 20 windows of 10 rows, each window one file:
    /// the walk's 40 opens, then one per window.
    #[test]
    fn scrolling_a_dataset_walks_its_footers_once() {
        let dir = tempfile::tempdir().unwrap();
        write_dataset(dir.path(), 40, 10);
        let source = Source::with_format(dir.path(), Format::Parquet);
        let engine = LocalReaderEngine::default();
        let ctx = RequestContext::detached();
        for w in 0..20 {
            let (_, batches) = engine
                .read_dataset_window(&ctx, &source, w * 10, 10)
                .unwrap();
            assert_eq!(
                first_n(&batches),
                (w * 10) as i64,
                "window {w} read its own rows"
            );
        }
        assert_eq!(opened(&engine), 40 + 20);
    }

    /// The footers opened by one window at offset 0 of `source`: the walk's, if the layout was
    /// walked again, and the first file's.
    fn opens_for_a_window(
        engine: &LocalReaderEngine,
        ctx: &RequestContext,
        source: &Source,
    ) -> usize {
        let before = opened(engine);
        engine.read_dataset_window(ctx, source, 0, 1).unwrap();
        opened(engine) - before
    }

    /// A file added, removed, renamed or rewritten since the walk walks the directory again, and
    /// what a window reads is the directory as it now stands.
    #[test]
    fn a_change_to_the_files_walks_again() {
        let dir = tempfile::tempdir().unwrap();
        write_dataset(dir.path(), 4, 10);
        let source = Source::with_format(dir.path(), Format::Parquet);
        let engine = LocalReaderEngine::default();
        let ctx = RequestContext::detached();
        assert_eq!(
            opens_for_a_window(&engine, &ctx, &source),
            4 + 1,
            "the first walks"
        );
        assert_eq!(
            opens_for_a_window(&engine, &ctx, &source),
            1,
            "the second does not"
        );

        write_part(&dir.path().join("part-0004.parquet"), 40, 10);
        assert_eq!(
            opens_for_a_window(&engine, &ctx, &source),
            5 + 1,
            "a file added"
        );
        let (_, rows) = engine.dataset_schema(&ctx, &source).unwrap();
        assert_eq!(rows, Some(50));

        std::fs::remove_file(dir.path().join("part-0004.parquet")).unwrap();
        assert_eq!(
            opens_for_a_window(&engine, &ctx, &source),
            4 + 1,
            "a file removed"
        );

        std::fs::rename(
            dir.path().join("part-0003.parquet"),
            dir.path().join("part-0009.parquet"),
        )
        .unwrap();
        assert_eq!(
            opens_for_a_window(&engine, &ctx, &source),
            4 + 1,
            "a file renamed"
        );

        // Rewritten with more rows: a size of its own.
        write_part(&dir.path().join("part-0000.parquet"), 0, 25);
        assert_eq!(
            opens_for_a_window(&engine, &ctx, &source),
            4 + 1,
            "a file rewritten"
        );
        let (_, rows) = engine.dataset_schema(&ctx, &source).unwrap();
        assert_eq!(rows, Some(55));
        let (_, batches) = engine.read_dataset_window(&ctx, &source, 24, 2).unwrap();
        assert_eq!(
            first_n(&batches),
            24,
            "the window reads the rewritten file's rows"
        );

        // Touched: the same bytes, a later change.
        let file = File::options()
            .write(true)
            .open(dir.path().join("part-0001.parquet"))
            .unwrap();
        file.set_modified(std::time::SystemTime::now() + std::time::Duration::from_secs(60))
            .unwrap();
        drop(file);
        assert_eq!(
            opens_for_a_window(&engine, &ctx, &source),
            4 + 1,
            "a file touched"
        );
    }

    /// A file replaced while the walk reads it, and put back as it was (its bytes and its last
    /// change, as `cp -p` or `rsync -t` would), is not given the layout of the version the walk
    /// read: that layout is kept with the stamps of what it read.
    #[test]
    fn a_file_replaced_during_the_walk_and_put_back_walks_again() {
        let dir = tempfile::tempdir().unwrap();
        let first = dir.path().join("part-0000.parquet");
        write_part(&first, 0, 20);
        write_part(&dir.path().join("part-0001.parquet"), 20, 10);
        let original = std::fs::read(&first).unwrap();
        let changed = std::fs::metadata(&first).unwrap().modified().unwrap();
        let source = Source::with_format(dir.path(), Format::Parquet);
        let engine = LocalReaderEngine::default();
        let ctx = RequestContext::detached();
        let during = first.clone();
        *engine.before_walk.lock().unwrap() = Some(Box::new(move || write_part(&during, 100, 10)));
        let (_, rows) = engine.dataset_schema(&ctx, &source).unwrap();
        assert_eq!(rows, Some(20), "the walk read the other version");

        std::fs::write(&first, &original).unwrap();
        File::options()
            .write(true)
            .open(&first)
            .unwrap()
            .set_modified(changed)
            .unwrap();
        let (_, rows) = engine.dataset_schema(&ctx, &source).unwrap();
        assert_eq!(
            rows,
            Some(30),
            "the original's layout, not the version the walk read"
        );
        let (_, batches) = engine.read_dataset_window(&ctx, &source, 15, 1).unwrap();
        assert_eq!(first_n(&batches), 15);
    }

    /// A change to a file's permissions, which leaves its size and last change alone, walks again:
    /// the walk then says whether the file can still be read.
    #[cfg(unix)]
    #[test]
    fn a_permission_change_walks_again() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        write_dataset(dir.path(), 2, 10);
        let source = Source::with_format(dir.path(), Format::Parquet);
        let engine = LocalReaderEngine::default();
        let ctx = RequestContext::detached();
        assert_eq!(opens_for_a_window(&engine, &ctx, &source), 2 + 1);
        let first = dir.path().join("part-0000.parquet");
        let mut perms = std::fs::metadata(&first).unwrap().permissions();
        perms.set_mode(0o400);
        std::fs::set_permissions(&first, perms).unwrap();
        assert_eq!(
            opens_for_a_window(&engine, &ctx, &source),
            2 + 1,
            "a permission change"
        );
    }

    /// A layout walked for a caller confined to one root is not another root's: each walks, each
    /// confined to its own.
    #[test]
    fn a_layout_is_kept_for_the_root_it_was_walked_under() {
        let dir = tempfile::tempdir().unwrap();
        let data = dir.path().join("data");
        std::fs::create_dir(&data).unwrap();
        write_dataset(&data, 3, 10);
        let source = Source::with_format(&data, Format::Parquet);
        let engine = LocalReaderEngine::default();
        let open = RequestContext::detached();
        let rooted = RequestContext::detached().with_root(Some(dir.path()));
        assert_eq!(opens_for_a_window(&engine, &open, &source), 3 + 1);
        assert_eq!(
            opens_for_a_window(&engine, &rooted, &source),
            3 + 1,
            "another root walks"
        );
        assert_eq!(opens_for_a_window(&engine, &rooted, &source), 1);
        assert_eq!(opens_for_a_window(&engine, &open, &source), 1);
    }

    /// A caller that has gone is told so, kept layout or not.
    #[test]
    fn a_kept_layout_does_not_answer_a_caller_gone() {
        let dir = tempfile::tempdir().unwrap();
        write_dataset(dir.path(), 2, 10);
        let source = Source::with_format(dir.path(), Format::Parquet);
        let engine = LocalReaderEngine::default();
        engine
            .dataset_schema(&RequestContext::detached(), &source)
            .unwrap();
        let token = crate::context::CancelToken::new();
        token.cancel();
        let gone = RequestContext::detached().with_cancel(token);
        let err = engine.dataset_schema(&gone, &source).unwrap_err();
        assert!(
            matches!(
                err,
                EngineError::Cancelled(crate::error::CancelReason::Requested)
            ),
            "{err:?}"
        );
    }

    /// An engine keeps the layouts of [`LAYOUTS_KEPT`] directories, the least recently used
    /// going first.
    #[test]
    fn the_least_recently_used_layout_goes_first() {
        let dir = tempfile::tempdir().unwrap();
        let sources: Vec<Source> = (0..=LAYOUTS_KEPT)
            .map(|i| {
                let d = dir.path().join(format!("d{i}"));
                std::fs::create_dir(&d).unwrap();
                write_dataset(&d, 1, 1);
                Source::with_format(d, Format::Parquet)
            })
            .collect();
        let engine = LocalReaderEngine::default();
        let ctx = RequestContext::detached();
        for source in &sources[..LAYOUTS_KEPT] {
            engine.dataset_schema(&ctx, source).unwrap();
        }
        // The first is used again, so the second is the least recently used.
        engine.dataset_schema(&ctx, &sources[0]).unwrap();
        engine.dataset_schema(&ctx, &sources[LAYOUTS_KEPT]).unwrap();
        assert_eq!(engine.lock_layouts().kept.len(), LAYOUTS_KEPT);
        let before = opened(&engine);
        engine.dataset_schema(&ctx, &sources[0]).unwrap();
        assert_eq!(opened(&engine), before, "the first is still kept");
        engine.dataset_schema(&ctx, &sources[1]).unwrap();
        assert_eq!(opened(&engine), before + 1, "the second was not");
    }

    /// The queue's own scale: 4,000 files scrolled 20 windows walk their footers once. Slow in a
    /// debug build, as drift's `four_thousand_files` is.
    #[test]
    #[ignore]
    fn four_thousand_files_walk_once() {
        let dir = tempfile::tempdir().unwrap();
        write_dataset(dir.path(), 4_000, 5);
        let source = Source::with_format(dir.path(), Format::Parquet);
        let engine = LocalReaderEngine::default();
        let ctx = RequestContext::detached();
        for w in 0..20 {
            let (_, batches) = engine
                .read_dataset_window(&ctx, &source, w * 200, 200)
                .unwrap();
            assert_eq!(first_n(&batches), (w * 200) as i64);
        }
        // The walk, then the 40 files each 200-row window spans.
        assert_eq!(opened(&engine), 4_000 + 20 * 40);
    }
}
