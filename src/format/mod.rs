//! File formats read into Arrow: every single-file row format the local engine opens that is not
//! Parquet, behind one [`FormatReader`] trait.
//!
//! Parquet, Iceberg and Delta keep their own paths in the local engine, because row groups,
//! footers, datasets and snapshots are more than "bytes in, rows out". Everything else is a reader
//! here, found by [`reader`], so the engine has one arm for all of them and a new format is a module
//! in this directory, a line in [`READERS`] and its tests. The capability lists the API routes on
//! ([`crate::engine::readable_formats`], [`crate::engine::sql_registers`]) are read off the same
//! registry, so they cannot drift from what is actually readable.

pub(crate) mod archive;
pub(crate) mod arff;
pub(crate) mod arrow;
pub(crate) mod avro;
#[cfg(feature = "cbor")]
pub(crate) mod cbor;
pub(crate) mod codec;
pub(crate) mod csv;
pub(crate) mod dialect;
pub(crate) mod excel;
#[cfg(feature = "excel")]
pub(crate) mod grid;
pub(crate) mod json;
#[cfg(feature = "msgpack")]
pub(crate) mod msgpack;
pub(crate) mod transcode;
#[cfg(feature = "xml")]
pub(crate) mod xml;
#[cfg(feature = "yaml")]
pub(crate) mod yaml;

use std::collections::HashMap;
use std::io::{BufRead, BufReader, Read};
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock};
use std::time::SystemTime;

use arrow_array::RecordBatch;
use arrow_schema::{ArrowError, SchemaRef};

use crate::context::RequestContext;
use crate::error::{EngineError, Result};
use crate::source::{Codec, Format};

/// Where a reader's bytes are: a local file or an object in a store, each read afresh by every
/// pass, or bytes an engine already holds.
#[derive(Debug, Clone, Copy)]
pub(crate) enum Input<'a> {
    File(&'a Path),
    Bytes(&'a [u8]),
    /// Read as its bytes arrive, never held whole — for a reader that
    /// [streams objects](FormatReader::streams_objects).
    Object(&'a dyn RemoteObject),
}

/// An object in a store, as of one version of it, that a reader reads where it lies: each pass is
/// a request of its own, its bytes decoded as they arrive.
pub(crate) trait RemoteObject: std::fmt::Debug + Send + Sync {
    /// Its URI (`s3://bucket/key`), which names it in messages and in a reader's cache.
    fn uri(&self) -> &str;

    /// The credential identity it was looked up as. A reader's cache keys what it learns of an
    /// object by this too: the same URI can name another object for another identity (`az://`
    /// does not say which account), and what one identity's read learned never answers another's.
    fn identity(&self) -> &str;

    /// Its size in bytes.
    fn size(&self) -> u64;

    /// The version this is (the store's ETag where it gives one). A request for its bytes asks for
    /// this version, and fails rather than read another, so what a reader learned about one
    /// version — its schema, where its records are — is never applied to the next.
    fn version(&self) -> &str;

    /// Its bytes, or those in `range`, as they arrive.
    fn open(&self, range: Option<Range<u64>>) -> Result<Box<dyn BufRead + Send + '_>>;
}

/// How to read, beyond where from. One set for every reader — each takes the fields that mean
/// something to its format.
#[derive(Debug, Clone, Copy)]
pub(crate) struct ReadOptions<'a> {
    /// Rows per Arrow batch.
    pub batch_size: usize,
    /// Rows a CSV/TSV schema is inferred over, at least; a read infers over its whole window.
    pub csv_infer_rows: usize,
    /// The caller's JSON records path ([`crate::source::Source::json_path`]).
    pub json_path: Option<&'a str>,
}

/// What a reader says about a file before any of its rows are read.
#[derive(Debug)]
pub(crate) struct FileSchema {
    pub schema: SchemaRef,
    /// Where inside the file the rows come from, when the reader chose it rather than the caller:
    /// a JSON records member (`/data`). Reported so an unwrap is never silent.
    pub records_path: Option<String>,
    /// How the file was read, when the reader chose: delimited text's sniffed dialect, when it is
    /// not its format's own ([`crate::format::dialect::Dialect::describe`]), or a workbook's sheet.
    pub read_as: Option<String>,
}

/// How the SQL engine reads a format. There is no "cannot": whatever a reader here opens, SQL can
/// read through it.
#[derive(Debug, Clone, Copy)]
#[cfg_attr(not(feature = "sql"), allow(dead_code))] // read by the SQL engine only
pub(crate) enum SqlSupport {
    /// DataFusion has its own reader for it and registers the file natively — streamed, with
    /// projections and filters pushed into the scan. `DataFusionEngine::register` needs an arm
    /// for each such format.
    Native,
    /// Read by this crate's reader, in one pass over the file per query: for a format DataFusion
    /// has no reader for, or none that reads it the way this crate does, and for a compressed file
    /// of any format, which DataFusion would decompress with no limit. Every read option applies
    /// in SQL exactly as in the grid, and a query holds the batches in flight rather than the file.
    /// The table's schema is the reader's, fixed when the query is planned — so a pass can find a
    /// value it cannot hold, which [`Pass::Widened`] reports.
    ///
    /// The reader must [stream objects](FormatReader::streams_objects): a file in an object store
    /// is passed over as one, a request per pass.
    Streamed(PassFn),
}

/// One pass over every row of the input given — a local file, or an object in a store — read with
/// the options given and decoded as the schema given (the one SQL planned its table with), each
/// batch handed to the callback until it returns `false`.
#[cfg_attr(not(feature = "sql"), allow(dead_code))]
pub(crate) type PassFn = fn(
    Input<'_>,
    &ReadOptions<'_>,
    &SchemaRef,
    &mut dyn FnMut(RecordBatch) -> bool,
) -> Result<Pass>;

/// How a [`PassFn`] ended, short of failing.
#[derive(Debug)]
#[cfg_attr(not(feature = "sql"), allow(dead_code))]
pub(crate) enum Pass {
    /// Every row was handed over, or the callback stopped taking them.
    Done,
    /// A row did not fit the schema, and the file's own schema is wider: the reader has made the
    /// wider one the file's, so a query planned again reads that row. The pass stopped there.
    /// Carries what did not fit.
    Widened(String),
}

/// One single-file row format: bytes in, Arrow out.
pub(crate) trait FormatReader: Send + Sync {
    /// The format this reads.
    fn format(&self) -> Format;

    /// The lower-case file extensions that mean this format.
    fn extensions(&self) -> &'static [&'static str];

    /// Whether this build reads the format. A reader whose feature is off stays in the registry,
    /// so its files are named and refused with the feature to rebuild with, but it is no format
    /// the build reads, and [`built_formats`] leaves it out.
    fn built(&self) -> bool {
        true
    }

    /// How the SQL engine reads this format, compressed with `codec` or not — so a reader cannot
    /// be added without deciding it. A compressed file is read in passes through this reader
    /// ([`SqlSupport::Streamed`]) rather than decompressed by DataFusion, which knows no limit:
    /// each pass is held to `--max-decompressed`, as every other read of the file is.
    #[cfg_attr(not(feature = "sql"), allow(dead_code))]
    fn sql(&self, codec: Option<Codec>) -> SqlSupport;

    /// Whether DataFusion's own reader, which [`SqlSupport::Native`] registers, reads `input` as
    /// this reader does. Asked before a native registration: a delimited file in a dialect other
    /// than its format's is read in passes instead.
    #[cfg_attr(not(feature = "sql"), allow(dead_code))]
    fn reads_natively(&self, _input: Input<'_>) -> Result<bool> {
        Ok(true)
    }

    /// How SQL reads this format from bytes it cannot name to DataFusion by a path — a table in
    /// an archive: in passes through this reader. `None` for a format read only by seeking.
    #[cfg_attr(not(feature = "sql"), allow(dead_code))]
    fn passes(&self) -> Option<PassFn> {
        match self.sql(None) {
            SqlSupport::Streamed(pass) => Some(pass),
            SqlSupport::Native => None,
        }
    }

    /// Whether this reader reads an object in a store itself ([`Input::Object`]): as its bytes
    /// arrive, or by the ranges a read needs. One that does not is handed the object's bytes,
    /// fetched whole for every read.
    #[cfg_attr(not(feature = "object-store"), allow(dead_code))]
    fn streams_objects(&self) -> bool {
        false
    }

    /// Whether a file of this format can be compressed around it (`t.csv.gz`), and read as its
    /// decompressed bytes ([`codec`]): a text format, which a reader reads front to back. Such a
    /// reader must [stream objects](Self::streams_objects), as that is how it is handed one.
    fn compressible(&self) -> bool {
        false
    }

    /// The schema a read of `input` will have.
    fn schema(&self, input: Input<'_>, opts: &ReadOptions<'_>) -> Result<FileSchema>;

    /// The schema that holds every value of `input` as it is written. [`schema`](Self::schema) of a
    /// format with no types of its own is that of the first rows, and a later value is cut to it
    /// with no error where it can be: a time's milliseconds, a field no earlier record has. So this
    /// reads the whole input, until `ctx` is cancelled.
    #[cfg_attr(not(feature = "sql"), allow(dead_code))]
    fn whole_schema(
        &self,
        _ctx: &RequestContext,
        input: Input<'_>,
        opts: &ReadOptions<'_>,
    ) -> Result<SchemaRef> {
        Ok(self.schema(input, opts)?.schema)
    }

    /// Up to `row_limit` rows from the start (all of them when `None`), with their schema.
    fn read(
        &self,
        ctx: &RequestContext,
        input: Input<'_>,
        opts: &ReadOptions<'_>,
        row_limit: Option<usize>,
    ) -> Result<(SchemaRef, Vec<RecordBatch>)>;

    /// Whether this reader knows a file's row count without reading its rows, as Arrow's footer
    /// gives it. One that does not is never asked: a text file would have to be read through, on
    /// every grid scroll.
    fn counts_rows(&self) -> bool {
        false
    }

    /// How many rows `input` holds, when this reader [counts rows](Self::counts_rows).
    fn row_count(&self, _input: Input<'_>) -> Result<Option<u64>> {
        Ok(None)
    }

    /// The rows `offset..offset + limit` of `input`, with their schema. By default every row up to
    /// the window's end is read and the window cut from them; a reader that can start at a row
    /// reads only the window.
    fn window(
        &self,
        ctx: &RequestContext,
        input: Input<'_>,
        opts: &ReadOptions<'_>,
        offset: usize,
        limit: usize,
    ) -> Result<(SchemaRef, Vec<RecordBatch>)> {
        let through = Some(offset.saturating_add(limit));
        let (schema, batches) = self.read(ctx, input, opts, through)?;
        Ok((
            schema,
            crate::engine::window_batches(batches, offset, limit),
        ))
    }
}

/// `inner`'s bytes, failing once `ctx` is cancelled: for a pass that hands no batch to a caller who
/// could check.
#[cfg_attr(not(feature = "sql"), allow(dead_code))]
pub(crate) fn until_cancelled<'a, R: Read + 'a>(
    ctx: &'a RequestContext,
    inner: R,
) -> impl BufRead + 'a {
    struct Checked<'a, R>(&'a RequestContext, R);
    impl<R: Read> Read for Checked<'_, R> {
        fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
            self.0.check().map_err(std::io::Error::other)?;
            self.1.read(buf)
        }
    }
    BufReader::with_capacity(64 * 1024, Checked(ctx, inner))
}

/// Every [`FormatReader`], in the order capability lists report them.
static READERS: [&dyn FormatReader; 12] = [
    &csv::CSV,
    &csv::TSV,
    &json::JSON,
    &arrow::ARROW,
    &arff::ARFF,
    &csv::TEXT,
    &excel::EXCEL,
    &csv::XML,
    &avro::AVRO,
    &transcode::MSGPACK,
    &transcode::CBOR,
    &transcode::YAML,
];

/// The reader for `format`, if it is one of the registry's.
pub(crate) fn reader(format: Format) -> Option<&'static dyn FormatReader> {
    READERS.iter().copied().find(|r| r.format() == format)
}

/// The format a (lower-case) file extension names, among the registry's.
pub(crate) fn format_for_extension(ext: &str) -> Option<Format> {
    READERS
        .iter()
        .find(|r| r.extensions().contains(&ext))
        .map(|r| r.format())
}

/// The registry's formats this build reads, in order: what `lakeleto engines` and
/// `GET /v1/engines` say the build reads.
pub(crate) fn built_formats() -> impl Iterator<Item = Format> {
    READERS.iter().filter(|r| r.built()).map(|r| r.format())
}

/// One version of an input's bytes: what a reader keys what it learns about an input by, so that
/// what it learned is never applied to another version.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) enum Version {
    /// A local file, as of its length and modification time.
    File {
        path: PathBuf,
        len: u64,
        modified: SystemTime,
    },
    /// An object, as one credential identity sees it, as of the version its store reports, which
    /// its reads are pinned to.
    Object {
        uri: String,
        identity: String,
        size: u64,
        version: String,
    },
}

impl Version {
    /// The version of `input`: `None` for bytes an engine already holds, which have none and are
    /// read afresh.
    pub(crate) fn of(input: Input<'_>) -> Option<Version> {
        Some(match input {
            Input::File(path) => {
                let meta = std::fs::metadata(path).ok()?;
                Version::File {
                    path: path.to_path_buf(),
                    len: meta.len(),
                    modified: meta.modified().ok()?,
                }
            }
            Input::Object(object) => Version::Object {
                uri: object.uri().to_string(),
                identity: object.identity().to_string(),
                size: object.size(),
                version: object.version().to_string(),
            },
            Input::Bytes(_) => return None,
        })
    }
}

/// One fact per key — per file version, for the readers here. Enough entries for the files one
/// person has open; clearing when full keeps it bounded without the bookkeeping an LRU would add
/// for a map that is cheap to refill.
pub(crate) struct Cache<K, V>(OnceLock<Mutex<HashMap<K, V>>>);

const CACHE_ENTRIES: usize = 64;

impl<K: Eq + std::hash::Hash, V: Clone> Cache<K, V> {
    pub(crate) const fn new() -> Self {
        Cache(OnceLock::new())
    }

    fn map(&self) -> MutexGuard<'_, HashMap<K, V>> {
        self.0
            .get_or_init(Default::default)
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub(crate) fn get(&self, key: &K) -> Option<V> {
        self.map().get(key).cloned()
    }

    pub(crate) fn put(&self, key: K, value: V) {
        let mut map = self.map();
        if map.len() >= CACHE_ENTRIES {
            map.clear();
        }
        map.insert(key, value);
    }
}

/// What a reader keeps of a file it read whole (a workbook parsed, a ZIP inside a ZIP
/// inflated), weighed in bytes. The values used most recently are kept within `budget`, the
/// least recently used dropped first; a value heavier than the whole budget is never kept.
///
/// A key is loaded once at a time ([`Weighed::get_or_load`]): requests that miss together — the
/// grid's windows of a file just opened — wait for the one load and share what it read, rather
/// than each reading the file alongside it. Loads of other keys don't wait.
#[cfg_attr(
    not(any(feature = "zip", feature = "excel", feature = "xml", feature = "avro")),
    allow(dead_code)
)]
pub(crate) struct Weighed<K, V> {
    budget: usize,
    /// Least recently used first.
    held: Mutex<Vec<(K, Arc<V>, usize)>>,
    /// The keys being loaded, each with the gate its loads pass one at a time.
    loading: Mutex<Vec<(K, Arc<Mutex<()>>)>>,
}

/// A request's place in the line to load one key: the last to leave takes the key's gate away.
struct Turn<'a, K, V> {
    cache: &'a Weighed<K, V>,
    gate: Arc<Mutex<()>>,
}

impl<K, V> Drop for Turn<'_, K, V> {
    fn drop(&mut self) {
        let mut loading = lock(&self.cache.loading);
        // Gates are handed out only under this lock: one held by the list and by this turn alone
        // has no one else waiting at it.
        if Arc::strong_count(&self.gate) == 2 {
            loading.retain(|(_, gate)| !Arc::ptr_eq(gate, &self.gate));
        }
    }
}

/// `mutex`'s value, whether or not a thread panicked holding it: what the caches here hold is
/// whole after every step.
fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

#[cfg_attr(
    not(any(feature = "zip", feature = "excel", feature = "xml", feature = "avro")),
    allow(dead_code)
)]
impl<K: PartialEq + Clone, V> Weighed<K, V> {
    pub(crate) const fn new(budget: usize) -> Self {
        Weighed {
            budget,
            held: Mutex::new(Vec::new()),
            loading: Mutex::new(Vec::new()),
        }
    }

    fn held(&self) -> MutexGuard<'_, Vec<(K, Arc<V>, usize)>> {
        lock(&self.held)
    }

    /// The value kept for `key`, or else the one `load` reads — kept when `load` gives its
    /// weight, not when it gives `None`. One load of `key` runs at a time: a request that misses
    /// while another loads it waits, then takes what that load kept, or loads it itself when
    /// nothing was kept (an error, a value too heavy, a version that moved under the read).
    pub(crate) fn get_or_load<E>(
        &self,
        key: &K,
        load: impl FnOnce() -> std::result::Result<(V, Option<usize>), E>,
    ) -> std::result::Result<Arc<V>, E> {
        if let Some(value) = self.get(key) {
            return Ok(value);
        }
        let turn = self.turn(key);
        let _gate = lock(&turn.gate);
        if let Some(value) = self.get(key) {
            return Ok(value);
        }
        let (value, weight) = load()?;
        let value = Arc::new(value);
        if let Some(weight) = weight {
            self.put(key.clone(), value.clone(), weight);
        }
        Ok(value)
    }

    /// A place in the line to load `key`, at its gate: made for the first to come.
    fn turn(&self, key: &K) -> Turn<'_, K, V> {
        let mut loading = lock(&self.loading);
        let gate = match loading.iter().find(|(k, _)| k == key) {
            Some((_, gate)) => gate.clone(),
            None => {
                let gate = Arc::new(Mutex::new(()));
                loading.push((key.clone(), gate.clone()));
                gate
            }
        };
        Turn { cache: self, gate }
    }

    /// The value kept for `key`, now the most recently used.
    pub(crate) fn get(&self, key: &K) -> Option<Arc<V>> {
        let mut held = self.held();
        let at = held.iter().position(|(k, _, _)| k == key)?;
        let entry = held.remove(at);
        let value = entry.1.clone();
        held.push(entry);
        Some(value)
    }

    /// Keep `value`, `weight` bytes of it, for `key`, dropping the least recently used to make
    /// room: not at all when it weighs more than the budget.
    pub(crate) fn put(&self, key: K, value: Arc<V>, weight: usize) {
        if weight > self.budget {
            return;
        }
        let mut held = self.held();
        held.retain(|(k, _, _)| *k != key);
        let mut total = held.iter().map(|(_, _, w)| w).sum::<usize>() + weight;
        while total > self.budget && !held.is_empty() {
            total -= held.remove(0).2;
        }
        held.push((key, value, weight));
    }
}

/// Drain a batch iterator into a list, checking `ctx` between batches and stopping once
/// `row_limit` rows are in.
fn collect(
    ctx: &RequestContext,
    batches: impl IntoIterator<Item = std::result::Result<RecordBatch, ArrowError>>,
    row_limit: Option<usize>,
) -> Result<Vec<RecordBatch>> {
    let mut out = Vec::new();
    let mut rows = 0usize;
    for batch in batches {
        ctx.check()?;
        let batch = batch.map_err(read_error)?;
        rows += batch.num_rows();
        out.push(batch);
        if row_limit.is_some_and(|n| rows >= n) {
            break;
        }
    }
    Ok(out)
}

/// A decoder's error, with one that came from reading its bytes kept as the I/O error it is. Only
/// a decode error says anything about the rows, and a reader that would look again on one — a
/// schema to widen — has no reason to read the input again for a connection that dropped.
fn read_error(e: ArrowError) -> EngineError {
    match e {
        ArrowError::IoError(_, e) => EngineError::Io(e),
        e => EngineError::arrow(e),
    }
}

/// The batch size for a read of `row_limit` rows: no bigger than the read, nor than `batch_size`.
fn batch_size_for(opts: &ReadOptions<'_>, row_limit: Option<usize>) -> usize {
    row_limit.map_or(opts.batch_size, |n| n.clamp(1, opts.batch_size))
}

/// What the readers' tests read an object through.
#[cfg(test)]
pub(crate) mod testing {
    use std::io::{BufRead, Read};
    use std::ops::Range;
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    use std::sync::Mutex;

    use super::RemoteObject;
    use crate::error::{EngineError, Result};

    /// An object held in memory that keeps count of what is asked of it — the requests, with their
    /// ranges, and the bytes a reader took — and hands its bytes out a chunk at a time, as a
    /// store's response arrives.
    #[derive(Debug)]
    pub(crate) struct MemObject {
        uri: String,
        identity: String,
        version: String,
        bytes: Vec<u8>,
        /// After this many bytes are taken, a read fails as a dropped connection would.
        fail_after: Option<u64>,
        /// The size it reports, if not its bytes'.
        claimed: Option<u64>,
        requests: Mutex<Vec<Option<Range<u64>>>>,
        taken: AtomicU64,
        /// Whether a request for its bytes is refused, as a store that no longer lets the
        /// credential fetch it refuses one.
        refused: AtomicBool,
    }

    /// The most a response hands over at once.
    const CHUNK: usize = 8 * 1024;

    impl MemObject {
        /// `bytes` at `uri`, as version `version`, looked up as the identity `tests`.
        pub(crate) fn new(uri: &str, version: &str, bytes: impl Into<Vec<u8>>) -> Self {
            MemObject {
                uri: uri.to_string(),
                identity: "tests".to_string(),
                version: version.to_string(),
                bytes: bytes.into(),
                fail_after: None,
                claimed: None,
                requests: Mutex::default(),
                taken: AtomicU64::new(0),
                refused: AtomicBool::new(false),
            }
        }

        /// The same object, looked up as another credential identity.
        pub(crate) fn looked_up_as(mut self, identity: &str) -> Self {
            self.identity = identity.to_string();
            self
        }

        /// One that reports a size of `n` bytes, larger than what it holds: what a reader decides
        /// by size alone, without the bytes to back it.
        pub(crate) fn claiming(mut self, n: u64) -> Self {
            self.claimed = Some(n);
            self
        }

        /// One whose reads fail once `n` bytes have been taken from it.
        pub(crate) fn failing_after(mut self, n: u64) -> Self {
            self.fail_after = Some(n);
            self
        }

        /// The requests made so far, oldest first: `None` for the whole object.
        pub(crate) fn requests(&self) -> Vec<Option<Range<u64>>> {
            self.requests.lock().unwrap().clone()
        }

        /// The bytes readers have taken so far.
        pub(crate) fn taken(&self) -> u64 {
            self.taken.load(Ordering::SeqCst)
        }

        /// From now on, refuse each request for its bytes; it is still looked up as before.
        #[cfg_attr(not(feature = "excel"), allow(dead_code))] // the spreadsheet reader's tests
        pub(crate) fn refuse(&self) {
            self.refused.store(true, Ordering::SeqCst);
        }

        /// Forget the requests and bytes counted so far.
        pub(crate) fn reset(&self) {
            self.requests.lock().unwrap().clear();
            self.taken.store(0, Ordering::SeqCst);
        }
    }

    impl RemoteObject for MemObject {
        fn uri(&self) -> &str {
            &self.uri
        }

        fn identity(&self) -> &str {
            &self.identity
        }

        fn size(&self) -> u64 {
            self.claimed.unwrap_or(self.bytes.len() as u64)
        }

        fn version(&self) -> &str {
            &self.version
        }

        fn open(&self, range: Option<Range<u64>>) -> Result<Box<dyn BufRead + Send + '_>> {
            self.requests.lock().unwrap().push(range.clone());
            if self.refused.load(Ordering::SeqCst) {
                return Err(EngineError::Other(format!(
                    "get {}: 403 Forbidden",
                    self.uri
                )));
            }
            let (start, end) = range.map_or((0, self.bytes.len()), |r| {
                (r.start as usize, (r.end as usize).min(self.bytes.len()))
            });
            Ok(Box::new(Response {
                object: self,
                rest: &self.bytes[start..end],
            }))
        }
    }

    /// One request's bytes, handed out a chunk at a time and counted as they are taken.
    struct Response<'a> {
        object: &'a MemObject,
        rest: &'a [u8],
    }

    impl Read for Response<'_> {
        fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
            let n = {
                let available = self.fill_buf()?;
                let n = available.len().min(buf.len());
                buf[..n].copy_from_slice(&available[..n]);
                n
            };
            self.consume(n);
            Ok(n)
        }
    }

    impl BufRead for Response<'_> {
        fn fill_buf(&mut self) -> std::io::Result<&[u8]> {
            if self
                .object
                .fail_after
                .is_some_and(|n| self.object.taken() >= n)
            {
                return Err(std::io::Error::other("connection reset by peer"));
            }
            Ok(&self.rest[..self.rest.len().min(CHUNK)])
        }

        fn consume(&mut self, n: usize) {
            self.rest = &self.rest[n..];
            self.object.taken.fetch_add(n as u64, Ordering::SeqCst);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The types of all of a file's rows are read for as long as someone waits for them.
    #[test]
    fn a_pass_for_types_stops_when_cancelled() {
        let token = crate::context::CancelToken::new();
        let ctx = RequestContext::detached().with_cancel(token.clone());
        let opts = ReadOptions {
            batch_size: 2,
            csv_infer_rows: 1,
            json_path: None,
        };
        let csv = || csv::CSV.whole_schema(&ctx, Input::Bytes(b"a\n1\nx\n"), &opts);
        let json =
            || json::JSON.whole_schema(&ctx, Input::Bytes(b"{\"a\":1}\n{\"a\":2.5}\n"), &opts);
        assert_eq!(csv().unwrap().fields().len(), 1);
        assert_eq!(json().unwrap().fields().len(), 1);
        token.cancel();
        for stopped in [csv().unwrap_err(), json().unwrap_err()] {
            assert!(matches!(stopped, EngineError::Cancelled(_)), "{stopped}");
        }
    }

    /// The most recently used values are kept within the budget, the least recently used dropped
    /// first; a value over the whole budget is never kept, and a key put again is replaced.
    #[test]
    fn a_weighed_cache_keeps_the_most_recently_used_within_its_budget() {
        let cache: Weighed<&str, u32> = Weighed::new(100);
        let kept = |cache: &Weighed<&str, u32>, keys: &[&str]| -> Vec<bool> {
            keys.iter()
                .map(|k| cache.held().iter().any(|(h, _, _)| h == k))
                .collect()
        };
        cache.put("a", std::sync::Arc::new(1), 40);
        cache.put("b", std::sync::Arc::new(2), 40);
        assert_eq!(*cache.get(&"a").unwrap(), 1, "a is now the most recent");
        cache.put("c", std::sync::Arc::new(3), 40);
        assert_eq!(kept(&cache, &["a", "b", "c"]), [true, false, true]);
        cache.put("huge", std::sync::Arc::new(4), 101);
        assert_eq!(kept(&cache, &["a", "c", "huge"]), [true, true, false]);
        cache.put("a", std::sync::Arc::new(5), 70);
        assert_eq!(
            kept(&cache, &["a", "c"]),
            [true, false],
            "a replaced, and c made room"
        );
        assert_eq!(*cache.get(&"a").unwrap(), 5);
        assert!(cache.get(&"b").is_none());
    }

    /// Requests that miss one key together load it once and share it; a load of another key
    /// doesn't wait for it; and when a load keeps nothing, the next request loads again.
    #[test]
    fn a_weighed_cache_loads_a_key_once_however_many_miss_it() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::{mpsc, Barrier};
        use std::time::Duration;

        let cache: Weighed<&str, usize> = Weighed::new(100);
        let loads = AtomicUsize::new(0);
        let start = Barrier::new(8);
        std::thread::scope(|s| {
            let got: Vec<_> = (0..8)
                .map(|_| {
                    s.spawn(|| {
                        start.wait();
                        cache.get_or_load(&"book", || {
                            // Long enough for every other request to miss while this one reads.
                            std::thread::sleep(Duration::from_millis(200));
                            Ok::<_, ()>((loads.fetch_add(1, Ordering::SeqCst), Some(10)))
                        })
                    })
                })
                .collect();
            for request in got {
                assert_eq!(*request.join().unwrap().unwrap(), 0, "the one load's value");
            }
        });
        assert_eq!(loads.load(Ordering::SeqCst), 1, "eight misses, one load");
        assert!(lock(&cache.loading).is_empty(), "no gate is left behind");

        // While one key loads, another loads beside it: the first load waits for the second's.
        let (sent, second_loaded) = mpsc::channel();
        let shared = &cache;
        std::thread::scope(|s| {
            let first = s.spawn(move || {
                shared.get_or_load(&"slow", || {
                    second_loaded
                        .recv_timeout(Duration::from_secs(10))
                        .map(|()| (1, Some(10)))
                })
            });
            std::thread::sleep(Duration::from_millis(50));
            cache
                .get_or_load(&"quick", || Ok::<_, ()>((2, Some(10))))
                .unwrap();
            sent.send(()).unwrap();
            assert_eq!(
                *first.join().unwrap().unwrap(),
                1,
                "it did not wait on `slow`"
            );
        });

        // Nothing kept: each request loads.
        let loads = AtomicUsize::new(0);
        for _ in 0..2 {
            cache
                .get_or_load(&"heavy", || {
                    Ok::<_, ()>((loads.fetch_add(1, Ordering::SeqCst), None))
                })
                .unwrap();
        }
        assert_eq!(loads.load(Ordering::SeqCst), 2);
        assert!(cache.get(&"heavy").is_none());
        assert!(cache
            .get_or_load(&"failed", || Err::<(usize, _), _>("no"))
            .is_err());
        assert!(lock(&cache.loading).is_empty());
    }

    #[test]
    fn every_format_has_one_reader_and_its_extensions_lead_back_to_it() {
        let mut seen = Vec::new();
        for r in READERS {
            assert!(!seen.contains(&r.format()), "{} twice", r.format());
            seen.push(r.format());
            assert!(std::ptr::addr_eq(reader(r.format()).unwrap(), r));
            for ext in r.extensions() {
                assert_eq!(ext.to_ascii_lowercase(), *ext, "extensions are lower-case");
                assert_eq!(format_for_extension(ext), Some(r.format()));
            }
        }
    }

    #[test]
    fn the_cache_keeps_every_file_until_it_is_full() {
        // What a file's widened schema and located records rely on: another file's entry does not
        // evict them, until the cache is full and starts again.
        let key = |i: usize| Version::File {
            path: PathBuf::from(format!("/data/{i}.json")),
            len: 1,
            modified: SystemTime::UNIX_EPOCH,
        };
        let cache: Cache<Version, usize> = Cache::new();
        for i in 0..CACHE_ENTRIES {
            cache.put(key(i), i);
        }
        assert!((0..CACHE_ENTRIES).all(|i| cache.get(&key(i)) == Some(i)));
        cache.put(key(CACHE_ENTRIES), CACHE_ENTRIES);
        assert_eq!(cache.get(&key(0)), None, "full, so cleared");
        assert_eq!(cache.get(&key(CACHE_ENTRIES)), Some(CACHE_ENTRIES));
    }

    /// Every reader is handed an object in a store, rather than its bytes fetched whole: the text
    /// readers read it as it arrives, Arrow's by the ranges a read needs. Only the text readers
    /// take a codec, and each of them streams objects, as a compressed file is handed over as one.
    #[test]
    fn every_reader_is_handed_an_object_and_every_compressible_one_streams_it() {
        let formats = |pick: fn(&dyn FormatReader) -> bool| -> Vec<Format> {
            READERS
                .iter()
                .filter(|r| pick(**r))
                .map(|r| r.format())
                .collect()
        };
        assert_eq!(
            formats(|r| r.streams_objects()),
            [
                Format::Csv,
                Format::Tsv,
                Format::Json,
                Format::Arrow,
                Format::Arff,
                Format::Text,
                Format::Excel,
                Format::Xml,
                Format::Avro,
                Format::MsgPack,
                Format::Cbor,
                Format::Yaml
            ]
        );
        assert_eq!(
            formats(|r| r.compressible()),
            [
                Format::Csv,
                Format::Tsv,
                Format::Json,
                Format::Arff,
                Format::Text,
                Format::Xml,
                Format::MsgPack,
                Format::Cbor,
                Format::Yaml
            ]
        );
        assert!(formats(|r| r.compressible() && !r.streams_objects()).is_empty());
    }

    /// Only Arrow's reader and Avro's know how many rows a file holds without reading them: from
    /// Arrow's footer, from the heads of Avro's blocks. Any other reader is not asked, and says it
    /// cannot count rather than guess if it is.
    #[test]
    fn only_arrow_and_avro_count_rows_without_reading_them() {
        let counting: Vec<Format> = READERS
            .iter()
            .filter(|r| r.counts_rows())
            .map(|r| r.format())
            .collect();
        assert_eq!(counting, [Format::Arrow, Format::Avro]);
        for r in READERS.iter().filter(|r| !r.counts_rows()) {
            let count = r.row_count(Input::Bytes(b"id\n1\n2\n")).unwrap();
            assert_eq!(count, None, "{}", r.format());
        }
    }

    /// SQL reads a compressed file a pass at a time through its reader, which holds it to
    /// `--max-decompressed`, whatever it reads the file as uncompressed: DataFusion's own
    /// decompression knows no limit.
    #[test]
    fn sql_reads_every_compressed_file_through_its_reader() {
        for r in READERS.iter().filter(|r| r.compressible()) {
            for codec in [Codec::Gzip, Codec::Zstd, Codec::Bzip2, Codec::Xz] {
                assert!(
                    matches!(r.sql(Some(codec)), SqlSupport::Streamed(_)),
                    "{} {codec:?}",
                    r.format()
                );
            }
        }
        // Uncompressed, CSV and TSV keep DataFusion's own scan, across every core.
        let native = |format| matches!(reader(format).unwrap().sql(None), SqlSupport::Native);
        assert!(native(Format::Csv) && native(Format::Tsv) && native(Format::Arrow));
        // Avro through its reader too: DataFusion's inflates a block with no limit.
        assert!(!native(Format::Json) && !native(Format::Avro));
    }
}
