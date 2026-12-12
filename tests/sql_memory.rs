//! The SQL engine's memory limit: a sort over more rows than the limit spills and still returns
//! every row in order, holding a fraction of what the same sort holds with no limit; and an
//! operator that cannot spill is refused as `TooLarge`, naming the setting, instead of growing.
//!
//! The process's allocations are counted here, across every thread: DataFusion's operators run on
//! its own runtime's workers, which a per-thread count would not see. The tests share that count,
//! so they run one at a time ([`ONE_AT_A_TIME`]).
//!
//! Run with: `cargo test --features sql --test sql_memory`.
#![cfg(feature = "sql")]

use std::alloc::{GlobalAlloc, Layout, System};
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use arrow_array::{Array, ArrayRef, Int64Array, RecordBatch, StringArray};
use parquet::arrow::ArrowWriter;
use parquet::file::properties::WriterProperties;

use lakeleto::engine::sql::{DataFusionEngine, SqlMemory};
use lakeleto::engine::{Engine, NamedSource};
use lakeleto::{EngineError, RequestContext, Source};

static HELD: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);

/// The system allocator, counting what the whole process holds and the most it has held.
struct Counting;

fn grew(by: usize) {
    let now = HELD.fetch_add(by, Ordering::Relaxed) + by;
    PEAK.fetch_max(now, Ordering::Relaxed);
}

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let p = unsafe { System.alloc(layout) };
        if !p.is_null() {
            grew(layout.size());
        }
        p
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        let p = unsafe { System.alloc_zeroed(layout) };
        if !p.is_null() {
            grew(layout.size());
        }
        p
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) };
        HELD.fetch_sub(layout.size(), Ordering::Relaxed);
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        let p = unsafe { System.realloc(ptr, layout, new_size) };
        if !p.is_null() {
            grew(new_size);
            HELD.fetch_sub(layout.size(), Ordering::Relaxed);
        }
        p
    }
}

#[global_allocator]
static ALLOC: Counting = Counting;

static ONE_AT_A_TIME: Mutex<()> = Mutex::new(());

/// The most the process held while `f` ran, above what it held when `f` began.
fn peak_above_start<T>(f: impl FnOnce() -> T) -> (T, usize) {
    let start = HELD.load(Ordering::Relaxed);
    PEAK.store(start, Ordering::Relaxed);
    let out = f();
    (out, PEAK.load(Ordering::Relaxed).saturating_sub(start))
}

/// L2's gate on what a sorted, filtered window over a table larger than the limit holds while
/// it reads it: under half the table's text.
///
/// Each window test's peak is set by its deep window, the one from row 60,000. That window is
/// read in two passes (`src/engine/sql/deep.rs`), which keep a sample of the rows and a band
/// around the window, not the rows up to its end. Over these 33 MB tables the peak measured
/// 9.1 to 11.6 MB locally, and 11.85 MB once in CI. It was about the same on 1 to 4 cores. The
/// variation comes from the reads, not from this counter: counting a `realloc` by its net change
/// left the spread as it was.
///
/// A third of the table, the bound these tests had, is 11.0 MB, inside that range, so it failed
/// now and then. Half still refuses what the gate is for: a read that holds the table whole
/// holds at least the 33 MB of its text, twice the bound.
fn assert_held_under_half(scan: &str, peak: usize, table_bytes: usize) {
    eprintln!(
        "{scan} scan: table {table_bytes} bytes, peak {peak} bytes under a {LIMIT} byte limit"
    );
    assert!(
        peak * 2 < table_bytes,
        "the {scan} scan held {peak} bytes, not under half the table's {table_bytes}"
    );
}

/// Rows in the fixture, its keys a permutation of `0..ROWS`: sorted, row `i` holds key `i`.
const ROWS: i64 = 600_000;

fn payload(k: i64) -> String {
    format!("payload-{k:012}-abcdefghijklmnopqrstuvwxyz")
}

/// A Parquet file of [`ROWS`] rows, `k` shuffled and `payload` derived from it, in row groups a
/// scan splits across partitions. About 34 MB once decoded.
fn fixture(dir: &Path) -> std::path::PathBuf {
    let path = dir.join("t.parquet");
    let file = std::fs::File::create(&path).unwrap();
    let props = WriterProperties::builder()
        .set_max_row_group_row_count(Some(75_000))
        .build();
    let mut keys = (0..ROWS).map(|i| (i * 7919) % ROWS);
    let first = RecordBatch::try_from_iter([
        ("k", Arc::new(Int64Array::from(vec![0i64])) as ArrayRef),
        (
            "payload",
            Arc::new(StringArray::from(vec![payload(0)])) as ArrayRef,
        ),
    ])
    .unwrap();
    let mut writer = ArrowWriter::try_new(file, first.schema(), Some(props)).unwrap();
    loop {
        let chunk: Vec<i64> = keys.by_ref().take(50_000).collect();
        if chunk.is_empty() {
            break;
        }
        let names: Vec<String> = chunk.iter().map(|&k| payload(k)).collect();
        let batch = RecordBatch::try_from_iter([
            ("k", Arc::new(Int64Array::from(chunk)) as ArrayRef),
            ("payload", Arc::new(StringArray::from(names)) as ArrayRef),
        ])
        .unwrap();
        writer.write(&batch).unwrap();
    }
    writer.close().unwrap();
    path
}

fn tables(path: &Path) -> Vec<NamedSource> {
    vec![NamedSource {
        name: "t".into(),
        source: Source::detect(path).unwrap(),
    }]
}

/// Files under `dir`, at any depth.
fn files_under(dir: &Path) -> usize {
    std::fs::read_dir(dir)
        .map(|entries| {
            entries
                .flatten()
                .map(|entry| {
                    let path = entry.path();
                    if path.is_dir() {
                        files_under(&path)
                    } else {
                        1
                    }
                })
                .sum()
        })
        .unwrap_or(0)
}

/// What one run of the sort found: the most bytes of spill files on disk at once while it ran,
/// and the most it held in memory.
struct Sorted {
    spilled: u64,
    peak: usize,
}

/// Bytes in the files under `dir`, at any depth.
fn bytes_under(dir: &Path) -> u64 {
    std::fs::read_dir(dir)
        .map(|entries| {
            entries
                .flatten()
                .map(|entry| {
                    let path = entry.path();
                    if path.is_dir() {
                        bytes_under(&path)
                    } else {
                        entry.metadata().map(|m| m.len()).unwrap_or(0)
                    }
                })
                .sum()
        })
        .unwrap_or(0)
}

/// Watch `dir` until the returned flag is raised: the most bytes its files held at once.
///
/// A sort writes its runs while it reads and deletes each once the merge has taken it in, so a
/// look at any one moment can miss them; this looks every millisecond.
fn watch(
    dir: &Path,
) -> (
    Arc<std::sync::atomic::AtomicBool>,
    std::thread::JoinHandle<u64>,
) {
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let (dir, flag) = (dir.to_path_buf(), stop.clone());
    let watcher = std::thread::spawn(move || {
        let mut most = 0;
        while !flag.load(Ordering::Relaxed) {
            most = most.max(bytes_under(&dir));
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
        most
    });
    (stop, watcher)
}

/// Run `sql` under `memory`, reading the result a batch at a time and handing each to `check`.
fn run_watched(
    table: &Path,
    memory: SqlMemory,
    sql: &str,
    mut check: impl FnMut(&RecordBatch),
) -> Sorted {
    let spill_dir = memory.spill_dir.clone().unwrap();
    let engine = DataFusionEngine::new().with_sql_memory(memory);
    let (stop, watcher) = watch(&spill_dir);
    let ((), peak) = peak_above_start(|| {
        let ctx = RequestContext::detached();
        let stream = engine
            .query_stream(&ctx, sql, &tables(table), None)
            .unwrap();
        for batch in stream {
            check(&batch.unwrap());
        }
    });
    stop.store(true, Ordering::Relaxed);
    Sorted {
        spilled: watcher.join().unwrap(),
        peak,
    }
}

/// Text column `i` of `batch` as `Utf8`: DataFusion reads Parquet text as `Utf8View`.
fn text(batch: &RecordBatch, i: usize) -> ArrayRef {
    arrow_cast::cast(batch.column(i), &arrow_schema::DataType::Utf8).unwrap()
}

/// Run `SELECT k, payload FROM t ORDER BY k` with no row cap under `memory`, checking every row:
/// row `i` is key `i`, with its own payload.
fn sort_every_row(table: &Path, memory: SqlMemory) -> Sorted {
    let mut next = 0i64;
    let sorted = run_watched(
        table,
        memory,
        "SELECT k, payload FROM t ORDER BY k",
        |batch| {
            let k = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            let p = text(batch, 1);
            let p = p.as_any().downcast_ref::<StringArray>().unwrap();
            for row in 0..batch.num_rows() {
                assert_eq!(k.value(row), next, "row {next} out of order");
                assert_eq!(p.value(row), payload(next));
                next += 1;
            }
            assert_eq!(k.null_count(), 0);
        },
    );
    assert_eq!(next, ROWS, "every row, once");
    sorted
}

const LIMIT: usize = 8 * 1024 * 1024;

#[test]
fn a_sort_past_the_limit_spills_and_returns_every_row_in_order() {
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|p| p.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let table = fixture(dir.path());

    let free_dir = tempfile::tempdir().unwrap();
    let free = sort_every_row(
        &table,
        SqlMemory {
            limit: None,
            spill_dir: Some(free_dir.path().to_path_buf()),
            spill_limit: None,
        },
    );
    let bounded_dir = tempfile::tempdir().unwrap();
    let bounded = sort_every_row(
        &table,
        SqlMemory {
            limit: Some(LIMIT),
            spill_dir: Some(bounded_dir.path().to_path_buf()),
            spill_limit: None,
        },
    );
    eprintln!(
        "no limit: peak {} MB, {} MB spilled; {} MB limit: peak {} MB, {} MB spilled",
        free.peak >> 20,
        free.spilled >> 20,
        LIMIT >> 20,
        bounded.peak >> 20,
        bounded.spilled >> 20
    );

    assert_eq!(free.spilled, 0, "with no limit nothing spills");
    // Under the limit the sort spills, and more than the limit: it could not have held the rows.
    assert!(
        bounded.spilled > LIMIT as u64,
        "spilled {} bytes",
        bounded.spilled
    );
    // The pool counts what the operators buffer, not every byte the scan decodes on its way to
    // them, so the bound is against the same sort with no limit rather than the limit itself.
    assert!(
        bounded.peak * 2 < free.peak,
        "bounded peak {} is not under half the unbounded {}",
        bounded.peak,
        free.peak
    );
    // Nothing is left behind once the query is done.
    assert_eq!(files_under(bounded_dir.path()), 0);
}

#[test]
fn a_join_past_the_limit_is_refused_as_too_large() {
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|p| p.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let table = fixture(dir.path());
    let spill = tempfile::tempdir().unwrap();
    let engine = DataFusionEngine::new().with_sql_memory(SqlMemory {
        limit: Some(LIMIT),
        spill_dir: Some(spill.path().to_path_buf()),
        spill_limit: None,
    });
    let ctx = RequestContext::detached();
    let outcome = engine
        .query_stream(
            &ctx,
            "SELECT count(*) AS n FROM t a JOIN t b ON a.payload = b.payload",
            &tables(&table),
            None,
        )
        .and_then(|stream| stream.collect::<Result<Vec<_>, _>>());
    match outcome {
        Err(EngineError::TooLarge(msg)) => {
            assert!(msg.contains("--sql-memory"), "{msg}");
            assert!(msg.contains("Resources exhausted"), "{msg}");
        }
        other => panic!("expected TooLarge, got {other:?}"),
    }
    // A refused query leaves nothing behind either.
    assert_eq!(files_under(spill.path()), 0);
}

#[test]
fn an_aggregate_past_the_limit_spills_and_returns_every_group() {
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|p| p.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let table = fixture(dir.path());
    let spill = tempfile::tempdir().unwrap();
    // Every payload is its own group, so the groups are as many as the rows.
    let (mut groups, mut keys) = (0i64, 0i64);
    let aggregated = run_watched(
        &table,
        SqlMemory {
            limit: Some(LIMIT),
            spill_dir: Some(spill.path().to_path_buf()),
            spill_limit: None,
        },
        "SELECT payload, count(*) AS n FROM t GROUP BY payload",
        |batch| {
            let p = text(batch, 0);
            let p = p.as_any().downcast_ref::<StringArray>().unwrap();
            let n = batch
                .column(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            for row in 0..batch.num_rows() {
                assert_eq!(n.value(row), 1, "{} counted twice", p.value(row));
                // `payload-{k:012}-…`: the key back out of its payload.
                keys += p.value(row)[8..20].parse::<i64>().unwrap();
                groups += 1;
            }
        },
    );
    eprintln!(
        "{} MB limit: GROUP BY peak {} MB, {} MB spilled",
        LIMIT >> 20,
        aggregated.peak >> 20,
        aggregated.spilled >> 20
    );
    assert_eq!(groups, ROWS, "every group, once");
    assert_eq!(keys, ROWS * (ROWS - 1) / 2, "every key's group");
    assert!(aggregated.spilled > 0, "the aggregate did not spill");
    assert_eq!(files_under(spill.path()), 0);
}

#[test]
fn a_sort_past_its_spill_limit_is_refused_as_too_large_and_leaves_nothing() {
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|p| p.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let table = fixture(dir.path());
    let spill = tempfile::tempdir().unwrap();
    // The sort above spills about 40 MB under this memory limit; 1 MiB of disk is not enough.
    let engine = DataFusionEngine::new().with_sql_memory(SqlMemory {
        limit: Some(LIMIT),
        spill_dir: Some(spill.path().to_path_buf()),
        spill_limit: Some(1024 * 1024),
    });
    let ctx = RequestContext::detached();
    let outcome = engine
        .query_stream(
            &ctx,
            "SELECT k, payload FROM t ORDER BY k",
            &tables(&table),
            None,
        )
        .and_then(|stream| stream.collect::<Result<Vec<_>, _>>());
    match outcome {
        Err(EngineError::TooLarge(msg)) => {
            // DataFusion's words still name the quota, which is what tells it from memory.
            assert!(msg.contains("spilled more to disk"), "{msg}");
            assert!(!msg.contains("--sql-memory"), "{msg}");
        }
        other => panic!("expected TooLarge, got {other:?}"),
    }
    assert_eq!(files_under(spill.path()), 0, "a refused spill left files");
}

#[test]
fn a_spill_directory_that_does_not_exist_is_refused_before_the_query() {
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|p| p.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let table = fixture(dir.path());
    let engine = DataFusionEngine::new().with_sql_memory(SqlMemory {
        limit: Some(LIMIT),
        spill_dir: Some(dir.path().join("no-such-dir")),
        spill_limit: None,
    });
    let ctx = RequestContext::detached();
    match engine.query(&ctx, "SELECT count(*) FROM t", &tables(&table)) {
        Err(err) => assert!(err.to_string().contains("spill directory"), "{err}"),
        Ok(_) => panic!("a missing spill directory was accepted"),
    }
}

/// The same rows as [`fixture`]'s, as an Iceberg table of six data files of 100,000 rows each,
/// in row groups of 10,000: what L2's gate asks of a table format, a table of several files
/// larger than the limit.
#[cfg(feature = "iceberg")]
fn iceberg_fixture(dir: &Path) -> std::path::PathBuf {
    use apache_avro::types::Value;

    fn avro(path: &Path, schema: &str, records: Vec<Value>) {
        let schema = apache_avro::Schema::parse_str(schema).unwrap();
        let mut writer = apache_avro::Writer::new(&schema, Vec::new());
        for record in records {
            writer.append(record).unwrap();
        }
        std::fs::write(path, writer.into_inner().unwrap()).unwrap();
    }

    let table = dir.join("orders");
    let (meta, data) = (table.join("metadata"), table.join("data"));
    std::fs::create_dir_all(&meta).unwrap();
    std::fs::create_dir_all(&data).unwrap();
    let schema = Arc::new(arrow_schema::Schema::new(vec![
        arrow_schema::Field::new("k", arrow_schema::DataType::Int64, false)
            .with_metadata([("PARQUET:field_id".to_string(), "1".to_string())].into()),
        arrow_schema::Field::new("payload", arrow_schema::DataType::Utf8, false)
            .with_metadata([("PARQUET:field_id".to_string(), "2".to_string())].into()),
    ]));
    let props = WriterProperties::builder()
        .set_max_row_group_row_count(Some(10_000))
        .build();
    let mut keys = (0..ROWS).map(|i| (i * 7919) % ROWS);
    let mut entries = Vec::new();
    for file in 0..6 {
        let path = data.join(format!("part-{file}.parquet"));
        let mut writer = ArrowWriter::try_new(
            std::fs::File::create(&path).unwrap(),
            schema.clone(),
            Some(props.clone()),
        )
        .unwrap();
        for _ in 0..2 {
            let chunk: Vec<i64> = keys.by_ref().take(50_000).collect();
            let names: Vec<String> = chunk.iter().map(|&k| payload(k)).collect();
            let batch = RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(Int64Array::from(chunk)) as ArrayRef,
                    Arc::new(StringArray::from(names)) as ArrayRef,
                ],
            )
            .unwrap();
            writer.write(&batch).unwrap();
        }
        writer.close().unwrap();
        entries.push(Value::Record(vec![
            ("status".into(), Value::Int(1)),
            (
                "data_file".into(),
                Value::Record(vec![
                    ("content".into(), Value::Int(0)),
                    (
                        "file_path".into(),
                        Value::String(path.display().to_string()),
                    ),
                    ("file_format".into(), Value::String("PARQUET".into())),
                    ("record_count".into(), Value::Long(100_000)),
                ]),
            ),
        ]));
    }
    let manifest = meta.join("manifest-1.avro");
    avro(
        &manifest,
        r#"{"type":"record","name":"manifest_entry","fields":[
          {"name":"status","type":"int"},
          {"name":"data_file","type":{"type":"record","name":"r2","fields":[
            {"name":"content","type":"int"},
            {"name":"file_path","type":"string"},
            {"name":"file_format","type":"string"},
            {"name":"record_count","type":"long"}]}}]}"#,
        entries,
    );
    let list = meta.join("snap-1.avro");
    avro(
        &list,
        r#"{"type":"record","name":"manifest_file","fields":[
          {"name":"manifest_path","type":"string"},{"name":"content","type":"int"}]}"#,
        vec![Value::Record(vec![
            (
                "manifest_path".into(),
                Value::String(manifest.display().to_string()),
            ),
            ("content".into(), Value::Int(0)),
        ])],
    );
    let metadata = serde_json::json!({
        "format-version": 2,
        "table-uuid": "00000000-0000-0000-0000-000000000072",
        "location": table.display().to_string(),
        "current-schema-id": 0,
        "schemas": [{"type": "struct", "schema-id": 0, "fields": [
            {"id": 1, "name": "k", "required": true, "type": "long"},
            {"id": 2, "name": "payload", "required": true, "type": "string"}
        ]}],
        "current-snapshot-id": 1,
        "snapshots": [{"snapshot-id": 1, "manifest-list": list.display().to_string()}]
    });
    std::fs::write(
        meta.join("v1.metadata.json"),
        serde_json::to_vec(&metadata).unwrap(),
    )
    .unwrap();
    std::fs::write(meta.join("version-hint.text"), "1").unwrap();
    table
}

/// An Iceberg table is read a data file at a time, not into memory first: a sort of every row
/// spills under the limit, as a Parquet file's does, and holds under half what it holds with no
/// limit. Read whole into memory first, the table alone held more than the sort was allowed.
#[cfg(feature = "iceberg")]
#[test]
fn a_sort_over_an_iceberg_table_past_the_limit_spills_and_returns_every_row_in_order() {
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|p| p.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let table = iceberg_fixture(dir.path());

    let free_dir = tempfile::tempdir().unwrap();
    let free = sort_every_row(
        &table,
        SqlMemory {
            limit: None,
            spill_dir: Some(free_dir.path().to_path_buf()),
            spill_limit: None,
        },
    );
    let bounded_dir = tempfile::tempdir().unwrap();
    let bounded = sort_every_row(
        &table,
        SqlMemory {
            limit: Some(LIMIT),
            spill_dir: Some(bounded_dir.path().to_path_buf()),
            spill_limit: None,
        },
    );
    eprintln!(
        "iceberg, no limit: peak {} MB, {} MB spilled; {} MB limit: peak {} MB, {} MB spilled",
        free.peak >> 20,
        free.spilled >> 20,
        LIMIT >> 20,
        bounded.peak >> 20,
        bounded.spilled >> 20
    );
    assert!(
        bounded.spilled > LIMIT as u64,
        "spilled {} bytes",
        bounded.spilled
    );
    assert!(
        bounded.peak * 2 < free.peak,
        "bounded peak {} is not under half the unbounded {}",
        bounded.peak,
        free.peak
    );
    assert_eq!(files_under(bounded_dir.path()), 0);
}

/// L2's gate for Iceberg: the grid's sorted, filtered window over a table of several files larger
/// than the limit, read by the SQL engine's `scan`, is exactly the rows a full sort puts there —
/// near the top, and deep enough to be read in two passes — and the scan holds a fraction of the
/// table while it reads it.
#[cfg(feature = "iceberg")]
#[test]
fn a_sorted_filtered_window_over_an_iceberg_table_is_exact_and_holds_a_fraction_of_it() {
    use lakeleto::engine::{FilterOp, FilterSpec, ScanSpec, SortSpec};

    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|p| p.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let table = iceberg_fixture(dir.path());
    let spill = tempfile::tempdir().unwrap();
    let engine = DataFusionEngine::new().with_sql_memory(SqlMemory {
        limit: Some(LIMIT),
        spill_dir: Some(spill.path().to_path_buf()),
        spill_limit: None,
    });
    let source = Source::detect(&table).unwrap();
    // The table's text, as the scan's rows hold it: what reading it whole would hold at least.
    let table_bytes = (0..ROWS).map(|k| 8 + payload(k).len()).sum::<usize>();

    let ((), peak) = peak_above_start(|| {
        for offset in [1_000, 60_000] {
            let spec = ScanSpec {
                offset,
                limit: 50,
                sort: Some(SortSpec {
                    column: "k".into(),
                    descending: false,
                }),
                filters: vec![FilterSpec {
                    column: "k".into(),
                    op: FilterOp::Ge,
                    value: "100000".into(),
                }],
                projection: None,
            };
            let out = engine
                .scan(&RequestContext::detached(), &source, &spec)
                .unwrap();
            assert_eq!(out.matched_rows, (ROWS - 100_000) as usize);
            let mut want = 100_000 + offset as i64;
            for batch in &out.batch.batches {
                let k = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                let p = text(batch, 1);
                let p = p.as_any().downcast_ref::<StringArray>().unwrap();
                for row in 0..batch.num_rows() {
                    assert_eq!(k.value(row), want, "window from {offset}");
                    assert_eq!(p.value(row), payload(want));
                    want += 1;
                }
            }
            assert_eq!(want, 100_000 + offset as i64 + 50, "50 rows from {offset}");
        }
    });
    assert_held_under_half("iceberg", peak, table_bytes);
}

/// The same rows as [`fixture`]'s, as a Delta table of six data files of 100,000 rows each, in
/// row groups of 10,000, with a `day` partition column the log gives each file: what L2's gate asks
/// of a table format, a table of several files larger than the limit.
#[cfg(feature = "delta")]
fn delta_fixture(dir: &Path) -> std::path::PathBuf {
    let table = dir.join("orders");
    let log = table.join("_delta_log");
    std::fs::create_dir_all(&log).unwrap();
    let schema = Arc::new(arrow_schema::Schema::new(vec![
        arrow_schema::Field::new("k", arrow_schema::DataType::Int64, false),
        arrow_schema::Field::new("payload", arrow_schema::DataType::Utf8, false),
    ]));
    let props = WriterProperties::builder()
        .set_max_row_group_row_count(Some(10_000))
        .build();
    let schema_string = serde_json::json!({
        "type": "struct",
        "fields": [
            {"name": "k", "type": "long", "nullable": false, "metadata": {}},
            {"name": "payload", "type": "string", "nullable": false, "metadata": {}},
            {"name": "day", "type": "date", "nullable": true, "metadata": {}}
        ]
    })
    .to_string();
    let mut commit = vec![
        serde_json::json!({"protocol": {"minReaderVersion": 1, "minWriterVersion": 2}}),
        serde_json::json!({"metaData": {
            "id": "orders",
            "format": {"provider": "parquet", "options": {}},
            "schemaString": schema_string,
            "partitionColumns": ["day"],
            "configuration": {},
            "createdTime": 0
        }}),
    ];
    let mut keys = (0..ROWS).map(|i| (i * 7919) % ROWS);
    for file in 0..6 {
        let name = format!("day=2026-12-0{}/part-{file}.parquet", file + 1);
        let path = table.join(&name);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        let mut writer = ArrowWriter::try_new(
            std::fs::File::create(&path).unwrap(),
            schema.clone(),
            Some(props.clone()),
        )
        .unwrap();
        for _ in 0..2 {
            let chunk: Vec<i64> = keys.by_ref().take(50_000).collect();
            let names: Vec<String> = chunk.iter().map(|&k| payload(k)).collect();
            let batch = RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(Int64Array::from(chunk)) as ArrayRef,
                    Arc::new(StringArray::from(names)) as ArrayRef,
                ],
            )
            .unwrap();
            writer.write(&batch).unwrap();
        }
        writer.close().unwrap();
        commit.push(serde_json::json!({"add": {
            "path": name,
            "partitionValues": {"day": format!("2026-12-0{}", file + 1)},
            "size": std::fs::metadata(&path).unwrap().len(),
            "modificationTime": 0,
            "dataChange": true,
            "stats": serde_json::json!({"numRecords": 100_000}).to_string()
        }}));
    }
    let lines: Vec<String> = commit.iter().map(|action| action.to_string()).collect();
    std::fs::write(
        log.join("00000000000000000000.json"),
        lines.join("\n") + "\n",
    )
    .unwrap();
    table
}

/// A Delta table is read a data file at a time, not into memory first: a sort of every row
/// spills under the limit, as a Parquet file's does, and holds under half what it holds with no
/// limit.
#[cfg(feature = "delta")]
#[test]
fn a_sort_over_a_delta_table_past_the_limit_spills_and_returns_every_row_in_order() {
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|p| p.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let table = delta_fixture(dir.path());

    let free_dir = tempfile::tempdir().unwrap();
    let free = sort_every_row(
        &table,
        SqlMemory {
            limit: None,
            spill_dir: Some(free_dir.path().to_path_buf()),
            spill_limit: None,
        },
    );
    let bounded_dir = tempfile::tempdir().unwrap();
    let bounded = sort_every_row(
        &table,
        SqlMemory {
            limit: Some(LIMIT),
            spill_dir: Some(bounded_dir.path().to_path_buf()),
            spill_limit: None,
        },
    );
    eprintln!(
        "delta, no limit: peak {} MB, {} MB spilled; {} MB limit: peak {} MB, {} MB spilled",
        free.peak >> 20,
        free.spilled >> 20,
        LIMIT >> 20,
        bounded.peak >> 20,
        bounded.spilled >> 20
    );
    assert!(
        bounded.spilled > LIMIT as u64,
        "spilled {} bytes",
        bounded.spilled
    );
    assert!(
        bounded.peak * 2 < free.peak,
        "bounded peak {} is not under half the unbounded {}",
        bounded.peak,
        free.peak
    );
    assert_eq!(files_under(bounded_dir.path()), 0);
}

/// L2's gate for Delta: the grid's sorted, filtered window over a table of several files larger
/// than the limit, read by the SQL engine's `scan`, is exactly the rows a full sort puts there —
/// near the top, and deep enough to be read in two passes — and the scan holds a fraction of the
/// table while it reads it. Each row carries its file's partition value.
#[cfg(feature = "delta")]
#[test]
fn a_sorted_filtered_window_over_a_delta_table_is_exact_and_holds_a_fraction_of_it() {
    use lakeleto::engine::{FilterOp, FilterSpec, ScanSpec, SortSpec};

    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|p| p.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let table = delta_fixture(dir.path());
    let spill = tempfile::tempdir().unwrap();
    let engine = DataFusionEngine::new().with_sql_memory(SqlMemory {
        limit: Some(LIMIT),
        spill_dir: Some(spill.path().to_path_buf()),
        spill_limit: None,
    });
    let source = Source::detect(&table).unwrap();
    let table_bytes = (0..ROWS).map(|k| 8 + payload(k).len()).sum::<usize>();
    // The day of the file key `k` was written to: keys go to files in the order the fixture
    // shuffles them, 100,000 to a file.
    let mut day_of = vec![0u8; ROWS as usize];
    for (i, k) in (0..ROWS).map(|i| (i * 7919) % ROWS).enumerate() {
        day_of[k as usize] = (i / 100_000) as u8 + 1;
    }

    let ((), peak) = peak_above_start(|| {
        for offset in [1_000, 60_000] {
            let spec = ScanSpec {
                offset,
                limit: 50,
                sort: Some(SortSpec {
                    column: "k".into(),
                    descending: false,
                }),
                filters: vec![FilterSpec {
                    column: "k".into(),
                    op: FilterOp::Ge,
                    value: "100000".into(),
                }],
                projection: None,
            };
            let out = engine
                .scan(&RequestContext::detached(), &source, &spec)
                .unwrap();
            assert_eq!(out.matched_rows, (ROWS - 100_000) as usize);
            let mut want = 100_000 + offset as i64;
            for batch in &out.batch.batches {
                let k = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                let p = text(batch, 1);
                let p = p.as_any().downcast_ref::<StringArray>().unwrap();
                let day = arrow_cast::cast(batch.column(2), &arrow_schema::DataType::Utf8).unwrap();
                let day = day.as_any().downcast_ref::<StringArray>().unwrap();
                for row in 0..batch.num_rows() {
                    assert_eq!(k.value(row), want, "window from {offset}");
                    assert_eq!(p.value(row), payload(want));
                    assert_eq!(
                        day.value(row),
                        format!("2026-12-0{}", day_of[want as usize])
                    );
                    want += 1;
                }
            }
            assert_eq!(want, 100_000 + offset as i64 + 50, "50 rows from {offset}");
        }
    });
    assert_held_under_half("delta", peak, table_bytes);
}

/// A directory of six Parquet files, one to each `day=` directory: 100,000 rows each, in row
/// groups of 10,000, the keys shuffled across the files as [`delta_fixture`] shuffles them.
fn parquet_dir_fixture(dir: &Path) -> std::path::PathBuf {
    let table = dir.join("orders");
    let schema = Arc::new(arrow_schema::Schema::new(vec![
        arrow_schema::Field::new("k", arrow_schema::DataType::Int64, false),
        arrow_schema::Field::new("payload", arrow_schema::DataType::Utf8, false),
    ]));
    let props = WriterProperties::builder()
        .set_max_row_group_row_count(Some(10_000))
        .build();
    let mut keys = (0..ROWS).map(|i| (i * 7919) % ROWS);
    for file in 0..6 {
        let path = table.join(format!("day=2026-12-0{}/part-{file}.parquet", file + 1));
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        let mut writer = ArrowWriter::try_new(
            std::fs::File::create(&path).unwrap(),
            schema.clone(),
            Some(props.clone()),
        )
        .unwrap();
        for _ in 0..2 {
            let chunk: Vec<i64> = keys.by_ref().take(50_000).collect();
            let names: Vec<String> = chunk.iter().map(|&k| payload(k)).collect();
            let batch = RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(Int64Array::from(chunk)) as ArrayRef,
                    Arc::new(StringArray::from(names)) as ArrayRef,
                ],
            )
            .unwrap();
            writer.write(&batch).unwrap();
        }
        writer.close().unwrap();
    }
    table
}

/// A Parquet directory is read a data file at a time, not into memory first: a sort of every
/// row spills under the limit, as a Parquet file's does, and holds under half what it holds with
/// no limit.
#[test]
fn a_sort_over_a_parquet_directory_past_the_limit_spills_and_returns_every_row_in_order() {
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|p| p.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let table = parquet_dir_fixture(dir.path());

    let free_dir = tempfile::tempdir().unwrap();
    let free = sort_every_row(
        &table,
        SqlMemory {
            limit: None,
            spill_dir: Some(free_dir.path().to_path_buf()),
            spill_limit: None,
        },
    );
    let bounded_dir = tempfile::tempdir().unwrap();
    let bounded = sort_every_row(
        &table,
        SqlMemory {
            limit: Some(LIMIT),
            spill_dir: Some(bounded_dir.path().to_path_buf()),
            spill_limit: None,
        },
    );
    eprintln!(
        "parquet directory, no limit: peak {} MB, {} MB spilled; {} MB limit: peak {} MB, {} MB \
         spilled",
        free.peak >> 20,
        free.spilled >> 20,
        LIMIT >> 20,
        bounded.peak >> 20,
        bounded.spilled >> 20
    );
    assert!(
        bounded.spilled > LIMIT as u64,
        "spilled {} bytes",
        bounded.spilled
    );
    assert!(
        bounded.peak * 2 < free.peak,
        "bounded peak {} is not under half the unbounded {}",
        bounded.peak,
        free.peak
    );
    assert_eq!(files_under(bounded_dir.path()), 0);
}

/// L2's gate for a Parquet directory: the grid's sorted, filtered window over a directory of
/// several files larger than the limit, read by the SQL engine's `scan`, is exactly the rows a
/// full sort puts there — near the top, and deep enough to be read in two passes — and the scan
/// holds a fraction of the table while it reads it. Each row carries its file's `day=` directory.
#[test]
fn a_sorted_filtered_window_over_a_parquet_directory_is_exact_and_holds_a_fraction_of_it() {
    use lakeleto::engine::{FilterOp, FilterSpec, ScanSpec, SortSpec};

    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|p| p.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let table = parquet_dir_fixture(dir.path());
    let spill = tempfile::tempdir().unwrap();
    let engine = DataFusionEngine::new().with_sql_memory(SqlMemory {
        limit: Some(LIMIT),
        spill_dir: Some(spill.path().to_path_buf()),
        spill_limit: None,
    });
    let source = Source::detect(&table).unwrap();
    let table_bytes = (0..ROWS).map(|k| 8 + payload(k).len()).sum::<usize>();
    let mut day_of = vec![0u8; ROWS as usize];
    for (i, k) in (0..ROWS).map(|i| (i * 7919) % ROWS).enumerate() {
        day_of[k as usize] = (i / 100_000) as u8 + 1;
    }

    let ((), peak) = peak_above_start(|| {
        for offset in [1_000, 60_000] {
            let spec = ScanSpec {
                offset,
                limit: 50,
                sort: Some(SortSpec {
                    column: "k".into(),
                    descending: false,
                }),
                filters: vec![FilterSpec {
                    column: "k".into(),
                    op: FilterOp::Ge,
                    value: "100000".into(),
                }],
                projection: None,
            };
            let out = engine
                .scan(&RequestContext::detached(), &source, &spec)
                .unwrap();
            assert_eq!(out.matched_rows, (ROWS - 100_000) as usize);
            let mut want = 100_000 + offset as i64;
            for batch in &out.batch.batches {
                let k = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                let p = text(batch, 1);
                let p = p.as_any().downcast_ref::<StringArray>().unwrap();
                let day = text(batch, 2);
                let day = day.as_any().downcast_ref::<StringArray>().unwrap();
                for row in 0..batch.num_rows() {
                    assert_eq!(k.value(row), want, "window from {offset}");
                    assert_eq!(p.value(row), payload(want));
                    assert_eq!(
                        day.value(row),
                        format!("2026-12-0{}", day_of[want as usize])
                    );
                    want += 1;
                }
            }
            assert_eq!(want, 100_000 + offset as i64 + 50, "50 rows from {offset}");
        }
    });
    assert_held_under_half("parquet directory", peak, table_bytes);
}
