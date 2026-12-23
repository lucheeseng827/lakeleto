//! A Delta table through SQL is the grid's table: SQL plans it once by replaying its log, as the
//! grid does, and reads it a data file at a time (`src/engine/sql/planned.rs`). Each test here
//! holds SQL to the grid's read of the same table: the columns and their types, the rows, the
//! count, each column alone, and the windows the SQL engine's `scan` reads.
//!
//! Run with: `cargo test --features sql,delta --test delta`.
#![cfg(all(feature = "delta", feature = "sql"))]

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef, Float64Array, Int32Array, Int64Array, RecordBatch, StringArray,
};
use arrow_schema::{DataType, Field, Schema as ArrowSchema, SchemaRef};
use parquet::arrow::ArrowWriter;
use serde_json::{json, Value};

use lakeleto::engine::sql::DataFusionEngine;
use lakeleto::engine::{Engine, NamedSource, ScanSpec, SortSpec};
use lakeleto::{EngineError, LocalReaderEngine, RequestContext, Source};

type Rows = Vec<Vec<Option<String>>>;

/// Write `columns`, named and typed by `fields`, as a Parquet file at `path`.
fn parquet(path: &Path, fields: Vec<Field>, columns: Vec<ArrayRef>) {
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    let schema = Arc::new(ArrowSchema::new(fields));
    let batch = RecordBatch::try_new(schema.clone(), columns).unwrap();
    let mut writer = ArrowWriter::try_new(fs::File::create(path).unwrap(), schema, None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
}

/// An `add` of the file at `path` (relative to the table), with its partition values.
fn add(path: &str, partition_values: Value) -> Value {
    json!({"add": {
        "path": path,
        "partitionValues": partition_values,
        "size": 1,
        "modificationTime": 0,
        "dataChange": true
    }})
}

/// Commit `actions` as version `version` of the table at `table`.
fn commit(table: &Path, version: u64, actions: &[Value]) {
    let log = table.join("_delta_log");
    fs::create_dir_all(&log).unwrap();
    let lines: Vec<String> = actions.iter().map(Value::to_string).collect();
    fs::write(
        log.join(format!("{version:020}.json")),
        lines.join("\n") + "\n",
    )
    .unwrap();
}

/// The `metaData` of a table of `fields` (name, Delta type), partitioned by `partitions`.
fn metadata(fields: &[(&str, &str)], partitions: &[&str]) -> Value {
    let fields: Vec<Value> = fields
        .iter()
        .map(|(name, kind)| json!({"name": name, "type": kind, "nullable": true, "metadata": {}}))
        .collect();
    json!({"metaData": {
        "id": "t",
        "format": {"provider": "parquet", "options": {}},
        "schemaString": json!({"type": "struct", "fields": fields}).to_string(),
        "partitionColumns": partitions,
        "configuration": {},
        "createdTime": 0
    }})
}

fn ids(values: &[i64]) -> ArrayRef {
    Arc::new(Int64Array::from(values.to_vec()))
}

fn names(values: &[Option<&str>]) -> ArrayRef {
    Arc::new(StringArray::from(values.to_vec()))
}

/// A table of `id`, `region` (a partition column), `name`, `score` and `day` (a partition column,
/// a date), over two commits:
///
/// - `a` (eu, 2026-01-01): ids 1 and 2, written before `score` was: it reads as null;
/// - `b` (us, 2026-01-02): id 3, its `id` written as a 32-bit integer the read widens;
/// - `c` (no region, 2026-01-03): id 4, a null name;
/// - `d` (us, 2026-01-02): ids 5 and 6, a region name that needs percent-encoding in its path;
/// - `gone`: added at version 0 and removed at version 1.
fn build_table(dir: &Path) -> PathBuf {
    let table = dir.join("t");
    let id = |t: DataType| Field::new("id", t, true);
    let name = || Field::new("name", DataType::Utf8, true);
    let score = || Field::new("score", DataType::Float64, true);
    parquet(
        &table.join("region=eu/day=2026-01-01/a.parquet"),
        vec![id(DataType::Int64), name()],
        vec![ids(&[1, 2]), names(&[Some("ada"), Some("bo")])],
    );
    parquet(
        &table.join("region=us/day=2026-01-02/b.parquet"),
        vec![id(DataType::Int32), name(), score()],
        vec![
            Arc::new(Int32Array::from(vec![3])) as ArrayRef,
            names(&[Some("cy")]),
            Arc::new(Float64Array::from(vec![1.5])) as ArrayRef,
        ],
    );
    parquet(
        &table.join("region=__HIVE_DEFAULT_PARTITION__/day=2026-01-03/c.parquet"),
        vec![id(DataType::Int64), name(), score()],
        vec![
            ids(&[4]),
            names(&[None]),
            Arc::new(Float64Array::from(vec![2.5])) as ArrayRef,
        ],
    );
    parquet(
        &table.join("region=us%20west%3A%25x/day=2026-01-02/d.parquet"),
        vec![id(DataType::Int64), name(), score()],
        vec![
            ids(&[5, 6]),
            names(&[Some("di"), Some("ed")]),
            Arc::new(Float64Array::from(vec![Some(0.5), None])) as ArrayRef,
        ],
    );
    parquet(
        &table.join("gone.parquet"),
        vec![id(DataType::Int64), name(), score()],
        vec![
            ids(&[99]),
            names(&[Some("zz")]),
            Arc::new(Float64Array::from(vec![9.0])) as ArrayRef,
        ],
    );
    let fields = [
        ("id", "long"),
        ("region", "string"),
        ("name", "string"),
        ("score", "double"),
        ("day", "date"),
    ];
    commit(
        &table,
        0,
        &[
            json!({"protocol": {"minReaderVersion": 1, "minWriterVersion": 2}}),
            metadata(&fields, &["region", "day"]),
            add(
                "region=eu/day=2026-01-01/a.parquet",
                json!({"region": "eu", "day": "2026-01-01"}),
            ),
            add(
                "region=us/day=2026-01-02/b.parquet",
                json!({"region": "us", "day": "2026-01-02"}),
            ),
            add("gone.parquet", json!({"region": "eu", "day": "2026-01-01"})),
        ],
    );
    commit(
        &table,
        1,
        &[
            json!({"remove": {"path": "gone.parquet", "deletionTimestamp": 0, "dataChange": true}}),
            add(
                "region=__HIVE_DEFAULT_PARTITION__/day=2026-01-03/c.parquet",
                json!({"region": null, "day": "2026-01-03"}),
            ),
            add(
                "region=us%2520west%253A%2525x/day=2026-01-02/d.parquet",
                json!({"region": "us west:%x", "day": "2026-01-02"}),
            ),
        ],
    );
    table
}

/// Every row of `batches` as text, a cell at a time: `None` for null.
fn cells(batches: &[RecordBatch]) -> Rows {
    let mut rows = Vec::new();
    for batch in batches {
        let columns: Vec<_> = batch
            .columns()
            .iter()
            .map(|c| arrow_cast::cast(c, &DataType::Utf8).unwrap())
            .collect();
        for row in 0..batch.num_rows() {
            rows.push(
                columns
                    .iter()
                    .map(|c| {
                        let c = c.as_any().downcast_ref::<StringArray>().unwrap();
                        c.is_valid(row).then(|| c.value(row).to_string())
                    })
                    .collect(),
            );
        }
    }
    rows
}

/// `sql` over `source` as table `t`.
fn run(source: &Source, sql: &str) -> lakeleto::Result<(SchemaRef, Vec<RecordBatch>)> {
    let tables = [NamedSource {
        name: "t".into(),
        source: source.clone(),
    }];
    let out = DataFusionEngine::new().query(&RequestContext::detached(), sql, &tables)?;
    Ok((out.schema, out.batches))
}

fn query(source: &Source, sql: &str) -> Rows {
    cells(&run(source, sql).unwrap().1)
}

/// Each column's name and type.
fn columns(schema: &ArrowSchema) -> Vec<(String, DataType)> {
    schema
        .fields()
        .iter()
        .map(|f| (f.name().clone(), f.data_type().clone()))
        .collect()
}

/// `source` through SQL is the grid's table: the same columns of the same types, the same rows
/// (in any order for a query, in the grid's for the unsorted window the SQL engine's `scan` reads
/// on one partition), the same count, and each column on its own. Returns the grid's rows, in its
/// order.
fn same_as_the_grid(source: &Source) -> Rows {
    let ctx = RequestContext::detached();
    let grid = LocalReaderEngine::default()
        .preview(&ctx, source, usize::MAX)
        .unwrap();
    let want = cells(&grid.batches);
    let (schema, _) = run(source, "SELECT * FROM t LIMIT 0").unwrap();
    assert_eq!(columns(&schema), columns(&grid.schema), "the columns");

    let mut all = query(source, "SELECT * FROM t");
    let mut sorted = want.clone();
    all.sort();
    sorted.sort();
    assert_eq!(all, sorted, "SELECT *");

    let window = DataFusionEngine::new()
        .scan(
            &ctx,
            source,
            &ScanSpec {
                offset: 0,
                limit: 1_000,
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(cells(&window.batch.batches), want, "the unsorted window");
    assert_eq!(window.matched_rows, want.len());

    assert_eq!(
        query(source, "SELECT count(*) FROM t"),
        [[Some(want.len().to_string())]],
        "count(*)"
    );
    for (i, field) in grid.schema.fields().iter().enumerate() {
        let mut column = query(source, &format!("SELECT \"{}\" FROM t", field.name()));
        let mut expected: Vec<_> = want.iter().map(|row| vec![row[i].clone()]).collect();
        column.sort();
        expected.sort();
        assert_eq!(column, expected, "column {}", field.name());
    }
    want
}

fn row(cells: &[Option<&str>]) -> Vec<Option<String>> {
    cells.iter().map(|c| c.map(str::to_string)).collect()
}

/// The table delta-rs wrote (`tests/data/delta_checkpointed.py`): read from its checkpoint and
/// the commit after it, partitioned by a region whose value needs percent-encoding.
#[test]
fn the_checkpointed_table_delta_rs_wrote() {
    let source =
        Source::detect(Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/data/delta_checkpointed"))
            .unwrap();
    let rows = same_as_the_grid(&source);
    let mut ids: Vec<i64> = rows
        .iter()
        .map(|r| r[0].as_deref().unwrap().parse().unwrap())
        .collect();
    ids.sort_unstable();
    assert_eq!(ids, [1, 3, 4, 5, 6]);
}

/// Partition columns filled from the log, a null partition value, a percent-encoded path, a file
/// written before a column was (null), one whose column is narrower than the log's (widened), and
/// a removed file left out.
#[test]
fn partitions_nulls_and_an_evolved_schema() {
    let dir = tempfile::tempdir().unwrap();
    let rows = same_as_the_grid(&Source::detect(build_table(dir.path())).unwrap());
    // In the plan's order, which is the files' paths' (`c`, `a`, `d`, `b`).
    assert_eq!(
        rows,
        [
            row(&[Some("4"), None, None, Some("2.5"), Some("2026-01-03")]),
            row(&[Some("1"), Some("eu"), Some("ada"), None, Some("2026-01-01")]),
            row(&[Some("2"), Some("eu"), Some("bo"), None, Some("2026-01-01")]),
            row(&[
                Some("5"),
                Some("us west:%x"),
                Some("di"),
                Some("0.5"),
                Some("2026-01-02")
            ]),
            row(&[
                Some("6"),
                Some("us west:%x"),
                Some("ed"),
                None,
                Some("2026-01-02")
            ]),
            row(&[
                Some("3"),
                Some("us"),
                Some("cy"),
                Some("1.5"),
                Some("2026-01-02")
            ]),
        ]
    );
}

/// The SQL engine's `scan` reads every window the grid's local read does, row for row: unsorted
/// windows across file boundaries, and sorted ones with ties and nulls, in each direction — nulls
/// last either way.
#[test]
fn windows_across_files_are_the_grids() {
    let dir = tempfile::tempdir().unwrap();
    let source = Source::detect(build_table(dir.path())).unwrap();
    let ctx = RequestContext::detached();
    let sorts = [
        None,
        Some(("day", false)),
        Some(("day", true)),
        Some(("id", true)),
        Some(("region", false)),
        Some(("region", true)),
        Some(("score", false)),
        Some(("score", true)),
    ];
    for sort in sorts {
        for (offset, limit) in [(0, 6), (1, 3), (2, 2), (4, 10), (6, 1)] {
            let spec = ScanSpec {
                offset,
                limit,
                sort: sort.map(|(column, descending)| SortSpec {
                    column: column.into(),
                    descending,
                }),
                ..Default::default()
            };
            let sql = DataFusionEngine::new().scan(&ctx, &source, &spec).unwrap();
            let grid = LocalReaderEngine::default()
                .scan(&ctx, &source, &spec)
                .unwrap();
            assert_eq!(
                cells(&sql.batch.batches),
                cells(&grid.batch.batches),
                "{sort:?} from {offset}, {limit} rows"
            );
            assert_eq!(sql.matched_rows, grid.matched_rows);
        }
    }
}

/// A table whose every file has been removed is its log's columns and no rows.
#[test]
fn a_table_with_no_live_files_is_its_columns_and_no_rows() {
    let dir = tempfile::tempdir().unwrap();
    let table = dir.path().join("empty");
    parquet(
        &table.join("a.parquet"),
        vec![Field::new("id", DataType::Int64, true)],
        vec![ids(&[1])],
    );
    commit(
        &table,
        0,
        &[
            metadata(&[("id", "long"), ("day", "date")], &["day"]),
            add("a.parquet", json!({"day": "2026-01-01"})),
        ],
    );
    commit(
        &table,
        1,
        &[json!({"remove": {"path": "a.parquet", "deletionTimestamp": 0, "dataChange": true}})],
    );
    let source = Source::detect(&table).unwrap();
    let (schema, batches) = run(&source, "SELECT * FROM t").unwrap();
    assert_eq!(
        columns(&schema),
        [
            ("id".to_string(), DataType::Int64),
            ("day".to_string(), DataType::Date32)
        ]
    );
    assert_eq!(cells(&batches), Rows::new());
    assert_eq!(
        query(&source, "SELECT count(*) FROM t"),
        [[Some("0".into())]]
    );
}

/// A data file the log names that is not there is the error the grid's read of it is, `io`,
/// through SQL too — not a query error.
#[test]
fn a_missing_data_file_is_the_grids_error() {
    let dir = tempfile::tempdir().unwrap();
    let table = build_table(dir.path());
    fs::remove_file(table.join("region=us/day=2026-01-02/b.parquet")).unwrap();
    let source = Source::detect(&table).unwrap();
    let grid = LocalReaderEngine::default().preview(&RequestContext::detached(), &source, 100);
    assert!(
        matches!(grid, Err(EngineError::Io(_))),
        "{:?}",
        grid.map(|rows| rows.batches.len())
    );
    for sql in [
        "SELECT * FROM t",
        "SELECT count(*) FROM t",
        "SELECT name FROM t ORDER BY id",
    ] {
        let failed = run(&source, sql);
        assert!(
            matches!(failed, Err(EngineError::Io(_))),
            "{sql}: {failed:?}"
        );
    }
}

/// The files of [`build_table`]'s table, by the names its doc gives them, at their paths in it.
const FILES: [(&str, &str); 4] = [
    ("a", "region=eu/day=2026-01-01/a.parquet"),
    ("b", "region=us/day=2026-01-02/b.parquet"),
    (
        "c",
        "region=__HIVE_DEFAULT_PARTITION__/day=2026-01-03/c.parquet",
    ),
    ("d", "region=us%20west%3A%25x/day=2026-01-02/d.parquet"),
];

/// A table of `id`, partitioned by `n` (a 32-bit integer) and `ok` (a boolean), a file of one row
/// to each partition:
///
/// - `p` (n 1, ok): id 1;
/// - `q` (n 2, not ok): id 2;
/// - `r` (no n, ok): id 3;
/// - `s` (n 10, no ok): id 10 — 10 sorts after 5 as a number and before it as text.
fn numbered_table(dir: &Path) -> PathBuf {
    let table = dir.join("numbered");
    let mut adds = vec![
        json!({"protocol": {"minReaderVersion": 1, "minWriterVersion": 2}}),
        metadata(
            &[("id", "long"), ("n", "integer"), ("ok", "boolean")],
            &["n", "ok"],
        ),
    ];
    for ((_, path), (id, n, ok)) in NUMBERED.iter().zip([
        (1, Some("1"), Some("true")),
        (2, Some("2"), Some("false")),
        (3, None, Some("true")),
        (10, Some("10"), None),
    ]) {
        parquet(
            &table.join(path),
            vec![Field::new("id", DataType::Int64, true)],
            vec![ids(&[id])],
        );
        adds.push(add(path, json!({"n": n, "ok": ok})));
    }
    commit(&table, 0, &adds);
    table
}

/// The files of [`numbered_table`]'s table, by the names its doc gives them.
const NUMBERED: [(&str, &str); 4] = [
    ("p", "n=1/ok=true/p.parquet"),
    ("q", "n=2/ok=false/q.parquet"),
    ("r", "n=__HIVE_DEFAULT_PARTITION__/ok=true/r.parquet"),
    ("s", "n=10/ok=__HIVE_DEFAULT_PARTITION__/s.parquet"),
];

/// Each filter over the table `build` makes, with the files that hold a row it matches: every
/// other file is ruled out by its partition values, and not read. The filter returns what it
/// returns with no file ruled out — below a `LIMIT`, which no filter is pushed through — and
/// returns it still with every other file deleted, which the same query below a `LIMIT` then
/// fails on.
fn skips(build: fn(&Path) -> PathBuf, files: &[(&str, &str)], cases: &[(&str, &[&str])]) {
    for (filter, reads) in cases {
        let dir = tempfile::tempdir().unwrap();
        let table = build(dir.path());
        let source = Source::detect(&table).unwrap();
        let pruned = format!("SELECT * FROM t WHERE {filter} ORDER BY id");
        let whole =
            format!("SELECT * FROM (SELECT * FROM t LIMIT 1000000) WHERE {filter} ORDER BY id");
        let want = query(&source, &whole);
        assert_eq!(query(&source, &pruned), want, "{filter}");
        let mut deleted = false;
        for (name, path) in files {
            if !reads.contains(name) {
                fs::remove_file(table.join(path)).unwrap();
                deleted = true;
            }
        }
        assert_eq!(
            query(&source, &pruned),
            want,
            "{filter}, with {reads:?} alone left"
        );
        if deleted {
            let failed = run(&source, &whole);
            assert!(
                matches!(failed, Err(EngineError::Io(_))),
                "{filter} below a LIMIT, with {reads:?} alone left: {:?}",
                failed.map(|(_, batches)| cells(&batches))
            );
        }
    }
}

/// A comparison of a partition column with a value skips the files whose partition value it does
/// not hold for, as SQL compares the rows: a string, the region a path percent-encodes among them,
/// and a date, which SQL compares a string with as a date. A file with no value holds no row a
/// comparison matches. A filter on a data column skips nothing, beside one that does.
#[test]
fn a_filter_on_a_partition_column_reads_only_the_files_it_can_match() {
    skips(
        build_table,
        &FILES,
        &[
            ("region = 'eu'", &["a"]),
            ("'us' = region", &["b"]),
            ("region <> 'eu'", &["b", "d"]),
            ("region < 'us'", &["a"]),
            ("region >= 'us'", &["b", "d"]),
            ("region = 'us west:%x'", &["d"]),
            ("region = 'nowhere'", &[]),
            ("day = DATE '2026-01-02'", &["b", "d"]),
            ("day > '2026-01-01'", &["b", "c", "d"]),
            ("day <= DATE '2026-01-02'", &["a", "b", "d"]),
            ("day <> DATE '2026-01-03'", &["a", "b", "d"]),
            ("region = 'us' AND day = DATE '2026-01-02'", &["b"]),
            ("id > 1 AND region <> 'us'", &["a", "d"]),
        ],
    );
}

/// An integer partition column is compared as a number, not as the text the log holds it as, and
/// a boolean one on its own, or its `NOT`, is a comparison too.
#[test]
fn integer_and_boolean_partition_columns_compare_as_their_types() {
    skips(
        numbered_table,
        &NUMBERED,
        &[
            ("n < 5", &["p", "q"]),
            ("5 > n", &["p", "q"]),
            ("n = 10", &["s"]),
            ("n >= 2", &["q", "s"]),
            ("n <> 1", &["q", "s"]),
            ("ok", &["p", "r"]),
            ("ok = true", &["p", "r"]),
            ("NOT ok", &["q"]),
            ("ok AND n >= 1", &["p"]),
        ],
    );
}

/// A table of `id`, partitioned by `at` (a timestamp) and `amount` (a decimal of scale 2), a file
/// of one row to each partition:
///
/// - `u` (2026-01-01 00:00, 1.50): id 1;
/// - `v` (2026-06-01 12:30, 20.00): id 2;
/// - `w` (neither): id 3.
fn typed_table(dir: &Path) -> PathBuf {
    let table = dir.join("typed");
    let mut adds = vec![
        json!({"protocol": {"minReaderVersion": 1, "minWriterVersion": 2}}),
        metadata(
            &[
                ("id", "long"),
                ("at", "timestamp"),
                ("amount", "decimal(10,2)"),
            ],
            &["at", "amount"],
        ),
    ];
    for ((_, path), (id, at, amount)) in TYPED.iter().zip([
        (1, Some("2026-01-01 00:00:00"), Some("1.50")),
        (2, Some("2026-06-01 12:30:00"), Some("20.00")),
        (3, None, None),
    ]) {
        parquet(
            &table.join(path),
            vec![Field::new("id", DataType::Int64, true)],
            vec![ids(&[id])],
        );
        adds.push(add(path, json!({"at": at, "amount": amount})));
    }
    commit(&table, 0, &adds);
    table
}

/// The files of [`typed_table`]'s table, by the names its doc gives them. A Delta table's
/// partition values are its log's, whatever its directories are named.
const TYPED: [(&str, &str); 3] = [
    ("u", "early/u.parquet"),
    ("v", "late/v.parquet"),
    ("w", "none/w.parquet"),
];

/// A timestamp partition column is compared as an instant and a decimal one as a number, when SQL
/// compares it with a value of its type.
#[test]
fn timestamp_and_decimal_partition_columns_compare_as_their_types() {
    skips(
        typed_table,
        &TYPED,
        &[
            ("at = TIMESTAMP '2026-01-01 00:00:00'", &["u"]),
            ("at > '2026-03-01'", &["v"]),
            ("at <= TIMESTAMP '2026-06-01 12:30:00'", &["u", "v"]),
            ("amount = CAST('20.00' AS DECIMAL(10,2))", &["v"]),
            ("amount < CAST(10 AS DECIMAL(10,2))", &["u"]),
        ],
    );
}

/// `lakeleto checksum --state` reads the files a commit added, or gave another partition, and no
/// other; and its numbers are those of a reading of every row.
#[test]
fn a_checksum_reads_the_files_that_are_not_as_they_were() {
    use lakeleto::checksum::{checksum, checksum_since, State};
    let dir = tempfile::tempdir().unwrap();
    let table = build_table(dir.path());
    let sql = Arc::new(DataFusionEngine::default());
    let engines = lakeleto::EngineRegistry::new(sql.clone()).with_sql(sql);
    let ctx = RequestContext::detached();
    let mut state: Option<State> = None;
    let mut summed = || {
        let source = Source::detect(&table).unwrap();
        let (mut report, now) =
            checksum_since(&ctx, &engines, &source, &[], state.as_ref()).unwrap();
        let files = report.files.take().unwrap();
        assert_eq!(report, checksum(&ctx, &engines, &source, &[]).unwrap());
        state = Some(now);
        (files.total, files.read)
    };
    assert_eq!(summed(), (4, 4));
    assert_eq!(summed(), (4, 0));

    let b = "region=us/day=2026-01-02/b.parquet";
    let gone = json!({"region": "eu", "day": "2026-01-01"});
    commit(&table, 2, &[add("gone.parquet", gone)]);
    assert_eq!(summed(), (5, 1));
    commit(
        &table,
        3,
        &[
            json!({"remove": {"path": "gone.parquet", "deletionTimestamp": 0, "dataChange": true}}),
            add(b, json!({"region": "us", "day": "2026-01-05"})),
        ],
    );
    assert_eq!(summed(), (4, 1));
    // Written over, which only the time says.
    parquet(
        &table.join(b),
        vec![Field::new("id", DataType::Int64, true)],
        vec![ids(&[30])],
    );
    let mut again = add(b, json!({"region": "us", "day": "2026-01-05"}));
    again["add"]["modificationTime"] = json!(1);
    commit(&table, 4, &[again]);
    assert_eq!(summed(), (4, 1));

    let fields = [
        ("id", "long"),
        ("region", "string"),
        ("name", "string"),
        ("day", "date"),
    ];
    commit(&table, 5, &[metadata(&fields, &["region", "day"])]);
    assert_eq!(summed(), (4, 4));
    assert_eq!(summed(), (4, 0));
}
