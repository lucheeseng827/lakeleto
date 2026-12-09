//! A directory of Parquet files through SQL is the grid's table: SQL lists and lays it out once,
//! as the grid does — the union of its files' columns, then the `key=value` directories each file
//! sits under — and reads it a data file at a time (`src/engine/sql/planned.rs`). Each test here
//! holds SQL to the grid's read of the same directory: the columns and their types, the rows, the
//! count, each column alone, the windows the SQL engine's `scan` reads, and the errors.
//!
//! A file whose column chunks are overwritten is how a test tells which files, and which columns,
//! a query read: the layout reads only footers, so the directory still opens, and reading what was
//! overwritten fails. Each such test first shows the grid's whole read of it failing.
//!
//! Run with: `cargo test --features sql --test parquet_dir`.
#![cfg(feature = "sql")]

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef, Float64Array, Int32Array, Int64Array, RecordBatch, StringArray, StructArray,
};
use arrow_schema::{DataType, Field, Fields, Schema as ArrowSchema, SchemaRef};
use parquet::arrow::ArrowWriter;
use parquet::file::reader::{FileReader, SerializedFileReader};

use lakeleto::engine::sql::DataFusionEngine;
use lakeleto::engine::{Engine, NamedSource, ScanSpec, SortSpec};
use lakeleto::{EngineError, Flatten, LocalReaderEngine, RequestContext, Source};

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

fn ids(values: &[i64]) -> ArrayRef {
    Arc::new(Int64Array::from(values.to_vec()))
}

fn names(values: &[Option<&str>]) -> ArrayRef {
    Arc::new(StringArray::from(values.to_vec()))
}

fn id() -> Field {
    Field::new("id", DataType::Int64, false)
}

fn name() -> Field {
    Field::new("name", DataType::Utf8, true)
}

/// A directory laid out as directories written by hand are: files at different depths, under
/// different keys.
///
/// - `d.parquet`, at the top, under no key: `id`, `name`.
/// - `name=zz/f.parquet`: `id`, `name` — a key naming a data column, which the file's own column
///   wins (the directory's `zz` is no column).
/// - `region=eu/day=2026-01-01/a.parquet`: `id`, `name`, `score`.
/// - `region=eu/day=2026-01-02/b.parquet`: `id`, `name` — no `score`, so null.
/// - `region=us west/c.parquet`: `id`, `score`, `name` (another order) — no `day`, so null; a key
///   value with a space.
///
/// Its columns are `id`, `name`, `score`, then `region` and `day` as text, in the order the files'
/// paths list them (`d`, `f`, `a`, `b`, `c`).
fn build_dir(dir: &Path) -> PathBuf {
    let table = dir.join("orders");
    let score = || Field::new("score", DataType::Float64, true);
    parquet(
        &table.join("d.parquet"),
        vec![id(), name()],
        vec![ids(&[7, 8]), names(&[Some("gil"), None])],
    );
    parquet(
        &table.join("name=zz/f.parquet"),
        vec![id(), name()],
        vec![ids(&[9]), names(&[Some("hu")])],
    );
    parquet(
        &table.join("region=eu/day=2026-01-01/a.parquet"),
        vec![id(), name(), score()],
        vec![
            ids(&[1, 2]),
            names(&[Some("ada"), Some("bo")]),
            Arc::new(Float64Array::from(vec![Some(2.5), None])),
        ],
    );
    parquet(
        &table.join("region=eu/day=2026-01-02/b.parquet"),
        vec![id(), name()],
        vec![ids(&[3]), names(&[Some("cy")])],
    );
    parquet(
        &table.join("region=us west/c.parquet"),
        vec![id(), score(), name()],
        vec![
            ids(&[4, 5, 6]),
            Arc::new(Float64Array::from(vec![Some(0.5), Some(1.5), Some(0.5)])),
            names(&[Some("di"), Some("ed"), Some("ada")]),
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

/// Overwrite every page of the file at `path` — of the column `only` names, or of every column —
/// header and all, leaving its footer whole: the file still lays out, and reading what was
/// overwritten fails.
fn overwrite_pages(path: &Path, only: Option<&str>) {
    let reader = SerializedFileReader::new(fs::File::open(path).unwrap()).unwrap();
    let mut bytes = fs::read(path).unwrap();
    let mut overwritten = 0;
    for group in reader.metadata().row_groups() {
        for chunk in group.columns() {
            if only.is_some_and(|only| chunk.column_path().string() != only) {
                continue;
            }
            let (start, len) = chunk.byte_range();
            bytes[start as usize..(start + len) as usize].fill(0xFF);
            overwritten += 1;
        }
    }
    assert!(overwritten > 0, "no column {only:?} in {}", path.display());
    fs::write(path, bytes).unwrap();
}

/// The grid's whole read of `source` — what a query of it would read, were it read whole — fails:
/// the control that shows a test's overwritten pages are there to be read.
fn the_grid_cannot_read_it_whole(source: &Source) -> EngineError {
    match LocalReaderEngine::default().preview(&RequestContext::detached(), source, usize::MAX) {
        Ok(rows) => panic!("the grid read {} rows", rows.num_rows()),
        Err(e) => e,
    }
}

/// Files at several depths under several keys, one missing a key another has, one under a key
/// that names a data column, one missing a column another has: the grid's columns and rows.
#[test]
fn a_directory_of_mixed_depths_and_columns_is_the_grids_table() {
    let dir = tempfile::tempdir().unwrap();
    let source = Source::detect(build_dir(dir.path())).unwrap();
    let rows = same_as_the_grid(&source);
    assert_eq!(
        rows,
        [
            row(&[Some("7"), Some("gil"), None, None, None]),
            row(&[Some("8"), None, None, None, None]),
            row(&[Some("9"), Some("hu"), None, None, None]),
            row(&[
                Some("1"),
                Some("ada"),
                Some("2.5"),
                Some("eu"),
                Some("2026-01-01")
            ]),
            row(&[Some("2"), Some("bo"), None, Some("eu"), Some("2026-01-01")]),
            row(&[Some("3"), Some("cy"), None, Some("eu"), Some("2026-01-02")]),
            row(&[Some("4"), Some("di"), Some("0.5"), Some("us west"), None]),
            row(&[Some("5"), Some("ed"), Some("1.5"), Some("us west"), None]),
            row(&[Some("6"), Some("ada"), Some("0.5"), Some("us west"), None]),
        ]
    );
}

/// A key naming a data column of a file listed only after one without that column is still the
/// file's column, once: the directory's value is no column, so the file without it reads null.
#[test]
fn a_key_naming_a_column_a_later_file_holds_is_one_column() {
    let dir = tempfile::tempdir().unwrap();
    let table = dir.path().join("orders");
    let region = || Field::new("region", DataType::Utf8, true);
    parquet(
        &table.join("region=eu/a.parquet"),
        vec![id()],
        vec![ids(&[1])],
    );
    parquet(
        &table.join("region=us/b.parquet"),
        vec![id(), region()],
        vec![ids(&[2]), names(&[Some("us-east")])],
    );
    let source = Source::detect(table).unwrap();
    let rows = same_as_the_grid(&source);
    assert_eq!(
        rows,
        [row(&[Some("1"), None]), row(&[Some("2"), Some("us-east")])]
    );
}

/// The SQL engine's `scan` reads every window the grid's local read does, row for row: unsorted
/// windows across file boundaries, and sorted ones with ties and nulls, in each direction — nulls
/// last either way.
#[test]
fn windows_across_files_are_the_grids() {
    let dir = tempfile::tempdir().unwrap();
    let source = Source::detect(build_dir(dir.path())).unwrap();
    let ctx = RequestContext::detached();
    let sorts = [
        None,
        Some(("id", false)),
        Some(("id", true)),
        Some(("name", false)),
        Some(("name", true)),
        Some(("score", false)),
        Some(("score", true)),
        Some(("region", false)),
        Some(("region", true)),
        Some(("day", false)),
        Some(("day", true)),
    ];
    for sort in sorts {
        for (offset, limit) in [(0, 9), (1, 3), (2, 2), (4, 10), (8, 1), (9, 5)] {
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

/// A struct column, in one file and not another, flattened: the grid's leaf columns, null where
/// the file had no struct.
#[test]
fn a_flattened_struct_column_is_the_grids() {
    let dir = tempfile::tempdir().unwrap();
    let table = dir.path().join("users");
    let place = Fields::from(vec![
        Field::new("city", DataType::Utf8, true),
        Field::new("floor", DataType::Int32, true),
    ]);
    parquet(
        &table.join("team=a/1.parquet"),
        vec![
            id(),
            Field::new("place", DataType::Struct(place.clone()), true),
        ],
        vec![
            ids(&[1, 2]),
            Arc::new(StructArray::new(
                place,
                vec![
                    names(&[Some("oslo"), Some("rome")]),
                    Arc::new(Int32Array::from(vec![Some(3), None])) as ArrayRef,
                ],
                Some(vec![true, false].into()),
            )),
        ],
    );
    parquet(&table.join("team=b/2.parquet"), vec![id()], vec![ids(&[3])]);
    let source = Source::detect(&table)
        .unwrap()
        .with_flatten(Some(Flatten::All));
    let rows = same_as_the_grid(&source);
    let (schema, _) = run(&source, "SELECT * FROM t LIMIT 0").unwrap();
    assert_eq!(
        columns(&schema)
            .into_iter()
            .map(|(name, _)| name)
            .collect::<Vec<_>>(),
        ["id", "place.city", "place.floor", "team"]
    );
    assert_eq!(
        rows,
        [
            row(&[Some("1"), Some("oslo"), Some("3"), Some("a")]),
            row(&[Some("2"), None, None, Some("a")]),
            row(&[Some("3"), None, None, Some("b")]),
        ]
    );
}

/// A data file that cannot be decoded is the error the grid's read of it is, of its kind and
/// with its words — not a query error.
#[test]
fn an_undecodable_data_file_is_the_grids_error() {
    let dir = tempfile::tempdir().unwrap();
    let table = build_dir(dir.path());
    overwrite_pages(&table.join("region=eu/day=2026-01-02/b.parquet"), None);
    let source = Source::detect(&table).unwrap();
    let grid = the_grid_cannot_read_it_whole(&source);
    assert!(
        matches!(grid, EngineError::Arrow(_) | EngineError::Parquet(_)),
        "{grid:?}"
    );
    for sql in [
        "SELECT * FROM t",
        "SELECT name FROM t ORDER BY id",
        "SELECT max(id) FROM t",
    ] {
        let failed = run(&source, sql).map(drop).unwrap_err();
        assert_eq!(
            std::mem::discriminant(&failed),
            std::mem::discriminant(&grid),
            "{sql}: {failed:?}"
        );
        assert_eq!(failed.to_string(), grid.to_string(), "{sql}");
    }
}

/// Files that give a column two types are the grid's refusal, word for word.
#[test]
fn a_column_of_two_types_is_the_grids_refusal() {
    let dir = tempfile::tempdir().unwrap();
    let table = dir.path().join("mixed");
    parquet(&table.join("a.parquet"), vec![id()], vec![ids(&[1])]);
    parquet(
        &table.join("b.parquet"),
        vec![Field::new("id", DataType::Utf8, true)],
        vec![names(&[Some("2")])],
    );
    let source = Source::detect(&table).unwrap();
    let grid = the_grid_cannot_read_it_whole(&source);
    assert!(grid.to_string().contains("schema mismatch"), "{grid}");
    for sql in ["SELECT * FROM t", "SELECT count(*) FROM t"] {
        let failed = run(&source, sql).map(drop).unwrap_err();
        assert!(
            matches!(failed, EngineError::UnsupportedFormat { .. }),
            "{sql}: {failed:?}"
        );
        assert_eq!(failed.to_string(), grid.to_string(), "{sql}");
    }
}

/// A query reads only the columns it uses: one whose pages cannot be decoded fails a query that
/// selects it, and not one that does not — nor a count, which reads no column.
#[test]
fn a_query_reads_only_the_columns_it_uses() {
    let dir = tempfile::tempdir().unwrap();
    let table = dir.path().join("wide");
    for (file, keys) in [("day=1/a.parquet", [1i64, 2]), ("day=2/b.parquet", [3, 4])] {
        let path = table.join(file);
        parquet(
            &path,
            vec![id(), Field::new("pad", DataType::Utf8, true)],
            vec![
                ids(&keys),
                names(&[Some("x".repeat(64).as_str()), Some("y")]),
            ],
        );
        overwrite_pages(&path, Some("pad"));
    }
    let source = Source::detect(&table).unwrap();
    the_grid_cannot_read_it_whole(&source);

    assert_eq!(
        query(&source, "SELECT id, day FROM t ORDER BY id"),
        [
            row(&[Some("1"), Some("1")]),
            row(&[Some("2"), Some("1")]),
            row(&[Some("3"), Some("2")]),
            row(&[Some("4"), Some("2")]),
        ]
    );
    assert_eq!(
        query(&source, "SELECT count(*) FROM t WHERE id > 1"),
        [[Some("3".into())]]
    );
    assert_eq!(
        query(&source, "SELECT count(*) FROM t"),
        [[Some("4".into())]]
    );
    for sql in ["SELECT pad FROM t", "SELECT * FROM t WHERE id = 3"] {
        assert!(run(&source, sql).is_err(), "{sql} read pad");
    }
}

/// The files of [`build_dir`]'s directory, by the names its doc gives them, at their paths in it.
const FILES: [(&str, &str); 5] = [
    ("d", "d.parquet"),
    ("f", "name=zz/f.parquet"),
    ("a", "region=eu/day=2026-01-01/a.parquet"),
    ("b", "region=eu/day=2026-01-02/b.parquet"),
    ("c", "region=us west/c.parquet"),
];

/// For each `(filter, reads)`: the filter's rows are those of the same filter over the whole
/// table read first (a `LIMIT` the filter cannot be pushed below); then, with the pages of every
/// file but `reads` overwritten — which that whole read now fails on — the filter still answers
/// with them, so it read those files alone.
fn skips(cases: &[(&str, &[&str])]) {
    for (filter, reads) in cases {
        let dir = tempfile::tempdir().unwrap();
        let table = build_dir(dir.path());
        let source = Source::detect(&table).unwrap();
        let whole = format!("SELECT * FROM (SELECT * FROM t LIMIT 1000000) WHERE {filter}");
        let pruned = format!("SELECT * FROM t WHERE {filter}");
        let mut want = query(&source, &whole);
        want.sort();
        let mut got = query(&source, &pruned);
        got.sort();
        assert_eq!(got, want, "{filter}");

        let mut skipped = 0;
        for (name, path) in FILES {
            if !reads.contains(&name) {
                overwrite_pages(&table.join(path), None);
                skipped += 1;
            }
        }
        assert!(skipped > 0, "{filter} skips no file");
        the_grid_cannot_read_it_whole(&source);
        assert!(run(&source, &whole).is_err(), "{filter}: the whole read");
        let mut got = query(&source, &pruned);
        got.sort();
        assert_eq!(got, want, "{filter}, the files it rules out unreadable");
    }
}

/// A filter that compares a partition column with a string reads only the files whose directory
/// it holds for, compared as text, as SQL compares the column's rows: a file under no such
/// directory has null there, which no comparison holds for. The filter is still applied to the
/// rows of the files read.
#[test]
fn a_filter_on_a_partition_column_reads_only_the_files_it_can_match() {
    skips(&[
        ("region = 'eu'", &["a", "b"]),
        ("'eu' = region", &["a", "b"]),
        ("region <> 'eu'", &["c"]),
        ("day = '2026-01-02'", &["b"]),
        ("day > '2026-01-01'", &["b"]),
        ("day <= '2026-01-01'", &["a"]),
        ("region = 'us west'", &["c"]),
        ("region = 'eu' AND day >= '2026-01-02'", &["b"]),
        ("region = 'eu' AND id > 1", &["a", "b"]),
        ("region = 'eu' AND score IS NULL", &["a", "b"]),
        ("region = 'nowhere'", &[]),
    ]);
}

/// A filter on a partition column that is not a comparison with a string, or on a key that names
/// a data column, reads every file and answers as the whole read does.
#[test]
fn a_filter_the_directories_cannot_decide_reads_every_file() {
    let dir = tempfile::tempdir().unwrap();
    let source = Source::detect(build_dir(dir.path())).unwrap();
    for filter in [
        "region LIKE 'e%'",
        "region IS NULL",
        "day IS NOT NULL",
        "name = 'zz'",
        "name = 'hu'",
        "region = 'eu' OR id = 7",
        "upper(region) = 'EU'",
    ] {
        let mut want = query(
            &source,
            &format!("SELECT * FROM (SELECT * FROM t LIMIT 1000000) WHERE {filter}"),
        );
        let mut got = query(&source, &format!("SELECT * FROM t WHERE {filter}"));
        want.sort();
        got.sort();
        assert_eq!(got, want, "{filter}");
    }
}

/// The grid's filtered window over a directory, read by the SQL engine's `scan`, reads only the
/// files its filter on a partition column can match: its count and its rows answer with every
/// other file unreadable.
#[test]
fn a_grid_filter_on_a_partition_column_reads_only_the_files_it_can_match() {
    use lakeleto::engine::{FilterOp, FilterSpec};

    let dir = tempfile::tempdir().unwrap();
    let table = build_dir(dir.path());
    let source = Source::detect(&table).unwrap();
    let ctx = RequestContext::detached();
    let spec = ScanSpec {
        offset: 0,
        limit: 10,
        sort: Some(SortSpec {
            column: "id".into(),
            descending: false,
        }),
        filters: vec![FilterSpec {
            column: "region".into(),
            op: FilterOp::Eq,
            value: "eu".into(),
        }],
        projection: None,
    };
    let want = DataFusionEngine::new().scan(&ctx, &source, &spec).unwrap();
    assert_eq!(want.matched_rows, 3);
    for (name, path) in FILES {
        if !["a", "b"].contains(&name) {
            overwrite_pages(&table.join(path), None);
        }
    }
    the_grid_cannot_read_it_whole(&source);
    let got = DataFusionEngine::new().scan(&ctx, &source, &spec).unwrap();
    assert_eq!(got.matched_rows, 3);
    assert_eq!(cells(&got.batch.batches), cells(&want.batch.batches));
}
