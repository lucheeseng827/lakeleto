//! Timestamps of Parquet's old 96-bit type, which Spark, Hive and Impala write, are the dates that
//! were written: in the grid and in SQL, from one file, a folder of them, a Delta table, and an
//! object store. In nanoseconds, which they are read in by default, a date before 1677 or after
//! 2262 comes out as another one, and `9999-12-31` is a common one for "no end".
//!
//! Run with: `cargo test --features sql,delta,object-store --test parquet_int96`.
#![cfg(feature = "sql")]

use std::fs;
use std::path::Path;
use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef, Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray,
    TimestampNanosecondArray,
};
use arrow_cast::display::{ArrayFormatter, FormatOptions};
use arrow_schema::{DataType, Field, Schema as ArrowSchema, TimeUnit};
use parquet::arrow::{add_encoded_arrow_schema_to_metadata, ArrowWriter};
use parquet::data_type::{Int64Type, Int96, Int96Type};
use parquet::file::properties::WriterProperties;
use parquet::file::writer::SerializedFileWriter;

use lakeleto::drift::drift;
use lakeleto::engine::sql::DataFusionEngine;
use lakeleto::engine::{Engine, FilterOp, FilterSpec, NamedSource, ScanSpec};
use lakeleto::{LocalReaderEngine, RequestContext, Source};

const DAY: i64 = 86_400_000_000_000;

/// `nanos` after midnight, `days` from the first of 1970, as those files hold it.
fn at(days: i32, nanos: i64) -> Int96 {
    let mut value = Int96::new();
    let day = (2_440_588 + days) as u32; // the Julian day
    value.set_data(nanos as u32, (nanos >> 32) as u32, day);
    value
}

/// Three rows of them, and what they are: long ago, with digits below the microsecond, and the last
/// day there is.
fn far() -> [Int96; 3] {
    [at(-171_664, 0), at(-1, DAY - 1), at(2_932_896, DAY - 1_000)]
}
const FAR: [&str; 3] = [
    "1500-01-01T00:00:00",
    "1969-12-31T23:59:59.999999",
    "9999-12-31T23:59:59.999999",
];

/// A file of `schema`, each column of values with its definition levels, every value a row of its
/// own; with the writer's Arrow schema beside them when `described` has one.
fn write_as(
    path: &Path,
    schema: &str,
    times: &[Int96],
    full: &[i16],
    described: Option<ArrowSchema>,
) {
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    let schema = parquet::schema::parser::parse_message_type(schema).unwrap();
    let mut properties = WriterProperties::default();
    if let Some(arrow) = described {
        add_encoded_arrow_schema_to_metadata(&arrow, &mut properties);
    }
    let out = fs::File::create(path).unwrap();
    let mut writer =
        SerializedFileWriter::new(out, Arc::new(schema), Arc::new(properties)).unwrap();
    let mut group = writer.next_row_group().unwrap();
    let ids: Vec<i64> = (1..).take(times.len()).collect();
    let mut full = full.iter();
    while let Some(mut column) = group.next_column().unwrap() {
        let levels = vec![*full.next().unwrap(); times.len()];
        let one_each = vec![0; times.len()];
        match column.untyped() {
            parquet::column::writer::ColumnWriter::Int64ColumnWriter(_) => column
                .typed::<Int64Type>()
                .write_batch(&ids, Some(&levels), Some(&one_each)),
            _ => column
                .typed::<Int96Type>()
                .write_batch(times, Some(&levels), Some(&one_each)),
        }
        .unwrap();
        column.close().unwrap();
    }
    group.close().unwrap();
    writer.close().unwrap();
}

const FLAT: &str = "message t { optional int64 id; optional int96 at; }";

/// A file with an `id` and an `at`, as Spark writes it.
fn old(path: &Path, times: &[Int96]) {
    write_as(path, FLAT, times, &[1, 1], None);
}

/// A file with an `id` and an `at` of another type, as writers of today write it.
fn new(path: &Path, id: i64, at: ArrayRef) {
    write(
        path,
        &[("id", Arc::new(Int64Array::from(vec![id]))), ("at", at)],
    );
}

/// A file with these columns, as writers of today write it.
fn write(path: &Path, columns: &[(&str, ArrayRef)]) {
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    let columns = columns.iter().map(|(name, of)| (*name, of.clone(), true));
    let batch = RecordBatch::try_from_iter_with_nullable(columns).unwrap();
    let mut writer =
        ArrowWriter::try_new(fs::File::create(path).unwrap(), batch.schema(), None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
}

fn micros(value: i64) -> TimestampMicrosecondArray {
    TimestampMicrosecondArray::from(vec![value])
}

fn us(zone: Option<&str>) -> DataType {
    DataType::Timestamp(TimeUnit::Microsecond, zone.map(Into::into))
}

/// Every row, its cells as they are shown, with `|` between them.
fn rows(batches: &[RecordBatch]) -> Vec<String> {
    let mut out = Vec::new();
    for batch in batches {
        let options = FormatOptions::default();
        let shown: Vec<_> = (batch.columns().iter())
            .map(|c| ArrayFormatter::try_new(c, &options).unwrap())
            .collect();
        for row in 0..batch.num_rows() {
            let cells: Vec<String> = shown.iter().map(|c| c.value(row).to_string()).collect();
            out.push(cells.join("|"));
        }
    }
    out
}

/// The type `source`'s `at` is read as and its rows, as the grid and as SQL have them, which must
/// be one: by the order of `id`.
#[track_caller]
fn read(
    local: &LocalReaderEngine,
    sql: &DataFusionEngine,
    source: &Source,
) -> (DataType, Vec<String>) {
    let ctx = RequestContext::detached();
    let grid = local.preview(&ctx, source, 100).unwrap();
    let mut shown = rows(&grid.batches);
    shown.sort();
    let at = |s: &ArrowSchema| s.field_with_name("at").unwrap().data_type().clone();
    let (ty, by_sql) = queried(sql, source, "SELECT * FROM t ORDER BY id");
    assert_eq!((at(&grid.schema), shown), (ty.clone(), by_sql.clone()));
    (ty, by_sql)
}

/// The type of `at` and the rows that `query` of table `t` answers.
#[track_caller]
fn queried(sql: &DataFusionEngine, source: &Source, query: &str) -> (DataType, Vec<String>) {
    let table = NamedSource {
        name: "t".to_string(),
        source: source.clone(),
    };
    let answer = sql
        .query(&RequestContext::detached(), query, &[table])
        .unwrap();
    let ty = match answer.schema.field_with_name("at") {
        Ok(at) => at.data_type().clone(),
        Err(_) => DataType::Null,
    };
    (ty, rows(&answer.batches))
}

fn here(source: &Source) -> (DataType, Vec<String>) {
    read(
        &LocalReaderEngine::default(),
        &DataFusionEngine::default(),
        source,
    )
}

fn numbered(shown: &[&str]) -> Vec<String> {
    let each = shown.iter().zip(1..);
    each.map(|(at, id)| format!("{id}|{at}")).collect()
}

/// One file: its rows, a filter of them, their profile and an order by the column.
#[test]
fn a_file_has_the_dates_that_were_written() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("t.parquet");
    old(&path, &far());
    let source = Source::detect(&path).unwrap();
    assert_eq!(here(&source), (us(None), numbered(&FAR)));

    let ctx = RequestContext::detached();
    let (local, sql) = (LocalReaderEngine::default(), DataFusionEngine::default());
    let spec = ScanSpec {
        offset: 0,
        limit: 10,
        projection: None,
        sort: None,
        filters: vec![FilterSpec {
            column: "at".to_string(),
            op: FilterOp::Gt,
            // Within what nanoseconds hold: SQL compares with no other date yet, of any file.
            value: "2200-01-01T00:00:00".to_string(),
        }],
    };
    for engine in [&local as &dyn Engine, &sql] {
        let name = engine.name();
        let found = engine.scan(&ctx, &source, &spec).unwrap();
        assert_eq!(rows(&found.batch.batches), numbered(&FAR)[2..], "{name}");
        let profile = engine.profile(&ctx, &source, 100).unwrap();
        let column = &profile.columns[1];
        let ends = (column.min.as_deref(), column.max.as_deref());
        assert_eq!(ends, (Some(FAR[0]), Some(FAR[2])), "{name}");
        let schema = engine.schema(&ctx, &source).unwrap();
        assert_eq!(schema.columns[1].data_type, us(None).to_string(), "{name}");
    }
    let last = queried(&sql, &source, "SELECT max(at) AS at FROM t");
    assert_eq!(last, (us(None), vec![FAR[2].to_string()]));
    let few = "SELECT id FROM t WHERE at < TIMESTAMP '1700-01-01'";
    assert_eq!(queried(&sql, &source, few).1, ["1"]);
}

/// The Arrow schema a writer left beside the rows says what unit and zone its column had, and is
/// followed, but for nanoseconds: those are what the type is read in when nothing is said.
#[test]
fn the_type_a_writer_describes_is_kept() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("t.parquet");
    let ms = DataType::Timestamp(TimeUnit::Millisecond, None);
    let ns = DataType::Timestamp(TimeUnit::Nanosecond, None);
    let near = [at(0, 1_002_003_004)];
    for (said, read, shown) in [
        (us(None), us(None), "1970-01-01T00:00:01.002003"),
        (
            us(Some("UTC")),
            us(Some("UTC")),
            "1970-01-01T00:00:01.002003Z",
        ),
        (ms.clone(), ms, "1970-01-01T00:00:01.002"),
        (ns, us(None), "1970-01-01T00:00:01.002003"),
    ] {
        let schema = ArrowSchema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("at", said, true),
        ]);
        write_as(&path, FLAT, &near, &[1, 1], Some(schema));
        let source = Source::detect(&path).unwrap();
        assert_eq!(here(&source), (read, numbered(&[shown])));
    }
}

/// Inside structs, lists and maps, the lists as Spark names their parts and as Hive does.
#[test]
fn a_nested_one_is_read_as_the_date_it_is() {
    let dir = tempfile::tempdir().unwrap();
    let schema = "message t {
        optional int64 id;
        optional group s { optional int64 n; optional int96 t; }
        optional group l (LIST) { repeated group list { optional int96 element; } }
        optional group h (LIST) { repeated group bag { optional int96 array_element; } }
        optional group a (LIST) { repeated int96 array; }
        optional group m (MAP) { repeated group key_value { required int96 key; optional int96 value; } }
        optional int96 at;
    }";
    let levels = [1, 2, 2, 3, 3, 2, 2, 3, 1];
    let want: Vec<String> = (FAR.iter().zip(1..))
        .map(|(t, id)| format!("{id}|{{n: {id}, t: {t}}}|[{t}]|[{t}]|[{t}]|{{{t}: {t}}}|{t}"))
        .collect();
    let one = dir.path().join("one.parquet");
    write_as(&one, schema, &far(), &levels, None);
    assert_eq!(
        here(&Source::detect(&one).unwrap()),
        (us(None), want.clone())
    );
    let folder = dir.path().join("folder");
    write_as(&folder.join("a.parquet"), schema, &far(), &levels, None);
    assert_eq!(here(&Source::detect(&folder).unwrap()), (us(None), want));
}

/// A folder where files of today are beside the old ones is one table, whichever file is first:
/// the column is in microseconds, and an instant where the others' is one, as Spark's is.
#[test]
fn a_folder_of_old_and_new_files_is_one_table() {
    let second = 1_000_000;
    let ns = |v: i64| TimestampNanosecondArray::from(vec![v]);
    let cases: [(ArrayRef, DataType, &str); 4] = [
        (Arc::new(micros(second)), us(None), "1970-01-01T00:00:01"),
        (
            Arc::new(micros(second).with_timezone("UTC")),
            us(Some("UTC")),
            "1970-01-01T00:00:01Z",
        ),
        (
            Arc::new(ns(1_234_567_891)),
            us(None),
            "1970-01-01T00:00:01.234567",
        ),
        (
            Arc::new(ns(1_234_567_891).with_timezone("UTC")),
            us(Some("UTC")),
            "1970-01-01T00:00:01.234567Z",
        ),
    ];
    for (column, ty, shown) in cases {
        let zone = if shown.ends_with('Z') { "Z" } else { "" };
        let dates = FAR.map(|at| format!("{at}{zone}"));
        let want = numbered(&[&dates[0], &dates[1], &dates[2], shown]);
        for (first, second) in [("a", "b"), ("b", "a")] {
            let dir = tempfile::tempdir().unwrap();
            old(&dir.path().join(first).with_extension("parquet"), &far());
            let other = dir.path().join(second).with_extension("parquet");
            new(&other, 4, column.clone());
            // And another of each, for what two were made to agree on to hold for a third.
            old(&dir.path().join("c.parquet"), &[]);
            new(&dir.path().join("d.parquet"), 5, column.slice(0, 1));
            let source = Source::detect(dir.path()).unwrap();
            let mut want = want.clone();
            want.push(format!("5|{shown}"));
            assert_eq!(here(&source), (ty.clone(), want), "{column:?}, {first}");
            let report = drift(&RequestContext::detached(), &source, None).unwrap();
            assert!(report.conflicts.is_empty(), "{report:#?}");
        }
    }
}

/// The same inside a struct and a list.
#[test]
fn a_folder_of_old_and_new_nested_ones_is_one_table() {
    let dir = tempfile::tempdir().unwrap();
    let schema = "message t {
        optional int64 id;
        optional group s { optional int96 t; }
        optional group l (LIST) { repeated group list { optional int96 element; } }
        optional int96 at;
    }";
    write_as(
        &dir.path().join("a.parquet"),
        schema,
        &far(),
        &[1, 2, 3, 1],
        None,
    );
    let schema = "message t {
        optional int64 id;
        optional group s { optional int64 t (TIMESTAMP(NANOS,false)); }
        optional group l (LIST) { repeated group list { optional int64 element (TIMESTAMP(MICROS,true)); } }
        optional int64 at (TIMESTAMP(NANOS,true));
    }";
    // Its `id` is 1, and each of the others 1 of its unit.
    write_as(
        &dir.path().join("b.parquet"),
        schema,
        &far()[..1],
        &[1, 2, 3, 1],
        None,
    );
    let old = FAR.iter().zip(1..);
    let old = old.map(|(t, id)| format!("{id}|{{t: {t}}}|[{t}Z]|{t}Z"));
    let epoch = "1970-01-01T00:00:00";
    let mut want: Vec<String> = old.collect();
    want.push(format!("1|{{t: {epoch}}}|[{epoch}.000001Z]|{epoch}Z"));
    want.sort();
    let source = Source::detect(dir.path()).unwrap();
    let ctx = RequestContext::detached();
    let grid = LocalReaderEngine::default()
        .preview(&ctx, &source, 10)
        .unwrap();
    let (ty, mut by_sql) = queried(&DataFusionEngine::default(), &source, "SELECT * FROM t");
    let mut grid = rows(&grid.batches);
    grid.sort();
    by_sql.sort();
    assert_eq!((ty, &by_sql, &grid), (us(Some("UTC")), &want, &want));
}

/// Digits below a microsecond are left out of both types, also before 1970: the same time in an old
/// file and in one of nanoseconds is one, by every way to read a folder, and its own to a filter.
#[test]
fn the_same_time_in_an_old_file_and_in_nanoseconds_is_one() {
    // 1 and 1,999 nanoseconds before 1970, and two times with digits below the microsecond.
    let times = [-1, -1_999, 1_234_567_891, 2_234_567_891];
    let shown = [
        "1969-12-31T23:59:59.999999",
        "1969-12-31T23:59:59.999998",
        "1970-01-01T00:00:01.234567",
        "1970-01-01T00:00:02.234567",
    ];
    for zone in [None, Some("UTC")] {
        let dir = tempfile::tempdir().unwrap();
        let day = |ns: i64| at(ns.div_euclid(DAY) as i32, ns.rem_euclid(DAY));
        old(&dir.path().join("t/a.parquet"), &times.map(day));
        let ids: ArrayRef = Arc::new(Int64Array::from_iter_values(5..=8));
        let ns = TimestampNanosecondArray::from(times.to_vec()).with_timezone_opt(zone);
        write(
            &dir.path().join("t/b.parquet"),
            &[("id", ids), ("at", Arc::new(ns))],
        );
        let z = zone.map_or("", |_| "Z");
        let twice = shown.iter().chain(&shown).map(|at| format!("{at}{z}"));
        let want: Vec<String> = twice
            .zip(1..)
            .map(|(at, id)| format!("{id}|{at}"))
            .collect();
        let folder = Source::detect(dir.path().join("t")).unwrap();
        assert_eq!(here(&folder), (us(zone), want.clone()));

        // The folder is read by the grid's own reader, and the files a pattern has by DataFusion's.
        let files = Source::with_format(dir.path().join("t/*.parquet"), lakeleto::Format::Parquet);
        let sql = DataFusionEngine::default();
        for source in [&folder, &files] {
            let ask = |query: &str| queried(&sql, source, query).1;
            assert_eq!(ask("SELECT * FROM t ORDER BY id"), want);
            for (i, at) in shown.iter().enumerate() {
                let query = format!("SELECT id FROM t WHERE at = TIMESTAMP '{at}' ORDER BY id");
                let both = [(i + 1).to_string(), (i + 5).to_string()];
                assert_eq!(ask(&query), both, "{at}");
            }
            let few = format!("SELECT id FROM t WHERE at <= TIMESTAMP '{}'", shown[2]);
            assert_eq!(
                ask(&format!("{few} ORDER BY id")),
                ["1", "2", "3", "5", "6", "7"]
            );
            let all = "SELECT min(at), max(at), count(DISTINCT at), count(*) FROM t";
            let ends = format!("{}{z}|{}{z}|4|8", shown[1], shown[3]);
            assert_eq!(ask(all), [ends]);
        }
    }
}

/// What else differs between files with an old timestamp and files without is joined or refused by
/// SQL, over the files that a pattern has, as between any files: a column that is all null in one, a
/// struct with a field more, a list of required values.
#[test]
fn files_that_differ_in_more_are_joined_as_any_are() {
    use arrow_array::types::Int64Type as I64;
    use arrow_array::{ListArray, NullArray, StructArray};
    let int = |v: i64| -> ArrayRef { Arc::new(Int64Array::from(vec![v])) };
    let field = |name: &str, null: bool| Arc::new(Field::new(name, DataType::Int64, null));
    let list = |null: bool| -> ArrayRef {
        let list = ListArray::from_iter_primitive::<I64, _, _>([Some([Some(7)])]);
        let (_, offsets, values, _) = list.into_parts();
        let item = Arc::new(Field::new("element", DataType::Int64, null));
        Arc::new(ListArray::new(item, offsets, values, None))
    };
    let of = |fields: &[&str], null: bool| -> ArrayRef {
        let each = fields.iter().map(|name| (field(name, null), int(7)));
        Arc::new(StructArray::from(each.collect::<Vec<_>>()))
    };
    let cases: [(ArrayRef, ArrayRef, [&str; 2]); 4] = [
        (
            Arc::new(StringArray::from(vec!["x"])),
            Arc::new(NullArray::new(1)),
            ["x", ""],
        ),
        (
            of(&["a"], true),
            of(&["a", "b"], true),
            ["{a: 7, b: }", "{a: 7, b: 7}"],
        ),
        (of(&["a"], true), of(&["a"], false), ["{a: 7}", "{a: 7}"]),
        (list(true), list(false), ["[7]", "[7]"]),
    ];
    let sql = DataFusionEngine::default();
    for (one, other, shown) in cases {
        let dir = tempfile::tempdir().unwrap();
        let near = TimestampNanosecondArray::from(vec![1_234_567_891]);
        let near: ArrayRef = Arc::new(near);
        let columns = |id, v: &ArrayRef| [("id", int(id)), ("at", near.clone()), ("v", v.clone())];
        // Arrow's writer has no such type, so its file has the two other columns alone.
        old(&dir.path().join("a.parquet"), &[at(0, 1_234_567_891)]);
        write(&dir.path().join("b.parquet"), &columns(2, &one));
        write(&dir.path().join("c.parquet"), &columns(3, &other));
        let files = Source::with_format(dir.path().join("*.parquet"), lakeleto::Format::Parquet);
        let (ty, got) = queried(&sql, &files, "SELECT id, at, v FROM t ORDER BY id");
        let time = "1970-01-01T00:00:01.234567";
        let want = [
            format!("1|{time}|"),
            format!("2|{time}|{}", shown[0]),
            format!("3|{time}|{}", shown[1]),
        ];
        assert_eq!((ty, got), (us(None), want.to_vec()));
    }

    // And lists of old timestamps, their parts named as Hive names them in one file.
    let dir = tempfile::tempdir().unwrap();
    for (name, parts) in [("a", ["list", "element"]), ("b", ["bag", "array_element"])] {
        let [list, item] = parts;
        let schema = format!(
            "message t {{ optional int64 id; optional group l (LIST) {{ repeated group {list} \
             {{ optional int96 {item}; }} }} }}"
        );
        let path = dir.path().join(name).with_extension("parquet");
        write_as(&path, &schema, &[at(0, 1_000_000_000)], &[1, 3], None);
    }
    let files = Source::with_format(dir.path().join("*.parquet"), lakeleto::Format::Parquet);
    let got = queried(&sql, &files, "SELECT l FROM t").1;
    assert_eq!(got, ["[1970-01-01T00:00:01]", "[1970-01-01T00:00:01]"]);

    // A column of two types for good is the one that is named.
    let dir = tempfile::tempdir().unwrap();
    old(&dir.path().join("a.parquet"), &far());
    let near: ArrayRef = Arc::new(TimestampNanosecondArray::from(vec![1]));
    let text: ArrayRef = Arc::new(StringArray::from(vec!["x"]));
    write(&dir.path().join("b.parquet"), &[("at", near), ("id", text)]);
    let table = NamedSource {
        name: "t".to_string(),
        source: Source::with_format(dir.path().join("*.parquet"), lakeleto::Format::Parquet),
    };
    let refused = sql.query(&RequestContext::detached(), "SELECT 1 FROM t", &[table]);
    let refused = refused.err().expect("two types").to_string();
    assert!(refused.contains("'id'"), "{refused}");
}

/// Of a file read by the grid's reader for a list that DataFusion takes for another, every column is
/// what it is in the file: a required one too.
#[test]
fn a_file_with_hives_lists_has_its_own_columns() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("t.parquet");
    let schema = "message t {
        required int64 id;
        optional group h (LIST) { repeated group bag { optional int96 array_element; } }
    }";
    write_as(&path, schema, &far(), &[0, 3], None);
    let source = Source::detect(&path).unwrap();
    let ctx = RequestContext::detached();
    let grid = LocalReaderEngine::default().schema(&ctx, &source).unwrap();
    let by_sql = DataFusionEngine::default().schema(&ctx, &source).unwrap();
    let columns = |s: &lakeleto::engine::TableSchema| -> Vec<(String, String, bool)> {
        let each = s.columns.iter();
        each.map(|c| (c.name.clone(), c.data_type.clone(), c.nullable))
            .collect()
    };
    assert_eq!(columns(&by_sql), columns(&grid));
    assert!(!grid.columns[0].nullable);
}

/// What two files disagree on for good is refused as it was, and drift names it.
#[test]
fn a_folder_with_another_type_beside_it_is_refused() {
    let elsewhere = micros(0).with_timezone("+02:00");
    let text = StringArray::from(vec!["1970-01-01"]);
    for column in [Arc::new(elsewhere) as ArrayRef, Arc::new(text)] {
        let dir = tempfile::tempdir().unwrap();
        old(&dir.path().join("a.parquet"), &far());
        new(&dir.path().join("b.parquet"), 4, column.clone());
        let source = Source::detect(dir.path()).unwrap();
        let ctx = RequestContext::detached();
        let refused = LocalReaderEngine::default().schema(&ctx, &source);
        let refused = refused.unwrap_err().to_string();
        let (old, new) = (us(None), column.data_type());
        let said = format!("column `at` is `{old}` in one file but `{new}`");
        assert!(refused.contains(&said), "{refused}");
        let report = drift(&ctx, &source, None).unwrap();
        assert_eq!(report.conflicts.len(), 1, "{report:#?}");
        let types = &report.conflicts[0].types;
        assert_eq!(types[0].data_type, old.to_string());
        assert_eq!(types[1].data_type, new.to_string());
    }
}

/// The sum of the rows, in which a timestamp is in microseconds, is that of the same rows in a file
/// of today.
#[test]
fn the_checksum_is_that_of_the_same_rows_in_a_new_file() {
    let dir = tempfile::tempdir().unwrap();
    let (was, is) = (dir.path().join("a.parquet"), dir.path().join("b.parquet"));
    let last = at(2_932_896, DAY - 1_000);
    old(&was, &[last]);
    new(&is, 1, Arc::new(micros(253_402_300_799_999_999)));
    let sum = |path: &Path| {
        let out = std::process::Command::new(env!("CARGO_BIN_EXE_lakeleto"))
            .env_remove("LAKELETO_REMOTE_URL")
            .args(["checksum", path.to_str().unwrap(), "-o", "json"])
            .output()
            .unwrap();
        assert!(out.status.success(), "{out:?}");
        let report: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
        report["sum"].as_str().unwrap().to_string()
    };
    assert_eq!(sum(&was), sum(&is));
}

/// A Delta table of the files at `root`, whose log says what its timestamps are.
#[cfg(feature = "delta")]
fn delta(root: &Path, ty: &str) {
    let files = fs::read_dir(root).unwrap().map(|file| {
        let file = file.unwrap();
        let (name, size) = (file.file_name(), file.metadata().unwrap().len());
        serde_json::json!({"add": {"path": name.to_str().unwrap(), "partitionValues": {},
            "size": size, "modificationTime": 0, "dataChange": true}})
    });
    let files: Vec<_> = files.collect();
    let field = |name: &str, ty: &str| serde_json::json!({"name": name, "type": ty, "nullable": true, "metadata": {}});
    let schema =
        serde_json::json!({"type": "struct", "fields": [field("id", "long"), field("at", ty)]});
    let table = [
        serde_json::json!({"protocol": {"minReaderVersion": 1, "minWriterVersion": 2}}),
        serde_json::json!({"metaData": {"id": "t", "format": {"provider": "parquet", "options": {}},
            "schemaString": schema.to_string(), "partitionColumns": [], "configuration": {}}}),
    ];
    fs::create_dir_all(root.join("_delta_log")).unwrap();
    let log = table.iter().chain(&files).map(|line| line.to_string());
    let log = log.collect::<Vec<_>>().join("\n");
    fs::write(root.join("_delta_log/00000000000000000000.json"), log).unwrap();
}

#[cfg(feature = "delta")]
#[test]
fn a_delta_table_has_the_dates_that_were_written() {
    let dir = tempfile::tempdir().unwrap();
    old(&dir.path().join("a.parquet"), &far());
    // The second of them again, from a file of nanoseconds.
    let same = TimestampNanosecondArray::from(vec![-1]);
    new(&dir.path().join("b.parquet"), 4, Arc::new(same));
    delta(dir.path(), "timestamp");
    let source = Source::detect(dir.path()).unwrap();
    let want = numbered(&[FAR[0], FAR[1], FAR[2], FAR[1]]);
    assert_eq!(here(&source), (us(None), want));
}

#[cfg(feature = "object-store")]
#[path = "support/fake_s3.rs"]
mod fake_s3;

/// The same in an object store: a file, a folder of files for SQL (the grid reads a file), and a
/// Delta table.
#[cfg(feature = "object-store")]
#[test]
fn a_store_gives_the_dates_that_were_written() {
    let s3 = fake_s3::FakeS3::start();
    let local = LocalReaderEngine::default().with_store_options(s3.options());
    let sql = DataFusionEngine::with_store_options(s3.options());
    let dir = tempfile::tempdir().unwrap();
    let put = |from: &str, key: &str| s3.put(key, fs::read(dir.path().join(from)).unwrap());
    old(&dir.path().join("a.parquet"), &far());
    put("a.parquet", "one/a.parquet");
    let one = Source::detect("s3://bucket/one/a.parquet").unwrap();
    assert_eq!(read(&local, &sql, &one), (us(None), numbered(&FAR)));

    let ns = TimestampNanosecondArray::from(vec![1_234_567_891]);
    let columns: [(ArrayRef, &str, &str); 3] = [
        (Arc::new(micros(1_000_000)), "", "1970-01-01T00:00:01"),
        (
            Arc::new(micros(0).with_timezone("UTC")),
            "Z",
            "1970-01-01T00:00:00Z",
        ),
        (Arc::new(ns), "", "1970-01-01T00:00:01.234567"),
    ];
    for (i, (column, zone, shown)) in columns.into_iter().enumerate() {
        new(&dir.path().join("b.parquet"), 4, column);
        put("a.parquet", &format!("many{i}/a.parquet"));
        put("b.parquet", &format!("many{i}/b.parquet"));
        let many = Source::with_format(format!("s3://bucket/many{i}/"), lakeleto::Format::Parquet);
        let (ty, got) = queried(&sql, &many, "SELECT * FROM t ORDER BY id");
        let far = FAR.map(|at| format!("{at}{zone}"));
        let want = numbered(&[&far[0], &far[1], &far[2], shown]);
        let zone = (!zone.is_empty()).then_some("UTC");
        assert_eq!((ty, got), (us(zone), want), "{i}");
    }

    #[cfg(feature = "delta")]
    {
        old(&dir.path().join("d/a.parquet"), &far());
        delta(&dir.path().join("d"), "timestamp_ntz");
        put("d/a.parquet", "delta/a.parquet");
        let log = "_delta_log/00000000000000000000.json";
        put(&format!("d/{log}"), &format!("delta/{log}"));
        let source = Source::with_format("s3://bucket/delta", lakeleto::Format::Delta);
        assert_eq!(read(&local, &sql, &source), (us(None), numbered(&FAR)));
    }
}
