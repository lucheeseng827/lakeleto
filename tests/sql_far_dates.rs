//! What SQL compares a timestamp with is compared as written: a date before 1677 or after 2262, which
//! nanoseconds do not hold, and digits that the column's unit does not hold. In every unit, with a time
//! zone and without, as a text, a `TIMESTAMP` and a `DATE`, over Parquet, CSV, Delta and Iceberg, and by
//! the grid's filters, which are made SQL.
//!
//! Run with: `cargo test --features sql,delta,iceberg --test sql_far_dates`.
#![cfg(feature = "sql")]

use std::fs;
use std::path::Path;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{ArrayRef, Date32Array, Int64Array, RecordBatch};
use arrow_schema::{DataType, TimeUnit};
use arrow_select::concat::concat_batches;
use parquet::arrow::ArrowWriter;

use lakeleto::engine::sql::DataFusionEngine;
use lakeleto::engine::{Engine, FilterOp, FilterSpec, NamedSource, ScanSpec};
use lakeleto::{RequestContext, Source};

const SECOND: i128 = 1_000_000_000;
const DAY: i128 = 86_400 * SECOND;

/// Times as a query writes them, with the day that each is of, counted from the first of 1970, and the
/// nanoseconds after its midnight.
const WRITTEN: [(&str, i128, i128); 9] = [
    ("0001-01-01", -719_162, 0),
    ("1500-01-01", -171_664, 0),
    ("1677-09-21", -106_752, 0),
    ("1970-01-01", 0, 0),
    ("2024-05-06", 19_849, 0),
    ("2024-05-06T00:00:00.123456789", 19_849, 123_456_789),
    ("2262-04-12", 106_752, 0),
    ("9999-12-30T23:59:59.5", 2_932_895, DAY - SECOND / 2),
    ("9999-12-31", 2_932_896, 0),
];

/// The rows of a table: beside its number, each one's time and its date, both counted from 1970, or
/// null.
struct Rows {
    at: Vec<Option<i128>>,
    d: Vec<Option<i128>>,
}

impl Rows {
    /// Times that `unit` holds: those that are written, the last before 1970, and none.
    fn of(unit: TimeUnit) -> Self {
        let size = nanos_in(unit);
        let written = WRITTEN.iter().map(|(_, day, nanos)| day * DAY + nanos);
        let mut at: Vec<Option<i128>> = written
            .chain([-size])
            .map(|time| time.div_euclid(size))
            .filter(|time| i64::try_from(*time).is_ok())
            .map(|time| Some(time * size))
            .collect();
        at.push(None);
        // Any day beside any time, and the far ones too.
        let days = WRITTEN.iter().map(|(_, day, _)| Some(day * DAY));
        let d = days.rev().chain([None]).cycle().take(at.len()).collect();
        Self { at, d }
    }

    fn batch(&self, unit: TimeUnit, zone: Option<&str>) -> RecordBatch {
        let whole = |time: &Option<i128>| time.map(|time| (time / nanos_in(unit)) as i64);
        let at: Int64Array = self.at.iter().map(whole).collect();
        let at = arrow_cast::cast(&at, &DataType::Timestamp(unit, zone.map(Into::into))).unwrap();
        let d = self
            .d
            .iter()
            .map(|time| time.map(|time| (time / DAY) as i32));
        let columns: [(&str, ArrayRef); 3] = [
            (
                "id",
                Arc::new((1..=self.at.len() as i64).collect::<Int64Array>()),
            ),
            ("at", at),
            ("d", Arc::new(d.collect::<Date32Array>())),
        ];
        RecordBatch::try_from_iter_with_nullable(columns.map(|(n, c)| (n, c, true))).unwrap()
    }
}

fn nanos_in(unit: TimeUnit) -> i128 {
    match unit {
        TimeUnit::Second => SECOND,
        TimeUnit::Millisecond => 1_000_000,
        TimeUnit::Microsecond => 1_000,
        TimeUnit::Nanosecond => 1,
    }
}

const OPS: [&str; 8] = [
    "=",
    "<>",
    "<",
    "<=",
    ">",
    ">=",
    "IS DISTINCT FROM",
    "IS NOT DISTINCT FROM",
];

/// What a condition is for a row: null if SQL cannot say.
type Held = Option<bool>;

fn holds(one: Option<i128>, op: &str, other: Option<i128>) -> Held {
    let is = |of: fn(&i128, &i128) -> bool| Some(of(&one?, &other?));
    match op {
        "=" => is(i128::eq),
        "<>" => is(i128::ne),
        "<" => is(i128::lt),
        "<=" => is(i128::le),
        ">" => is(i128::gt),
        ">=" => is(i128::ge),
        "IS DISTINCT FROM" => Some(one != other),
        _ => Some(one == other),
    }
}

fn turned(op: &str) -> &str {
    match op {
        "<" => ">",
        "<=" => ">=",
        ">" => "<",
        ">=" => "<=",
        op => op,
    }
}

/// Conditions of a table of `rows`, whose times are in a zone `ahead` nanoseconds of UTC, and what
/// each is for every row.
fn conditions(rows: &Rows, ahead: i128) -> Vec<(String, Vec<Held>)> {
    let mut all = Vec::new();
    let mut add = |sql: String, held: &dyn Fn(usize) -> Held| {
        all.push((sql, (0..rows.at.len()).map(held).collect()));
    };
    for (column, of) in [("at", &rows.at), ("d", &rows.d)] {
        // Each time in the forms in which it can be beside this column, and whether that is a date.
        let mut times: Vec<(String, i128, bool)> = Vec::new();
        for (text, day, nanos) in WRITTEN {
            let utc = day * DAY + nanos;
            let local = if column == "at" { utc - ahead } else { utc };
            times.push((format!("TIMESTAMP '{text}'"), local, false));
            if column == "at" {
                times.push((format!("'{text}'"), local, false));
            }
            // A day starts at midnight in UTC, whatever the zone of the column.
            if nanos == 0 {
                times.push((format!("DATE '{text}'"), utc, true));
            }
        }
        for (text, time, _) in &times {
            for op in OPS {
                let held = |row: usize| holds(of[row], op, Some(*time));
                add(format!("{column} {op} {text}"), &held);
                add(format!("{text} {} {column}", turned(op)), &held);
            }
        }
        let ahead = if column == "at" { ahead } else { 0 };
        for (i, (low, from, low_is_date)) in times.iter().enumerate() {
            let (high, to, high_is_date) = &times[(i * 7 + 5) % times.len()];
            // DataFusion compares with both in one way: in no zone for two dates, and for one among the
            // values of an `IN`, and else in the zone of the column, which is a date's too.
            let both = |no_zone: bool| {
                [(from, low_is_date), (to, high_is_date)].map(|(time, is_date)| match is_date {
                    true if !no_zone => time - ahead,
                    false if no_zone => time + ahead,
                    _ => *time,
                })
            };
            let ends = both(*low_is_date && *high_is_date);
            let values = both(*low_is_date || *high_is_date);
            let within = |row: usize| of[row].map(|time| ends[0] <= time && time <= ends[1]);
            let one_of = |row: usize| of[row].map(|time| values.contains(&time));
            let not = |held: Held| held.map(|held| !held);
            // With a null among the others, a row can be found, but not be known to be none of them.
            let or_null = |row: usize| one_of(row).filter(|found| *found);
            let between = format!("BETWEEN {low} AND {high}");
            add(format!("{column} {between}"), &within);
            add(format!("{column} NOT {between}"), &|row| not(within(row)));
            add(format!("{column} IN ({low}, {high})"), &one_of);
            add(format!("{column} NOT IN ({low}, {high})"), &|row| {
                not(one_of(row))
            });
            add(format!("{column} IN ({low}, NULL, {high})"), &or_null);
            add(format!("{column} NOT IN ({low}, NULL, {high})"), &|row| {
                not(or_null(row))
            });
        }
    }
    for op in OPS {
        add(format!("at {op} d"), &|row| {
            holds(rows.at[row], op, rows.d[row])
        });
        add(format!("d {op} at"), &|row| {
            holds(rows.d[row], op, rows.at[row])
        });
    }
    all
}

/// What `sql` answers of the table `source`, `t`.
#[track_caller]
fn query(source: &Source, sql: &str) -> RecordBatch {
    let table = NamedSource {
        name: "t".to_string(),
        source: source.clone(),
    };
    let answer = DataFusionEngine::default()
        .query(&RequestContext::detached(), sql, &[table])
        .unwrap_or_else(|e| panic!("{e}: {sql}"));
    concat_batches(&answer.schema, &answer.batches).unwrap()
}

/// The numbers that `sql` answers, in order.
#[track_caller]
fn numbers(source: &Source, sql: &str) -> Vec<i64> {
    let answer = query(source, sql);
    let mut numbers = answer
        .column(0)
        .as_primitive::<Int64Type>()
        .values()
        .to_vec();
    numbers.sort();
    numbers
}

/// Each condition, as a column, is for every row what it is.
#[track_caller]
fn are(source: &Source, conditions: &[(String, Vec<Held>)]) {
    for some in conditions.chunks(200) {
        let columns = (0..)
            .zip(some)
            .map(|(i, (sql, _))| format!("{sql} AS c{i}"));
        let columns = columns.collect::<Vec<_>>().join(", ");
        let answer = query(source, &format!("SELECT {columns} FROM t ORDER BY id"));
        for ((sql, want), held) in some.iter().zip(answer.columns()) {
            let held: Vec<Held> = held.as_boolean().iter().collect();
            assert_eq!(held, *want, "{sql} in {}", source.path.display());
        }
    }
}

/// Each fifth condition, which comes to every operator, finds as a `WHERE` the rows that it holds for.
#[track_caller]
fn find(source: &Source, conditions: &[(String, Vec<Held>)]) {
    let fifths: Vec<_> = conditions.iter().step_by(5).collect();
    for some in fifths.chunks(60) {
        // The numbers of the rows that each finds, by a thousand for each.
        let each = (0..).zip(some);
        let sql = each.map(|(i, (sql, _))| format!("SELECT {i} * 1000 + id FROM t WHERE {sql}"));
        let found = numbers(source, &sql.collect::<Vec<_>>().join(" UNION ALL "));
        for (i, (sql, want)) in (0..).zip(some) {
            let of = found.iter().filter(|number| *number / 1000 == i);
            let want = (1..).zip(want).filter(|(_, held)| **held == Some(true));
            assert_eq!(
                of.map(|number| number % 1000).collect::<Vec<i64>>(),
                want.map(|(id, _)| id).collect::<Vec<i64>>(),
                "{sql} in {}",
                source.path.display()
            );
        }
    }
}

/// `batch` as a Parquet file.
fn parquet(path: &Path, batch: &RecordBatch) {
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    let file = fs::File::create(path).unwrap();
    let mut writer = ArrowWriter::try_new(file, batch.schema(), None).unwrap();
    writer.write(batch).unwrap();
    writer.close().unwrap();
}

/// A file for each row, so that what a query leaves unread by its statistics is told by the rows.
fn parquets(root: &Path, batch: &RecordBatch) {
    for row in 0..batch.num_rows() {
        parquet(&root.join(format!("{row}.parquet")), &batch.slice(row, 1));
    }
}

#[test]
fn a_time_of_any_unit_and_zone_is_compared_as_written() {
    let dir = tempfile::tempdir().unwrap();
    use TimeUnit::{Microsecond, Millisecond, Nanosecond};
    for unit in [Millisecond, Microsecond, Nanosecond] {
        for (zone, ahead) in [(None, 0), (Some("UTC"), 0), (Some("+02:00"), DAY / 12)] {
            let rows = Rows::of(unit);
            let path = dir
                .path()
                .join(format!("{unit:?}{ahead}{}.parquet", zone.is_some()));
            parquet(&path, &rows.batch(unit, zone));
            let source = Source::detect(&path).unwrap();
            are(&source, &conditions(&rows, ahead));
        }
    }
}

/// The same where a file is told to be left out by what is said of it: by its statistics, by the
/// folder it is in, and by a Delta table's log. A CSV's times are in seconds.
#[test]
fn a_file_is_left_out_only_if_no_row_of_it_is_found() {
    let dir = tempfile::tempdir().unwrap();
    let rows = Rows::of(TimeUnit::Microsecond);
    let batch = rows.batch(TimeUnit::Microsecond, None);
    let conditions = conditions(&rows, 0);
    let folder = dir.path().join("folder");
    parquets(&folder, &batch);
    find(&Source::detect(&folder).unwrap(), &conditions);
    let nanos = Rows::of(TimeUnit::Nanosecond);
    let folder = dir.path().join("nanos");
    parquets(&folder, &nanos.batch(TimeUnit::Nanosecond, None));
    find(
        &Source::detect(&folder).unwrap(),
        &self::conditions(&nanos, 0),
    );

    #[cfg(feature = "delta")]
    for partition in ["d", "at"] {
        let table = dir.path().join(format!("delta_{partition}"));
        delta(&table, &batch, partition);
        find(&Source::detect(&table).unwrap(), &conditions);
    }

    let rows = Rows::of(TimeUnit::Second);
    let csv = dir.path().join("t.csv");
    let file = fs::File::create(&csv).unwrap();
    let mut writer = arrow_csv::Writer::new(file);
    writer.write(&rows.batch(TimeUnit::Second, None)).unwrap();
    find(&Source::detect(&csv).unwrap(), &self::conditions(&rows, 0));
}

/// A Delta table of `batch`, a file for each row, partitioned by a column that its files do not have.
#[cfg(feature = "delta")]
fn delta(root: &Path, batch: &RecordBatch, partition: &str) {
    use arrow_cast::display::{ArrayFormatter, FormatOptions};
    use serde_json::json;
    let index = batch.schema().index_of(partition).unwrap();
    let kept: Vec<usize> = (0..batch.num_columns()).filter(|i| *i != index).collect();
    let rest = batch.project(&kept).unwrap();
    parquets(root, &rest);
    let options = FormatOptions::default().with_timestamp_format(Some("%Y-%m-%d %H:%M:%S%.6f"));
    let shown = ArrayFormatter::try_new(batch.column(index), &options).unwrap();
    let files = (0..batch.num_rows()).map(|row| {
        let null = batch.column(index).is_null(row);
        let value = (!null).then(|| shown.value(row).to_string());
        let path = format!("{row}.parquet");
        let size = fs::metadata(root.join(&path)).unwrap().len();
        json!({"add": {"path": path, "partitionValues": {partition: value}, "size": size,
            "modificationTime": 0, "dataChange": true}})
    });
    let field =
        |name: &str, ty: &str| json!({"name": name, "type": ty, "nullable": true, "metadata": {}});
    let fields = [
        field("id", "long"),
        field("at", "timestamp"),
        field("d", "date"),
    ];
    let schema = json!({"type": "struct", "fields": fields});
    let table = [
        json!({"protocol": {"minReaderVersion": 1, "minWriterVersion": 2}}),
        json!({"metaData": {"id": "t", "format": {"provider": "parquet", "options": {}},
            "schemaString": schema.to_string(), "partitionColumns": [partition], "configuration": {}}}),
    ];
    fs::create_dir_all(root.join("_delta_log")).unwrap();
    let log: Vec<String> = table
        .into_iter()
        .chain(files)
        .map(|line| line.to_string())
        .collect();
    fs::write(
        root.join("_delta_log/00000000000000000000.json"),
        log.join("\n"),
    )
    .unwrap();
}

/// The grid's filters, which are made SQL.
#[test]
fn a_filter_of_the_grid_takes_a_far_date() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("t.parquet");
    let rows = Rows::of(TimeUnit::Microsecond);
    parquet(&path, &rows.batch(TimeUnit::Microsecond, None));
    let source = Source::detect(&path).unwrap();
    let ops = [
        ("=", FilterOp::Eq),
        ("<>", FilterOp::Ne),
        ("<", FilterOp::Lt),
        ("<=", FilterOp::Le),
        (">", FilterOp::Gt),
        (">=", FilterOp::Ge),
    ];
    for (text, day, nanos) in WRITTEN {
        for (sql, op) in ops {
            let spec = ScanSpec {
                offset: 0,
                limit: 100,
                projection: Some(vec!["id".to_string()]),
                sort: None,
                filters: vec![FilterSpec {
                    column: "at".to_string(),
                    op,
                    value: text.to_string(),
                }],
            };
            let is = |at: &Option<i128>| holds(*at, sql, Some(day * DAY + nanos)) == Some(true);
            let want: Vec<i64> = (1..)
                .zip(&rows.at)
                .filter(|(_, at)| is(at))
                .map(|(id, _)| id)
                .collect();
            let found = DataFusionEngine::default()
                .scan(&RequestContext::detached(), &source, &spec)
                .unwrap();
            let batches = found.batch.batches.iter();
            let ids =
                batches.flat_map(|batch| batch.column(0).as_primitive::<Int64Type>().values());
            assert_eq!(ids.copied().collect::<Vec<_>>(), want, "at {sql} {text}");
        }
    }
}

/// Beside a column of nanoseconds, a time of another unit is not made one of nanoseconds that it does
/// not fit in: also where it is only seen later to be one value for all rows.
#[test]
fn a_column_of_nanoseconds_beside_a_time_that_it_cannot_hold() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("t.parquet");
    let digits = [123_456_789, 123_456_000].map(|nanos| 19_849 * DAY + nanos);
    let rows = Rows {
        at: digits.map(Some).to_vec(),
        d: vec![None, None],
    };
    parquet(&path, &rows.batch(TimeUnit::Nanosecond, None));
    let source = Source::detect(&path).unwrap();
    let far = "arrow_cast('9999-12-31', 'Timestamp(µs)')";
    let near = "arrow_cast('2024-05-06T00:00:00.123456', 'Timestamp(µs)')";
    let given = format!("(SELECT id, at, {far} AS far FROM t)");
    for (sql, ids) in [
        (format!("t WHERE at < {far}"), vec![1, 2]),
        (format!("t WHERE at < {far} - INTERVAL '1 day'"), vec![1, 2]),
        // Just after the last nanosecond, in a zone where it is before that.
        (
            "t WHERE at < arrow_cast('2262-04-11T22:00:00', 'Timestamp(µs, \"-03:00\")')"
                .to_string(),
            vec![1, 2],
        ),
        (
            "t WHERE at::timestamp(6) < '9999-12-31'".to_string(),
            vec![1, 2],
        ),
        (
            format!("t WHERE at < (SELECT max({far}) FROM t)"),
            vec![1, 2],
        ),
        (format!("t WHERE {far} <= at"), vec![]),
        // Digits below a microsecond count beside what is written, not between columns.
        (format!("t WHERE at = {near}"), vec![2]),
        (format!("t WHERE at > {near}"), vec![1]),
        (format!("{given} WHERE at < far"), vec![1, 2]),
    ] {
        assert_eq!(
            numbers(&source, &format!("SELECT id FROM {sql}")),
            ids,
            "{sql}"
        );
    }
}

/// A table with a time of each unit, a date, all of them in a struct, and the time in microseconds in a zone:
/// one row has far ones, and one none.
fn mixed(path: &Path) -> Source {
    use arrow_array::{StructArray, TimestampMicrosecondArray, TimestampNanosecondArray};
    let (day, noon) = (19_849 * DAY, 19_849 * DAY + DAY / 2);
    let whole = |time: i128, unit: TimeUnit| Some((time / nanos_in(unit)) as i64);
    let at = [day, noon, 2_932_896 * DAY].map(|time| whole(time, TimeUnit::Microsecond));
    let ns = [day + 100, noon, day + 2 * DAY].map(|time| whole(time, TimeUnit::Nanosecond));
    let at: TimestampMicrosecondArray = at.into_iter().chain([None]).collect();
    let z: ArrayRef = Arc::new(at.clone().with_timezone("UTC"));
    let at: ArrayRef = Arc::new(at);
    let ns: ArrayRef = Arc::new(
        ns.into_iter()
            .chain([None])
            .collect::<TimestampNanosecondArray>(),
    );
    let d: ArrayRef = Arc::new(Date32Array::from(vec![
        Some(19_850),
        Some(19_849),
        Some(2_932_896),
        None,
    ]));
    let parts = [("at", &at), ("ns", &ns), ("d", &d)];
    let parts = RecordBatch::try_from_iter_with_nullable(parts.map(|(n, c)| (n, c.clone(), true)));
    let batch = RecordBatch::try_from_iter_with_nullable([
        (
            "id",
            Arc::new(Int64Array::from(vec![1, 2, 3, 4])) as ArrayRef,
            false,
        ),
        ("at", at, true),
        ("ns", ns, true),
        ("d", d, true),
        ("st", Arc::new(StructArray::from(parts.unwrap())), true),
        ("z", z, true),
    ]);
    parquet(path, &batch.unwrap());
    Source::detect(path).unwrap()
}

/// Comparisons in all parts of a query, and of what is no plain column.
#[test]
fn a_time_is_compared_anywhere_in_a_query() {
    let dir = tempfile::tempdir().unwrap();
    let source = mixed(&dir.path().join("t.parquet"));
    for (sql, want) in [
        ("SELECT id FROM t WHERE at = (SELECT max(at) FROM t)", vec![3]),
        ("WITH c AS (SELECT DATE '9999-12-31' AS far) SELECT id FROM t, c WHERE at < far", vec![1, 2]),
        ("SELECT id FROM t WHERE at < TIMESTAMP '9999-12-31'::timestamp(6)", vec![1, 2]),
        ("SELECT count(*) FROM t GROUP BY at < '9999-12-31' HAVING max(at) = '9999-12-31'", vec![1]),
        ("SELECT count(*) FROM t GROUP BY ROLLUP(at < '9999-12-31')", vec![1, 1, 2, 4]),
        ("SELECT count(*) OVER (PARTITION BY at < '9999-12-31' ORDER BY id) FROM t", vec![1, 1, 1, 2]),
        ("SELECT sum(CASE WHEN at > '9000-01-01' THEN id END) FROM t", vec![3]),
        ("SELECT a.id FROM t a JOIN t b ON a.at = b.d AND b.d > TIMESTAMP '9000-01-01T00:00:01'", vec![3]),
        ("SELECT id FROM t a WHERE EXISTS (SELECT 1 FROM t b WHERE b.id = a.id AND a.at > '9999-12-30')", vec![3]),
        // What a union makes of nanoseconds.
        ("SELECT id FROM (SELECT id, at AS x FROM t UNION ALL SELECT id + 10, ns FROM t) WHERE x < '9999-12-31'", vec![1, 2, 11, 12, 13]),
        // Of a date and of a time.
        ("SELECT id FROM t WHERE CASE WHEN id = 1 THEN d WHEN id = 2 THEN at END <= TIMESTAMP '2024-05-06T12:00:00'", vec![2]),
        ("SELECT id FROM (SELECT id + 10 AS id, d AS x FROM t UNION ALL SELECT id, at FROM t) WHERE x <= TIMESTAMP '2024-05-06T12:00:00'", vec![1, 2, 12]),
        // Among values that are not written.
        ("SELECT id FROM t WHERE at IN ('2024-05-06', (SELECT max(at) FROM t))", vec![1, 3]),
        ("SELECT id FROM t WHERE at IN ('9999-12-31', (SELECT min(at) FROM t))", vec![1, 3]),
        ("SELECT id FROM t WHERE '9999-12-31' IN (at, d, ns)", vec![3]),
        // Two columns are compared without the digits that one of them does not have.
        ("SELECT id FROM t a WHERE EXISTS (SELECT 1 FROM t b WHERE b.ns = a.at)", vec![1, 2]),
        ("SELECT a.id FROM t a JOIN t b ON a.st['at'] = b.st['ns']", vec![1, 2]),
        ("SELECT a.id FROM t a JOIN t b ON a.d > b.ns AND a.id = b.id", vec![1, 3]),
        ("SELECT a.id FROM t a JOIN t b ON a.d + 1 = b.st['ns']", vec![1]),
        ("SELECT b.id FROM t a JOIN t b ON a.d IS NOT DISTINCT FROM b.st['ns'] WHERE a.id IN (2, 4)", vec![4]),
        // In a subquery that DataFusion joins by its own column.
        ("SELECT coalesce((SELECT sum(b.id) FROM t b WHERE b.d = a.ns - INTERVAL '1 day'), 0) FROM t a", vec![0, 0, 0, 1]),
        ("SELECT coalesce((SELECT sum(b.id) FROM t b WHERE b.ns = a.d + 1), 0) FROM t a", vec![0, 0, 0, 3]),
        ("SELECT coalesce((SELECT sum(b.id) FROM t b WHERE b.z = a.d), 0) FROM t a", vec![0, 0, 1, 3]),
        ("SELECT id FROM t WHERE d NOT IN (SELECT ns FROM t WHERE id < 4)", vec![1, 2, 3]),
        ("SELECT id FROM t WHERE d + 1 IN (SELECT ns FROM t)", vec![1]),
        ("SELECT id FROM t WHERE z > d", vec![2]),
        ("SELECT id FROM t WHERE z <> d", vec![1, 2]),
        ("SELECT id FROM t WHERE z IS NOT DISTINCT FROM d", vec![3, 4]),
        ("SELECT id FROM t WHERE d > ns", vec![1, 3]),
        ("SELECT id FROM t WHERE st['d'] > ns", vec![1, 3]),
        ("SELECT id FROM t WHERE d >= now()", vec![3]),
        ("SELECT count(*) FROM (SELECT (d > at) IS TRUE AND d IS NOT DISTINCT FROM TIMESTAMP '2024-05-06T12:00:00' AS x FROM t) GROUP BY x", vec![4]),
        ("SELECT id FROM t WHERE ns::date < TIMESTAMP '9999-12-31'", vec![1, 2, 3]),
        // Nanoseconds under a cast that DataFusion finds, or goes through, only later.
        ("SELECT id FROM t WHERE ns::timestamp(6)::timestamp(0) < '9999-12-31'", vec![1, 2, 3]),
        ("SELECT id FROM t WHERE TRY_CAST(ns AS TIMESTAMP(6)) < '9999-12-31'", vec![1, 2, 3]),
        ("SELECT id FROM t WHERE arrow_cast(ns, 'Timestamp(µs)') < '9999-12-31'", vec![1, 2, 3]),
        ("SELECT id FROM t WHERE coalesce(ns::timestamp(6))::timestamp(3) <> '9999-12-31'", vec![1, 2, 3]),
        ("SELECT id FROM t WHERE CASE WHEN 1 = 1 THEN ns::timestamp(6) END NOT IN ('9999-12-31', '1500-01-01')", vec![1, 2, 3]),
        ("SELECT id FROM t WHERE arrow_cast(ns, 'Timestamp(µs)') IS DISTINCT FROM '9999-12-31'", vec![1, 2, 3, 4]),
        // By a part of a column, which DataFusion can sort only when it is cast.
        ("SELECT count(*) OVER (PARTITION BY st['d'] < TIMESTAMP '2024-05-07' ORDER BY id) FROM t WHERE id < 3", vec![1, 1]),
        ("SELECT count(*) OVER (PARTITION BY st['d'] > TIMESTAMP '2024-05-06T12:00:00' ORDER BY id) FROM t WHERE id < 3", vec![1, 1]),
        ("SELECT count(*) OVER (PARTITION BY d > greatest(at, ns) ORDER BY id) FROM t WHERE id < 3", vec![1, 1]),
        ("SELECT array_agg(id ORDER BY ns < d, id)[1] FROM t WHERE id < 3", vec![2]),
        // Digits that no unit has at such a date.
        ("SELECT id FROM t WHERE at = '9999-12-31T00:00:00.0000005'", vec![]),
        ("SELECT id FROM t WHERE at < TIMESTAMP '9999-12-31T00:00:00.0000005'", vec![1, 2, 3]),
        // Digits that the query itself drops.
        ("SELECT id FROM t WHERE at = TIMESTAMP '2024-05-06T12:00:00.0000001'", vec![]),
        ("SELECT id FROM t WHERE at = TIMESTAMP '2024-05-06T12:00:00.0000001'::timestamp(6)", vec![2]),
        ("SELECT id FROM t WHERE at = '2024-05-06T12:00:00.0000001'::timestamp(6)", vec![2]),
    ] {
        assert_eq!(numbers(&source, sql), want, "{sql}");
    }
}

/// A date beside the nanoseconds nearest to it, and beside the first and the last of them, in columns that
/// have no null: a union with another such column is told so.
#[test]
fn a_date_is_compared_to_the_last_nanosecond() {
    use arrow_array::{TimestampMillisecondArray, TimestampNanosecondArray};
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("t.parquet");
    let (day, next) = (19_849, 19_850);
    let start = |day: i32| i64::from(day) * DAY as i64;
    let rows = [
        (2_932_896, i64::MAX),
        (day, i64::MAX),
        (-171_664, i64::MIN + 1),
        (day, start(day)),
        (day, start(day) + 1),
        (next, start(next) - 1),
    ];
    // In New York, where it is some hours before what UTC has.
    let noon = (1..).map(|hours| start(day) / 1_000_000 + (12 + hours) * 3_600_000);
    let noon = TimestampMillisecondArray::from_iter_values(noon.take(rows.len()));
    let days = Date32Array::from_iter_values(rows.map(|(day, _)| day));
    let times = TimestampNanosecondArray::from_iter_values(rows.map(|(_, time)| time));
    let batch = RecordBatch::try_from_iter_with_nullable([
        (
            "id",
            Arc::new(Int64Array::from_iter_values(1..=6)) as ArrayRef,
            false,
        ),
        ("d", Arc::new(days), false),
        ("ns", Arc::new(times), false),
        (
            "ny",
            Arc::new(noon.with_timezone("America/New_York")),
            false,
        ),
    ]);
    parquet(&path, &batch.unwrap());
    let source = Source::detect(&path).unwrap();
    for (sql, want) in [
        ("SELECT id FROM t WHERE d = ns", vec![4]),
        ("SELECT id FROM t WHERE ns <> d", vec![1, 2, 3, 5, 6]),
        ("SELECT id FROM t WHERE NOT (d = ns)", vec![1, 2, 3, 5, 6]),
        ("SELECT id FROM t WHERE (d = ns) IS FALSE", vec![1, 2, 3, 5, 6]),
        ("SELECT id FROM t WHERE d = ns OR id = 1", vec![1, 4]),
        ("SELECT sum(id) FROM t GROUP BY d = ns", vec![4, 17]),
        ("SELECT a.id FROM t a LEFT JOIN t b ON a.d = b.ns WHERE b.id IS NULL", vec![1, 3, 6]),
        ("SELECT id FROM t a WHERE NOT EXISTS (SELECT 1 FROM t b WHERE a.d = b.ns)", vec![1, 3, 6]),
        ("SELECT id FROM t WHERE d < ns", vec![2, 3, 5]),
        ("SELECT id FROM t WHERE ns >= d", vec![2, 3, 4, 5]),
        ("SELECT id FROM t WHERE d > ns", vec![1, 6]),
        ("SELECT id FROM t WHERE ns <= d", vec![1, 4, 6]),
        ("SELECT a.id FROM t a JOIN t b ON a.d = b.ns", vec![2, 4, 5]),
        ("SELECT id FROM t WHERE d <= ny", vec![2, 3, 4, 5]),
        ("SELECT id FROM t WHERE d BETWEEN DATE '2024-05-06' AND ny", vec![2, 4, 5]),
        ("SELECT count(*) FROM (SELECT d < ns AS x FROM t UNION ALL SELECT id = 1 FROM t) GROUP BY x", vec![4, 8]),
        ("SELECT count(*) FROM (SELECT ns < '9999-12-31' AS x FROM t UNION ALL SELECT id = 1 FROM t) GROUP BY x", vec![5, 7]),
    ] {
        assert_eq!(numbers(&source, sql), want, "{sql}");
    }
}

/// A date beside a time that has a zone, from summer to winter: DataFusion's own guess of how many rows that
/// leaves came to more than all, and the query was refused.
#[test]
fn a_date_is_compared_across_a_change_of_the_clock() {
    use arrow_array::TimestampMillisecondArray;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("t.parquet");
    // The 6th and 7th of May and the 30th of November 2024, and noon of these, of the 8th and of the next.
    let days = Date32Array::from(vec![19_849, 19_850, 20_057]);
    let noons = [19_849, 19_851, 20_058].map(|day| day * 86_400_000 + 43_200_000);
    let noons = TimestampMillisecondArray::from_iter_values(noons);
    let batch = RecordBatch::try_from_iter_with_nullable([
        (
            "id",
            Arc::new(Int64Array::from_iter_values(1..=3)) as ArrayRef,
            false,
        ),
        ("d", Arc::new(days), false),
        (
            "ny",
            Arc::new(noons.with_timezone("America/New_York")),
            false,
        ),
    ]);
    parquet(&path, &batch.unwrap());
    let source = Source::detect(&path).unwrap();
    for (sql, want) in [
        ("SELECT id FROM t WHERE d <= ny", vec![1, 2, 3]),
        ("SELECT id FROM t WHERE ny < d", vec![]),
        (
            "SELECT id FROM t WHERE d = ny - INTERVAL '12 hours'",
            vec![1],
        ),
        ("SELECT id FROM t WHERE d = ny OR id = 2", vec![2]),
        (
            "SELECT id FROM t WHERE d BETWEEN DATE '2024-05-07' AND ny",
            vec![2, 3],
        ),
        (
            "SELECT id FROM t WHERE d >= DATE '2024-05-07' AND d <= ny",
            vec![2, 3],
        ),
    ] {
        assert_eq!(numbers(&source, sql), want, "{sql}");
    }
}

/// Where a far date is not compared with, it is refused as before, and not taken for another.
#[test]
fn a_far_date_that_is_not_compared_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let source = mixed(&dir.path().join("t.parquet"));
    let table = NamedSource {
        name: "t".to_string(),
        source,
    };
    for sql in [
        "SELECT coalesce(at, TIMESTAMP '9999-12-31') FROM t",
        "SELECT id FROM t WHERE coalesce(at, TIMESTAMP '9999-12-31') > '2024-05-06'",
        "WITH c AS (SELECT TIMESTAMP '9999-12-31' AS far) SELECT id FROM t, c WHERE at < far",
        "SELECT CASE at WHEN '9999-12-31' THEN 1 END FROM t",
        "SELECT id FROM t WHERE to_timestamp('9999-12-31') > at",
        "SELECT id FROM t WHERE d IN (SELECT at FROM t)",
        "SELECT id FROM t WHERE ns NOT IN (SELECT d FROM t WHERE id < 4)",
        "SELECT id FROM t WHERE at = (SELECT DATE '9999-12-31')",
        "SELECT id FROM t WHERE (SELECT max(at) FROM t) > '2024-05-06'",
        "SELECT id FROM t WHERE at IN ('9999-12-31', ns)",
        "SELECT CAST(at AS TIMESTAMP) FROM t",
        "SELECT id FROM t WHERE z::timestamp > ns",
        "SELECT id FROM t WHERE z::timestamp IS DISTINCT FROM ns",
    ] {
        let answer = DataFusionEngine::default().query(
            &RequestContext::detached(),
            sql,
            std::slice::from_ref(&table),
        );
        let Err(e) = answer else {
            panic!("{sql} is answered");
        };
        let why = e.to_string();
        let far = [
            "verflow",
            "exceeds the representable",
            "represented as nano",
        ];
        assert!(far.iter().any(|far| why.contains(far)), "{sql}: {why}");
    }
}

/// A file is still asked by its statistics whether it has any such row.
#[test]
fn statistics_are_asked_of_a_comparison() {
    let dir = tempfile::tempdir().unwrap();
    let source = mixed(&dir.path().join("t.parquet"));
    for (condition, asked) in [
        ("at < '9999-12-31'", "at_min"),
        ("at IN ('9999-12-31', TIMESTAMP '1500-01-01')", "at_min"),
        (
            "at BETWEEN '2024-05-06T00:00:00.0000001' AND DATE '9999-12-31'",
            "at_max",
        ),
        ("at = '2024-05-06T00:00:00.0000001'", "at_max"),
        ("d < TIMESTAMP '9999-12-31'", "d_min"),
        ("ns = d AND ns = '2024-05-06'", "ns_min"),
        ("d >= now()", "d_max"),
    ] {
        let plan = query(
            &source,
            &format!("EXPLAIN SELECT id FROM t WHERE {condition}"),
        );
        let plan = arrow_cast::pretty::pretty_format_batches(&[plan])
            .unwrap()
            .to_string();
        let pruned = plan.split("pruning_predicate=").nth(1);
        assert!(
            pruned.is_some_and(|by| by.contains(asked)),
            "{condition}: {plan}"
        );
    }
}
