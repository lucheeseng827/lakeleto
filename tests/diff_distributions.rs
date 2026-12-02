//! `lakeleto diff --distributions`, read two ways: every row through the SQL engine, and a
//! sample larger than either table through the local reader. Both read every value, so they
//! must agree on every bin, every count and every shift, over every kind of column.
#![cfg(feature = "sql")]

use std::path::Path;
use std::sync::Arc;

use arrow_array::{
    ArrayRef, BooleanArray, Date32Array, Decimal128Array, Float64Array, Int64Array, RecordBatch,
    StringArray, Time64MicrosecondArray, TimestampMicrosecondArray, UInt64Array,
};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use lakeleto::diff::{diff, Change, DiffOptions, StatsMethod, StatsMode};
use lakeleto::engine::sql::DataFusionEngine;
use lakeleto::{EngineRegistry, LocalReaderEngine, RequestContext, Source};

/// One side: `n` rows of every kind of column, its values moved by `by`.
fn side(n: usize, by: i64) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("i", DataType::Int64, true),
        Field::new("u", DataType::UInt64, true),
        Field::new("f", DataType::Float64, true),
        Field::new("dec", DataType::Decimal128(10, 2), true),
        Field::new("d", DataType::Date32, true),
        Field::new(
            "ts",
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            true,
        ),
        Field::new("t", DataType::Time64(TimeUnit::Microsecond), true),
        Field::new("s", DataType::Utf8, true),
        Field::new("b", DataType::Boolean, true),
        Field::new("one", DataType::Int64, true),
        Field::new("none", DataType::Int64, true),
    ]));
    let n64 = n as i64;
    let rows = 0..n64;
    let columns: Vec<ArrayRef> = vec![
        Arc::new(Int64Array::from(
            rows.clone()
                .map(|k| (k % 11 != 0).then_some(k + by))
                .collect::<Vec<_>>(),
        )),
        // Past `i64::MAX`, where a cast to a signed type would wrap.
        Arc::new(UInt64Array::from(
            rows.clone()
                .map(|k| u64::MAX - (k as u64) * 1_000 - by as u64)
                .collect::<Vec<_>>(),
        )),
        Arc::new(Float64Array::from(
            rows.clone()
                .map(|k| match k % 17 {
                    0 => None,
                    1 => Some(f64::NAN),
                    2 => Some(f64::INFINITY),
                    _ => Some((k + by) as f64 / 3.0),
                })
                .collect::<Vec<_>>(),
        )),
        Arc::new(
            Decimal128Array::from(
                rows.clone()
                    .map(|k| (k * 37 + by * 100) % 100_000)
                    .map(i128::from)
                    .collect::<Vec<_>>(),
            )
            .with_precision_and_scale(10, 2)
            .unwrap(),
        ),
        Arc::new(Date32Array::from(
            rows.clone()
                .map(|k| 19_000 + (k % 400) as i32 + by as i32)
                .collect::<Vec<_>>(),
        )),
        Arc::new(
            TimestampMicrosecondArray::from(
                rows.clone()
                    .map(|k| 1_700_000_000_000_000 + (k + by) * 3_600_000_000)
                    .collect::<Vec<_>>(),
            )
            .with_timezone("UTC"),
        ),
        Arc::new(Time64MicrosecondArray::from(
            rows.clone()
                .map(|k| ((k * 7 + by) % 86_400) * 1_000_000)
                .collect::<Vec<_>>(),
        )),
        Arc::new(StringArray::from(
            rows.clone()
                .map(|k| {
                    (k % 13 != 0).then(|| {
                        ["web", "store", "phone", "partner"][((k + by) % 4) as usize].to_string()
                    })
                })
                .collect::<Vec<_>>(),
        )),
        Arc::new(BooleanArray::from(
            rows.clone()
                .map(|k| Some((k + by) % 3 == 0))
                .collect::<Vec<_>>(),
        )),
        Arc::new(Int64Array::from(vec![Some(7); n])),
        Arc::new(Int64Array::from(vec![None::<i64>; n])),
    ];
    RecordBatch::try_new(schema, columns).unwrap()
}

fn write(path: &Path, batch: &RecordBatch) {
    let mut w = parquet::arrow::ArrowWriter::try_new(
        std::fs::File::create(path).unwrap(),
        batch.schema(),
        None,
    )
    .unwrap();
    w.write(batch).unwrap();
    w.close().unwrap();
}

#[test]
fn every_row_by_sql_and_a_whole_sample_agree_on_every_distribution() {
    let dir = tempfile::tempdir().unwrap();
    let (l, r) = (
        dir.path().join("left.parquet"),
        dir.path().join("right.parquet"),
    );
    write(&l, &side(3_000, 0));
    write(&r, &side(2_400, 250));
    let (l, r) = (
        Source::resolve(&l, None).unwrap(),
        Source::resolve(&r, None).unwrap(),
    );
    let ctx = RequestContext::detached();
    let opts = |stats| DiffOptions {
        stats,
        distributions: Some(0.1),
        ..DiffOptions::default()
    };

    let sql = EngineRegistry::new(Arc::new(LocalReaderEngine::default()))
        .with_sql(Arc::new(DataFusionEngine::new()));
    let exact = diff(&ctx, &sql, &l, &r, &opts(StatsMode::Auto)).unwrap();
    let local = EngineRegistry::new(Arc::new(LocalReaderEngine::default()));
    let sampled = diff(&ctx, &local, &l, &r, &opts(StatsMode::Sample(1_000_000))).unwrap();

    let (e, s) = (
        exact.distributions.as_ref().unwrap(),
        sampled.distributions.as_ref().unwrap(),
    );
    assert_eq!(e.method, StatsMethod::Exact);
    assert_eq!(
        s.method,
        StatsMethod::Exact,
        "a sample past both tables is every row"
    );
    assert_eq!((e.left_rows_read, e.right_rows_read), (3_000, 2_400));
    assert_eq!((s.left_rows_read, s.right_rows_read), (3_000, 2_400));
    assert_eq!(
        e.columns, s.columns,
        "every bin, count and shift, both ways"
    );

    let column = |name: &str| e.columns.iter().find(|c| c.name == name).unwrap();
    // Every kind is compared, binned or counted, but the column with no value.
    for name in ["i", "u", "f", "dec", "d", "ts", "t"] {
        let c = column(name);
        let bins = c
            .bins
            .as_ref()
            .unwrap_or_else(|| panic!("{name} is binned"));
        assert_eq!(bins.edges.len(), bins.left.len() + 1, "{name}");
        assert_eq!(bins.left.iter().sum::<u64>(), c.left_values, "{name}");
        assert!(c.shift.is_some(), "{name}");
    }
    for name in ["s", "b"] {
        assert!(column(name).top_values.is_some(), "{name} is counted");
    }
    // A float's NaN and infinity are not values: of 3,000 rows, 3,000 / 17 rounded up are each
    // of null, NaN and infinity.
    assert_eq!(column("f").left_values, 3_000 - 3 * 177);
    // The same single value on both sides: one bin, no shift.
    assert_eq!(column("one").shift, Some(0.0));
    assert_eq!(column("one").bins.as_ref().unwrap().left.len(), 1);
    assert_eq!(
        column("none").not_compared.as_deref(),
        Some("neither side has a value")
    );
    assert_eq!(column("none").shift, None);
    // The dates moved by 250 days over a 400-day span: past the threshold, and found.
    assert!(column("d").changed);
    assert!(exact.found.contains(&Change::Distribution));
    assert!(sampled.found.contains(&Change::Distribution));
}

#[test]
fn a_table_against_itself_shifts_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("t.parquet");
    write(&path, &side(1_000, 0));
    let source = Source::resolve(&path, None).unwrap();
    let sql = EngineRegistry::new(Arc::new(LocalReaderEngine::default()))
        .with_sql(Arc::new(DataFusionEngine::new()));
    let report = diff(
        &RequestContext::detached(),
        &sql,
        &source,
        &source,
        &DiffOptions {
            distributions: Some(0.1),
            ..DiffOptions::default()
        },
    )
    .unwrap();
    let d = report.distributions.unwrap();
    assert!(d
        .columns
        .iter()
        .all(|c| c.shift.unwrap_or(0.0) == 0.0 && !c.changed));
    assert!(report.found.is_empty(), "{:?}", report.found);
}

#[test]
fn distributions_read_values_so_footer_statistics_refuse_them() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("t.parquet");
    write(&path, &side(10, 0));
    let source = Source::resolve(&path, None).unwrap();
    let err = diff(
        &RequestContext::detached(),
        &EngineRegistry::new(Arc::new(LocalReaderEngine::default())),
        &source,
        &source,
        &DiffOptions {
            stats: StatsMode::Footer,
            distributions: Some(0.1),
            ..DiffOptions::default()
        },
    )
    .unwrap_err()
    .to_string();
    assert!(err.contains("`--fast` reads none"), "{err}");
}
