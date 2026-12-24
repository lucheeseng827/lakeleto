//! Row digests of Arrow record batches: the row-digest spec for a program that holds a
//! table's rows itself, because it read them from Parquet, Iceberg or a query.
//!
//! The digest of a row here is the digest a store computes for the same row with the
//! spec's SQL, so a file and a warehouse table can be compared by two numbers.
//!
//! A type with no family under the spec (a list, a struct, a map, binary, a time of day,
//! an interval, a half-precision float) is refused by name, never printed and hoped for.
//! So is a value that the spec refuses, such as a decimal of more than 38 digits once
//! scaled.
//!
//! A timestamp finer than a microsecond is compared at the microsecond it falls in: a
//! change below that is not seen.

use std::collections::HashMap;
use std::fmt;

use arrow_array::cast::AsArray;
use arrow_array::types::*;
use arrow_array::{Array, ArrayRef, RecordBatch};
use arrow_schema::{DataType, Schema, TimeUnit};

use crate::row_digest::native::{decimal_text, digest, float_text, write_cell, Checksum, Value};
use crate::row_digest::{compare_as, folded, CompareAs, Family, MAX_PLACES};

/// Why there is no digest.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Error {
    /// The spec gives this table no checksum: a type with no family, a value it refuses, or
    /// two columns with one name.
    Refused(String),
    /// The caller asked what cannot be done: a column compared as its type is not, or at more
    /// than [`MAX_PLACES`].
    Asked(String),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Refused(why) | Error::Asked(why) => f.write_str(why),
        }
    }
}

impl std::error::Error for Error {}

/// A column that is compared, and how.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Column {
    pub name: String,
    pub compare: CompareAs,
}

/// An Arrow type's family, or `None` for one the spec refuses.
pub fn family(data_type: &DataType) -> Option<Family> {
    use DataType::*;
    Some(match data_type {
        Int8 | Int16 | Int32 | Int64 | UInt8 | UInt16 | UInt32 | UInt64 => {
            Family::Exact { scale: Some(0) }
        }
        // A negative scale is a whole number that ends in zeros.
        Decimal32(_, s) | Decimal64(_, s) | Decimal128(_, s) | Decimal256(_, s) => Family::Exact {
            scale: Some(u32::from(s.max(&0).unsigned_abs())),
        },
        Float32 | Float64 => Family::Float,
        Boolean => Family::Boolean,
        Date32 | Date64 => Family::Date,
        Timestamp(_, zone) => Family::Timestamp {
            zoned: zone.is_some(),
        },
        Utf8 | LargeUtf8 | Utf8View => Family::Text,
        Dictionary(_, values) => return family(values),
        _ => return None,
    })
}

/// The columns of `schema`, each compared with a column of its own type, in the spec's
/// order. `Err` names the columns that cannot be compared.
///
/// `float_digits` is the places a float is rounded to
/// ([`crate::row_digest::DEFAULT_FLOAT_DIGITS`] unless there is a reason).
pub fn columns(schema: &Schema, float_digits: u32) -> Result<Vec<Column>, Error> {
    let mut refused = Vec::new();
    let mut out = Vec::new();
    for field in schema.fields() {
        let name = field.name().clone();
        match family(field.data_type()).and_then(|f| compare_as(f, f, float_digits)) {
            Some(compare) => out.push(Column { name, compare }),
            None => refused.push(format!("`{name}` ({})", field.data_type())),
        }
    }
    if !refused.is_empty() {
        let why = format!("no digest for a column of {}", refused.join(", "));
        return Err(Error::Refused(why));
    }
    in_order(&mut out)?;
    Ok(out)
}

/// The spec's order: by name, which must tell the columns apart.
fn in_order(columns: &mut [Column]) -> Result<(), Error> {
    columns.sort_by_cached_key(|c| folded(&c.name));
    match columns
        .windows(2)
        .find(|w| folded(&w[0].name) == folded(&w[1].name))
    {
        Some(w) => Err(two_named(&w[0].name)),
        None => Ok(()),
    }
}

fn two_named(name: &str) -> Error {
    let name = folded(name);
    Error::Refused(format!("two columns are named `{name}`, ignoring case"))
}

/// The columns of `batch` by name, in lower case, and `None` for a name that two have.
fn by_name(batch: &RecordBatch) -> HashMap<String, Option<&ArrayRef>> {
    let mut found = HashMap::with_capacity(batch.num_columns());
    for (field, column) in batch.schema_ref().fields().iter().zip(batch.columns()) {
        found
            .entry(folded(field.name()))
            .and_modify(|one| *one = None)
            .or_insert(Some(column));
    }
    found
}

/// The digest of every row of `batch`, over `columns` in any order.
///
/// Columns are found by name, ignoring case. One the batch does not have is NULL in every
/// row, as one added to a table after a file was written is. `Err` is a value the spec
/// refuses, a column whose type cannot be compared as asked, or a name that two columns of
/// the batch have.
pub fn row_digests(batch: &RecordBatch, columns: &[Column]) -> Result<Vec<u64>, Error> {
    let mut columns = columns.to_vec();
    in_order(&mut columns)?;
    let found = by_name(batch);
    let cells = columns
        .iter()
        .map(|c| match found.get(&folded(&c.name)) {
            Some(Some(a)) => {
                writer(a, c.compare).map_err(|e| Error::Asked(format!("column `{}`: {e}", c.name)))
            }
            Some(None) => Err(two_named(&c.name)),
            None => Ok(null()),
        })
        .collect::<Result<Vec<_>, _>>()?;
    let mut text = String::new();
    (0..batch.num_rows())
        .map(|row| {
            text.clear();
            for (write, c) in cells.iter().zip(&columns) {
                write(row, &mut text)
                    .map_err(|e| Error::Refused(format!("column `{}`, row {row}: {e}", c.name)))?;
            }
            Ok(digest(&text))
        })
        .collect()
}

/// Add `batch`'s rows to a table's checksum.
pub fn add(to: &mut Checksum, batch: &RecordBatch, columns: &[Column]) -> Result<(), Error> {
    row_digests(batch, columns)?
        .into_iter()
        .for_each(|d| to.add(d));
    Ok(())
}

/// Writes one row's cell of one column, or says why the spec refuses its value.
type Writer = Box<dyn Fn(usize, &mut String) -> Result<(), String>>;

fn null() -> Writer {
    Box::new(|_, out| {
        write_cell(out, &Value::Null);
        Ok(())
    })
}

/// A writer of `a`'s values, each through `value`, and of its nulls.
fn cells<A: Array + 'static>(
    a: A,
    value: impl Fn(&A, usize, &mut String) -> Result<(), String> + 'static,
) -> Writer {
    Box::new(move |row, out| {
        if a.is_null(row) {
            write_cell(out, &Value::Null);
            Ok(())
        } else {
            value(&a, row, out)
        }
    })
}

const TOO_WIDE: &str = "a number that does not fit 38 digits once scaled";

/// `v` at `scale` places, written at `places`: rounded with a 5 going away from zero.
fn rescale(v: i128, scale: i32, places: u32) -> Result<i128, String> {
    // Zero at any scale, one whose power of ten does not fit among them.
    if v == 0 {
        return Ok(0);
    }
    let shift = places as i32 - scale;
    let power = |n: u32| 10i128.checked_pow(n).ok_or(TOO_WIDE);
    let scaled = if shift >= 0 {
        v.checked_mul(power(shift.unsigned_abs())?)
            .ok_or(TOO_WIDE)?
    } else {
        let by = power(shift.unsigned_abs())?;
        v / by + i128::from((v % by).unsigned_abs() * 2 >= by.unsigned_abs()) * v.signum()
    };
    if scaled.unsigned_abs() >= 10u128.pow(38) {
        return Err(TOO_WIDE.into());
    }
    Ok(scaled)
}

/// A writer of the column `a`, or why it is not compared so.
fn writer(a: &ArrayRef, compare: CompareAs) -> Result<Writer, String> {
    use DataType::*;
    if matches!(compare, CompareAs::Scaled { places, .. } if places > MAX_PLACES) {
        return Err(format!(
            "nothing is compared at more than {MAX_PLACES} places"
        ));
    }
    macro_rules! number {
        ($t:ty, $scale:expr, $places:expr) => {{
            let (scale, places) = ($scale, $places);
            cells(a.as_primitive::<$t>().clone(), move |a, row, out| {
                let v = rescale(i128::from(a.value(row)), scale, places)?;
                write_cell(out, &Value::Scaled(v));
                Ok(())
            })
        }};
    }
    macro_rules! float {
        ($t:ty, $places:expr) => {{
            let places = $places;
            cells(a.as_primitive::<$t>().clone(), move |a, row, out| {
                let text = float_text(f64::from(a.value(row)), places).ok_or(TOO_WIDE)?;
                write_cell(out, &Value::Float(&text));
                Ok(())
            })
        }};
    }
    // DuckDB writes an infinite date or timestamp to a file as the largest number of its
    // type, or minus that. A store refuses it, and so must this.
    macro_rules! timestamp {
        ($t:ty, $micros:expr) => {
            cells(a.as_primitive::<$t>().clone(), |a, row, out| {
                let v = a.value(row);
                if v.unsigned_abs() >= i64::MAX.unsigned_abs() {
                    return Err(format!(
                        "{v} is how a file holds an infinite timestamp, which has no microseconds"
                    ));
                }
                let v = $micros(v).ok_or("a timestamp too far away to count")?;
                write_cell(out, &Value::Timestamp(v));
                Ok(())
            })
        };
    }
    macro_rules! text {
        ($a:expr) => {
            cells($a.clone(), |a, row, out| {
                write_cell(out, &Value::Text(a.value(row)));
                Ok(())
            })
        };
    }
    Ok(match (compare, a.data_type()) {
        (_, Null) => null(),
        (_, Dictionary(_, values)) => {
            let plain = arrow_cast::cast(a, values).map_err(|e| e.to_string())?;
            writer(&plain, compare)?
        }
        (CompareAs::Scaled { places, .. }, t) => match t {
            Int8 => number!(Int8Type, 0, places),
            Int16 => number!(Int16Type, 0, places),
            Int32 => number!(Int32Type, 0, places),
            Int64 => number!(Int64Type, 0, places),
            UInt8 => number!(UInt8Type, 0, places),
            UInt16 => number!(UInt16Type, 0, places),
            UInt32 => number!(UInt32Type, 0, places),
            UInt64 => number!(UInt64Type, 0, places),
            Decimal32(_, s) => number!(Decimal32Type, i32::from(*s), places),
            Decimal64(_, s) => number!(Decimal64Type, i32::from(*s), places),
            Decimal128(_, s) => number!(Decimal128Type, i32::from(*s), places),
            // Wider than an i128, so rounded as text. What is left fits one, or is refused.
            Decimal256(_, s) => {
                let scale = *s;
                cells(
                    a.as_primitive::<Decimal256Type>().clone(),
                    move |a, row, out| {
                        let exact = pointed(&a.value(row).to_string(), scale);
                        let text = decimal_text(&exact, places).ok_or(TOO_WIDE)?;
                        write_cell(out, &Value::Scaled(text.parse().map_err(|_| TOO_WIDE)?));
                        Ok(())
                    },
                )
            }
            // Widened first, which is exact.
            Float32 => float!(Float32Type, places),
            Float64 => float!(Float64Type, places),
            other => return Err(format!("{other} is not a number")),
        },
        (CompareAs::Boolean, Boolean) => cells(a.as_boolean().clone(), |a, row, out| {
            write_cell(out, &Value::Boolean(a.value(row)));
            Ok(())
        }),
        (CompareAs::Date, Date32) => {
            cells(a.as_primitive::<Date32Type>().clone(), |a, row, out| {
                let v = a.value(row);
                if v.unsigned_abs() >= i32::MAX.unsigned_abs() {
                    return Err(format!(
                        "{v} is how a file holds an infinite date, which has no day number"
                    ));
                }
                write_cell(out, &Value::Date(v));
                Ok(())
            })
        }
        (CompareAs::Date, Date64) => {
            cells(a.as_primitive::<Date64Type>().clone(), |a, row, out| {
                let days = a.value(row).div_euclid(86_400_000);
                let days = i32::try_from(days).map_err(|_| "a date too far away to count")?;
                write_cell(out, &Value::Date(days));
                Ok(())
            })
        }
        // The number an instant is stored as is already UTC, whatever zone it is shown in.
        (CompareAs::Timestamp, Timestamp(unit, _)) => match unit {
            TimeUnit::Second => {
                timestamp!(TimestampSecondType, |v: i64| v.checked_mul(1_000_000))
            }
            TimeUnit::Millisecond => {
                timestamp!(TimestampMillisecondType, |v: i64| v.checked_mul(1_000))
            }
            TimeUnit::Microsecond => timestamp!(TimestampMicrosecondType, Some),
            TimeUnit::Nanosecond => {
                timestamp!(TimestampNanosecondType, |v: i64| Some(v.div_euclid(1_000)))
            }
        },
        (CompareAs::Text, Utf8) => text!(a.as_string::<i32>()),
        (CompareAs::Text, LargeUtf8) => text!(a.as_string::<i64>()),
        (CompareAs::Text, Utf8View) => text!(a.as_string_view()),
        (compare, other) => return Err(format!("{other} is not compared as {compare}")),
    })
}

/// An unscaled decimal's digits with its point put in. Arrow's own text of one is cut to the
/// digits its type declares, with no word of it, and neither it nor Parquet holds a value to
/// those.
fn pointed(unscaled: &str, scale: i8) -> String {
    let (sign, digits) = match unscaled.strip_prefix('-') {
        Some(digits) => ("-", digits),
        None => ("", unscaled),
    };
    match usize::try_from(scale) {
        Ok(scale) => {
            let digits = format!("{digits:0>width$}", width = scale + 1);
            let (int, frac) = digits.split_at(digits.len() - scale);
            format!("{sign}{int}.{frac}")
        }
        Err(_) => {
            let zeros = "0".repeat(scale.unsigned_abs().into());
            format!("{sign}{digits}{zeros}")
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use arrow_array::*;
    use arrow_schema::Field;

    // On its own, so that it stays in place in a copy where it starts with `crate`.
    use crate::row_digest::native::row_digest;

    fn batch(columns: Vec<(&str, ArrayRef)>) -> RecordBatch {
        RecordBatch::try_from_iter_with_nullable(columns.into_iter().map(|(n, a)| (n, a, true)))
            .unwrap()
    }

    fn refuses<T: fmt::Debug>(got: Result<T, Error>, why: &str) {
        match got {
            Err(Error::Refused(says)) if says.contains(why) => {}
            other => panic!("not refused for {why}: {other:?}"),
        }
    }

    fn all(b: &RecordBatch) -> Result<Vec<u64>, Error> {
        row_digests(b, &columns(&b.schema(), 6)?)
    }

    #[test]
    fn a_batch_digests_as_the_reference_does_whatever_the_order_of_its_columns() {
        let amount = Decimal128Array::from(vec![Some(150), None])
            .with_precision_and_scale(12, 2)
            .unwrap();
        let b = batch(vec![
            ("ok", Arc::new(BooleanArray::from(vec![true, false]))),
            (
                "Note",
                Arc::new(StringArray::from(vec![Some("é1"), Some("")])),
            ),
            ("amount", Arc::new(amount)),
            ("day", Arc::new(Date32Array::from(vec![20_454, -1]))),
            (
                "at",
                Arc::new(
                    TimestampMicrosecondArray::from(vec![Some(5), None])
                        .with_timezone("Asia/Kuala_Lumpur"),
                ),
            ),
            ("ratio", Arc::new(Float64Array::from(vec![0.5, f64::NAN]))),
        ]);
        let (half, nan) = (
            float_text(0.5, 6).unwrap(),
            float_text(f64::NAN, 6).unwrap(),
        );
        let expected = vec![
            row_digest(&[
                Value::Scaled(150),
                Value::Timestamp(5),
                Value::Date(20_454),
                Value::Text("é1"),
                Value::Boolean(true),
                Value::Float(&half),
            ]),
            row_digest(&[
                Value::Null,
                Value::Null,
                Value::Date(-1),
                Value::Text(""),
                Value::Boolean(false),
                Value::Float(&nan),
            ]),
        ];
        assert_eq!(all(&b).unwrap(), expected);

        let mut sum = Checksum::default();
        add(&mut sum, &b, &columns(&b.schema(), 6).unwrap()).unwrap();
        assert_eq!(sum.row_count, 2);
        assert_eq!(sum.sum, expected.iter().map(|d| u128::from(*d)).sum());
    }

    #[test]
    fn the_same_value_digests_alike_in_every_type_that_holds_it() {
        let same = |arrays: Vec<ArrayRef>, compare| {
            let digests: Vec<_> = arrays
                .into_iter()
                .map(|a| {
                    let column = Column {
                        name: "v".into(),
                        compare,
                    };
                    row_digests(&batch(vec![("v", a)]), &[column]).unwrap()
                })
                .collect();
            assert!(digests.windows(2).all(|w| w[0] == w[1]), "{digests:?}");
        };
        let decimal = |v: i128, s: i8| -> ArrayRef {
            Arc::new(
                Decimal128Array::from(vec![v])
                    .with_precision_and_scale(20, s)
                    .unwrap(),
            )
        };
        let wide = |v: &str, s: i8| -> ArrayRef { Arc::new(decimal256(v, s)) };
        same(
            vec![
                Arc::new(Int8Array::from(vec![7])),
                Arc::new(Int64Array::from(vec![7])),
                Arc::new(UInt64Array::from(vec![7])),
                Arc::new(Float32Array::from(vec![7.0])),
                decimal(700, 2),
                decimal(70_000_000, 7),
                wide("7", 0),
                wide(&format!("7{}", "0".repeat(60)), 60),
            ],
            CompareAs::Scaled {
                places: 6,
                round: true,
            },
        );
        same(
            vec![
                Arc::new(TimestampSecondArray::from(vec![-1])),
                Arc::new(TimestampMillisecondArray::from(vec![-1_000])),
                // One nanosecond into the microsecond is in that microsecond.
                Arc::new(TimestampNanosecondArray::from(vec![-999_999_999])),
            ],
            CompareAs::Timestamp,
        );
        same(
            vec![
                Arc::new(StringArray::from(vec!["paid"])),
                Arc::new(LargeStringArray::from(vec!["paid"])),
                Arc::new(StringViewArray::from(vec!["paid"])),
                Arc::new(
                    vec!["paid"]
                        .into_iter()
                        .collect::<DictionaryArray<Int32Type>>(),
                ),
            ],
            CompareAs::Text,
        );
        same(
            vec![
                Arc::new(Date32Array::from(vec![-1])),
                Arc::new(Date64Array::from(vec![-86_400_000])),
            ],
            CompareAs::Date,
        );
    }

    #[test]
    fn a_column_is_found_whatever_case_the_batch_spells_it_in() {
        let ids = || -> ArrayRef { Arc::new(Int64Array::from(vec![1])) };
        let notes = |v: Option<&str>| -> ArrayRef { Arc::new(StringArray::from(vec![v])) };
        let asked = columns(
            &batch(vec![("id", ids()), ("note", notes(None))]).schema(),
            6,
        )
        .unwrap();
        let of = |b: &RecordBatch| row_digests(b, &asked);
        let paid = of(&batch(vec![("id", ids()), ("note", notes(Some("paid")))]));
        assert_eq!(
            of(&batch(vec![("ID", ids()), ("Note", notes(Some("paid")))])),
            paid
        );
        // NULL only where the batch has no such column, or holds a NULL.
        let null = of(&batch(vec![("id", ids()), ("note", notes(None))]));
        assert_eq!(of(&batch(vec![("id", ids())])), null);
        assert_ne!(paid, null);
        let twice = batch(vec![
            ("id", ids()),
            ("note", notes(None)),
            ("Note", notes(Some("paid"))),
        ]);
        assert_eq!(of(&twice), Err(two_named("note")));
        // Two that share a name, and are not asked for, are nobody's trouble.
        let others = batch(vec![
            ("id", ids()),
            ("note", notes(Some("paid"))),
            ("b", ids()),
            ("B", ids()),
        ]);
        assert_eq!(of(&others), paid);
        // A letter past Z is not another's capital.
        let accents = batch(vec![("é", ids()), ("É", notes(Some("paid")))]);
        assert_eq!(columns(&accents.schema(), 6).unwrap()[0].name, "É");
    }

    #[test]
    fn an_infinite_date_or_timestamp_is_refused_as_a_file_holds_it() {
        let one = |a: ArrayRef| all(&batch(vec![("v", a)]));
        for days in [i32::MAX, -i32::MAX, i32::MIN] {
            refuses(
                one(Arc::new(Date32Array::from(vec![days]))),
                "an infinite date",
            );
        }
        for v in [i64::MAX, -i64::MAX, i64::MIN] {
            let arrays: [ArrayRef; 4] = [
                Arc::new(TimestampSecondArray::from(vec![v])),
                Arc::new(TimestampMillisecondArray::from(vec![v])),
                Arc::new(TimestampMicrosecondArray::from(vec![v])),
                Arc::new(TimestampNanosecondArray::from(vec![v])),
            ];
            for a in arrays {
                refuses(one(a), "an infinite timestamp");
            }
        }
        assert!(one(Arc::new(Date32Array::from(vec![
            i32::MAX - 1,
            1 - i32::MAX
        ])))
        .is_ok());
        assert!(one(Arc::new(TimestampMicrosecondArray::from(vec![
            i64::MAX - 1,
            1 - i64::MAX
        ])))
        .is_ok());
    }

    fn decimal256(v: &str, scale: i8) -> Decimal256Array {
        let v: <Decimal256Type as ArrowPrimitiveType>::Native = v.parse().unwrap();
        Decimal256Array::from(vec![v])
            .with_precision_and_scale(76, scale)
            .unwrap()
    }

    /// One with more digits than an i128 holds, as BigQuery exports a BIGNUMERIC.
    #[test]
    fn a_wide_decimal_is_compared_as_any_other_is() {
        let texts = |v: &str, scale| {
            let b = batch(vec![("v", Arc::new(decimal256(v, scale)) as ArrayRef)]);
            all(&b).map(|d| d[0])
        };
        let nines = "9".repeat(38);
        let is = |n: i128| Ok(row_digest(&[Value::Scaled(n)]));
        // At 18 places at most: 1.5 and a tie, with 38 places each.
        assert_eq!(
            texts(&format!("15{}", "0".repeat(37)), 38),
            is(1_500_000_000_000_000_000)
        );
        assert_eq!(texts(&format!("-5{}", "0".repeat(19)), 38), is(-1));
        assert_eq!(texts(&format!("-4{}", "9".repeat(19)), 38), is(0));
        assert_eq!(texts(&nines, 0), is(nines.parse().unwrap()));
        assert_eq!(texts("12", -2), is(1_200));
        // Every digit counts, more than the type declares too: neither Arrow nor Parquet holds
        // a value to those, and Arrow's own text of one leaves the last of them out.
        for v in [1_234_567, 1_234_599, -1_234_567, 12_345, 5, 0] {
            let raw = <Decimal256Type as ArrowPrimitiveType>::Native::from_i128(v);
            let wide = Decimal256Array::from(vec![raw]).with_precision_and_scale(5, 2);
            let less = Decimal128Array::from(vec![v]).with_precision_and_scale(5, 2);
            for a in [Arc::new(wide.unwrap()) as ArrayRef, Arc::new(less.unwrap())] {
                assert_eq!(all(&batch(vec![("v", a)])).map(|d| d[0]), is(v));
            }
        }
        assert_eq!(
            texts(&format!("1{}", "0".repeat(38)), 0),
            Err(Error::Refused(format!("column `v`, row 0: {TOO_WIDE}")))
        );
    }

    #[test]
    fn a_number_is_rounded_with_a_five_going_away_from_zero_and_refused_past_38_digits() {
        assert_eq!(rescale(150, 2, 4), Ok(15_000));
        assert_eq!(rescale(25, 1, 0), Ok(3));
        assert_eq!(rescale(-25, 1, 0), Ok(-3));
        assert_eq!(rescale(24, 1, 0), Ok(2));
        assert_eq!(rescale(-4, 1, 0), Ok(0));
        assert_eq!(rescale(7, -2, 0), Ok(700));
        assert_eq!(rescale(10i128.pow(37), 0, 0), Ok(10i128.pow(37)));
        assert_eq!(rescale(0, -39, 0), Ok(0));
        assert!(rescale(1, -39, 0).is_err());
        assert!(rescale(10i128.pow(37), 0, 1).is_err());
        assert!(rescale(i128::MAX, 0, 2).is_err());
    }

    #[test]
    fn what_has_no_family_is_named_and_a_column_a_file_lacks_is_null() {
        let schema = Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("raw", DataType::Binary, true),
            Field::new("t", DataType::Time64(TimeUnit::Microsecond), true),
        ]);
        refuses(
            columns(&schema, 6),
            "a column of `raw` (Binary), `t` (Time64(µs))",
        );
        let schema = Schema::new(vec![
            Field::new("ID", DataType::Int64, false),
            Field::new("id", DataType::Int64, false),
        ]);
        refuses(
            columns(&schema, 6),
            "two columns are named `id`, ignoring case",
        );

        let schema = Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("later", DataType::Utf8, true),
        ]);
        let b = batch(vec![("id", Arc::new(Int64Array::from(vec![1])))]);
        assert_eq!(
            row_digests(&b, &columns(&schema, 6).unwrap()).unwrap(),
            vec![row_digest(&[Value::Scaled(1), Value::Null])]
        );
    }

    /// What the spec refuses is one thing, and a question that cannot be asked another.
    #[test]
    fn a_column_is_not_compared_as_what_it_is_not() {
        let b = batch(vec![("id", Arc::new(Int64Array::from(vec![1])))]);
        let asked = |compare| {
            let name = "ID".into();
            row_digests(&b, &[Column { name, compare }])
        };
        let at = |places| {
            asked(CompareAs::Scaled {
                places,
                round: true,
            })
        };
        assert!(at(MAX_PLACES).is_ok());
        for (got, why) in [
            (
                asked(CompareAs::Text),
                "column `ID`: Int64 is not compared as text",
            ),
            (
                at(19),
                "column `ID`: nothing is compared at more than 18 places",
            ),
            (
                at(u32::MAX),
                "column `ID`: nothing is compared at more than 18 places",
            ),
        ] {
            assert_eq!(got, Err(Error::Asked(why.into())));
        }
    }
}
