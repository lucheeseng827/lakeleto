//! How a column's values spread over the rows a profile scanned: a histogram for a numeric or
//! temporal column, the most frequent values for a text or boolean one.
//!
//! Both are computed by [`super::profile_columns`], so every engine that profiles by scanning
//! (local, SQL, database, and a remote one, which decodes its peer's) carries them, and footer
//! statistics, which read no values, carry neither.
//!
//! **The wire shape**, which `/v1/profile`, `/v1/stats` and `lakeleto profile -o json` share:
//!
//! - A histogram is a list of [`Bin`]s in order. Each covers `lo` up to but not including `hi`,
//!   except the last, which includes its `hi`. The bins are contiguous; the first `lo` is at or
//!   below the column's minimum and the last `hi` is its maximum. Edges print as the column's
//!   `min` and `max` do: an integer exactly, a float without a spurious `.0`, a date or timestamp
//!   as its value. Numeric bins are of a round width (1, 2 or 5 times a power of ten) from a
//!   multiple of it, so their edges read as round numbers; temporal bins split the scanned span
//!   evenly. The counts add up to the column's non-null values, less any NaN or infinity, which
//!   no bin holds.
//! - Top values are at most [`TOP_N`] [`ValueCount`]s, most frequent first, ties in value order.
//!   A value longer than [`MAX_VALUE_CHARS`] characters is cut there and ends in `…`; its count is
//!   the whole value's. Each count is exact over the scan, but once the profile's distinct-value
//!   cap is hit (`distinct_capped`) a value first seen after it is not counted, so the list is
//!   the most frequent among the values seen before the cap.
//!
//! Nothing here copies a column: each histogram reads the scanned arrays twice, once for their
//! range and once to count, so a profile of a whole table (as `diff` takes) holds no second copy.

use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::*;
use arrow_array::{Array, ArrayRef, Int32Array, Int64Array};
use arrow_cast::display::{ArrayFormatter, FormatOptions};
use arrow_schema::{DataType, TimeUnit};
use serde::{Deserialize, Serialize};

use crate::error::{EngineError, Result};

/// The most bins a histogram has.
pub const MAX_BINS: usize = 20;

/// The most values a top-values list holds.
pub const TOP_N: usize = 10;

/// The longest a listed value is, in characters, before it is cut.
pub const MAX_VALUE_CHARS: usize = 200;

/// One bin of a histogram: the values from `lo` up to but not including `hi` (the last bin
/// includes its `hi`), and how many of the scanned values fell in it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Bin {
    pub lo: String,
    pub hi: String,
    pub count: u64,
}

/// One value of a column and how many scanned rows hold it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ValueCount {
    pub value: String,
    pub count: u64,
}

/// Which distribution a column of this type gets.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Kind {
    /// A histogram over exact integers.
    Int,
    /// A histogram over `f64` (floats and decimals).
    Float,
    /// A histogram over the type's underlying integer (days, milliseconds, …).
    Temporal,
    /// The most frequent values.
    Categorical,
    /// Neither: nested, binary and other columns whose printed values are not categories.
    None,
}

pub(crate) fn kind(dt: &DataType) -> Kind {
    match dt {
        DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64 => Kind::Int,
        DataType::Float16
        | DataType::Float32
        | DataType::Float64
        | DataType::Decimal128(_, _)
        | DataType::Decimal256(_, _) => Kind::Float,
        DataType::Date32
        | DataType::Date64
        | DataType::Timestamp(_, _)
        | DataType::Time32(_)
        | DataType::Time64(_) => Kind::Temporal,
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View | DataType::Boolean => {
            Kind::Categorical
        }
        DataType::Dictionary(_, value) => match kind(value) {
            Kind::Categorical => Kind::Categorical,
            _ => Kind::None,
        },
        _ => Kind::None,
    }
}

/// The [`TOP_N`] most frequent of `counts` (value → rows), or `None` when there are none.
pub(crate) fn top_values(counts: &HashMap<String, u64>) -> Option<Vec<ValueCount>> {
    if counts.is_empty() {
        return None;
    }
    let mut all: Vec<(&String, &u64)> = counts.iter().collect();
    all.sort_unstable_by(|a, b| b.1.cmp(a.1).then_with(|| a.0.cmp(b.0)));
    Some(
        all.into_iter()
            .take(TOP_N)
            .map(|(value, &count)| ValueCount {
                value: cut(value),
                count,
            })
            .collect(),
    )
}

/// `value`, cut to [`MAX_VALUE_CHARS`] characters with a trailing `…` when it is longer.
pub(crate) fn cut(value: &str) -> String {
    match value.char_indices().nth(MAX_VALUE_CHARS) {
        None => value.to_string(),
        Some((at, _)) => format!("{}…", &value[..at]),
    }
}

/// The histogram of `columns` (one column's arrays, batch by batch), of type `dt`, or `None` for
/// a column with no value to bin or of a type that gets none.
pub(crate) fn histogram(dt: &DataType, columns: &[&ArrayRef]) -> Result<Option<Vec<Bin>>> {
    if !matches!(kind(dt), Kind::Int | Kind::Temporal | Kind::Float) {
        return Ok(None);
    }
    // Two passes over the arrays: one for the range the bins span, one to count.
    let mut span = None;
    for column in columns {
        if !extend_span(dt, column, &mut span)? {
            return Ok(None);
        }
    }
    let Some(span) = span else {
        return Ok(None);
    };
    let binning = binning(dt, &span)?;
    let mut counts = vec![0u64; binning.len()];
    for column in columns {
        binning.count(column, &mut counts)?;
    }
    Ok(Some(binning.bins(counts)))
}

/// The range a column's binned values cover and how many there are: what a histogram's bins are
/// chosen from. Two spans merge, so the two sides of a diff can be binned alike.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) enum Span {
    /// An integer or temporal column's values, as `i128`.
    Int { lo: i128, hi: i128, n: usize },
    /// A float or decimal column's finite values.
    Float { lo: f64, hi: f64, n: usize },
}

impl Span {
    /// The span of both, or `None` for two of different kinds.
    pub(crate) fn merge(self, other: Span) -> Option<Span> {
        match (self, other) {
            (Span::Int { lo, hi, n }, Span::Int { lo: l, hi: h, n: m }) => Some(Span::Int {
                lo: lo.min(l),
                hi: hi.max(h),
                n: n + m,
            }),
            (Span::Float { lo, hi, n }, Span::Float { lo: l, hi: h, n: m }) => Some(Span::Float {
                lo: lo.min(l),
                hi: hi.max(h),
                n: n + m,
            }),
            _ => None,
        }
    }
}

/// Widen `span` by one array of a column of type `dt`: its non-null values, or for a float its
/// finite ones. `false` for a type that gets no histogram.
pub(crate) fn extend_span(
    dt: &DataType,
    column: &ArrayRef,
    span: &mut Option<Span>,
) -> Result<bool> {
    match kind(dt) {
        Kind::Int | Kind::Temporal => {
            let (mut lo, mut hi, mut n) = (i128::MAX, i128::MIN, 0usize);
            if !each_int(&[column], |v| {
                lo = lo.min(v);
                hi = hi.max(v);
                n += 1;
            }) {
                return Ok(false);
            }
            if n > 0 {
                let this = Span::Int { lo, hi, n };
                *span = Some(
                    span.map_or(Some(this), |s| s.merge(this))
                        .ok_or_else(mixed)?,
                );
            }
            Ok(true)
        }
        Kind::Float => {
            let (mut lo, mut hi, mut n) = (f64::INFINITY, f64::NEG_INFINITY, 0usize);
            each_float(column, |v| {
                lo = lo.min(v);
                hi = hi.max(v);
                n += 1;
            })?;
            if n > 0 {
                let this = Span::Float { lo, hi, n };
                *span = Some(
                    span.map_or(Some(this), |s| s.merge(this))
                        .ok_or_else(mixed)?,
                );
            }
            Ok(true)
        }
        Kind::Categorical | Kind::None => Ok(false),
    }
}

fn mixed() -> EngineError {
    EngineError::Other("a histogram over integers and floats at once".to_string())
}

/// Call `f` with every finite value of a float or decimal array, cast one array at a time so a
/// decimal column is never held twice whole.
fn each_float(column: &ArrayRef, mut f: impl FnMut(f64)) -> Result<()> {
    let floats = arrow_cast::cast(column, &DataType::Float64).map_err(EngineError::arrow)?;
    floats
        .as_primitive::<Float64Type>()
        .iter()
        .flatten()
        .filter(|v| v.is_finite())
        .for_each(&mut f);
    Ok(())
}

/// A histogram's bins, chosen from a [`Span`]: their edges, and each edge as it prints.
#[derive(Debug, Clone)]
pub(crate) struct Binning {
    edges: Edges,
    printed: Vec<String>,
}

#[derive(Debug, Clone)]
enum Edges {
    Int(Vec<i128>),
    Float(Vec<f64>),
    /// Every value the same float: one bin, from it to it.
    One,
}

/// The bins over `span` for a column of type `dt`: about one per square root of its values, at
/// most [`MAX_BINS`]. Integers bin on round widths, dates and times evenly, floats on round
/// widths when their span allows.
pub(crate) fn binning(dt: &DataType, span: &Span) -> Result<Binning> {
    Ok(match *span {
        Span::Int { lo, hi, n } => {
            if kind(dt) == Kind::Int {
                let edges = round_int_edges(lo, hi, bins_for(n));
                let printed = edges.iter().map(|e| e.to_string()).collect();
                Binning {
                    edges: Edges::Int(edges),
                    printed,
                }
            } else {
                let edges = even_edges(lo, hi, bins_for(n));
                let printed = print_temporal(dt, &edges)?;
                Binning {
                    edges: Edges::Int(edges),
                    printed,
                }
            }
        }
        Span::Float { lo, hi, n } => {
            if lo == hi {
                let edge = super::fmt_num(lo);
                return Ok(Binning {
                    edges: Edges::One,
                    printed: vec![edge.clone(), edge],
                });
            }
            let want = bins_for(n);
            let (edges, printed) = match round_float_edges(lo, hi, want) {
                Some(round) => round,
                None => {
                    // A span too wide for round edges (near `f64::MAX`): even edges from the
                    // minimum to the maximum, computed by halves so no difference overflows.
                    let half = hi / 2.0 - lo / 2.0;
                    let edges: Vec<f64> = (0..=want)
                        .map(|i| {
                            if i == want {
                                return hi;
                            }
                            let step = half * (i as f64 / want as f64);
                            lo + step + step
                        })
                        .collect();
                    let printed = edges.iter().map(|&e| super::fmt_num(e)).collect();
                    (edges, printed)
                }
            };
            Binning {
                edges: Edges::Float(edges),
                printed,
            }
        }
    })
}

/// `steps` even bins over `span`, to measure with rather than to show: fewer when an integer span
/// holds fewer values, and one for a float span of one value. Their edges do not print.
pub(crate) fn even_binning(span: &Span, steps: usize) -> Binning {
    let steps = steps.max(1);
    let edges = match *span {
        Span::Int { lo, hi, .. } => Edges::Int(even_edges(lo, hi, steps)),
        Span::Float { lo, hi, .. } if lo == hi => Edges::One,
        Span::Float { lo, hi, .. } => {
            // By halves, so no difference overflows near `f64::MAX`.
            let half = hi / 2.0 - lo / 2.0;
            Edges::Float(
                (0..=steps)
                    .map(|i| {
                        if i == steps {
                            return hi;
                        }
                        let step = half * (i as f64 / steps as f64);
                        lo + step + step
                    })
                    .collect(),
            )
        }
    };
    Binning {
        edges,
        printed: Vec::new(),
    }
}

impl Binning {
    /// How many bins there are.
    pub(crate) fn len(&self) -> usize {
        match &self.edges {
            Edges::Int(edges) => edges.len() - 1,
            Edges::Float(edges) => edges.len() - 1,
            Edges::One => 1,
        }
    }

    /// Each edge as it prints: one more than there are bins.
    pub(crate) fn printed(&self) -> &[String] {
        &self.printed
    }

    /// Add to `counts`, one per bin, the values of one array of the column these bins are for.
    pub(crate) fn count(&self, column: &ArrayRef, counts: &mut [u64]) -> Result<()> {
        match &self.edges {
            Edges::Int(edges) => {
                each_int(&[column], |v| counts[bin_of(edges, &v)] += 1);
                Ok(())
            }
            Edges::Float(edges) => each_float(column, |v| counts[bin_of(edges, &v)] += 1),
            Edges::One => each_float(column, |_| counts[0] += 1),
        }
    }

    /// The bins, holding `counts`.
    pub(crate) fn bins(&self, counts: Vec<u64>) -> Vec<Bin> {
        labelled(&self.printed, counts)
    }
}

/// How many bins `n` values get: about the square root of `n`, at most [`MAX_BINS`], at least 1.
fn bins_for(n: usize) -> usize {
    ((n as f64).sqrt().ceil() as usize).clamp(1, MAX_BINS)
}

/// The bin `v` falls in among the bins `edges` bound: `[edges[i], edges[i + 1])`, the last
/// closed.
fn bin_of<T: PartialOrd>(edges: &[T], v: &T) -> usize {
    let bins = edges.len() - 1;
    edges
        .partition_point(|e| e <= v)
        .saturating_sub(1)
        .min(bins - 1)
}

/// Bins labelled by `printed` (one string per edge) holding `counts`.
fn labelled(printed: &[String], counts: Vec<u64>) -> Vec<Bin> {
    counts
        .into_iter()
        .enumerate()
        .map(|(i, count)| Bin {
            lo: printed[i].clone(),
            hi: printed[i + 1].clone(),
            count,
        })
        .collect()
}

/// Call `f` with every non-null value of an integer or temporal column, as `i128` (wide enough
/// for the whole `u64` and `i64` ranges at once, so no value rounds and no difference of two
/// overflows). `false` for a column of another type, which gets no histogram.
fn each_int(columns: &[&ArrayRef], mut f: impl FnMut(i128)) -> bool {
    macro_rules! each {
        ($column:expr, $t:ty) => {
            $column
                .as_primitive::<$t>()
                .iter()
                .flatten()
                .for_each(|v| f(i128::from(v)))
        };
    }
    for column in columns {
        match column.data_type() {
            DataType::Int8 => each!(column, Int8Type),
            DataType::Int16 => each!(column, Int16Type),
            DataType::Int32 => each!(column, Int32Type),
            DataType::Int64 => each!(column, Int64Type),
            DataType::UInt8 => each!(column, UInt8Type),
            DataType::UInt16 => each!(column, UInt16Type),
            DataType::UInt32 => each!(column, UInt32Type),
            DataType::UInt64 => each!(column, UInt64Type),
            DataType::Date32 => each!(column, Date32Type),
            DataType::Date64 => each!(column, Date64Type),
            DataType::Time32(TimeUnit::Second) => each!(column, Time32SecondType),
            DataType::Time32(TimeUnit::Millisecond) => each!(column, Time32MillisecondType),
            DataType::Time64(TimeUnit::Microsecond) => each!(column, Time64MicrosecondType),
            DataType::Time64(TimeUnit::Nanosecond) => each!(column, Time64NanosecondType),
            DataType::Timestamp(TimeUnit::Second, _) => each!(column, TimestampSecondType),
            DataType::Timestamp(TimeUnit::Millisecond, _) => {
                each!(column, TimestampMillisecondType)
            }
            DataType::Timestamp(TimeUnit::Microsecond, _) => {
                each!(column, TimestampMicrosecondType)
            }
            DataType::Timestamp(TimeUnit::Nanosecond, _) => {
                each!(column, TimestampNanosecondType)
            }
            _ => return false,
        }
    }
    true
}

/// Edges of integer bins of a round width (1, 2 or 5 times a power of ten), about `want` of
/// them, from a multiple of the width at or below `lo`. The last bin is closed and ends at `hi`,
/// so a maximum that falls on an edge closes the bin before it rather than opening one more.
fn round_int_edges(lo: i128, hi: i128, want: usize) -> Vec<i128> {
    // Each value is its own unit, so `hi - lo + 1` values need bins that many units wide in all.
    let span = hi - lo + 1;
    let want = want as i128;
    let mut width = nice_int((span + want - 1) / want);
    let bins_at = |width: i128| -> (i128, i128) {
        let start = lo.div_euclid(width) * width;
        let mut bins = (hi - start) / width + 1;
        if bins > 1 && (hi - start) % width == 0 {
            bins -= 1;
        }
        (start, bins)
    };
    // Starting at a multiple of the width can take one bin more than the span needs; past the
    // cap, the next round width.
    let (mut start, mut bins) = bins_at(width);
    while bins > MAX_BINS as i128 {
        width = nice_int(width + 1);
        (start, bins) = bins_at(width);
    }
    let mut edges: Vec<i128> = (0..=bins).map(|i| start + i * width).collect();
    let last = edges.len() - 1;
    edges[last] = hi.max(edges[last - 1]);
    edges
}

/// The smallest of 1, 2 or 5 times a power of ten that is at least `at_least` (and at least 1).
fn nice_int(at_least: i128) -> i128 {
    let mut power: i128 = 1;
    loop {
        for step in [1, 2, 5] {
            if let Some(width) = power.checked_mul(step) {
                if width >= at_least {
                    return width;
                }
            }
        }
        match power.checked_mul(10) {
            Some(next) => power = next,
            None => return at_least.max(1),
        }
    }
}

/// About `bins` evenly spaced edges from `lo` to `hi`, both included, as integers; fewer when
/// the span holds fewer integers than that.
fn even_edges(lo: i128, hi: i128, bins: usize) -> Vec<i128> {
    let span = hi - lo;
    let bins = (bins as i128).min(span.max(1));
    let mut edges: Vec<i128> = (0..=bins).map(|i| lo + span * i / bins).collect();
    edges.dedup();
    if edges.len() == 1 {
        // One value only: one bin holding it, from it to it.
        edges.push(hi);
    }
    edges
}

/// Temporal `edges` (the type's underlying integers) printed as the column's values are: by the
/// same formatter `min` and `max` are printed with, through the same zone relabelling.
fn print_temporal(dt: &DataType, edges: &[i128]) -> Result<Vec<String>> {
    // Edges lie between the column's own values, so they fit its type.
    let outside = || EngineError::Other("a histogram edge outside the column's type".into());
    let array: ArrayRef = match dt {
        DataType::Date32 | DataType::Time32(_) => Arc::new(Int32Array::from(
            edges
                .iter()
                .map(|e| i32::try_from(*e).map_err(|_| outside()))
                .collect::<Result<Vec<_>>>()?,
        )),
        _ => Arc::new(Int64Array::from(
            edges
                .iter()
                .map(|e| i64::try_from(*e).map_err(|_| outside()))
                .collect::<Result<Vec<_>>>()?,
        )),
    };
    let typed = arrow_cast::cast(&array, dt).map_err(EngineError::arrow)?;
    let printable = crate::zone::printable(&typed)?;
    let formatter = ArrayFormatter::try_new(printable.as_ref(), &FormatOptions::default())
        .map_err(EngineError::arrow)?;
    Ok((0..printable.len())
        .map(|i| formatter.value(i).try_to_string().unwrap_or_default())
        .collect())
}

/// Edges of round-width float bins spanning `lo..=hi`, about `want` of them, each printed to the
/// width's decimal places (so 0.1 * 3 reads as 0.3); `None` when an edge would not be finite.
/// As for integers, the last edge is the maximum.
fn round_float_edges(lo: f64, hi: f64, want: usize) -> Option<(Vec<f64>, Vec<String>)> {
    let raw = (hi - lo) / want as f64;
    if !raw.is_finite() || raw <= 0.0 {
        return None;
    }
    let power = 10f64.powf(raw.log10().floor());
    // The round widths from the smallest that fits `want` bins up: starting at a multiple of the
    // width can take one bin more than the span needs, and past the cap the next width is used.
    let mut widths = [1.0, 2.0, 5.0, 10.0, 20.0, 50.0]
        .into_iter()
        .map(|m| m * power)
        .filter(|w| *w >= raw);
    let (width, start, bins) = loop {
        let width = widths.next()?;
        let start = (lo / width).floor() * width;
        let steps = (hi - start) / width;
        let mut bins = steps.floor() as usize + 1;
        if bins > 1 && steps.fract() == 0.0 {
            // The maximum is on an edge: it closes the bin before it.
            bins -= 1;
        }
        if bins <= MAX_BINS {
            break (width, start, bins);
        }
    };
    let mut edges: Vec<f64> = (0..=bins).map(|i| start + i as f64 * width).collect();
    if edges.iter().any(|e| !e.is_finite()) {
        return None;
    }
    let places = (-width.log10().floor()).max(0.0) as usize;
    let print = |e: f64| -> String {
        if places == 0 {
            return super::fmt_num(e);
        }
        let text = format!("{e:.places$}");
        // No "-0.0" for an edge that is zero once rounded.
        match text.strip_prefix('-') {
            Some(rest) if rest.chars().all(|c| c == '0' || c == '.') => rest.to_string(),
            _ => text,
        }
    };
    let mut printed: Vec<String> = edges.iter().map(|&e| print(e)).collect();
    // The last bin ends at the maximum, printed as `max` is.
    let last = edges.len() - 1;
    edges[last] = hi;
    printed[last] = super::fmt_num(hi);
    Some((edges, printed))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{Date32Array, Float64Array, TimestampMillisecondArray, UInt64Array};

    fn total(bins: &[Bin]) -> u64 {
        bins.iter().map(|b| b.count).sum()
    }

    fn hist(column: ArrayRef) -> Vec<Bin> {
        let dt = column.data_type().clone();
        histogram(&dt, &[&column]).unwrap().unwrap()
    }

    fn contiguous(bins: &[Bin]) {
        for pair in bins.windows(2) {
            assert_eq!(pair[0].hi, pair[1].lo, "contiguous: {bins:?}");
        }
    }

    #[test]
    fn integers_bin_on_round_widths_and_every_value_lands_once() {
        let values: Vec<i64> = (1..=100).collect();
        let bins = hist(Arc::new(Int64Array::from(values)));
        assert_eq!(total(&bins), 100);
        contiguous(&bins);
        // sqrt(100) = 10 bins wanted over 100 values: width 10, from 0.
        assert_eq!((bins[0].lo.as_str(), bins[0].hi.as_str()), ("0", "10"));
        assert_eq!(bins[0].count, 9, "1..=9");
        // 100 falls on an edge: it closes the last bin rather than opening a bin of its own.
        let last = bins.last().unwrap();
        assert_eq!((last.lo.as_str(), last.hi.as_str()), ("90", "100"));
        assert_eq!(last.count, 11, "90..=100");
    }

    #[test]
    fn nulls_are_in_no_bin_and_the_bins_hold_the_range() {
        let bins = hist(Arc::new(Int64Array::from(vec![
            Some(3),
            None,
            Some(3),
            Some(4),
            Some(5),
        ])));
        assert_eq!(total(&bins), 4, "nulls are in no bin");
        contiguous(&bins);
        assert!(bins[0].lo.parse::<i64>().unwrap() <= 3);
        assert_eq!(bins.last().unwrap().hi, "5");
    }

    #[test]
    fn one_value_is_one_bin_and_no_value_is_none() {
        let bins = hist(Arc::new(Int64Array::from(vec![7, 7, 7])));
        let one = Bin {
            lo: "7".into(),
            hi: "7".into(),
            count: 3,
        };
        assert_eq!(bins, vec![one]);
        let nulls: ArrayRef = Arc::new(Int64Array::from(vec![None::<i64>, None]));
        assert_eq!(histogram(&DataType::Int64, &[&nulls]).unwrap(), None);
        let empty: ArrayRef = Arc::new(Int64Array::from(Vec::<i64>::new()));
        assert_eq!(histogram(&DataType::Int64, &[&empty]).unwrap(), None);
        assert_eq!(histogram(&DataType::Int64, &[]).unwrap(), None);
    }

    #[test]
    fn the_whole_u64_and_i64_ranges_bin_without_overflow() {
        let bins = hist(Arc::new(UInt64Array::from(vec![0, u64::MAX / 2, u64::MAX])));
        assert_eq!(total(&bins), 3);
        contiguous(&bins);
        assert_eq!(bins.last().unwrap().hi, u64::MAX.to_string());
        let bins = hist(Arc::new(Int64Array::from(vec![i64::MIN, 0, i64::MAX])));
        assert_eq!(total(&bins), 3);
        assert!(bins[0].lo.parse::<i128>().unwrap() <= i64::MIN as i128);
        assert_eq!(bins.last().unwrap().hi, i64::MAX.to_string());
    }

    #[test]
    fn floats_skip_nan_and_infinity_and_print_round_edges() {
        let mut values: Vec<f64> = (0..20).map(|i| i as f64 / 10.0).collect();
        values.extend([f64::NAN, f64::INFINITY, f64::NEG_INFINITY]);
        let bins = hist(Arc::new(Float64Array::from(values)));
        assert_eq!(total(&bins), 20, "NaN and infinities are in no bin");
        contiguous(&bins);
        assert_eq!(bins[0].lo, "0.0");
        assert_eq!(
            bins.last().unwrap().hi,
            "1.9",
            "the last bin ends at the maximum"
        );
        for b in &bins[..bins.len() - 1] {
            assert!(b.hi.len() <= 3, "round edges: {bins:?}");
        }
    }

    #[test]
    fn a_float_column_of_one_value_is_one_bin() {
        let bins = hist(Arc::new(Float64Array::from(vec![2.5, 2.5])));
        assert_eq!(bins.len(), 1);
        assert_eq!(
            (bins[0].lo.as_str(), bins[0].hi.as_str(), bins[0].count),
            ("2.5", "2.5", 2)
        );
    }

    #[test]
    fn a_float_span_near_the_limit_still_bins() {
        let bins = hist(Arc::new(Float64Array::from(vec![-f64::MAX, 0.0, f64::MAX])));
        assert_eq!(total(&bins), 3);
        contiguous(&bins);
        assert_eq!(bins.last().unwrap().hi, super::super::fmt_num(f64::MAX));
    }

    #[test]
    fn dates_bin_on_days_and_print_as_dates_before_1970_too() {
        // 1969-12-20 ..= 1970-01-10, as days since the epoch.
        let bins = hist(Arc::new(Date32Array::from((-12..=9).collect::<Vec<i32>>())));
        assert_eq!(total(&bins), 22);
        contiguous(&bins);
        assert_eq!(bins[0].lo, "1969-12-20");
        assert_eq!(bins.last().unwrap().hi, "1970-01-10");
    }

    #[test]
    fn timestamps_print_as_the_column_does() {
        // 2024-01-01T00:00:00Z and a day later, in milliseconds.
        let values = vec![1_704_067_200_000i64, 1_704_153_600_000];
        let bins = hist(Arc::new(TimestampMillisecondArray::from(values)));
        assert_eq!(total(&bins), 2);
        assert_eq!(bins[0].lo, "2024-01-01T00:00:00");
        assert_eq!(bins.last().unwrap().hi, "2024-01-02T00:00:00");
    }

    /// Bins start at a multiple of their width, which for a range that starts off one can take a
    /// bin more than the range needs; the width widens rather than pass the cap.
    #[test]
    fn unaligned_ranges_stay_within_the_bin_cap() {
        // 400 values over 3..=102: 20 bins wanted, width 5 from 0 would make 21.
        let ints: Vec<i64> = (0..400).map(|i| 3 + i % 100).collect();
        let bins = hist(Arc::new(Int64Array::from(ints)));
        assert!(bins.len() <= MAX_BINS, "{} bins", bins.len());
        assert_eq!(total(&bins), 400);
        contiguous(&bins);
        assert_eq!(bins.last().unwrap().hi, "102");
        let floats: Vec<f64> = (0..400).map(|i| 0.3 + (i % 101) as f64).collect();
        let bins = hist(Arc::new(Float64Array::from(floats)));
        assert!(bins.len() <= MAX_BINS, "{} bins", bins.len());
        assert_eq!(total(&bins), 400);
        contiguous(&bins);
        assert_eq!(bins.last().unwrap().hi, "100.3");
    }

    #[test]
    fn top_values_are_most_frequent_first_then_in_value_order_and_cut() {
        let mut counts = HashMap::new();
        for (v, n) in [("b", 2), ("a", 2), ("c", 5), ("d", 1)] {
            counts.insert(v.to_string(), n);
        }
        counts.insert("x".repeat(MAX_VALUE_CHARS + 5), 1);
        let top = top_values(&counts).unwrap();
        let names: Vec<&str> = top.iter().map(|v| v.value.as_str()).collect();
        assert_eq!(&names[..4], ["c", "a", "b", "d"]);
        let cut = top.iter().find(|v| v.value.starts_with('x')).unwrap();
        assert_eq!(cut.value.chars().count(), MAX_VALUE_CHARS + 1);
        assert!(cut.value.ends_with('…'));
        assert_eq!(top_values(&HashMap::new()), None);
    }

    #[test]
    fn top_values_keep_at_most_top_n() {
        let counts: HashMap<String, u64> = (0..50).map(|i| (format!("v{i:02}"), i)).collect();
        let top = top_values(&counts).unwrap();
        assert_eq!(top.len(), TOP_N);
        assert_eq!(top[0].value, "v49");
    }

    #[test]
    fn nested_and_binary_columns_get_no_distribution() {
        assert_eq!(kind(&DataType::Binary), Kind::None);
        let list = DataType::List(Arc::new(arrow_schema::Field::new(
            "item",
            DataType::Int64,
            true,
        )));
        assert_eq!(kind(&list), Kind::None);
        let dict = DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8));
        assert_eq!(kind(&dict), Kind::Categorical);
    }
}
