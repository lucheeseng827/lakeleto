//! `lakeleto diff --distributions`: how each column both sides hold spreads its values on each
//! side, and how far apart the two spreads are — the column's **shift**.
//!
//! - **A number, date or time** is binned over the range the two sides cover together, so the two
//!   sides' bins are the same bins: the bins a Profile histogram has
//!   ([`crate::engine::distribution`]), to show, and [`STEPS`] even steps across the range, to
//!   measure. Its shift is the largest gap between the two sides' cumulative shares at a step:
//!   the share of one side's values at or below it, less the other's. Steps rather than the
//!   shown bins, because a skewed column puts most of its values in a Profile's first bin.
//! - **Text or a boolean** has its values counted on each side. Its shift is half the summed
//!   differences in share over the values either side holds most often (its [`TOP_N`] most
//!   frequent), with every other value counted as one more: the share of values that would have
//!   to change for one side to look like the other.
//!
//! **Both are 0 to 1, and both are lower bounds.** Values between two edges, or among the rest,
//! can differ in ways the bins and the lists do not show, so 0 is "no difference seen", not "the
//! same". Shares are of each side's values: nulls are not values here (the statistics compare
//! them), and neither is a float's NaN or infinity.
//!
//! **A spread that is not known is not compared**, never 0 or 1: a side with no value, more than
//! [`DISTINCT_CAP`] distinct values on a side (an id, free text: its most frequent are not
//! known), two kinds of value, or a date or time stored in two different types.
//!
//! The values are read twice: once for the range the bins cover and the values counted, once to
//! count into the bins. [`over_sql`] reads every row through the SQL engine, a batch at a time;
//! [`over_batches`] reads the rows a sample holds.

use std::collections::HashMap;

use arrow_array::{Array, ArrayRef, RecordBatch};
use arrow_cast::display::{ArrayFormatter, FormatOptions};
use arrow_schema::DataType;
use serde::{Deserialize, Serialize};

use crate::context::RequestContext;
use crate::diff::StatsMethod;
use crate::engine::distribution::{self, Binning, Kind, Span, TOP_N};
use crate::engine::{Engine, NamedSource};
use crate::error::{EngineError, Result};

/// The shift at or past which a column's distribution counts as changed, when none is given.
pub const DEFAULT_THRESHOLD: f64 = 0.1;

/// The most distinct values counted on a side before a column's are not known: as many as a
/// profile counts.
pub const DISTINCT_CAP: usize = 50_000;

/// The even steps across a number's, date's or time's range its shift is measured at.
pub const STEPS: usize = 1_000;

/// The bytes a diff holds for the distinct values it counts, all columns and both sides
/// together: past it, the column whose value went over is not known. Every row is read, so the
/// count of values alone ([`DISTINCT_CAP`]) does not bound the memory: their length does not.
pub const VALUES_BUDGET: usize = 256 * 1024 * 1024;

/// What a held value costs against [`VALUES_BUDGET`] beyond its bytes: its map entry.
const ENTRY_COST: usize = 64;

/// How the two sides' distributions compare, column by column.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DistributionsDiff {
    /// [`StatsMethod::Exact`] over every row, or [`StatsMethod::Sample`] over the first rows.
    pub method: StatsMethod,
    /// The engine that read them.
    pub engine: String,
    /// Rows read on each side.
    pub left_rows_read: u64,
    pub right_rows_read: u64,
    /// The shift at or past which a column counts as changed.
    pub threshold: f64,
    /// Every column both sides hold, in the left side's order.
    pub columns: Vec<ColumnShift>,
}

/// One column's distributions on the two sides.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ColumnShift {
    pub name: String,
    /// 0 to 1, a lower bound, rounded to four places; absent when not compared.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub shift: Option<f64>,
    /// Whether `shift` reaches the threshold.
    pub changed: bool,
    /// The values compared on each side: non-null, and for a float finite.
    pub left_values: u64,
    pub right_values: u64,
    /// A number's, date's or time's bins, shared by the two sides.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bins: Option<SharedBins>,
    /// Text's or a boolean's most frequent values on either side, with each side's count.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub top_values: Option<Vec<ValueShares>>,
    /// Why the two are not compared.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub not_compared: Option<String>,
}

/// Bins both sides are counted into: `edges` bound them, one more than there are bins, printed as
/// the column's values print; each bin covers its lower edge up to but not including its upper
/// one, the last including it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SharedBins {
    pub edges: Vec<String>,
    pub left: Vec<u64>,
    pub right: Vec<u64>,
}

/// A value one side or both hold most often, and how many values it is on each side: exact over
/// the rows read, so a value one side lacks counts 0 there.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ValueShares {
    /// The value, cut as a profile cuts it.
    pub value: String,
    pub left: u64,
    pub right: u64,
    /// Whether it is among the left side's, and the right side's, most frequent.
    pub left_top: bool,
    pub right_top: bool,
}

/// A column both sides hold, with its type on each.
#[derive(Debug, Clone)]
pub(crate) struct Shared {
    pub name: String,
    pub left: DataType,
    pub right: DataType,
}

/// What is done with a column.
#[derive(Debug, Clone)]
enum Plan {
    Bins(DataType),
    Values,
    Skip(String),
}

#[derive(Debug, Default)]
struct SideCounts {
    span: Option<Span>,
    bins: Vec<u64>,
    steps: Vec<u64>,
    values: HashMap<String, u64>,
    /// What `values` costs against the budget.
    bytes: usize,
    capped: Option<Cap>,
    n: u64,
}

/// Why a side's values are not known.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Cap {
    /// More than [`DISTINCT_CAP`] of them.
    Distinct,
    /// Their bytes went past the budget.
    Bytes,
}

#[derive(Debug)]
struct Column {
    name: String,
    plan: Plan,
    sides: [SideCounts; 2],
    /// The bins shown, and the steps measured at.
    binning: Option<(Binning, Binning)>,
}

/// Both sides' columns, counted as their batches pass.
#[derive(Debug)]
pub(crate) struct Collector {
    columns: Vec<Column>,
    rows: [u64; 2],
    /// What the counted values may take, and what they take.
    budget: usize,
    used: usize,
}

impl Collector {
    pub(crate) fn new(shared: &[Shared]) -> Collector {
        Collector {
            columns: shared
                .iter()
                .map(|c| Column {
                    name: c.name.clone(),
                    plan: plan(&c.left, &c.right),
                    sides: Default::default(),
                    binning: None,
                })
                .collect(),
            rows: [0, 0],
            budget: VALUES_BUDGET,
            used: 0,
        }
    }

    #[cfg(test)]
    fn with_budget(mut self, budget: usize) -> Collector {
        self.budget = budget;
        self
    }

    /// The columns either pass reads, in order.
    pub(crate) fn read(&self) -> Vec<&str> {
        self.columns
            .iter()
            .filter(|c| !matches!(c.plan, Plan::Skip(_)))
            .map(|c| c.name.as_str())
            .collect()
    }

    /// Whether a second pass is owed: any column is binned.
    fn binned(&self) -> bool {
        self.columns.iter().any(|c| matches!(c.plan, Plan::Bins(_)))
    }

    /// The first pass over one of `side`'s batches: the range each binned column covers, and
    /// each counted column's values.
    pub(crate) fn first(&mut self, side: usize, batch: &RecordBatch) -> Result<()> {
        self.rows[side] += batch.num_rows() as u64;
        let budget = (self.budget, &mut self.used);
        let (limit, used) = budget;
        for column in &mut self.columns {
            let Some(array) = batch.column_by_name(&column.name) else {
                continue;
            };
            let counts = &mut column.sides[side];
            match &column.plan {
                Plan::Bins(dt) => {
                    distribution::extend_span(dt, array, &mut counts.span)?;
                }
                Plan::Values => count_values(array, counts, limit, used)?,
                Plan::Skip(_) => {}
            }
        }
        Ok(())
    }

    /// Between the passes: each binned column's bins, over both sides' range.
    pub(crate) fn bin(&mut self) -> Result<()> {
        for column in &mut self.columns {
            let Plan::Bins(dt) = &column.plan else {
                continue;
            };
            let [left, right] = &column.sides;
            if let (Some(l), Some(r)) = (left.span, right.span) {
                if let Some(span) = l.merge(r) {
                    let shown = distribution::binning(dt, &span)?;
                    let steps = distribution::even_binning(&span, STEPS);
                    for side in &mut column.sides {
                        side.bins = vec![0; shown.len()];
                        side.steps = vec![0; steps.len()];
                    }
                    column.binning = Some((shown, steps));
                }
            }
        }
        Ok(())
    }

    /// The second pass over one of `side`'s batches: each binned column's values into its bins.
    pub(crate) fn second(&mut self, side: usize, batch: &RecordBatch) -> Result<()> {
        for column in &mut self.columns {
            let (Some((shown, steps)), Some(array)) =
                (&column.binning, batch.column_by_name(&column.name))
            else {
                continue;
            };
            let counts = &mut column.sides[side];
            shown.count(array, &mut counts.bins)?;
            steps.count(array, &mut counts.steps)?;
        }
        Ok(())
    }

    /// Each column's shift, against `threshold`; and the rows read on each side.
    pub(crate) fn finish(self, threshold: f64) -> (Vec<ColumnShift>, [u64; 2]) {
        let columns = self
            .columns
            .into_iter()
            .map(|c| c.finish(threshold))
            .collect();
        (columns, self.rows)
    }
}

impl Column {
    fn finish(self, threshold: f64) -> ColumnShift {
        let Column {
            name,
            plan,
            sides: [left, right],
            binning,
        } = self;
        let mut out = ColumnShift {
            name,
            shift: None,
            changed: false,
            left_values: 0,
            right_values: 0,
            bins: None,
            top_values: None,
            not_compared: None,
        };
        let missing = |l: bool, r: bool| match (l, r) {
            (true, true) => Some("neither side has a value".to_string()),
            (true, false) => Some("the left side has no value".to_string()),
            (false, true) => Some("the right side has no value".to_string()),
            (false, false) => None,
        };
        match plan {
            Plan::Skip(why) => out.not_compared = Some(why),
            Plan::Bins(_) => {
                let Some((shown, _)) = binning else {
                    out.not_compared = missing(left.span.is_none(), right.span.is_none());
                    return out;
                };
                let (nl, nr) = (left.bins.iter().sum(), right.bins.iter().sum());
                out.left_values = nl;
                out.right_values = nr;
                let shift = cumulative_gap(&left.steps, nl, &right.steps, nr);
                out.shift = Some(shift);
                out.changed = shift >= threshold;
                out.bins = Some(SharedBins {
                    edges: shown.printed().to_vec(),
                    left: left.bins,
                    right: right.bins,
                });
            }
            Plan::Values => {
                out.left_values = left.n;
                out.right_values = right.n;
                for (label, side) in [("left", &left), ("right", &right)] {
                    let why = match side.capped {
                        None => continue,
                        Some(Cap::Distinct) => format!(
                            "more than {} distinct values on the {label} side: its most frequent \
                             are not known",
                            thousands(DISTINCT_CAP as u64)
                        ),
                        Some(Cap::Bytes) => format!(
                            "its distinct values on the {label} side outgrew the {} MiB a diff \
                             holds for them: their most frequent are not known",
                            VALUES_BUDGET / (1024 * 1024)
                        ),
                    };
                    out.not_compared = Some(why);
                    return out;
                }
                if let Some(why) = missing(left.n == 0, right.n == 0) {
                    out.not_compared = Some(why);
                    return out;
                }
                let (listed, shift) = value_shift(&left, &right);
                out.shift = Some(shift);
                out.changed = shift >= threshold;
                out.top_values = Some(listed);
            }
        }
        out
    }
}

/// How a column of type `left` on one side and `right` on the other is compared.
fn plan(left: &DataType, right: &DataType) -> Plan {
    let (l, r) = (distribution::kind(left), distribution::kind(right));
    match (l, r) {
        (Kind::Int, Kind::Int) | (Kind::Float, Kind::Float) => Plan::Bins(left.clone()),
        (Kind::Temporal, Kind::Temporal) if left == right => Plan::Bins(left.clone()),
        (Kind::Temporal, Kind::Temporal) => Plan::Skip(format!(
            "a date or time stored as {left} on the left and {right} on the right"
        )),
        (Kind::Categorical, Kind::Categorical) => Plan::Values,
        (Kind::None, Kind::None) => {
            Plan::Skip(format!("{left} values are neither binned nor counted"))
        }
        _ => Plan::Skip(format!(
            "{left} on the left and {right} on the right hold different kinds of value"
        )),
    }
}

/// Count one array's values into `counts`, as a profile prints them; past [`DISTINCT_CAP`]
/// distinct values, or once the values held would take more than `budget` bytes with what every
/// column holds (`used`), the column's are not known, and counting stops and lets them go.
fn count_values(
    array: &ArrayRef,
    counts: &mut SideCounts,
    budget: usize,
    used: &mut usize,
) -> Result<()> {
    let printable = crate::zone::printable(array)?;
    let format = ArrayFormatter::try_new(printable.as_ref(), &FormatOptions::default())
        .map_err(EngineError::arrow)?;
    let nulls = printable.logical_nulls();
    for row in 0..printable.len() {
        if nulls.as_ref().is_some_and(|nulls| nulls.is_null(row)) {
            continue;
        }
        counts.n += 1;
        if counts.capped.is_some() {
            continue;
        }
        let value = format.value(row).try_to_string().unwrap_or_default();
        if let Some(count) = counts.values.get_mut(&value) {
            *count += 1;
            continue;
        }
        let cost = value.len() + ENTRY_COST;
        let cap = if counts.values.len() >= DISTINCT_CAP {
            Some(Cap::Distinct)
        } else if *used + cost > budget {
            Some(Cap::Bytes)
        } else {
            None
        };
        match cap {
            None => {
                *used += cost;
                counts.bytes += cost;
                counts.values.insert(value, 1);
            }
            Some(cap) => {
                counts.capped = Some(cap);
                *used -= counts.bytes;
                counts.bytes = 0;
                counts.values = HashMap::new();
            }
        }
    }
    Ok(())
}

/// `n` with a comma between each three digits: `50,000`.
pub(crate) fn thousands(n: u64) -> String {
    let digits = n.to_string();
    let mut out = String::new();
    for (i, c) in digits.chars().enumerate() {
        if i > 0 && (digits.len() - i).is_multiple_of(3) {
            out.push(',');
        }
        out.push(c);
    }
    out
}

/// The largest gap between two sides' cumulative shares at the edges between their bins.
fn cumulative_gap(left: &[u64], nl: u64, right: &[u64], nr: u64) -> f64 {
    let (mut cl, mut cr, mut gap) = (0u64, 0u64, 0f64);
    for (l, r) in left.iter().zip(right) {
        cl += l;
        cr += r;
        gap = gap.max((cl as f64 / nl as f64 - cr as f64 / nr as f64).abs());
    }
    round(gap)
}

/// Each side's most frequent values, both sides' counts of each, and half the summed differences
/// in share over them and the rest.
fn value_shift(left: &SideCounts, right: &SideCounts) -> (Vec<ValueShares>, f64) {
    let top = |side: &SideCounts| -> Vec<String> {
        let mut all: Vec<(&String, &u64)> = side.values.iter().collect();
        all.sort_unstable_by(|a, b| b.1.cmp(a.1).then_with(|| a.0.cmp(b.0)));
        all.into_iter()
            .take(TOP_N)
            .map(|(v, _)| v.clone())
            .collect()
    };
    let (left_top, right_top) = (top(left), top(right));
    let (nl, nr) = (left.n as f64, right.n as f64);
    let mut listed: Vec<(String, u64, u64)> = Vec::new();
    for value in left_top.iter().chain(&right_top) {
        if listed.iter().all(|(v, _, _)| v != value) {
            let count = |side: &SideCounts| side.values.get(value).copied().unwrap_or(0);
            listed.push((value.clone(), count(left), count(right)));
        }
    }
    // The larger of a value's two shares first, then the value.
    listed.sort_by(|a, b| {
        let share = |l: u64, r: u64| (l as f64 / nl).max(r as f64 / nr);
        share(b.1, b.2)
            .total_cmp(&share(a.1, a.2))
            .then_with(|| a.0.cmp(&b.0))
    });
    let (mut rest_l, mut rest_r) = (left.n, right.n);
    let mut sum = 0f64;
    for (_, l, r) in &listed {
        rest_l -= l;
        rest_r -= r;
        sum += (*l as f64 / nl - *r as f64 / nr).abs();
    }
    sum += (rest_l as f64 / nl - rest_r as f64 / nr).abs();
    let shares = listed
        .into_iter()
        .map(|(value, l, r)| ValueShares {
            left_top: left_top.contains(&value),
            right_top: right_top.contains(&value),
            value: distribution::cut(&value),
            left: l,
            right: r,
        })
        .collect();
    (shares, round(sum / 2.0))
}

/// Four decimal places: the shift as it is printed, and as it is held against the threshold.
fn round(x: f64) -> f64 {
    (x * 10_000.0).round() / 10_000.0
}

/// The columns' shifts over batches already read: both passes over each side's.
pub(crate) fn over_batches(
    shared: &[Shared],
    left: &[RecordBatch],
    right: &[RecordBatch],
    threshold: f64,
) -> Result<(Vec<ColumnShift>, [u64; 2])> {
    let mut collector = Collector::new(shared);
    for (side, batches) in [left, right].into_iter().enumerate() {
        for batch in batches {
            collector.first(side, batch)?;
        }
    }
    collector.bin()?;
    if collector.binned() {
        for (side, batches) in [left, right].into_iter().enumerate() {
            for batch in batches {
                collector.second(side, batch)?;
            }
        }
    }
    Ok(collector.finish(threshold))
}

/// The columns' shifts over every row of the two `sides`, read through `engine`'s SQL a batch at
/// a time: once for the ranges and the counted values, and once more for the bins when a column
/// is binned. Only the compared columns are read.
pub(crate) fn over_sql(
    ctx: &RequestContext,
    engine: &dyn Engine,
    sides: &[NamedSource; 2],
    shared: &[Shared],
    threshold: f64,
) -> Result<(Vec<ColumnShift>, [u64; 2])> {
    let mut collector = Collector::new(shared);
    let read: Vec<String> = collector
        .read()
        .into_iter()
        .map(crate::diff::quote)
        .collect();
    if read.is_empty() {
        return Ok(collector.finish(threshold));
    }
    let pass = |side: &NamedSource, each: &mut dyn FnMut(&RecordBatch) -> Result<()>| {
        let sql = format!(
            "SELECT {} FROM {}",
            read.join(", "),
            crate::diff::quote(&side.name)
        );
        for batch in engine.query_stream(ctx, &sql, std::slice::from_ref(side), None)? {
            ctx.check()?;
            each(&batch?)?;
        }
        Ok::<_, EngineError>(())
    };
    for (i, side) in sides.iter().enumerate() {
        pass(side, &mut |b| collector.first(i, b))?;
    }
    collector.bin()?;
    if collector.binned() {
        for (i, side) in sides.iter().enumerate() {
            pass(side, &mut |b| collector.second(i, b))?;
        }
    }
    Ok(collector.finish(threshold))
}

#[cfg(test)]
mod tests {
    use super::thousands;

    #[test]
    fn thousands_are_grouped() {
        assert_eq!(thousands(0), "0");
        assert_eq!(thousands(999), "999");
        assert_eq!(thousands(1_000), "1,000");
        assert_eq!(thousands(1_234_567), "1,234,567");
    }

    use super::*;
    use arrow_array::{BooleanArray, Date32Array, Float64Array, Int64Array, StringArray};
    use arrow_schema::{Field, Schema};
    use std::sync::Arc;

    fn batch(columns: Vec<(&str, ArrayRef)>) -> RecordBatch {
        let schema = Arc::new(Schema::new(
            columns
                .iter()
                .map(|(n, a)| Field::new(*n, a.data_type().clone(), true))
                .collect::<Vec<_>>(),
        ));
        RecordBatch::try_new(schema, columns.into_iter().map(|(_, a)| a).collect()).unwrap()
    }

    fn shared(b: &RecordBatch) -> Vec<Shared> {
        b.schema()
            .fields()
            .iter()
            .map(|f| Shared {
                name: f.name().clone(),
                left: f.data_type().clone(),
                right: f.data_type().clone(),
            })
            .collect()
    }

    fn shifts(left: &RecordBatch, right: &RecordBatch) -> Vec<ColumnShift> {
        over_batches(
            &shared(left),
            std::slice::from_ref(left),
            std::slice::from_ref(right),
            DEFAULT_THRESHOLD,
        )
        .unwrap()
        .0
    }

    /// The same values on both sides shift nothing, whatever their order; values moved up shift
    /// by the share that moved, and both sides are counted into the same bins.
    #[test]
    fn a_shift_is_the_largest_gap_in_cumulative_share() {
        let n: Vec<i64> = (0..100).collect();
        let reversed: Vec<i64> = n.iter().rev().copied().collect();
        let same = shifts(
            &batch(vec![("n", Arc::new(Int64Array::from(n.clone())))]),
            &batch(vec![("n", Arc::new(Int64Array::from(reversed)))]),
        );
        assert_eq!(same[0].shift, Some(0.0));
        assert!(!same[0].changed);

        // A quarter of the values moved from the bottom to past the top.
        let moved: Vec<i64> = (25..100).chain(100..125).collect();
        let c = &shifts(
            &batch(vec![("n", Arc::new(Int64Array::from(n)))]),
            &batch(vec![("n", Arc::new(Int64Array::from(moved)))]),
        )[0];
        assert_eq!(c.shift, Some(0.25));
        assert!(c.changed);
        let bins = c.bins.as_ref().unwrap();
        assert_eq!(bins.left.len(), bins.right.len());
        assert_eq!(bins.edges.len(), bins.left.len() + 1);
        assert_eq!(
            (bins.edges[0].as_str(), bins.edges.last().unwrap().as_str()),
            ("0", "124")
        );
        assert_eq!(bins.left.iter().sum::<u64>(), 100);
        assert_eq!(bins.right.iter().sum::<u64>(), 100);
        assert_eq!((c.left_values, c.right_values), (100, 100));
    }

    /// Text's shift is half the summed differences in share, over each side's most frequent
    /// values and the rest; a value one side lacks counts 0 there, and is listed as the other
    /// side's.
    #[test]
    fn a_values_shift_is_the_share_that_would_have_to_change() {
        let left: Vec<&str> = [vec!["web"; 50], vec!["store"; 30], vec!["phone"; 20]].concat();
        let right: Vec<&str> = [
            vec!["web"; 40],
            vec!["store"; 30],
            vec!["phone"; 20],
            vec!["app"; 10],
        ]
        .concat();
        let c = &shifts(
            &batch(vec![("ch", Arc::new(StringArray::from(left)))]),
            &batch(vec![("ch", Arc::new(StringArray::from(right)))]),
        )[0];
        // web 50% → 40%, app 0% → 10%: a tenth of the values changed.
        assert_eq!(c.shift, Some(0.1));
        assert!(c.changed, "the threshold is reached, not only passed");
        let listed = c.top_values.as_ref().unwrap();
        assert_eq!(listed[0].value, "web");
        let app = listed.iter().find(|v| v.value == "app").unwrap();
        assert_eq!(
            (app.left, app.right, app.left_top, app.right_top),
            (0, 10, false, true)
        );
    }

    /// Past each side's top values, the rest counts as one value: a long tail that moved shows,
    /// and one that did not, does not.
    #[test]
    fn values_past_the_top_count_as_one() {
        let left: Vec<String> = (0..1000).map(|i| format!("v{}", i % 100)).collect();
        let right: Vec<String> = (0..1000).map(|i| format!("v{}", i % 100)).rev().collect();
        let c = &shifts(
            &batch(vec![("v", Arc::new(StringArray::from(left)))]),
            &batch(vec![("v", Arc::new(StringArray::from(right)))]),
        )[0];
        assert_eq!(c.shift, Some(0.0));
        assert!(c.top_values.as_ref().unwrap().len() <= 2 * TOP_N);
    }

    /// A spread that is not known is not compared, never 0: no value on a side, too many distinct
    /// values, two kinds of value, a date stored in two types.
    #[test]
    fn what_is_not_known_is_not_compared() {
        let empty = shifts(
            &batch(vec![("x", Arc::new(Float64Array::from(vec![1.0, 2.0])))]),
            &batch(vec![(
                "x",
                Arc::new(Float64Array::from(vec![None::<f64>, None])),
            )]),
        );
        assert_eq!(empty[0].shift, None);
        assert_eq!(
            empty[0].not_compared.as_deref(),
            Some("the right side has no value")
        );
        assert!(!empty[0].changed);

        let ids: Vec<String> = (0..DISTINCT_CAP + 1).map(|i| format!("id{i}")).collect();
        let capped = shifts(
            &batch(vec![("id", Arc::new(StringArray::from(ids.clone())))]),
            &batch(vec![("id", Arc::new(StringArray::from(ids)))]),
        );
        assert!(capped[0]
            .not_compared
            .as_ref()
            .unwrap()
            .contains("distinct values"));
        assert_eq!(capped[0].shift, None);

        let kinds = plan(&DataType::Int64, &DataType::Utf8);
        assert!(
            matches!(kinds, Plan::Skip(ref w) if w.contains("different kinds")),
            "{kinds:?}"
        );
        let units = plan(&DataType::Date32, &DataType::Date64);
        assert!(
            matches!(units, Plan::Skip(ref w) if w.contains("Date32")),
            "{units:?}"
        );
        // Two integer widths are one kind, and bin alike.
        assert!(matches!(
            plan(&DataType::Int32, &DataType::Int64),
            Plan::Bins(_)
        ));
    }

    /// Values whose bytes go past the budget are not known, whatever their count, and the
    /// column's held values are let go; the next column still has the budget it freed.
    #[test]
    fn values_past_the_byte_budget_are_not_known() {
        let long: Vec<String> = (0..100).map(|i| format!("{i:0>200}")).collect();
        let short: Vec<&str> = (0..100).map(|i| ["a", "b"][i % 2]).collect();
        let left = batch(vec![
            (
                "long",
                Arc::new(StringArray::from(long.clone())) as ArrayRef,
            ),
            (
                "short",
                Arc::new(StringArray::from(short.clone())) as ArrayRef,
            ),
        ]);
        let right = batch(vec![
            ("long", Arc::new(StringArray::from(long)) as ArrayRef),
            ("short", Arc::new(StringArray::from(short)) as ArrayRef),
        ]);
        let mut collector = Collector::new(&shared(&left)).with_budget(10_000);
        collector.first(0, &left).unwrap();
        collector.first(1, &right).unwrap();
        collector.bin().unwrap();
        let (columns, _) = collector.finish(DEFAULT_THRESHOLD);
        let why = columns[0].not_compared.as_deref().unwrap();
        assert!(why.contains("MiB a diff holds"), "{why}");
        assert_eq!(columns[0].shift, None);
        assert_eq!(columns[1].shift, Some(0.0), "{:?}", columns[1]);
    }

    /// Dates bin on the edges a profile prints them by; booleans are counted.
    #[test]
    fn dates_bin_and_booleans_count() {
        let left = batch(vec![
            (
                "d",
                Arc::new(Date32Array::from(
                    (0..100).map(|i| 19_000 + i).collect::<Vec<_>>(),
                )),
            ),
            (
                "ok",
                Arc::new(BooleanArray::from(
                    (0..100).map(|i| i % 2 == 0).collect::<Vec<_>>(),
                )),
            ),
        ]);
        let right = batch(vec![
            (
                "d",
                Arc::new(Date32Array::from(
                    (0..100).map(|i| 19_050 + i).collect::<Vec<_>>(),
                )),
            ),
            (
                "ok",
                Arc::new(BooleanArray::from(
                    (0..100).map(|i| i % 4 == 0).collect::<Vec<_>>(),
                )),
            ),
        ]);
        let c = shifts(&left, &right);
        let d = &c[0];
        assert_eq!(d.bins.as_ref().unwrap().edges[0], "2022-01-08");
        assert_eq!(d.shift, Some(0.5));
        let ok = &c[1];
        // true 50% → 25%.
        assert_eq!(ok.shift, Some(0.25));
        assert_eq!(ok.top_values.as_ref().unwrap().len(), 2);
    }
}
