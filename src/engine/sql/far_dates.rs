//! What SQL compares a timestamp with, taken to the type of the timestamp.
//!
//! DataFusion compares a timestamp with a text, a date or a `TIMESTAMP '…'` in nanoseconds, whatever
//! the column's unit. Those reach from 1677 to 2262, so that `at < '9999-12-31'` is refused. And it
//! drops what a unit does not hold: `at = '… 00:00:00.5'` finds the start of the second in a column of
//! seconds; and a time that nanoseconds do not hold becomes a null beside a column of those, which
//! finds nothing and says nothing.
//!
//! [`FarDates`] goes through a query when DataFusion has settled its types. A time that the query
//! writes becomes a value of the column that it is compared with, so that files and row groups are
//! still left out by their statistics; what is compared with a date is not taken to nanoseconds; and
//! all else is left as it is. It has two turns:
//!
//! - After the analyzer's own rules, where a cast that DataFusion put around a written time is still
//!   told from one that the query has ([`Rounded`]).
//! - In each pass of the optimizer, which moves a comparison to where a column comes from, and so puts
//!   `at < '9999-12-31'` beside one of nanoseconds; and which knows what time it is `now()`.

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::timezone::Tz;
use arrow_array::types::Int64Type;
use arrow_array::{Array, Int64Array};
use arrow_cast::parse::string_to_datetime;
use arrow_schema::{DataType, Field, FieldRef, TimeUnit};
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{internal_err, DFSchema, ScalarValue};
use datafusion::config::ConfigOptions;
use datafusion::error::Result as DfResult;
use datafusion::logical_expr::expr::{Between, Cast, InList, TryCast};
use datafusion::logical_expr::expr_rewriter::NamePreserver;
use datafusion::logical_expr::simplify::SimplifyContext;
use datafusion::logical_expr::utils::merge_schema;
use datafusion::logical_expr::{
    and, binary_expr, cast, lit, not, or, BinaryExpr, ColumnarValue, Distinct, Expr, ExprSchemable,
    LogicalPlan, Operator, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl,
    Signature, Volatility,
};
use datafusion::optimizer::analyzer::Analyzer;
use datafusion::optimizer::optimizer::{ApplyOrder, Optimizer};
use datafusion::optimizer::simplify_expressions::ExprSimplifier;
use datafusion::optimizer::{AnalyzerRule, OptimizerConfig, OptimizerRule};

/// The rules that a session's queries are analyzed by: DataFusion's, with [`Rounded`] before them and
/// [`FarDates`] after.
pub(super) fn analyzer() -> Vec<Arc<dyn AnalyzerRule + Send + Sync>> {
    let mut rules = Analyzer::new().rules;
    rules.insert(0, Arc::new(Rounded));
    rules.push(Arc::new(FarDates));
    rules
}

/// The rules that they are optimized by: DataFusion's, with [`FarDates`] before and after them, and where a
/// subquery has become a join and its condition is not yet taken apart.
pub(super) fn optimizer() -> Vec<Arc<dyn OptimizerRule + Send + Sync>> {
    let mut rules = Optimizer::new().rules;
    let joined =
        |rule: &Arc<dyn OptimizerRule + Send + Sync>| rule.name() == "extract_equijoin_predicate";
    if let Some(at) = rules.iter().position(joined) {
        rules.insert(at, Arc::new(FarDates));
    }
    rules.insert(0, Arc::new(FarDates));
    rules.push(Arc::new(FarDates));
    rules
}

/// Takes a time that the query itself rounds, as in `at = '…'::timestamp(0)`, to its value. DataFusion can
/// put the same cast around a written time beside a column of seconds; that one is not to drop any digits,
/// and this one is.
#[derive(Debug)]
struct Rounded;

impl AnalyzerRule for Rounded {
    fn name(&self) -> &str {
        "rounded_times"
    }

    fn analyze(&self, plan: LogicalPlan, options: &ConfigOptions) -> DfResult<LogicalPlan> {
        let written = Written::of(options, None);
        let rounded = |expr: Expr| match &expr {
            Expr::Cast(cast) if rounds(cast.field.data_type()) => match written.value(&expr) {
                Some(value) => Transformed::yes(lit(value)),
                None => Transformed::no(expr),
            },
            _ => Transformed::no(expr),
        };
        let in_expr = |expr: Expr, _: &DFSchema| match expr {
            Expr::BinaryExpr(_) | Expr::Between(_) | Expr::InList(_) => {
                expr.map_children(|side| Ok(rounded(side)))
            }
            expr => Ok(Transformed::no(expr)),
        };
        let plan = plan.transform_up_with_subqueries(|plan| in_plan(plan, in_expr))?;
        Ok(plan.data)
    }
}

#[derive(Debug)]
struct FarDates;

impl AnalyzerRule for FarDates {
    fn name(&self) -> &str {
        "far_dates"
    }

    fn analyze(&self, plan: LogicalPlan, options: &ConfigOptions) -> DfResult<LogicalPlan> {
        let written = Written::of(options, None);
        let plan = plan.transform_up_with_subqueries(|plan| {
            let sorted = is_sorted(&plan);
            in_plan(plan, |expr, schema| {
                Ok(written.beside(schema, false, sorted).in_expr(expr))
            })
        })?;
        Ok(plan.data)
    }
}

impl OptimizerRule for FarDates {
    fn name(&self) -> &str {
        "far_dates"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::BottomUp)
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        config: &dyn OptimizerConfig,
    ) -> DfResult<Transformed<LogicalPlan>> {
        let written = Written::of(&config.options(), Some(config));
        let sorted = is_sorted(&plan);
        let plan = in_condition(plan, |expr, schema| {
            written.beside(schema, true, sorted).in_condition(expr)
        })?;
        plan.transform_data(|plan| {
            in_plan(plan, |expr, schema| {
                Ok(written.beside(schema, true, sorted).in_expr(expr))
            })
        })
    }
}

/// Whether rows are sorted by the expressions of `plan`.
fn is_sorted(plan: &LogicalPlan) -> bool {
    let has_order = |of: &Expr| {
        let ordered = |of: &Expr| {
            Ok(matches!(of, Expr::AggregateFunction(of) if !of.params.order_by.is_empty()))
        };
        of.exists(ordered).unwrap_or(true)
    };
    match plan {
        LogicalPlan::Sort(_) | LogicalPlan::Window(_) | LogicalPlan::Distinct(Distinct::On(_)) => {
            true
        }
        LogicalPlan::Aggregate(aggregate) => aggregate.aggr_expr.iter().any(has_order),
        _ => false,
    }
}

/// One step of a plan with `new` for each part of its expressions, under the names that they had.
fn in_plan(
    plan: LogicalPlan,
    new: impl Fn(Expr, &DFSchema) -> DfResult<Transformed<Expr>>,
) -> DfResult<Transformed<LogicalPlan>> {
    let mut schema = merge_schema(&plan.inputs());
    if let LogicalPlan::TableScan(scan) = &plan {
        let (table, columns) = (scan.table_name.clone(), scan.source.schema());
        schema.merge(&DFSchema::try_from_qualified_schema(table, &columns)?);
    }
    let names = NamePreserver::new(&plan);
    let in_expr = |expr: Expr| {
        let name = names.save(&expr);
        let done = expr.transform_up(|expr| new(expr, &schema))?;
        Ok(done.update_data(|expr| name.restore(expr)))
    };
    plan.map_expressions(|expr| match expr {
        // Each of its parts is a column of its own.
        Expr::GroupingSet(_) => expr.map_children(in_expr),
        expr => in_expr(expr),
    })
}

/// One step of a plan with `new` for the condition by which it keeps rows or joins them, if it has one.
fn in_condition(
    plan: LogicalPlan,
    new: impl Fn(Expr, &DFSchema) -> Transformed<Expr>,
) -> DfResult<Transformed<LogicalPlan>> {
    let schema = merge_schema(&plan.inputs());
    Ok(match plan {
        LogicalPlan::Filter(mut filter) => new(std::mem::take(&mut filter.predicate), &schema)
            .update_data(|condition| {
                filter.predicate = condition;
                LogicalPlan::Filter(filter)
            }),
        // For a `NOT IN` a null is not the same as false.
        LogicalPlan::Join(mut join) if !join.null_aware => match join.filter.take() {
            Some(condition) => new(condition, &schema).update_data(|condition| {
                join.filter = Some(condition);
                LogicalPlan::Join(join)
            }),
            None => Transformed::no(LogicalPlan::Join(join)),
        },
        plan => Transformed::no(plan),
    })
}

type Zone = Option<Arc<str>>;

/// Reads the times that a query writes.
struct Written(ExprSimplifier);

impl Written {
    /// `config` knows what time it is `now()`.
    fn of(options: &ConfigOptions, config: Option<&dyn OptimizerConfig>) -> Self {
        let now = config.and_then(|config| config.query_execution_start_time());
        let context = SimplifyContext::builder()
            .with_config_options(Arc::new(options.clone()))
            .with_query_execution_start_time(now);
        Self(ExprSimplifier::new(context.build()))
    }

    fn beside<'a>(&'a self, schema: &'a DFSchema, settled: bool, sorted: bool) -> Beside<'a> {
        Beside {
            written: self,
            schema,
            settled,
            sorted,
        }
    }

    /// The time that `of` is when it is cast to a timestamp in `zone`, as [`since_1970`] has it, but to the
    /// nanosecond also where these do not reach.
    fn in_zone(&self, of: &Expr, zone: &Zone) -> Option<Option<i128>> {
        match of {
            Expr::Cast(Cast { expr: inner, field }) if in_nanos(of) => {
                let DataType::Timestamp(_, from) = field.data_type() else {
                    return None;
                };
                let Some(time) = self.in_zone(inner, from)? else {
                    return Some(None);
                };
                let micros = value(
                    &DataType::Timestamp(TimeUnit::Microsecond, from.clone()),
                    time.div_euclid(1_000),
                )?;
                Some(instant(&micros, zone)?.map(|there| there + time.rem_euclid(1_000)))
            }
            of => instant(&self.value(of)?, zone),
        }
    }

    /// The value of `expr`, if it has one without any table. A time that would be of nanoseconds, and
    /// that these do not hold, is of microseconds.
    fn value(&self, expr: &Expr) -> Option<ScalarValue> {
        match expr {
            Expr::Literal(value, _) => Some(value.clone()),
            Expr::Cast(Cast { expr: of, field }) => {
                let ty = field.data_type();
                let time = match ty {
                    DataType::Timestamp(TimeUnit::Nanosecond, zone) => self.in_zone(of, zone)?,
                    DataType::Timestamp(_, zone) if in_nanos(of) => self.in_zone(of, zone)?,
                    _ => return self.value(of)?.cast_to(ty).ok(),
                };
                let (Some(time), DataType::Timestamp(_, zone)) = (time, ty) else {
                    return ScalarValue::try_new_null(ty).ok();
                };
                if rounds(ty) {
                    // As Arrow rounds one timestamp to another: towards 1970.
                    return value(ty, time / i128::from(nanos_in(ty)?));
                }
                let micros = DataType::Timestamp(TimeUnit::Microsecond, zone.clone());
                whole(ty, time).or_else(|| whole(&micros, time))
            }
            Expr::BinaryExpr(_) | Expr::ScalarFunction(_) | Expr::Negative(_) => {
                let known = |expr: Expr| {
                    let value = match &expr {
                        Expr::Cast(_) => self.value(&expr),
                        _ => None,
                    };
                    let known = value.map(|value| Transformed::yes(lit(value)));
                    Ok(known.unwrap_or(Transformed::no(expr)))
                };
                let without_table = !expr.exists(|expr| Ok(!is_of_constants(expr))).ok()?;
                let expr = without_table.then(|| expr.clone().transform_up(known).ok())??;
                match self.0.simplify(expr.data).ok()? {
                    Expr::Literal(value, _) => Some(value),
                    _ => None,
                }
            }
            _ => None,
        }
    }
}

fn is_of_constants(expr: &Expr) -> bool {
    use Expr::{BinaryExpr, Cast, Literal, Negative, ScalarFunction};
    matches!(
        expr,
        Literal(..) | Cast(_) | BinaryExpr(_) | ScalarFunction(_) | Negative(_)
    )
}

/// Whether `expr` is cast to nanoseconds.
fn in_nanos(expr: &Expr) -> bool {
    matches!(expr, Expr::Cast(cast)
        if matches!(cast.field.data_type(), DataType::Timestamp(TimeUnit::Nanosecond, _)))
}

/// The time that `value` is in `zone`, to the nanosecond, as [`since_1970`] has it.
fn instant(value: &ScalarValue, zone: &Zone) -> Option<Option<i128>> {
    if let Some(text) = value.try_as_str() {
        let Some(text) = text else {
            return Some(None);
        };
        let zone: Tz = zone.as_deref().unwrap_or("+00:00").parse().ok()?;
        let time = string_to_datetime(&zone, text).ok()?;
        let seconds = i128::from(time.timestamp()) * 1_000_000_000;
        return Some(Some(seconds + i128::from(time.timestamp_subsec_nanos())));
    }
    let of = |unit| value.cast_to(&DataType::Timestamp(unit, zone.clone())).ok();
    let time = of(TimeUnit::Nanosecond).or_else(|| of(TimeUnit::Microsecond));
    since_1970(&time?)
}

/// `time` as a value of the type `ty`, if that holds all of it.
fn whole(ty: &DataType, time: i128) -> Option<ScalarValue> {
    let size = i128::from(nanos_in(ty)?);
    value(ty, time.div_euclid(size)).filter(|_| time.rem_euclid(size) == 0)
}

/// Nanoseconds since 1970, also more than 64 bits hold; null if `time` is.
fn since_1970(time: &ScalarValue) -> Option<Option<i128>> {
    use ScalarValue::{
        TimestampMicrosecond, TimestampMillisecond, TimestampNanosecond, TimestampSecond,
    };
    let (TimestampSecond(whole, _)
    | TimestampMillisecond(whole, _)
    | TimestampMicrosecond(whole, _)
    | TimestampNanosecond(whole, _)) = time
    else {
        return None;
    };
    let size = nanos_in(&time.data_type())?;
    Some(whole.map(|whole| i128::from(whole) * i128::from(size)))
}

/// How many nanoseconds one of a date or a timestamp of the type `ty` is.
fn nanos_in(ty: &DataType) -> Option<i64> {
    use DataType::{Date32, Date64, Timestamp};
    Some(match ty {
        Date32 => 86_400_000_000_000,
        Timestamp(TimeUnit::Second, _) => 1_000_000_000,
        Date64 | Timestamp(TimeUnit::Millisecond, _) => 1_000_000,
        Timestamp(TimeUnit::Microsecond, _) => 1_000,
        Timestamp(TimeUnit::Nanosecond, _) => 1,
        _ => return None,
    })
}

fn is_date(ty: &DataType) -> bool {
    matches!(ty, DataType::Date32 | DataType::Date64)
}

fn is_timestamp(ty: &DataType) -> bool {
    matches!(ty, DataType::Timestamp(..))
}

/// Whether `ty` is a timestamp that does not hold every digit that a time can have.
fn rounds(ty: &DataType) -> bool {
    is_timestamp(ty) && nanos_in(ty) != Some(1)
}

/// Whether a time of the type `from` is the same instant when it is cast to `to`, but for the digits
/// that `to` does not hold: a day starts at midnight in UTC, and a time in no zone is one in UTC.
fn same_instant(from: &DataType, to: &DataType) -> bool {
    use DataType::Timestamp;
    match (from, to) {
        (Timestamp(_, from), Timestamp(_, to)) => from.is_some() || to.is_none(),
        (from, Timestamp(_, None)) => is_date(from),
        _ => false,
    }
}

/// What a clock in the zone of `ty` shows at `time`, as if that were in UTC: to the microsecond.
fn in_no_zone(time: i128, ty: &DataType) -> Option<i128> {
    let DataType::Timestamp(_, zone) = ty else {
        return None;
    };
    let shown = i64::try_from(time.div_euclid(1_000)).ok()?;
    let there = ScalarValue::TimestampMicrosecond(Some(shown), None)
        .cast_to(&DataType::Timestamp(TimeUnit::Microsecond, zone.clone()));
    Some(time + i128::from(shown) * 1_000 - since_1970(&there.ok()?)??)
}

/// A comparison taken to the type of what is compared.
struct Compared {
    now: Expr,
    /// What it is said of.
    of: Expr,
    /// Whether DataFusion would refuse what it was, or drop digits of it.
    needed: bool,
}

/// Goes through the comparisons of one step of a plan, whose columns are those of `schema`.
struct Beside<'a> {
    written: &'a Written,
    schema: &'a DFSchema,
    /// Whether all casts are of the query, and none is put around a written time by DataFusion.
    settled: bool,
    /// Whether rows are sorted by what is compared here, which DataFusion cannot do by a function in all
    /// cases, but can by a cast of one.
    sorted: bool,
}

impl Beside<'_> {
    fn in_expr(&self, expr: Expr) -> Transformed<Expr> {
        let new = match &expr {
            Expr::BinaryExpr(BinaryExpr { left, op, right }) => {
                self.compared(left, *op, right).map(|new| new.now)
            }
            Expr::Between(between) => self.in_between(between),
            Expr::InList(list) => self.in_list(list),
            _ => None,
        };
        match new {
            Some(new) => Transformed::yes(new),
            None => Transformed::no(expr),
        }
    }

    /// `one op other`, if it is a comparison of timestamps that is not to be left as it is.
    fn compared(&self, one: &Expr, op: Operator, other: &Expr) -> Option<Compared> {
        let turned = turned(op)?;
        if !is_timestamp(&self.ty(one)?) {
            return None;
        }
        let is_value = |expr: &Expr| matches!(expr, Expr::Literal(..));
        if let Some(time) = self.time(other) {
            return self.beside(one, op, time?, is_value(other));
        }
        if let Some(time) = self.time(one) {
            return self.beside(other, turned, time?, is_value(one));
        }
        Some(Compared {
            now: self.both(one, op, other)?,
            of: one.clone(),
            needed: false,
        })
    }

    /// `expr`, which rows are kept by: where it is null, that is as good as false.
    fn in_condition(&self, expr: Expr) -> Transformed<Expr> {
        let Expr::BinaryExpr(BinaryExpr { left, op, right }) = &expr else {
            return Transformed::no(expr);
        };
        if matches!(op, Operator::And | Operator::Or) {
            let side = |side| Ok(self.in_condition(side));
            return expr.map_children(side).expect("no side fails");
        }
        match self.kept_by(left, *op, right) {
            Some(new) => Transformed::yes(new),
            None => Transformed::no(expr),
        }
    }

    /// `one op other`, neither of them written, with a `TRY_CAST` for a cast that DataFusion fails by.
    fn kept_by(&self, one: &Expr, op: Operator, other: &Expr) -> Option<Expr> {
        turned(op)?;
        if is_correlated(one, other) {
            return None;
        }
        let new = |side: &Expr, other: &Expr| {
            let Expr::Cast(Cast { expr: of, field }) = side else {
                return None;
            };
            let (from, to) = (self.ty(of)?, field.data_type());
            let of = match (&from, to) {
                // It guesses how many rows are left by a cast back, which is by some hours off if the zone
                // is lost, and refuses the query when that comes to more than all.
                // The new unit holds every time of the old one, so that none becomes a null.
                (DataType::Timestamp(_, Some(_)), DataType::Timestamp(_, None))
                    if nanos_in(&from)? <= nanos_in(to)? =>
                {
                    of.clone()
                }
                // A far date is a null, and equal to no nanosecond. This leaves it both sides to join by, and
                // to leave out files by.
                (from, DataType::Timestamp(TimeUnit::Nanosecond, None))
                    if is_date(from)
                        && op == Operator::Eq
                        && nanos_in(&self.ty(other)?) == Some(1) =>
                {
                    Box::new(in_days_unit(of.as_ref().clone(), from))
                }
                _ => return None,
            };
            Some(Expr::TryCast(TryCast::new_from_field(of, field.clone())))
        };
        if self.time(one).is_some() || self.time(other).is_some() {
            return None;
        }
        let (new_one, new_other) = (new(one, other), new(other, one));
        if new_one.is_none() && new_other.is_none() {
            return None;
        }
        let or_as_it_is = |new: Option<Expr>, side: &Expr| new.unwrap_or_else(|| side.clone());
        Some(binary_expr(
            or_as_it_is(new_one, one),
            op,
            or_as_it_is(new_other, other),
        ))
    }

    fn ty(&self, expr: &Expr) -> Option<DataType> {
        expr.get_type(self.schema).ok()
    }

    /// The time that `expr` is, if the query writes it, as nanoseconds since 1970: null if it is that.
    fn time(&self, expr: &Expr) -> Option<Option<i128>> {
        match expr {
            Expr::Cast(Cast { expr: of, field }) => match field.data_type() {
                DataType::Timestamp(unit, zone)
                    if !self.settled || *unit == TimeUnit::Nanosecond =>
                {
                    self.written.in_zone(of, zone)
                }
                _ => since_1970(&self.written.value(expr)?),
            },
            expr => since_1970(&self.written.value(expr)?),
        }
    }

    /// What `of`, a time of the type `ty`, is a cast of, if that is a time too: one that cannot fail, or
    /// that fails the whole query.
    fn cast_of<'e>(&self, of: &'e Expr, ty: &DataType) -> Option<(&'e Expr, DataType)> {
        let (inner, fails) = match of {
            Expr::Cast(Cast { expr, .. }) => (expr, false),
            Expr::TryCast(TryCast { expr, .. }) => (expr, true),
            _ => return None,
        };
        let from = self.ty(inner)?;
        // DataFusion takes no comparison of a date to the timestamp that it is of.
        let is_day_of = is_date(ty) && is_timestamp(&from);
        let fails = fails && (!same_instant(&from, ty) || nanos_in(&from)? > nanos_in(ty)?);
        (nanos_in(&from).is_some() && !is_day_of && !fails).then_some((inner, from))
    }

    /// `one op time`, said of what `one` is before it is cast; none if `time` `is_value` beside it already,
    /// or if DataFusion is to sort by it.
    fn beside(&self, one: &Expr, op: Operator, time: i128, is_value: bool) -> Option<Compared> {
        let far = i64::try_from(time).is_err();
        let mut at = (one, self.ty(one)?, time);
        // The outermost cast that changes the time, to stop at. But DataFusion goes on through it, and
        // makes a null of the time if there is a type further in that does not hold it.
        let mut stop = None;
        while let Some((inner, from)) = self.cast_of(at.0, &at.1) {
            let holds = |time: i128| value(&from, time.div_euclid(nanos_in(&from)?.into()));
            let mut time = at.2;
            let mut held = holds(time).is_some();
            let same = same_instant(&from, &at.1);
            if !same {
                if is_date(&from) {
                    break;
                }
                time = in_no_zone(time, &at.1)?;
                held &= holds(time).is_some();
            }
            if held && (!same || nanos_in(&from)? % nanos_in(&at.1)? != 0) {
                stop.get_or_insert_with(|| at.clone());
            }
            at = (inner, from, time);
            if !held && stop.is_some() {
                stop = None;
                break;
            }
        }
        let (of, ty, time) = stop.unwrap_or(at);
        let hidden = far.then(|| hide(of)).flatten();
        let value = value(&ty, time.div_euclid(nanos_in(&ty)?.into()));
        let exact = whole(&ty, time).is_some();
        // A date is compared to the last digit by DataFusion too.
        let needed = far || !exact && !is_date(&ty);
        if hidden.is_none() {
            if exact && is_value && std::ptr::eq(of, one) {
                return None;
            }
            if !needed && self.sorted && !matches!(of, Expr::Column(_)) {
                return None;
            }
        }
        let of = hidden.as_ref().unwrap_or(of);
        Some(Compared {
            now: match value {
                Some(value) => beside_value(of, op, value, exact),
                None => self.beyond(of, op, &ty, time > 0),
            },
            of: of.clone(),
            needed,
        })
    }

    /// `one op` a time after all that its type `ty` holds, or before.
    fn beyond(&self, one: &Expr, op: Operator, ty: &DataType, after: bool) -> Expr {
        use Operator::*;
        let holds = match op {
            Lt | LtEq => after,
            Gt | GtEq => !after,
            op => op == NotEq,
        };
        // If `one` is a cast of what may be such a time, that is still to be refused.
        let of = match self.sorted {
            true => one.clone(),
            false => evaluated(one),
        };
        let (op_none, last) = match after {
            true => (Gt, i64::MAX),
            false => (Lt, i64::MIN + 1),
        };
        match value(ty, last.into()) {
            // No value is past the last one: by this a file is left out by its statistics.
            Some(last) if op != IsDistinctFrom && !holds => and(
                all(of, ty, op, holds),
                binary_expr(one.clone(), op_none, lit(last)),
            ),
            _ => all(of, ty, op, holds),
        }
    }

    /// `one op other`, neither of them written, without a cast that takes a far date to nanoseconds.
    fn both(&self, one: &Expr, op: Operator, other: &Expr) -> Option<Expr> {
        use DataType::Timestamp;
        use TimeUnit::{Microsecond, Millisecond, Nanosecond, Second};
        let of = |expr: &Expr| match expr {
            Expr::Cast(Cast { expr, field }) => {
                let (from, to) = (self.ty(expr)?, field.data_type());
                let wide = matches!(to, Timestamp(Nanosecond, _)) && nanos_in(&from)? > 1;
                (wide && same_instant(&from, to)).then(|| (expr.as_ref().clone(), from))
            }
            _ => None,
        };
        let sides = [of(one), of(other)];
        let by_column = |(of, _): &(Expr, DataType)| matches!(of, Expr::Column(_));
        if self.sorted && !sides.iter().flatten().all(by_column) {
            return None;
        }
        // DataFusion cannot join by a function of a part of a column.
        let joins = matches!(op, Operator::Eq | Operator::IsNotDistinctFrom);
        let settled = self.settled && !(joins && is_correlated(one, other));
        let can_be_of_function = |expr: &Expr| {
            let is_column = |expr: &Expr| matches!(expr, Expr::Column(_));
            let is_column = match expr {
                Expr::Cast(cast) => is_column(&cast.expr),
                expr => is_column(expr),
            };
            !self.sorted && (!joins || is_column)
        };
        match sides {
            [Some((one_of, one_ty)), Some((other_of, other_ty))] => {
                let unit = match nanos_in(&one_ty)?.min(nanos_in(&other_ty)?) {
                    1_000 => Microsecond,
                    1_000_000 => Millisecond,
                    _ => Second,
                };
                let in_unit = |of: Expr, ty: DataType, was: &Expr| {
                    let Timestamp(_, zone) = self.ty(was)? else {
                        return None;
                    };
                    let to = Timestamp(unit, zone);
                    Some(if ty == to { of } else { cast(of, to) })
                };
                let one = in_unit(one_of, one_ty, one)?;
                Some(binary_expr(one, op, in_unit(other_of, other_ty, other)?))
            }
            // Not before it is known what time it is `now()`.
            [Some((day, ty)), None] if settled && is_date(&ty) && can_be_of_function(other) => {
                let (day, other) = beside_days(day, &ty, other);
                Some(binary_expr(day, op, other))
            }
            [None, Some((day, ty))] if settled && is_date(&ty) && can_be_of_function(one) => {
                let (day, one) = beside_days(day, &ty, one);
                Some(binary_expr(one, op, day))
            }
            _ => None,
        }
    }

    fn in_between(&self, between: &Between) -> Option<Expr> {
        let one = between.expr.as_ref();
        let low = self.compared(one, Operator::GtEq, &between.low);
        let high = self.compared(one, Operator::LtEq, &between.high);
        if low.is_none() && high.is_none() {
            return None;
        }
        let or_as_it_is = |new: Option<Compared>, op, end: &Expr| match new {
            Some(new) => new.now,
            None => binary_expr(one.clone(), op, end.clone()),
        };
        let low = or_as_it_is(low, Operator::GtEq, &between.low);
        let high = or_as_it_is(high, Operator::LtEq, &between.high);
        Some(but(and(low, high), between.negated))
    }

    fn in_list(&self, all: &InList) -> Option<Expr> {
        // The values by what they are compared with, and what does not depend on a value.
        let mut lists: Vec<(Expr, Vec<Expr>)> = Vec::new();
        let mut others: Vec<(Expr, Expr)> = Vec::new();
        let mut add = |one: Expr, value: Expr| match lists.iter_mut().find(|(of, _)| *of == one) {
            Some((_, values)) => values.push(value),
            None => lists.push((one, vec![value])),
        };
        let (mut left, mut needed) = (Vec::new(), false);
        for value in &all.list {
            match self.compared(&all.expr, Operator::Eq, value) {
                None => left.push(value.clone()),
                Some(new) => {
                    needed |= new.needed;
                    match new.now {
                        Expr::BinaryExpr(BinaryExpr {
                            left,
                            op: Operator::Eq,
                            right,
                        }) => add(*left, *right),
                        // It is equal to none, which is said once.
                        _ if others.iter().any(|(of, _)| *of == new.of) => {}
                        other => others.push((new.of, other)),
                    }
                }
            }
        }
        let is_null = |value: &Expr| self.time(value) == Some(None);
        if !needed && !left.iter().all(is_null) || left.len() == all.list.len() {
            return None;
        }
        for value in left {
            add(all.expr.as_ref().clone(), value);
        }
        let lists = lists
            .into_iter()
            .map(|(one, mut values)| match values.len() {
                1 => binary_expr(one, Operator::Eq, values.remove(0)),
                _ => Expr::InList(InList::new(Box::new(one), values, false)),
            });
        let others = others.into_iter().map(|(_, other)| other);
        Some(but(any(lists.chain(others).collect())?, all.negated))
    }
}

/// `whole` as a value of the type `ty`, if that holds it.
fn value(ty: &DataType, whole: i128) -> Option<ScalarValue> {
    use DataType::{Date32, Date64, Timestamp};
    use ScalarValue::{
        TimestampMicrosecond, TimestampMillisecond, TimestampNanosecond, TimestampSecond,
    };
    let long = Some(i64::try_from(whole).ok()?);
    Some(match ty {
        Date32 => ScalarValue::Date32(Some(whole.try_into().ok()?)),
        Date64 => ScalarValue::Date64(long),
        Timestamp(TimeUnit::Second, zone) => TimestampSecond(long, zone.clone()),
        Timestamp(TimeUnit::Millisecond, zone) => TimestampMillisecond(long, zone.clone()),
        Timestamp(TimeUnit::Microsecond, zone) => TimestampMicrosecond(long, zone.clone()),
        Timestamp(TimeUnit::Nanosecond, zone) => TimestampNanosecond(long, zone.clone()),
        _ => return None,
    })
}

/// `one op` the time that is `value`, or if not `exact`, one between that and the next.
fn beside_value(one: &Expr, op: Operator, value: ScalarValue, exact: bool) -> Expr {
    use Operator::*;
    let op = match op {
        op if exact => op,
        Lt | LtEq => LtEq,
        Gt | GtEq => Gt,
        // It is not equal to any. This says so by what files are left out by.
        Eq => {
            let is = |op| binary_expr(one.clone(), op, lit(value.clone()));
            return and(is(Gt), is(LtEq));
        }
        op => return all(one.clone(), &value.data_type(), op, op == NotEq),
    };
    binary_expr(one.clone(), op, lit(value))
}

/// The comparison `op` where it `holds` for all that `one` can be, or for nothing: null if `one` is, unless
/// `op` tells a null from a value. For DataFusion it can be a null if `one` can, as `op` is to it.
fn all(one: Expr, ty: &DataType, op: Operator, holds: bool) -> Expr {
    let null = lit(ScalarValue::Boolean(None));
    let (is_null, is_not_null) = (one.clone().is_null(), one.clone().is_not_null());
    let nullable = |op| binary_expr(one, op, cast(lit(ScalarValue::Null), ty.clone()));
    match op {
        Operator::IsDistinctFrom => or(is_null, nullable(op)),
        Operator::IsNotDistinctFrom => and(is_not_null, nullable(op)),
        _ if holds => or(is_not_null, null),
        _ => and(is_null, null),
    }
}

/// Whether a subquery compares its own rows with those of the query around it. DataFusion makes a join of
/// that only as long as its own side is a column or the cast of one, and what is joined is seen again.
fn is_correlated(one: &Expr, other: &Expr) -> bool {
    one.contains_outer() || other.contains_outer()
}

/// The comparison `op` with its sides changed; none if it is not one.
fn turned(op: Operator) -> Option<Operator> {
    use Operator::*;
    match op {
        Eq | NotEq | IsDistinctFrom | IsNotDistinctFrom => Some(op),
        Lt => Some(Gt),
        LtEq => Some(GtEq),
        Gt => Some(Lt),
        GtEq => Some(LtEq),
        _ => None,
    }
}

fn but(holds: Expr, negated: bool) -> Expr {
    match negated {
        true => not(holds),
        false => holds,
    }
}

/// Whether one of `all` holds, no deeper than it has to be: DataFusion goes down it by the stack.
fn any(mut all: Vec<Expr>) -> Option<Expr> {
    if all.len() < 2 {
        return all.pop();
    }
    let rest = all.split_off(all.len() / 2);
    Some(or(any(all)?, any(rest)?))
}

/// A unit that holds every date of the type `ty`.
fn unit_of_days(ty: &DataType) -> TimeUnit {
    match ty {
        DataType::Date64 => TimeUnit::Microsecond,
        _ => TimeUnit::Millisecond,
    }
}

/// `day`, a date of the type `ty`, as a timestamp.
fn in_days_unit(day: Expr, ty: &DataType) -> Expr {
    cast(day, DataType::Timestamp(unit_of_days(ty), None))
}

/// A date of the type `ty` and a time in nanoseconds, in a unit that holds every such date.
fn beside_days(day: Expr, ty: &DataType, nanos: &Expr) -> (Expr, Expr) {
    let beside = BesideDays {
        takes: Signature::any(1, Volatility::Immutable),
        unit: unit_of_days(ty),
    };
    let nanos = ScalarUDF::from(beside).call(vec![nanos.clone()]);
    (in_days_unit(day, ty), nanos)
}

/// Nanoseconds in a coarser unit, on the same side of each date as they were: a time that is between two
/// of the unit's is the first of them, or the second if the first can be a date. A date is a whole
/// number of a thousand of the unit.
#[derive(Debug, PartialEq, Eq, Hash)]
struct BesideDays {
    takes: Signature,
    unit: TimeUnit,
}

impl ScalarUDFImpl for BesideDays {
    fn name(&self) -> &str {
        "beside_days"
    }

    fn signature(&self) -> &Signature {
        &self.takes
    }

    fn return_type(&self, _: &[DataType]) -> DfResult<DataType> {
        Ok(DataType::Timestamp(self.unit, None))
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> DfResult<FieldRef> {
        let ty = DataType::Timestamp(self.unit, None);
        let nullable = args.arg_fields[0].is_nullable();
        Ok(Arc::new(Field::new(self.name(), ty, nullable)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let nanos = &ColumnarValue::values_to_arrays(&args.args)?[0];
        let (Some(1), Some(size)) = (nanos_in(nanos.data_type()), nanos_in(args.return_type()))
        else {
            return internal_err!("{} is not in nanoseconds", nanos.data_type());
        };
        let nanos = arrow_cast::cast(nanos, &DataType::Int64)?;
        let beside = |nanos: i64| {
            let (whole, rest) = (nanos.div_euclid(size), nanos.rem_euclid(size));
            whole + i64::from(rest != 0 && whole % 1_000 == 0)
        };
        let whole: Int64Array = nanos.as_primitive::<Int64Type>().unary(beside);
        Ok(ColumnarValue::Array(arrow_cast::cast(
            &whole,
            args.return_type(),
        )?))
    }
}

/// `of` with the function or the `CASE` that it casts [`evaluated`]. DataFusion can find that to be a cast
/// itself, as `arrow_cast` is, and then makes a null of a far time beside it.
fn hide(of: &Expr) -> Option<Expr> {
    Some(match of {
        Expr::Cast(Cast { expr, field }) => {
            Expr::Cast(Cast::new_from_field(Box::new(hide(expr)?), field.clone()))
        }
        Expr::TryCast(TryCast { expr, field }) => Expr::TryCast(TryCast::new_from_field(
            Box::new(hide(expr)?),
            field.clone(),
        )),
        Expr::ScalarFunction(function) if function.name() != EVALUATED => evaluated(of),
        Expr::Case(_) => evaluated(of),
        _ => return None,
    })
}

const EVALUATED: &str = "evaluated";

/// `expr` as it is. DataFusion does not see that, and so evaluates it also where only a null could matter.
fn evaluated(expr: &Expr) -> Expr {
    let same = Evaluated(Signature::any(1, Volatility::Immutable));
    ScalarUDF::from(same).call(vec![expr.clone()])
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct Evaluated(Signature);

impl ScalarUDFImpl for Evaluated {
    fn name(&self) -> &str {
        EVALUATED
    }

    fn signature(&self) -> &Signature {
        &self.0
    }

    fn return_type(&self, of: &[DataType]) -> DfResult<DataType> {
        Ok(of[0].clone())
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> DfResult<FieldRef> {
        Ok(args.arg_fields[0].clone())
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        Ok(args.args[0].clone())
    }
}
