//! Tables SQL reads a data file at a time: an Iceberg table, wherever it is — on this machine, in
//! an object store, or behind a catalog, a DuckLake's included — a Delta table, on this machine
//! or in an object store, and a directory of Parquet files on this machine.
//!
//! The table is planned once, when it is registered, as the grid plans it: an Iceberg table's data
//! files, each one's positional deletes, the equality deletes and the schema the table has now
//! ([`LocalReaderEngine::plan_iceberg`]); a Delta table's live files and its log's schema, by
//! replaying the log ([`LocalReaderEngine::plan_delta`]); a directory's files, the union of their
//! columns from their footers and the `key=value` directories they sit under
//! ([`LocalReaderEngine::plan_dataset`]). Its rows are not read then. Each query that
//! scans it reads its data files through the reader the grid uses, in partitions of consecutive
//! files, a batch at a time on a blocking thread and at most [`IN_FLIGHT`] batches ahead of the
//! query. So a sort, an aggregate or a join over it holds what DataFusion's operators hold under
//! the session's memory pool, and spills past it, rather than the whole table read into memory
//! before the query began.
//!
//! What a table format plans and how it reads one of its files is its own ([`PlannedTable`]);
//! the scan is this module's, the same for every format.
//!
//! A filter that compares a column with a value ([`Compare`]) skips the data files the table can
//! show hold no row it matches, when the table can show it for that filter
//! ([`PlannedTable::prunes`]); the filter is still applied to the rows of the files that are read.
//!
//! On one partition — as the engine plans a query whose rows must come in the table's own order
//! (an unsorted grid window, a tie, a deep window's `row_number()`) — the files are read one after
//! another in the plan's order, which is the order the grid reads them in.
//!
//! What a query reads is the data its plan holds: the deletes the plan resolved are kept in memory
//! for the length of the query, outside the pool, as they are for the grid's read.
//!
//! [`LocalReaderEngine::plan_iceberg`]: crate::engine::local::LocalReaderEngine::plan_iceberg
//! [`LocalReaderEngine::plan_delta`]: crate::engine::local::LocalReaderEngine::plan_delta
//! [`LocalReaderEngine::plan_dataset`]: crate::engine::local::LocalReaderEngine::plan_dataset

use std::sync::Arc;

use arrow_schema::{DataType, Schema, SchemaRef};
use async_trait::async_trait;
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::Column;
use datafusion::error::{DataFusionError, Result as DfResult};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::{
    BinaryExpr, Cast, Expr, Operator, TableProviderFilterPushDown, TableType,
};
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::physical_plan::stream::RecordBatchReceiverStreamBuilder;
use datafusion::physical_plan::streaming::{PartitionStream, StreamingTableExec};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::SessionContext;
use datafusion::scalar::ScalarValue;

use arrow_array::{Array, ArrayRef, RecordBatch};
use arrow_ord::cmp;

use crate::context::RequestContext;
#[cfg(feature = "iceberg")]
use crate::engine::FilterSpec;
use crate::engine::{FilterOp, NamedSource};
use crate::error::{EngineError, Result};

/// Batches a partition may read ahead of the query reading it, as a streamed table's pass does.
const IN_FLIGHT: usize = 2;

/// A table planned once, whose data files SQL reads one at a time, as each query asks.
pub(crate) trait PlannedTable: Send + Sync + 'static {
    /// The table's schema: what a scan of all its columns reads.
    fn schema(&self) -> &SchemaRef;

    /// How many data files the plan reads.
    fn files(&self) -> usize;

    /// Whether the table can skip data files by `compare`: whether [`Self::may_match`] takes it.
    fn prunes(&self, compare: &Compare) -> bool;

    /// The data files, by their place in the plan and in its order, that may hold a row matching
    /// every one of `compares`, each of which the table [`prunes`](Self::prunes) by. Every file
    /// when there is none.
    fn may_match(&self, compares: &[Compare]) -> Vec<usize>;

    /// Read data file `i`'s live rows of `columns`, `batch_size` to a batch, and hand them to
    /// `each` until it returns `false`. Returns whether it never did. A batch whose rows are all
    /// deleted is handed on empty, so that `each` is asked at every batch read.
    fn read_file(
        &self,
        ctx: &RequestContext,
        i: usize,
        batch_size: usize,
        columns: &ScanColumns,
        each: &mut dyn FnMut(RecordBatch) -> Result<bool>,
    ) -> Result<bool>;
}

/// The columns of a [`PlannedTable`] a scan reads: some of the table's, in the order the scan asks
/// for them, or all of them.
pub(crate) struct ScanColumns {
    /// Each column's index in the table's schema; every column, in order, when `None`. A Delta
    /// table reads its columns by name, from [`schema`](Self::schema).
    pub(crate) indices: Option<Vec<usize>>,
    /// The schema of the batches a read of these columns hands on.
    pub(crate) schema: SchemaRef,
}

impl ScanColumns {
    /// The columns at `indices` in `table`, in that order, or all of them when `None`.
    pub(crate) fn of(table: &SchemaRef, indices: Option<&[usize]>) -> Result<ScanColumns> {
        Ok(match indices {
            None => ScanColumns {
                indices: None,
                schema: table.clone(),
            },
            Some(indices) => ScanColumns {
                schema: Arc::new(table.project(indices).map_err(EngineError::arrow)?),
                indices: Some(indices.to_vec()),
            },
        })
    }
}

/// A filter that compares a column with a value: `column op value`, the column on the left
/// whichever side SQL wrote it on. A boolean column on its own is `column = true`, and its `NOT`
/// is `column = false`.
pub(crate) struct Compare {
    pub(crate) column: String,
    pub(crate) op: FilterOp,
    /// Never null: a comparison with null matches no row, and SQL folds it away.
    pub(crate) value: ScalarValue,
}

impl Compare {
    /// Whether this comparison holds for `cell`, a column's one value, as SQL evaluates it: by the
    /// comparison kernel SQL compares the column's rows with the value by, when the value is of the
    /// column's type. False for a null cell, as a comparison with null holds for no row; `None`
    /// when the kernel cannot compare them.
    pub(crate) fn holds(&self, cell: &ArrayRef) -> Option<bool> {
        let value = self.value.to_scalar().ok()?;
        let held = match self.op {
            FilterOp::Eq => cmp::eq(cell, &value),
            FilterOp::Ne => cmp::neq(cell, &value),
            FilterOp::Lt => cmp::lt(cell, &value),
            FilterOp::Le => cmp::lt_eq(cell, &value),
            FilterOp::Gt => cmp::gt(cell, &value),
            FilterOp::Ge => cmp::gt_eq(cell, &value),
            _ => return None,
        }
        .ok()?;
        (held.len() == 1).then(|| held.is_valid(0) && held.value(0))
    }
}

/// `filter` as a [`Compare`], when it is one: a column of `schema` compared (`=`, `<>`, `<`,
/// `<=`, `>`, `>=`) with a value that is not null, or a boolean column or its `NOT`. The column
/// may be a float column widened to a double ([`compared`]); the value is as SQL typed it, which
/// may not be the column's type.
fn compare(schema: &Schema, filter: &Expr) -> Option<Compare> {
    let boolean = |column: &Column, value: bool| {
        let field = schema.field_with_name(&column.name).ok()?;
        (field.data_type() == &DataType::Boolean).then(|| Compare {
            column: column.name.clone(),
            op: FilterOp::Eq,
            value: ScalarValue::Boolean(Some(value)),
        })
    };
    let (left, op, right) = match filter {
        Expr::Column(column) => return boolean(column, true),
        Expr::Not(not) => {
            return match not.as_ref() {
                Expr::Column(column) => boolean(column, false),
                _ => None,
            }
        }
        Expr::BinaryExpr(BinaryExpr { left, op, right }) => (left, op, right),
        _ => return None,
    };
    let (column, op, value) = match (left.as_ref(), right.as_ref()) {
        (column, Expr::Literal(value, _)) => (compared(schema, column)?, *op, value),
        (Expr::Literal(value, _), column) => (compared(schema, column)?, op.swap()?, value),
        _ => return None,
    };
    let op = match op {
        Operator::Eq => FilterOp::Eq,
        Operator::NotEq => FilterOp::Ne,
        Operator::Lt => FilterOp::Lt,
        Operator::LtEq => FilterOp::Le,
        Operator::Gt => FilterOp::Gt,
        Operator::GtEq => FilterOp::Ge,
        _ => return None,
    };
    if value.is_null() {
        return None;
    }
    Some(Compare {
        column: column.name.clone(),
        op,
        value: value.clone(),
    })
}

/// `compare` as a filter a data file's statistics can rule files out by, as the grid's filtered
/// read checks them ([`crate::iceberg::keep_mask`]), when it is one: a value of the column's own
/// kind — an integer with an integer column, a float with a float column, a string with a string
/// column — so the statistics compare it as SQL does. The value is written as text that reads
/// back as the very value: a float column's value is widened to a double first, as its statistics
/// are. The statistics compare numbers as doubles, and SQL compares integers exactly, so an integer
/// is taken only below 2^53 in magnitude: a double holds it exactly, and every bound it differs
/// from stays on its side once rounded. Anything else — a larger integer, a date, a decimal —
/// prunes nothing.
#[cfg(feature = "iceberg")]
pub(crate) fn stats_filter(schema: &Schema, compare: &Compare) -> Option<FilterSpec> {
    let field = schema.field_with_name(&compare.column).ok()?;
    let value = match (field.data_type(), &compare.value) {
        (DataType::Int32 | DataType::Int64, value) => {
            let v = match value {
                ScalarValue::Int8(Some(v)) => i128::from(*v),
                ScalarValue::Int16(Some(v)) => i128::from(*v),
                ScalarValue::Int32(Some(v)) => i128::from(*v),
                ScalarValue::Int64(Some(v)) => i128::from(*v),
                ScalarValue::UInt8(Some(v)) => i128::from(*v),
                ScalarValue::UInt16(Some(v)) => i128::from(*v),
                ScalarValue::UInt32(Some(v)) => i128::from(*v),
                ScalarValue::UInt64(Some(v)) => i128::from(*v),
                _ => return None,
            };
            if v.unsigned_abs() >= 1 << 53 {
                return None;
            }
            v.to_string()
        }
        (DataType::Float32 | DataType::Float64, ScalarValue::Float32(Some(v))) if !v.is_nan() => {
            f64::from(*v).to_string()
        }
        (DataType::Float32 | DataType::Float64, ScalarValue::Float64(Some(v))) if !v.is_nan() => {
            v.to_string()
        }
        (
            DataType::Utf8,
            ScalarValue::Utf8(Some(v))
            | ScalarValue::LargeUtf8(Some(v))
            | ScalarValue::Utf8View(Some(v)),
        ) => v.clone(),
        _ => return None,
    };
    Some(FilterSpec {
        column: compare.column.clone(),
        op: compare.op,
        value,
    })
}

/// The column of `schema` that `expr` compares as its own values, when it does: the column, or a
/// float column widened to a double, as SQL widens it to compare it with a double. Widening a
/// float changes neither its value nor its order (NaN and -0.0 included), and its statistics are
/// widened alike.
fn compared<'a>(schema: &Schema, expr: &'a Expr) -> Option<&'a Column> {
    match expr {
        Expr::Column(column) => Some(column),
        Expr::Cast(Cast { expr, field }) if field.data_type() == &DataType::Float64 => {
            match expr.as_ref() {
                Expr::Column(column)
                    if schema.field_with_name(&column.name).ok()?.data_type()
                        == &DataType::Float32 =>
                {
                    Some(column)
                }
                _ => None,
            }
        }
        _ => None,
    }
}

/// Register `table`, planned as `planned`, as a table SQL reads a data file at a time. Its files
/// are read as `ctx`'s call: under its deadline and cancellation, through the stores its identity
/// planned the table with.
pub(super) fn register(
    session: &SessionContext,
    table: &NamedSource,
    planned: Arc<dyn PlannedTable>,
    ctx: &RequestContext,
) -> Result<()> {
    let provider = Planned {
        name: table.name.clone(),
        table: planned,
        ctx: ctx.clone(),
    };
    session
        .register_table(table.name.as_str(), Arc::new(provider))
        .map_err(|e| EngineError::Query(e.to_string()))?;
    Ok(())
}

/// A planned table, as DataFusion scans it.
struct Planned {
    name: String,
    table: Arc<dyn PlannedTable>,
    ctx: RequestContext,
}

impl std::fmt::Debug for Planned {
    /// The table's name and how many data files its plan reads.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Planned")
            .field("name", &self.name)
            .field("files", &self.table.files())
            .finish_non_exhaustive()
    }
}

impl Planned {
    /// `filter` as a [`Compare`] the table skips data files by, when it is one.
    fn pruning(&self, filter: &Expr) -> Option<Compare> {
        compare(self.table.schema(), filter).filter(|c| self.table.prunes(c))
    }
}

#[async_trait]
impl TableProvider for Planned {
    /// The table's schema, as its plan settled it.
    fn schema(&self) -> SchemaRef {
        self.table.schema().clone()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    /// A filter the table skips files by ([`PlannedTable::prunes`]) is taken to skip the files it
    /// rules out, and applied again to the rows read; any other is applied above the scan alone.
    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> DfResult<Vec<TableProviderFilterPushDown>> {
        Ok(filters
            .iter()
            .map(|filter| match self.pruning(filter) {
                Some(_) => TableProviderFilterPushDown::Inexact,
                None => TableProviderFilterPushDown::Unsupported,
            })
            .collect())
    }

    /// The table's data files that `filters` do not rule out ([`PlannedTable::may_match`]), in as
    /// many partitions as the session plans for, but no more than there are files: partition `p`
    /// reads its own run of consecutive files, in the plan's order. Each file is read for the
    /// columns the query uses alone ([`PlannedTable::read_file`]). With no file to read, the scan
    /// is no rows of its columns. Every filter is applied above the scan.
    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        let columns = Arc::new(
            ScanColumns::of(self.table.schema(), projection.map(Vec::as_slice))
                .map_err(|e| DataFusionError::External(Box::new(ReadFailed(e))))?,
        );
        let prune: Vec<Compare> = filters.iter().filter_map(|f| self.pruning(f)).collect();
        let files = self.table.may_match(&prune);
        if files.is_empty() {
            return Ok(Arc::new(EmptyExec::new(columns.schema.clone())));
        }
        let n = files.len();
        let partitions = state.config().target_partitions().clamp(1, n);
        let streams = (0..partitions)
            .map(|p| {
                Arc::new(Files {
                    table: self.table.clone(),
                    columns: columns.clone(),
                    ctx: self.ctx.clone(),
                    files: files[p * n / partitions..(p + 1) * n / partitions].to_vec(),
                }) as Arc<dyn PartitionStream>
            })
            .collect();
        Ok(Arc::new(StreamingTableExec::try_new(
            columns.schema.clone(),
            streams,
            None,
            std::iter::empty(),
            false,
            limit,
        )?))
    }
}

/// One partition of a scan: a run of the plan's data files, by their places in it, read one
/// after another for the scan's columns.
struct Files {
    table: Arc<dyn PlannedTable>,
    columns: Arc<ScanColumns>,
    ctx: RequestContext,
    files: Vec<usize>,
}

impl std::fmt::Debug for Files {
    /// How many of the plan's files the partition reads.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Files")
            .field("files", &self.files.len())
            .finish_non_exhaustive()
    }
}

impl PartitionStream for Files {
    /// The scan's columns, which every batch the partition reads has.
    fn schema(&self) -> &SchemaRef {
        &self.columns.schema
    }

    /// The partition's files, read on a blocking thread — decoding is CPU work, and a file in an
    /// object store is read by requests the async runtime must not wait on — at most
    /// [`IN_FLIGHT`] batches ahead. A query that drops its stream closes the channel, and the read
    /// stops at the next batch or the next file, whichever comes first — a file whose every row
    /// is deleted sends nothing, and still asks — so no read outlives its query by more than a
    /// batch.
    fn execute(&self, task: Arc<TaskContext>) -> SendableRecordBatchStream {
        let mut builder = RecordBatchReceiverStreamBuilder::new(self.schema().clone(), IN_FLIGHT);
        let tx = builder.tx();
        let (table, columns, ctx, files) = (
            self.table.clone(),
            self.columns.clone(),
            self.ctx.clone(),
            self.files.clone(),
        );
        let batch_size = task.session_config().batch_size();
        builder.spawn_blocking(move || {
            let mut send = |batch: RecordBatch| {
                // A batch of no rows is not sent: it only asks whether the query still reads.
                if batch.num_rows() == 0 {
                    return Ok(!tx.is_closed());
                }
                Ok(tx.blocking_send(Ok(batch)).is_ok())
            };
            for file in files {
                if tx.is_closed() {
                    break;
                }
                let more = table
                    .read_file(&ctx, file, batch_size, &columns, &mut send)
                    .map_err(|e| DataFusionError::External(Box::new(ReadFailed(e))))?;
                if !more {
                    break;
                }
            }
            Ok(())
        });
        builder.build()
    }
}

/// An error the reader raised reading one of a table's data files, as DataFusion carries it up
/// through the query: marked as this reader's, so the engine can give it back the kind the grid's
/// read of the same file gives it ([`read_error`]).
#[derive(Debug)]
struct ReadFailed(EngineError);

impl std::fmt::Display for ReadFailed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

impl std::error::Error for ReadFailed {}

/// The error the reader raised under `e`, of the kind it raised it as — the call's deadline or
/// cancellation reached mid-file, a data file the call may not read, one that is not there — so it
/// answers with the status the grid's read gives it, not a query's. `None` when `e` is not one.
///
/// Rebuilt from a reference rather than taken: DataFusion hands one partition's error to every
/// partition reading after it, behind an `Arc`.
pub(super) fn read_error(e: &DataFusionError) -> Option<EngineError> {
    let mut next: Option<&(dyn std::error::Error + 'static)> = Some(e);
    while let Some(err) = next {
        if let Some(ReadFailed(read)) = err.downcast_ref::<ReadFailed>() {
            return Some(again(read));
        }
        next = err.source();
    }
    None
}

/// `e` again: the same kind, with the same message.
fn again(e: &EngineError) -> EngineError {
    match e {
        EngineError::Io(io) => EngineError::Io(std::io::Error::new(io.kind(), io.to_string())),
        EngineError::UnsupportedFormat { detail } => EngineError::UnsupportedFormat {
            detail: detail.clone(),
        },
        EngineError::UnsupportedOperation { engine, op, hint } => {
            EngineError::UnsupportedOperation {
                engine: engine.clone(),
                op: op.clone(),
                hint: hint.clone(),
            }
        }
        EngineError::Arrow(m) => EngineError::Arrow(m.clone()),
        EngineError::Parquet(m) => EngineError::Parquet(m.clone()),
        EngineError::Query(m) => EngineError::Query(m.clone()),
        EngineError::Remote(m) => EngineError::Remote(m.clone()),
        EngineError::Forbidden(m) => EngineError::Forbidden(m.clone()),
        EngineError::TooLarge(m) => EngineError::TooLarge(m.clone()),
        EngineError::Conflict(m) => EngineError::Conflict(m.clone()),
        EngineError::Cancelled(reason) => EngineError::Cancelled(*reason),
        EngineError::Other(m) => EngineError::Other(m.clone()),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{mpsc, Mutex};
    use std::time::{Duration, Instant};

    use arrow_schema::Field;

    use super::*;

    /// A table of many data files whose every row is deleted: reading one hands on no batch. The
    /// first read waits for `go`.
    struct AllDeleted {
        schema: SchemaRef,
        read: AtomicUsize,
        go: Mutex<mpsc::Receiver<()>>,
    }

    impl PlannedTable for AllDeleted {
        fn schema(&self) -> &SchemaRef {
            &self.schema
        }
        fn files(&self) -> usize {
            1000
        }
        fn prunes(&self, _: &Compare) -> bool {
            false
        }
        fn may_match(&self, _: &[Compare]) -> Vec<usize> {
            (0..self.files()).collect()
        }
        fn read_file(
            &self,
            _: &RequestContext,
            _: usize,
            _: usize,
            _: &ScanColumns,
            _: &mut dyn FnMut(RecordBatch) -> Result<bool>,
        ) -> Result<bool> {
            if self.read.fetch_add(1, Ordering::SeqCst) == 0 {
                let _ = self.go.lock().unwrap().recv();
            }
            Ok(true)
        }
    }

    /// A query that drops its stream stops the read at the next file, though no batch was sent
    /// for a failed send to say so.
    #[test]
    fn a_dropped_query_stops_a_read_that_sends_nothing() {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let _in = runtime.enter();
        let schema: SchemaRef =
            Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)]));
        let (go, wait) = mpsc::channel();
        let table = Arc::new(AllDeleted {
            schema: schema.clone(),
            read: AtomicUsize::new(0),
            go: Mutex::new(wait),
        });
        let files = Files {
            table: table.clone(),
            columns: Arc::new(ScanColumns::of(&schema, None).unwrap()),
            ctx: RequestContext::detached(),
            files: (0..1000).collect(),
        };
        let stream = files.execute(Arc::new(TaskContext::default()));
        let since = Instant::now();
        while table.read.load(Ordering::SeqCst) == 0 {
            assert!(since.elapsed() < Duration::from_secs(10), "the read starts");
            std::thread::sleep(Duration::from_millis(5));
        }
        drop(stream);
        go.send(()).unwrap();
        std::thread::sleep(Duration::from_millis(300));
        assert_eq!(
            table.read.load(Ordering::SeqCst),
            1,
            "files read after the query went"
        );
    }
}
