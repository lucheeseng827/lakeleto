//! Parquet files that DataFusion reads itself, one of them or those under a prefix in a store, and
//! their old timestamps ([`crate::int96`]), which it reads in microseconds as it is told to
//! (`coerce_int96`) but for the two things here.

use std::collections::HashMap;
use std::sync::Arc;

use arrow_schema::{ArrowError, DataType, Field, Fields, Schema, SchemaRef, TimeUnit};
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::config::ConfigOptions;
use datafusion::datasource::file_format::options::ReadOptions;
use datafusion::datasource::listing::{ListingTable, ListingTableConfig, ListingTableUrl};
use datafusion::datasource::physical_plan::parquet::metadata::DFParquetMetadata;
use datafusion::datasource::physical_plan::parquet::{transform_schema_to_view, Int96Coercer};
use datafusion::error::{DataFusionError, Result as DfResult};
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::{PhysicalExpr, ScalarFunctionExpr};
use datafusion::physical_expr_adapter::{
    DefaultPhysicalExprAdapterFactory, PhysicalExprAdapter, PhysicalExprAdapterFactory,
};
use datafusion::prelude::{ParquetReadOptions, SessionContext};
use futures::{StreamExt, TryStreamExt};
use parquet::arrow::arrow_reader::{ArrowReaderMetadata, ArrowReaderOptions};

use crate::error::{EngineError, Result};
use crate::int96;

/// Register the Parquet file or files at `path` as `table`.
///
/// Files with old timestamps beside files with others have a column of two types to DataFusion,
/// which refuses them. They are read as the grid reads a folder of such files, and all else that
/// differs between them is DataFusion's to join or to refuse.
pub(super) async fn register(
    session: &SessionContext,
    table: &str,
    path: &str,
    options: ParquetReadOptions<'_>,
) -> Result<()> {
    let refused = match session.register_parquet(table, path, options.clone()).await {
        Ok(()) => return Ok(()),
        Err(e) => e,
    };
    // One of them beside another type is two types for good, and it is not looked at again.
    let two_times = matches!(refused.find_root(), DataFusionError::ArrowError(e, _)
        if matches!(&**e, ArrowError::SchemaError(why) if why.matches("Timestamp(").count() > 1));
    let done = match two_times {
        true => register_settled(session, table, path, options).await,
        false => Err(refused),
    };
    done.map_err(|e| EngineError::Query(e.to_string()))
}

/// [`register`] by the columns of all the files, once their old timestamps are settled.
async fn register_settled(
    session: &SessionContext,
    table: &str,
    path: &str,
    options: ParquetReadOptions<'_>,
) -> DfResult<()> {
    let url = ListingTableUrl::parse(path)?;
    let options =
        options.to_listing_options(&session.copied_config(), session.copied_table_options());
    let schema = columns(session, &url, &options.file_extension).await?;
    let config = ListingTableConfig::new(url)
        // The least and the most of a file are told in its own unit, not in the table's.
        .with_listing_options(options.with_collect_stat(false))
        .with_schema(schema)
        .with_expr_adapter_factory(Arc::new(InMicros));
    session.register_table(table, Arc::new(ListingTable::try_new(config)?))?;
    Ok(())
}

/// The columns of all the files at `url` as DataFusion infers them, but for the old timestamps.
async fn columns(
    session: &SessionContext,
    url: &ListingTableUrl,
    ext: &str,
) -> DfResult<SchemaRef> {
    let state = session.state();
    let runtime = state.runtime_env();
    let execution = &state.config_options().execution;
    let store = runtime.object_store(url)?;
    let files = url.list_all_files(&state, store.as_ref(), ext).await?;
    let files: Vec<_> = files.try_collect().await?;
    let footers = files.iter().filter(|file| file.size > 0).map(|file| {
        let store = store.clone();
        async move {
            // Kept from when DataFusion compared them, if there was room.
            let footer = DFParquetMetadata::new(store.as_ref(), file)
                .with_metadata_size_hint(execution.parquet.metadata_size_hint)
                .with_file_metadata_cache(Some(runtime.cache_manager.get_file_metadata_cache()))
                .fetch_metadata()
                .await?;
            let footer = ArrowReaderMetadata::try_new(footer, ArrowReaderOptions::new())?;
            Ok::<_, DataFusionError>((&file.location, int96::columns(&footer)))
        }
    });
    let footers = futures::stream::iter(footers)
        .boxed()
        .buffer_unordered(execution.meta_fetch_concurrency);
    let mut footers: Vec<(_, Fields)> = footers.try_collect().await?;
    footers.sort_unstable_by_key(|(location, _)| *location);

    let mut kinds: HashMap<&str, Vec<DataType>> = HashMap::new();
    for field in footers.iter().flat_map(|(_, fields)| fields.iter()) {
        let kinds = kinds.entry(field.name()).or_default();
        if !kinds.contains(field.data_type()) {
            kinds.push(field.data_type().clone());
        }
    }
    let read: HashMap<&str, HashMap<&DataType, DataType>> = kinds
        .iter()
        .map(|(name, kinds)| (*name, kinds.iter().zip(int96::together(kinds)).collect()))
        .collect();
    let schemas = footers.iter().map(|(_, fields)| {
        let each = fields.iter().map(|field| {
            let ty = read[field.name().as_str()][field.data_type()].clone();
            Field::new(field.name(), ty, field.is_nullable())
        });
        Schema::new(each.collect::<Vec<_>>())
    });
    let schema = Schema::try_merge(schemas)?;
    Ok(Arc::new(match execution.parquet.schema_force_view_types {
        true => transform_schema_to_view(&schema),
        false => schema,
    }))
}

/// Reads a file's nanoseconds as the table's microseconds without the digits below those
/// ([`int96::floored`]). DataFusion's cast rounds a time before 1970 up, and a filter is taken
/// through it to a file's own statistics, by which a row that has such digits is left out.
#[derive(Debug)]
struct InMicros;

impl PhysicalExprAdapterFactory for InMicros {
    fn create(&self, table: SchemaRef, file: SchemaRef) -> DfResult<Arc<dyn PhysicalExprAdapter>> {
        let fields = file.fields().iter().map(|field| {
            let Ok(wanted) = table.field_with_name(field.name()) else {
                return field.clone();
            };
            let ty = int96::in_micros(field.data_type(), wanted.data_type());
            Arc::new(field.as_ref().clone().with_data_type(ty))
        });
        let micros = Schema::new_with_metadata(fields.collect::<Fields>(), file.metadata().clone());
        let micros = Arc::new(micros);
        let rest = DefaultPhysicalExprAdapterFactory.create(table, micros.clone())?;
        if micros == file {
            return Ok(rest);
        }
        Ok(Arc::new(FileInMicros { file, micros, rest }))
    }
}

#[derive(Debug)]
struct FileInMicros {
    file: SchemaRef,
    /// `file` with its nanoseconds in microseconds.
    micros: SchemaRef,
    /// What makes the table's columns of those.
    rest: Arc<dyn PhysicalExprAdapter>,
}

impl PhysicalExprAdapter for FileInMicros {
    fn rewrite(&self, expr: Arc<dyn PhysicalExpr>) -> DfResult<Arc<dyn PhysicalExpr>> {
        let expr = self.rest.rewrite(expr)?;
        let floored = expr.transform_up(|expr| {
            let Some(column) = expr.downcast_ref::<Column>() else {
                return Ok(Transformed::no(expr));
            };
            let micros = &self.micros.fields()[column.index()];
            if micros == &self.file.fields()[column.index()] {
                return Ok(Transformed::no(expr));
            }
            let floor = ScalarUDF::from(Floor {
                ty: micros.data_type().clone(),
                signature: Signature::any(1, Volatility::Immutable),
            });
            Ok(Transformed::yes(Arc::new(ScalarFunctionExpr::new(
                "in_micros",
                Arc::new(floor),
                vec![expr],
                micros.clone(),
                Arc::new(ConfigOptions::default()),
            )) as Arc<dyn PhysicalExpr>))
        });
        Ok(floored?.data)
    }
}

/// [`int96::floored`], as DataFusion runs it.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Floor {
    ty: DataType,
    signature: Signature,
}

impl ScalarUDFImpl for Floor {
    fn name(&self) -> &str {
        "in_micros"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> DfResult<DataType> {
        Ok(self.ty.clone())
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let columns = ColumnarValue::values_to_arrays(&args.args)?;
        Ok(ColumnarValue::Array(int96::floored(&columns[0], &self.ty)))
    }
}

/// Whether `table`, registered from the one file at `path` on this machine, has old timestamps
/// that DataFusion still reads in nanoseconds: it finds them by the names of what they are in, and
/// knows the parts of a list by the names in the Parquet format alone, not by Hive's.
pub(super) async fn misses(
    session: &SessionContext,
    table: &str,
    open: impl FnOnce() -> Result<std::fs::File>,
) -> Result<bool> {
    let provider = session.table_provider(table).await;
    let schema = provider
        .map_err(|e| EngineError::Query(e.to_string()))?
        .schema();
    let nanos = DataType::Timestamp(TimeUnit::Nanosecond, None);
    let inside =
        |field: &Arc<Field>| field.data_type().is_nested() && int96::has(field.data_type(), &nanos);
    if !schema.fields().iter().any(inside) {
        return Ok(false);
    }
    let footer = ArrowReaderMetadata::load(&open()?, ArrowReaderOptions::new())
        .map_err(EngineError::parquet)?;
    let micros = &TimeUnit::Microsecond;
    let its = Int96Coercer::new(footer.parquet_schema(), footer.schema(), micros).coerce();
    let its = its.map_or_else(|| footer.schema().clone(), Arc::new);
    let ours = int96::settled(footer, None)?;
    Ok(its.fields() != ours.schema().fields())
}
