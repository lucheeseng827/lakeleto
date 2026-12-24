//! DuckLake catalogs, read only: tables whose metadata (schemas, tables, columns, data files,
//! deleted rows, snapshots) is rows in a SQL database, SQLite or Postgres, and whose data is
//! Parquet files under the lake's data path.
//!
//! ```toml
//! [catalog.lake]
//! type = "ducklake"
//! metadata = "sqlite:///srv/lake/metadata.sqlite"   # or postgres://reader@db.example.com/lake
//! data-path = "s3://bucket/lake/"                     # when the catalog's own is relative
//! ```
//!
//! A table is read at one snapshot, its newest (`diff` describes an older one, `@<snapshot>`). Every
//! row this module reads is filtered to that snapshot (`begin_snapshot <= S` and no
//! `end_snapshot <= S`), so what DuckDB commits meanwhile does not mix into the answer:
//!
//! - **Columns** are matched to the data files by `column_id`, which DuckDB writes into each file as
//!   the column's Parquet field id and which a rename keeps. A column added with a default reads as
//!   that default in files written before it.
//! - **Deleted rows** come from delete files (Iceberg's positional format, mapped to their data file
//!   by `data_file_id`, never by the path written inside them) and from rows the catalog keeps
//!   itself (`ducklake_inlined_delete_<table>`).
//! - **Inlined rows**, which DuckDB keeps in the database rather than writing a file for a small
//!   insert, are read from `ducklake_inlined_data_<table>_<version>` and handed to the reader as
//!   Parquet in memory.
//!
//! Refused rather than read wrongly: a catalog format version other than the one read here, an
//! encrypted lake, a data file that is not Parquet, a file whose columns are mapped by name
//! (`mapping_id`), a nested column, a file holding rows of several snapshots read at an older one
//! (`partial_max`), a path that leaves the data path, and a type with no Arrow equivalent here.

// A build with no database driver checks a DuckLake's settings and refuses each read with how to
// get one ([`imp`]), so the helpers the reads use go unused there.
#![cfg_attr(
    not(any(feature = "sqlite", feature = "postgres")),
    allow(dead_code, unused_imports)
)]

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use arrow_schema::{DataType, TimeUnit};
use bytes::Bytes;

use super::config::CatalogConfig;
use super::PlanTable;
use crate::context::RequestContext;
use crate::error::{EngineError, Result};

/// The DuckLake catalog format version this module reads.
const VERSION: &str = "1.1";

/// The most inlined rows read from one table. DuckDB keeps small inserts in the database until
/// they are flushed; past this many, flushing them (`CALL ducklake_flush_inlined_data(…)`) is
/// the way to read the table.
const MAX_INLINED_ROWS: usize = 1_000_000;

/// A configured DuckLake catalog. Building one checks its settings and opens nothing: its database
/// is opened the first time a table is listed or read, so one that cannot be reached fails its
/// own references and no other catalog's.
pub(crate) struct DuckLake {
    config: CatalogConfig,
    /// The metadata database's URL, as the database module opens it.
    metadata: String,
    /// Where the data files are, when the catalog is configured to say (`data-path`): this
    /// replaces the data path the lake records. Ends in `/`.
    data_path: Option<String>,
    /// The Postgres schema the metadata tables are in (`metadata-schema`), when not the default.
    metadata_schema: Option<String>,
}

/// Prints the catalog's name, never its metadata URL, which can carry a password.
impl std::fmt::Debug for DuckLake {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DuckLake")
            .field("name", &self.config.name())
            .finish()
    }
}

/// Check a DuckLake catalog's settings: what [`CatalogConfig::validate`] asks for `type =
/// "ducklake"`.
pub(crate) fn validate(config: &CatalogConfig) -> std::result::Result<(), String> {
    for key in [
        "uri",
        "warehouse",
        "credential",
        "token",
        "oauth2-server-uri",
        "scope",
    ] {
        if config.get(key).is_some() {
            return Err(format!(
                "`{key}` is a REST catalog's setting: a `ducklake` catalog reads its database, \
                 named by `metadata`"
            ));
        }
    }
    if let Some(key) = config.props().keys().find(|k| k.starts_with("rest.")) {
        return Err(format!(
            "`{key}` is a REST catalog's setting: a `ducklake` catalog reads its database, named \
             by `metadata`"
        ));
    }
    let metadata = config.get("metadata").ok_or(
        "no `metadata`: set the catalog's database, `sqlite:///path/to/metadata.sqlite` or \
         `postgres://user@host/database`",
    )?;
    metadata_url(metadata)?;
    // A Postgres off this machine is reached over verified TLS only: a URL that asks for none is
    // refused here, at load, as it is at a read.
    #[cfg(feature = "postgres")]
    if metadata.to_ascii_lowercase().starts_with("postgres") {
        // `metadata_pg_options` only validates the URL and the TLS it asks for, so either error
        // here is a configuration error.
        crate::engine::database::metadata_pg_options(metadata).map_err(|e| match e {
            // The caller names the catalog; the kind of error is a read's business.
            EngineError::Forbidden(why) | EngineError::Query(why) => why,
            other => other.to_string(),
        })?;
    }
    if let Some(path) = config.get("data-path") {
        data_path(path)?;
    }
    if let Some(schema) = config.get("metadata-schema") {
        if !is_identifier(schema) {
            return Err(format!(
                "`metadata-schema` `{schema}` is not a schema name: letters, digits and `_`, \
                 starting with a letter or `_`"
            ));
        }
        if !metadata.starts_with("postgres") {
            return Err(
                "`metadata-schema` names a Postgres schema, and `metadata` is not Postgres".into(),
            );
        }
    }
    Ok(())
}

/// The database URL `metadata` names, as the database module opens it. A SQLite file is named by
/// its absolute path: a relative one would depend on the directory Lakeleto runs in.
fn metadata_url(metadata: &str) -> std::result::Result<String, String> {
    let lower = metadata.to_ascii_lowercase();
    if lower.starts_with("postgres://") || lower.starts_with("postgresql://") {
        return Ok(metadata.to_string());
    }
    if lower.starts_with("sqlite:") {
        let rest = &metadata["sqlite:".len()..];
        // `sqlite:///abs/path`, `sqlite:/abs/path`: both name `/abs/path`.
        let path = rest.strip_prefix("//").unwrap_or(rest);
        if !Path::new(path).is_absolute() || path.contains('?') {
            return Err(format!(
                "`metadata` `{metadata}` names a SQLite file by a relative path (or with \
                 options): name it by its absolute path, `sqlite:///path/to/metadata.sqlite`"
            ));
        }
        return Ok(format!("sqlite://{path}"));
    }
    Err(format!(
        "`metadata` is `{}`: it is `sqlite:///path/to/file` or `postgres://…`",
        crate::source::redact_uri_password(metadata)
    ))
}

/// A data path as this module joins files to it: an object-store URI or an absolute path, ending
/// in `/`.
fn data_path(path: &str) -> std::result::Result<String, String> {
    if !crate::source::is_object_uri(path) && !Path::new(path).is_absolute() {
        return Err(format!(
            "`data-path` `{path}` is relative: name the lake's data by an absolute path or an \
             object-store URI"
        ));
    }
    Ok(dir(path))
}

/// `path`, ending in `/`.
fn dir(path: &str) -> String {
    if path.ends_with('/') {
        path.to_string()
    } else {
        format!("{path}/")
    }
}

fn is_identifier(s: &str) -> bool {
    let mut chars = s.chars();
    chars
        .next()
        .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

impl DuckLake {
    /// A client for `config`, whose settings [`validate`] has accepted. Opens nothing.
    pub(crate) fn new(config: CatalogConfig) -> Result<DuckLake> {
        let invalid =
            |detail: String| EngineError::Other(format!("catalog `{}`: {detail}", config.name()));
        validate(&config).map_err(invalid)?;
        let metadata = metadata_url(config.get("metadata").unwrap_or_default()).map_err(invalid)?;
        let data_path = match config.get("data-path") {
            Some(path) => Some(data_path(path).map_err(invalid)?),
            None => None,
        };
        let metadata_schema = config.get("metadata-schema").map(str::to_string);
        Ok(DuckLake {
            config,
            metadata,
            data_path,
            metadata_schema,
        })
    }

    pub(crate) fn config(&self) -> &CatalogConfig {
        &self.config
    }

    pub(crate) fn name(&self) -> &str {
        self.config.name()
    }
}

/// A table a DuckLake catalog serves, as the engine plans it: the catalog, and the table's name.
#[derive(Debug)]
pub(crate) struct DuckLakeTable {
    lake: Arc<DuckLake>,
    schema: String,
    table: String,
    /// The snapshot the table was loaded at: what one request plans and describes, so a commit
    /// DuckDB makes meanwhile does not move its location and its plan apart.
    snapshot: i64,
}

impl DuckLakeTable {
    fn reference(&self) -> String {
        format!(
            "catalog://{}/{}/{}",
            self.lake.name(),
            self.schema,
            self.table
        )
    }
}

impl PlanTable for DuckLakeTable {
    fn format(&self) -> &'static str {
        "ducklake"
    }

    fn plan(
        &self,
        ctx: &RequestContext,
        read: &dyn Fn(&Path) -> Result<Bytes>,
    ) -> Result<crate::iceberg::TablePlan> {
        imp::plan(self, ctx, read)
    }

    fn describe(
        &self,
        ctx: &RequestContext,
        at: Option<&crate::snapshot::SnapshotRef>,
    ) -> Result<crate::snapshot::TableMetadata> {
        imp::describe(self, ctx, at)
    }
}

use super::rest::Names;

impl DuckLake {
    /// The lake's schemas at its newest snapshot, as namespaces. A DuckLake schema holds tables
    /// and no schemas, so there is one level.
    pub(crate) fn namespaces(&self, ctx: &RequestContext, levels: &[String]) -> Result<Names> {
        if !levels.is_empty() {
            return Ok(Names::default());
        }
        imp::schemas(self, ctx).map(|names| Names {
            names,
            truncated: false,
        })
    }

    /// The tables in schema `levels[0]` at the lake's newest snapshot.
    pub(crate) fn tables(&self, ctx: &RequestContext, levels: &[String]) -> Result<Names> {
        let [schema] = levels else {
            return Err(one_level(self.name(), levels));
        };
        imp::tables(self, ctx, schema).map(|names| Names {
            names,
            truncated: false,
        })
    }

    /// The table `schema.table` at the lake's newest snapshot, as a handle the engine plans
    /// through, with whose credentials read its files when they are in an object store.
    pub(crate) fn load_table(
        self: &Arc<Self>,
        ctx: &RequestContext,
        namespace: &[String],
        table: &str,
    ) -> Result<Option<super::TableHandle>> {
        let [schema] = namespace else {
            return Err(one_level(self.name(), namespace));
        };
        let Some((location, snapshot)) = imp::table_location(self, ctx, schema, table)? else {
            return Ok(None);
        };
        let planner = DuckLakeTable {
            lake: self.clone(),
            schema: schema.clone(),
            table: table.to_string(),
            snapshot,
        };
        let mut handle =
            super::TableHandle::new(PathBuf::from(&location), crate::source::Format::Iceberg)
                .with_planner(Arc::new(planner));
        if crate::source::is_object_uri(&location) {
            handle =
                handle.with_storage(super::vended::configured_storage(&self.config, &location)?);
        }
        Ok(Some(handle))
    }

    /// Does schema `levels[0]` exist at the lake's newest snapshot?
    pub(crate) fn namespace_exists(&self, ctx: &RequestContext, levels: &[String]) -> Result<bool> {
        let [schema] = levels else {
            return Ok(false);
        };
        Ok(imp::schemas(self, ctx)?.iter().any(|s| s == schema))
    }
}

fn one_level(name: &str, levels: &[String]) -> EngineError {
    EngineError::UnsupportedFormat {
        detail: format!(
            "catalog `{name}` is a DuckLake, whose tables are in schemas one level deep: \
             catalog://{name}/<schema>/<table>, and `{}` is not one",
            levels.join(".")
        ),
    }
}

/// The Arrow type a DuckLake column type reads as, or `None` for one this module does not read.
fn arrow_type(t: &str) -> Option<DataType> {
    let t = t.trim().to_ascii_lowercase();
    Some(match t.as_str() {
        "boolean" => DataType::Boolean,
        "int8" => DataType::Int8,
        "int16" => DataType::Int16,
        "int32" => DataType::Int32,
        "int64" => DataType::Int64,
        "uint8" => DataType::UInt8,
        "uint16" => DataType::UInt16,
        "uint32" => DataType::UInt32,
        "uint64" => DataType::UInt64,
        "float32" => DataType::Float32,
        "float64" => DataType::Float64,
        "varchar" | "json" => DataType::Utf8,
        "blob" => DataType::Binary,
        "date" => DataType::Date32,
        "time" => DataType::Time64(TimeUnit::Microsecond),
        "timestamp" | "timestamp_us" => DataType::Timestamp(TimeUnit::Microsecond, None),
        "timestamp_ms" => DataType::Timestamp(TimeUnit::Millisecond, None),
        "timestamp_ns" => DataType::Timestamp(TimeUnit::Nanosecond, None),
        "timestamp_s" => DataType::Timestamp(TimeUnit::Second, None),
        "timestamptz" => DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
        "uuid" => DataType::FixedSizeBinary(16),
        other => {
            let inner = other.strip_prefix("decimal(")?.strip_suffix(')')?;
            let (p, s) = inner.split_once(',')?;
            let (p, s): (u8, i8) = (p.trim().parse().ok()?, s.trim().parse().ok()?);
            if p == 0 || p > 38 || s < 0 || s as u8 > p {
                return None;
            }
            DataType::Decimal128(p, s)
        }
    })
}

/// A file's location: `rel` under `base` when it is relative, else `rel` itself, which must be
/// under `root`. Either way it may not leave `root`, the lake's data path.
fn resolve(
    root: &str,
    base: &str,
    rel: &str,
    relative: bool,
) -> std::result::Result<String, String> {
    if relative {
        let escapes = rel.is_empty()
            || rel.starts_with('/')
            || rel.contains('\\')
            || rel.contains("://")
            || rel.split('/').any(|part| part == "..");
        if escapes {
            return Err(format!(
                "the path `{rel}` is not one under the lake's data path"
            ));
        }
        return Ok(format!("{base}{rel}"));
    }
    let inside = rel.starts_with(root) && !rel[root.len()..].split('/').any(|p| p == "..");
    if !inside {
        return Err(format!(
            "the path `{rel}` is outside the lake's data path `{root}`"
        ));
    }
    Ok(rel.to_string())
}

/// When a snapshot was taken, as the catalog writes it (`2026-11-30 11:24:29.097746+00`), in
/// milliseconds since the epoch.
fn snapshot_ms(text: &str) -> Option<i64> {
    let mut s = text.trim().replacen(' ', "T", 1);
    let b = s.as_bytes();
    if b.len() > 3
        && matches!(b[b.len() - 3], b'+' | b'-')
        && b[b.len() - 2..].iter().all(u8::is_ascii_digit)
    {
        s.push_str(":00");
    }
    crate::snapshot::rfc3339_ms(&s)
}

#[cfg(any(feature = "sqlite", feature = "postgres"))]
mod imp {
    //! The reads, against the metadata database.

    use super::*;
    use crate::engine::database::{MetaDb, MetaParam, MetaVal};
    use crate::iceberg::{
        ColumnRules, DataFileEntry, FileStats, IcebergField, IcebergSchema, TablePlan,
    };
    use crate::snapshot::{SnapshotRef, TableMetadata};

    /// The lake's database, open, and the names its tables are read under.
    struct Lake<'a> {
        lake: &'a DuckLake,
        db: MetaDb,
    }

    /// A snapshot: its id, and when it was taken.
    #[derive(Clone, Copy)]
    struct Snapshot {
        id: i64,
        ms: Option<i64>,
    }

    /// A table at a snapshot: its id and its directory.
    struct Table {
        id: i64,
        dir: String,
    }

    /// A column at a snapshot.
    struct Column {
        id: i64,
        name: String,
        duck_type: String,
        nullable: bool,
        nested: bool,
        initial_default: Option<String>,
    }

    /// A data file at a snapshot.
    struct DataFile {
        id: i64,
        path: String,
        records: i64,
        size: Option<u64>,
    }

    impl<'a> Lake<'a> {
        fn open(lake: &'a DuckLake, ctx: &RequestContext) -> Result<Lake<'a>> {
            ctx.check()?;
            let db = MetaDb::open(&lake.metadata)
                .map_err(|e| EngineError::Other(format!("catalog `{}`: {e}", lake.name())))?;
            let opened = Lake { lake, db };
            opened.check_version(ctx)?;
            Ok(opened)
        }

        /// The metadata table `name`, qualified by the configured schema.
        fn t(&self, name: &str) -> String {
            match &self.lake.metadata_schema {
                Some(schema) => format!("\"{schema}\".{name}"),
                None => name.to_string(),
            }
        }

        fn rows(
            &self,
            ctx: &RequestContext,
            sql: &str,
            params: &[MetaParam],
        ) -> Result<Vec<Vec<MetaVal>>> {
            ctx.check()?;
            self.db
                .rows(sql, params)
                .map_err(|e| EngineError::Other(format!("catalog `{}`: {e}", self.lake.name())))
        }

        fn fail(&self, detail: impl std::fmt::Display) -> EngineError {
            EngineError::UnsupportedFormat {
                detail: format!("catalog `{}`: {detail}", self.lake.name()),
            }
        }

        /// The lake's setting `key`, lake-wide.
        fn setting(&self, ctx: &RequestContext, key: &str) -> Result<Option<String>> {
            let rows = self.rows(
                ctx,
                &format!(
                    "SELECT value FROM {} WHERE key = ? AND scope IS NULL",
                    self.t("ducklake_metadata")
                ),
                &[MetaParam::Text(key.to_string())],
            )?;
            Ok(rows
                .first()
                .and_then(|r| r.first())
                .and_then(MetaVal::text)
                .map(str::to_string))
        }

        fn check_version(&self, ctx: &RequestContext) -> Result<()> {
            match self.setting(ctx, "version")? {
                Some(v) if v == VERSION => {}
                Some(v) => {
                    return Err(self.fail(format!(
                        "the lake is DuckLake format {v}, and this release reads {VERSION}"
                    )))
                }
                None => return Err(self.fail("the database holds no DuckLake catalog")),
            }
            if self.setting(ctx, "encrypted")?.as_deref() == Some("true") {
                return Err(
                    self.fail("the lake's files are encrypted, and Lakeleto does not decrypt them")
                );
            }
            Ok(())
        }

        /// Where the lake's data files are: the `data-path` configured, else the lake's own.
        fn data_root(&self, ctx: &RequestContext) -> Result<String> {
            if let Some(path) = &self.lake.data_path {
                return Ok(path.clone());
            }
            let path = self
                .setting(ctx, "data_path")?
                .ok_or_else(|| self.fail("the lake records no data path: set `data-path`"))?;
            if crate::source::is_object_uri(&path) || Path::new(&path).is_absolute() {
                return Ok(dir(&path));
            }
            Err(self.fail(format!(
                "the lake's data path `{path}` is relative, which DuckDB resolves against the \
                 directory it runs in: set `data-path` to where the lake's data is"
            )))
        }

        /// `begin_snapshot <= S` and no `end_snapshot <= S`, for the table aliased `a` (or none).
        fn visible(a: &str) -> String {
            let p = if a.is_empty() {
                String::new()
            } else {
                format!("{a}.")
            };
            format!("{p}begin_snapshot <= ? AND ({p}end_snapshot IS NULL OR {p}end_snapshot > ?)")
        }

        /// The snapshot `at` names, or the newest.
        fn snapshot(&self, ctx: &RequestContext, at: Option<&SnapshotRef>) -> Result<Snapshot> {
            let time = if self.db.is_postgres() {
                "to_char(snapshot_time AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"')"
            } else {
                "snapshot_time"
            };
            let table = self.t("ducklake_snapshot");
            let read = |row: &Vec<MetaVal>| Snapshot {
                id: row[0].int().unwrap_or_default(),
                ms: row[1].text().and_then(snapshot_ms),
            };
            match at {
                None => {
                    let rows = self.rows(
                        ctx,
                        &format!(
                            "SELECT snapshot_id, {time} FROM {table} ORDER BY snapshot_id DESC \
                             LIMIT 1"
                        ),
                        &[],
                    )?;
                    rows.first()
                        .map(read)
                        .ok_or_else(|| self.fail("the lake has no snapshot"))
                }
                Some(SnapshotRef::Id(id)) => {
                    let rows = self.rows(
                        ctx,
                        &format!("SELECT snapshot_id, {time} FROM {table} WHERE snapshot_id = ?"),
                        &[MetaParam::Int(*id)],
                    )?;
                    rows.first().map(read).ok_or_else(|| {
                        EngineError::Io(std::io::Error::new(
                            std::io::ErrorKind::NotFound,
                            format!("catalog `{}` has no snapshot {id}", self.lake.name()),
                        ))
                    })
                }
                Some(SnapshotRef::At { ms, text }) => {
                    let rows = self.rows(
                        ctx,
                        &format!("SELECT snapshot_id, {time} FROM {table} ORDER BY snapshot_id"),
                        &[],
                    )?;
                    let mut found = None;
                    for row in &rows {
                        let s = read(row);
                        match s.ms {
                            Some(t) if t <= *ms => found = Some(s),
                            Some(_) => break,
                            None => {
                                return Err(self.fail(format!(
                                    "snapshot {}'s time is not one Lakeleto reads",
                                    s.id
                                )))
                            }
                        }
                    }
                    found.ok_or_else(|| {
                        EngineError::Io(std::io::Error::new(
                            std::io::ErrorKind::NotFound,
                            format!(
                                "catalog `{}` has no snapshot at or before {text}",
                                self.lake.name()
                            ),
                        ))
                    })
                }
            }
        }

        fn flag(column: &str) -> String {
            format!("CASE WHEN {column} THEN 1 ELSE 0 END")
        }

        /// The schemas at snapshot `s`.
        fn schemas(&self, ctx: &RequestContext, s: Snapshot) -> Result<Vec<String>> {
            let rows = self.rows(
                ctx,
                &format!(
                    "SELECT schema_name FROM {} WHERE {} ORDER BY schema_name",
                    self.t("ducklake_schema"),
                    Self::visible("")
                ),
                &[MetaParam::Int(s.id), MetaParam::Int(s.id)],
            )?;
            Ok(rows
                .iter()
                .filter_map(|r| r[0].text().map(str::to_string))
                .collect())
        }

        /// The tables in `schema` at snapshot `s`.
        fn tables(&self, ctx: &RequestContext, s: Snapshot, schema: &str) -> Result<Vec<String>> {
            let rows = self.rows(
                ctx,
                &format!(
                    "SELECT t.table_name FROM {} t JOIN {} s ON t.schema_id = s.schema_id \
                     WHERE s.schema_name = ? AND {} AND {} ORDER BY t.table_name",
                    self.t("ducklake_table"),
                    self.t("ducklake_schema"),
                    Self::visible("s"),
                    Self::visible("t"),
                ),
                &[
                    MetaParam::Text(schema.to_string()),
                    MetaParam::Int(s.id),
                    MetaParam::Int(s.id),
                    MetaParam::Int(s.id),
                    MetaParam::Int(s.id),
                ],
            )?;
            Ok(rows
                .iter()
                .filter_map(|r| r[0].text().map(str::to_string))
                .collect())
        }

        /// The table `schema.table` at snapshot `s`, or `None` when there is none.
        fn table(
            &self,
            ctx: &RequestContext,
            s: Snapshot,
            root: &str,
            schema: &str,
            table: &str,
        ) -> Result<Option<Table>> {
            let rows = self.rows(
                ctx,
                &format!(
                    "SELECT t.table_id, s.path, {}, t.path, {} FROM {} t JOIN {} s \
                     ON t.schema_id = s.schema_id \
                     WHERE s.schema_name = ? AND t.table_name = ? AND {} AND {}",
                    Self::flag("s.path_is_relative"),
                    Self::flag("t.path_is_relative"),
                    self.t("ducklake_table"),
                    self.t("ducklake_schema"),
                    Self::visible("s"),
                    Self::visible("t"),
                ),
                &[
                    MetaParam::Text(schema.to_string()),
                    MetaParam::Text(table.to_string()),
                    MetaParam::Int(s.id),
                    MetaParam::Int(s.id),
                    MetaParam::Int(s.id),
                    MetaParam::Int(s.id),
                ],
            )?;
            let Some(row) = rows.first() else {
                return Ok(None);
            };
            let id = row[0].int().unwrap_or_default();
            let schema_dir =
                match row[1].text() {
                    Some(p) => dir(&resolve(root, root, p, row[2].int() == Some(1))
                        .map_err(|e| self.fail(e))?),
                    None => root.to_string(),
                };
            let table_dir = match row[3].text() {
                Some(p) => dir(&resolve(root, &schema_dir, p, row[4].int() == Some(1))
                    .map_err(|e| self.fail(e))?),
                None => schema_dir,
            };
            Ok(Some(Table { id, dir: table_dir }))
        }

        /// The table's columns at snapshot `s`, in order.
        fn columns(&self, ctx: &RequestContext, s: Snapshot, table: i64) -> Result<Vec<Column>> {
            let rows = self.rows(
                ctx,
                &format!(
                    "SELECT column_id, column_name, column_type, \
                     CASE WHEN nulls_allowed IS NULL OR nulls_allowed THEN 1 ELSE 0 END, \
                     parent_column, initial_default FROM {} WHERE table_id = ? AND {} \
                     ORDER BY column_order",
                    self.t("ducklake_column"),
                    Self::visible("")
                ),
                &[
                    MetaParam::Int(table),
                    MetaParam::Int(s.id),
                    MetaParam::Int(s.id),
                ],
            )?;
            Ok(rows
                .into_iter()
                .map(|r| Column {
                    id: r[0].int().unwrap_or_default(),
                    name: r[1].text().unwrap_or_default().to_string(),
                    duck_type: r[2].text().unwrap_or_default().to_string(),
                    nullable: r[3].int() == Some(1),
                    nested: !matches!(r[4], MetaVal::Null),
                    initial_default: r[5].text().map(str::to_string),
                })
                .collect())
        }

        /// The table's data files at snapshot `s`, refusing any it cannot read as of `s`.
        fn data_files(
            &self,
            ctx: &RequestContext,
            s: Snapshot,
            table: &Table,
            root: &str,
        ) -> Result<Vec<DataFile>> {
            let rows = self.rows(
                ctx,
                &format!(
                    "SELECT data_file_id, path, {}, file_format, record_count, file_size_bytes, \
                     partial_max, CASE WHEN encryption_key IS NULL THEN 0 ELSE 1 END, mapping_id \
                     FROM {} WHERE table_id = ? AND {} ORDER BY data_file_id",
                    Self::flag("path_is_relative"),
                    self.t("ducklake_data_file"),
                    Self::visible("")
                ),
                &[
                    MetaParam::Int(table.id),
                    MetaParam::Int(s.id),
                    MetaParam::Int(s.id),
                ],
            )?;
            let mut files = Vec::with_capacity(rows.len());
            for r in rows {
                let id = r[0].int().unwrap_or_default();
                let path = r[1].text().unwrap_or_default();
                let format = r[3].text().unwrap_or("parquet");
                if !format.eq_ignore_ascii_case("parquet") {
                    return Err(self.fail(format!(
                        "data file {id} is {format}, and Lakeleto reads Parquet data files"
                    )));
                }
                if r[7].int() == Some(1) {
                    return Err(self.fail(format!(
                        "data file {id} is encrypted, and Lakeleto does not decrypt files"
                    )));
                }
                if !matches!(r[8], MetaVal::Null) {
                    return Err(self.fail(format!(
                        "data file {id} maps its columns by name (it was added from outside \
                         the lake), which Lakeleto does not read yet"
                    )));
                }
                partial(self, "data file", id, r[6].int(), s)?;
                files.push(DataFile {
                    id,
                    path: resolve(root, &table.dir, path, r[2].int() == Some(1))
                        .map_err(|e| self.fail(e))?,
                    records: r[4].int().unwrap_or_default(),
                    size: r[5].int().and_then(|n| u64::try_from(n).ok()),
                });
            }
            Ok(files)
        }

        /// The table's delete files at snapshot `s`: the data file each is for, and where it is.
        fn delete_files(
            &self,
            ctx: &RequestContext,
            s: Snapshot,
            table: &Table,
            root: &str,
        ) -> Result<Vec<(i64, String, Option<i64>)>> {
            let rows = self.rows(
                ctx,
                &format!(
                    "SELECT delete_file_id, data_file_id, path, {}, format, partial_max, \
                     CASE WHEN encryption_key IS NULL THEN 0 ELSE 1 END, delete_count \
                     FROM {} WHERE table_id = ? AND {}",
                    Self::flag("path_is_relative"),
                    self.t("ducklake_delete_file"),
                    Self::visible("")
                ),
                &[
                    MetaParam::Int(table.id),
                    MetaParam::Int(s.id),
                    MetaParam::Int(s.id),
                ],
            )?;
            let mut out = Vec::with_capacity(rows.len());
            for r in rows {
                let id = r[0].int().unwrap_or_default();
                let format = r[4].text().unwrap_or("parquet");
                if !format.eq_ignore_ascii_case("parquet") {
                    return Err(self.fail(format!(
                        "delete file {id} is {format}, and Lakeleto reads Parquet delete files"
                    )));
                }
                if r[6].int() == Some(1) {
                    return Err(self.fail(format!(
                        "delete file {id} is encrypted, and Lakeleto does not decrypt files"
                    )));
                }
                partial(self, "delete file", id, r[5].int(), s)?;
                let path = resolve(
                    root,
                    &table.dir,
                    r[2].text().unwrap_or_default(),
                    r[3].int() == Some(1),
                )
                .map_err(|e| self.fail(e))?;
                out.push((r[1].int().unwrap_or_default(), path, r[7].int()));
            }
            Ok(out)
        }

        /// Does the metadata database have a table called `name`?
        fn has_table(&self, ctx: &RequestContext, name: &str) -> Result<bool> {
            let rows = if self.db.is_postgres() {
                let schema = match &self.lake.metadata_schema {
                    Some(_) => "?",
                    None => "current_schema()",
                };
                let mut params = Vec::new();
                if let Some(s) = &self.lake.metadata_schema {
                    params.push(MetaParam::Text(s.clone()));
                }
                params.push(MetaParam::Text(name.to_string()));
                self.rows(
                    ctx,
                    &format!(
                        "SELECT table_name FROM information_schema.tables \
                         WHERE table_schema = {schema} AND table_name = ?"
                    ),
                    &params,
                )?
            } else {
                self.rows(
                    ctx,
                    "SELECT name FROM sqlite_master WHERE type = 'table' AND name = ?",
                    &[MetaParam::Text(name.to_string())],
                )?
            };
            Ok(!rows.is_empty())
        }

        /// The (data file, position) pairs the catalog keeps itself as deleted at snapshot `s`.
        fn inlined_deletes(
            &self,
            ctx: &RequestContext,
            s: Snapshot,
            table: i64,
        ) -> Result<Vec<(i64, i64)>> {
            let name = format!("ducklake_inlined_delete_{table}");
            if !self.has_table(ctx, &name)? {
                return Ok(Vec::new());
            }
            let rows = self.rows(
                ctx,
                &format!(
                    "SELECT file_id, row_id FROM {} WHERE begin_snapshot <= ?",
                    self.t(&name)
                ),
                &[MetaParam::Int(s.id)],
            )?;
            Ok(rows
                .iter()
                .filter_map(|r| Some((r[0].int()?, r[1].int()?)))
                .collect())
        }

        /// The tables the catalog keeps the table's inlined rows in, each with the schema version
        /// it was written under.
        fn inlined_tables(&self, ctx: &RequestContext, table: i64) -> Result<Vec<(String, i64)>> {
            let rows = self.rows(
                ctx,
                &format!(
                    "SELECT table_name, schema_version FROM {} WHERE table_id = ? \
                     ORDER BY schema_version",
                    self.t("ducklake_inlined_data_tables")
                ),
                &[MetaParam::Int(table)],
            )?;
            let mut out = Vec::with_capacity(rows.len());
            for r in rows {
                let version = r[1].int().unwrap_or_default();
                let name = r[0].text().unwrap_or_default();
                // Its name is quoted into SQL below, so it must be exactly the one DuckLake gives.
                if name != format!("ducklake_inlined_data_{table}_{version}") {
                    return Err(self.fail(format!(
                        "an inlined-data table is called `{}`, not the name DuckLake gives one",
                        name.chars().take(64).collect::<String>()
                    )));
                }
                out.push((name.to_string(), version));
            }
            Ok(out)
        }

        /// The first snapshot of the table's schema version `version`.
        fn version_start(&self, ctx: &RequestContext, table: i64, version: i64) -> Result<i64> {
            let rows = self.rows(
                ctx,
                &format!(
                    "SELECT MIN(begin_snapshot) FROM {} WHERE table_id = ? AND schema_version = ?",
                    self.t("ducklake_schema_versions")
                ),
                &[MetaParam::Int(table), MetaParam::Int(version)],
            )?;
            if let Some(s) = rows.first().and_then(|r| r[0].int()) {
                return Ok(s);
            }
            let rows = self.rows(
                ctx,
                &format!(
                    "SELECT MIN(snapshot_id) FROM {} WHERE schema_version = ?",
                    self.t("ducklake_snapshot")
                ),
                &[MetaParam::Int(version)],
            )?;
            rows.first().and_then(|r| r[0].int()).ok_or_else(|| {
                self.fail(format!(
                    "no snapshot starts the table's schema version {version}"
                ))
            })
        }

        /// The Postgres types of the columns of metadata table `name`, by column.
        fn pg_types(&self, ctx: &RequestContext, name: &str) -> Result<BTreeMap<String, String>> {
            let schema = match &self.lake.metadata_schema {
                Some(_) => "?",
                None => "current_schema()",
            };
            let mut params = Vec::new();
            if let Some(s) = &self.lake.metadata_schema {
                params.push(MetaParam::Text(s.clone()));
            }
            params.push(MetaParam::Text(name.to_string()));
            let rows = self.rows(
                ctx,
                &format!(
                    "SELECT column_name, data_type FROM information_schema.columns \
                     WHERE table_schema = {schema} AND table_name = ?"
                ),
                &params,
            )?;
            Ok(rows
                .iter()
                .filter_map(|r| Some((r[0].text()?.to_string(), r[1].text()?.to_string())))
                .collect())
        }

        /// The rows inlined-data table `name` (schema version `version`) holds at snapshot `s`,
        /// as Parquet whose columns carry their field ids, and how many there are. `budget` is
        /// how many more the table may read.
        fn inlined_rows(
            &self,
            ctx: &RequestContext,
            s: Snapshot,
            table: i64,
            name: &str,
            version: i64,
            budget: usize,
        ) -> Result<Option<(Bytes, usize)>> {
            let start = Snapshot {
                id: self.version_start(ctx, table, version)?,
                ms: None,
            };
            let columns = self.columns(ctx, start, table)?;
            let pg = if self.db.is_postgres() {
                Some(self.pg_types(ctx, name)?)
            } else {
                None
            };
            let mut select = Vec::with_capacity(columns.len());
            let mut types = Vec::with_capacity(columns.len());
            for c in &columns {
                if c.nested {
                    return Err(self.fail(format!(
                        "column `{}` is nested, which Lakeleto does not read from a DuckLake yet",
                        c.name
                    )));
                }
                let dt = arrow_type(&c.duck_type).ok_or_else(|| unmapped(self, c))?;
                let quoted = format!("\"{}\"", c.name.replace('"', "\"\""));
                // Bytes and floats are read as they are stored: a float through text could be
                // rounded (SQLite writes a REAL with 15 digits).
                let float = matches!(dt, DataType::Float32 | DataType::Float64);
                let raw = float
                    || match &pg {
                        Some(types) => types.get(&c.name).is_some_and(|t| t == "bytea"),
                        None => dt == DataType::Binary,
                    };
                select.push(if raw {
                    quoted
                } else {
                    format!("CAST({quoted} AS TEXT)")
                });
                types.push(dt);
            }
            let mut sql = format!(
                "SELECT {} FROM {} WHERE _ducklake_begin_snapshot <= ? AND \
                 (_ducklake_end_snapshot IS NULL OR _ducklake_end_snapshot > ?) \
                 ORDER BY _ducklake_row_id",
                if select.is_empty() {
                    "1".to_string()
                } else {
                    select.join(", ")
                },
                self.t(name)
            );
            // One more than may be read, to know when there are too many.
            sql.push_str(&format!(" LIMIT {}", budget.saturating_add(1)));
            let rows = self.rows(ctx, &sql, &[MetaParam::Int(s.id), MetaParam::Int(s.id)])?;
            if rows.len() > budget {
                return Err(self.fail(format!(
                    "the table keeps more than {MAX_INLINED_ROWS} rows inlined in the catalog's \
                     database: flush them to Parquet (`CALL ducklake_flush_inlined_data(…)`) to \
                     read it"
                )));
            }
            if rows.is_empty() {
                return Ok(None);
            }
            let mut fields = Vec::with_capacity(columns.len());
            let mut arrays = Vec::with_capacity(columns.len());
            for (i, (c, dt)) in columns.iter().zip(&types).enumerate() {
                let array: arrow_array::ArrayRef = if *dt == DataType::Binary {
                    let values: Vec<Option<Vec<u8>>> = rows
                        .iter()
                        .map(|r| match &r[i] {
                            MetaVal::Null => Ok(None),
                            MetaVal::Bytes(b) => Ok(Some(b.clone())),
                            MetaVal::Text(t) => Ok(Some(t.clone().into_bytes())),
                            _ => Err(self
                                .fail(format!("an inlined `{}` is not stored as bytes", c.name))),
                        })
                        .collect::<Result<_>>()?;
                    Arc::new(arrow_array::BinaryArray::from_iter(values))
                } else {
                    let texts: Vec<Option<String>> = rows
                        .iter()
                        .map(|r| match &r[i] {
                            MetaVal::Null => Ok(None),
                            MetaVal::Text(t) => Ok(Some(t.clone())),
                            MetaVal::Bytes(b) => {
                                String::from_utf8(b.clone()).map(Some).map_err(|_| {
                                    self.fail(format!("an inlined `{}` is not UTF-8", c.name))
                                })
                            }
                            MetaVal::Int(v) => Ok(Some(v.to_string())),
                            MetaVal::Float(v) => Ok(Some(v.to_string())),
                            MetaVal::Bool(v) => Ok(Some(v.to_string())),
                        })
                        .collect::<Result<_>>()?;
                    let refs: Vec<Option<&str>> = texts.iter().map(Option::as_deref).collect();
                    crate::iceberg::array_from_text(&refs, dt)
                        .map_err(|e| self.fail(format!("inlined column `{}`: {e}", c.name)))?
                };
                let mut md = std::collections::HashMap::new();
                md.insert("PARQUET:field_id".to_string(), c.id.to_string());
                fields.push(arrow_schema::Field::new(&c.name, dt.clone(), true).with_metadata(md));
                arrays.push(array);
            }
            let schema = Arc::new(arrow_schema::Schema::new(fields));
            let batch = if arrays.is_empty() {
                arrow_array::RecordBatch::try_new_with_options(
                    schema.clone(),
                    arrays,
                    &arrow_array::RecordBatchOptions::new().with_row_count(Some(rows.len())),
                )
            } else {
                arrow_array::RecordBatch::try_new(schema.clone(), arrays)
            }
            .map_err(EngineError::arrow)?;
            let mut out = Vec::new();
            let mut writer = parquet::arrow::ArrowWriter::try_new(&mut out, schema, None)
                .map_err(EngineError::parquet)?;
            writer.write(&batch).map_err(EngineError::parquet)?;
            writer.close().map_err(EngineError::parquet)?;
            Ok(Some((Bytes::from(out), rows.len())))
        }
    }

    /// Refuse a file holding rows of several snapshots, up to `partial_max`, read at an older one:
    /// which of its rows were there then is written in the file row by row, which is not read.
    fn partial(lake: &Lake<'_>, what: &str, id: i64, max: Option<i64>, s: Snapshot) -> Result<()> {
        match max {
            Some(max) if max > s.id => Err(lake.fail(format!(
                "{what} {id} holds rows of snapshots up to {max}, merged into one file, and \
                 which of them snapshot {} saw is not read from the file: read the table at a \
                 newer snapshot",
                s.id
            ))),
            _ => Ok(()),
        }
    }

    fn unmapped(lake: &Lake<'_>, c: &Column) -> EngineError {
        lake.fail(format!(
            "column `{}` is `{}`, a type Lakeleto does not read from a DuckLake yet",
            c.name, c.duck_type
        ))
    }

    /// The schema the table's columns read as: each by its `column_id`.
    fn schema_of(lake: &Lake<'_>, columns: &[Column]) -> Result<IcebergSchema> {
        let mut fields = Vec::with_capacity(columns.len());
        for c in columns {
            if c.nested {
                return Err(lake.fail(format!(
                    "column `{}` is nested, which Lakeleto does not read from a DuckLake yet",
                    c.name
                )));
            }
            let arrow_type = arrow_type(&c.duck_type).ok_or_else(|| unmapped(lake, c))?;
            let id = i32::try_from(c.id).map_err(|_| {
                lake.fail(format!("column `{}`'s id {} is too large", c.name, c.id))
            })?;
            fields.push(IcebergField {
                id,
                name: c.name.clone(),
                required: !c.nullable,
                arrow_type: Some(arrow_type),
                unmapped: None,
            });
        }
        Ok(IcebergSchema { fields })
    }

    /// The deleted positions of a positional delete file's `pos` column.
    fn delete_positions(bytes: Bytes, path: &str) -> Result<Vec<i64>> {
        use arrow_array::Array;
        let reader = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(bytes)
            .map_err(EngineError::parquet)?
            .build()
            .map_err(EngineError::parquet)?;
        let mut out = Vec::new();
        for batch in reader {
            let batch = batch.map_err(EngineError::arrow)?;
            let pos = batch
                .column_by_name("pos")
                .and_then(|c| c.as_any().downcast_ref::<arrow_array::Int64Array>())
                .ok_or_else(|| EngineError::UnsupportedFormat {
                    detail: format!("delete file {path} has no `pos` column of positions"),
                })?;
            out.extend(pos.iter().flatten());
        }
        Ok(out)
    }

    pub(super) fn schemas(lake: &DuckLake, ctx: &RequestContext) -> Result<Vec<String>> {
        let db = Lake::open(lake, ctx)?;
        let s = db.snapshot(ctx, None)?;
        db.schemas(ctx, s)
    }

    pub(super) fn tables(
        lake: &DuckLake,
        ctx: &RequestContext,
        schema: &str,
    ) -> Result<Vec<String>> {
        let db = Lake::open(lake, ctx)?;
        let s = db.snapshot(ctx, None)?;
        db.tables(ctx, s, schema)
    }

    /// The table's directory at the lake's newest snapshot, and that snapshot.
    pub(super) fn table_location(
        lake: &DuckLake,
        ctx: &RequestContext,
        schema: &str,
        table: &str,
    ) -> Result<Option<(String, i64)>> {
        let db = Lake::open(lake, ctx)?;
        let s = db.snapshot(ctx, None)?;
        let root = db.data_root(ctx)?;
        Ok(db
            .table(ctx, s, &root, schema, table)?
            .map(|t| (t.dir, s.id)))
    }

    fn missing(t: &DuckLakeTable, s: Snapshot) -> EngineError {
        EngineError::Io(std::io::Error::new(
            std::io::ErrorKind::NotFound,
            format!("{} has no table at snapshot {}", t.reference(), s.id),
        ))
    }

    pub(super) fn plan(
        t: &DuckLakeTable,
        ctx: &RequestContext,
        read: &dyn Fn(&Path) -> Result<Bytes>,
    ) -> Result<TablePlan> {
        let db = Lake::open(&t.lake, ctx)?;
        let s = db.snapshot(ctx, Some(&SnapshotRef::Id(t.snapshot)))?;
        let root = db.data_root(ctx)?;
        let table = db
            .table(ctx, s, &root, &t.schema, &t.table)?
            .ok_or_else(|| missing(t, s))?;
        let columns = db.columns(ctx, s, table.id)?;
        let schema = schema_of(&db, &columns)?;
        let defaults = schema.fields.iter().zip(&columns).filter_map(|(f, c)| {
            Some((f.id, c.initial_default.as_deref()?, f.arrow_type.as_ref()?))
        });
        let defaults = ColumnRules::of_ducklake(defaults);
        let files = db.data_files(ctx, s, &table, &root)?;

        let mut deletes: BTreeMap<i64, BTreeSet<i64>> = BTreeMap::new();
        for (file, path, _) in db.delete_files(ctx, s, &table, &root)? {
            ctx.check()?;
            let bytes = read(Path::new(&path))?;
            deletes
                .entry(file)
                .or_default()
                .extend(delete_positions(bytes, &path)?);
        }
        for (file, row) in db.inlined_deletes(ctx, s, table.id)? {
            deletes.entry(file).or_default().insert(row);
        }

        let mut entries: Vec<DataFileEntry> = files
            .into_iter()
            .map(|f| DataFileEntry {
                path: PathBuf::from(f.path),
                size: f.size,
                deletes: deletes.remove(&f.id).unwrap_or_default(),
                seq: 0,
                added: Some(f.id),
                stats: FileStats {
                    record_count: f.records,
                    ..Default::default()
                },
                partition: Vec::new(),
                spec_id: None,
                contents: None,
            })
            .collect();
        let mut budget = MAX_INLINED_ROWS;
        for (name, version) in db.inlined_tables(ctx, table.id)? {
            if let Some((bytes, rows)) =
                db.inlined_rows(ctx, s, table.id, &name, version, budget)?
            {
                budget -= rows;
                entries.push(DataFileEntry {
                    path: PathBuf::from(format!(
                        "{}(rows inlined in the catalog, schema version {version})",
                        table.dir
                    )),
                    size: Some(bytes.len() as u64),
                    deletes: BTreeSet::new(),
                    seq: 0,
                    added: None,
                    stats: FileStats {
                        record_count: rows as i64,
                        ..Default::default()
                    },
                    partition: Vec::new(),
                    spec_id: None,
                    contents: Some(bytes),
                });
            }
        }
        Ok(TablePlan {
            files: entries,
            schema: Some(schema),
            columns: defaults,
            single_partition_spec: true,
            committed_ms: s.ms,
            schema_complete: true,
            ..Default::default()
        })
    }

    pub(super) fn describe(
        t: &DuckLakeTable,
        ctx: &RequestContext,
        at: Option<&SnapshotRef>,
    ) -> Result<TableMetadata> {
        let db = Lake::open(&t.lake, ctx)?;
        // The newest is the snapshot the table was loaded at.
        let pinned = SnapshotRef::Id(t.snapshot);
        let s = db.snapshot(ctx, Some(at.unwrap_or(&pinned)))?;
        let root = db.data_root(ctx)?;
        let table = db
            .table(ctx, s, &root, &t.schema, &t.table)?
            .ok_or_else(|| missing(t, s))?;
        let columns = db.columns(ctx, s, table.id)?;
        let mut out = TableMetadata {
            format: "ducklake".to_string(),
            snapshot: Some(s.id.to_string()),
            committed_ms: s.ms,
            columns: columns
                .iter()
                .map(|c| crate::engine::ColumnSchema {
                    name: c.name.clone(),
                    data_type: arrow_type(&c.duck_type)
                        .map_or_else(|| c.duck_type.clone(), |dt| dt.to_string()),
                    nullable: c.nullable,
                })
                .collect(),
            stats: columns
                .iter()
                .map(|c| (c.name.clone(), crate::diff::ColumnStats::default()))
                .collect(),
            ..Default::default()
        };
        out.note(
            "a DuckLake's column statistics are not read yet, so no column's minimum, maximum or \
             nulls are taken by metadata",
        );
        let files = db.data_files(ctx, s, &table, &root)?;
        out.files = files.len() as u64;
        let live: BTreeSet<i64> = files.iter().map(|f| f.id).collect();
        let mut rows: i64 = files.iter().map(|f| f.records.max(0)).sum();
        let mut exact = true;
        let mut per_file: BTreeMap<i64, usize> = BTreeMap::new();
        for (file, _, count) in db.delete_files(ctx, s, &table, &root)? {
            *per_file.entry(file).or_default() += 1;
            match count {
                Some(n) if live.contains(&file) => rows -= n.max(0),
                Some(_) => {}
                None => exact = false,
            }
        }
        if per_file.values().any(|n| *n > 1) {
            exact = false;
        }
        let inlined_deletes: BTreeSet<(i64, i64)> = db
            .inlined_deletes(ctx, s, table.id)?
            .into_iter()
            .filter(|(file, _)| live.contains(file))
            .collect();
        rows -= inlined_deletes.len() as i64;
        for (name, _) in db.inlined_tables(ctx, table.id)? {
            let count = db.rows(
                ctx,
                &format!(
                    "SELECT COUNT(*) FROM {} WHERE _ducklake_begin_snapshot <= ? AND \
                     (_ducklake_end_snapshot IS NULL OR _ducklake_end_snapshot > ?)",
                    db.t(&name)
                ),
                &[MetaParam::Int(s.id), MetaParam::Int(s.id)],
            )?;
            rows += count.first().and_then(|r| r[0].int()).unwrap_or_default();
        }
        if exact {
            out.rows = Some(rows.max(0) as u64);
        } else {
            out.note(
                "a data file's deleted rows are not counted exactly by the catalog, so the \
                 snapshot's rows are not taken by metadata",
            );
        }
        Ok(out)
    }
}

#[cfg(not(any(feature = "sqlite", feature = "postgres")))]
mod imp {
    //! A build without a database driver reads no DuckLake: each read says how to get one.

    use super::*;

    fn unbuilt(lake: &DuckLake) -> EngineError {
        EngineError::UnsupportedOperation {
            engine: "catalog".to_string(),
            op: format!("read catalog `{}`", lake.name()),
            hint: "a DuckLake's metadata is in a SQLite or Postgres database: rebuild with \
                   `--features sqlite` or `--features postgres`"
                .to_string(),
        }
    }

    pub(super) fn schemas(lake: &DuckLake, _: &RequestContext) -> Result<Vec<String>> {
        Err(unbuilt(lake))
    }

    pub(super) fn tables(lake: &DuckLake, _: &RequestContext, _: &str) -> Result<Vec<String>> {
        Err(unbuilt(lake))
    }

    pub(super) fn table_location(
        lake: &DuckLake,
        _: &RequestContext,
        _: &str,
        _: &str,
    ) -> Result<Option<(String, i64)>> {
        Err(unbuilt(lake))
    }

    pub(super) fn plan(
        t: &DuckLakeTable,
        _: &RequestContext,
        _: &dyn Fn(&Path) -> Result<Bytes>,
    ) -> Result<crate::iceberg::TablePlan> {
        Err(unbuilt(&t.lake))
    }

    pub(super) fn describe(
        t: &DuckLakeTable,
        _: &RequestContext,
        _: Option<&crate::snapshot::SnapshotRef>,
    ) -> Result<crate::snapshot::TableMetadata> {
        Err(unbuilt(&t.lake))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_ducklake_type_reads_as_its_arrow_type_or_not_at_all() {
        assert_eq!(arrow_type("int64"), Some(DataType::Int64));
        assert_eq!(
            arrow_type("DECIMAL(10,2)"),
            Some(DataType::Decimal128(10, 2))
        );
        assert_eq!(
            arrow_type("timestamptz"),
            Some(DataType::Timestamp(
                TimeUnit::Microsecond,
                Some("UTC".into())
            ))
        );
        for unread in [
            "interval",
            "struct",
            "list",
            "map",
            "hugeint",
            "decimal(40,2)",
            "variant",
        ] {
            assert_eq!(arrow_type(unread), None, "{unread}");
        }
    }

    /// Text a catalog keeps reads as the value it names: floats exactly, infinity and NaN however
    /// they are spelled, a UUID only from hex digits, and text as it is, its spaces too.
    #[test]
    fn text_reads_as_the_value_it_names() {
        use arrow_array::Array;
        let doubles = crate::iceberg::array_from_text(
            &[
                Some("0.30000000000000004"),
                Some("-nan"),
                Some("Infinity"),
                Some("-inf"),
                None,
            ],
            &DataType::Float64,
        )
        .unwrap();
        let doubles = doubles
            .as_any()
            .downcast_ref::<arrow_array::Float64Array>()
            .unwrap();
        assert_eq!(doubles.value(0), 0.1f64 + 0.2f64);
        assert!(doubles.value(1).is_nan());
        assert_eq!(doubles.value(2), f64::INFINITY);
        assert_eq!(doubles.value(3), f64::NEG_INFINITY);
        assert!(doubles.is_null(4));
        let singles =
            crate::iceberg::array_from_text(&[Some("0.33333334")], &DataType::Float32).unwrap();
        let singles = singles
            .as_any()
            .downcast_ref::<arrow_array::Float32Array>()
            .unwrap();
        assert_eq!(singles.value(0), 1f32 / 3f32);
        for bad in ["0.1.2", "nanx"] {
            assert!(crate::iceberg::array_from_text(&[Some(bad)], &DataType::Float64).is_err());
        }
        let padded = [Some("  a b "), Some(""), None];
        let texts = crate::iceberg::array_from_text(&padded, &DataType::Utf8).unwrap();
        let texts = texts.as_any().downcast_ref::<arrow_array::StringArray>();
        assert_eq!(texts.unwrap().iter().collect::<Vec<_>>(), padded);
        let signed = "+f".repeat(16);
        assert!(crate::iceberg::array_from_text(
            &[Some(signed.as_str())],
            &DataType::FixedSizeBinary(16)
        )
        .is_err());
    }

    /// A file stays under the lake's data path, written relative or absolute.
    #[test]
    fn a_file_path_never_leaves_the_data_path() {
        let root = "s3://b/lake/";
        let table = "s3://b/lake/main/t/";
        assert_eq!(
            resolve(root, table, "f.parquet", true).unwrap(),
            "s3://b/lake/main/t/f.parquet"
        );
        assert_eq!(
            resolve(root, table, "region=eu/f.parquet", true).unwrap(),
            "s3://b/lake/main/t/region=eu/f.parquet"
        );
        assert_eq!(
            resolve(root, table, "s3://b/lake/other/f.parquet", false).unwrap(),
            "s3://b/lake/other/f.parquet"
        );
        for (rel, relative) in [
            ("../../x.parquet", true),
            ("a/../../x.parquet", true),
            ("/etc/passwd", true),
            ("s3://other/x.parquet", true),
            ("", true),
            ("s3://other/x.parquet", false),
            ("s3://b/lake/../x.parquet", false),
            ("s3://b/lakehouse/x.parquet", false),
        ] {
            assert!(resolve(root, table, rel, relative).is_err(), "{rel}");
        }
    }

    #[test]
    fn a_snapshot_time_reads_as_the_catalog_writes_it() {
        assert_eq!(
            snapshot_ms("2026-11-30 11:24:29.097746+00"),
            Some(1_796_037_869_097)
        );
        assert_eq!(
            snapshot_ms("2026-11-30T11:24:29.097746Z"),
            Some(1_796_037_869_097)
        );
        assert_eq!(snapshot_ms("yesterday"), None);
    }

    /// What a `ducklake` catalog refuses at load, each with the setting to change.
    #[test]
    fn a_ducklake_catalog_that_cannot_be_read_is_refused_at_load() {
        let base = || {
            CatalogConfig::new("lake")
                .unwrap()
                .with("type", "ducklake")
                .with("metadata", "sqlite:///srv/lake/meta.sqlite")
        };
        assert!(validate(&base()).is_ok());
        assert!(validate(&base().with("metadata", "postgres://u:p@db/lake")).is_ok());
        for (catalog, says) in [
            (
                CatalogConfig::new("lake").unwrap().with("type", "ducklake"),
                "no `metadata`",
            ),
            (
                base().with("metadata", "sqlite:meta.sqlite"),
                "relative path",
            ),
            (
                base().with("metadata", "mysql://db/lake"),
                "`sqlite:///path/to/file`",
            ),
            (
                base().with("uri", "https://c.example.com"),
                "a REST catalog's setting",
            ),
            (
                base().with("rest.sigv4-enabled", "true"),
                "a REST catalog's setting",
            ),
            (
                base().with("data-path", "data/"),
                "`data-path` `data/` is relative",
            ),
            (
                base().with("metadata-schema", "x; drop"),
                "is not a schema name",
            ),
            (base().with("metadata-schema", "lake"), "is not Postgres"),
        ] {
            let err = validate(&catalog).unwrap_err();
            assert!(err.contains(says), "{err}");
        }
        // A password in the URL is never repeated back.
        let err = validate(&base().with("metadata", "mysql://u:hunter2@db/lake")).unwrap_err();
        assert!(!err.contains("hunter2"), "{err}");
    }

    /// A Postgres off this machine that the URL would reach without TLS is refused at load, its
    /// password unrepeated; one on this machine may be reached without it.
    #[cfg(feature = "postgres")]
    #[test]
    fn a_postgres_catalog_off_this_machine_without_tls_is_refused_at_load() {
        let with = |metadata: &str| {
            validate(
                &CatalogConfig::new("lake")
                    .unwrap()
                    .with("type", "ducklake")
                    .with("metadata", metadata),
            )
        };
        for remote in [
            "postgres://u:hunter2@db.example.com/lake?sslmode=disable",
            "postgresql://u:hunter2@localhost/lake?sslmode=disable",
            "POSTGRES://u:hunter2@10.0.0.5:5433/lake?ssl-mode=disable",
        ] {
            let err = with(remote).unwrap_err();
            assert!(err.contains("held to verified TLS"), "{err}");
            assert!(
                !err.starts_with("forbidden"),
                "the caller names the catalog: {err}"
            );
            assert!(!err.contains("hunter2"), "{err}");
        }
        for local in [
            "postgres://u:p@127.0.0.1/lake?sslmode=disable",
            "postgres://u:p@[::1]:5433/lake?sslmode=disable",
            "postgres://u:p@localhost/lake?host=/var/run/postgresql&sslmode=disable",
            "postgres://u:p@db.example.com/lake?sslmode=require",
        ] {
            assert!(with(local).is_ok(), "{local}");
        }
    }
}
