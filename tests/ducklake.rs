//! DuckLake catalogs, read against a lake DuckDB wrote (`tests/data/ducklake_lake`, made by
//! `tests/data/ducklake_lake.py`) and checked against what DuckDB answers about it
//! (`expected.json`).
//!
//! The lake's metadata is in SQLite. The same checks run against a lake whose metadata is in
//! Postgres when `LAKELETO_TEST_DUCKLAKE_PG` names its database and `LAKELETO_TEST_DUCKLAKE_PG_DIR`
//! the directory the generator wrote its data and `expected.json` to
//! (`python tests/data/ducklake_lake.py DIR --postgres "dbname=… host=… user=… password=…"`).
//! Name that database by `127.0.0.1` or a Unix socket, or by a host whose certificate verifies: a
//! catalog's Postgres off this machine, `localhost` included, is reached over verified TLS only.
//! A connection reads sqlx's `PG*` variables too: run the tests without `PGSSLMODE` set.

#![cfg(all(feature = "catalog", feature = "sqlite"))]

use std::path::{Path, PathBuf};
use std::sync::Arc;

use arrow_array::{Array, RecordBatch};
use arrow_cast::display::{ArrayFormatter, FormatOptions};
use serde_json::Value as Json;

use lakeleto::catalog::{CatalogConfig, CatalogRef, Catalogs};
use lakeleto::engine::Engine;
use lakeleto::snapshot::SnapshotRef;
use lakeleto::{LocalReaderEngine, RequestContext, Source};

#[path = "support/fake_s3.rs"]
mod fake_s3;
use fake_s3::FakeS3;

const FIXTURE: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/data/ducklake_lake");

/// A lake to read: its catalog's settings, and what DuckDB said about it.
struct Lake {
    _copy: Option<tempfile::TempDir>,
    dir: PathBuf,
    config: CatalogConfig,
    expected: Json,
}

impl Lake {
    /// The committed lake, copied, so a read leaves nothing beside the committed files and a test
    /// may change its catalog.
    fn sqlite() -> Lake {
        let copy = tempfile::tempdir().unwrap();
        copy_dir(Path::new(FIXTURE), copy.path());
        let dir = copy.path().to_path_buf();
        let config = CatalogConfig::new("lake")
            .unwrap()
            .with("type", "ducklake")
            .with(
                "metadata",
                format!("sqlite://{}", dir.join("metadata.sqlite").display()),
            )
            .with("data-path", dir.join("data").display().to_string());
        Lake {
            expected: expected(&dir),
            _copy: Some(copy),
            dir,
            config,
        }
    }

    /// The lake in Postgres, when the environment names one.
    fn postgres() -> Option<Lake> {
        let url = std::env::var("LAKELETO_TEST_DUCKLAKE_PG").ok()?;
        let dir = PathBuf::from(std::env::var("LAKELETO_TEST_DUCKLAKE_PG_DIR").ok()?);
        let config = CatalogConfig::new("lake")
            .unwrap()
            .with("type", "ducklake")
            .with("metadata", url)
            .with("data-path", dir.join("data").display().to_string());
        Some(Lake {
            expected: expected(&dir),
            _copy: None,
            dir,
            config,
        })
    }

    /// Each lake there is to read: the SQLite one, and the Postgres one when there is one.
    fn all() -> Vec<Lake> {
        let mut lakes = vec![Lake::sqlite()];
        match Lake::postgres() {
            Some(pg) => lakes.push(pg),
            None => eprintln!("LAKELETO_TEST_DUCKLAKE_PG is not set: Postgres metadata not read"),
        }
        lakes
    }

    fn catalogs(&self) -> Arc<Catalogs> {
        Arc::new(Catalogs::from_configs([self.config.clone()]).unwrap())
    }

    fn engine(&self) -> LocalReaderEngine {
        LocalReaderEngine::default().with_catalogs(self.catalogs())
    }

    /// Change the copied SQLite catalog.
    fn edit(&self, sql: &str) {
        let db = format!("sqlite://{}", self.dir.join("metadata.sqlite").display());
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            use sqlx::Connection;
            let mut conn = sqlx::SqliteConnection::connect(&db).await.unwrap();
            sqlx::query(sql).execute(&mut conn).await.unwrap();
        });
    }
}

fn expected(dir: &Path) -> Json {
    serde_json::from_slice(&std::fs::read(dir.join("expected.json")).unwrap()).unwrap()
}

fn copy_dir(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let target = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_dir(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), target).unwrap();
        }
    }
}

fn table(reference: &str) -> Source {
    Source::detect(reference).unwrap()
}

fn ctx() -> RequestContext {
    RequestContext::detached()
}

/// Every row of `batches` as text, a column at a time: `None` for null.
fn rows(batches: &[RecordBatch]) -> Vec<Vec<Option<String>>> {
    let options = FormatOptions::default();
    let mut out = Vec::new();
    for batch in batches {
        let formatters: Vec<_> = batch
            .columns()
            .iter()
            .map(|c| ArrayFormatter::try_new(c.as_ref(), &options).unwrap())
            .collect();
        for r in 0..batch.num_rows() {
            out.push(
                batch
                    .columns()
                    .iter()
                    .zip(&formatters)
                    .map(|(c, f)| (!c.is_null(r)).then(|| f.value(r).to_string()))
                    .collect(),
            );
        }
    }
    out
}

fn read_all(lake: &Lake, reference: &str) -> (arrow_schema::SchemaRef, Vec<RecordBatch>) {
    let batch = lake
        .engine()
        .preview(&ctx(), &table(reference), 100_000)
        .unwrap();
    (batch.schema, batch.batches)
}

#[test]
fn the_lake_lists_its_schemas_and_their_tables() {
    for lake in Lake::all() {
        let catalogs = lake.catalogs();
        let listing = catalogs
            .list(&ctx(), &CatalogRef::parse("catalog://lake/").unwrap())
            .unwrap()
            .listing;
        let schemas: Vec<_> = listing
            .entries
            .iter()
            .map(|e| (e.name.as_str(), e.kind))
            .collect();
        assert_eq!(schemas, [("main", "dir"), ("sales", "dir")]);

        let listing = catalogs
            .list(&ctx(), &CatalogRef::parse("catalog://lake/sales/").unwrap())
            .unwrap()
            .listing;
        let tables: Vec<_> = listing
            .entries
            .iter()
            .map(|e| (e.name.as_str(), e.kind, e.format.as_deref()))
            .collect();
        // `gone` was dropped, so the newest snapshot has none.
        assert_eq!(tables, [("regions", "file", Some("ducklake"))]);
    }
}

/// `orders` read now is the rows DuckDB reads: a delete file's rows and the rows the catalog keeps
/// as deleted are gone, rows inlined under two schema versions are there, the renamed column reads
/// by its id in the file written before the rename, and the column added with a default reads as
/// that default where it was not written.
#[test]
fn a_table_reads_as_duckdb_reads_it() {
    for lake in Lake::all() {
        let (schema, batches) = read_all(&lake, "catalog://lake/main/orders");
        let names: Vec<_> = schema.fields().iter().map(|f| f.name().as_str()).collect();
        assert_eq!(names, ["id", "label", "amount", "qty"]);
        let mut got = rows(&batches);
        got.sort_by_key(|r| r[0].as_ref().unwrap().parse::<i64>().unwrap());
        let want: Vec<Vec<Option<String>>> = lake.expected["orders"]["rows"]
            .as_array()
            .unwrap()
            .iter()
            .map(|r| {
                r.as_array()
                    .unwrap()
                    .iter()
                    .map(|v| match v {
                        Json::Null => None,
                        Json::String(s) => Some(s.clone()),
                        other => Some(other.to_string()),
                    })
                    .collect()
            })
            .collect();
        assert_eq!(got, want);

        let schema = lake
            .engine()
            .schema(&ctx(), &table("catalog://lake/main/orders"))
            .unwrap();
        assert_eq!(schema.format, "ducklake");
        assert_eq!(schema.row_count, Some(want.len() as u64));
    }
}

/// Every snapshot of `orders` is described with the row count DuckDB gives at it, from the catalog
/// alone; one before the table was made is a snapshot the table is not in.
#[test]
fn each_snapshot_is_described_with_the_rows_duckdb_counts() {
    for lake in Lake::all() {
        let engine = lake.engine();
        let source = table("catalog://lake/main/orders");
        let history = lake.expected["orders"]["history"].as_array().unwrap();
        for step in history {
            let (snapshot, count) = (step[0].as_i64().unwrap(), step[1].as_u64().unwrap());
            let described = engine
                .metadata(&ctx(), &source, Some(&SnapshotRef::Id(snapshot)))
                .unwrap();
            assert_eq!(described.rows, Some(count), "snapshot {snapshot}");
            assert_eq!(described.snapshot, Some(snapshot.to_string()));
            assert_eq!(described.format, "ducklake");
        }
        let first = history[0][0].as_i64().unwrap();
        let err = engine
            .metadata(&ctx(), &source, Some(&SnapshotRef::Id(first - 1)))
            .err()
            .unwrap()
            .to_string();
        assert!(err.contains("has no table at snapshot"), "{err}");

        // Now is the newest snapshot.
        let now = engine.metadata(&ctx(), &source, None).unwrap();
        assert_eq!(
            now.snapshot,
            Some(lake.expected["snapshot"].as_i64().unwrap().to_string())
        );
        let at = SnapshotRef::parse("2999-01-01T00:00:00Z").unwrap();
        assert_eq!(
            engine
                .metadata(&ctx(), &source, Some(&at))
                .unwrap()
                .snapshot,
            now.snapshot
        );
        let err = engine
            .metadata(
                &ctx(),
                &source,
                Some(&SnapshotRef::parse("2000-01-01T00:00:00Z").unwrap()),
            )
            .err()
            .unwrap()
            .to_string();
        assert!(err.contains("no snapshot at or before"), "{err}");
    }
}

/// The rows the catalog keeps as text read as the values DuckDB writes to Parquet: the same three
/// rows, inlined in one table and flushed in the other, read alike, one column of each type.
#[test]
fn inlined_rows_read_as_the_values_duckdb_writes_to_parquet() {
    for lake in Lake::all() {
        let (inlined_schema, inlined) = read_all(&lake, "catalog://lake/main/kinds_inlined");
        let (flushed_schema, flushed) = read_all(&lake, "catalog://lake/main/kinds_flushed");
        assert_eq!(inlined_schema, flushed_schema);
        assert_eq!(rows(&inlined), rows(&flushed));
        assert_eq!(rows(&inlined).len(), 7);

        // The types a DuckLake column maps to are the ones DuckDB writes, so the flushed rows are
        // DuckDB's own values, read with no cast. TIMESTAMP_S is written in microseconds and read
        // as seconds, which it holds whole.
        let file = std::fs::read_dir(lake.dir.join("data/main/kinds_flushed"))
            .unwrap()
            .map(|e| e.unwrap().path())
            .find(|p| p.extension().is_some_and(|x| x == "parquet"))
            .unwrap();
        let written = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(
            std::fs::File::open(file).unwrap(),
        )
        .unwrap()
        .schema()
        .clone();
        for field in flushed_schema.fields() {
            let file_type = written.field_with_name(field.name()).unwrap().data_type();
            if field.name() == "ts_s" {
                continue;
            }
            assert_eq!(field.data_type(), file_type, "{}", field.name());
        }
        let first = &rows(&flushed)[0];
        let names: Vec<_> = flushed_schema
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect();
        let value = |name: &str| first[names.iter().position(|n| n == name).unwrap()].clone();
        assert_eq!(value("dec").as_deref(), Some("12.34"));
        assert_eq!(value("s").as_deref(), Some("héllo, \"world\""));
        assert_eq!(value("u64").as_deref(), Some("64"));
        assert_eq!(
            value("tstz").as_deref(),
            Some("2024-01-02T03:04:05.123456Z")
        );
        assert_eq!(value("ts_s").as_deref(), Some("2024-01-02T03:04:05"));
    }
}

#[test]
fn a_table_with_no_rows_reads_as_its_columns() {
    for lake in Lake::all() {
        let engine = lake.engine();
        let schema = engine
            .schema(&ctx(), &table("catalog://lake/main/empty"))
            .unwrap();
        let names: Vec<_> = schema.columns.iter().map(|c| c.name.as_str()).collect();
        assert_eq!(names, ["a", "b"]);
        assert_eq!(schema.row_count, Some(0));
        let (_, batches) = read_all(&lake, "catalog://lake/main/empty");
        assert_eq!(rows(&batches).len(), 0);
    }
}

#[test]
fn a_partitioned_table_reads_every_partition() {
    for lake in Lake::all() {
        let (_, batches) = read_all(&lake, "catalog://lake/main/parts");
        let got = rows(&batches);
        assert_eq!(
            got.len() as u64,
            lake.expected["parts"]["count"].as_u64().unwrap()
        );
        let sum: i64 = got
            .iter()
            .map(|r| r[0].as_ref().unwrap().parse::<i64>().unwrap())
            .sum();
        assert_eq!(sum, lake.expected["parts"]["sum"].as_i64().unwrap());
        assert!(got
            .iter()
            .all(|r| matches!(r[1].as_deref(), Some("eu" | "us"))));
    }
}

/// A file DuckDB merged from two snapshots' files is read now, and refused at the older snapshot,
/// whose rows in it are told apart only row by row inside the file.
#[test]
fn a_merged_file_is_read_now_and_refused_at_an_older_snapshot() {
    for lake in Lake::all() {
        let (_, batches) = read_all(&lake, "catalog://lake/main/merged");
        assert_eq!(
            rows(&batches).len() as u64,
            lake.expected["merged"]["count"].as_u64().unwrap()
        );
        let before = lake.expected["merged"]["before"].as_i64().unwrap();
        let err = lake
            .engine()
            .metadata(
                &ctx(),
                &table("catalog://lake/main/merged"),
                Some(&SnapshotRef::Id(before)),
            )
            .err()
            .unwrap()
            .to_string();
        assert!(err.contains("holds rows of snapshots up to"), "{err}");
    }
}

/// The SQL engine reads a DuckLake table as it reads any catalog's.
#[cfg(feature = "sql")]
#[test]
fn sql_reads_a_ducklake_table() {
    let lake = Lake::sqlite();
    let engine = lakeleto::engine::sql::DataFusionEngine::new().with_catalogs(lake.catalogs());
    let tables = [lakeleto::engine::NamedSource {
        name: "orders".to_string(),
        source: table("catalog://lake/main/orders"),
    }];
    let out = engine
        .query(
            &ctx(),
            "SELECT count(*) AS n FROM orders WHERE qty = 7",
            &tables,
        )
        .unwrap();
    let want = lake.expected["orders"]["rows"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|r| r[3] == 7)
        .count();
    assert_eq!(rows(&out.batches), [[Some(want.to_string())]]);
}

/// A DuckLake table's checksum by its files, those with rows in the catalog itself among them, is
/// that of a reading of every row.
#[cfg(feature = "sql")]
#[test]
fn a_ducklake_tables_checksum_is_kept_by_file() {
    use lakeleto::checksum::{checksum, checksum_since};
    let lake = Lake::sqlite();
    let sql = lakeleto::engine::sql::DataFusionEngine::new().with_catalogs(lake.catalogs());
    let sql = Arc::new(sql);
    let engines = lakeleto::EngineRegistry::new(sql.clone()).with_sql(sql);
    let mut digested = 0;
    for name in lake.expected.as_object().unwrap().keys() {
        let source = table(&format!("catalog://lake/main/{name}"));
        // Nested columns have no digest.
        let Ok(want) = checksum(&ctx(), &engines, &source, &[]) else {
            continue;
        };
        digested += 1;
        let (mut first, state) = checksum_since(&ctx(), &engines, &source, &[], None).unwrap();
        let files = first.files.take().unwrap();
        assert_eq!((first, files.read), (want.clone(), files.total), "{name}");
        let (mut then, _) = checksum_since(&ctx(), &engines, &source, &[], Some(&state)).unwrap();
        assert_eq!(then.files.take().unwrap().read, 0, "{name}");
        assert_eq!(then, want, "{name}");
    }
    assert!(digested > 2, "{digested}");
}

/// A lake recorded with a relative data path names no place on its own: DuckDB resolves it
/// against the directory it runs in. It is read only with `data-path` set.
#[test]
fn a_relative_data_path_is_read_only_with_data_path_set() {
    let lake = Lake::sqlite();
    let mut config = CatalogConfig::new("lake")
        .unwrap()
        .with("type", "ducklake")
        .with(
            "metadata",
            format!("sqlite://{}", lake.dir.join("metadata.sqlite").display()),
        );
    let unset = Lake {
        _copy: None,
        dir: lake.dir.clone(),
        config: config.clone(),
        expected: Json::Null,
    };
    let err = unset
        .engine()
        .preview(&ctx(), &table("catalog://lake/main/orders"), 1)
        .err()
        .unwrap()
        .to_string();
    assert!(
        err.contains("`data/` is relative") && err.contains("`data-path`"),
        "{err}"
    );
    config = config.with("data-path", lake.dir.join("data").display().to_string());
    let set = Lake { config, ..unset };
    assert!(set
        .engine()
        .preview(&ctx(), &table("catalog://lake/main/orders"), 1)
        .is_ok());
}

/// What the reader refuses rather than reads wrongly, each found in the catalog.
#[test]
fn a_lake_it_cannot_read_rightly_is_refused() {
    for (edit, reference, says) in [
        (
            "UPDATE ducklake_metadata SET value = '0.3' WHERE key = 'version'",
            "catalog://lake/main/orders",
            "the lake is DuckLake format 0.3, and this release reads 1.1",
        ),
        (
            "UPDATE ducklake_metadata SET value = 'true' WHERE key = 'encrypted'",
            "catalog://lake/main/orders",
            "the lake's files are encrypted",
        ),
        (
            "UPDATE ducklake_data_file SET path = '../../outside.parquet' WHERE table_id = \
             (SELECT table_id FROM ducklake_table WHERE table_name = 'parts')",
            "catalog://lake/main/parts",
            "is not one under the lake's data path",
        ),
        (
            "UPDATE ducklake_data_file SET path_is_relative = 0, path = '/etc/outside.parquet' \
             WHERE table_id = (SELECT table_id FROM ducklake_table WHERE table_name = 'parts')",
            "catalog://lake/main/parts",
            "is outside the lake's data path",
        ),
        (
            "UPDATE ducklake_data_file SET mapping_id = 1 WHERE table_id = \
             (SELECT table_id FROM ducklake_table WHERE table_name = 'parts')",
            "catalog://lake/main/parts",
            "maps its columns by name",
        ),
        (
            "UPDATE ducklake_data_file SET file_format = 'orc' WHERE table_id = \
             (SELECT table_id FROM ducklake_table WHERE table_name = 'parts')",
            "catalog://lake/main/parts",
            "is orc, and Lakeleto reads Parquet data files",
        ),
        (
            "UPDATE ducklake_column SET column_type = 'interval' WHERE column_name = 'b' AND \
             table_id = (SELECT table_id FROM ducklake_table WHERE table_name = 'empty')",
            "catalog://lake/main/empty",
            "is `interval`, a type Lakeleto does not read",
        ),
        (
            "UPDATE ducklake_column SET parent_column = 1 WHERE column_name = 'b' AND \
             table_id = (SELECT table_id FROM ducklake_table WHERE table_name = 'empty')",
            "catalog://lake/main/empty",
            "is nested",
        ),
        (
            "UPDATE ducklake_inlined_data_tables SET table_name = 'ducklake_metadata' WHERE \
             table_id = (SELECT table_id FROM ducklake_table WHERE table_name = 'kinds_inlined')",
            "catalog://lake/main/kinds_inlined",
            "not the name DuckLake gives one",
        ),
    ] {
        let lake = Lake::sqlite();
        lake.edit(edit);
        let err = lake
            .engine()
            .preview(&ctx(), &table(reference), 10)
            .err()
            .unwrap()
            .to_string();
        assert!(err.contains(says), "{edit}: {err}");
    }
}

#[test]
fn a_name_the_lake_does_not_hold_is_not_found() {
    let lake = Lake::sqlite();
    let engine = lake.engine();
    for (reference, says) in [
        (
            "catalog://lake/main/nope",
            "catalog `lake` has no table `main.nope`",
        ),
        (
            "catalog://lake/sales/gone",
            "catalog `lake` has no table `sales.gone`",
        ),
        ("catalog://lake/main/orders/x", "one level deep"),
    ] {
        let err = engine
            .preview(&ctx(), &table(reference), 1)
            .err()
            .unwrap()
            .to_string();
        assert!(err.contains(says), "{reference}: {err}");
    }
}

/// A catalog whose database cannot be opened fails its own references, and no other catalog's.
#[test]
fn a_lake_that_cannot_be_opened_fails_only_its_own_references() {
    let lake = Lake::sqlite();
    let missing = CatalogConfig::new("gone")
        .unwrap()
        .with("type", "ducklake")
        .with("metadata", "sqlite:///nonexistent/metadata.sqlite");
    let catalogs = Arc::new(Catalogs::from_configs([lake.config.clone(), missing]).unwrap());
    let engine = LocalReaderEngine::default().with_catalogs(catalogs);
    assert!(engine
        .preview(&ctx(), &table("catalog://lake/main/orders"), 1)
        .is_ok());
    let err = engine
        .preview(&ctx(), &table("catalog://gone/main/orders"), 1)
        .err()
        .unwrap()
        .to_string();
    assert!(err.contains("catalog `gone`"), "{err}");
}

/// A file DuckDB rewrote without its deleted rows keeps the row ids those rows had (10-19 at
/// places 0-9), and a row of it deleted in the catalog afterwards is recorded by its place in the
/// file. Read as DuckDB reads it.
#[test]
fn a_file_rewritten_without_its_deleted_rows_reads_as_duckdb_reads_it() {
    for lake in Lake::all() {
        let (_, batches) = read_all(&lake, "catalog://lake/main/rewritten");
        let got: Vec<i64> = rows(&batches)
            .iter()
            .map(|r| r[0].as_ref().unwrap().parse().unwrap())
            .collect();
        let want: Vec<i64> = lake.expected["rewritten"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v.as_i64().unwrap())
            .collect();
        let mut got = got;
        got.sort_unstable();
        assert_eq!(got, want);
    }
}

/// A filter on a column added with a default finds the rows written before it, which hold the
/// default only as the reader fills it in: `defaults` has no deleted rows, so the filtered read
/// takes the path that prunes files and row groups by their statistics.
#[test]
fn a_filter_on_a_column_added_with_a_default_finds_the_older_rows() {
    use lakeleto::engine::{FilterOp, FilterSpec, ScanSpec};
    for lake in Lake::all() {
        let spec = ScanSpec {
            limit: 1_000,
            filters: vec![FilterSpec {
                column: "qty".to_string(),
                op: FilterOp::Eq,
                value: "7".to_string(),
            }],
            ..Default::default()
        };
        let scanned = lake
            .engine()
            .scan(&ctx(), &table("catalog://lake/main/defaults"), &spec)
            .unwrap();
        let want = lake.expected["defaults"]["qty_7"].as_u64().unwrap() as usize;
        assert_eq!(scanned.matched_rows, want);
        assert_eq!(rows(&scanned.batch.batches).len(), want);
    }
}

/// A DuckLake widens a column in more ways than Iceberg does, an integer to a `double` among them;
/// the files written before have the old type, and are read in the new one.
#[test]
fn a_column_the_lake_widened_reads_in_its_new_type() {
    let of = "column_name = 'qty' AND table_id = \
              (SELECT table_id FROM ducklake_table WHERE table_name = 'defaults')";
    let shown = |lake: &Lake| {
        let (schema, batches) = read_all(lake, "catalog://lake/main/defaults");
        (schema.field(1).data_type().clone(), rows(&batches))
    };
    let lake = Lake::sqlite();
    let (_, before) = shown(&lake);
    assert_eq!(before.len(), 60);
    for (ty, arrow, after) in [
        ("int64", arrow_schema::DataType::Int64, ""),
        ("float64", arrow_schema::DataType::Float64, ".0"),
    ] {
        lake.edit(&format!(
            "UPDATE ducklake_column SET column_type = '{ty}' WHERE {of}"
        ));
        let mut want = before.clone();
        for row in &mut want {
            row[1].as_mut().unwrap().push_str(after);
        }
        assert_eq!(shown(&lake), (arrow, want), "{ty}");
    }
}

/// A lake whose data is in an object store is read there, delete files included, with the storage
/// keys configured for the catalog; with none and `storage-fallback = "none"`, it is refused.
#[test]
fn a_lake_in_an_object_store_is_read_with_the_catalogs_keys() {
    let s3 = FakeS3::start();
    let lake = Lake::sqlite();
    let data = lake.dir.join("data");
    let mut keys = Vec::new();
    put_dir(&s3, &data, &data, &mut keys);
    assert!(keys.iter().any(|k| k.ends_with("-delete.parquet")));
    let endpoint = s3.endpoint();
    let db = format!("sqlite://{}", lake.dir.join("metadata.sqlite").display());
    let in_store = |extra: &[(&str, &str)]| {
        let mut config = CatalogConfig::new("lake")
            .unwrap()
            .with("type", "ducklake")
            .with("metadata", db.clone())
            .with("data-path", "s3://bucket/lake/")
            .with("s3.endpoint", endpoint.clone())
            .with("s3.region", "us-east-1")
            .with("s3.path-style-access", "true");
        for (k, v) in extra {
            config = config.with(k, *v);
        }
        LocalReaderEngine::default()
            .with_catalogs(Arc::new(Catalogs::from_configs([config]).unwrap()))
    };

    let engine = in_store(&[
        ("s3.access-key-id", "CONFIGURED"),
        ("s3.secret-access-key", "configured-secret"),
    ]);
    let orders = table("catalog://lake/main/orders");
    let schema = engine.schema(&ctx(), &orders).unwrap();
    assert_eq!(schema.credentials.as_deref(), Some("catalog"));
    let batch = engine.preview(&ctx(), &orders, 100_000).unwrap();
    let mut ids: Vec<i64> = rows(&batch.batches)
        .iter()
        .map(|r| r[0].as_ref().unwrap().parse().unwrap())
        .collect();
    ids.sort_unstable();
    let want: Vec<i64> = lake.expected["orders"]["rows"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r[0].as_i64().unwrap())
        .collect();
    assert_eq!(ids, want);
    let requests = s3.requests();
    assert!(
        requests.iter().any(|r| r.contains("-delete.parquet")),
        "the delete file is read from the store: {requests:?}"
    );
    assert!(
        s3.signers().iter().all(|k| k == "CONFIGURED"),
        "{:?}",
        s3.signers()
    );

    let err = in_store(&[("storage-fallback", "none")])
        .preview(&ctx(), &orders, 1)
        .err()
        .unwrap();
    assert!(
        matches!(err, lakeleto::EngineError::Forbidden(_))
            && err.to_string().contains("has no storage keys configured"),
        "{err}"
    );
}

fn put_dir(s3: &FakeS3, root: &Path, dir: &Path, keys: &mut Vec<String>) {
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            put_dir(s3, root, &path, keys);
        } else {
            let rel = path
                .strip_prefix(root)
                .unwrap()
                .to_string_lossy()
                .replace('\\', "/");
            let key = format!("lake/{rel}");
            s3.put(&key, std::fs::read(&path).unwrap());
            keys.push(key);
        }
    }
}

/// A catalog's table may be named with the format a read reports for it: `ducklake` agrees with a
/// catalog reference as `iceberg` does, and another format is still refused.
#[test]
fn a_catalog_reference_takes_the_format_its_reads_report() {
    assert!(Source::resolve("catalog://lake/main/orders", Some("ducklake")).is_ok());
    assert!(Source::resolve("catalog://lake/main/orders", Some("DuckLake")).is_ok());
    let err = Source::resolve("catalog://lake/main/orders", Some("csv"))
        .err()
        .unwrap()
        .to_string();
    assert!(err.contains("drop `--format csv`"), "{err}");
    // A path is not a catalog's, and `ducklake` names no file format.
    assert!(Source::resolve("/data/orders.parquet", Some("ducklake")).is_err());
}

/// A check of a DuckLake table whose catalog is a SQLite file is sent as a run on the table's
/// data, with the catalog named as Lakeleto names it: the file's path, which says where this
/// machine keeps it and names nothing a reader of the run can reach, is in no event.
#[cfg(feature = "openlineage")]
#[test]
fn a_ducklake_tables_run_never_names_its_sqlite_file() {
    #[path = "support/openlineage.rs"]
    mod openlineage;
    use openlineage::*;

    let lake = Lake::sqlite();
    let home = tempfile::tempdir().unwrap();
    let slash = |p: PathBuf| p.display().to_string().replace('\\', "/");
    std::fs::write(
        home.path().join("catalogs.toml"),
        format!(
            "[catalog.lake]\ntype = \"ducklake\"\nmetadata = \"sqlite://{}\"\ndata-path = \"{}\"\n",
            slash(lake.dir.join("metadata.sqlite")),
            slash(lake.dir.join("data")),
        ),
    )
    .unwrap();
    let (url, rx) = endpoint(200);
    let out = std::process::Command::new(env!("CARGO_BIN_EXE_lakeleto"))
        .args([
            "--openlineage",
            &format!("{url}/lineage"),
            "check",
            "catalog://lake/main/orders",
            "--max-age",
            "100000d",
        ])
        .env("LAKELETO_HOME", home.path())
        .env_remove("OPENLINEAGE_URL")
        .env_remove("LAKELETO_REMOTE_URL")
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&out.stdout);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        matches!(out.status.code(), Some(0 | 1 | 3)),
        "{stdout}{stderr}"
    );
    let received = sent(&rx, 2);
    for request in &received {
        let body = String::from_utf8_lossy(&request.body);
        assert!(!body.contains("metadata.sqlite"), "{body}");
        assert!(!body.contains("sqlite:"), "{body}");
    }
    let events: Vec<Json> = received.iter().map(Received::json).collect();
    assert_run(
        &events,
        if cfg!(feature = "sql") {
            "COMPLETE"
        } else {
            "FAIL"
        },
    );
    for event in &events {
        let input = &event["inputs"][0];
        assert_eq!(
            input["facets"]["symlinks"]["identifiers"],
            serde_json::json!([{ "namespace": "catalog://lake", "name": "main.orders", "type": "TABLE" }])
        );
        let facet = &input["facets"]["catalog"];
        assert_eq!(facet["framework"], "ducklake");
        assert_eq!(facet["type"], "ducklake");
        assert_eq!(facet["name"], "lake");
        assert!(facet.get("metadataUri").is_none(), "{facet}");
    }
}

/// A DuckLake catalog's Postgres named by a host (`localhost` too: a resolver decides where a
/// name goes) is reached over TLS only. A server that offers none is sent the request for it and
/// nothing more: not the login, which a plaintext connection would carry.
#[cfg(feature = "postgres")]
#[test]
fn a_postgres_catalog_off_this_machine_is_reached_over_tls_only() {
    use std::io::{Read, Write};
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::{Duration, Instant};

    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    listener.set_nonblocking(true).unwrap();
    // Set once the read has failed: a client that never connected (refused before it tried, or
    // reaching another address) is reported with its own error, not after a deadline.
    let read_done = Arc::new(AtomicBool::new(false));
    let done = read_done.clone();
    let server = std::thread::spawn(move || {
        let deadline = Instant::now() + Duration::from_secs(20);
        let mut stream = loop {
            // Read before trying: a connection made just before the read failed is still taken.
            let finished = done.load(Ordering::SeqCst);
            match listener.accept() {
                Ok((stream, _)) => break stream,
                Err(_) if finished || Instant::now() >= deadline => return None,
                Err(_) => std::thread::sleep(Duration::from_millis(20)),
            }
        };
        stream.set_nonblocking(false).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(3)))
            .unwrap();
        let mut request = [0u8; 8];
        stream.read_exact(&mut request).unwrap();
        // No TLS here.
        stream.write_all(b"N").unwrap();
        // What a client that goes on in plaintext sends next: its startup message, with the user.
        let mut rest = Vec::new();
        let _ = stream.read_to_end(&mut rest);
        Some((request, rest))
    });
    let config = CatalogConfig::new("pg")
        .unwrap()
        .with("type", "ducklake")
        .with(
            "metadata",
            format!("postgres://reader:hunter2@localhost:{port}/lake"),
        );
    let engine = LocalReaderEngine::default()
        .with_catalogs(Arc::new(Catalogs::from_configs([config]).unwrap()));
    let err = engine
        .schema(&ctx(), &table("catalog://pg/main/orders"))
        .err()
        .unwrap()
        .to_string();
    read_done.store(true, Ordering::SeqCst);
    let Some((request, rest)) = server.join().unwrap() else {
        panic!(
            "the read never reached the server, or it timed out (is `PGSSLMODE` or `PGHOSTADDR` \
             set?): {err}"
        );
    };
    // An SSLRequest: length 8, code 80877103.
    assert_eq!(request, [0, 0, 0, 8, 4, 210, 22, 47]);
    assert!(
        rest.is_empty(),
        "sent after TLS was refused: {:?}",
        String::from_utf8_lossy(&rest)
    );
    assert!(err.contains("TLS"), "{err}");
    assert!(!err.contains("hunter2"), "{err}");
}
