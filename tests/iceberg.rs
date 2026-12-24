//! End-to-end test for the self-contained Iceberg reader (`--features iceberg`).
//!
//! Synthesizes a minimal v2 Iceberg table on disk — a Parquet data file, an Avro manifest +
//! manifest-list pointing at it, and a `metadata.json` / `version-hint.text` — then reads it
//! back through the engine (detect → schema → preview → windowed scan). No external tools.
#![cfg(feature = "iceberg")]

use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use apache_avro::types::Value;
use apache_avro::{Codec, Schema, Writer};
use arrow_array::{
    Array, ArrayRef, Float64Array, Int32Array, Int64Array, RecordBatch, StringArray,
};
use arrow_schema::{DataType, Field, Schema as ArrowSchema};
use parquet::arrow::ArrowWriter;

use lakeleto::engine::{Engine, FilterOp, FilterSpec, ScanSpec};
use lakeleto::RequestContext;
use lakeleto::{Format, LocalReaderEngine, Source};

const MANIFEST_LIST_SCHEMA: &str = r#"{"type":"record","name":"manifest_file","fields":[
  {"name":"manifest_path","type":"string"},{"name":"content","type":"int"}]}"#;

const MANIFEST_SCHEMA: &str = r#"{"type":"record","name":"manifest_entry","fields":[
  {"name":"status","type":"int"},
  {"name":"data_file","type":{"type":"record","name":"r129","fields":[
    {"name":"content","type":"int"},
    {"name":"file_path","type":"string"},
    {"name":"file_format","type":"string"}]}}]}"#;

/// A manifest schema carrying the entry `sequence_number` and the data_file `equality_ids`
/// (used by the equality-delete test to exercise sequence-number semantics).
const MANIFEST_EQ_SCHEMA: &str = r#"{"type":"record","name":"manifest_entry","fields":[
  {"name":"status","type":"int"},
  {"name":"sequence_number","type":["null","long"]},
  {"name":"data_file","type":{"type":"record","name":"req","fields":[
    {"name":"content","type":"int"},
    {"name":"file_path","type":"string"},
    {"name":"file_format","type":"string"},
    {"name":"equality_ids","type":["null",{"type":"array","items":"int"}]}]}}]}"#;

fn write_avro(path: &Path, schema_json: &str, records: Vec<Value>) {
    write_avro_codec(path, schema_json, records, Codec::Null);
}

/// Write an Avro container file with an explicit codec (Snappy/Zstandard exercise the
/// compressed-manifest reader path).
fn write_avro_codec(path: &Path, schema_json: &str, records: Vec<Value>, codec: Codec) {
    let schema = Schema::parse_str(schema_json).unwrap();
    let mut w = Writer::with_codec(&schema, Vec::new(), codec);
    for r in records {
        w.append(r).unwrap();
    }
    fs::write(path, w.into_inner().unwrap()).unwrap();
}

/// Write a Parquet file with the two-column (`id` Int64, `name` Utf8) schema.
fn write_data_parquet(path: &Path, ids: Vec<i64>, names: Vec<&str>) {
    let schema = Arc::new(ArrowSchema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8, false),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from(ids)) as ArrayRef,
            Arc::new(StringArray::from(names)) as ArrayRef,
        ],
    )
    .unwrap();
    let mut w = ArrowWriter::try_new(fs::File::create(path).unwrap(), schema, None).unwrap();
    w.write(&batch).unwrap();
    w.close().unwrap();
}

/// An Arrow field carrying an Iceberg `PARQUET:field_id` (so ArrowWriter stamps the id and the
/// reader can match columns by id across schema evolution).
fn id_field(name: &str, dt: DataType, nullable: bool, id: i32) -> Field {
    Field::new(name, dt, nullable).with_metadata(HashMap::from([(
        "PARQUET:field_id".to_string(),
        id.to_string(),
    )]))
}

/// Write a Parquet file from an explicit (field-id'd) schema + columns.
fn write_parquet(path: &Path, fields: Vec<Field>, cols: Vec<ArrayRef>) {
    let schema = Arc::new(ArrowSchema::new(fields));
    let batch = RecordBatch::try_new(schema.clone(), cols).unwrap();
    let mut w = ArrowWriter::try_new(fs::File::create(path).unwrap(), schema, None).unwrap();
    w.write(&batch).unwrap();
    w.close().unwrap();
}

/// Write an Iceberg positional-delete Parquet (`file_path` Utf8, `pos` Int64).
fn write_positional_delete(path: &Path, referenced: &Path, positions: Vec<i64>) {
    let schema = Arc::new(ArrowSchema::new(vec![
        Field::new("file_path", DataType::Utf8, false),
        Field::new("pos", DataType::Int64, false),
    ]));
    let n = positions.len();
    let paths = StringArray::from(vec![referenced.display().to_string(); n]);
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(paths) as ArrayRef,
            Arc::new(Int64Array::from(positions)) as ArrayRef,
        ],
    )
    .unwrap();
    let mut w = ArrowWriter::try_new(fs::File::create(path).unwrap(), schema, None).unwrap();
    w.write(&batch).unwrap();
    w.close().unwrap();
}

/// Build a minimal Iceberg table under `dir` with 3 rows; return the table dir.
fn build_table(dir: &Path) -> std::path::PathBuf {
    let tbl = dir.join("tbl");
    let meta = tbl.join("metadata");
    let data = tbl.join("data");
    fs::create_dir_all(&meta).unwrap();
    fs::create_dir_all(&data).unwrap();

    // data-1.parquet: id Int64, name Utf8
    let data_parquet = data.join("data-1.parquet");
    let id = Int64Array::from(vec![1_i64, 2, 3]);
    let name = StringArray::from(vec!["ada", "grace", "linus"]);
    let schema = Arc::new(ArrowSchema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8, false),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![Arc::new(id) as ArrayRef, Arc::new(name) as ArrayRef],
    )
    .unwrap();
    let f = fs::File::create(&data_parquet).unwrap();
    let mut w = ArrowWriter::try_new(f, schema, None).unwrap();
    w.write(&batch).unwrap();
    w.close().unwrap();

    // manifest-1.avro → the data file
    let manifest = meta.join("manifest-1.avro");
    write_avro(
        &manifest,
        MANIFEST_SCHEMA,
        vec![Value::Record(vec![
            ("status".into(), Value::Int(1)),
            (
                "data_file".into(),
                Value::Record(vec![
                    ("content".into(), Value::Int(0)),
                    (
                        "file_path".into(),
                        Value::String(data_parquet.display().to_string()),
                    ),
                    ("file_format".into(), Value::String("PARQUET".into())),
                ]),
            ),
        ])],
    );

    // snap-1.avro (manifest-list) → the manifest
    let snap = meta.join("snap-1.avro");
    write_avro(
        &snap,
        MANIFEST_LIST_SCHEMA,
        vec![Value::Record(vec![
            (
                "manifest_path".into(),
                Value::String(manifest.display().to_string()),
            ),
            ("content".into(), Value::Int(0)),
        ])],
    );

    // metadata.json + version-hint.text
    let metadata = serde_json::json!({
        "format-version": 2,
        "table-uuid": "00000000-0000-0000-0000-000000000000",
        "location": tbl.display().to_string(),
        "current-snapshot-id": 1,
        "snapshots": [ { "snapshot-id": 1, "manifest-list": snap.display().to_string() } ]
    });
    fs::write(
        meta.join("v1.metadata.json"),
        serde_json::to_vec_pretty(&metadata).unwrap(),
    )
    .unwrap();
    fs::write(meta.join("version-hint.text"), "1").unwrap();

    tbl
}

#[test]
fn plan_with_root_confines_files_to_root() {
    let dir = tempfile::tempdir().unwrap();
    let tbl = build_table(dir.path());
    let root = std::fs::canonicalize(&tbl).unwrap();

    // Root = the table dir → every file it reads (metadata, manifests, data) is inside → Ok.
    assert!(lakeleto::iceberg::plan_with_root(&tbl, Some(root.as_path())).is_ok());
    // No root → unconfined (the engine's own call path) → Ok.
    assert!(lakeleto::iceberg::plan_with_root(&tbl, None).is_ok());

    // Root = an unrelated dir → the table's files all sit outside it → refused before any read.
    let other = tempfile::tempdir().unwrap();
    let other_root = std::fs::canonicalize(other.path()).unwrap();
    let err = lakeleto::iceberg::plan_with_root(&tbl, Some(other_root.as_path())).unwrap_err();
    assert!(
        matches!(err, lakeleto::error::EngineError::Forbidden(_)),
        "expected Forbidden, got: {err:?}"
    );
}

#[test]
fn the_root_check_refuses_an_iceberg_table_whose_metadata_names_files_outside_the_root() {
    // The table dir is inside the root, so the entry check passes; the escape is in its metadata,
    // which names a manifest list by an absolute path outside the root. `confine::members` has to
    // re-plan the table with the root to see it.
    let other = tempfile::tempdir().unwrap();
    let tbl = build_table(other.path());
    let root_dir = tempfile::tempdir().unwrap();
    let root = std::fs::canonicalize(root_dir.path()).unwrap();
    let escaping = root.join("escaping");
    fs::create_dir_all(escaping.join("metadata")).unwrap();
    for name in ["v1.metadata.json", "version-hint.text"] {
        fs::copy(
            tbl.join("metadata").join(name),
            escaping.join("metadata").join(name),
        )
        .unwrap();
    }
    let source = Source::detect(&escaping).unwrap();
    assert_eq!(source.format, Format::Iceberg);
    let err = lakeleto::confine::members(Some(&root), &source).unwrap_err();
    assert!(
        matches!(err, lakeleto::error::EngineError::Forbidden(_)),
        "expected Forbidden, got: {err:?}"
    );

    // Control: the table under a root that holds all its files passes.
    let whole = std::fs::canonicalize(other.path()).unwrap();
    let source = Source::detect(&tbl).unwrap();
    assert!(lakeleto::confine::members(Some(&whole), &source).is_ok());
}

#[test]
fn plan_with_root_preserves_positional_delete_matching() {
    // A table WITH positional deletes: under confinement the guard canonicalizes both the data
    // files and the delete-referenced paths, so deletes must still associate with their file (this
    // also exercises the positional-delete guard path, not just data files).
    let dir = tempfile::tempdir().unwrap();
    let tbl = build_table_with_deletes(dir.path());
    let root = std::fs::canonicalize(&tbl).unwrap();

    // Per-file delete sets keyed by the *canonicalized* path, so the confined plan's canonical
    // keys line up with the unconfined plan's raw keys. Comparing the full maps (not just the
    // summed count) proves deletes land on the *right* file — a swap between files that kept the
    // same grand total would still fail here.
    use std::collections::{BTreeMap, BTreeSet};
    use std::path::PathBuf;
    let deletes_by_path = |p: &lakeleto::iceberg::TablePlan| -> BTreeMap<PathBuf, BTreeSet<i64>> {
        p.files
            .iter()
            .map(|f| {
                let key = std::fs::canonicalize(&f.path).unwrap_or_else(|_| f.path.clone());
                (key, f.deletes.clone())
            })
            .collect()
    };
    let unconfined = deletes_by_path(&lakeleto::iceberg::plan(&tbl).unwrap());
    let confined =
        deletes_by_path(&lakeleto::iceberg::plan_with_root(&tbl, Some(root.as_path())).unwrap());

    assert!(
        unconfined.values().any(|d| !d.is_empty()),
        "fixture must carry positional deletes"
    );
    assert_eq!(
        confined, unconfined,
        "confinement (canonical keys) must not drop or misroute positional deletes"
    );
}

#[test]
fn reads_a_minimal_iceberg_table() {
    let dir = tempfile::tempdir().unwrap();
    let tbl = build_table(dir.path());

    let source = Source::detect(&tbl).unwrap();
    assert_eq!(
        source.format,
        Format::Iceberg,
        "dir with metadata/ → Iceberg"
    );

    let engine = LocalReaderEngine::default();

    let schema = engine.schema(&RequestContext::detached(), &source).unwrap();
    assert_eq!(schema.row_count, Some(3), "sum of data-file footers");
    let cols: Vec<&str> = schema.columns.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(cols, vec!["id", "name"]);

    let preview = engine
        .preview(&RequestContext::detached(), &source, 2)
        .unwrap();
    assert_eq!(preview.num_rows(), 2);
    let ids = preview.batches[0]
        .column_by_name("id")
        .unwrap()
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!(ids.value(0), 1);
}

/// When a table last changed is its current snapshot's `timestamp-ms` — from the metadata, never a
/// file's modification time — or, for a table with no snapshot, the metadata's `last-updated-ms`.
#[test]
fn a_plan_says_when_the_table_last_changed_from_its_metadata() {
    let dir = tempfile::tempdir().unwrap();
    let tbl = build_table(dir.path());
    let metadata_path = tbl.join("metadata").join("v1.metadata.json");
    let mut metadata: serde_json::Value =
        serde_json::from_slice(&fs::read(&metadata_path).unwrap()).unwrap();
    assert_eq!(lakeleto::iceberg::plan(&tbl).unwrap().committed_ms, None);

    metadata["last-updated-ms"] = serde_json::json!(1_700_000_000_500_i64);
    fs::write(&metadata_path, serde_json::to_vec(&metadata).unwrap()).unwrap();
    assert_eq!(
        lakeleto::iceberg::plan(&tbl).unwrap().committed_ms,
        Some(1_700_000_000_500),
        "no snapshot time: the metadata's"
    );

    metadata["snapshots"][0]["timestamp-ms"] = serde_json::json!(1_700_000_000_000_i64);
    fs::write(&metadata_path, serde_json::to_vec(&metadata).unwrap()).unwrap();
    assert_eq!(
        lakeleto::iceberg::plan(&tbl).unwrap().committed_ms,
        Some(1_700_000_000_000),
        "the current snapshot's"
    );

    metadata["current-snapshot-id"] = serde_json::json!(-1);
    fs::write(&metadata_path, serde_json::to_vec(&metadata).unwrap()).unwrap();
    assert_eq!(
        lakeleto::iceberg::plan(&tbl).unwrap().committed_ms,
        Some(1_700_000_000_500),
        "an empty table: the metadata's"
    );
}

#[test]
fn iceberg_windowed_scan_offsets() {
    use lakeleto::engine::ScanSpec;
    let dir = tempfile::tempdir().unwrap();
    let tbl = build_table(dir.path());
    let source = Source::detect(&tbl).unwrap();

    let res = LocalReaderEngine::default()
        .scan(
            &RequestContext::detached(),
            &source,
            &ScanSpec {
                offset: 1,
                limit: 5,
                sort: None,
                filters: vec![],
                projection: None,
            },
        )
        .unwrap();
    assert_eq!(res.batch.num_rows(), 2, "3 rows, offset 1 → 2 remain");
    let ids = res.batch.batches[0]
        .column_by_name("id")
        .unwrap()
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!(ids.value(0), 2, "offset 1 skips id=1");
}

/// Build a v2 table with a merge-on-read **positional delete** file, with all Avro manifests
/// **snappy-compressed** (so this also covers the compressed-manifest reader path). 4 rows;
/// physical position 1 (id=2, "grace") is deleted → 3 live rows [1, 3, 4].
fn build_table_with_deletes(dir: &Path) -> std::path::PathBuf {
    let tbl = dir.join("tbl");
    let meta = tbl.join("metadata");
    let data = tbl.join("data");
    fs::create_dir_all(&meta).unwrap();
    fs::create_dir_all(&data).unwrap();

    let data_parquet = data.join("data-1.parquet");
    write_data_parquet(
        &data_parquet,
        vec![1, 2, 3, 4],
        vec!["ada", "grace", "linus", "ken"],
    );

    // positional delete file: delete physical position 1 of data-1.parquet.
    let delete_parquet = data.join("delete-1.parquet");
    write_positional_delete(&delete_parquet, &data_parquet, vec![1]);

    // data manifest → the data file (content 0); snappy-compressed.
    let manifest = meta.join("manifest-1.avro");
    write_avro_codec(
        &manifest,
        MANIFEST_SCHEMA,
        vec![Value::Record(vec![
            ("status".into(), Value::Int(1)),
            (
                "data_file".into(),
                Value::Record(vec![
                    ("content".into(), Value::Int(0)),
                    (
                        "file_path".into(),
                        Value::String(data_parquet.display().to_string()),
                    ),
                    ("file_format".into(), Value::String("PARQUET".into())),
                ]),
            ),
        ])],
        Codec::Snappy,
    );

    // delete manifest → the positional-delete file (content 1); snappy-compressed.
    let delete_manifest = meta.join("delete-manifest-1.avro");
    write_avro_codec(
        &delete_manifest,
        MANIFEST_SCHEMA,
        vec![Value::Record(vec![
            ("status".into(), Value::Int(1)),
            (
                "data_file".into(),
                Value::Record(vec![
                    ("content".into(), Value::Int(1)),
                    (
                        "file_path".into(),
                        Value::String(delete_parquet.display().to_string()),
                    ),
                    ("file_format".into(), Value::String("PARQUET".into())),
                ]),
            ),
        ])],
        Codec::Snappy,
    );

    // manifest-list → both manifests, tagged data(0) / deletes(1); snappy-compressed.
    let snap = meta.join("snap-1.avro");
    write_avro_codec(
        &snap,
        MANIFEST_LIST_SCHEMA,
        vec![
            Value::Record(vec![
                (
                    "manifest_path".into(),
                    Value::String(manifest.display().to_string()),
                ),
                ("content".into(), Value::Int(0)),
            ]),
            Value::Record(vec![
                (
                    "manifest_path".into(),
                    Value::String(delete_manifest.display().to_string()),
                ),
                ("content".into(), Value::Int(1)),
            ]),
        ],
        Codec::Snappy,
    );

    let metadata = serde_json::json!({
        "format-version": 2,
        "table-uuid": "00000000-0000-0000-0000-000000000000",
        "location": tbl.display().to_string(),
        "current-snapshot-id": 1,
        "snapshots": [ { "snapshot-id": 1, "manifest-list": snap.display().to_string() } ]
    });
    fs::write(
        meta.join("v1.metadata.json"),
        serde_json::to_vec_pretty(&metadata).unwrap(),
    )
    .unwrap();
    fs::write(meta.join("version-hint.text"), "1").unwrap();
    tbl
}

#[test]
fn applies_positional_deletes_over_compressed_manifests() {
    let dir = tempfile::tempdir().unwrap();
    let tbl = build_table_with_deletes(dir.path());
    let source = Source::detect(&tbl).unwrap();
    let engine = LocalReaderEngine::default();

    // row count reflects the delete: 4 physical − 1 deleted = 3 live.
    let schema = engine.schema(&RequestContext::detached(), &source).unwrap();
    assert_eq!(schema.row_count, Some(3), "4 rows − 1 positional delete");

    // preview skips the deleted physical position 1 (id=2 "grace").
    let preview = engine
        .preview(&RequestContext::detached(), &source, 10)
        .unwrap();
    let ids: Vec<i64> = preview
        .batches
        .iter()
        .flat_map(|b| {
            b.column_by_name("id")
                .unwrap()
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .values()
                .to_vec()
        })
        .collect();
    assert_eq!(ids, vec![1, 3, 4], "grace (pos 1) is deleted");
}

/// Build a table whose two data files were written under **different schemas**, matched by
/// field-id to the current schema `{1:id long, 2:name string, 3:score int}`. File A (older) has
/// field 1 physically `Int32` named `xid` and field 2 named `full_name`, with no `score` column
/// (added later); file B (current) has `id` Int64, `name` Utf8, `score` Int32. Exercises type
/// promotion (int→long), rename (by id), and add-column (null backfill).
fn build_evolved_table(dir: &Path) -> std::path::PathBuf {
    let tbl = dir.join("tbl");
    let meta = tbl.join("metadata");
    let data = tbl.join("data");
    fs::create_dir_all(&meta).unwrap();
    fs::create_dir_all(&data).unwrap();

    // file A — old schema: xid Int32 (id 1), full_name Utf8 (id 2). 2 rows.
    let file_a = data.join("data-a.parquet");
    write_parquet(
        &file_a,
        vec![
            id_field("xid", DataType::Int32, false, 1),
            id_field("full_name", DataType::Utf8, false, 2),
        ],
        vec![
            Arc::new(Int32Array::from(vec![1, 2])) as ArrayRef,
            Arc::new(StringArray::from(vec!["ada", "grace"])) as ArrayRef,
        ],
    );

    // file B — current schema: id Int64 (1), name Utf8 (2), score Int32 (3). 1 row.
    let file_b = data.join("data-b.parquet");
    write_parquet(
        &file_b,
        vec![
            id_field("id", DataType::Int64, false, 1),
            id_field("name", DataType::Utf8, false, 2),
            id_field("score", DataType::Int32, true, 3),
        ],
        vec![
            Arc::new(Int64Array::from(vec![3_i64])) as ArrayRef,
            Arc::new(StringArray::from(vec!["linus"])) as ArrayRef,
            Arc::new(Int32Array::from(vec![42])) as ArrayRef,
        ],
    );

    // one data manifest with both files.
    let manifest = meta.join("manifest-1.avro");
    let entry = |p: &Path| {
        Value::Record(vec![
            ("status".into(), Value::Int(1)),
            (
                "data_file".into(),
                Value::Record(vec![
                    ("content".into(), Value::Int(0)),
                    ("file_path".into(), Value::String(p.display().to_string())),
                    ("file_format".into(), Value::String("PARQUET".into())),
                ]),
            ),
        ])
    };
    write_avro(
        &manifest,
        MANIFEST_SCHEMA,
        vec![entry(&file_a), entry(&file_b)],
    );

    let snap = meta.join("snap-1.avro");
    write_avro(
        &snap,
        MANIFEST_LIST_SCHEMA,
        vec![Value::Record(vec![
            (
                "manifest_path".into(),
                Value::String(manifest.display().to_string()),
            ),
            ("content".into(), Value::Int(0)),
        ])],
    );

    let metadata = serde_json::json!({
        "format-version": 2,
        "table-uuid": "00000000-0000-0000-0000-000000000000",
        "location": tbl.display().to_string(),
        "current-snapshot-id": 1,
        "current-schema-id": 0,
        "schemas": [ { "schema-id": 0, "type": "struct", "fields": [
            {"id": 1, "name": "id",    "required": true,  "type": "long"},
            {"id": 2, "name": "name",  "required": false, "type": "string"},
            {"id": 3, "name": "score", "required": false, "type": "int"}
        ] } ],
        "snapshots": [ { "snapshot-id": 1, "manifest-list": snap.display().to_string() } ]
    });
    fs::write(
        meta.join("v1.metadata.json"),
        serde_json::to_vec_pretty(&metadata).unwrap(),
    )
    .unwrap();
    fs::write(meta.join("version-hint.text"), "1").unwrap();
    tbl
}

/// A manifest entry with an explicit sequence number and optional `equality_ids`.
fn eq_entry(path: &Path, content: i32, seq: i64, equality_ids: Option<Vec<i32>>) -> Value {
    let eq_val = match equality_ids {
        Some(ids) => Value::Union(
            1,
            Box::new(Value::Array(ids.into_iter().map(Value::Int).collect())),
        ),
        None => Value::Union(0, Box::new(Value::Null)),
    };
    Value::Record(vec![
        ("status".into(), Value::Int(1)),
        (
            "sequence_number".into(),
            Value::Union(1, Box::new(Value::Long(seq))),
        ),
        (
            "data_file".into(),
            Value::Record(vec![
                ("content".into(), Value::Int(content)),
                (
                    "file_path".into(),
                    Value::String(path.display().to_string()),
                ),
                ("file_format".into(), Value::String("PARQUET".into())),
                ("equality_ids".into(), eq_val),
            ]),
        ),
    ])
}

/// Build a v2 table exercising **equality deletes** with sequence-number semantics: file A
/// (seq 1) has ids [1,2,3]; an equality-delete file (seq 2) deletes id=2; file B (seq 3)
/// re-inserts id=2. The delete applies to A (seq 1 < 2) but NOT to B (seq 3 > 2), so the
/// re-inserted row survives → live ids [1, 3, 2].
fn build_equality_delete_table(dir: &Path) -> std::path::PathBuf {
    let tbl = dir.join("tbl");
    let meta = tbl.join("metadata");
    let data = tbl.join("data");
    fs::create_dir_all(&meta).unwrap();
    fs::create_dir_all(&data).unwrap();

    let file_a = data.join("data-a.parquet");
    write_parquet(
        &file_a,
        vec![
            id_field("id", DataType::Int64, false, 1),
            id_field("name", DataType::Utf8, false, 2),
        ],
        vec![
            Arc::new(Int64Array::from(vec![1_i64, 2, 3])) as ArrayRef,
            Arc::new(StringArray::from(vec!["a", "b", "c"])) as ArrayRef,
        ],
    );
    let file_b = data.join("data-b.parquet");
    write_parquet(
        &file_b,
        vec![
            id_field("id", DataType::Int64, false, 1),
            id_field("name", DataType::Utf8, false, 2),
        ],
        vec![
            Arc::new(Int64Array::from(vec![2_i64])) as ArrayRef,
            Arc::new(StringArray::from(vec!["b2"])) as ArrayRef,
        ],
    );
    // equality-delete file: delete rows where id (field-id 1) == 2.
    let eq_delete = data.join("eq-delete-1.parquet");
    write_parquet(
        &eq_delete,
        vec![id_field("id", DataType::Int64, false, 1)],
        vec![Arc::new(Int64Array::from(vec![2_i64])) as ArrayRef],
    );

    // data manifest → files A (seq 1) and B (seq 3).
    let manifest = meta.join("manifest-1.avro");
    write_avro(
        &manifest,
        MANIFEST_EQ_SCHEMA,
        vec![eq_entry(&file_a, 0, 1, None), eq_entry(&file_b, 0, 3, None)],
    );
    // delete manifest → the equality-delete file (seq 2, equality_ids [1]).
    let delete_manifest = meta.join("delete-manifest-1.avro");
    write_avro(
        &delete_manifest,
        MANIFEST_EQ_SCHEMA,
        vec![eq_entry(&eq_delete, 2, 2, Some(vec![1]))],
    );
    let snap = meta.join("snap-1.avro");
    write_avro(
        &snap,
        MANIFEST_LIST_SCHEMA,
        vec![
            Value::Record(vec![
                (
                    "manifest_path".into(),
                    Value::String(manifest.display().to_string()),
                ),
                ("content".into(), Value::Int(0)),
            ]),
            Value::Record(vec![
                (
                    "manifest_path".into(),
                    Value::String(delete_manifest.display().to_string()),
                ),
                ("content".into(), Value::Int(1)),
            ]),
        ],
    );

    let metadata = serde_json::json!({
        "format-version": 2,
        "table-uuid": "00000000-0000-0000-0000-000000000000",
        "location": tbl.display().to_string(),
        "current-snapshot-id": 1,
        "current-schema-id": 0,
        "schemas": [ { "schema-id": 0, "type": "struct", "fields": [
            {"id": 1, "name": "id",   "required": true,  "type": "long"},
            {"id": 2, "name": "name", "required": false, "type": "string"}
        ] } ],
        "snapshots": [ { "snapshot-id": 1, "manifest-list": snap.display().to_string() } ]
    });
    fs::write(
        meta.join("v1.metadata.json"),
        serde_json::to_vec_pretty(&metadata).unwrap(),
    )
    .unwrap();
    fs::write(meta.join("version-hint.text"), "1").unwrap();
    tbl
}

#[test]
fn applies_equality_deletes_respecting_sequence_numbers() {
    let dir = tempfile::tempdir().unwrap();
    let tbl = build_equality_delete_table(dir.path());
    let source = Source::detect(&tbl).unwrap();
    let engine = LocalReaderEngine::default();

    // count is unknown (equality deletes remove by value, not cheaply countable).
    let schema = engine.schema(&RequestContext::detached(), &source).unwrap();
    assert_eq!(schema.row_count, None);

    let preview = engine
        .preview(&RequestContext::detached(), &source, 10)
        .unwrap();
    let ids: Vec<i64> = preview
        .batches
        .iter()
        .flat_map(|b| {
            b.column_by_name("id")
                .unwrap()
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .values()
                .to_vec()
        })
        .collect();
    // id=2 deleted from file A (seq 1 < 2) but the re-inserted id=2 in file B (seq 3 > 2) lives.
    assert_eq!(
        ids,
        vec![1, 3, 2],
        "sequence-number semantics: re-insert survives"
    );
}

/// A manifest list whose entries name the partition spec their manifest was written under, as
/// every writer's do.
const MANIFEST_LIST_SPEC_SCHEMA: &str = r#"{"type":"record","name":"manifest_file","fields":[
  {"name":"manifest_path","type":"string"},{"name":"content","type":"int"},
  {"name":"partition_spec_id","type":"int"}]}"#;

/// A manifest schema with entry sequence numbers, `equality_ids`, and a `partition` struct of the
/// string fields `part` names: one manifest's spec (none for a spec with no fields).
fn manifest_spec_schema(part: &[&str]) -> String {
    let fields: Vec<String> = part
        .iter()
        .map(|name| format!(r#"{{"name":"{name}","type":"string"}}"#))
        .collect();
    format!(
        r#"{{"type":"record","name":"manifest_entry","fields":[
  {{"name":"status","type":"int"}},
  {{"name":"sequence_number","type":["null","long"]}},
  {{"name":"data_file","type":{{"type":"record","name":"dfs","fields":[
    {{"name":"content","type":"int"}},
    {{"name":"file_path","type":"string"}},
    {{"name":"file_format","type":"string"}},
    {{"name":"equality_ids","type":["null",{{"type":"array","items":"int"}}]}},
    {{"name":"partition","type":{{"type":"record","name":"ps","fields":[{}]}}}}]}}}}]}}"#,
        fields.join(",")
    )
}

/// A table whose partitioning changed twice, with an equality delete under each of its three
/// specs: spec 0 is identity on `region`, spec 1 identity on `country`, and spec 2 has no fields.
/// Every data file is at sequence 1 and every delete at 2, so sequence numbers decide nothing.
///
/// - `a.parquet`, spec 0, region EU: ids 1, 2, 3.
/// - `b.parquet`, spec 1, country FR: ids 2 and 4.
/// - Under spec 1, country FR, id 2 is deleted: from `b` only. A delete written under one spec
///   reaches that spec's files, never another's, whatever its values.
/// - Under spec 0, region US, id 1 is deleted: from no file, `a` being EU.
/// - Under spec 2, id 3 is deleted: from every file. A delete under a spec with no fields is the
///   whole table's. With `voided`, spec 2 instead has one field, `void` on `region` (how a v1
///   table drops a field), which partitions nothing just the same.
///
/// So the table's live ids are 1, 2 and 4.
fn build_respecced_delete_table(dir: &Path, voided: bool) -> PathBuf {
    let tbl = dir.join("tbl");
    let meta = tbl.join("metadata");
    let data = tbl.join("data");
    fs::create_dir_all(&meta).unwrap();
    fs::create_dir_all(&data).unwrap();
    let ids = |name: &str, ids: Vec<i64>| -> PathBuf {
        let path = data.join(name);
        write_parquet(
            &path,
            vec![id_field("id", DataType::Int64, false, 1)],
            vec![Arc::new(Int64Array::from(ids)) as ArrayRef],
        );
        path
    };
    let entry = |path: &Path, content: i32, seq: i64, part: &[(&str, &str)]| {
        let equality_ids = if content == 2 {
            Value::Union(1, Box::new(Value::Array(vec![Value::Int(1)])))
        } else {
            Value::Union(0, Box::new(Value::Null))
        };
        let partition = part
            .iter()
            .map(|(name, value)| (name.to_string(), Value::String(value.to_string())))
            .collect();
        Value::Record(vec![
            ("status".into(), Value::Int(1)),
            (
                "sequence_number".into(),
                Value::Union(1, Box::new(Value::Long(seq))),
            ),
            (
                "data_file".into(),
                Value::Record(vec![
                    ("content".into(), Value::Int(content)),
                    (
                        "file_path".into(),
                        Value::String(path.display().to_string()),
                    ),
                    ("file_format".into(), Value::String("PARQUET".into())),
                    ("equality_ids".into(), equality_ids),
                    ("partition".into(), Value::Record(partition)),
                ]),
            ),
        ])
    };
    // (manifest, its content, its spec, the file it names, that file's content, its partition)
    let manifests = [
        (
            "data-0",
            0,
            0,
            ids("a.parquet", vec![1, 2, 3]),
            0,
            vec![("region", "EU")],
        ),
        (
            "data-1",
            0,
            1,
            ids("b.parquet", vec![2, 4]),
            0,
            vec![("country", "FR")],
        ),
        (
            "del-1",
            1,
            1,
            ids("del-fr.parquet", vec![2]),
            2,
            vec![("country", "FR")],
        ),
        (
            "del-0",
            1,
            0,
            ids("del-us.parquet", vec![1]),
            2,
            vec![("region", "US")],
        ),
        (
            "del-2",
            1,
            2,
            ids("del-all.parquet", vec![3]),
            2,
            if voided {
                vec![("region_void", "EU")]
            } else {
                vec![]
            },
        ),
    ];
    let mut list = Vec::new();
    for (name, content, spec, file, file_content, part) in &manifests {
        let manifest = meta.join(format!("{name}.avro"));
        let seq = if *content == 0 { 1 } else { 2 };
        let fields: Vec<&str> = part.iter().map(|(field, _)| *field).collect();
        write_avro(
            &manifest,
            &manifest_spec_schema(&fields),
            vec![entry(file, *file_content, seq, part)],
        );
        list.push(Value::Record(vec![
            (
                "manifest_path".into(),
                Value::String(manifest.display().to_string()),
            ),
            ("content".into(), Value::Int(*content)),
            ("partition_spec_id".into(), Value::Int(*spec)),
        ]));
    }
    let snap = meta.join("snap-1.avro");
    write_avro(&snap, MANIFEST_LIST_SPEC_SCHEMA, list);
    let metadata = serde_json::json!({
        "format-version": 2,
        "table-uuid": "00000000-0000-0000-0000-000000000000",
        "location": tbl.display().to_string(),
        "current-snapshot-id": 1,
        "current-schema-id": 0,
        "schemas": [ { "schema-id": 0, "type": "struct", "fields": [
            {"id": 1, "name": "id", "required": true, "type": "long"},
            {"id": 2, "name": "region", "required": false, "type": "string"},
            {"id": 3, "name": "country", "required": false, "type": "string"}
        ] } ],
        "default-spec-id": 2,
        "partition-specs": [
            { "spec-id": 0, "fields": [
                {"source-id": 2, "field-id": 1000, "name": "region", "transform": "identity"}
            ] },
            { "spec-id": 1, "fields": [
                {"source-id": 3, "field-id": 1001, "name": "country", "transform": "identity"}
            ] },
            { "spec-id": 2, "fields": if voided {
                serde_json::json!([
                    {"source-id": 2, "field-id": 1002, "name": "region_void", "transform": "void"}
                ])
            } else {
                serde_json::json!([])
            } }
        ],
        "snapshots": [ { "snapshot-id": 1, "manifest-list": snap.display().to_string() } ]
    });
    fs::write(
        meta.join("v1.metadata.json"),
        serde_json::to_vec_pretty(&metadata).unwrap(),
    )
    .unwrap();
    fs::write(meta.join("version-hint.text"), "1").unwrap();
    tbl
}

/// Iceberg applies an equality delete to a data file only when the delete's spec has no fields,
/// or the two share a spec and a partition. Before the plan carried each manifest's spec, a table
/// whose partitioning had changed applied every delete to every older file, and live rows went
/// missing: here ids 1 and 2 of `a.parquet`.
#[test]
fn an_equality_delete_reaches_only_the_files_of_its_own_spec() {
    for voided in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let source = Source::detect(build_respecced_delete_table(dir.path(), voided)).unwrap();
        respecced_deletes_leave(&source, &[1, 2, 4]);
    }
}

fn respecced_deletes_leave(source: &Source, live: &[i64]) {
    let engine = LocalReaderEngine::default();
    let ctx = RequestContext::detached();

    let preview = engine.preview(&ctx, source, 10).unwrap();
    let ids: Vec<i64> = preview
        .batches
        .iter()
        .flat_map(|b| {
            b.column_by_name("id")
                .unwrap()
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .values()
                .to_vec()
        })
        .collect();
    assert_eq!(ids, live);

    // A scan reads the same rows by the same rule.
    let res = engine
        .scan(&ctx, source, &filter("id", FilterOp::Ge, "0"))
        .unwrap();
    assert_eq!(res.matched_rows, live.len());
}

#[test]
fn unifies_evolved_schemas_by_field_id() {
    let dir = tempfile::tempdir().unwrap();
    let tbl = build_evolved_table(dir.path());
    let source = Source::detect(&tbl).unwrap();
    let engine = LocalReaderEngine::default();

    // schema reflects the current table schema (id long, name string, score int).
    let schema = engine.schema(&RequestContext::detached(), &source).unwrap();
    let cols: Vec<&str> = schema.columns.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(cols, vec!["id", "name", "score"]);
    assert_eq!(schema.row_count, Some(3));

    let preview = engine
        .preview(&RequestContext::detached(), &source, 10)
        .unwrap();
    // id: file A promoted Int32→Int64, file B native Int64.
    let ids: Vec<i64> = preview
        .batches
        .iter()
        .flat_map(|b| {
            b.column_by_name("id")
                .unwrap()
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .values()
                .to_vec()
        })
        .collect();
    assert_eq!(ids, vec![1, 2, 3], "field-id 1 promoted + concatenated");

    // score: null for the older file (added later), 42 for the current file.
    let scores: Vec<Option<i32>> = preview
        .batches
        .iter()
        .flat_map(|b| {
            let a = b
                .column_by_name("score")
                .unwrap()
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap();
            (0..a.len())
                .map(|i| a.is_valid(i).then(|| a.value(i)))
                .collect::<Vec<_>>()
        })
        .collect();
    assert_eq!(
        scores,
        vec![None, None, Some(42)],
        "added column null-filled"
    );

    // name: renamed from `full_name` in file A, matched by field-id 2.
    let names: Vec<String> = preview
        .batches
        .iter()
        .flat_map(|b| {
            let a = b
                .column_by_name("name")
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            (0..a.len())
                .map(|i| a.value(i).to_string())
                .collect::<Vec<_>>()
        })
        .collect();
    assert_eq!(names, vec!["ada", "grace", "linus"], "rename matched by id");
}

#[test]
fn positional_delete_windowed_scan_maps_logical_rows() {
    use lakeleto::engine::ScanSpec;
    let dir = tempfile::tempdir().unwrap();
    let tbl = build_table_with_deletes(dir.path());
    let source = Source::detect(&tbl).unwrap();

    // Logical rows after delete are [1, 3, 4]; offset 1 → [3, 4].
    let res = LocalReaderEngine::default()
        .scan(
            &RequestContext::detached(),
            &source,
            &ScanSpec {
                offset: 1,
                limit: 5,
                sort: None,
                filters: vec![],
                projection: None,
            },
        )
        .unwrap();
    let ids: Vec<i64> = res
        .batch
        .batches
        .iter()
        .flat_map(|b| {
            b.column_by_name("id")
                .unwrap()
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .values()
                .to_vec()
        })
        .collect();
    assert_eq!(ids, vec![3, 4], "offset 1 over logical rows [1,3,4]");
}

// ---- statistics / partition pruning ---------------------------------------------------

/// A manifest schema carrying per-file statistics (record_count + int-keyed maps for null/nan
/// counts and lower/upper bounds), used to test data-file skipping.
const MANIFEST_STATS_SCHEMA: &str = r#"{"type":"record","name":"manifest_entry","fields":[
  {"name":"status","type":"int"},
  {"name":"data_file","type":{"type":"record","name":"dfs","fields":[
    {"name":"content","type":"int"},
    {"name":"file_path","type":"string"},
    {"name":"file_format","type":"string"},
    {"name":"record_count","type":"long"},
    {"name":"null_value_counts","type":["null",{"type":"array","items":{"type":"record","name":"nvc","fields":[{"name":"key","type":"int"},{"name":"value","type":"long"}]}}]},
    {"name":"nan_value_counts","type":["null",{"type":"array","items":{"type":"record","name":"nnc","fields":[{"name":"key","type":"int"},{"name":"value","type":"long"}]}}]},
    {"name":"lower_bounds","type":["null",{"type":"array","items":{"type":"record","name":"lbr","fields":[{"name":"key","type":"int"},{"name":"value","type":"bytes"}]}}]},
    {"name":"upper_bounds","type":["null",{"type":"array","items":{"type":"record","name":"ubr","fields":[{"name":"key","type":"int"},{"name":"value","type":"bytes"}]}}]}
  ]}}]}"#;

fn le64(v: i64) -> Vec<u8> {
    v.to_le_bytes().to_vec()
}

/// An Iceberg int-keyed long map (`null_value_counts` / `nan_value_counts`) as an Avro union value.
fn long_map(entries: &[(i32, i64)]) -> Value {
    Value::Union(
        1,
        Box::new(Value::Array(
            entries
                .iter()
                .map(|(k, v)| {
                    Value::Record(vec![
                        ("key".into(), Value::Int(*k)),
                        ("value".into(), Value::Long(*v)),
                    ])
                })
                .collect(),
        )),
    )
}

/// An Iceberg int-keyed bytes map (`lower_bounds` / `upper_bounds`) as an Avro union value.
fn bytes_map(entries: &[(i32, Vec<u8>)]) -> Value {
    Value::Union(
        1,
        Box::new(Value::Array(
            entries
                .iter()
                .map(|(k, v)| {
                    Value::Record(vec![
                        ("key".into(), Value::Int(*k)),
                        ("value".into(), Value::Bytes(v.clone())),
                    ])
                })
                .collect(),
        )),
    )
}

/// A data-file manifest entry carrying full statistics.
#[allow(clippy::too_many_arguments)]
fn stats_entry(
    path: &Path,
    record_count: i64,
    nulls: &[(i32, i64)],
    nans: &[(i32, i64)],
    lowers: &[(i32, Vec<u8>)],
    uppers: &[(i32, Vec<u8>)],
) -> Value {
    Value::Record(vec![
        ("status".into(), Value::Int(1)),
        (
            "data_file".into(),
            Value::Record(vec![
                ("content".into(), Value::Int(0)),
                (
                    "file_path".into(),
                    Value::String(path.display().to_string()),
                ),
                ("file_format".into(), Value::String("PARQUET".into())),
                ("record_count".into(), Value::Long(record_count)),
                ("null_value_counts".into(), long_map(nulls)),
                ("nan_value_counts".into(), long_map(nans)),
                ("lower_bounds".into(), bytes_map(lowers)),
                ("upper_bounds".into(), bytes_map(uppers)),
            ]),
        ),
    ])
}

/// Write the manifest/manifest-list/metadata for a single-manifest table with the given entries
/// and current schema fields.
fn finalize_table(tbl: &Path, meta: &Path, entries: Vec<Value>, schema_fields: serde_json::Value) {
    let manifest = meta.join("manifest-1.avro");
    write_avro(&manifest, MANIFEST_STATS_SCHEMA, entries);
    let snap = meta.join("snap-1.avro");
    write_avro(
        &snap,
        MANIFEST_LIST_SCHEMA,
        vec![Value::Record(vec![
            (
                "manifest_path".into(),
                Value::String(manifest.display().to_string()),
            ),
            ("content".into(), Value::Int(0)),
        ])],
    );
    let metadata = serde_json::json!({
        "format-version": 2,
        "table-uuid": "00000000-0000-0000-0000-000000000000",
        "location": tbl.display().to_string(),
        "current-snapshot-id": 1,
        "current-schema-id": 0,
        "schemas": [ { "schema-id": 0, "type": "struct", "fields": schema_fields } ],
        "snapshots": [ { "snapshot-id": 1, "manifest-list": snap.display().to_string() } ]
    });
    fs::write(
        meta.join("v1.metadata.json"),
        serde_json::to_vec_pretty(&metadata).unwrap(),
    )
    .unwrap();
    fs::write(meta.join("version-hint.text"), "1").unwrap();
}

fn filter(col: &str, op: FilterOp, value: &str) -> ScanSpec {
    ScanSpec {
        offset: 0,
        limit: 1000,
        sort: None,
        filters: vec![FilterSpec {
            column: col.to_string(),
            op,
            value: value.to_string(),
        }],
        projection: None,
    }
}

#[test]
fn prunes_data_files_by_column_bounds() {
    let dir = tempfile::tempdir().unwrap();
    let tbl = dir.path().join("tbl");
    let meta = tbl.join("metadata");
    let data = tbl.join("data");
    fs::create_dir_all(&meta).unwrap();
    fs::create_dir_all(&data).unwrap();

    // Three files over `x long` (field-id 1): [0..10], [100..110], [200..210].
    let mk = |name: &str, lo: i64, hi: i64| -> (std::path::PathBuf, i64, i64) {
        let p = data.join(name);
        let ids: Vec<i64> = (lo..=hi).collect();
        write_parquet(
            &p,
            vec![id_field("x", DataType::Int64, false, 1)],
            vec![Arc::new(Int64Array::from(ids)) as ArrayRef],
        );
        (p, lo, hi)
    };
    let a = mk("a.parquet", 0, 10);
    let b = mk("b.parquet", 100, 110);
    let c = mk("c.parquet", 200, 210);
    let entry = |f: &(std::path::PathBuf, i64, i64)| {
        stats_entry(
            &f.0,
            f.2 - f.1 + 1,
            &[(1, 0)],
            &[],
            &[(1, le64(f.1))],
            &[(1, le64(f.2))],
        )
    };
    finalize_table(
        &tbl,
        &meta,
        vec![entry(&a), entry(&b), entry(&c)],
        serde_json::json!([{"id":1,"name":"x","required":true,"type":"long"}]),
    );

    let source = Source::detect(&tbl).unwrap();
    let engine = LocalReaderEngine::default();

    // x > 150 → only file C (200..210) can match; A and B are skipped by their upper bounds.
    let res = engine
        .scan(
            &RequestContext::detached(),
            &source,
            &filter("x", FilterOp::Gt, "150"),
        )
        .unwrap();
    assert_eq!(
        res.scanned_rows, 11,
        "only file C read; A,B pruned by bounds"
    );
    assert_eq!(res.matched_rows, 11);
    assert!(res.total_known, "read all survivors → exact");

    // x = 105 → only file B ([100..110]) survives.
    let res = engine
        .scan(
            &RequestContext::detached(),
            &source,
            &filter("x", FilterOp::Eq, "105"),
        )
        .unwrap();
    assert_eq!(res.scanned_rows, 11, "only file B read");
    assert_eq!(res.matched_rows, 1);

    // x > 1000 → every file pruned → empty, exact, no error.
    let res = engine
        .scan(
            &RequestContext::detached(),
            &source,
            &filter("x", FilterOp::Gt, "1000"),
        )
        .unwrap();
    assert_eq!(res.scanned_rows, 0);
    assert_eq!(res.matched_rows, 0);
    assert_eq!(res.batch.num_rows(), 0);
    assert!(res.total_known);
}

#[test]
fn nan_disables_unsafe_float_pruning_but_allows_it_when_nan_free() {
    let dir = tempfile::tempdir().unwrap();
    let tbl = dir.path().join("tbl");
    let meta = tbl.join("metadata");
    let data = tbl.join("data");
    fs::create_dir_all(&meta).unwrap();
    fs::create_dir_all(&data).unwrap();

    // File N: y = [5.0, NaN] (field-id 1). Iceberg excludes NaN from bounds → L=U=5.0, nan=1.
    let fnan = data.join("n.parquet");
    write_parquet(
        &fnan,
        vec![id_field("y", DataType::Float64, false, 1)],
        vec![Arc::new(Float64Array::from(vec![5.0_f64, f64::NAN])) as ArrayRef],
    );
    // File Z: y = [1.0, 2.0], nan-free.
    let fz = data.join("z.parquet");
    write_parquet(
        &fz,
        vec![id_field("y", DataType::Float64, false, 1)],
        vec![Arc::new(Float64Array::from(vec![1.0_f64, 2.0])) as ArrayRef],
    );

    // Two separate single-file tables so each filter targets one file's stats cleanly.
    let build = |tbl: &Path, meta: &Path, entry: Value| {
        finalize_table(
            tbl,
            meta,
            vec![entry],
            serde_json::json!([{"id":1,"name":"y","required":false,"type":"double"}]),
        );
    };
    build(
        &tbl,
        &meta,
        stats_entry(
            &fnan,
            2,
            &[(1, 0)],
            &[(1, 1)], // one NaN
            &[(1, 5.0_f64.to_le_bytes().to_vec())],
            &[(1, 5.0_f64.to_le_bytes().to_vec())],
        ),
    );
    let src_nan = Source::detect(&tbl).unwrap();
    let engine = LocalReaderEngine::default();

    // y != 5 : the NaN row matches (NaN != 5 is true) — the file must NOT be pruned.
    let res = engine
        .scan(
            &RequestContext::detached(),
            &src_nan,
            &filter("y", FilterOp::Ne, "5"),
        )
        .unwrap();
    assert_eq!(
        res.scanned_rows, 2,
        "NaN present → Ne pruning disabled, file read"
    );
    assert_eq!(res.matched_rows, 1, "NaN row matches != 5");

    // y > 100 : under Arrow total order NaN is the max, so NaN matches — must NOT be pruned.
    let res = engine
        .scan(
            &RequestContext::detached(),
            &src_nan,
            &filter("y", FilterOp::Gt, "100"),
        )
        .unwrap();
    assert_eq!(
        res.scanned_rows, 2,
        "NaN present → Gt pruning disabled, file read"
    );
    assert_eq!(res.matched_rows, 1, "NaN matches > 100 under total order");

    // Nan-free file: the same Gt filter now prunes cleanly.
    let tblz = dir.path().join("tblz");
    let metaz = tblz.join("metadata");
    fs::create_dir_all(&metaz).unwrap();
    build(
        &tblz,
        &metaz,
        stats_entry(
            &fz,
            2,
            &[(1, 0)],
            &[(1, 0)], // nan-free → pruning enabled
            &[(1, 1.0_f64.to_le_bytes().to_vec())],
            &[(1, 2.0_f64.to_le_bytes().to_vec())],
        ),
    );
    let src_z = Source::detect(&tblz).unwrap();
    let res = engine
        .scan(
            &RequestContext::detached(),
            &src_z,
            &filter("y", FilterOp::Gt, "100"),
        )
        .unwrap();
    assert_eq!(
        res.scanned_rows, 0,
        "nan-free + upper bound 2.0 < 100 → pruned"
    );
    assert_eq!(res.matched_rows, 0);
}

#[test]
fn prunes_all_null_files() {
    let dir = tempfile::tempdir().unwrap();
    let tbl = dir.path().join("tbl");
    let meta = tbl.join("metadata");
    let data = tbl.join("data");
    fs::create_dir_all(&meta).unwrap();
    fs::create_dir_all(&data).unwrap();

    // File all-null on x, and a file with a real value.
    let fnull = data.join("null.parquet");
    write_parquet(
        &fnull,
        vec![id_field("x", DataType::Int64, true, 1)],
        vec![Arc::new(Int64Array::from(vec![None::<i64>, None, None])) as ArrayRef],
    );
    let fval = data.join("val.parquet");
    write_parquet(
        &fval,
        vec![id_field("x", DataType::Int64, true, 1)],
        vec![Arc::new(Int64Array::from(vec![Some(5_i64)])) as ArrayRef],
    );
    finalize_table(
        &tbl,
        &meta,
        vec![
            // all-null file: null_count == record_count, no bounds
            stats_entry(&fnull, 3, &[(1, 3)], &[], &[], &[]),
            stats_entry(&fval, 1, &[(1, 0)], &[], &[(1, le64(5))], &[(1, le64(5))]),
        ],
        serde_json::json!([{"id":1,"name":"x","required":false,"type":"long"}]),
    );

    let source = Source::detect(&tbl).unwrap();
    let engine = LocalReaderEngine::default();
    // x = 5 : the all-null file can't match any op → skipped; only the value file is read.
    let res = engine
        .scan(
            &RequestContext::detached(),
            &source,
            &filter("x", FilterOp::Eq, "5"),
        )
        .unwrap();
    assert_eq!(res.scanned_rows, 1, "all-null file skipped");
    assert_eq!(res.matched_rows, 1);

    // `x IS NULL` inverts the all-null rule: the all-null file is precisely the one where EVERY
    // row matches, so pruning it would return zero rows for data sitting on disk — a silently
    // wrong answer, not a missed optimisation. It must be read, and its three rows must match.
    let res = engine
        .scan(
            &RequestContext::detached(),
            &source,
            &filter("x", FilterOp::IsNull, ""),
        )
        .unwrap();
    assert_eq!(
        res.matched_rows, 3,
        "the all-null file's rows are exactly the IS NULL matches"
    );

    // `x IS NOT NULL` prunes it safely — an all-null file has no matching row by definition —
    // and the answer is still exact.
    let res = engine
        .scan(
            &RequestContext::detached(),
            &source,
            &filter("x", FilterOp::NotNull, ""),
        )
        .unwrap();
    assert_eq!(res.scanned_rows, 1, "all-null file skipped for NotNull");
    assert_eq!(res.matched_rows, 1);

    // The text predicates compare values, and a null is not a match in either direction — so the
    // all-null file prunes for `notcontains` too, WITHOUT surfacing its rows as "not containing".
    let res = engine
        .scan(
            &RequestContext::detached(),
            &source,
            &filter("x", FilterOp::NotContains, "9"),
        )
        .unwrap();
    assert_eq!(
        res.matched_rows, 1,
        "only the real value row matches notcontains"
    );
}

/// Iceberg decimal bound: unscaled value as two's-complement big-endian (full 16 bytes here; the
/// reader also accepts the minimal-length form real writers emit).
fn dec_be(unscaled: i128) -> Vec<u8> {
    unscaled.to_be_bytes().to_vec()
}

#[test]
fn prunes_decimal_columns() {
    let dir = tempfile::tempdir().unwrap();
    let tbl = dir.path().join("tbl");
    let meta = tbl.join("metadata");
    let data = tbl.join("data");
    fs::create_dir_all(&meta).unwrap();
    fs::create_dir_all(&data).unwrap();

    // price decimal(10,2), field-id 1. Unscaled: file A = [1.00, 50.00], file B = [100.00, 200.00].
    let mk = |name: &str, vals: Vec<i128>| -> std::path::PathBuf {
        let p = data.join(name);
        let arr = arrow_array::Decimal128Array::from(vals)
            .with_precision_and_scale(10, 2)
            .unwrap();
        write_parquet(
            &p,
            vec![id_field("price", DataType::Decimal128(10, 2), false, 1)],
            vec![Arc::new(arr) as ArrayRef],
        );
        p
    };
    let fa = mk("a.parquet", vec![100, 5000]);
    let fb = mk("b.parquet", vec![10000, 20000]);
    finalize_table(
        &tbl,
        &meta,
        vec![
            stats_entry(
                &fa,
                2,
                &[(1, 0)],
                &[],
                &[(1, dec_be(100))],
                &[(1, dec_be(5000))],
            ),
            stats_entry(
                &fb,
                2,
                &[(1, 0)],
                &[],
                &[(1, dec_be(10000))],
                &[(1, dec_be(20000))],
            ),
        ],
        serde_json::json!([{"id":1,"name":"price","required":true,"type":"decimal(10, 2)"}]),
    );

    let source = Source::detect(&tbl).unwrap();
    let engine = LocalReaderEngine::default();
    // price > 75 → file A (max 50.00) pruned, file B kept.
    let res = engine
        .scan(
            &RequestContext::detached(),
            &source,
            &filter("price", FilterOp::Gt, "75"),
        )
        .unwrap();
    assert_eq!(
        res.scanned_rows, 2,
        "only file B read; A pruned by decimal bound"
    );
    assert_eq!(res.matched_rows, 2);
}

#[test]
fn prunes_date_columns() {
    // Compute an ISO date string from a day number exactly as the reader will (same arrow cast).
    let day_str = |d: i32| -> String {
        let a = arrow_array::Date32Array::from(vec![d]);
        let s = arrow_cast::cast(&a, &DataType::Utf8).unwrap();
        s.as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .value(0)
            .to_string()
    };

    let dir = tempfile::tempdir().unwrap();
    let tbl = dir.path().join("tbl");
    let meta = tbl.join("metadata");
    let data = tbl.join("data");
    fs::create_dir_all(&meta).unwrap();
    fs::create_dir_all(&data).unwrap();

    // d date, field-id 1. File A = days [100, 200], file B = days [1000, 1100].
    let mk = |name: &str, days: Vec<i32>| -> std::path::PathBuf {
        let p = data.join(name);
        write_parquet(
            &p,
            vec![id_field("d", DataType::Date32, false, 1)],
            vec![Arc::new(arrow_array::Date32Array::from(days)) as ArrayRef],
        );
        p
    };
    let fa = mk("a.parquet", vec![100, 200]);
    let fb = mk("b.parquet", vec![1000, 1100]);
    let le32 = |d: i32| d.to_le_bytes().to_vec();
    finalize_table(
        &tbl,
        &meta,
        vec![
            stats_entry(&fa, 2, &[(1, 0)], &[], &[(1, le32(100))], &[(1, le32(200))]),
            stats_entry(
                &fb,
                2,
                &[(1, 0)],
                &[],
                &[(1, le32(1000))],
                &[(1, le32(1100))],
            ),
        ],
        serde_json::json!([{"id":1,"name":"d","required":true,"type":"date"}]),
    );

    let source = Source::detect(&tbl).unwrap();
    let engine = LocalReaderEngine::default();
    // d >= <day 500> → file A (max day 200) pruned lexically, file B kept.
    let res = engine
        .scan(
            &RequestContext::detached(),
            &source,
            &filter("d", FilterOp::Ge, &day_str(500)),
        )
        .unwrap();
    assert_eq!(
        res.scanned_rows, 2,
        "only file B read; A pruned by date bound"
    );
    assert_eq!(res.matched_rows, 2);
}

/// SQL finds a row of a far date in a file whose bounds in the manifest say that it is there, and that
/// `9999-12-31` is no `NULL` and no other date.
#[cfg(feature = "sql")]
#[test]
fn sql_compares_a_timestamp_with_a_far_date() {
    use arrow_schema::TimeUnit::Microsecond;
    use lakeleto::engine::sql::DataFusionEngine;
    use lakeleto::engine::NamedSource;

    let dir = tempfile::tempdir().unwrap();
    let tbl = dir.path().join("tbl");
    let (meta, data) = (tbl.join("metadata"), tbl.join("data"));
    fs::create_dir_all(&meta).unwrap();
    fs::create_dir_all(&data).unwrap();
    // 1500-01-01, 2024-05-06 and 9999-12-31, each in a file of its own.
    let days = [-171_664_i64, 19_849, 2_932_896];
    let entries = days.iter().zip(1_i64..).map(|(day, id)| {
        let at = day * 86_400_000_000;
        let path = data.join(format!("{id}.parquet"));
        let ty = DataType::Timestamp(Microsecond, Some("UTC".into()));
        let times = arrow_array::TimestampMicrosecondArray::from(vec![at]).with_timezone("UTC");
        write_parquet(
            &path,
            vec![
                id_field("id", DataType::Int64, false, 1),
                id_field("at", ty, true, 2),
            ],
            vec![Arc::new(Int64Array::from(vec![id])), Arc::new(times)],
        );
        let bounds = [(1, le64(id)), (2, le64(at))];
        stats_entry(&path, 1, &[(1, 0), (2, 0)], &[], &bounds, &bounds)
    });
    let schema = serde_json::json!([
        {"id": 1, "name": "id", "required": true, "type": "long"},
        {"id": 2, "name": "at", "required": false, "type": "timestamptz"}
    ]);
    finalize_table(&tbl, &meta, entries.collect(), schema);

    let table = NamedSource {
        name: "t".to_string(),
        source: Source::detect(&tbl).unwrap(),
    };
    for (condition, want) in [
        ("at = '9999-12-31'", vec![3]),
        ("at < TIMESTAMP '1600-01-01'", vec![1]),
        ("at <> DATE '9999-12-31'", vec![1, 2]),
        ("at BETWEEN '1500-01-01' AND '2024-05-06'", vec![1, 2]),
        ("at IN ('1500-01-01', '9999-12-31')", vec![1, 3]),
        ("at > '9999-12-31'", vec![]),
    ] {
        let sql = format!("SELECT id FROM t WHERE {condition} ORDER BY id");
        let found = DataFusionEngine::default()
            .query(
                &RequestContext::detached(),
                &sql,
                std::slice::from_ref(&table),
            )
            .unwrap();
        let ids = found.batches.iter().flat_map(|batch| {
            let ids = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            ids.values().to_vec()
        });
        assert_eq!(ids.collect::<Vec<_>>(), want, "{condition}");
    }
}

/// Write a Parquet file split into row groups of `rg_size` rows (so row-group skipping has
/// something to skip). ArrowWriter writes per-row-group column statistics by default.
fn write_parquet_rg(path: &Path, fields: Vec<Field>, cols: Vec<ArrayRef>, rg_size: usize) {
    let schema = Arc::new(ArrowSchema::new(fields));
    let batch = RecordBatch::try_new(schema.clone(), cols).unwrap();
    let props = parquet::file::properties::WriterProperties::builder()
        .set_max_row_group_row_count(Some(rg_size))
        .build();
    let mut w = ArrowWriter::try_new(fs::File::create(path).unwrap(), schema, Some(props)).unwrap();
    w.write(&batch).unwrap();
    w.close().unwrap();
}

#[test]
fn skips_row_groups_within_a_file() {
    let dir = tempfile::tempdir().unwrap();
    let tbl = dir.path().join("tbl");
    let meta = tbl.join("metadata");
    let data = tbl.join("data");
    fs::create_dir_all(&meta).unwrap();
    fs::create_dir_all(&data).unwrap();

    // One file, three row groups of 100 rows: x in [0..99], [1000..1099], [2000..2099].
    let p = data.join("multi.parquet");
    let ids: Vec<i64> = (0..100).chain(1000..1100).chain(2000..2100).collect();
    write_parquet_rg(
        &p,
        vec![id_field("x", DataType::Int64, false, 1)],
        vec![Arc::new(Int64Array::from(ids)) as ArrayRef],
        100,
    );
    // No manifest bounds → file-level pruning keeps the file; row-group skipping does the work.
    finalize_table(
        &tbl,
        &meta,
        vec![stats_entry(&p, 300, &[(1, 0)], &[], &[], &[])],
        serde_json::json!([{"id":1,"name":"x","required":true,"type":"long"}]),
    );

    let source = Source::detect(&tbl).unwrap();
    let engine = LocalReaderEngine::default();
    // x > 1500 → only the third row group ([2000..2099]) can match.
    let res = engine
        .scan(
            &RequestContext::detached(),
            &source,
            &filter("x", FilterOp::Gt, "1500"),
        )
        .unwrap();
    assert_eq!(
        res.scanned_rows, 100,
        "read only the one matching row group of 300"
    );
    assert_eq!(res.matched_rows, 100);

    // A filter matching everything reads all three row groups (no skipping).
    let res = engine
        .scan(
            &RequestContext::detached(),
            &source,
            &filter("x", FilterOp::Ge, "0"),
        )
        .unwrap();
    assert_eq!(res.scanned_rows, 300, "no row group excluded");
}

/// A manifest schema carrying the data_file `partition` struct (a single `id_bucket` int), for
/// the transform-partition pruning test.
const MANIFEST_PART_SCHEMA: &str = r#"{"type":"record","name":"manifest_entry","fields":[
  {"name":"status","type":"int"},
  {"name":"data_file","type":{"type":"record","name":"dfp","fields":[
    {"name":"content","type":"int"},
    {"name":"file_path","type":"string"},
    {"name":"file_format","type":"string"},
    {"name":"partition","type":{"type":"record","name":"pt","fields":[{"name":"id_bucket","type":"int"}]}}]}}]}"#;

#[test]
fn prunes_by_bucket_partition() {
    let dir = tempfile::tempdir().unwrap();
    let tbl = dir.path().join("tbl");
    let meta = tbl.join("metadata");
    let data = tbl.join("data");
    fs::create_dir_all(&meta).unwrap();
    fs::create_dir_all(&data).unwrap();

    // Table partitioned by bucket[16] on `id`. File A declares bucket 3 (34 hashes to bucket 3);
    // file B declares bucket 5. No column bounds → only partition pruning can skip a file.
    let mk = |name: &str, ids: Vec<i64>| -> std::path::PathBuf {
        let p = data.join(name);
        write_parquet(
            &p,
            vec![id_field("id", DataType::Int64, false, 1)],
            vec![Arc::new(Int64Array::from(ids)) as ArrayRef],
        );
        p
    };
    let fa = mk("a.parquet", vec![34]);
    let fb = mk("b.parquet", vec![99, 100]);
    let part_entry = |p: &std::path::Path, bucket: i32| {
        Value::Record(vec![
            ("status".into(), Value::Int(1)),
            (
                "data_file".into(),
                Value::Record(vec![
                    ("content".into(), Value::Int(0)),
                    ("file_path".into(), Value::String(p.display().to_string())),
                    ("file_format".into(), Value::String("PARQUET".into())),
                    (
                        "partition".into(),
                        Value::Record(vec![("id_bucket".into(), Value::Int(bucket))]),
                    ),
                ]),
            ),
        ])
    };
    let manifest = meta.join("manifest-1.avro");
    write_avro(
        &manifest,
        MANIFEST_PART_SCHEMA,
        vec![part_entry(&fa, 3), part_entry(&fb, 5)],
    );
    let snap = meta.join("snap-1.avro");
    write_avro(
        &snap,
        MANIFEST_LIST_SCHEMA,
        vec![Value::Record(vec![
            (
                "manifest_path".into(),
                Value::String(manifest.display().to_string()),
            ),
            ("content".into(), Value::Int(0)),
        ])],
    );
    let metadata = serde_json::json!({
        "format-version": 2,
        "table-uuid": "00000000-0000-0000-0000-000000000000",
        "location": tbl.display().to_string(),
        "current-snapshot-id": 1,
        "current-schema-id": 0,
        "schemas": [ { "schema-id": 0, "type": "struct", "fields": [
            {"id": 1, "name": "id", "required": true, "type": "long"}
        ] } ],
        "default-spec-id": 0,
        "partition-specs": [ { "spec-id": 0, "fields": [
            {"source-id": 1, "field-id": 1000, "name": "id_bucket", "transform": "bucket[16]"}
        ] } ],
        "snapshots": [ { "snapshot-id": 1, "manifest-list": snap.display().to_string() } ]
    });
    fs::write(
        meta.join("v1.metadata.json"),
        serde_json::to_vec_pretty(&metadata).unwrap(),
    )
    .unwrap();
    fs::write(meta.join("version-hint.text"), "1").unwrap();

    let source = Source::detect(&tbl).unwrap();
    let engine = LocalReaderEngine::default();

    // id = 34 → bucket 3 → only file A (bucket 3) can match; file B (bucket 5) is pruned.
    let res = engine
        .scan(
            &RequestContext::detached(),
            &source,
            &filter("id", FilterOp::Eq, "34"),
        )
        .unwrap();
    assert_eq!(
        res.scanned_rows, 1,
        "only file A read; file B pruned by bucket"
    );
    assert_eq!(res.matched_rows, 1);

    // A range filter can't prune across a bucket transform → both files read (3 rows).
    let res = engine
        .scan(
            &RequestContext::detached(),
            &source,
            &filter("id", FilterOp::Gt, "0"),
        )
        .unwrap();
    assert_eq!(res.scanned_rows, 3, "range op: no bucket pruning");
}

/// A table whose two data files were written under bucket[16] on `id`: `a.parquet` holds id 34,
/// in bucket 3, and `b.parquet` ids 10 and 100, declared in bucket 5 — a range that holds 34, so
/// its own statistics can't skip it for `id = 34` and its partition value can. Each manifest entry
/// carries its bucket as its partition tuple and no column bounds. `specs` are the metadata's
/// partition specs and `default` its default spec's id.
fn build_bucketed_table(dir: &Path, specs: serde_json::Value, default: i64) -> PathBuf {
    let tbl = dir.join("tbl");
    let meta = tbl.join("metadata");
    let data = tbl.join("data");
    fs::create_dir_all(&meta).unwrap();
    fs::create_dir_all(&data).unwrap();
    let mut entries = Vec::new();
    for (name, ids, bucket) in [("a", vec![34], 3), ("b", vec![10, 100], 5)] {
        let path = data.join(format!("{name}.parquet"));
        write_parquet(
            &path,
            vec![id_field("id", DataType::Int64, false, 1)],
            vec![Arc::new(Int64Array::from(ids)) as ArrayRef],
        );
        entries.push(Value::Record(vec![
            ("status".into(), Value::Int(1)),
            (
                "data_file".into(),
                Value::Record(vec![
                    ("content".into(), Value::Int(0)),
                    (
                        "file_path".into(),
                        Value::String(path.display().to_string()),
                    ),
                    ("file_format".into(), Value::String("PARQUET".into())),
                    (
                        "partition".into(),
                        Value::Record(vec![("id_bucket".into(), Value::Int(bucket))]),
                    ),
                ]),
            ),
        ]));
    }
    let manifest = meta.join("manifest-1.avro");
    write_avro(&manifest, MANIFEST_PART_SCHEMA, entries);
    let snap = meta.join("snap-1.avro");
    write_avro(
        &snap,
        MANIFEST_LIST_SCHEMA,
        vec![Value::Record(vec![
            (
                "manifest_path".into(),
                Value::String(manifest.display().to_string()),
            ),
            ("content".into(), Value::Int(0)),
        ])],
    );
    let metadata = serde_json::json!({
        "format-version": 2,
        "table-uuid": "00000000-0000-0000-0000-000000000000",
        "location": tbl.display().to_string(),
        "current-snapshot-id": 1,
        "current-schema-id": 0,
        "schemas": [ { "schema-id": 0, "type": "struct", "fields": [
            {"id": 1, "name": "id", "required": true, "type": "long"}
        ] } ],
        "default-spec-id": default,
        "partition-specs": specs,
        "snapshots": [ { "snapshot-id": 1, "manifest-list": snap.display().to_string() } ]
    });
    fs::write(
        meta.join("v1.metadata.json"),
        serde_json::to_vec_pretty(&metadata).unwrap(),
    )
    .unwrap();
    fs::write(meta.join("version-hint.text"), "1").unwrap();
    tbl
}

/// The partition specs of a table whose files were written under bucket[16] on `id` (spec 0) and
/// whose default is now identity on `id` (spec 1).
fn respecced() -> serde_json::Value {
    serde_json::json!([
        { "spec-id": 0, "fields": [
            {"source-id": 1, "field-id": 1000, "name": "id_bucket", "transform": "bucket[16]"}
        ] },
        { "spec-id": 1, "fields": [
            {"source-id": 1, "field-id": 1001, "name": "id", "transform": "identity"}
        ] }
    ])
}

/// A partition tuple carries no spec id, so once a table has had more than one partition spec, a
/// file's tuple is not read as the default spec's: here the files' tuples are spec 0's buckets,
/// which the default spec (identity on `id`) would read as ids, and `id = 34` would skip the file
/// that holds it. The filter reads both files and finds its row; with one spec, the bucket still
/// skips `b.parquet`.
#[test]
fn partition_values_prune_nothing_once_the_spec_has_changed() {
    let dir = tempfile::tempdir().unwrap();
    let source = Source::detect(build_bucketed_table(dir.path(), respecced(), 1)).unwrap();
    let res = LocalReaderEngine::default()
        .scan(
            &RequestContext::detached(),
            &source,
            &filter("id", FilterOp::Eq, "34"),
        )
        .unwrap();
    assert_eq!((res.matched_rows, res.scanned_rows), (1, 3));

    let dir = tempfile::tempdir().unwrap();
    let one = serde_json::json!([respecced()[0].clone()]);
    let source = Source::detect(build_bucketed_table(dir.path(), one, 0)).unwrap();
    let res = LocalReaderEngine::default()
        .scan(
            &RequestContext::detached(),
            &source,
            &filter("id", FilterOp::Eq, "34"),
        )
        .unwrap();
    assert_eq!((res.matched_rows, res.scanned_rows), (1, 1));
}

/// Build a table at `format-version` `version`, optionally carrying a **deletion vector**: a
/// delete-manifest entry whose `file_format` is `puffin`, which is how Iceberg v3 represents
/// positional deletes. The reader parses Parquet delete files only, so the DV would be dropped —
/// and a dropped delete makes deleted rows reappear as live ones.
fn build_table_with_format_version(dir: &Path, version: i64, deletion_vector: bool) -> PathBuf {
    let tbl = dir.join("tbl");
    let meta = tbl.join("metadata");
    let data = tbl.join("data");
    fs::create_dir_all(&meta).unwrap();
    fs::create_dir_all(&data).unwrap();

    let data_parquet = data.join("data-1.parquet");
    write_data_parquet(&data_parquet, vec![1, 2, 3], vec!["ada", "grace", "linus"]);

    let entry = |content: i32, path: &Path, file_format: &str| {
        Value::Record(vec![
            ("status".into(), Value::Int(1)),
            (
                "data_file".into(),
                Value::Record(vec![
                    ("content".into(), Value::Int(content)),
                    (
                        "file_path".into(),
                        Value::String(path.display().to_string()),
                    ),
                    ("file_format".into(), Value::String(file_format.into())),
                ]),
            ),
        ])
    };

    let manifest = meta.join("manifest-1.avro");
    write_avro(
        &manifest,
        MANIFEST_SCHEMA,
        vec![entry(0, &data_parquet, "PARQUET")],
    );
    let mut list = vec![Value::Record(vec![
        (
            "manifest_path".into(),
            Value::String(manifest.display().to_string()),
        ),
        ("content".into(), Value::Int(0)),
    ])];

    if deletion_vector {
        // The DV blob itself is never opened — the reader refuses at plan time, on the manifest
        // entry alone — so its bytes do not need to be a real Puffin file.
        let dv = data.join("deletes-1.puffin");
        fs::write(&dv, b"PFA1").unwrap();
        let del_manifest = meta.join("manifest-del-1.avro");
        write_avro(
            &del_manifest,
            MANIFEST_SCHEMA,
            vec![entry(1, &dv, "PUFFIN")],
        );
        list.push(Value::Record(vec![
            (
                "manifest_path".into(),
                Value::String(del_manifest.display().to_string()),
            ),
            ("content".into(), Value::Int(1)),
        ]));
    }

    let snap = meta.join("snap-1.avro");
    write_avro(&snap, MANIFEST_LIST_SCHEMA, list);

    let metadata = serde_json::json!({
        "format-version": version,
        "table-uuid": "00000000-0000-0000-0000-000000000000",
        "location": tbl.display().to_string(),
        "current-snapshot-id": 1,
        "snapshots": [ { "snapshot-id": 1, "manifest-list": snap.display().to_string() } ]
    });
    fs::write(
        meta.join("v1.metadata.json"),
        serde_json::to_vec_pretty(&metadata).unwrap(),
    )
    .unwrap();
    fs::write(meta.join("version-hint.text"), "1").unwrap();
    tbl
}

#[test]
fn deletion_vectors_are_refused_rather_than_silently_dropped() {
    // The failure this guards is not "unsupported table" — it is a table that reads *successfully*
    // and returns rows the writer deleted, with a row count still reported as exact.
    let dir = tempfile::tempdir().unwrap();
    let tbl = build_table_with_format_version(dir.path(), 3, true);

    let err = lakeleto::iceberg::plan(&tbl).unwrap_err();
    assert!(
        matches!(err, lakeleto::error::EngineError::UnsupportedFormat { .. }),
        "expected UnsupportedFormat, got: {err:?}"
    );
    let msg = err.to_string();
    for want in ["delete file", "puffin", "deletion vector"] {
        assert!(
            msg.to_lowercase().contains(want),
            "refusal should name {want:?} so the user can act on it; got: {msg}"
        );
    }

    // The refusal has to hold through the engine too, not just the planner — that is the path a
    // user actually reaches, and it is where a silently-wrong answer would have been served.
    let source = Source::resolve(tbl.display().to_string().as_str(), None).unwrap();
    assert_eq!(source.format, Format::Iceberg);
    let engine = LocalReaderEngine::default();
    assert!(engine.schema(&RequestContext::detached(), &source).is_err());
    assert!(engine
        .preview(&RequestContext::detached(), &source, 10)
        .is_err());
}

#[test]
fn v3_without_deletion_vectors_reads_and_reports_its_version() {
    // The complement of the refusal above, and the reason it is scoped to deletion vectors rather
    // than to the version: a v3 table that uses none of v3's unmodelled features reads exactly
    // right, and refusing it wholesale would break tables that work today.
    let dir = tempfile::tempdir().unwrap();
    let tbl = build_table_with_format_version(dir.path(), 3, false);

    let plan = lakeleto::iceberg::plan(&tbl).unwrap();
    assert_eq!(plan.format_version, 3);
    assert_eq!(plan.files.len(), 1);

    let source = Source::resolve(tbl.display().to_string().as_str(), None).unwrap();
    let rows = LocalReaderEngine::default()
        .preview(&RequestContext::detached(), &source, 10)
        .unwrap();
    assert_eq!(rows.num_rows(), 3);
}

#[test]
fn v2_tables_still_report_format_version_two() {
    let dir = tempfile::tempdir().unwrap();
    let tbl = build_table(dir.path());
    assert_eq!(lakeleto::iceberg::plan(&tbl).unwrap().format_version, 2);
}

/// A window longer than one batch takes every batch it spans, not just the first. The reader hands
/// over 8,192 rows at a time, so a 10,000-row window is two batches.
#[test]
fn a_window_longer_than_a_batch_takes_every_batch() {
    let dir = tempfile::tempdir().unwrap();
    let tbl = dir.path().join("tbl");
    let meta = tbl.join("metadata");
    let data = tbl.join("data");
    fs::create_dir_all(&meta).unwrap();
    fs::create_dir_all(&data).unwrap();
    let file = data.join("big.parquet");
    write_parquet(
        &file,
        vec![id_field("x", DataType::Int64, false, 1)],
        vec![Arc::new(Int64Array::from_iter_values(0..12_000)) as ArrayRef],
    );
    finalize_table(
        &tbl,
        &meta,
        vec![stats_entry(&file, 12_000, &[(1, 0)], &[], &[], &[])],
        serde_json::json!([{ "id": 1, "name": "x", "required": true, "type": "long" }]),
    );
    let source = Source::detect(&tbl).unwrap();
    let rows = LocalReaderEngine::default()
        .preview(&RequestContext::detached(), &source, 10_000)
        .unwrap();
    assert_eq!(rows.num_rows(), 10_000);
    let last = rows.batches.last().unwrap();
    let ids = last
        .column_by_name("x")
        .unwrap()
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!(ids.value(ids.len() - 1), 9_999);
}

// ---- snapshots, described by their metadata ---------------------------------------------

/// A manifest list naming `manifests` (path, content: 0 data, 1 deletes).
fn write_manifest_list(path: &Path, manifests: &[(&Path, i32)]) {
    write_avro(
        path,
        MANIFEST_LIST_SCHEMA,
        manifests
            .iter()
            .map(|(m, content)| {
                Value::Record(vec![
                    (
                        "manifest_path".into(),
                        Value::String(m.display().to_string()),
                    ),
                    ("content".into(), Value::Int(*content)),
                ])
            })
            .collect(),
    );
}

/// A table written twice, with every statistic a writer records, and **no data file at all**: a
/// snapshot is described by its metadata, so none is needed, and none can be read.
///
/// - Snapshot 1, at 1000 ms, schema 0 (`x long`, `s string`, `f double`): file `a`, 11 rows, `x`
///   0–10, one null `s`, `f` 0.5–2.5 with no NaN counted.
/// - Snapshot 2, at 2000 ms, schema 1 adds `y int`: file `b` too, 11 rows, `x` 100–110, `y`
///   7–9, and `f` with no NaN count recorded.
fn build_snapshotted_table(dir: &Path) -> PathBuf {
    let tbl = dir.join("snapped");
    let meta = tbl.join("metadata");
    fs::create_dir_all(&meta).unwrap();
    fs::create_dir_all(tbl.join("data")).unwrap();
    let a = tbl.join("data/a.parquet");
    let b = tbl.join("data/b.parquet");
    let le32 = |v: i32| v.to_le_bytes().to_vec();
    let f64le = |v: f64| v.to_le_bytes().to_vec();
    let file_a = stats_entry(
        &a,
        11,
        &[(1, 0), (2, 1), (3, 0)],
        &[(3, 0)],
        &[(1, le64(0)), (2, b"aa".to_vec()), (3, f64le(0.5))],
        &[(1, le64(10)), (2, b"zz".to_vec()), (3, f64le(2.5))],
    );
    let file_b = stats_entry(
        &b,
        11,
        &[(1, 0), (2, 0), (3, 0), (4, 0)],
        &[],
        &[(1, le64(100)), (3, f64le(1.0)), (4, le32(7))],
        &[(1, le64(110)), (3, f64le(9.0)), (4, le32(9))],
    );
    let m1 = meta.join("manifest-1.avro");
    let m2 = meta.join("manifest-2.avro");
    write_avro(&m1, MANIFEST_STATS_SCHEMA, vec![file_a.clone()]);
    write_avro(&m2, MANIFEST_STATS_SCHEMA, vec![file_a, file_b]);
    let s1 = meta.join("snap-1.avro");
    let s2 = meta.join("snap-2.avro");
    write_manifest_list(&s1, &[(&m1, 0)]);
    write_manifest_list(&s2, &[(&m2, 0)]);
    let fields0 = serde_json::json!([
        {"id": 1, "name": "x", "required": true, "type": "long"},
        {"id": 2, "name": "s", "required": false, "type": "string"},
        {"id": 3, "name": "f", "required": false, "type": "double"}
    ]);
    let mut fields1 = fields0.as_array().unwrap().clone();
    fields1.push(serde_json::json!({"id": 4, "name": "y", "required": false, "type": "int"}));
    let metadata = serde_json::json!({
        "format-version": 2,
        "table-uuid": "00000000-0000-0000-0000-000000000002",
        "location": tbl.display().to_string(),
        "current-snapshot-id": 2,
        "current-schema-id": 1,
        "schemas": [
            {"schema-id": 0, "type": "struct", "fields": fields0},
            {"schema-id": 1, "type": "struct", "fields": fields1}
        ],
        "snapshots": [
            {"snapshot-id": 1, "timestamp-ms": 1000, "schema-id": 0,
             "manifest-list": s1.display().to_string()},
            {"snapshot-id": 2, "timestamp-ms": 2000, "schema-id": 1,
             "manifest-list": s2.display().to_string()}
        ],
        "snapshot-log": [
            {"timestamp-ms": 1000, "snapshot-id": 1},
            {"timestamp-ms": 2000, "snapshot-id": 2}
        ]
    });
    fs::write(
        meta.join("v2.metadata.json"),
        serde_json::to_vec_pretty(&metadata).unwrap(),
    )
    .unwrap();
    fs::write(meta.join("version-hint.text"), "2").unwrap();
    tbl
}

fn column(meta: &lakeleto::snapshot::TableMetadata, name: &str) -> lakeleto::diff::ColumnStats {
    meta.stats
        .iter()
        .find(|(n, _)| n == name)
        .map(|(_, s)| s.clone())
        .unwrap_or_else(|| panic!("no column {name}"))
}

#[test]
fn a_snapshot_is_described_by_its_manifests_with_its_own_schema() {
    use lakeleto::snapshot::SnapshotRef;
    let dir = tempfile::tempdir().unwrap();
    let tbl = build_snapshotted_table(dir.path());
    let source = Source::detect(&tbl).unwrap();
    let engine = LocalReaderEngine::default();
    let ctx = RequestContext::detached();

    let one = engine
        .metadata(&ctx, &source, Some(&SnapshotRef::Id(1)))
        .unwrap();
    assert_eq!(one.snapshot.as_deref(), Some("1"));
    assert_eq!(one.committed_ms, Some(1000));
    assert_eq!((one.rows, one.files), (Some(11), 1));
    let names: Vec<_> = one.columns.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(names, ["x", "s", "f"], "snapshot 1's own schema");
    let x = column(&one, "x");
    assert_eq!(
        (x.nulls, x.min.as_deref(), x.max.as_deref()),
        (Some(0), Some("0"), Some("10"))
    );
    let s = column(&one, "s");
    assert_eq!((s.nulls, s.min, s.max), (Some(1), None, None));
    assert!(
        one.notes.iter().any(|n| n.contains("truncates")),
        "{:?}",
        one.notes
    );
    let f = column(&one, "f");
    assert_eq!(
        (f.min.as_deref(), f.max.as_deref()),
        (Some("0.5"), Some("2.5"))
    );

    let now = engine.metadata(&ctx, &source, None).unwrap();
    assert_eq!(now.snapshot.as_deref(), Some("2"));
    assert_eq!((now.rows, now.files), (Some(22), 2));
    let names: Vec<_> = now.columns.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(names, ["x", "s", "f", "y"]);
    let x = column(&now, "x");
    assert_eq!(
        (x.min.as_deref(), x.max.as_deref()),
        (Some("0"), Some("110"))
    );
    // File `a` predates `y` and records nothing of it. A manifest that records nothing reads the
    // same as one whose writer kept no metrics for the column, so `y` is not given: unknown,
    // never guessed to be all nulls.
    let y = column(&now, "y");
    assert_eq!((y.nulls, y.min, y.max), (None, None, None));
    // File `b` counted no NaN in `f`, so its bounds could leave one out: none are given.
    let f = column(&now, "f");
    assert_eq!((f.min, f.max), (None, None));
    // Each statistic left out is said why.
    let notes = now.notes.join("\n");
    for why in ["NaN", "no null count", "no bounds"] {
        assert!(notes.contains(why), "{why}: {notes}");
    }

    // No data file was needed, and none exists.
    assert_eq!(fs::read_dir(tbl.join("data")).unwrap().count(), 0);
}

/// The table now has its current schema, which a schema change makes without a snapshot; a
/// snapshot has the schema it records. One that records none, or one whose schema is gone from the
/// metadata, is refused: which columns it was written with is not recorded.
#[test]
fn a_snapshot_has_its_own_schema_and_the_table_now_its_current_one() {
    use lakeleto::snapshot::SnapshotRef;
    let dir = tempfile::tempdir().unwrap();
    let tbl = build_snapshotted_table(dir.path());
    let path = tbl.join("metadata/v2.metadata.json");
    let rewrite = |change: &dyn Fn(&mut serde_json::Value)| {
        let mut meta: serde_json::Value =
            serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
        change(&mut meta);
        fs::write(&path, serde_json::to_vec(&meta).unwrap()).unwrap();
    };
    let engine = LocalReaderEngine::default();
    let ctx = RequestContext::detached();
    let names = |at: Option<&SnapshotRef>| -> Vec<String> {
        let source = Source::detect(&tbl).unwrap();
        let meta = engine.metadata(&ctx, &source, at).unwrap();
        meta.columns.into_iter().map(|c| c.name).collect()
    };

    // A column added after the current snapshot: in the table now, not in that snapshot.
    rewrite(&|meta| {
        let mut fields = meta["schemas"][1]["fields"].as_array().unwrap().clone();
        fields.push(serde_json::json!({"id": 5, "name": "z", "required": false, "type": "long"}));
        meta["schemas"]
            .as_array_mut()
            .unwrap()
            .push(serde_json::json!({"schema-id": 2, "type": "struct", "fields": fields}));
        meta["current-schema-id"] = serde_json::json!(2);
    });
    assert_eq!(names(None), ["x", "s", "f", "y", "z"]);
    assert_eq!(names(Some(&SnapshotRef::Id(2))), ["x", "s", "f", "y"]);

    // Snapshot 1 records no schema-id: refused, since its writer kept no schema history.
    rewrite(&|meta| {
        meta["snapshots"][0]
            .as_object_mut()
            .unwrap()
            .remove("schema-id");
    });
    let source = Source::detect(&tbl).unwrap();
    let err = engine
        .metadata(&ctx, &source, Some(&SnapshotRef::Id(1)))
        .unwrap_err()
        .to_string();
    assert!(err.contains("records no schema-id"), "{err}");
    // One whose schema is gone from the metadata is refused too.
    rewrite(&|meta| {
        meta["snapshots"][1]["schema-id"] = serde_json::json!(9);
    });
    let source = Source::detect(&tbl).unwrap();
    let err = engine
        .metadata(&ctx, &source, Some(&SnapshotRef::Id(2)))
        .unwrap_err()
        .to_string();
    assert!(err.contains("schema 9"), "{err}");
    // Even with one schema listed, or a v1 table's legacy `schema` alone: a later writer's list
    // starts at the schema it found, not at the one the snapshot was written with.
    let refused = |change: &dyn Fn(&mut serde_json::Value)| {
        rewrite(change);
        let source = Source::detect(&tbl).unwrap();
        let err = engine
            .metadata(&ctx, &source, Some(&SnapshotRef::Id(1)))
            .unwrap_err()
            .to_string();
        assert!(err.contains("records no schema-id"), "{err}");
    };
    refused(&|meta| {
        let first = meta["schemas"][0].clone();
        meta["schemas"] = serde_json::json!([first]);
        meta["current-schema-id"] = serde_json::json!(0);
    });
    refused(&|meta| {
        let only = meta["schemas"][0].clone();
        let object = meta.as_object_mut().unwrap();
        object.remove("schemas");
        object.remove("current-schema-id");
        object.insert("schema".to_string(), only);
        meta["format-version"] = serde_json::json!(1);
    });
    // The table now still has its current schema.
    assert_eq!(names(None), ["x", "s", "f"]);
}

#[test]
fn an_instant_names_the_snapshot_its_log_says_was_current() {
    use lakeleto::snapshot::SnapshotRef;
    let dir = tempfile::tempdir().unwrap();
    let tbl = build_snapshotted_table(dir.path());
    let source = Source::detect(&tbl).unwrap();
    let engine = LocalReaderEngine::default();
    let ctx = RequestContext::detached();
    let at = |ms: i64| SnapshotRef::At {
        ms,
        text: format!("{ms}ms"),
    };
    let snapshot = |ms| {
        engine
            .metadata(&ctx, &source, Some(&at(ms)))
            .map(|m| m.snapshot.unwrap())
    };
    assert_eq!(snapshot(1000).unwrap(), "1");
    assert_eq!(snapshot(1999).unwrap(), "1");
    assert_eq!(snapshot(2000).unwrap(), "2");
    let before = snapshot(999).unwrap_err().to_string();
    assert!(before.contains("had no snapshot at 999ms"), "{before}");

    let missing = engine
        .metadata(&ctx, &source, Some(&SnapshotRef::Id(99)))
        .unwrap_err()
        .to_string();
    assert!(missing.contains("no snapshot 99"), "{missing}");
    assert!(missing.contains("2, 1"), "names the ones it has: {missing}");
}

/// Delete files remove rows only reading them would count: rows and column statistics are left
/// unknown, never taken from the data files' manifests as if nothing were deleted.
#[test]
fn a_snapshot_with_delete_files_counts_no_rows_by_metadata() {
    let dir = tempfile::tempdir().unwrap();
    let tbl = build_snapshotted_table(dir.path());
    let meta = tbl.join("metadata");
    let deletes = meta.join("deletes.avro");
    write_avro(
        &deletes,
        MANIFEST_SCHEMA,
        vec![Value::Record(vec![
            ("status".into(), Value::Int(1)),
            (
                "data_file".into(),
                Value::Record(vec![
                    ("content".into(), Value::Int(1)),
                    ("file_path".into(), Value::String("pos-del.parquet".into())),
                    ("file_format".into(), Value::String("PARQUET".into())),
                ]),
            ),
        ])],
    );
    write_manifest_list(
        &meta.join("snap-2.avro"),
        &[(&meta.join("manifest-2.avro"), 0), (&deletes, 1)],
    );
    let source = Source::detect(&tbl).unwrap();
    let now = LocalReaderEngine::default()
        .metadata(&RequestContext::detached(), &source, None)
        .unwrap();
    assert_eq!(now.rows, None);
    assert_eq!(column(&now, "x").nulls, None);
    assert_eq!(column(&now, "x").max, None);
    assert!(
        now.notes.iter().any(|n| n.contains("delete file")),
        "{:?}",
        now.notes
    );
}

/// `diff` of a snapshot with the table now: both by metadata, the schema the snapshot was written
/// with against today's, and what changed between them, found as it would be from the rows.
#[test]
fn diff_compares_a_snapshot_with_the_table_now() {
    use lakeleto::diff::{diff_snapshots, Change, DiffOptions, StatsMethod};
    use lakeleto::snapshot::SnapshotRef;
    let dir = tempfile::tempdir().unwrap();
    let tbl = build_snapshotted_table(dir.path());
    let source = Source::detect(&tbl).unwrap();
    let report = diff_snapshots(
        &RequestContext::detached(),
        &lakeleto::EngineRegistry::local(),
        (&source, Some(&SnapshotRef::Id(1))),
        (&source, None),
        &DiffOptions::default(),
    )
    .unwrap();
    assert_eq!(report.stats.method, StatsMethod::Metadata);
    assert_eq!(report.left.snapshot.as_deref(), Some("1"));
    assert_eq!(report.right.snapshot.as_deref(), Some("2"));
    assert_eq!((report.rows.left, report.rows.right), (Some(11), Some(22)));
    assert_eq!(
        report.stats.left_rows_read + report.stats.right_rows_read,
        0
    );
    for change in [Change::AddedColumn, Change::RowCount, Change::Stats] {
        assert!(
            report.found.contains(&change),
            "{change:?}: {:?}",
            report.found
        );
    }
    // Rows are read, and a snapshot is compared by its metadata: refused, naming both.
    let keyed = diff_snapshots(
        &RequestContext::detached(),
        &lakeleto::EngineRegistry::local(),
        (&source, Some(&SnapshotRef::Id(1))),
        (&source, None),
        &DiffOptions {
            key: vec!["x".into()],
            ..DiffOptions::default()
        },
    )
    .unwrap_err()
    .to_string();
    assert!(
        keyed.contains("`--key`") && keyed.contains("metadata"),
        "{keyed}"
    );
}

// ---- SQL reads the table as the grid does ----------------------------------------------

/// The SQL engine reads an Iceberg table a data file at a time, through the reader the grid uses.
/// Each fixture's columns, rows, count and windows through SQL are the grid's: deletes of either
/// kind applied, an evolved schema unified, a flattened struct spread out, ties kept in the
/// table's order across its files, and a file it cannot read refused as the grid refuses it.
#[cfg(feature = "sql")]
mod sql {
    use super::*;
    use arrow_array::StructArray;
    use arrow_schema::{Fields, SchemaRef};
    use lakeleto::engine::sql::DataFusionEngine;
    use lakeleto::engine::{NamedSource, SortSpec};

    type Rows = Vec<Vec<Option<String>>>;

    fn at(tbl: &Path) -> Source {
        Source::detect(tbl).unwrap()
    }

    /// Every row of `batches` as text, a cell at a time: `None` for null.
    fn cells(batches: &[RecordBatch]) -> Rows {
        let mut rows = Vec::new();
        for batch in batches {
            let columns: Vec<_> = batch
                .columns()
                .iter()
                .map(|c| arrow_cast::cast(c, &DataType::Utf8).unwrap())
                .collect();
            for row in 0..batch.num_rows() {
                rows.push(
                    columns
                        .iter()
                        .map(|c| {
                            let c = c.as_any().downcast_ref::<StringArray>().unwrap();
                            c.is_valid(row).then(|| c.value(row).to_string())
                        })
                        .collect(),
                );
            }
        }
        rows
    }

    /// `sql` over `source` as table `t`.
    fn run(source: &Source, sql: &str) -> lakeleto::Result<(SchemaRef, Vec<RecordBatch>)> {
        let tables = [NamedSource {
            name: "t".into(),
            source: source.clone(),
        }];
        let out = DataFusionEngine::new().query(&RequestContext::detached(), sql, &tables)?;
        Ok((out.schema, out.batches))
    }

    fn query(source: &Source, sql: &str) -> Rows {
        cells(&run(source, sql).unwrap().1)
    }

    /// Each column's name and type.
    fn columns(schema: &ArrowSchema) -> Vec<(String, DataType)> {
        schema
            .fields()
            .iter()
            .map(|f| (f.name().clone(), f.data_type().clone()))
            .collect()
    }

    /// `source` through SQL is the grid's table: the same columns of the same types, the same rows
    /// (in any order for a query, in the grid's for the unsorted window the SQL engine's `scan`
    /// reads on one partition), the same count, and each column on its own. Returns the grid's
    /// rows, in its order.
    fn same_as_the_grid(source: &Source) -> Rows {
        let ctx = RequestContext::detached();
        let grid = LocalReaderEngine::default()
            .preview(&ctx, source, usize::MAX)
            .unwrap();
        let want = cells(&grid.batches);
        let (schema, _) = run(source, "SELECT * FROM t LIMIT 0").unwrap();
        assert_eq!(columns(&schema), columns(&grid.schema), "the columns");

        let mut all = query(source, "SELECT * FROM t");
        let mut sorted = want.clone();
        all.sort();
        sorted.sort();
        assert_eq!(all, sorted, "SELECT *");

        let window = DataFusionEngine::new()
            .scan(
                &ctx,
                source,
                &ScanSpec {
                    offset: 0,
                    limit: 1_000,
                    ..Default::default()
                },
            )
            .unwrap();
        assert_eq!(cells(&window.batch.batches), want, "the unsorted window");
        assert_eq!(window.matched_rows, want.len());

        assert_eq!(
            query(source, "SELECT count(*) FROM t"),
            [[Some(want.len().to_string())]],
            "count(*)"
        );
        for (i, field) in grid.schema.fields().iter().enumerate() {
            let mut column = query(source, &format!("SELECT \"{}\" FROM t", field.name()));
            let mut expected: Vec<_> = want.iter().map(|row| vec![row[i].clone()]).collect();
            column.sort();
            expected.sort();
            assert_eq!(column, expected, "column {}", field.name());
        }
        want
    }

    fn text(cells: &[&str]) -> Vec<Option<String>> {
        cells.iter().map(|c| Some(c.to_string())).collect()
    }

    #[test]
    fn a_minimal_table() {
        let dir = tempfile::tempdir().unwrap();
        let rows = same_as_the_grid(&at(&build_table(dir.path())));
        assert_eq!(
            rows,
            [
                text(&["1", "ada"]),
                text(&["2", "grace"]),
                text(&["3", "linus"])
            ]
        );
    }

    #[test]
    fn positional_deletes_are_applied() {
        let dir = tempfile::tempdir().unwrap();
        let rows = same_as_the_grid(&at(&build_table_with_deletes(dir.path())));
        let ids: Vec<_> = rows.iter().map(|r| r[0].clone().unwrap()).collect();
        assert_eq!(ids, ["1", "3", "4"]);
    }

    /// The equality delete is on `id`; a query of `name` alone still drops the rows it deletes.
    #[test]
    fn equality_deletes_are_applied_by_sequence_number() {
        let dir = tempfile::tempdir().unwrap();
        let tbl = at(&build_equality_delete_table(dir.path()));
        let rows = same_as_the_grid(&tbl);
        assert_eq!(
            rows,
            [text(&["1", "a"]), text(&["3", "c"]), text(&["2", "b2"])]
        );
        let mut names = query(&tbl, "SELECT name FROM t");
        names.sort();
        assert_eq!(names, [text(&["a"]), text(&["b2"]), text(&["c"])]);
    }

    /// A promoted type, a renamed column and a column a file predates, through SQL.
    #[test]
    fn an_evolved_schema_is_unified_by_field_id() {
        let dir = tempfile::tempdir().unwrap();
        let tbl = at(&build_evolved_table(dir.path()));
        let rows = same_as_the_grid(&tbl);
        assert_eq!(
            rows,
            [
                vec![Some("1".into()), Some("ada".into()), None],
                vec![Some("2".into()), Some("grace".into()), None],
                vec![Some("3".into()), Some("linus".into()), Some("42".into())],
            ]
        );
        assert_eq!(
            query(&tbl, "SELECT name FROM t WHERE score = 42"),
            [text(&["linus"])]
        );
    }

    /// A struct column read flattened: SQL spreads it into the columns, names and nulls the grid
    /// does, over the table SQL now reads itself rather than the grid's flattened copy.
    #[test]
    fn a_flattened_struct_column_is_the_grids() {
        let dir = tempfile::tempdir().unwrap();
        let tbl = dir.path().join("people");
        let data = tbl.join("data");
        let meta = tbl.join("metadata");
        fs::create_dir_all(&data).unwrap();
        fs::create_dir_all(&meta).unwrap();
        let inner = Fields::from(vec![id_field("city", DataType::Utf8, true, 3)]);
        let user = StructArray::new(
            inner.clone(),
            vec![Arc::new(StringArray::from(vec![Some("oslo"), None, Some("lima")])) as ArrayRef],
            Some(vec![true, true, false].into()),
        );
        let file = data.join("people.parquet");
        write_parquet(
            &file,
            vec![
                id_field("id", DataType::Int64, false, 1),
                id_field("user", DataType::Struct(inner), true, 2),
            ],
            vec![
                Arc::new(Int64Array::from(vec![1, 2, 3])) as ArrayRef,
                Arc::new(user) as ArrayRef,
            ],
        );
        finalize_table(
            &tbl,
            &meta,
            vec![stats_entry(&file, 3, &[], &[], &[], &[])],
            serde_json::json!([
                { "id": 1, "name": "id", "required": true, "type": "long" },
                { "id": 2, "name": "user", "required": false, "type": {
                    "type": "struct",
                    "fields": [ { "id": 3, "name": "city", "required": false, "type": "string" } ]
                } }
            ]),
        );
        let flat = at(&tbl).with_flatten(Some(lakeleto::Flatten::All));
        let rows = same_as_the_grid(&flat);
        assert_eq!(
            rows,
            [
                vec![Some("1".into()), Some("oslo".into())],
                vec![Some("2".into()), None],
                vec![Some("3".into()), None],
            ]
        );
        assert_eq!(
            query(&flat, "SELECT id FROM t WHERE \"user.city\" = 'oslo'"),
            [text(&["1"])]
        );
    }

    /// Rows written to each data file, and how many files: 60,000 rows, past the depth at which
    /// a sorted window is read in two passes.
    const PER_FILE: i64 = 15_000;
    const FILES: i64 = 4;

    /// A table of four data files listed out of their names' order, each row's `id` its place in
    /// the table and its `grp` that place modulo 3, so every `grp` is tied across every file.
    fn build_tied_table(dir: &Path) -> PathBuf {
        let tbl = dir.join("tied");
        let data = tbl.join("data");
        let meta = tbl.join("metadata");
        fs::create_dir_all(&data).unwrap();
        fs::create_dir_all(&meta).unwrap();
        let mut entries = Vec::new();
        for (f, name) in ["d", "b", "a", "c"].iter().enumerate() {
            let file = data.join(format!("{name}.parquet"));
            let ids: Vec<i64> = (f as i64 * PER_FILE..(f as i64 + 1) * PER_FILE).collect();
            let grps: Vec<i64> = ids.iter().map(|i| i % 3).collect();
            write_parquet(
                &file,
                vec![
                    id_field("id", DataType::Int64, false, 1),
                    id_field("grp", DataType::Int64, false, 2),
                ],
                vec![
                    Arc::new(Int64Array::from(ids)) as ArrayRef,
                    Arc::new(Int64Array::from(grps)) as ArrayRef,
                ],
            );
            entries.push(stats_entry(&file, PER_FILE, &[], &[], &[], &[]));
        }
        finalize_table(
            &tbl,
            &meta,
            entries,
            serde_json::json!([
                { "id": 1, "name": "id", "required": true, "type": "long" },
                { "id": 2, "name": "grp", "required": true, "type": "long" }
            ]),
        );
        tbl
    }

    fn ids(rows: &Rows) -> Vec<i64> {
        rows.iter()
            .map(|r| r[0].as_ref().unwrap().parse().unwrap())
            .collect()
    }

    /// Over a table of several data files, read on as many partitions as the session plans for,
    /// a window is exact: unsorted, it crosses from one file into the next in the table's order;
    /// sorted by a key every file ties on, the tied rows come in the table's order, in a page
    /// inside a run of ties, one crossing from one key to the next, and one deep enough to be read
    /// in two passes.
    #[test]
    fn windows_over_several_data_files_are_exact_ties_and_all() {
        let dir = tempfile::tempdir().unwrap();
        let tbl = at(&build_tied_table(dir.path()));
        let rows = (PER_FILE * FILES) as usize;
        let sql = DataFusionEngine::new();
        let ctx = RequestContext::detached();

        let from = PER_FILE as usize - 50;
        let window = sql
            .scan(
                &ctx,
                &tbl,
                &ScanSpec {
                    offset: from,
                    limit: 100,
                    ..Default::default()
                },
            )
            .unwrap();
        let want: Vec<i64> = (from as i64..from as i64 + 100).collect();
        assert_eq!(ids(&cells(&window.batch.batches)), want, "unsorted");
        assert_eq!(window.matched_rows, rows);

        let mut order: Vec<i64> = (0..rows as i64).collect();
        order.sort_by_key(|&i| (i % 3, i));
        for offset in [0, rows / 7, rows / 3 - 50, rows - 5_000] {
            let window = sql
                .scan(
                    &ctx,
                    &tbl,
                    &ScanSpec {
                        offset,
                        limit: 100,
                        sort: Some(SortSpec {
                            column: "grp".into(),
                            descending: false,
                        }),
                        ..Default::default()
                    },
                )
                .unwrap();
            assert_eq!(
                ids(&cells(&window.batch.batches)),
                order[offset..offset + 100],
                "sorted, from row {offset}"
            );
            assert_eq!(window.matched_rows, rows);
        }
    }

    /// A data file the plan names but that is not there is refused through SQL as the grid
    /// refuses it, with the same kind of error, though SQL meets it only once the query reads it.
    #[test]
    fn a_missing_data_file_is_the_same_error_through_sql_as_in_the_grid() {
        let dir = tempfile::tempdir().unwrap();
        let tbl = build_tied_table(dir.path());
        fs::remove_file(tbl.join("data").join("a.parquet")).unwrap();
        let source = at(&tbl);
        let Err(grid) =
            LocalReaderEngine::default().preview(&RequestContext::detached(), &source, usize::MAX)
        else {
            panic!("the grid read a table with a data file missing");
        };
        let sql = run(&source, "SELECT count(*) FROM t").unwrap_err();
        assert!(matches!(grid, lakeleto::EngineError::Io(_)), "grid: {grid}");
        assert!(matches!(sql, lakeleto::EngineError::Io(_)), "sql: {sql}");
        assert_eq!(sql.to_string(), grid.to_string());
    }

    /// A table of three data files, `a`, `b` and `c`, of 100 rows each: an `id` (a long) of
    /// 0..100, 100..200 and 200..300, a `name` of `n` and the id in three digits, and the id as
    /// a `score` (a double), a `small` (an int) and a `ratio` (a float). Its manifest records each
    /// file's bounds on all five.
    fn build_ranged_table(dir: &Path) -> PathBuf {
        let tbl = dir.join("ranged");
        let data = tbl.join("data");
        let meta = tbl.join("metadata");
        fs::create_dir_all(&data).unwrap();
        fs::create_dir_all(&meta).unwrap();
        let mut entries = Vec::new();
        for (f, name) in ["a", "b", "c"].iter().enumerate() {
            let file = data.join(format!("{name}.parquet"));
            let (lo, hi) = (f as i64 * 100, f as i64 * 100 + 99);
            let ids: Vec<i64> = (lo..=hi).collect();
            let names: Vec<String> = ids.iter().map(|i| format!("n{i:03}")).collect();
            let scores: Vec<f64> = ids.iter().map(|&i| i as f64).collect();
            let smalls: Vec<i32> = ids.iter().map(|&i| i as i32).collect();
            let ratios: Vec<f32> = ids.iter().map(|&i| i as f32).collect();
            write_parquet(
                &file,
                vec![
                    id_field("id", DataType::Int64, false, 1),
                    id_field("name", DataType::Utf8, false, 2),
                    id_field("score", DataType::Float64, false, 3),
                    id_field("small", DataType::Int32, false, 4),
                    id_field("ratio", DataType::Float32, false, 5),
                ],
                vec![
                    Arc::new(Int64Array::from(ids)) as ArrayRef,
                    Arc::new(StringArray::from(names)) as ArrayRef,
                    Arc::new(Float64Array::from(scores)) as ArrayRef,
                    Arc::new(Int32Array::from(smalls)) as ArrayRef,
                    Arc::new(arrow_array::Float32Array::from(ratios)) as ArrayRef,
                ],
            );
            entries.push(stats_entry(
                &file,
                100,
                &[(1, 0), (2, 0), (3, 0), (4, 0), (5, 0)],
                &[(3, 0), (5, 0)],
                &[
                    (1, lo.to_le_bytes().to_vec()),
                    (2, format!("n{lo:03}").into_bytes()),
                    (3, (lo as f64).to_le_bytes().to_vec()),
                    (4, (lo as i32).to_le_bytes().to_vec()),
                    (5, (lo as f32).to_le_bytes().to_vec()),
                ],
                &[
                    (1, hi.to_le_bytes().to_vec()),
                    (2, format!("n{hi:03}").into_bytes()),
                    (3, (hi as f64).to_le_bytes().to_vec()),
                    (4, (hi as i32).to_le_bytes().to_vec()),
                    (5, (hi as f32).to_le_bytes().to_vec()),
                ],
            ));
        }
        finalize_table(
            &tbl,
            &meta,
            entries,
            serde_json::json!([
                { "id": 1, "name": "id", "required": true, "type": "long" },
                { "id": 2, "name": "name", "required": true, "type": "string" },
                { "id": 3, "name": "score", "required": true, "type": "double" },
                { "id": 4, "name": "small", "required": true, "type": "int" },
                { "id": 5, "name": "ratio", "required": true, "type": "float" }
            ]),
        );
        tbl
    }

    /// A filter of a column against a value skips the data files whose bounds rule it out, and
    /// still answers as the same filter written so nothing can prune by it. With `b.parquet` gone
    /// from disk, a query whose filters keep it off that file answers, and one that needs it
    /// fails, as the grid's read of a missing file does.
    #[test]
    fn a_filter_skips_the_data_files_their_bounds_rule_out() {
        let dir = tempfile::tempdir().unwrap();
        let path = build_ranged_table(dir.path());
        let tbl = at(&path);
        let sorted = |sql: &str| {
            let mut rows = query(&tbl, sql);
            rows.sort();
            rows
        };
        for (pruned, whole) in [
            ("id < 100", "abs(id) < 100"),
            ("id >= 250", "abs(id) >= 250"),
            ("id = 150", "abs(id) = 150"),
            ("150 > id", "150 > abs(id)"),
            ("id <> 5", "abs(id) <> 5"),
            ("id > 99 AND id < 201", "abs(id) > 99 AND abs(id) < 201"),
            ("name = 'n150'", "lower(name) = 'n150'"),
            ("name < 'n100'", "lower(name) < 'n100'"),
            ("score >= 199.5", "abs(score) >= 199.5"),
            ("score = 42", "abs(score) = 42"),
            ("small < 100", "abs(small) < 100"),
            ("small >= 150", "abs(small) >= 150"),
            ("ratio >= 199.5", "abs(ratio) >= 199.5"),
            ("ratio = 42", "abs(ratio) = 42"),
            ("id = 1000", "abs(id) = 1000"),
        ] {
            let got = sorted(&format!("SELECT * FROM t WHERE {pruned}"));
            let want = sorted(&format!("SELECT * FROM t WHERE {whole}"));
            assert_eq!(got, want, "{pruned}");
        }

        fs::remove_file(path.join("data").join("b.parquet")).unwrap();
        for (sql, n) in [
            ("SELECT count(*) FROM t WHERE id < 100", "100"),
            ("SELECT count(*) FROM t WHERE id >= 200", "100"),
            ("SELECT count(*) FROM t WHERE name > 'n199'", "100"),
            ("SELECT count(*) FROM t WHERE score <= 99.0", "100"),
            ("SELECT count(*) FROM t WHERE small < 100", "100"),
            ("SELECT count(*) FROM t WHERE ratio <= 99.0", "100"),
            ("SELECT count(*) FROM t WHERE 50 > id AND id >= 10", "40"),
            ("SELECT count(*) FROM t WHERE id = 1000", "0"),
        ] {
            let (_, got) = run(&tbl, sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
            assert_eq!(cells(&got), [[Some(n.to_string())]], "{sql}");
        }
        for sql in [
            "SELECT count(*) FROM t WHERE id >= 150",
            "SELECT count(*) FROM t WHERE abs(id) < 100",
            "SELECT count(*) FROM t WHERE id < 100 OR name = 'n150'",
        ] {
            let failed = run(&tbl, sql);
            assert!(
                matches!(failed, Err(lakeleto::EngineError::Io(_))),
                "{sql}: {failed:?}"
            );
        }
    }

    /// SQL compares integers exactly, and the statistics compare as doubles: past 2^53 a value
    /// and a bound that differ can round to the same double. A table of one file of one row, an
    /// `id` of 2^53 + 1 with bounds to match, answers a comparison with 2^53 as SQL does: its file
    /// is not skipped because the two round alike.
    #[test]
    fn an_integer_past_two_to_the_fifty_third_prunes_nothing_it_should_not() {
        let dir = tempfile::tempdir().unwrap();
        let tbl = dir.path().join("big");
        let (data, meta) = (tbl.join("data"), tbl.join("metadata"));
        fs::create_dir_all(&data).unwrap();
        fs::create_dir_all(&meta).unwrap();
        let big: i64 = (1 << 53) + 1;
        let file = data.join("a.parquet");
        write_parquet(
            &file,
            vec![id_field("id", DataType::Int64, false, 1)],
            vec![Arc::new(Int64Array::from(vec![big])) as ArrayRef],
        );
        let bound = vec![(1, big.to_le_bytes().to_vec())];
        let entry = stats_entry(&file, 1, &[(1, 0)], &[], &bound, &bound);
        finalize_table(
            &tbl,
            &meta,
            vec![entry],
            serde_json::json!([{ "id": 1, "name": "id", "required": true, "type": "long" }]),
        );
        let tbl = at(&tbl);
        for filter in [
            "id > 9007199254740992",
            "id <> 9007199254740992",
            "id = 9007199254740993",
            "id >= 9007199254740993",
            "id < 9007199254740994",
        ] {
            let sql = format!("SELECT count(*) FROM t WHERE {filter}");
            assert_eq!(query(&tbl, &sql), [[Some("1".to_string())]], "{filter}");
        }
    }

    /// Through SQL as in the grid, a table whose partition spec has changed since its files were
    /// written is not pruned by their partition values: `id = 34` finds its row.
    #[test]
    fn partition_values_prune_nothing_once_the_spec_has_changed() {
        let dir = tempfile::tempdir().unwrap();
        let tbl = at(&build_bucketed_table(dir.path(), respecced(), 1));
        let sql = "SELECT count(*) FROM t WHERE id = 34";
        assert_eq!(query(&tbl, sql), [[Some("1".to_string())]]);
    }

    /// A table of two data files of `id` and `score`, a double, whose manifest bounds leave NaN
    /// out, as Iceberg's do. `a.parquet` holds 1.0, 2.0 and a NaN, and its manifest records no
    /// NaN count for it, as a writer may leave out. `b.parquet` holds 5.0 and a NaN with its sign
    /// bit set (what x86 computes for 0.0 / 0.0), and counts it.
    fn build_nan_table(dir: &Path) -> PathBuf {
        let tbl = dir.join("nan");
        let (data, meta) = (tbl.join("data"), tbl.join("metadata"));
        fs::create_dir_all(&data).unwrap();
        fs::create_dir_all(&meta).unwrap();
        let negative_nan = f64::from_bits(0xfff8_0000_0000_0000);
        let mut entries = Vec::new();
        for (name, ids, scores, nans, (lo, hi)) in [
            (
                "a",
                vec![1i64, 2, 3],
                vec![1.0, 2.0, f64::NAN],
                vec![],
                (1.0f64, 2.0f64),
            ),
            (
                "b",
                vec![4, 5],
                vec![5.0, negative_nan],
                vec![(2, 1)],
                (5.0, 5.0),
            ),
        ] {
            let file = data.join(format!("{name}.parquet"));
            let (first, last) = (ids[0], ids[ids.len() - 1]);
            write_parquet(
                &file,
                vec![
                    id_field("id", DataType::Int64, false, 1),
                    id_field("score", DataType::Float64, false, 2),
                ],
                vec![
                    Arc::new(Int64Array::from(ids.clone())) as ArrayRef,
                    Arc::new(Float64Array::from(scores)) as ArrayRef,
                ],
            );
            entries.push(stats_entry(
                &file,
                ids.len() as i64,
                &[(1, 0), (2, 0)],
                &nans,
                &[
                    (1, first.to_le_bytes().to_vec()),
                    (2, lo.to_le_bytes().to_vec()),
                ],
                &[
                    (1, last.to_le_bytes().to_vec()),
                    (2, hi.to_le_bytes().to_vec()),
                ],
            ));
        }
        finalize_table(
            &tbl,
            &meta,
            entries,
            serde_json::json!([
                { "id": 1, "name": "id", "required": true, "type": "long" },
                { "id": 2, "name": "score", "required": true, "type": "double" }
            ]),
        );
        tbl
    }

    /// In SQL's order of doubles a NaN sorts above every number, and one with its sign bit set
    /// below every number; a file's bounds leave both out. A comparison a NaN can satisfy keeps
    /// every file not known to hold none, and each filter answers as the same filter written so
    /// nothing can prune by it (`OR id < 0`, which no row matches).
    #[test]
    fn a_nan_outside_a_files_bounds_is_still_found() {
        let dir = tempfile::tempdir().unwrap();
        let tbl = at(&build_nan_table(dir.path()));
        // The grid's filter orders a NaN as SQL does, and its pruning keeps to that too.
        let grid = LocalReaderEngine::default()
            .scan(
                &RequestContext::detached(),
                &tbl,
                &filter("score", FilterOp::Lt, "-1e300"),
            )
            .unwrap();
        assert_eq!(grid.matched_rows, 1);
        for (filter, n) in [
            ("score > 1e300", "1"),
            ("score >= 1e300", "1"),
            ("score < -1e300", "1"),
            ("score <= -1e300", "1"),
            ("score <> 2", "4"),
            ("score = 5", "1"),
        ] {
            let count =
                |filter: &str| query(&tbl, &format!("SELECT count(*) FROM t WHERE {filter}"));
            let whole = count(&format!("{filter} OR id < 0"));
            assert_eq!(whole, [[Some(n.to_string())]], "{filter} OR id < 0");
            assert_eq!(count(filter), whole, "{filter}");
        }
    }
}
