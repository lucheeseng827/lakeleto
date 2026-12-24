//! Where a data file's rows take each column from (`--features iceberg`), when the file is older
//! than the column, was written by something that knew no Iceberg field ids, or leaves out what its
//! partition says: tables written by Iceberg's own Java library, read as its own reader reads them,
//! and tables made here for what those do not have.
#![cfg(feature = "iceberg")]

use std::collections::HashMap;
use std::fs;
use std::path::Path;
use std::sync::Arc;

use apache_avro::types::Value;
use apache_avro::{to_avro_datum, Schema};
use arrow_array::types::Int32Type;
use arrow_array::{
    new_null_array, Array, ArrayRef, BinaryArray, Date32Array, Decimal128Array, DictionaryArray,
    Float32Array, Float64Array, Int32Array, Int64Array, LargeListArray, LargeStringArray,
    ListArray, MapArray, RecordBatch, StringArray, StructArray,
};
use arrow_buffer::OffsetBuffer;
use arrow_cast::display::{ArrayFormatter, FormatOptions};
use arrow_schema::{DataType, Field, Fields, Schema as ArrowSchema, TimeUnit};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::arrow_writer::ArrowWriterOptions;
use parquet::arrow::{add_encoded_arrow_schema_to_metadata, ArrowWriter};
use parquet::file::properties::WriterProperties;
use serde_json::json;

use lakeleto::engine::{Engine, FilterOp, FilterSpec, ScanSpec};
use lakeleto::{LocalReaderEngine, RequestContext, Source};

type Rows = Vec<Vec<Option<String>>>;

/// One file of a table made here, in a manifest of its own.
struct File {
    /// 0 for rows, 1 for the places of rows deleted, 2 for the keys of an equality delete.
    content: i32,
    seq: i64,
    /// `None` leaves the spec's id out of the manifest list, as a writer may.
    spec: Option<i32>,
    /// The partition's fields: each one's Avro type and value.
    partition: Vec<(serde_json::Value, Value)>,
    equality_ids: Vec<i32>,
    /// The columns the manifest records as null in every row, by field id.
    nulls: Vec<i32>,
    columns: Vec<(Field, ArrayRef)>,
}

impl File {
    fn rows(columns: Vec<(Field, ArrayRef)>) -> Self {
        File {
            content: 0,
            seq: 1,
            spec: Some(0),
            partition: Vec::new(),
            equality_ids: Vec::new(),
            nulls: Vec::new(),
            columns,
        }
    }

    /// An equality delete, later than every file of rows.
    fn deletes(ids: &[i32], columns: Vec<(Field, ArrayRef)>) -> Self {
        File {
            content: 2,
            seq: 2,
            equality_ids: ids.to_vec(),
            ..File::rows(columns)
        }
    }

    fn at(self, spec: i32, partition: Vec<(serde_json::Value, Value)>) -> Self {
        File {
            spec: Some(spec),
            partition,
            ..self
        }
    }
}

/// A column named `name`, of Iceberg field id `id`.
fn with_id(name: &str, id: i32, column: ArrayRef) -> (Field, ArrayRef) {
    let (field, column) = without_id(name, column);
    let id = HashMap::from([("PARQUET:field_id".to_string(), id.to_string())]);
    (field.with_metadata(id), column)
}

/// A column named `name`, as something that knows no field ids writes it.
fn without_id(name: &str, column: ArrayRef) -> (Field, ArrayRef) {
    (Field::new(name, column.data_type().clone(), true), column)
}

fn longs(values: &[i64]) -> ArrayRef {
    Arc::new(Int64Array::from(values.to_vec()))
}

fn texts(values: &[&str]) -> ArrayRef {
    Arc::new(StringArray::from(values.to_vec()))
}

fn text_type() -> serde_json::Value {
    json!("string")
}

fn text(value: &str) -> Value {
    Value::String(value.to_string())
}

/// Makes `schema` one the library writes by, of the same bytes: a `fixed` is no more than that, and
/// one defined again is its name.
fn known(schema: &mut serde_json::Value, defined: &mut Vec<serde_json::Value>) {
    if schema["type"] == "fixed" {
        schema.as_object_mut().unwrap().remove("logicalType");
        if defined.contains(&schema["name"]) {
            *schema = schema["name"].take();
        } else {
            defined.push(schema["name"].clone());
        }
    } else if let Some(of) = schema.as_object_mut() {
        of.values_mut().for_each(|s| known(s, defined));
    } else if let Some(all) = schema.as_array_mut() {
        all.iter_mut().for_each(|s| known(s, defined));
    }
}

/// An Avro file whose header has `schema` as it is written here, which may be one that the
/// library's own writer does not take.
fn avro(path: &Path, schema: &serde_json::Value, records: Vec<Value>) {
    let long = |n: usize| to_avro_datum(&Schema::Long, Value::Long(n as i64)).unwrap();
    let text = schema.to_string();
    let mut plain = schema.clone();
    known(&mut plain, &mut Vec::new());
    let known = Schema::parse(&plain).unwrap();
    let count = records.len();
    let rows = records
        .into_iter()
        .flat_map(|record| to_avro_datum(&known, record).unwrap())
        .collect::<Vec<_>>();
    let sync = [7; 16];
    let mut file = b"Obj\x01\x02".to_vec();
    for part in [b"avro.schema".as_slice(), text.as_bytes()] {
        file.extend(long(part.len()));
        file.extend(part);
    }
    file.push(0);
    file.extend(sync);
    file.extend(long(count));
    file.extend(long(rows.len()));
    file.extend(rows);
    file.extend(sync);
    fs::write(path, file).unwrap();
}

/// A table of `files` in `dir`, whose current schema has `fields` and whose metadata has `more`'s
/// keys besides (`partition-specs`, `properties`, …). A row group is two rows.
fn table(
    dir: &Path,
    fields: serde_json::Value,
    more: serde_json::Value,
    files: Vec<File>,
) -> Source {
    let root = dir.join("tbl");
    fs::create_dir_all(root.join("metadata")).unwrap();
    fs::create_dir_all(root.join("data")).unwrap();
    let mut list = Vec::new();
    for (n, file) in files.into_iter().enumerate() {
        let (fields, columns): (Vec<Field>, Vec<ArrayRef>) = file.columns.into_iter().unzip();
        let batch = RecordBatch::try_new(Arc::new(ArrowSchema::new(fields)), columns).unwrap();
        let path = format!("data/{n}.parquet");
        let two = WriterProperties::builder()
            .set_max_row_group_row_count(Some(2))
            .build();
        let out = fs::File::create(root.join(&path)).unwrap();
        let mut writer = ArrowWriter::try_new(out, batch.schema(), Some(two)).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();

        let (types, values): (Vec<_>, Vec<_>) = file.partition.into_iter().unzip();
        let slots: Vec<_> = (0..types.len()).map(|i| format!("p{i}")).collect();
        let schema = json!({"type": "record", "name": "manifest_entry", "fields": [
            {"name": "status", "type": "int"},
            {"name": "sequence_number", "type": "long"},
            {"name": "data_file", "type": {"type": "record", "name": "r2", "fields": [
                {"name": "content", "type": "int"},
                {"name": "file_path", "type": "string"},
                {"name": "file_format", "type": "string"},
                {"name": "record_count", "type": "long"},
                {"name": "equality_ids", "type": {"type": "array", "items": "int"}},
                {"name": "null_value_counts", "type": {"type": "array", "items":
                    {"type": "record", "name": "k121_v122", "fields": [
                        {"name": "key", "type": "int"},
                        {"name": "value", "type": "long"},
                    ]}}},
                {"name": "partition", "type": {"type": "record", "name": "r102", "fields":
                    slots.iter().zip(types).map(|(name, ty)| json!({"name": name, "type": ty}))
                        .collect::<Vec<_>>()}},
            ]}},
        ]});
        let null_count = |id| {
            Value::Record(vec![
                ("key".into(), Value::Int(id)),
                ("value".into(), Value::Long(batch.num_rows() as i64)),
            ])
        };
        let entry = Value::Record(vec![
            ("status".into(), Value::Int(1)),
            ("sequence_number".into(), Value::Long(file.seq)),
            (
                "data_file".into(),
                Value::Record(vec![
                    ("content".into(), Value::Int(file.content)),
                    ("file_path".into(), text(&path)),
                    ("file_format".into(), text("PARQUET")),
                    ("record_count".into(), Value::Long(batch.num_rows() as i64)),
                    (
                        "equality_ids".into(),
                        Value::Array(file.equality_ids.into_iter().map(Value::Int).collect()),
                    ),
                    (
                        "null_value_counts".into(),
                        Value::Array(file.nulls.into_iter().map(null_count).collect()),
                    ),
                    (
                        "partition".into(),
                        Value::Record(slots.into_iter().zip(values).collect()),
                    ),
                ]),
            ),
        ]);
        let manifest = format!("metadata/m{n}.avro");
        avro(&root.join(&manifest), &schema, vec![entry]);
        list.push(Value::Record(vec![
            ("manifest_path".into(), text(&manifest)),
            ("content".into(), Value::Int((file.content != 0).into())),
            (
                "partition_spec_id".into(),
                match file.spec {
                    Some(id) => Value::Union(1, Box::new(Value::Int(id))),
                    None => Value::Union(0, Box::new(Value::Null)),
                },
            ),
        ]));
    }
    let schema = json!({"type": "record", "name": "manifest_file", "fields": [
        {"name": "manifest_path", "type": "string"},
        {"name": "content", "type": "int"},
        {"name": "partition_spec_id", "type": ["null", "int"]},
    ]});
    avro(&root.join("metadata/snap-1.avro"), &schema, list);
    let mut metadata = json!({
        "format-version": 3,
        "table-uuid": "00000000-0000-0000-0000-000000000000",
        "location": root.display().to_string(),
        "current-snapshot-id": 1,
        "current-schema-id": 0,
        "schemas": [{"schema-id": 0, "type": "struct", "fields": fields}],
        "default-spec-id": 0,
        "partition-specs": [{"spec-id": 0, "fields": []}],
        "snapshots": [{"snapshot-id": 1, "manifest-list": "metadata/snap-1.avro"}],
    });
    for (key, value) in more.as_object().unwrap() {
        metadata[key] = value.clone();
    }
    fs::write(root.join("metadata/v1.metadata.json"), metadata.to_string()).unwrap();
    fs::write(root.join("metadata/version-hint.text"), "1").unwrap();
    Source::detect(&root).unwrap()
}

/// Spec 0, partitioned by the field `source` as it is.
fn identity_on(source: i32) -> serde_json::Value {
    json!({"partition-specs": [{"spec-id": 0, "fields": [
        {"source-id": source, "field-id": 1000, "name": "p0", "transform": "identity"},
    ]}]})
}

/// Every row of `batches` as text, in order of that text: `None` for null, and `-` for one inside a
/// nested value.
fn cells(batches: &[RecordBatch]) -> Rows {
    let options = FormatOptions::default().with_null("-");
    let mut rows = Vec::new();
    for batch in batches {
        for row in 0..batch.num_rows() {
            let cell = |c: &ArrayRef| {
                let shown = ArrayFormatter::try_new(c, &options).unwrap();
                let null = c.logical_nulls().is_some_and(|nulls| nulls.is_null(row));
                (!null).then(|| shown.value(row).to_string())
            };
            rows.push(batch.columns().iter().map(cell).collect());
        }
    }
    rows.sort();
    rows
}

/// The table's rows as the grid shows them, once every other way of reading them has been held to
/// that: each column on its own, each value looked for by a filter on its column (one that is
/// nested or bytes by not being null), and through SQL the whole table, its count, and each column
/// on its own.
fn read(source: &Source) -> Rows {
    let ctx = RequestContext::detached();
    let grid = LocalReaderEngine::default()
        .preview(&ctx, source, usize::MAX)
        .unwrap();
    let rows = cells(&grid.batches);
    for (i, field) in grid.schema.fields().iter().enumerate() {
        let mut want: Rows = rows.iter().map(|row| vec![row[i].clone()]).collect();
        want.sort();
        assert_eq!(
            cells(&page(source, &[field.name()]).unwrap()),
            want,
            "{} alone",
            field.name()
        );
        let whole = field.data_type().is_nested()
            || matches!(
                field.data_type(),
                DataType::Binary | DataType::FixedSizeBinary(_)
            );
        for value in rows.iter().filter_map(|row| row[i].clone()) {
            let op = if whole {
                FilterOp::NotNull
            } else {
                FilterOp::Eq
            };
            let same: Rows = rows
                .iter()
                .filter(|row| match whole {
                    true => row[i].is_some(),
                    false => row[i].as_ref() == Some(&value),
                })
                .cloned()
                .collect();
            let found = found(source, field.name(), op, &value);
            assert_eq!(cells(&found), same, "{} = {value}", field.name());
        }
    }
    #[cfg(feature = "sql")]
    {
        assert_eq!(cells(&sql(source, "SELECT * FROM t").unwrap()), rows, "SQL");
        let count = [[Some(rows.len().to_string())]];
        assert_eq!(
            cells(&sql(source, "SELECT count(*) FROM t").unwrap()),
            count
        );
        for (i, field) in grid.schema.fields().iter().enumerate() {
            let column = sql(source, &format!("SELECT \"{}\" FROM t", field.name())).unwrap();
            let mut want: Rows = rows.iter().map(|row| vec![row[i].clone()]).collect();
            want.sort();
            assert_eq!(cells(&column), want, "SQL, {} alone", field.name());
        }
    }
    rows
}

/// The rows a grid's filter finds.
fn found(source: &Source, column: &str, op: FilterOp, value: &str) -> Vec<RecordBatch> {
    let spec = ScanSpec {
        offset: 0,
        limit: 1_000,
        filters: vec![FilterSpec {
            column: column.into(),
            op,
            value: value.into(),
        }],
        ..Default::default()
    };
    let ctx = RequestContext::detached();
    let found = LocalReaderEngine::default().scan(&ctx, source, &spec);
    found.unwrap().batch.batches
}

/// A page of the grid with only `columns` in it.
fn page(source: &Source, columns: &[&str]) -> lakeleto::Result<Vec<RecordBatch>> {
    let spec = ScanSpec {
        offset: 0,
        limit: 1_000,
        projection: Some(columns.iter().map(|c| c.to_string()).collect()),
        ..Default::default()
    };
    let ctx = RequestContext::detached();
    let page = LocalReaderEngine::default().scan(&ctx, source, &spec)?;
    Ok(page.batch.batches)
}

#[cfg(feature = "sql")]
fn sql(source: &Source, query: &str) -> lakeleto::Result<Vec<RecordBatch>> {
    use lakeleto::engine::sql::DataFusionEngine;
    let tables = [lakeleto::engine::NamedSource {
        name: "t".into(),
        source: source.clone(),
    }];
    let ctx = RequestContext::detached();
    Ok(DataFusionEngine::new().query(&ctx, query, &tables)?.batches)
}

/// Why the table is not read, said by the grid and, in the same words, by SQL.
fn refused(source: &Source) -> String {
    let ctx = RequestContext::detached();
    let why = match LocalReaderEngine::default().preview(&ctx, source, 100) {
        Ok(grid) => panic!("read as {:?}", cells(&grid.batches)),
        Err(why) => why.to_string(),
    };
    #[cfg(feature = "sql")]
    {
        let sql = sql(source, "SELECT * FROM t").unwrap_err().to_string();
        assert!(sql.contains(&why), "{sql}\nis not\n{why}");
    }
    why
}

/// Rows written as `|`-separated cells, `-` for null, in the order [`cells`] gives.
fn rows(lines: &[&str]) -> Rows {
    let cell = |c: &str| (c != "-").then(|| c.to_string());
    let mut rows: Rows = lines
        .iter()
        .map(|line| line.split('|').map(cell).collect())
        .collect();
    rows.sort();
    rows
}

/// Four tables Iceberg's own Java library wrote, with the rows its own reader reads from them:
/// see `tests/data/iceberg_equality.py`. Their files leave out the column the table is partitioned
/// by, or one added since with an initial default; and their equality deletes compare it.
#[test]
fn tables_written_by_iceberg_read_as_iceberg_reads_them() {
    let data = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/data/iceberg_equality");
    for name in ["zones", "readings", "keys", "promoted"] {
        let source = Source::detect(data.join(name)).unwrap();
        let ctx = RequestContext::detached();
        let grid = LocalReaderEngine::default()
            .preview(&ctx, &source, 100)
            .unwrap();
        let written = fs::read(data.join(format!("{name}.rows.json"))).unwrap();
        let written: Vec<HashMap<String, serde_json::Value>> =
            serde_json::from_slice(&written).unwrap();
        // The oracle's values, each in its column's type and as that prints.
        let columns = grid.schema.fields().iter().map(|field| {
            let values = written.iter().map(|row| match &row[field.name()] {
                serde_json::Value::Null => None,
                serde_json::Value::String(s) => Some(s.clone()),
                other => Some(other.to_string()),
            });
            let values: StringArray = values.collect();
            arrow_cast::cast(&values, field.data_type()).unwrap()
        });
        let want = RecordBatch::try_new(grid.schema.clone(), columns.collect()).unwrap();
        assert_eq!(read(&source), cells(&[want]), "{name}");
    }
}

/// A column dropped, and another added later under its name: the files written before have the old
/// one, by another field id, and nothing of the new.
#[test]
fn a_column_added_under_a_dropped_ones_name_is_a_new_column() {
    let dir = tempfile::tempdir().unwrap();
    let source = table(
        dir.path(),
        json!([
            {"id": 1, "name": "id", "required": false, "type": "long"},
            {"id": 3, "name": "note", "required": false, "type": "string"},
        ]),
        json!({}),
        vec![
            File::rows(vec![
                with_id("id", 1, longs(&[1, 2])),
                with_id("note", 2, texts(&["dropped", "dropped"])),
            ]),
            File::rows(vec![
                with_id("id", 1, longs(&[3])),
                with_id("note", 3, texts(&["new"])),
            ]),
        ],
    );
    assert_eq!(read(&source), rows(&["1|-", "2|-", "3|new"]));
}

/// Files written before the table was Iceberg's have no field ids; its name mapping says what each
/// of their columns is, by the names it had, whatever the column is called now. A column the
/// mapping does not name is not in them. An equality delete finds its columns by the same rule.
#[test]
fn a_file_with_no_field_ids_is_read_by_the_name_mapping() {
    let fields = json!([
        {"id": 1, "name": "id", "required": false, "type": "long"},
        {"id": 2, "name": "full_name", "required": false, "type": "string"},
        {"id": 3, "name": "extra", "required": false, "type": "string"},
    ]);
    let mapping = r#"[{"field-id": 1, "names": ["id"]},
                      {"field-id": 2, "names": ["full_name", "name"]}]"#;
    let files = || {
        vec![
            File::rows(vec![
                without_id("id", longs(&[1, 2])),
                without_id("name", texts(&["ada", "bob"])),
                without_id("extra", texts(&["x", "x"])),
            ]),
            File::rows(vec![
                with_id("id", 1, longs(&[3])),
                with_id("full_name", 2, texts(&["cy"])),
                with_id("extra", 3, texts(&["y"])),
            ]),
            File::deletes(&[2], vec![with_id("full_name", 2, texts(&["bob"]))]),
        ]
    };
    let dir = tempfile::tempdir().unwrap();
    let mapped = json!({"properties": {"schema.name-mapping.default": mapping}});
    let source = table(dir.path(), fields.clone(), mapped, files());
    assert_eq!(read(&source), rows(&["1|ada|-", "3|cy|y"]));

    // With no mapping, a column with no id is the one of its name.
    let dir = tempfile::tempdir().unwrap();
    let source = table(dir.path(), fields.clone(), json!({}), files());
    assert_eq!(read(&source), rows(&["1|-|x", "2|-|x", "3|cy|y"]));

    // A mapping that is not one is refused where a file needs it, and only there.
    for broken in [
        "[{",
        "{}",
        "null",
        "[1]",
        r#"[{"field-id": "1", "names": ["id"]}]"#,
        r#"[{"field-id": 1.5, "names": ["id"]}]"#,
        r#"[{"field-id": 1}]"#,
        r#"[{"field-id": 1, "names": "id"}]"#,
        r#"[{"field-id": 1, "names": [1]}]"#,
        r#"[{"field-id": 1, "names": ["id"], "fields": {}}]"#,
        r#"[{"field-id": 1, "names": ["id"], "fields": [2]}]"#,
        r#"[{"field-id": 1, "names": ["id"]}, {"field-id": 1, "names": ["name"]}]"#,
    ] {
        let more = json!({"properties": {"schema.name-mapping.default": broken}});
        let dir = tempfile::tempdir().unwrap();
        let source = table(dir.path(), fields.clone(), more.clone(), files());
        let why = refused(&source);
        assert!(
            why.contains("schema.name-mapping.default"),
            "{broken}: {why}"
        );
        let dir = tempfile::tempdir().unwrap();
        let mut with_ids = files().split_off(1);
        // One that lacks a column, which has ids to say so.
        with_ids.push(File::rows(vec![
            with_id("id", 1, longs(&[4])),
            with_id("full_name", 2, texts(&["dee"])),
        ]));
        let source = table(dir.path(), fields.clone(), more, with_ids);
        assert_eq!(read(&source), rows(&["3|cy|y", "4|dee|-"]), "{broken}");
    }
}

/// In a file of which only some columns have ids, one that has is what its id says and no other,
/// whether the name it is under is looked for by the mapping or as the table's.
#[test]
fn a_column_with_an_id_is_not_found_by_name_beside_ones_without() {
    let fields = json!([
        {"id": 1, "name": "id", "required": false, "type": "long"},
        {"id": 2, "name": "name", "required": false, "type": "string"},
        {"id": 3, "name": "extra", "required": false, "type": "string"},
    ]);
    let mapping = json!([{"field-id": 2, "names": ["name"]}, {"field-id": 3, "names": ["extra"]}]);
    for more in [
        json!({}),
        json!({"properties": {"schema.name-mapping.default": mapping.to_string()}}),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let columns = vec![
            with_id("id", 1, longs(&[1])),
            // The id of a column dropped since.
            with_id("name", 9, texts(&["not it"])),
            without_id("extra", texts(&["x"])),
        ];
        let source = table(dir.path(), fields.clone(), more, vec![File::rows(columns)]);
        assert_eq!(read(&source), rows(&["1|-|x"]));
    }
}

/// The names in a mapping's entry with no field id, or with none it says, are no field's.
#[test]
fn a_mapping_entry_may_have_no_id_or_no_names() {
    let mapping = r#"[{"names": ["name"]}, {"field-id": null, "names": ["extra"]},
                      {"field-id": 3, "names": []}, {"field-id": 1, "names": ["id"], "fields": []}]"#;
    let dir = tempfile::tempdir().unwrap();
    let source = table(
        dir.path(),
        json!([
            {"id": 1, "name": "id", "required": false, "type": "long"},
            {"id": 2, "name": "name", "required": false, "type": "string"},
            {"id": 3, "name": "extra", "required": false, "type": "string"},
        ]),
        json!({"properties": {"schema.name-mapping.default": mapping}}),
        vec![File::rows(vec![
            without_id("id", longs(&[1])),
            without_id("name", texts(&["ada"])),
            without_id("extra", texts(&["x"])),
        ])],
    );
    assert_eq!(read(&source), rows(&["1|-|-"]));
}

/// A file older than a column reads as the column's initial default, of every type that has one
/// here: text with its spaces, and nothing for a default of null.
#[test]
fn a_file_older_than_a_column_has_its_initial_default() {
    let of = [
        ("boolean", json!(true), "true"),
        ("int", json!(-7), "-7"),
        ("long", json!(5_000_000_000_i64), "5000000000"),
        ("float", json!(0.5), "0.5"),
        ("double", json!(1.5e300), "1.5e300"),
        ("decimal(9,2)", json!("14.20"), "14.20"),
        ("date", json!("2026-01-02"), "2026-01-02"),
        ("time", json!("22:31:08.123456"), "22:31:08.123456"),
        (
            "timestamp",
            json!("2026-01-02T03:04:05.000006"),
            "2026-01-02T03:04:05.000006",
        ),
        (
            "timestamptz",
            json!("2026-01-02T03:04:05+00:00"),
            "2026-01-02T03:04:05Z",
        ),
        ("string", json!("  a b "), "  a b "),
        ("string", json!(null), "-"),
        ("binary", json!("00ff"), "00ff"),
        ("binary", json!(""), ""),
        ("fixed[2]", json!("00FF"), "00ff"),
        (
            "uuid",
            json!("f79c3e09-677c-4bbd-a479-3f349cb785e7"),
            "f79c3e09677c4bbda4793f349cb785e7",
        ),
        (
            "timestamp_ns",
            json!("2026-01-02T03:04:05.123456789"),
            "2026-01-02T03:04:05.123456789",
        ),
        ("unknown", json!(null), "-"),
    ];
    let mut fields = vec![json!({"id": 1, "name": "id", "required": false, "type": "long"})];
    for (i, (ty, default, _)) in of.iter().enumerate() {
        fields.push(
            json!({"id": i + 2, "name": format!("c{i}"), "required": false, "type": ty,
                           "initial-default": default, "write-default": default}),
        );
    }
    let dir = tempfile::tempdir().unwrap();
    let files = vec![File::rows(vec![with_id("id", 1, longs(&[1, 2, 3]))])];
    let source = table(dir.path(), json!(fields), json!({}), files);
    let after: Vec<_> = of.iter().map(|(_, _, shown)| *shown).collect();
    let line = |id: i64| format!("{id}|{}", after.join("|"));
    let (one, two, three) = (line(1), line(2), line(3));
    assert_eq!(read(&source), rows(&[&one, &two, &three]));

    // An equality delete compares the default as it does a value.
    let dir = tempfile::tempdir().unwrap();
    let source = table(
        dir.path(),
        json!([
            {"id": 1, "name": "id", "required": false, "type": "long"},
            {"id": 2, "name": "tier", "required": false, "type": "string",
             "initial-default": "std"},
        ]),
        json!({}),
        vec![
            File::rows(vec![with_id("id", 1, longs(&[1, 2]))]),
            File::rows(vec![
                with_id("id", 1, longs(&[1, 2])),
                with_id("tier", 2, texts(&["gold", "std"])),
            ]),
            File::deletes(&[2], vec![with_id("tier", 2, texts(&["std"]))]),
        ],
    );
    assert_eq!(read(&source), rows(&["1|gold"]));

    // One that is not a value of its type is refused, not read as null; the other columns are read.
    for (ty, default) in [
        (json!("binary"), json!("0ff")),
        (json!("binary"), json!("0g")),
        (json!("fixed[4]"), json!("00ff")),
        (json!("long"), json!("ten")),
        (
            json!({"type": "list", "element-id": 3, "element": "long", "element-required": false}),
            json!([1]),
        ),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let fields = json!([
            {"id": 1, "name": "id", "required": false, "type": "long"},
            {"id": 2, "name": "raw", "required": false, "type": ty, "initial-default": default},
        ]);
        let files = vec![File::rows(vec![with_id("id", 1, longs(&[1]))])];
        let source = table(dir.path(), fields, json!({}), files);
        let why = refused(&source);
        assert!(why.contains("`raw`"), "{why}");
        assert_eq!(cells(&page(&source, &["id"]).unwrap()), rows(&["1"]));
    }
}

/// Two partition columns of one `fixed`, `uuid` or `decimal` type have one Avro type between them:
/// the second's is the name of the first's, or, as pyiceberg writes it, the same defined over
/// again. A delete finds its partition whichever way each manifest has it.
#[test]
fn two_partition_columns_of_one_type_are_read_apart() {
    let decimal = |v: i32| v.to_be_bytes().to_vec();
    for (ty, avro_type, [a, b], shown) in [
        (
            "fixed[2]",
            json!({"type": "fixed", "name": "fixed_2", "size": 2}),
            [vec![0, 1], vec![0, 2]],
            "0001|0002",
        ),
        (
            "uuid",
            json!({"logicalType": "uuid", "type": "fixed", "name": "uuid_fixed", "size": 16}),
            [vec![1; 16], vec![2; 16]],
            "01010101010101010101010101010101|02020202020202020202020202020202",
        ),
        (
            "decimal(9,2)",
            json!({"type": "fixed", "name": "decimal_9_2", "size": 4, "logicalType": "decimal",
                   "precision": 9, "scale": 2}),
            [decimal(-1420), decimal(5)],
            "-14.20|0.05",
        ),
    ] {
        let partition = |a: &[u8], b: &[u8], again: bool| {
            let value = |v: &[u8]| Value::Fixed(v.len(), v.to_vec());
            let second = match again {
                true => avro_type.clone(),
                false => avro_type["name"].clone(),
            };
            vec![(avro_type.clone(), value(a)), (second, value(b))]
        };
        for again in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let source = table(
                dir.path(),
                json!([
                    {"id": 1, "name": "id", "required": false, "type": "long"},
                    {"id": 2, "name": "a", "required": false, "type": ty},
                    {"id": 3, "name": "b", "required": false, "type": ty},
                ]),
                json!({"partition-specs": [{"spec-id": 0, "fields": [
                    {"source-id": 2, "field-id": 1000, "name": "p0", "transform": "identity"},
                    {"source-id": 3, "field-id": 1001, "name": "p1", "transform": "identity"},
                ]}]}),
                vec![
                    File::rows(vec![with_id("id", 1, longs(&[1, 2, 3]))])
                        .at(0, partition(&a, &b, again)),
                    File::deletes(&[1], vec![with_id("id", 1, longs(&[1]))])
                        .at(0, partition(&a, &a, again)),
                    File::deletes(&[1], vec![with_id("id", 1, longs(&[2]))])
                        .at(0, partition(&a, &b, !again)),
                ],
            );
            let want = [format!("1|{shown}"), format!("3|{shown}")];
            assert_eq!(read(&source), rows(&[&want[0], &want[1]]), "{ty} {again}");
        }
    }
}

/// A file that leaves out the column its table is partitioned by has its partition's value of it in
/// every row, of every type Iceberg partitions by as it is, before any initial default.
#[test]
fn a_file_without_its_partitions_column_has_the_partitions_value() {
    let logical = |ty: &str, name: &str| json!({"type": ty, "logicalType": name});
    let of = [
        ("boolean", json!("boolean"), Value::Boolean(false), "false"),
        ("int", json!("int"), Value::Int(-3), "-3"),
        // Written when the column was an `int`.
        ("long", json!("int"), Value::Int(-3), "-3"),
        (
            "long",
            json!("long"),
            Value::Long(5_000_000_000),
            "5000000000",
        ),
        ("float", json!("float"), Value::Float(1.5), "1.5"),
        // Written when the column was a `float`.
        ("double", json!("float"), Value::Float(0.5), "0.5"),
        ("double", json!("double"), Value::Double(0.1), "0.1"),
        (
            "date",
            logical("int", "date"),
            Value::Date(20_455),
            "2026-01-02",
        ),
        (
            "time",
            logical("long", "time-micros"),
            Value::TimeMicros(81_068_123_456),
            "22:31:08.123456",
        ),
        (
            "timestamp",
            logical("long", "timestamp-micros"),
            Value::TimestampMicros(1_767_323_045_000_006),
            "2026-01-02T03:04:05.000006",
        ),
        (
            "timestamptz",
            logical("long", "timestamp-micros"),
            Value::TimestampMicros(1_767_323_045_000_000),
            "2026-01-02T03:04:05Z",
        ),
        ("string", json!("string"), text(" EU "), " EU "),
        (
            "decimal(9,2)",
            json!({"type": "bytes", "logicalType": "decimal", "precision": 9, "scale": 2}),
            Value::Decimal(apache_avro::Decimal::from((-1420_i32).to_be_bytes())),
            "-14.20",
        ),
        (
            "string",
            json!(["null", "string"]),
            Value::Union(0, Box::new(Value::Null)),
            "-",
        ),
        ("binary", json!("bytes"), Value::Bytes(vec![0, 255]), "00ff"),
        (
            "fixed[2]",
            json!({"type": "fixed", "name": "fixed_2", "size": 2}),
            Value::Fixed(2, vec![0, 255]),
            "00ff",
        ),
        (
            "uuid",
            json!({"logicalType": "uuid", "type": "fixed", "name": "uuid_fixed", "size": 16}),
            Value::Fixed(16, (0..16).collect()),
            "000102030405060708090a0b0c0d0e0f",
        ),
    ];
    for (ty, avro_type, value, shown) in of {
        let dir = tempfile::tempdir().unwrap();
        let source = table(
            dir.path(),
            json!([
                {"id": 1, "name": "id", "required": false, "type": "long"},
                {"id": 2, "name": "part", "required": false, "type": ty},
            ]),
            identity_on(2),
            vec![File::rows(vec![with_id("id", 1, longs(&[1, 2, 3]))])
                .at(0, vec![(avro_type.clone(), value)])],
        );
        let want: Vec<_> = (1..=3).map(|id| format!("{id}|{shown}")).collect();
        let want: Vec<_> = want.iter().map(String::as_str).collect();
        assert_eq!(read(&source), rows(&want), "{ty} written as {avro_type}");
    }

    // A null partition is null, whatever the column's default.
    let dir = tempfile::tempdir().unwrap();
    let source = table(
        dir.path(),
        json!([
            {"id": 1, "name": "id", "required": false, "type": "long"},
            {"id": 2, "name": "part", "required": false, "type": "string",
             "initial-default": "std"},
        ]),
        identity_on(2),
        vec![File::rows(vec![with_id("id", 1, longs(&[1]))])
            .at(0, vec![(json!("null"), Value::Null)])],
    );
    assert_eq!(read(&source), rows(&["1|-"]));
}

/// A partition whose value is not known is not read as null: neither one of a kind this reader does
/// not decode, nor one under a spec the metadata does not declare. The columns the file has are
/// still read.
#[test]
fn a_partition_whose_value_is_not_known_is_refused() {
    let fields = json!([
        {"id": 1, "name": "id", "required": false, "type": "long"},
        {"id": 2, "name": "part", "required": false, "type": "string"},
    ]);
    let file = |spec: i32, partition| {
        vec![File::rows(vec![with_id("id", 1, longs(&[1, 2]))]).at(spec, partition)]
    };
    let kind = json!({"type": "enum", "name": "e", "symbols": ["EU"]});
    let two_specs = json!({"partition-specs": [
        {"spec-id": 0, "fields": []},
        {"spec-id": 1, "fields": [
            {"source-id": 2, "field-id": 1000, "name": "part", "transform": "identity"}]},
    ]});
    let eu = || (text_type(), text("EU"));
    for (more, files) in [
        (
            identity_on(2),
            file(0, vec![(kind, Value::Enum(0, "EU".into()))]),
        ),
        (identity_on(2), file(0, vec![eu(), eu()])),
        (two_specs.clone(), file(7, vec![eu()])),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let source = table(dir.path(), fields.clone(), more, files);
        let why = refused(&source);
        assert!(why.contains("`part`"), "{why}");
        assert_eq!(cells(&page(&source, &["id"]).unwrap()), rows(&["1", "2"]));
        #[cfg(feature = "sql")]
        {
            assert_eq!(
                cells(&sql(&source, "SELECT id FROM t").unwrap()),
                rows(&["1", "2"])
            );
            // Nor is it null to a filter, which would then find no row.
            let why = sql(&source, "SELECT id FROM t WHERE part = 'EU'").unwrap_err();
            assert!(why.to_string().contains("`part`"), "{why}");
        }
    }

    // A day is not a number of microseconds, nor `fixed[2]` what has three bytes, nor is an `int`
    // what is past the most it holds.
    let day = (
        json!({"type": "int", "logicalType": "date"}),
        Value::Date(20_455),
    );
    let bytes = (json!("bytes"), Value::Bytes(vec![0, 1, 2]));
    let past = (json!("long"), Value::Long(5_000_000_000));
    for (ty, value) in [("timestamp", day), ("fixed[2]", bytes), ("int", past)] {
        let fields = json!([
            {"id": 1, "name": "id", "required": false, "type": "long"},
            {"id": 2, "name": "part", "required": false, "type": ty},
        ]);
        let dir = tempfile::tempdir().unwrap();
        let source = table(dir.path(), fields, identity_on(2), file(0, vec![value]));
        let why = refused(&source);
        assert!(why.contains("`part`"), "{why}");
    }

    // Under the spec that does not partition by it, the column is only absent.
    let dir = tempfile::tempdir().unwrap();
    let source = table(dir.path(), fields, two_specs, file(0, vec![]));
    assert_eq!(read(&source), rows(&["1|-", "2|-"]));
}

/// A spec's field with several source columns (`source-ids`, format version 3) is no one column's,
/// and keeps its place: the fields after it are read from their own.
#[test]
fn a_partition_field_of_several_columns_keeps_its_place() {
    let dir = tempfile::tempdir().unwrap();
    let specs = json!({"partition-specs": [{"spec-id": 0, "fields": [
        {"source-ids": [1, 2], "field-id": 1000, "name": "both", "transform": "bucket[4]"},
        {"source-id": 2, "field-id": 1001, "name": "region", "transform": "identity"},
    ]}]});
    let file = |ids: &[i64], region: &str| {
        let partition = vec![(json!("int"), Value::Int(3)), (text_type(), text(region))];
        File::rows(vec![with_id("id", 1, longs(ids))]).at(0, partition)
    };
    let fields = json!([
        {"id": 1, "name": "id", "required": false, "type": "long"},
        {"id": 2, "name": "region", "required": false, "type": "string"},
    ]);
    let source = table(
        dir.path(),
        fields,
        specs,
        vec![file(&[1], "EU"), file(&[2], "US")],
    );
    assert_eq!(read(&source), rows(&["1|EU", "2|US"]));
}

/// An equality delete of the null partition reaches that partition's files, and no other's.
#[test]
fn a_delete_of_the_null_partition_leaves_the_others() {
    let maybe = json!(["null", "string"]);
    let none = || vec![(maybe.clone(), Value::Union(0, Box::new(Value::Null)))];
    let eu = || vec![(maybe.clone(), Value::Union(1, Box::new(text("EU"))))];
    let dir = tempfile::tempdir().unwrap();
    let source = table(
        dir.path(),
        json!([
            {"id": 1, "name": "id", "required": false, "type": "long"},
            {"id": 2, "name": "region", "required": false, "type": "string"},
        ]),
        identity_on(2),
        vec![
            File::rows(vec![with_id("id", 1, longs(&[1, 2]))]).at(0, eu()),
            File::rows(vec![with_id("id", 1, longs(&[1, 2]))]).at(0, none()),
            File::deletes(&[1], vec![with_id("id", 1, longs(&[1]))]).at(0, none()),
        ],
    );
    assert_eq!(read(&source), rows(&["1|EU", "2|EU", "2|-"]));
}

/// A delete reaches the files of its own partition: of `NaN` whatever its bits, and of `0.0` not
/// those of `-0.0`, which are two values to Iceberg.
#[test]
fn a_deletes_partition_is_one_float() {
    let id = |ids: &[i64]| vec![with_id("id", 1, longs(ids))];
    let of = |v: f64| vec![(json!("double"), Value::Double(v))];
    let odd = f64::from_bits(f64::NAN.to_bits() | 1);
    for (one, deleted, other, want) in [
        (f64::NAN, odd, 1.0, ["1|1.0", "2|1.0", "2|NaN"]),
        (0.0, 0.0, -0.0, ["1|-0.0", "2|-0.0", "2|0.0"]),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let source = table(
            dir.path(),
            json!([
                {"id": 1, "name": "id", "required": false, "type": "long"},
                {"id": 2, "name": "part", "required": false, "type": "double"},
            ]),
            identity_on(2),
            vec![
                File::rows(id(&[1, 2])).at(0, of(one)),
                File::rows(id(&[1, 2])).at(0, of(other)),
                File::deletes(&[1], id(&[1])).at(0, of(deleted)),
            ],
        );
        let grid = LocalReaderEngine::default()
            .preview(&RequestContext::detached(), &source, 10)
            .unwrap();
        assert_eq!(cells(&grid.batches), rows(&want));
    }
}

/// An equality delete compares values, not how they happen to print: a `float` with the `double`
/// its column became, and two texts with no third character between them.
#[test]
fn an_equality_delete_compares_values() {
    let dir = tempfile::tempdir().unwrap();
    let float = 0.1_f32;
    let source = table(
        dir.path(),
        json!([
            {"id": 1, "name": "id", "required": false, "type": "long"},
            {"id": 2, "name": "v", "required": false, "type": "double"},
        ]),
        json!({}),
        vec![
            File::rows(vec![
                with_id("id", 1, longs(&[1, 2])),
                with_id("v", 2, Arc::new(Float32Array::from(vec![float, 0.5]))),
            ]),
            File::deletes(
                &[2],
                vec![with_id(
                    "v",
                    2,
                    Arc::new(Float64Array::from(vec![f64::from(float)])),
                )],
            ),
        ],
    );
    assert_eq!(read(&source), rows(&["2|0.5"]));

    let dir = tempfile::tempdir().unwrap();
    let source = table(
        dir.path(),
        json!([
            {"id": 1, "name": "a", "required": false, "type": "string"},
            {"id": 2, "name": "b", "required": false, "type": "string"},
        ]),
        json!({}),
        vec![
            File::rows(vec![
                with_id("a", 1, texts(&["x\u{1f}y", "p"])),
                with_id("b", 2, texts(&["z", "q"])),
            ]),
            File::deletes(
                &[1, 2],
                vec![
                    with_id("a", 1, texts(&["x", "p"])),
                    with_id("b", 2, texts(&["y\u{1f}z", "q"])),
                ],
            ),
        ],
    );
    assert_eq!(read(&source), rows(&["x\u{1f}y|z"]));
}

/// An equality delete that does not say what it compares, or whose file has not the column it says,
/// is refused: left out it would give deleted rows back, and with the column read as null it would
/// delete rows it does not name.
#[test]
fn an_equality_delete_that_cannot_be_followed_is_refused() {
    let fields = json!([
        {"id": 1, "name": "id", "required": false, "type": "long"},
        {"id": 2, "name": "name", "required": false, "type": "string"},
    ]);
    let data = || {
        File::rows(vec![
            with_id("id", 1, longs(&[1])),
            with_id("name", 2, texts(&["ada"])),
        ])
    };
    let id = || vec![with_id("id", 1, longs(&[1]))];
    for (delete, says) in [
        (File::deletes(&[], id()), "no columns to compare"),
        (File::deletes(&[1, 2], id()), "field-id 2"),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let source = table(dir.path(), fields.clone(), json!({}), vec![data(), delete]);
        let why = refused(&source);
        assert!(why.contains(says), "{why}");
    }
}

fn pair(a: (&str, i32, &[i64]), b: (&str, i32, &[i64])) -> ArrayRef {
    let ((a_field, a), (b_field, b)) =
        (with_id(a.0, a.1, longs(a.2)), with_id(b.0, b.1, longs(b.2)));
    Arc::new(StructArray::new(
        Fields::from(vec![a_field, b_field]),
        vec![a, b],
        None,
    ))
}

/// A filter skips the row groups its own column's bounds rule out, in a file whose nested column
/// comes first: the file's leaf columns are more than its columns, and `id` is not the second.
#[test]
fn a_filter_reads_its_own_columns_bounds_past_a_nested_column() {
    let dir = tempfile::tempdir().unwrap();
    let nested = pair(("a", 3, &[9, 9, 9, 9]), ("b", 4, &[9, 9, 9, 9]));
    let source = table(
        dir.path(),
        json!([
            {"id": 1, "name": "nested", "required": false, "type": {"type": "struct", "fields": [
                {"id": 3, "name": "a", "required": false, "type": "long"},
                {"id": 4, "name": "b", "required": false, "type": "long"},
            ]}},
            {"id": 2, "name": "id", "required": false, "type": "long"},
        ]),
        json!({}),
        vec![File::rows(vec![
            with_id("nested", 1, nested),
            with_id("id", 2, longs(&[1, 2, 3, 4])),
        ])],
    );
    let found = found(&source, "id", FilterOp::Eq, "3");
    assert_eq!(found.iter().map(|b| b.num_rows()).sum::<usize>(), 1);
}

/// A column, or a field in one, as [`with_id`] makes it or [`without_id`].
type Named = fn(&str, i32, ArrayRef) -> (Field, ArrayRef);

const BARE: Named = |name, _, column| without_id(name, column);

/// A struct column as it is, as the element of a list, and as the value of a map.
const NESTS: [&str; 3] = ["struct", "list", "map"];

/// A `nest`'s Iceberg type, whose structs have `fields`.
fn nest_type(nest: &str, fields: &serde_json::Value) -> serde_json::Value {
    let inner = json!({"type": "struct", "fields": fields});
    match nest {
        "list" => json!({"type": "list", "element-id": 50, "element": inner,
                         "element-required": false}),
        "map" => json!({"type": "map", "key-id": 51, "key": "string",
                        "value-id": 52, "value": inner, "value-required": false}),
        _ => inner,
    }
}

/// A `nest`'s column in a file, one struct to a row, with the rows `null` names null.
fn nest(nest: &str, named: Named, fields: Vec<(Field, ArrayRef)>, null: &[usize]) -> ArrayRef {
    let (fields, columns): (Vec<_>, Vec<_>) = fields.into_iter().unzip();
    let inner = StructArray::new(Fields::from(fields), columns, None);
    let n = inner.len();
    let offsets = OffsetBuffer::from_lengths(vec![1; n]);
    let whole: ArrayRef = match nest {
        "list" => {
            let (field, values) = named("element", 50, Arc::new(inner));
            Arc::new(ListArray::new(Arc::new(field), offsets, values, None))
        }
        "map" => {
            let (key, keys) = named("key", 51, texts(&vec!["k"; n]));
            let (value, values) = named("value", 52, Arc::new(inner));
            let pair = Fields::from(vec![key.with_nullable(false), value]);
            let pairs = StructArray::new(pair, vec![keys, values], None);
            let entries = Field::new("key_value", pairs.data_type().clone(), false);
            Arc::new(MapArray::new(
                Arc::new(entries),
                offsets,
                pairs,
                None,
                false,
            ))
        }
        _ => Arc::new(inner),
    };
    let kept = (0..n as i64).map(|row| (!null.contains(&(row as usize))).then_some(row));
    arrow_select::take::take(&whole, &kept.collect::<Int64Array>(), None).unwrap()
}

/// What a `nest`'s row prints as, its struct being `inner`.
fn nest_shown(nest: &str, inner: &str) -> String {
    match nest {
        "list" => format!("[{inner}]"),
        "map" => format!("{{k: {inner}}}"),
        _ => inner.to_string(),
    }
}

/// A table of `id` and the column `n`, a `kind` of structs of `fields`, with a file of one row for
/// each of `files`, whose `id` is its place from 1. The table is partitioned by `id`, so a filter
/// on it leaves one file, whichever is first.
fn nested(
    dir: &Path,
    kind: &str,
    fields: &serde_json::Value,
    mapping: Option<serde_json::Value>,
    files: Vec<(Named, Vec<(Field, ArrayRef)>)>,
) -> Source {
    let columns = json!([
        {"id": 1, "name": "id", "required": false, "type": "long"},
        {"id": 2, "name": "n", "required": false, "type": nest_type(kind, fields)},
    ]);
    let mut more = identity_on(1);
    if let Some(mapping) = mapping {
        more["properties"] = json!({"schema.name-mapping.default": mapping.to_string()});
    }
    let file = |(n, (named, fields)): (usize, (Named, _))| {
        let id = n as i64 + 1;
        let columns = vec![
            named("id", 1, longs(&[id])),
            named("n", 2, nest(kind, named, fields, &[])),
        ];
        File::rows(columns).at(0, vec![(json!("long"), Value::Long(id))])
    };
    let files = files.into_iter().enumerate().map(file).collect();
    table(dir, columns, more, files)
}

/// The fields inside a nested column are found as columns are, by id: one renamed or in another
/// place is the same, one dropped is not shown, and one added again under a dropped one's name is a
/// new one. That is so in whichever order the files come, and of a filter that leaves one of them.
#[test]
fn a_nested_columns_fields_are_found_by_id() {
    let fields = json!([
        {"id": 3, "name": "a", "required": false, "type": "long"},
        {"id": 5, "name": "c", "required": false, "type": "long"},
    ]);
    let new = || vec![with_id("a", 3, longs(&[1])), with_id("c", 5, longs(&[2]))];
    let old = || {
        vec![
            with_id("c", 4, longs(&[777])),
            with_id("was_a", 3, longs(&[10])),
            with_id("gone", 6, longs(&[778])),
        ]
    };
    for kind in NESTS {
        let shown = [
            nest_shown(kind, "{a: 1, c: 2}"),
            nest_shown(kind, "{a: 10, c: -}"),
        ];
        let dir = tempfile::tempdir().unwrap();
        let files = vec![(with_id as Named, new()), (with_id, old())];
        let source = nested(dir.path(), kind, &fields, None, files);
        let want = [format!("1|{}", shown[0]), format!("2|{}", shown[1])];
        assert_eq!(read(&source), rows(&[&want[0], &want[1]]));

        let dir = tempfile::tempdir().unwrap();
        let files = vec![(with_id as Named, old()), (with_id, new())];
        let source = nested(dir.path(), kind, &fields, None, files);
        let want = [format!("1|{}", shown[1]), format!("2|{}", shown[0])];
        assert_eq!(read(&source), rows(&[&want[0], &want[1]]));
    }
}

/// A struct whose every field has been dropped is still one, null in the rows where it was.
#[test]
fn a_struct_of_no_fields_is_read() {
    let dir = tempfile::tempdir().unwrap();
    let was = nest(
        "struct",
        with_id,
        vec![with_id("a", 3, longs(&[1, 2]))],
        &[1],
    );
    let source = table(
        dir.path(),
        json!([
            {"id": 1, "name": "id", "required": false, "type": "long"},
            {"id": 2, "name": "n", "required": false, "type": nest_type("struct", &json!([]))},
        ]),
        json!({}),
        vec![File::rows(vec![
            with_id("id", 1, longs(&[1, 2])),
            with_id("n", 2, was),
        ])],
    );
    assert_eq!(read(&source), rows(&["1|{}", "2|-"]));
}

/// A flattened column is asked for by the names of the fields inside it, and read for them.
#[test]
fn a_page_of_a_flattened_field_has_it() {
    let dir = tempfile::tempdir().unwrap();
    let fields = json!([
        {"id": 3, "name": "a", "required": false, "type": "long"},
        {"id": 5, "name": "c", "required": false, "type": "long"},
    ]);
    let file = vec![with_id("a", 3, longs(&[10])), with_id("c", 5, longs(&[20]))];
    let mut source = nested(dir.path(), "struct", &fields, None, vec![(with_id, file)]);
    source.flatten = Some(lakeleto::Flatten::All);
    let one = |columns: &[&str]| cells(&page(&source, columns).unwrap());
    assert_eq!(one(&["id", "n.c"]), rows(&["1|20"]));
    assert_eq!(one(&["n.a"]), rows(&["10"]));
    assert_eq!(one(&["id"]), rows(&["1"]));
}

/// In a file with no field ids, a nested column's fields are the ones the name mapping's own nested
/// `fields` give, or, with no mapping, the ones of their names; never those in their places.
#[test]
fn a_nested_columns_fields_are_found_by_the_name_mapping() {
    let fields = json!([
        {"id": 3, "name": "a", "required": false, "type": "long"},
        {"id": 5, "name": "c", "required": false, "type": "long"},
    ]);
    let files = || {
        let new = vec![with_id("a", 3, longs(&[1])), with_id("c", 5, longs(&[2]))];
        let bare = vec![
            without_id("c", longs(&[20])),
            without_id("was_a", longs(&[10])),
        ];
        vec![(with_id as Named, new), (BARE, bare)]
    };
    let a = json!({"field-id": 3, "names": ["a", "was_a"]});
    let c = json!({"field-id": 5, "names": ["c"]});
    for kind in NESTS {
        for (mapped, shown) in [
            (Some(json!([a, c])), "{a: 10, c: 20}"),
            (Some(json!([a])), "{a: 10, c: -}"),
            (None, "{a: -, c: 20}"),
        ] {
            let mapping = mapped.map(|fields| {
                let inner = match kind {
                    "list" => json!([{"field-id": 50, "names": ["element"], "fields": fields}]),
                    "map" => json!([{"field-id": 51, "names": ["key"]},
                                    {"field-id": 52, "names": ["value"], "fields": fields}]),
                    _ => fields,
                };
                json!([{"field-id": 1, "names": ["id"]},
                       {"field-id": 2, "names": ["n"], "fields": inner}])
            });
            let dir = tempfile::tempdir().unwrap();
            let source = nested(dir.path(), kind, &fields, mapping, files());
            let first = format!("1|{}", nest_shown(kind, "{a: 1, c: 2}"));
            let second = format!("2|{}", nest_shown(kind, shown));
            assert_eq!(read(&source), rows(&[&first, &second]));
        }
    }
}

/// A nested field that a file is older than is its initial default, or null: one inside a struct
/// that is itself added, too.
#[test]
fn a_nested_field_a_file_lacks_is_its_initial_default() {
    let within = json!({"type": "struct", "fields": [
        {"id": 7, "name": "x", "required": false, "type": "long", "initial-default": 1},
        {"id": 8, "name": "y", "required": false, "type": "long"},
    ]});
    let fields = |of: &str| {
        json!([
            {"id": 3, "name": "a", "required": false, "type": "long"},
            {"id": 5, "name": "b", "required": true, "type": of, "initial-default": "0a"},
            {"id": 6, "name": "s", "required": false, "type": within, "initial-default": {}},
            {"id": 9, "name": "t", "required": false, "type": within},
            {"id": 10, "name": "z", "required": false, "type": "string"},
        ])
    };
    let file = || vec![(with_id as Named, vec![with_id("a", 3, longs(&[10]))])];
    for kind in NESTS {
        let dir = tempfile::tempdir().unwrap();
        let source = nested(dir.path(), kind, &fields("binary"), None, file());
        let shown = nest_shown(kind, "{a: 10, b: 0a, s: {x: 1, y: -}, t: -, z: -}");
        assert_eq!(read(&source), rows(&[&format!("1|{shown}")]));

        // Its default is not a value of its type.
        let dir = tempfile::tempdir().unwrap();
        let source = nested(dir.path(), kind, &fields("long"), None, file());
        assert_refuses_field(&source, kind, "b");

        // It must have a value, and has none.
        let required = json!([{"id": 5, "name": "b", "required": true, "type": "long"}]);
        let dir = tempfile::tempdir().unwrap();
        let source = nested(dir.path(), kind, &required, None, file());
        assert_refuses_field(&source, kind, "b");
    }
}

/// The table is refused for the field `name` of the structs in `n`, by its whole path; the other
/// columns are read.
fn assert_refuses_field(source: &Source, kind: &str, name: &str) {
    let path = match kind {
        "list" => format!("`n.element.{name}`"),
        "map" => format!("`n.value.{name}`"),
        _ => format!("`n.{name}`"),
    };
    let why = refused(source);
    assert!(why.contains(&path), "{why}\nis not of {path}");
    assert_eq!(cells(&page(source, &["id"]).unwrap()), rows(&["1"]));
}

/// A promoted type is the table's in every file, the ones written before included, inside a nested
/// column as at the top; and the first file is an old one.
#[test]
fn a_nested_fields_promoted_type_is_the_tables() {
    let fields = json!([
        {"id": 3, "name": "i", "required": false, "type": "long"},
        {"id": 4, "name": "f", "required": false, "type": "double"},
        {"id": 5, "name": "d", "required": false, "type": "decimal(12,2)"},
        {"id": 6, "name": "t", "required": false, "type": "timestamp"},
        {"id": 7, "name": "u", "required": false, "type": "string"},
    ]);
    let decimal = |value: i128, precision: u8| -> ArrayRef {
        let one = Decimal128Array::from(vec![value]);
        Arc::new(one.with_precision_and_scale(precision, 2).unwrap())
    };
    let old: Vec<(Field, ArrayRef)> = vec![
        with_id("i", 3, Arc::new(Int32Array::from(vec![-7]))),
        with_id("f", 4, Arc::new(Float32Array::from(vec![0.5]))),
        with_id("d", 5, decimal(125, 9)),
        with_id("t", 6, Arc::new(Date32Array::from(vec![20_455]))),
    ];
    let new: Vec<(Field, ArrayRef)> = vec![
        with_id("i", 3, longs(&[5_000_000_000])),
        with_id("f", 4, Arc::new(Float64Array::from(vec![0.1]))),
        with_id("d", 5, decimal(123_456_789_012, 12)),
        with_id("u", 7, texts(&["x"])),
    ];
    for kind in NESTS {
        let dir = tempfile::tempdir().unwrap();
        let files = vec![(with_id as Named, old.clone()), (with_id, new.clone())];
        let source = nested(dir.path(), kind, &fields, None, files);
        let first = "{i: -7, f: 0.5, d: 1.25, t: 2026-01-02T00:00:00, u: -}";
        let second = "{i: 5000000000, f: 0.1, d: 1234567890.12, t: -, u: x}";
        let want = [
            format!("1|{}", nest_shown(kind, first)),
            format!("2|{}", nest_shown(kind, second)),
        ];
        assert_eq!(read(&source), rows(&[&want[0], &want[1]]));
    }

    let top = fields.as_array().unwrap().iter().map(|f| {
        let mut f = f.clone();
        f["id"] = json!(f["id"].as_i64().unwrap() - 2);
        f
    });
    let dir = tempfile::tempdir().unwrap();
    let file = |of: &[(Field, ArrayRef)]| {
        let columns = of.iter().map(|(field, column)| {
            let id: i32 = field.metadata()["PARQUET:field_id"].parse().unwrap();
            with_id(field.name(), id - 2, column.clone())
        });
        File::rows(columns.collect())
    };
    let source = table(
        dir.path(),
        json!(top.collect::<Vec<_>>()),
        json!({}),
        vec![file(&old), file(&new)],
    );
    let want = [
        "-7|0.5|1.25|2026-01-02T00:00:00|-",
        "5000000000|0.1|1234567890.12|-|x",
    ];
    assert_eq!(read(&source), rows(&want));
}

/// A file's column of a type the table's is no promotion of, or with a value the table's type does
/// not hold, is refused by its name: read as null, or cut to fit, it would be a wrong answer.
#[test]
fn a_type_that_is_no_promotion_is_refused() {
    let decimal = |precision: u8, scale: i8| -> ArrayRef {
        let one = Decimal128Array::from(vec![125]);
        Arc::new(one.with_precision_and_scale(precision, scale).unwrap())
    };
    let date = |days: i32| -> ArrayRef { Arc::new(Date32Array::from(vec![days])) };
    let bytes: ArrayRef = Arc::new(BinaryArray::from(vec![b"abc".as_slice()]));
    let of: Vec<(&str, ArrayRef)> = vec![
        ("long", texts(&["10"])),
        ("long", Arc::new(Float64Array::from(vec![1.0]))),
        ("int", longs(&[1])),
        ("double", longs(&[1])),
        ("float", Arc::new(Float64Array::from(vec![0.1]))),
        ("string", longs(&[1])),
        ("decimal(9,2)", decimal(12, 2)),
        ("decimal(12,2)", decimal(9, 3)),
        ("timestamptz", date(20_455)),
        ("timestamp", longs(&[1])),
        // The year 9999, past what nanoseconds count to.
        ("timestamp_ns", date(2_932_896)),
        ("fixed[2]", bytes),
    ];
    for (ty, column) in of {
        let fields = json!([{"id": 3, "name": "a", "required": false, "type": ty}]);
        for kind in NESTS {
            let dir = tempfile::tempdir().unwrap();
            let file = vec![(with_id as Named, vec![with_id("a", 3, column.clone())])];
            let source = nested(dir.path(), kind, &fields, None, file);
            assert_refuses_field(&source, kind, "a");
        }
        let dir = tempfile::tempdir().unwrap();
        let source = table(
            dir.path(),
            json!([{"id": 1, "name": "id", "required": false, "type": "long"},
                   {"id": 3, "name": "a", "required": false, "type": ty}]),
            json!({}),
            vec![File::rows(vec![
                with_id("id", 1, longs(&[1])),
                with_id("a", 3, column),
            ])],
        );
        let why = refused(&source);
        assert!(why.contains("`a`"), "{ty}: {why}");
        assert_eq!(cells(&page(&source, &["id"]).unwrap()), rows(&["1"]));
    }
}

/// A nested value that is null stays null, and is not one whose fields are, when its fields are not
/// where the table has them.
#[test]
fn a_null_nested_value_stays_null() {
    let fields = json!([
        {"id": 3, "name": "a", "required": false, "type": "long"},
        {"id": 5, "name": "c", "required": false, "type": "long", "initial-default": 7},
    ]);
    for kind in NESTS {
        let old = vec![with_id("a", 3, longs(&[1, 2, 3]))];
        let columns = vec![
            with_id("id", 1, longs(&[1, 2, 3])),
            with_id("n", 2, nest(kind, with_id, old, &[1])),
        ];
        let dir = tempfile::tempdir().unwrap();
        let source = table(
            dir.path(),
            json!([
                {"id": 1, "name": "id", "required": false, "type": "long"},
                {"id": 2, "name": "n", "required": false, "type": nest_type(kind, &fields)},
            ]),
            json!({}),
            vec![
                File::rows(columns),
                File::deletes(&[1], vec![with_id("id", 1, longs(&[1]))]),
            ],
        );
        let third = format!("3|{}", nest_shown(kind, "{a: 3, c: 7}"));
        assert_eq!(read(&source), rows(&["2|-", &third]));
    }
}

/// SQL reads a field out of a struct without a look at whether the struct is null, so a field the
/// file lacks has its default, or its partition's value, only in the rows that have the struct: in
/// a null column, in a null element, and in a null struct inside another.
#[cfg(feature = "sql")]
#[test]
fn a_field_of_a_null_struct_has_no_default() {
    let long =
        |id: i32, name: &str| json!({"id": id, "name": name, "required": false, "type": "long"});
    let mut c = long(5, "c");
    c["initial-default"] = json!(7);
    let fields = json!([long(3, "a"), c]);
    let id = || with_id("id", 1, longs(&[1, 2]));
    let a = StructArray::new(
        Fields::from(vec![with_id("a", 3, longs(&[1, 2])).0]),
        vec![longs(&[1, 2])],
        Some(vec![true, false].into()),
    );
    let element = |a| {
        let (field, values) = with_id("element", 50, a);
        let offsets = OffsetBuffer::from_lengths([1, 1]);
        Arc::new(ListArray::new(Arc::new(field), offsets, values, None)) as ArrayRef
    };
    let within = |a: ArrayRef| {
        let (field, a) = with_id("in", 60, a);
        Arc::new(StructArray::new(Fields::from(vec![field]), vec![a], None)) as ArrayRef
    };
    let in_struct = json!({"type": "struct", "fields": [
        {"id": 60, "name": "in", "required": false, "type": nest_type("struct", &fields)}]});
    let a: ArrayRef = Arc::new(a);
    for (ty, column, field) in [
        (nest_type("struct", &fields), a.clone(), "n['c']"),
        (nest_type("list", &fields), element(a.clone()), "n[1]['c']"),
        (in_struct, within(a.clone()), "n['in']['c']"),
    ] {
        for (partitioned, value) in [(false, 7), (true, 9)] {
            let dir = tempfile::tempdir().unwrap();
            let file = File::rows(vec![id(), with_id("n", 2, column.clone())]);
            let (more, file) = match partitioned {
                true => (
                    identity_on(5),
                    file.at(0, vec![(json!("long"), Value::Long(value))]),
                ),
                false => (json!({}), file),
            };
            let columns =
                json!([long(1, "id"), {"id": 2, "name": "n", "required": false, "type": ty}]);
            let source = table(dir.path(), columns, more, vec![file]);
            let answer = |query: String| cells(&sql(&source, &query).unwrap());
            assert_eq!(
                answer(format!("SELECT id, {field} FROM t")),
                rows(&[&format!("1|{value}"), "2|-"])
            );
            assert_eq!(
                answer(format!("SELECT sum({field}), count({field}) FROM t")),
                rows(&[&format!("{value}|1")])
            );
            assert_eq!(
                answer(format!("SELECT id FROM t WHERE {field} IS NULL")),
                rows(&["2"])
            );
        }
    }
}

/// A `variant` or a `geometry`, which this reader does not map, is as the files have it; the fields
/// beside it are found as any are, by the table's own schema and not the first file's.
#[test]
fn the_fields_beside_an_unmapped_one_are_found_by_id() {
    let bytes = |b: &[u8]| -> ArrayRef { Arc::new(BinaryArray::from(vec![b])) };
    let variant = |more: Option<ArrayRef>| -> ArrayRef {
        let mut of = vec![
            without_id("metadata", bytes(&[1])),
            without_id("value", bytes(&[2])),
        ];
        of.extend(more.map(|typed| without_id("typed_value", typed)));
        let (fields, columns): (Vec<_>, Vec<_>) = of.into_iter().unzip();
        Arc::new(StructArray::new(Fields::from(fields), columns, None))
    };
    for (ty, column, shown) in [
        ("variant", variant(None), "{metadata: 01, value: 02}"),
        ("geometry(srid:4326)", bytes(&[3]), "03"),
    ] {
        let fields = json!([
            {"id": 3, "name": "v", "required": false, "type": ty},
            {"id": 5, "name": "n2", "required": false, "type": "long"},
            {"id": 6, "name": "b", "required": false, "type": "long", "initial-default": 1},
        ]);
        let v = || with_id("v", 3, column.clone());
        // Field 4 dropped, 5 given a new name and a wider type, and 6 added under 4's name.
        let small: ArrayRef = Arc::new(Int32Array::from(vec![5]));
        let old = || {
            vec![
                v(),
                with_id("b", 4, longs(&[777])),
                with_id("n", 5, small.clone()),
            ]
        };
        let new = || {
            vec![
                v(),
                with_id("n2", 5, longs(&[6])),
                with_id("b", 6, longs(&[7])),
            ]
        };
        for kind in NESTS {
            let was = nest_shown(kind, &format!("{{v: {shown}, n2: 5, b: 1}}"));
            let is = nest_shown(kind, &format!("{{v: {shown}, n2: 6, b: 7}}"));
            let dir = tempfile::tempdir().unwrap();
            let files = vec![(with_id as Named, old()), (with_id, new())];
            let source = nested(dir.path(), kind, &fields, None, files);
            assert_eq!(
                read(&source),
                rows(&[&format!("1|{was}"), &format!("2|{is}")])
            );
            let dir = tempfile::tempdir().unwrap();
            let files = vec![(with_id as Named, new()), (with_id, old())];
            let source = nested(dir.path(), kind, &fields, None, files);
            assert_eq!(
                read(&source),
                rows(&[&format!("1|{is}"), &format!("2|{was}")])
            );
        }
    }

    // One file has the value in a field that the others have not: not a null, and not to be known.
    let fields = json!([{"id": 3, "name": "v", "required": false, "type": "variant"}]);
    let shredded = variant(Some(longs(&[8])));
    let dir = tempfile::tempdir().unwrap();
    let files = vec![
        (with_id as Named, vec![with_id("v", 3, variant(None))]),
        (with_id, vec![with_id("v", 3, shredded)]),
    ];
    let source = nested(dir.path(), "struct", &fields, None, files);
    let why = refused(&source);
    assert!(
        why.contains("`n.v`") && why.contains("typed_value"),
        "{why}"
    );
}

/// The Arrow schema some writers leave in a Parquet file says in which of Arrow's layouts they had
/// the rows, and may lack the field ids, which are in the file's own: it is not gone by, neither in
/// a data file nor in a delete's.
#[test]
fn the_writers_arrow_schema_is_not_gone_by() {
    let dir = tempfile::tempdir().unwrap();
    let list = |of: &[&str]| -> ArrayRef {
        let (field, values) = with_id("element", 50, Arc::new(LargeStringArray::from(of.to_vec())));
        let offsets = OffsetBuffer::from_lengths(vec![1; of.len()]);
        Arc::new(LargeListArray::new(Arc::new(field), offsets, values, None))
    };
    let words: DictionaryArray<Int32Type> = vec!["p", "q", "p"].into_iter().collect();
    let source = table(
        dir.path(),
        json!([
            {"id": 1, "name": "id", "required": false, "type": "long"},
            {"id": 2, "name": "new", "required": false, "type": "string"},
            {"id": 4, "name": "l", "required": false, "type": {"type": "list", "element-id": 50,
                "element": "string", "element-required": false}},
            {"id": 5, "name": "b", "required": false, "type": "long"},
        ]),
        json!({}),
        vec![
            File::rows(vec![
                with_id("id", 1, longs(&[1, 2, 3])),
                with_id("old", 2, Arc::new(words)),
                with_id("b", 3, longs(&[7, 8, 9])),
                with_id("l", 4, list(&["x", "y", "z"])),
            ]),
            File::deletes(&[1], vec![with_id("key", 1, longs(&[2]))]),
            File {
                content: 1,
                ..File::deletes(
                    &[],
                    vec![
                        without_id(
                            "file_path",
                            Arc::new(LargeStringArray::from(vec!["data/0.parquet"])),
                        ),
                        without_id("pos", longs(&[2])),
                    ],
                )
            },
        ],
    );
    let want = rows(&["1|p|[x]|-"]);
    assert_eq!(read(&source), want);

    for file in ["data/0.parquet", "data/1.parquet"] {
        let path = dir.path().join("tbl").join(file);
        let builder =
            ParquetRecordBatchReaderBuilder::try_new(fs::File::open(&path).unwrap()).unwrap();
        let schema = builder.schema().clone();
        let batches: Vec<_> = builder.build().unwrap().map(|b| b.unwrap()).collect();
        let bare = schema
            .fields()
            .iter()
            .map(|f| f.as_ref().clone().with_metadata(HashMap::new()));
        let mut properties = WriterProperties::default();
        add_encoded_arrow_schema_to_metadata(
            &ArrowSchema::new(bare.collect::<Vec<_>>()),
            &mut properties,
        );
        let options = ArrowWriterOptions::new()
            .with_properties(properties)
            .with_skip_arrow_metadata(true);
        let out = fs::File::create(&path).unwrap();
        let mut writer = ArrowWriter::try_new_with_options(out, schema, options).unwrap();
        for batch in &batches {
            writer.write(batch).unwrap();
        }
        writer.close().unwrap();
        let hinted = ParquetRecordBatchReaderBuilder::try_new(fs::File::open(&path).unwrap());
        let hinted = hinted.unwrap().schema().clone();
        assert!(hinted.field(0).metadata().is_empty(), "{hinted}");
    }
    assert_eq!(read(&source), want);
}

/// Parquet's old 96-bit timestamps, which Spark and Hive write, are read as the dates they are,
/// also those that nanoseconds do not hold: beside other columns and inside a nested one, whether or
/// not the writer left its Arrow schema, and as an instant where the table's column is one.
#[test]
fn old_timestamps_are_read_as_the_dates_they_are() {
    use parquet::data_type::{Int64Type, Int96, Int96Type};
    use parquet::file::writer::SerializedFileWriter;
    // The first Julian day of 1970, and days from it.
    let at = |days: i32, nanos: u64| {
        let mut value = Int96::new();
        value.set_data(
            nanos as u32,
            (nanos >> 32) as u32,
            (2_440_588 + days) as u32,
        );
        value
    };
    let days = [
        at(0, 1_000),
        at(2_932_896, 86_399_999_999_000),
        at(-135_140, 0),
    ];
    let shown = [
        "1970-01-01T00:00:00.000001",
        "9999-12-31T23:59:59.999999",
        "1600-01-01T00:00:00",
    ];
    let schema = "message t {
        optional int64 id = 1;
        optional group n = 2 { optional int64 a = 3; optional int96 at = 4; }
        optional int96 ts = 5;
        optional int96 tz = 6;
    }";
    let schema = Arc::new(parquet::schema::parser::parse_message_type(schema).unwrap());
    let arrow = ArrowSchema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new(
            "n",
            DataType::Struct(Fields::from(vec![
                Field::new("a", DataType::Int64, true),
                Field::new("at", DataType::Timestamp(TimeUnit::Microsecond, None), true),
            ])),
            true,
        ),
        Field::new("ts", DataType::Timestamp(TimeUnit::Microsecond, None), true),
        Field::new("tz", DataType::Timestamp(TimeUnit::Microsecond, None), true),
    ]);
    for described in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let of = |id: i32, name: &str, ty: serde_json::Value| json!({"id": id, "name": name, "required": false, "type": ty});
        let inside = json!([of(3, "a", json!("long")), of(4, "at", json!("timestamp"))]);
        let source = table(
            dir.path(),
            json!([
                of(1, "id", json!("long")),
                of(2, "n", json!({"type": "struct", "fields": inside})),
                of(5, "ts", json!("timestamp")),
                of(6, "tz", json!("timestamptz")),
            ]),
            json!({}),
            // Three rows, for the manifest to count.
            vec![File::rows(vec![with_id("id", 1, longs(&[1, 2, 3]))])],
        );
        let mut properties = WriterProperties::default();
        if described {
            add_encoded_arrow_schema_to_metadata(&arrow, &mut properties);
        }
        let out = fs::File::create(dir.path().join("tbl/data/0.parquet")).unwrap();
        let mut writer =
            SerializedFileWriter::new(out, schema.clone(), Arc::new(properties)).unwrap();
        let mut group = writer.next_row_group().unwrap();
        for leaf in 0..5 {
            let mut column = group.next_column().unwrap().unwrap();
            let full = [if (1..3).contains(&leaf) { 2 } else { 1 }; 3];
            match leaf {
                0 | 1 => column
                    .typed::<Int64Type>()
                    .write_batch(&[1, 2, 3], Some(&full), None),
                _ => column
                    .typed::<Int96Type>()
                    .write_batch(&days, Some(&full), None),
            }
            .unwrap();
            column.close().unwrap();
        }
        group.close().unwrap();
        writer.close().unwrap();
        let want: Vec<String> = (shown.iter().zip(1..))
            .map(|(at, id)| format!("{id}|{{a: {id}, at: {at}}}|{at}|{at}Z"))
            .collect();
        let want: Vec<&str> = want.iter().map(String::as_str).collect();
        assert_eq!(read(&source), rows(&want), "described: {described}");
        let old = found(&source, "ts", FilterOp::Lt, "1700-01-01T00:00:00");
        assert_eq!(cells(&old), rows(&[want[2]]));
    }
}

/// The same where the table's own column is in nanoseconds, which those timestamps are in too: no
/// digit is lost, in a delete's key neither, and the column beside it still has its far dates.
#[test]
fn an_old_timestamp_keeps_its_nanoseconds_in_a_column_of_them() {
    use parquet::data_type::{Int96, Int96Type};
    use parquet::file::writer::SerializedFileWriter;
    // 1 January 2020, `nanos` after midnight; and the last day of 9999.
    let day = |day: u32, nanos: u32| Int96::from(vec![nanos, 0, day]);
    let (new_year, last_day) = (2_458_850, 5_373_484);
    let write = |path: &Path, schema: &str, leaves: &[(Vec<Int96>, Vec<i16>)]| {
        let schema = parquet::schema::parser::parse_message_type(schema).unwrap();
        let out = fs::File::create(path).unwrap();
        let mut writer =
            SerializedFileWriter::new(out, Arc::new(schema), Default::default()).unwrap();
        let mut group = writer.next_row_group().unwrap();
        for (values, full) in leaves {
            let mut column = group.next_column().unwrap().unwrap();
            let one_each = vec![0; full.len()];
            column
                .typed::<Int96Type>()
                .write_batch(values, Some(full), Some(&one_each))
                .unwrap();
            column.close().unwrap();
        }
        group.close().unwrap();
        writer.close().unwrap();
    };
    let schema = "message t {
        optional int96 ts = 1;
        optional int96 far = 2;
        optional group s = 3 { required int96 t = 4; optional int96 far = 5; }
        optional group l (LIST) = 6 { repeated group list { optional int96 element = 7; } }
        optional group m (MAP) = 8 {
            repeated group key_value { required int96 key = 9; optional int96 value = 10; }
        }
    }";
    let (fine, far) = (day(new_year, 123_456_789), day(last_day, 0));
    let both = |of: &Int96, full: i16| (vec![*of; 2], vec![full; 2]);
    let leaves = [
        (vec![fine, day(new_year, 123_456_788)], vec![1, 1]),
        both(&far, 1),
        // The struct is null in the second row.
        (vec![fine], vec![1, 0]),
        (vec![far], vec![2, 0]),
        both(&fine, 3),
        both(&fine, 2),
        both(&far, 3),
    ];
    let field = |id: i32, name: &str, required: bool, ty: serde_json::Value| json!({"id": id, "name": name, "required": required, "type": ty});
    let (ns, us) = (json!("timestamp_ns"), json!("timestamp"));
    let fields = json!([
        field(1, "ts", false, ns.clone()),
        field(2, "far", false, us.clone()),
        field(
            3,
            "s",
            false,
            json!({"type": "struct", "fields": [
                field(4, "t", true, ns.clone()), field(5, "far", false, us.clone()),
            ]})
        ),
        field(
            6,
            "l",
            false,
            json!({"type": "list", "element-id": 7, "element-required": false,
            "element": "timestamp_ns"})
        ),
        field(
            8,
            "m",
            false,
            json!({"type": "map", "key-id": 9, "key": "timestamp_ns",
            "value-id": 10, "value-required": false, "value": "timestamp"})
        ),
    ]);
    // One dropped had the name of the first, and is no longer what a file without ids has there.
    let schemas = json!([
        {"schema-id": 1, "type": "struct", "fields": [field(20, "ts", false, us.clone())]},
        {"schema-id": 0, "type": "struct", "fields": fields},
    ]);
    let names = json!([
        {"field-id": 1, "names": ["ts"]}, {"field-id": 2, "names": ["far"]},
        {"field-id": 3, "names": ["s"], "fields": [
            {"field-id": 4, "names": ["t"]}, {"field-id": 5, "names": ["far"]}]},
        {"field-id": 6, "names": ["l"], "fields": [{"field-id": 7, "names": ["element"]}]},
        {"field-id": 8, "names": ["m"], "fields": [
            {"field-id": 9, "names": ["key"]}, {"field-id": 10, "names": ["value"]}]},
    ]);
    let (mut no_ids, mut rest) = (String::new(), schema);
    while let Some((before, after)) = rest.split_once(" = ") {
        no_ids += before;
        rest = after.trim_start_matches(|c: char| c.is_ascii_digit());
    }
    no_ids += rest;
    let mapped = json!({"schema.name-mapping.default": names.to_string()});
    for (schema, properties) in [(schema, json!({})), (&no_ids, json!({})), (&no_ids, mapped)] {
        let dir = tempfile::tempdir().unwrap();
        let more = json!({"schemas": schemas.clone(), "properties": properties});
        let two = || File::rows(vec![with_id("id", 11, longs(&[1, 2]))]);
        let source = table(dir.path(), fields.clone(), more.clone(), vec![two()]);
        write(&dir.path().join("tbl/data/0.parquet"), schema, &leaves);
        let (at, far) = ("2020-01-01T00:00:00.123456789", "9999-12-31T00:00:00");
        let nested = format!("[{at}]|{{{at}: {far}}}");
        let first = format!("{at}|{far}|{{t: {at}, far: {far}}}|{nested}");
        let second = format!("2020-01-01T00:00:00.123456788|{far}|-|{nested}");
        assert_eq!(read(&source), rows(&[&first, &second]), "{schema}");

        // A delete of the second, which is the first but for a nanosecond.
        let dir = tempfile::tempdir().unwrap();
        let delete = File::deletes(&[1], vec![with_id("ts", 1, longs(&[0]))]);
        let source = table(dir.path(), fields.clone(), more, vec![two(), delete]);
        write(&dir.path().join("tbl/data/0.parquet"), schema, &leaves);
        let key = "message t { optional int96 ts = 1; }";
        let gone = (vec![day(new_year, 123_456_788)], vec![1]);
        write(&dir.path().join("tbl/data/1.parquet"), key, &[gone]);
        assert_eq!(read(&source), rows(&[&first]), "{schema}");
    }
}

/// Parquet's column with no type but null, and one of bytes a writer did not say are text.
#[test]
fn a_column_with_less_of_a_type_than_the_tables_is_read() {
    let bytes = |b: &[u8]| -> ArrayRef { Arc::new(BinaryArray::from(vec![b])) };
    for (column, shown) in [
        (new_null_array(&DataType::Null, 1), "-"),
        (bytes("é".as_bytes()), "é"),
    ] {
        let fields = json!([{"id": 3, "name": "a", "required": false, "type": "string"}]);
        for kind in NESTS {
            let dir = tempfile::tempdir().unwrap();
            let file = vec![(with_id as Named, vec![with_id("a", 3, column.clone())])];
            let source = nested(dir.path(), kind, &fields, None, file);
            let want = nest_shown(kind, &format!("{{a: {shown}}}"));
            assert_eq!(read(&source), rows(&[&format!("1|{want}")]));
        }
    }
    let fields = json!([{"id": 3, "name": "a", "required": false, "type": "string"}]);
    let dir = tempfile::tempdir().unwrap();
    let file = vec![(with_id as Named, vec![with_id("a", 3, bytes(&[0xff]))])];
    let source = nested(dir.path(), "struct", &fields, None, file);
    assert_refuses_field(&source, "struct", "a");
}

/// A partition's value comes before a column of the same name in a file with no field ids: a Hive
/// table's directory says what the column is. A null one does not, since a writer that finds no
/// value for a partition records null.
#[test]
fn a_partitions_value_comes_before_a_column_found_by_name() {
    let fields = json!([
        {"id": 1, "name": "id", "required": false, "type": "long"},
        {"id": 2, "name": "part", "required": false, "type": "string"},
    ]);
    let mapping = r#"[{"field-id": 1, "names": ["id"]}, {"field-id": 2, "names": ["part"]}]"#;
    let mut mapped = identity_on(2);
    mapped["properties"] = json!({"schema.name-mapping.default": mapping});
    let maybe = json!(["null", "string"]);
    let eu = || vec![(maybe.clone(), Value::Union(1, Box::new(text("EU"))))];
    let none = || vec![(maybe.clone(), Value::Union(0, Box::new(Value::Null)))];
    let columns = |id: i64| {
        vec![
            without_id("id", longs(&[id])),
            without_id("part", texts(&["in the file"])),
        ]
    };
    for more in [mapped, identity_on(2)] {
        let dir = tempfile::tempdir().unwrap();
        let files = vec![
            File::rows(columns(1)).at(0, eu()),
            File::rows(columns(2)).at(0, none()),
        ];
        let source = table(dir.path(), fields.clone(), more, files);
        assert_eq!(read(&source), rows(&["1|EU", "2|in the file"]));
    }
}

/// A file's spec is the only one there is, when its manifest names none; and the fields of version
/// 1 metadata's `partition-spec`, where there is no list of them.
#[test]
fn a_files_only_spec_need_not_be_named() {
    let fields = json!([
        {"id": 1, "name": "id", "required": false, "type": "long"},
        {"id": 2, "name": "part", "required": false, "type": "string"},
    ]);
    let version_1 = json!({
        "format-version": 1,
        "partition-specs": null,
        "partition-spec": [
            {"source-id": 2, "field-id": 1000, "name": "part", "transform": "identity"}],
    });
    for (more, spec) in [
        (identity_on(2), None),
        (version_1.clone(), None),
        (version_1, Some(0)),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let eu = vec![(text_type(), text("EU"))];
        let file = File::rows(vec![with_id("id", 1, longs(&[1]))]).at(0, eu);
        let file = File { spec, ..file };
        let source = table(dir.path(), fields.clone(), more, vec![file]);
        assert_eq!(read(&source), rows(&["1|EU"]));
    }
}

/// An equality delete's own file is read by the same rules: with no field ids, by the name mapping,
/// or with none by name.
#[test]
fn a_delete_file_with_no_field_ids_is_read_by_name() {
    let fields = json!([
        {"id": 1, "name": "id", "required": false, "type": "long"},
        {"id": 2, "name": "full_name", "required": false, "type": "string"},
    ]);
    let mapping = r#"[{"field-id": 1, "names": ["id"]},
                      {"field-id": 2, "names": ["full_name", "name"]}]"#;
    let mapped = json!({"properties": {"schema.name-mapping.default": mapping}});
    for (more, name) in [(mapped, "name"), (json!({}), "full_name")] {
        let dir = tempfile::tempdir().unwrap();
        let source = table(
            dir.path(),
            fields.clone(),
            more,
            vec![
                File::rows(vec![
                    with_id("id", 1, longs(&[1, 2])),
                    with_id("full_name", 2, texts(&["ada", "bob"])),
                ]),
                File::deletes(&[2], vec![without_id(name, texts(&["bob"]))]),
            ],
        );
        assert_eq!(read(&source), rows(&["1|ada"]));
    }
}

/// An equality delete may compare a column dropped since: a file written before still has it, in
/// the type an older schema gives it, and one written with neither has null, which the delete's own
/// null matches.
#[test]
fn a_delete_of_a_dropped_column_is_followed() {
    let id = json!({"id": 1, "name": "id", "required": false, "type": "long"});
    let old = json!({"id": 2, "name": "old", "required": false, "type": "double"});
    let schemas = json!({"current-schema-id": 1, "schemas": [
        {"schema-id": 0, "type": "struct", "fields": [id, old]},
        {"schema-id": 1, "type": "struct", "fields": [id]},
    ]});
    let doubles = |values: Vec<Option<f64>>| Arc::new(Float64Array::from(values));
    let dir = tempfile::tempdir().unwrap();
    let source = table(
        dir.path(),
        json!([id]),
        schemas,
        vec![
            File::rows(vec![
                with_id("id", 1, longs(&[1, 2])),
                with_id("old", 2, Arc::new(Float32Array::from(vec![0.1, 0.5]))),
            ]),
            File::rows(vec![
                without_id("id", longs(&[3, 4])),
                without_id("old", doubles(vec![Some(0.5), Some(0.25)])),
            ]),
            File::rows(vec![with_id("id", 1, longs(&[5]))]),
            File::deletes(
                &[2],
                vec![with_id("old", 2, doubles(vec![Some(0.5), None]))],
            ),
        ],
    );
    assert_eq!(read(&source), rows(&["1", "4"]));
}

/// An equality delete of a field that no schema has at the top, and no data file either, is
/// refused. Compared as null it would delete nothing, and nobody would be told.
#[test]
fn a_delete_of_an_unknown_field_is_refused() {
    let id = json!({"id": 1, "name": "id", "required": false, "type": "long"});
    let nested = json!({"id": 2, "name": "n", "required": false, "type": {"type": "struct",
        "fields": [{"id": 3, "name": "a", "required": false, "type": "long"}]}});
    let inner = || nest("struct", with_id, vec![with_id("a", 3, longs(&[7]))], &[]);
    for field in [3, 9] {
        let dir = tempfile::tempdir().unwrap();
        let source = table(
            dir.path(),
            json!([id, nested]),
            json!({}),
            vec![
                File::rows(vec![
                    with_id("id", 1, longs(&[1])),
                    with_id("n", 2, inner()),
                ]),
                File::deletes(&[field], vec![with_id("a", field, longs(&[7]))]),
            ],
        );
        let why = refused(&source);
        assert!(why.contains(&format!("field-id {field}")), "{why}");
    }
}

/// An equality delete that reaches none of the files, being older than they are or of another
/// partition, is not read: neither what it lacks nor that it is gone refuses the table.
#[test]
fn a_delete_that_reaches_no_file_is_not_read() {
    let fields = json!([
        {"id": 1, "name": "id", "required": false, "type": "long"},
        {"id": 2, "name": "part", "required": false, "type": "string"},
    ]);
    let at = |part: &str| vec![(text_type(), text(part))];
    let data = || {
        let columns = vec![
            with_id("id", 1, longs(&[1, 2])),
            with_id("part", 2, texts(&["EU", "EU"])),
        ];
        File {
            seq: 2,
            ..File::rows(columns)
        }
        .at(0, at("EU"))
    };
    let delete = |seq: i64, part: &str| {
        let broken = File::deletes(&[], vec![with_id("id", 1, longs(&[1]))]);
        File { seq, ..broken }.at(0, at(part))
    };
    for (seq, part) in [(2, "EU"), (1, "EU"), (3, "US")] {
        let dir = tempfile::tempdir().unwrap();
        let files = vec![data(), delete(seq, part)];
        let source = table(dir.path(), fields.clone(), identity_on(2), files);
        fs::remove_file(source.path.join("data/1.parquet")).unwrap();
        assert_eq!(read(&source), rows(&["1|EU", "2|EU"]));
    }
    let dir = tempfile::tempdir().unwrap();
    let files = vec![data(), delete(3, "EU")];
    let why = refused(&table(dir.path(), fields, identity_on(2), files));
    assert!(why.contains("no columns to compare"), "{why}");
}

/// A manifest may count as null in every row a column that its file leaves out. The rows have its
/// partition's value, or its default, and a filter finds them by it.
#[test]
fn a_column_a_file_leaves_out_is_not_null_for_its_statistics() {
    let field = |default: Option<&str>| {
        let part = json!({"id": 2, "name": "part", "required": false, "type": "string",
                          "initial-default": default});
        json!([{"id": 1, "name": "id", "required": false, "type": "long"}, part])
    };
    let file = || File {
        nulls: vec![2],
        ..File::rows(vec![with_id("id", 1, longs(&[1, 2]))])
    };
    let eu = vec![(text_type(), text("EU"))];
    for (fields, more, file) in [
        (field(None), identity_on(2), file().at(0, eu)),
        (field(Some("EU")), json!({}), file()),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let source = table(dir.path(), fields, more, vec![file]);
        assert_eq!(read(&source), rows(&["1|EU", "2|EU"]));
        assert!(cells(&found(&source, "part", FilterOp::IsNull, "")).is_empty());
    }
}

/// A column of format version 3's `unknown` is null in every row, and a filter knows it to be.
#[test]
fn an_unknown_column_is_null() {
    let dir = tempfile::tempdir().unwrap();
    let fields = json!([
        {"id": 1, "name": "id", "required": false, "type": "long"},
        {"id": 2, "name": "u", "required": false, "type": "unknown"},
    ]);
    let files = vec![File::rows(vec![with_id("id", 1, longs(&[1, 2]))])];
    let source = table(dir.path(), fields, json!({}), files);
    assert_eq!(read(&source), rows(&["1|-", "2|-"]));
    let is_null = found(&source, "u", FilterOp::IsNull, "");
    assert_eq!(cells(&is_null), rows(&["1|-", "2|-"]));
    assert!(cells(&found(&source, "u", FilterOp::NotNull, "")).is_empty());
    let ctx = RequestContext::detached();
    let profile = LocalReaderEngine::default().profile(&ctx, &source, 100);
    let column = profile.unwrap().columns.swap_remove(1);
    assert_eq!((column.name.as_str(), column.null_count), ("u", 2));
    assert_eq!((column.min, column.max), (None, None));
}

/// Iceberg's Java library once recorded a day and an hour before 1970 as the one after. A filter
/// reads the file whichever way it was recorded, and no file of another day.
#[test]
fn a_day_or_an_hour_before_1970_may_be_recorded_as_the_next() {
    use arrow_array::TimestampMicrosecondArray;
    let fields = json!([
        {"id": 1, "name": "id", "required": false, "type": "long"},
        {"id": 2, "name": "ts", "required": false, "type": "timestamp"},
    ]);
    // 1969-12-30T05:00:00.
    let ts = -43 * 3_600_000_000_i64;
    let day = json!({"type": "int", "logicalType": "date"});
    for (transform, ty, value) in [
        ("day", &day, Value::Date(-2)),
        ("day", &day, Value::Date(-1)),
        ("hour", &json!("int"), Value::Int(-43)),
        ("hour", &json!("int"), Value::Int(-42)),
    ] {
        let mut more = identity_on(2);
        more["partition-specs"][0]["fields"][0]["transform"] = json!(transform);
        let columns = vec![
            with_id("id", 1, longs(&[1])),
            with_id("ts", 2, Arc::new(TimestampMicrosecondArray::from(vec![ts]))),
        ];
        let file = File::rows(columns).at(0, vec![(ty.clone(), value.clone())]);
        let dir = tempfile::tempdir().unwrap();
        let source = table(dir.path(), fields.clone(), more, vec![file]);
        assert_eq!(read(&source), rows(&["1|1969-12-30T05:00:00"]), "{value:?}");
        for other in ["1969-12-28T05:00:00", "1970-01-02T05:00:00"] {
            let spec = ScanSpec {
                filters: vec![FilterSpec {
                    column: "ts".into(),
                    op: FilterOp::Eq,
                    value: other.into(),
                }],
                limit: 10,
                ..Default::default()
            };
            let found = LocalReaderEngine::default()
                .scan(&RequestContext::detached(), &source, &spec)
                .unwrap();
            assert_eq!(found.scanned_rows, 0, "{value:?} for {other}");
        }
    }
}

/// `lakeleto checksum --state` of `source`: how many files it has, and how many were read for it.
/// Its numbers are those of a reading of every row.
#[cfg(feature = "sql")]
fn summed(
    source: &Source,
    only: &[&str],
    state: &mut Option<lakeleto::checksum::State>,
) -> (u64, u64) {
    use lakeleto::checksum::{checksum, checksum_since};
    let sql = Arc::new(lakeleto::engine::sql::DataFusionEngine::default());
    let engines = lakeleto::EngineRegistry::new(sql.clone()).with_sql(sql);
    let only: Vec<String> = only.iter().map(|c| c.to_string()).collect();
    let ctx = RequestContext::detached();
    let (mut report, now) = checksum_since(&ctx, &engines, source, &only, state.as_ref()).unwrap();
    let files = report.files.take().unwrap();
    assert_eq!(report, checksum(&ctx, &engines, source, &only).unwrap());
    assert_eq!(now.sums.files.len() as u64, files.total);
    // The rows' files are the first ones: with nothing in them, they are not to be opened.
    let data = source.path.join("data");
    let held: Vec<_> = (0..files.total)
        .map(|n| data.join(format!("{n}.parquet")))
        .map(|path| (fs::read(&path).unwrap(), path))
        .collect();
    held.iter()
        .for_each(|(_, path)| fs::write(path, "").unwrap());
    let (again, same) = checksum_since(&ctx, &engines, source, &only, Some(&now)).unwrap();
    assert_eq!((again.sum, again.files.unwrap().read), (report.sum, 0));
    assert_eq!(same, now);
    assert!(checksum(&ctx, &engines, source, &only).is_err());
    (held.iter()).for_each(|(bytes, path)| fs::write(path, bytes).unwrap());
    *state = Some(now);
    (files.total, files.read)
}

/// A file is read again when other rows of it are deleted, and when the table says otherwise what
/// its columns are; and no other is.
#[test]
#[cfg(feature = "sql")]
fn a_checksum_reads_the_files_that_are_not_as_they_were() {
    let dir = tempfile::tempdir().unwrap();
    let id = |ids: &[i64]| with_id("id", 1, longs(ids));
    let region = |name: &str, n: usize| with_id("region", 2, texts(&vec![name; n]));
    let base = || {
        vec![
            File::rows(vec![id(&[1, 2]), region("eu", 2)]).at(0, vec![(text_type(), text("eu"))]),
            File::rows(vec![id(&[3, 4]), region("us", 2)]).at(0, vec![(text_type(), text("us"))]),
        ]
    };
    let more =
        || vec![File::rows(vec![id(&[5]), region("eu", 1)]).at(0, vec![(text_type(), text("eu"))])];
    let deleted = || {
        let eu = File::deletes(&[1], vec![id(&[1])]).at(0, vec![(text_type(), text("eu"))]);
        let place = File {
            content: 1,
            seq: 2,
            ..File::rows(vec![
                without_id("file_path", texts(&["data/1.parquet"])),
                without_id("pos", longs(&[0])),
            ])
        }
        .at(0, vec![(text_type(), text("us"))]);
        (vec![eu], vec![place])
    };
    let fields = |name: &str| {
        json!([
            {"id": 1, "name": name, "required": false, "type": "long"},
            {"id": 2, "name": "region", "required": false, "type": "string"},
        ])
    };
    let of = |name: &str, files: Vec<Vec<File>>| {
        let files = files.into_iter().flatten().collect();
        table(dir.path(), fields(name), identity_on(2), files)
    };
    let mut state = None;
    let source = of("id", vec![base()]);
    assert_eq!(summed(&source, &[], &mut state), (2, 2));
    assert_eq!(summed(&source, &[], &mut state), (2, 0));
    let source = of("id", vec![base(), more()]);
    assert_eq!(summed(&source, &[], &mut state), (3, 1));
    // One of a partition's keys reaches the files of the partition.
    let source = of("id", vec![base(), more(), deleted().0]);
    assert_eq!(summed(&source, &[], &mut state), (3, 2));
    // One of a file's places reaches the file.
    let source = of("id", vec![base(), more(), deleted().0, deleted().1]);
    assert_eq!(summed(&source, &[], &mut state), (3, 1));
    // The same deletes, listed the other way round.
    let source = of("id", vec![base(), more(), deleted().1, deleted().0]);
    assert_eq!(summed(&source, &[], &mut state), (3, 0));

    let source = of("key", vec![base(), more(), deleted().0, deleted().1]);
    assert_eq!(summed(&source, &[], &mut state), (3, 3));
    assert_eq!(summed(&source, &["key"], &mut state), (3, 3));
    assert_eq!(summed(&source, &["key"], &mut state), (3, 0));
    let source = of("key", vec![base()]);
    assert_eq!(summed(&source, &["key"], &mut state), (2, 2));
}

/// What a file does not hold comes from the table's metadata, and is as much a part of its rows.
#[test]
#[cfg(feature = "sql")]
fn a_checksum_follows_what_the_metadata_says_of_a_column() {
    let dir = tempfile::tempdir().unwrap();
    let mut state = None;
    let mut of = |default: i64, mapped: &str, region: &str| {
        let fields = json!([
            {"id": 1, "name": "id", "required": false, "type": "long"},
            {"id": 2, "name": "region", "required": false, "type": "string"},
            {"id": 3, "name": "qty", "required": false, "type": "long", "initial-default": default},
        ]);
        let mapping = json!([{"field-id": 1, "names": [mapped]}]).to_string();
        let mut more = identity_on(2);
        more["properties"] = json!({"schema.name-mapping.default": mapping});
        let columns = vec![
            without_id("a", longs(&[1, 2])),
            without_id("b", longs(&[3, 4])),
        ];
        let file = File::rows(columns).at(0, vec![(text_type(), text(region))]);
        summed(
            &table(dir.path(), fields, more, vec![file]),
            &[],
            &mut state,
        )
    };
    assert_eq!(of(7, "a", "eu"), (1, 1));
    assert_eq!(of(7, "a", "eu"), (1, 0));
    assert_eq!(of(8, "a", "eu"), (1, 1));
    assert_eq!(of(8, "b", "eu"), (1, 1));
    assert_eq!(of(8, "b", "us"), (1, 1));
    assert_eq!(of(8, "b", "us"), (1, 0));
}

/// A nested column is not digested, and its type is part of the table's schema all the same.
#[test]
#[cfg(feature = "sql")]
fn a_state_is_found_again_beside_a_nested_column() {
    let dir = tempfile::tempdir().unwrap();
    let inner = || {
        vec![
            with_id("x", 5, longs(&[1, 2])),
            with_id("y", 6, longs(&[3, 4])),
        ]
    };
    let (fields, arrays): (Vec<Field>, Vec<ArrayRef>) = inner().into_iter().unzip();
    let pair: ArrayRef = Arc::new(StructArray::new(Fields::from(fields), arrays, None));
    let source = table(
        dir.path(),
        json!([
            {"id": 1, "name": "id", "required": false, "type": "long"},
            {"id": 4, "name": "at", "required": false, "type": {"type": "struct", "fields": [
                {"id": 5, "name": "x", "required": false, "type": "long"},
                {"id": 6, "name": "y", "required": false, "type": "long"},
            ]}},
        ]),
        json!({}),
        vec![File::rows(vec![
            with_id("id", 1, longs(&[1, 2])),
            with_id("at", 4, pair),
        ])],
    );
    let mut state = None;
    assert_eq!(summed(&source, &["id"], &mut state), (1, 1));
    for _ in 0..8 {
        assert_eq!(summed(&source, &["id"], &mut state), (1, 0));
    }
}
