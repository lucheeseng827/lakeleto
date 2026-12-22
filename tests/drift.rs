//! `lakeleto drift`: the schema variants across a Parquet dataset's files, read from their
//! footers. The fixture suite holds each kind of drift once — a column added, dropped, retyped or
//! moved, a file with no rows, a file that is not Parquet — and every case is held to the read: a
//! directory's read fails exactly when drift finds a column of two types, naming the same column,
//! types and file.

use std::fs::File;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;

use arrow_array::{new_null_array, ArrayRef, Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Fields, Schema, TimeUnit};
use parquet::arrow::ArrowWriter;

use lakeleto::drift::{
    drift, drift_at_most, Change, DriftReport, FailOn, ReferenceBy, FORMAT_VERSION,
};
use lakeleto::engine::Engine;
use lakeleto::{LocalReaderEngine, RequestContext, Source};

/// Write a Parquet file of `rows` rows (all null) with `columns`, making its directories.
fn write(root: &Path, rel: &str, columns: &[(&str, DataType)], rows: usize) -> PathBuf {
    let path = root.join(rel);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    let fields: Vec<Field> = columns
        .iter()
        .map(|(n, t)| Field::new(*n, t.clone(), true))
        .collect();
    let schema = Arc::new(Schema::new(fields));
    let arrays: Vec<ArrayRef> = columns
        .iter()
        .map(|(_, t)| new_null_array(t, rows))
        .collect();
    let mut w = ArrowWriter::try_new(File::create(&path).unwrap(), schema.clone(), None).unwrap();
    if !columns.is_empty() {
        w.write(&RecordBatch::try_new(schema, arrays).unwrap())
            .unwrap();
    }
    w.close().unwrap();
    path
}

fn base() -> Vec<(&'static str, DataType)> {
    vec![
        ("id", DataType::Int64),
        ("amount", DataType::Float64),
        ("name", DataType::Utf8),
    ]
}

fn run(dir: &Path, reference: Option<&str>) -> DriftReport {
    let source = Source::detect(dir).unwrap();
    drift(&RequestContext::detached(), &source, reference).unwrap()
}

/// The directory's own read: its schema, or why it failed.
fn read(dir: &Path) -> Result<lakeleto::engine::TableSchema, String> {
    let source = Source::detect(dir).unwrap();
    LocalReaderEngine::default()
        .schema(&RequestContext::detached(), &source)
        .map_err(|e| e.to_string())
}

/// The fixture suite: one directory holding every kind of drift once.
fn suite(root: &Path) {
    for m in ["01", "02", "03"] {
        write(
            root,
            &format!("year=2023/month={m}/part-0.parquet"),
            &base(),
            5,
        );
    }
    // A file with no rows, of the base schema.
    write(root, "year=2023/month=04/part-0.parquet", &base(), 0);
    // A column added.
    let mut added = base();
    added.push(("note", DataType::Utf8));
    write(root, "year=2024/month=01/part-0.parquet", &added, 7);
    // A column dropped.
    write(
        root,
        "year=2024/month=02/part-0.parquet",
        &[("id", DataType::Int64), ("amount", DataType::Float64)],
        3,
    );
    // A column retyped: `amount` is INT32 in one file and DOUBLE in the rest.
    write(
        root,
        "year=2024/month=05/part-0.parquet",
        &[
            ("id", DataType::Int64),
            ("amount", DataType::Int32),
            ("name", DataType::Utf8),
        ],
        2,
    );
    // The columns reordered.
    write(
        root,
        "year=2024/month=06/part-0.parquet",
        &[
            ("name", DataType::Utf8),
            ("id", DataType::Int64),
            ("amount", DataType::Float64),
        ],
        4,
    );
    // A file that fails to open.
    let bad = root.join("year=2024/month=07/part-0.parquet");
    std::fs::create_dir_all(bad.parent().unwrap()).unwrap();
    std::fs::write(&bad, b"not a parquet file").unwrap();
    // A sidecar, which no read sees.
    std::fs::write(root.join("_SUCCESS"), b"").unwrap();
}

#[test]
fn the_suite_names_each_kind_of_drift_and_where_it_is() {
    let dir = tempfile::tempdir().unwrap();
    suite(dir.path());
    let r = run(dir.path(), None);

    assert_eq!(r.format_version, FORMAT_VERSION);
    assert_eq!(r.scanned_rows, 0, "every figure is from a footer");
    assert_eq!(r.files.len(), 8, "every readable file is listed");
    assert_eq!(r.variants.len(), 5, "{:#?}", r.variants);

    // The reference is the variant most files hold: the base schema, in 4 files (one empty).
    let reference = r.reference.as_ref().unwrap();
    assert_eq!(reference.chosen, ReferenceBy::MostFiles);
    assert_eq!(reference.variant, 0);
    assert_eq!(reference.file, "year=2023/month=01/part-0.parquet");
    let v0 = &r.variants[0];
    assert_eq!((v0.files, v0.rows), (4, 15));
    assert!(v0.diff.is_empty());
    let month = v0.partitions.iter().find(|p| p.key == "month").unwrap();
    assert_eq!(
        (month.min.as_str(), month.max.as_str(), month.values),
        ("01", "04", 4)
    );
    let empty = r
        .files
        .iter()
        .find(|f| f.path == "year=2023/month=04/part-0.parquet")
        .unwrap();
    assert_eq!(
        (empty.rows, empty.variant),
        (0, 0),
        "a file with no rows is its schema's"
    );

    let variant_of = |path: &str| {
        let f = r.files.iter().find(|f| f.path == path).unwrap();
        &r.variants[f.variant]
    };
    let added = variant_of("year=2024/month=01/part-0.parquet");
    assert_eq!(added.diff.added.len(), 1);
    assert_eq!(
        (
            added.diff.added[0].name.as_str(),
            added.diff.added[0].data_type.as_str()
        ),
        ("note", "Utf8")
    );
    assert!(added.diff.dropped.is_empty() && added.diff.retyped.is_empty());
    assert!(!added.diff.reordered);

    let dropped = variant_of("year=2024/month=02/part-0.parquet");
    assert_eq!(dropped.diff.dropped.len(), 1);
    assert_eq!(dropped.diff.dropped[0].name, "name");
    assert!(dropped.diff.added.is_empty() && dropped.diff.retyped.is_empty());

    let retyped = variant_of("year=2024/month=05/part-0.parquet");
    assert_eq!(retyped.diff.retyped.len(), 1);
    let t = &retyped.diff.retyped[0];
    assert_eq!(
        (
            t.name.as_str(),
            t.reference_type.as_str(),
            t.data_type.as_str()
        ),
        ("amount", "Float64", "Int32")
    );
    // Its file and partition, as the done-when asks.
    assert_eq!(retyped.files, 1);
    assert_eq!(retyped.first_file, "year=2024/month=05/part-0.parquet");
    let parts: Vec<(String, String)> = retyped
        .partitions
        .iter()
        .map(|p| (p.key.clone(), p.min.clone()))
        .collect();
    assert_eq!(
        parts,
        vec![
            ("year".into(), "2024".into()),
            ("month".into(), "05".into())
        ]
    );

    let reordered = variant_of("year=2024/month=06/part-0.parquet");
    assert!(reordered.diff.reordered);
    assert!(reordered.diff.added.is_empty() && reordered.diff.dropped.is_empty());

    // The conflict: `amount` is two types, with the first file of each.
    assert_eq!(r.conflicts.len(), 1);
    let c = &r.conflicts[0];
    assert_eq!(c.column, "amount");
    let types: Vec<(&str, usize, &str)> = c
        .types
        .iter()
        .map(|t| (t.data_type.as_str(), t.files, t.first_file.as_str()))
        .collect();
    assert_eq!(
        types,
        vec![
            ("Float64", 7, "year=2023/month=01/part-0.parquet"),
            ("Int32", 1, "year=2024/month=05/part-0.parquet"),
        ]
    );

    // The file that is not Parquet is listed, with why, and does not stop the walk.
    assert_eq!(r.unreadable.len(), 1);
    assert_eq!(r.unreadable[0].path, "year=2024/month=07/part-0.parquet");
    assert!(!r.unreadable[0].error.is_empty());
    assert_eq!(r.unreadable[0].partitions[1].value, "07");

    assert_eq!(
        r.found,
        vec![
            Change::AddedColumn,
            Change::RemovedColumn,
            Change::TypeChange,
            Change::ColumnOrder,
            Change::Unreadable,
        ]
    );
    assert!(r.fails(&[FailOn::TypeChange]));
    assert!(r.fails(&[FailOn::Unreadable]));

    // And the report round-trips as the versioned artifact a later report is compared with.
    let json = serde_json::to_string(&r).unwrap();
    assert_eq!(DriftReport::from_json(&json).unwrap(), r);
}

#[test]
fn the_text_report_names_the_file_the_column_both_types_and_the_partition() {
    let dir = tempfile::tempdir().unwrap();
    suite(dir.path());
    let text = lakeleto::drift::render_text(&run(dir.path(), None));
    for needle in [
        "retyped     amount: Float64 in the reference, Int32 here",
        "year=2024/month=05/part-0.parquet",
        "partitions  year=2024, month=05",
        "amount: Float64 in 7 files",
        "Int32 in 1 file (first year=2024/month=05/part-0.parquet)",
        "added       note Utf8",
        "dropped     name Utf8",
        "unreadable 1 file whose footer could not be read",
        "no row read",
    ] {
        assert!(text.contains(needle), "missing {needle:?} in:\n{text}");
    }
}

#[test]
fn a_named_reference_is_what_the_others_are_compared_with() {
    let dir = tempfile::tempdir().unwrap();
    suite(dir.path());
    let r = run(dir.path(), Some("year=2024/month=05/part-0.parquet"));
    let reference = r.reference.as_ref().unwrap();
    assert_eq!(reference.chosen, ReferenceBy::Named);
    assert_eq!(reference.file, "year=2024/month=05/part-0.parquet");
    assert!(r.variants[reference.variant].diff.is_empty());
    // Against INT32, the base files are the retyped ones.
    let t = &r.variants[0].diff.retyped[0];
    assert_eq!(
        (t.reference_type.as_str(), t.data_type.as_str()),
        ("Int32", "Float64")
    );

    // Named as a path to the file, too.
    let full = dir.path().join("year=2024/month=05/part-0.parquet");
    let by_path = run(dir.path(), Some(full.to_str().unwrap()));
    assert_eq!(by_path.reference, r.reference);

    // A file that is not one of the dataset's, or that cannot be read, is refused.
    let source = Source::detect(dir.path()).unwrap();
    let ctx = RequestContext::detached();
    let err = drift(&ctx, &source, Some("nope.parquet"))
        .unwrap_err()
        .to_string();
    assert!(err.contains("not one of the dataset's files"), "{err}");
    let err = drift(&ctx, &source, Some("year=2024/month=07/part-0.parquet"))
        .unwrap_err()
        .to_string();
    assert!(err.contains("could not be read"), "{err}");
}

#[test]
fn a_tie_goes_to_the_variant_whose_first_file_sorts_first() {
    let dir = tempfile::tempdir().unwrap();
    write(dir.path(), "b.parquet", &[("x", DataType::Int64)], 1);
    write(dir.path(), "a.parquet", &[("x", DataType::Utf8)], 1);
    let r = run(dir.path(), None);
    assert_eq!(r.reference.as_ref().unwrap().file, "a.parquet");
    assert_eq!(r.variants[0].columns[0].data_type, "Utf8");
}

#[test]
fn nullability_is_recorded_per_file_and_is_not_a_variant() {
    let dir = tempfile::tempdir().unwrap();
    write(dir.path(), "a.parquet", &[("id", DataType::Int64)], 2);
    // The same column, declared required.
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef],
    )
    .unwrap();
    let mut w = ArrowWriter::try_new(
        File::create(dir.path().join("b.parquet")).unwrap(),
        schema,
        None,
    )
    .unwrap();
    w.write(&batch).unwrap();
    w.close().unwrap();

    let r = run(dir.path(), None);
    assert_eq!(r.variants.len(), 1, "nullability is not part of a variant");
    assert!(r.found.is_empty(), "{:?}", r.found);
    assert!(r.files[0].not_null.is_empty());
    assert_eq!(r.files[1].not_null, vec!["id".to_string()]);
    assert!(read(dir.path()).is_ok(), "nor does the read refuse it");
}

#[test]
fn a_nested_type_that_differs_only_where_its_name_does_not_show_is_shown_in_full() {
    let dir = tempfile::tempdir().unwrap();
    let s = |nullable| {
        DataType::Struct(Fields::from(vec![Field::new(
            "a",
            DataType::Int32,
            nullable,
        )]))
    };
    write(dir.path(), "a.parquet", &[("s", s(true))], 1);
    write(dir.path(), "b.parquet", &[("s", s(false))], 1);
    let r = run(dir.path(), None);
    let err = read(dir.path()).unwrap_err();
    assert!(err.contains("column `s`"), "{err}");
    assert_eq!(r.conflicts.len(), 1, "the read fails, so drift names it");
    let shown: Vec<&str> = r.conflicts[0]
        .types
        .iter()
        .map(|t| t.data_type.as_str())
        .collect();
    assert_ne!(
        shown[0], shown[1],
        "two types are never shown alike: {shown:?}"
    );
}

#[test]
fn what_drift_reads_and_refuses() {
    let dir = tempfile::tempdir().unwrap();
    let file = write(dir.path(), "t/a.parquet", &[("x", DataType::Int64)], 1);
    let ctx = RequestContext::detached();

    let one = Source::detect(&file).unwrap();
    let err = drift(&ctx, &one, None).unwrap_err().to_string();
    assert!(err.contains("is one file"), "{err}");

    std::fs::create_dir_all(dir.path().join("delta/_delta_log")).unwrap();
    let delta = Source::detect(dir.path().join("delta")).unwrap();
    let err = drift(&ctx, &delta, None).unwrap_err().to_string();
    assert!(
        err.contains("Delta table") && err.contains("lakeleto diff"),
        "{err}"
    );

    let csv = dir.path().join("t.csv");
    std::fs::write(&csv, "a\n1\n").unwrap();
    let err = drift(&ctx, &Source::detect(&csv).unwrap(), None)
        .unwrap_err()
        .to_string();
    assert!(err.contains("is csv"), "{err}");

    // A walk stops at a file boundary once its deadline has passed.
    let past = RequestContext::detached().with_deadline(std::time::Instant::now());
    let err = drift(&past, &Source::detect(dir.path().join("t")).unwrap(), None).unwrap_err();
    assert!(matches!(err, lakeleto::EngineError::Cancelled(_)), "{err}");
}

/// Under a root, each file is confined as it is opened, not only when the directory was listed:
/// a link to a file outside the root, put in the directory after a server confined its listing,
/// refuses the report with the uniform refusal. Here the listing check is skipped altogether, so
/// only the check at the open stands between the walk and the file.
#[cfg(unix)]
#[test]
fn under_a_root_each_file_is_confined_as_it_is_opened() {
    let root = tempfile::tempdir().unwrap();
    let root_path = std::fs::canonicalize(root.path()).unwrap();
    let data = root_path.join("t");
    write(&data, "a.parquet", &[("x", DataType::Int64)], 1);
    let outside = tempfile::tempdir().unwrap();
    let secret = write(
        outside.path(),
        "secret.parquet",
        &[("ssn", DataType::Utf8)],
        1,
    );
    std::os::unix::fs::symlink(&secret, data.join("b.parquet")).unwrap();

    let source = Source::detect(&data).unwrap();
    let ctx = RequestContext::detached();
    let within = RequestContext::detached().with_root(Some(&root_path));
    let err = drift(&within, &source, None).unwrap_err();
    assert!(
        matches!(err, lakeleto::EngineError::Forbidden(_)),
        "a file leading out of the root is refused: {err}"
    );
    // Without a root, as the command reads, the link is followed: the check is what refused.
    let r = drift(&ctx, &source, None).unwrap();
    assert!(
        r.variants
            .iter()
            .any(|v| v.columns.iter().any(|c| c.name == "ssn")),
        "{:?}",
        r.variants
    );
    // A directory whose files all stay inside the root is read under it.
    std::fs::remove_file(data.join("b.parquet")).unwrap();
    let r = drift(&within, &source, None).unwrap();
    assert_eq!(r.files.len(), 1);
}

/// A pipe named like one of the folder's files is listed as unreadable, with a root or without,
/// and the walk ends: opening it does not wait for a writer, which would hold the walk (and over
/// HTTP, its place) for as long as none came.
#[cfg(unix)]
#[test]
fn a_pipe_among_the_files_is_listed_unreadable() {
    use std::os::unix::ffi::OsStrExt;
    use std::os::unix::fs::OpenOptionsExt;
    let root = tempfile::tempdir().unwrap();
    let root_path = std::fs::canonicalize(root.path()).unwrap();
    let data = root_path.join("t");
    write(&data, "a.parquet", &[("x", DataType::Int64)], 1);
    let pipe = data.join("b.parquet");
    let c = std::ffi::CString::new(pipe.as_os_str().as_bytes()).unwrap();
    // SAFETY: `c` is a NUL-terminated path that outlives the call.
    assert_eq!(unsafe { libc::mkfifo(c.as_ptr(), 0o600) }, 0);

    let source = Source::detect(&data).unwrap();
    for ctx in [
        RequestContext::detached(),
        RequestContext::detached().with_root(Some(&root_path)),
    ] {
        let (tx, rx) = std::sync::mpsc::channel();
        let s = source.clone();
        std::thread::spawn(move || {
            let _ = tx.send(drift(&ctx, &s, None));
        });
        let got = rx.recv_timeout(std::time::Duration::from_secs(10));
        // A walk still waiting on the pipe, which this guards against, is let go here.
        let _ = std::fs::OpenOptions::new()
            .write(true)
            .custom_flags(libc::O_NONBLOCK)
            .open(&pipe);
        let r = got.expect("the walk ended").unwrap();
        assert_eq!(r.files.len(), 1, "{:?}", r.files);
        assert_eq!(r.unreadable.len(), 1, "{:?}", r.unreadable);
        assert_eq!(r.unreadable[0].path, "b.parquet");
        assert!(
            r.unreadable[0].error.contains("not a regular file"),
            "{}",
            r.unreadable[0].error
        );
    }
}

/// A server reads the drift of a bounded number of files: past it, the report is refused as too
/// large, before a footer is read.
#[test]
fn a_bounded_drift_refuses_a_folder_past_its_bound() {
    let dir = tempfile::tempdir().unwrap();
    write(dir.path(), "a.parquet", &[("x", DataType::Int64)], 1);
    write(dir.path(), "b.parquet", &[("x", DataType::Int64)], 1);
    let source = Source::detect(dir.path()).unwrap();
    let ctx = RequestContext::detached();
    let err = drift_at_most(&ctx, &source, None, 1).unwrap_err();
    assert!(matches!(err, lakeleto::EngineError::TooLarge(_)), "{err}");
    assert!(err.to_string().contains("holds 2 Parquet files"), "{err}");
    assert_eq!(
        drift_at_most(&ctx, &source, None, 2).unwrap().files.len(),
        2
    );
}

/// A small deterministic generator, so a failing case can be named by its seed.
struct Lcg(u64);

impl Lcg {
    fn next(&mut self) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        self.0 >> 33
    }
    fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }
}

/// The columns a generated file may hold, each with the types it may take.
fn pool() -> Vec<(&'static str, Vec<DataType>)> {
    vec![
        ("id", vec![DataType::Int64, DataType::Int32]),
        (
            "amount",
            vec![DataType::Float64, DataType::Int32, DataType::Float32],
        ),
        ("name", vec![DataType::Utf8]),
        ("note", vec![DataType::Utf8, DataType::LargeUtf8]),
        (
            "at",
            vec![
                DataType::Timestamp(TimeUnit::Millisecond, None),
                DataType::Timestamp(TimeUnit::Microsecond, None),
            ],
        ),
        (
            "s",
            vec![
                DataType::Struct(Fields::from(vec![Field::new("a", DataType::Int32, true)])),
                DataType::Struct(Fields::from(vec![Field::new("a", DataType::Int64, true)])),
            ],
        ),
    ]
}

/// Drift and the read agree, over generated datasets: the read fails exactly when drift finds a
/// column of two types, and its error names a column drift names, with the type the files first
/// gave it, the type that broke it, and the file that did; when the read succeeds, its columns are
/// every variant's and its rows every file's.
#[test]
fn drift_finds_a_type_change_exactly_when_the_read_fails() {
    let pool = pool();
    let mut conflicts_seen = 0;
    for seed in 0..120u64 {
        let mut rng = Lcg(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
        let dir = tempfile::tempdir().unwrap();
        let files = 2 + rng.below(5);
        // Most files share the first choice of each column, so conflicts are some, not all.
        for i in 0..files {
            let mut columns: Vec<(&str, DataType)> = Vec::new();
            for (n, ts) in &pool {
                if rng.below(4) == 0 {
                    continue;
                }
                let t = if rng.below(5) == 0 {
                    rng.below(ts.len())
                } else {
                    0
                };
                columns.push((n, ts[t].clone()));
            }
            if columns.is_empty() {
                columns.push(("id", DataType::Int64));
            }
            if rng.below(4) == 0 {
                columns.reverse();
            }
            let rel = format!("part={}/f{i}.parquet", rng.below(3));
            write(dir.path(), &rel, &columns, rng.below(4));
        }

        let r = run(dir.path(), None);
        match read(dir.path()) {
            Err(err) => {
                conflicts_seen += 1;
                assert!(
                    r.found.contains(&Change::TypeChange),
                    "seed {seed}: the read failed ({err}) and drift found no type change"
                );
                // "column `c` is `T0` in one file but `T1` in <path>"
                let column = between(&err, "column `", "`");
                let first = between(&err, "is `", "`");
                let then = between(&err, "but `", "`");
                let path = err.rsplit(" in ").next().unwrap();
                let c = r
                    .conflicts
                    .iter()
                    .find(|c| c.column == column)
                    .unwrap_or_else(|| panic!("seed {seed}: drift has no conflict on {column}"));
                assert_eq!(c.types[0].data_type, first, "seed {seed}: the first type");
                let broke = c
                    .types
                    .iter()
                    .find(|t| t.data_type == then)
                    .unwrap_or_else(|| panic!("seed {seed}: drift has no {then} for {column}"));
                assert!(
                    path.ends_with(&broke.first_file),
                    "seed {seed}: the read named {path}, drift {}",
                    broke.first_file
                );
            }
            Ok(schema) => {
                assert!(
                    !r.found.contains(&Change::TypeChange),
                    "seed {seed}: drift found a type change the read did not: {:?}",
                    r.conflicts
                );
                let mut union: Vec<&str> = Vec::new();
                for v in &r.variants {
                    for c in &v.columns {
                        if !union.contains(&c.name.as_str()) {
                            union.push(&c.name);
                        }
                    }
                }
                union.sort();
                let mut read_columns: Vec<&str> = schema
                    .columns
                    .iter()
                    .map(|c| c.name.as_str())
                    .filter(|n| *n != "part")
                    .collect();
                read_columns.sort();
                assert_eq!(read_columns, union, "seed {seed}: the columns");
                let rows: u64 = r.files.iter().map(|f| f.rows).sum();
                assert_eq!(schema.row_count, Some(rows), "seed {seed}: the rows");
            }
        }
    }
    assert!(
        (20..100).contains(&conflicts_seen),
        "the generator should make both kinds of dataset: {conflicts_seen} of 120 conflicted"
    );
}

fn between<'a>(text: &'a str, start: &str, end: &str) -> &'a str {
    let from = text
        .find(start)
        .unwrap_or_else(|| panic!("no {start:?} in {text}"))
        + start.len();
    let to = text[from..].find(end).unwrap() + from;
    &text[from..to]
}

// ---- the command ------------------------------------------------------------------------------

fn lakeleto(args: &[&str]) -> (i32, String, String) {
    let out = Command::new(env!("CARGO_BIN_EXE_lakeleto"))
        .env_remove("LAKELETO_REMOTE_URL")
        .args(args)
        .output()
        .expect("lakeleto runs");
    (
        out.status.code().expect("an exit code"),
        String::from_utf8_lossy(&out.stdout).into_owned(),
        String::from_utf8_lossy(&out.stderr).into_owned(),
    )
}

#[test]
fn columns_only_ever_added_exit_zero_and_a_type_change_exits_three() {
    let dir = tempfile::tempdir().unwrap();
    let grown = dir.path().join("grown");
    write(&grown, "day=1/p.parquet", &[("id", DataType::Int64)], 1);
    write(
        &grown,
        "day=2/p.parquet",
        &[("id", DataType::Int64), ("v", DataType::Utf8)],
        1,
    );
    write(
        &grown,
        "day=3/p.parquet",
        &[("id", DataType::Int64), ("v", DataType::Utf8)],
        1,
    );
    let g = grown.to_str().unwrap();
    // Against the oldest file, each new column is added: the gate passes, and says what it saw.
    let (code, out, err) = lakeleto(&[
        "drift",
        g,
        "--ref",
        "day=1/p.parquet",
        "--fail-on",
        "type-change,removed-column",
    ]);
    assert_eq!(code, 0, "{out}{err}");
    assert!(out.contains("added       v Utf8"), "{out}");
    assert!(out.contains("found      added-column"), "{out}");
    // The report's last line says what wrote it, after a blank line, so the report above it reads
    // as it did.
    let footer = format!(
        "-- generated by lakeleto v{} — https://github.com/lucheeseng827/lakeleto",
        env!("CARGO_PKG_VERSION")
    );
    let lines: Vec<&str> = out.lines().collect();
    assert_eq!(lines.last().copied(), Some(footer.as_str()), "{out}");
    assert_eq!(lines[lines.len() - 2], "", "{out}");
    assert!(lines[lines.len() - 3].starts_with("found "), "{out}");
    assert_eq!(out.matches("generated by").count(), 1, "{out}");
    // `--fail-on added-column` would fail it.
    let (code, ..) = lakeleto(&[
        "drift",
        g,
        "--ref",
        "day=1/p.parquet",
        "--fail-on",
        "added-column",
    ]);
    assert_eq!(code, 3);

    let broken = dir.path().join("broken");
    write(&broken, "a.parquet", &[("amount", DataType::Float64)], 1);
    write(&broken, "b.parquet", &[("amount", DataType::Int32)], 1);
    let b = broken.to_str().unwrap();
    let (code, out, err) = lakeleto(&["drift", b, "--fail-on", "type-change"]);
    assert_eq!(code, 3, "{out}{err}");
    // The product queue's names for two kinds are taken too.
    let (code, out, err) = lakeleto(&["drift", b, "--fail-on", "type-conflict"]);
    assert_eq!(code, 3, "{out}{err}");
    let (code, _, err) = lakeleto(&["drift", g, "--fail-on", "dropped-column"]);
    assert_eq!(
        code, 3,
        "the newer files' column is missing from the oldest: {err}"
    );
    // Without `--fail-on`, drift reports and passes.
    let (code, ..) = lakeleto(&["drift", b]);
    assert_eq!(code, 0);

    // `-o json` is the report whole, and only the report: no footer for a parser to trip on.
    let (code, out, _) = lakeleto(&["drift", b, "-o", "json"]);
    assert_eq!(code, 0);
    assert!(!out.contains("generated by"), "{out}");
    let r = DriftReport::from_json(&out).unwrap();
    assert_eq!(r.scanned_rows, 0);
    assert_eq!(r.conflicts[0].column, "amount");
}

#[test]
fn the_command_refuses_what_it_cannot_read() {
    let dir = tempfile::tempdir().unwrap();
    write(dir.path(), "a.parquet", &[("x", DataType::Int64)], 1);
    let d = dir.path().to_str().unwrap();

    let (code, _, err) = lakeleto(&["drift", d, "-o", "csv"]);
    assert_eq!(code, 1);
    assert!(err.contains("`-o table` or `json`"), "{err}");

    let (code, _, err) = lakeleto(&["drift", "s3://bucket/events/"]);
    assert_eq!(code, 1);
    assert!(err.contains("not yet of an object store's"), "{err}");

    let (code, _, err) = lakeleto(&["drift", d, "--remote-url", "http://127.0.0.1:9"]);
    assert_eq!(code, 1);
    assert!(err.contains("GET /v1/drift"), "{err}");

    let (code, _, err) = lakeleto(&["drift", d, "--ref", "other.parquet"]);
    assert_eq!(code, 1);
    assert!(err.contains("not one of the dataset's files"), "{err}");

    let (code, _, err) = lakeleto(&["drift", d, "--fail-on", "nullability"]);
    assert_eq!(code, 2, "not a kind drift finds: {err}");
}

/// The done-when's scale: 4,000 files, one of them with `amount` as INT32 and the rest DOUBLE.
/// Not timed here (a test machine's clock says nothing): run it on a release build to measure.
///
/// `cargo test --release --test drift -- --ignored --nocapture four_thousand_files`
#[test]
#[ignore]
fn four_thousand_files() {
    let dir = tempfile::tempdir().unwrap();
    let columns = |amount: DataType| {
        vec![
            ("id", DataType::Int64),
            ("amount", amount),
            ("name", DataType::Utf8),
            ("at", DataType::Timestamp(TimeUnit::Microsecond, None)),
        ]
    };
    for i in 0..4000 {
        let t = if i == 2717 {
            DataType::Int32
        } else {
            DataType::Float64
        };
        write(
            dir.path(),
            &format!("day={:03}/hour={:02}/part-{i:05}.parquet", i / 24, i % 24),
            &columns(t),
            10,
        );
    }
    let source = Source::detect(dir.path()).unwrap();
    let started = std::time::Instant::now();
    let r = drift(&RequestContext::detached(), &source, None).unwrap();
    let took = started.elapsed();
    assert_eq!(r.files.len(), 4000);
    assert_eq!(r.scanned_rows, 0);
    let c = &r.conflicts[0];
    assert_eq!(c.column, "amount");
    assert_eq!(c.types[1].first_file, "day=113/hour=05/part-02717.parquet");
    println!("drift over 4,000 files: {took:?}");
}
