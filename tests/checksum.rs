//! `lakeleto checksum`, driven through the binary: the numbers another store gives for the same
//! rows, and what it will not digest.
#![cfg(feature = "sql")]

use std::path::Path;
use std::process::Command;
use std::sync::Arc;

use arrow_array::types::{ArrowPrimitiveType, Decimal256Type};
use arrow_array::{
    ArrayRef, Date32Array, Decimal128Array, Decimal256Array, Float64Array, Int32Array, Int64Array,
    LargeStringArray, ListArray, RecordBatch, StringArray, TimestampMicrosecondArray,
};
use parquet::arrow::ArrowWriter;

/// Three rows, with a NULL in each column but the key.
const ROWS: &str = "id,name,score,day\n\
                    1,ada,9.5,2026-06-20\n\
                    2,grace,,\n\
                    3,,-0.25,1969-12-31\n";

/// What Postgres 16 gives for [`ROWS`] in a table of `bigint, text, double precision, date`,
/// computed in its own SQL by the same spec.
const POSTGRES: (u64, &str) = (3, "2698581415962850066");

/// Run `lakeleto checksum`, and return its exit code, stdout and stderr.
fn run(args: &[&str]) -> (i32, String, String) {
    // A server named in the shell would take the read; these read their own fixtures.
    let out = Command::new(env!("CARGO_BIN_EXE_lakeleto"))
        .env_remove("LAKELETO_REMOTE_URL")
        .arg("checksum")
        .args(args)
        .output()
        .expect("lakeleto runs");
    (
        out.status.code().expect("an exit code"),
        String::from_utf8_lossy(&out.stdout).into_owned(),
        String::from_utf8_lossy(&out.stderr).into_owned(),
    )
}

fn arg(path: &Path) -> &str {
    path.to_str().unwrap()
}

/// The row count and the sum of `path`'s rows.
fn checksum(path: &Path, more: &[&str]) -> (u64, String) {
    let (code, stdout, stderr) = run(&[&[arg(path), "-o", "json"], more].concat());
    assert_eq!(code, 0, "{stderr}");
    let report: serde_json::Value = serde_json::from_str(&stdout).unwrap();
    (
        report["row_count"].as_u64().unwrap(),
        report["sum"].as_str().unwrap().to_string(),
    )
}

fn parquet(path: &Path, columns: Vec<(&str, ArrayRef)>) {
    let batch = RecordBatch::try_from_iter(columns).unwrap();
    let file = std::fs::File::create(path).unwrap();
    let mut writer = ArrowWriter::try_new(file, batch.schema(), None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
}

#[test]
fn a_file_gives_the_numbers_a_database_does() {
    let dir = tempfile::tempdir().unwrap();
    let csv = dir.path().join("t.csv");
    std::fs::write(&csv, ROWS).unwrap();
    let want = (POSTGRES.0, POSTGRES.1.to_string());
    assert_eq!(checksum(&csv, &[]), want);

    // Other rows first, and other columns first.
    let other = "day,score,name,id\n1969-12-31,-0.25,,3\n,,grace,2\n2026-06-20,9.5,ada,1\n";
    std::fs::write(&csv, other).unwrap();
    assert_eq!(checksum(&csv, &[]), want);

    // As Parquet, in parts.
    let parts = dir.path().join("parts");
    std::fs::create_dir(&parts).unwrap();
    let part = |file: &str, id: Vec<i64>, name: Vec<Option<&str>>, score, day| {
        let columns: Vec<(&str, ArrayRef)> = vec![
            ("id", Arc::new(Int64Array::from(id))),
            ("name", Arc::new(StringArray::from(name))),
            ("score", Arc::new(Float64Array::from(score))),
            ("day", Arc::new(Date32Array::from(day))),
        ];
        parquet(&parts.join(file), columns);
    };
    part(
        "a.parquet",
        vec![3],
        vec![None],
        vec![Some(-0.25)],
        vec![Some(-1)],
    );
    part(
        "b.parquet",
        vec![1, 2],
        vec![Some("ada"), Some("grace")],
        vec![Some(9.5), None],
        vec![Some(20_624), None],
    );
    assert_eq!(checksum(&parts, &[]), want);

    // One value changed; one row twice.
    std::fs::write(&csv, ROWS.replace("9.5", "9.25")).unwrap();
    let changed = checksum(&csv, &[]);
    assert!(changed.0 == 3 && changed.1 != want.1, "{changed:?}");
    std::fs::write(&csv, format!("{ROWS}2,grace,,\n")).unwrap();
    let twice = checksum(&csv, &[]);
    assert!(twice.0 == 4 && twice.1 != want.1, "{twice:?}");
}

/// A file that is large enough to be shared among cores, where a line break inside quotes could be
/// taken for the end of a row, as an address has one. A folder is by what its files come to.
#[test]
fn a_line_break_inside_quotes_ends_no_row_of_a_large_file() {
    let dir = tempfile::tempdir().unwrap();
    let rows = 200_000;
    let address = |row: usize| format!("{row} Long Street, second floor\n{row} Berlin, Germany");
    parquet(
        &dir.path().join("t.parquet"),
        vec![
            (
                "name",
                Arc::new(StringArray::from_iter_values(
                    (0..rows).map(|row| format!("P{row}")),
                )) as ArrayRef,
            ),
            (
                "address",
                Arc::new(StringArray::from_iter_values((0..rows).map(address))) as ArrayRef,
            ),
        ],
    );
    let told = checksum(&dir.path().join("t.parquet"), &[]);
    assert_eq!(told.0, rows as u64);
    let write = |path: &Path, of: std::ops::Range<usize>| {
        let mut text = String::from("name,address\n");
        for row in of {
            text += &format!("P{row},\"{}\"\n", address(row));
        }
        std::fs::write(path, &text).unwrap();
        text.len()
    };
    let one = dir.path().join("one.csv");
    assert!(write(&one, 0..rows) > 11_000_000);
    assert_eq!(checksum(&one, &[]), told);
    let many = dir.path().join("many");
    std::fs::create_dir(&many).unwrap();
    for part in 0..5 {
        let each = rows / 5;
        write(
            &many.join(format!("{part}.csv")),
            part * each..(part + 1) * each,
        );
    }
    assert_eq!(checksum(&many, &["--format", "csv"]), told);
}

/// The flags that say how a source is read say it here too: which of a document's lists holds
/// the rows, and a struct's fields as columns.
#[test]
fn the_flags_that_shape_a_source_are_followed() {
    let dir = tempfile::tempdir().unwrap();
    let (doc, bare) = (dir.path().join("doc.json"), dir.path().join("rows.json"));
    let rows = r#"[{"id": 1, "who": {"name": "ada"}}, {"id": 2, "who": {"name": "grace"}}]"#;
    std::fs::write(&bare, rows).unwrap();
    std::fs::write(&doc, format!(r#"{{"old": [{{"id": 9}}], "now": {rows}}}"#)).unwrap();

    let (code, _, stderr) = run(&[arg(&bare)]);
    assert!(code != 0 && stderr.contains("`who`"), "{code} {stderr}");
    let want = checksum(&bare, &["--flatten"]);
    assert_eq!(want.0, 2);
    assert_eq!(checksum(&doc, &["--json-path", "/now", "--flatten"]), want);
    assert_eq!(checksum(&doc, &["--json-path", "/old"]).0, 1);
}

/// The same values in other widths, as another writer would have them.
#[test]
fn a_column_s_width_is_no_difference() {
    let dir = tempfile::tempdir().unwrap();
    let (narrow, wide) = (dir.path().join("n.parquet"), dir.path().join("w.parquet"));
    let at = Some(1_781_956_800_123_456);
    let amounts = |precision| {
        let cents = Decimal128Array::from(vec![Some(150), None]);
        Arc::new(cents.with_precision_and_scale(precision, 2).unwrap()) as ArrayRef
    };
    parquet(
        &narrow,
        vec![
            ("ID", Arc::new(Int32Array::from(vec![1, 2]))),
            ("note", Arc::new(StringArray::from(vec!["ünï", ""]))),
            ("day", Arc::new(Date32Array::from(vec![Some(20_624), None]))),
            ("amount", amounts(9)),
            (
                "at",
                Arc::new(TimestampMicrosecondArray::from(vec![at, None])),
            ),
        ],
    );
    let zoned = TimestampMicrosecondArray::from(vec![at, None]).with_timezone("UTC");
    parquet(
        &wide,
        vec![
            ("at", Arc::new(zoned)),
            ("id", Arc::new(Int64Array::from(vec![1, 2]))),
            ("amount", amounts(30)),
            ("note", Arc::new(LargeStringArray::from(vec!["ünï", ""]))),
            ("day", Arc::new(Date32Array::from(vec![Some(20_624), None]))),
        ],
    );
    assert_eq!(checksum(&narrow, &[]), checksum(&wide, &[]));
}

/// BigQuery exports a `BIGNUMERIC` as a decimal of 76 digits, 38 of them places. Its digits past
/// the 18th place are rounded, and what is left has to fit 38 digits as any number has.
#[test]
fn a_decimal_wider_than_38_digits_is_read() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("t.parquet");
    let wide = |digits: String, scale| {
        let value: <Decimal256Type as ArrowPrimitiveType>::Native = digits.parse().unwrap();
        let column = Decimal256Array::from(vec![Some(value), None]);
        parquet(
            &path,
            vec![(
                "amount",
                Arc::new(column.with_precision_and_scale(76, scale).unwrap()),
            )],
        );
    };
    let narrow = |digits: i128, scale| {
        let column = Decimal128Array::from(vec![Some(digits), None]);
        parquet(
            &path,
            vec![(
                "amount",
                Arc::new(column.with_precision_and_scale(38, scale).unwrap()),
            )],
        );
        checksum(&path, &[])
    };
    // 1.5 and a 5 in the 19th place.
    let (cents, long) = (narrow(150, 2), narrow(1_500_000_000_000_000_001, 18));
    wide("150".into(), 2);
    assert_eq!(checksum(&path, &[]), cents);
    wide(format!("15{}5{}", "0".repeat(17), "0".repeat(19)), 38);
    assert_eq!(checksum(&path, &[]), long);
    wide(format!("1{}", "0".repeat(38)), 0);
    let (code, _, stderr) = run(&[arg(&path)]);
    assert!(code != 0 && stderr.contains("`amount`"), "{code} {stderr}");
    assert!(stderr.contains("38 digits"), "{stderr}");
}

#[test]
fn a_column_with_no_written_form_is_refused_by_name() {
    let dir = tempfile::tempdir().unwrap();
    let (with, without) = (dir.path().join("l.parquet"), dir.path().join("i.parquet"));
    let ids: ArrayRef = Arc::new(Int64Array::from(vec![1, 2]));
    let lists = ListArray::from_iter_primitive::<arrow_array::types::Int32Type, _, _>([
        Some(vec![Some(1)]),
        None,
    ]);
    parquet(&with, vec![("id", ids.clone()), ("tags", Arc::new(lists))]);
    parquet(&without, vec![("id", ids)]);
    let (code, stdout, stderr) = run(&[arg(&with)]);
    assert_eq!((code, stdout.as_str()), (1, ""), "{stderr}");
    assert!(
        stderr.contains("`tags` (List") && stderr.contains("--columns"),
        "{stderr}"
    );
    assert_eq!(
        checksum(&with, &["--columns", "id"]),
        checksum(&without, &[])
    );
}

#[test]
fn it_says_what_it_cannot_do_and_prints_two_forms() {
    let dir = tempfile::tempdir().unwrap();
    let csv = dir.path().join("t.csv");
    std::fs::write(&csv, ROWS).unwrap();
    let (code, text, _) = run(&[arg(&csv)]);
    assert_eq!(code, 0);
    assert!(
        text.contains(POSTGRES.1) && text.contains("score  rounded to 6 place(s)"),
        "{text}"
    );
    let refused = |args: &[&str], says: &str| {
        let (code, stdout, stderr) = run(args);
        assert!(
            code != 0 && stdout.is_empty() && stderr.contains(says),
            "{args:?}: {stderr}"
        );
    };
    refused(&[arg(&csv), "-o", "csv"], "`checksum` prints a report");
    refused(&[arg(&csv), "--engine", "local"], "SQL");
    refused(
        &["--remote-url", "http://127.0.0.1:9", arg(&csv)],
        "where the table is",
    );
    refused(
        &["sqlite:///x.db?table=t"],
        "the database computes it over its own rows",
    );
}

/// The tables of a format that lists its files, and what `--state` keeps of them.
#[cfg(all(feature = "iceberg", feature = "delta"))]
mod state {
    use super::*;

    fn data(name: &str) -> std::path::PathBuf {
        Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/data")
            .join(name)
    }

    fn copied(from: &Path, to: &Path) {
        std::fs::create_dir_all(to).unwrap();
        for entry in std::fs::read_dir(from).unwrap() {
            let entry = entry.unwrap();
            let to = to.join(entry.file_name());
            if entry.file_type().unwrap().is_dir() {
                copied(&entry.path(), &to);
            } else {
                std::fs::copy(entry.path(), to).unwrap();
            }
        }
    }

    /// Every file under `dir` that ends in `end`.
    fn under(dir: &Path, end: &str) -> Vec<std::path::PathBuf> {
        let mut found = Vec::new();
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                found.extend(under(&path, end));
            } else if path.to_str().unwrap().ends_with(end) {
                found.push(path);
            }
        }
        found
    }

    fn refused(args: &[&str], says: &str) {
        let (code, stdout, stderr) = run(args);
        assert!(
            code == 1 && stdout.is_empty() && stderr.contains(says),
            "{args:?}: {code} {stdout} {stderr}"
        );
    }

    #[test]
    fn a_file_whose_sum_is_in_the_state_is_not_opened() {
        let dir = tempfile::tempdir().unwrap();
        let state = dir.path().join("kept/state.json");
        for name in ["iceberg_equality/keys", "delta_checkpointed"] {
            let table = dir.path().join(name);
            copied(&data(name), &table);
            let want = checksum(&table, &[]);
            let args = ["--state", arg(&state)];
            assert_eq!(checksum(&table, &args), want);
            let (_, text, _) = run(&[arg(&table), args[0], args[1]]);
            assert!(text.contains("\n  files 3 (0 read, 3 known)\n"), "{text}");
            // The state is of digests: nothing in it is the table's but its id.
            let kept = std::fs::read_to_string(&state).unwrap();
            assert!(
                !kept.contains("parquet") && !kept.contains("region"),
                "{kept}"
            );

            if name == "delta_checkpointed" {
                for file in under(&table, ".snappy.parquet") {
                    std::fs::write(file, "").unwrap();
                }
                assert_eq!(checksum(&table, &args), want);
                assert_eq!(run(&[arg(&table)]).0, 1);
            }
            std::fs::remove_file(&state).unwrap();
        }
    }

    #[test]
    fn a_state_that_is_not_this_tables_is_refused_and_left() {
        let dir = tempfile::tempdir().unwrap();
        let state = dir.path().join("state.json");
        let (keys, zones) = (
            data("iceberg_equality/keys"),
            data("iceberg_equality/zones"),
        );
        checksum(&keys, &["--state", arg(&state)]);
        let kept = std::fs::read_to_string(&state).unwrap();
        let table = kept.split('"').nth(5).unwrap();
        refused(&[arg(&zones), "--state", arg(&state)], table);
        assert_eq!(std::fs::read_to_string(&state).unwrap(), kept);

        for (text, says) in [
            (
                kept.replace("\"version\": 1", "\"version\": 2"),
                "of version 2",
            ),
            (kept.replace("\"sum\": \"", "\"sum\": \"-"), "is no sum"),
            (kept.replace("\"rows\"", "\"row\""), "missing field `rows`"),
            ("{}".to_string(), "it has no `version`"),
            (String::new(), "is not a state"),
        ] {
            std::fs::write(&state, &text).unwrap();
            refused(&[arg(&keys), "--state", arg(&state)], says);
            assert_eq!(std::fs::read_to_string(&state).unwrap(), text);
        }
        refused(&[arg(&keys), "--state", arg(dir.path())], "is not a state");
    }

    #[test]
    fn a_state_is_of_a_table_whose_metadata_lists_its_files() {
        let dir = tempfile::tempdir().unwrap();
        let (csv, state) = (dir.path().join("t.csv"), dir.path().join("state.json"));
        std::fs::write(&csv, ROWS).unwrap();
        let state = arg(&state);
        let hint = "an Iceberg, Delta or DuckLake table";
        refused(&[arg(&csv), "--state", state], hint);
        if cfg!(feature = "sqlite") {
            refused(&["sqlite:///x.db?table=t", "--state", state], hint);
        }
        let keys = data("iceberg_equality/keys");
        refused(&[arg(&keys), "--flatten", "--state", state], hint);
        refused(
            &[arg(&keys), "--columns", "id,sku", "--state", state],
            "no column \"id\": its columns are",
        );
        assert!(!Path::new(state).exists());
    }

    /// The numbers are right without the next run's state, so they are printed; the exit says that
    /// it was not kept, and which file it was.
    #[test]
    #[cfg(target_os = "linux")]
    fn a_state_that_cannot_be_written_is_said() {
        // Where nobody can make a file, root included, and where reading one finds none.
        let state = format!("/proc/lakeleto-state-{}.json", std::process::id());
        let keys = data("iceberg_equality/keys");
        let (code, stdout, stderr) = run(&[arg(&keys), "--state", &state]);
        assert_eq!(code, 1, "{stderr}");
        assert!(stdout.contains("  files 3 (3 read"), "{stdout}");
        assert!(stderr.contains(&format!("the state {state}: ")), "{stderr}");
    }

    /// A pipe has no end to read to while its writer has it open.
    #[test]
    #[cfg(unix)]
    fn a_state_that_is_a_pipe_is_not_waited_on() {
        let dir = tempfile::tempdir().unwrap();
        let pipe = dir.path().join("state.json");
        let made = std::process::Command::new("mkfifo").arg(&pipe).status();
        assert!(made.unwrap().success());
        let keys = data("iceberg_equality/keys");
        let (code, stdout, stderr) = run(&[arg(&keys), "--state", arg(&pipe)]);
        assert_eq!((code, stdout.as_str()), (1, ""), "{stderr}");
        assert!(stderr.contains("it is not a file"), "{stderr}");
    }

    /// A file of one row has that row's digest for its sum, so who may read a state is for whoever
    /// keeps it to say.
    #[test]
    #[cfg(unix)]
    fn a_state_keeps_its_permissions() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let state = dir.path().join("state.json");
        let keys = data("iceberg_equality/keys");
        checksum(&keys, &["--state", arg(&state)]);
        std::fs::set_permissions(&state, std::fs::Permissions::from_mode(0o600)).unwrap();
        checksum(&keys, &["--state", arg(&state)]);
        let mode = std::fs::metadata(&state).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o600);
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 1);
    }

    /// A state with row counts that no files have ends in no number at all.
    #[test]
    fn sums_that_do_not_add_up_are_refused() {
        let dir = tempfile::tempdir().unwrap();
        let state = dir.path().join("state.json");
        let keys = data("iceberg_equality/keys");
        checksum(&keys, &["--state", arg(&state)]);
        let kept = std::fs::read_to_string(&state).unwrap();
        let lines = kept
            .lines()
            .map(|line| match line.split_once("\"rows\": ") {
                Some((before, _)) => format!("{before}\"rows\": {},", u64::MAX),
                None => line.to_string(),
            });
        std::fs::write(&state, lines.collect::<Vec<_>>().join("\n")).unwrap();
        refused(&[arg(&keys), "--state", arg(&state)], "they are too large");
    }
}
