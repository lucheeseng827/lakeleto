//! `check` reports as the rows of a table (`create-table --check-report`): one row per gate of
//! each report, saying what was checked, when, and how the gate ended. Written as versions of a
//! mart, it is data-quality history a dashboard reads like any other table.
//!
//! The reports are the record and the table is made from them: each version is built from every
//! report given, so history is kept by keeping the reports (they are small, and hold no value the
//! table checked holds), and a version that lost some would fail its mart's row-count gate.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use arrow_array::{
    ArrayRef, BooleanArray, Int64Array, RecordBatch, StringArray, TimestampMillisecondArray,
};
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};

use crate::check::{CheckReport, REPORT_VERSION};
use crate::diff::visible;
use crate::engine::{RowBatch, RowStream};
use crate::error::{EngineError, Result};
use crate::table_out::{Origin, OriginTable};

/// The name each report is recorded under in the new table's provenance.
pub const ORIGIN_NAME: &str = "check_report";

/// The most a report file may hold. A report is kilobytes, a contract's included; a file this big
/// is something else a glob matched, refused before it is read.
pub const MAX_REPORT_BYTES: u64 = 64 * 1024 * 1024;

/// The table's columns, in order, the same whatever the reports hold: a mart refuses a version
/// whose columns were removed or changed, nullability included, so none of these is ever inferred
/// from the reports given. A column added later still promotes.
pub fn schema() -> SchemaRef {
    let at = || DataType::Timestamp(TimeUnit::Millisecond, Some("UTC".into()));
    Arc::new(Schema::new(vec![
        // When the check measured the table.
        Field::new("checked_at", at(), false),
        // The table checked, as the report names it (a database password is never in it).
        Field::new("table_name", DataType::Utf8, false),
        Field::new("table_format", DataType::Utf8, false),
        // The engine that counted the rows.
        Field::new("engine", DataType::Utf8, false),
        // How the whole check ended: the worst of its gates.
        Field::new("check_status", DataType::Utf8, false),
        Field::new("gate", DataType::Utf8, false),
        Field::new("gate_status", DataType::Utf8, false),
        // Whether the gate judged only part of what it was asked (`--allow-unenforced`).
        Field::new("partial", DataType::Boolean, false),
        Field::new("reason", DataType::Utf8, false),
        // A line for each thing the gate found, or null when it found none.
        Field::new("details", DataType::Utf8, true),
        Field::new("row_count", DataType::Int64, false),
        // What the baseline held, and when it was taken, for a check that had one.
        Field::new("baseline_row_count", DataType::Int64, true),
        Field::new("baseline_at", at(), true),
        // When the table last changed, when its reader could tell.
        Field::new("updated_at", at(), true),
    ]))
}

/// Check reports read, in the order their checks ran, ready to be written as a table.
#[derive(Debug)]
pub struct Reports {
    files: Vec<PathBuf>,
    batch: RecordBatch,
}

impl Reports {
    /// The rows, as many times as a version needs them (one per name it tries).
    pub fn stream(&self) -> RowStream {
        RowStream::from_batch(RowBatch {
            schema: self.batch.schema(),
            batches: vec![self.batch.clone()],
        })
    }

    /// What the new table's provenance says it came from: each report, by its path.
    ///
    /// Recorded as a query's tables, each named [`ORIGIN_NAME`], rather than as an origin of its
    /// own: a Lakeleto built before this one refuses a footer whose origin it does not know
    /// (`read_provenance`), and would then fail to read the table at all. These "tables" are
    /// reports, not inputs a refresh can run again, and the paths are as they were given. An
    /// origin of their own waits for a provenance version that older readers are told about.
    pub fn origin(&self) -> Origin {
        Origin::Query {
            sql: None,
            tables: self
                .files
                .iter()
                .map(|f| OriginTable {
                    name: ORIGIN_NAME.to_string(),
                    path: f.display().to_string(),
                })
                .collect(),
        }
    }

    pub fn rows(&self) -> usize {
        self.batch.num_rows()
    }
}

/// Read every report, refusing any that is not one `check -o json` wrote, and the same check
/// given twice, before anything is written.
///
/// # Errors
///
/// A file that does not read, is not a check report (a baseline, a JUnit report, anything else),
/// is of a report version this Lakeleto does not read, or has no gates; or two files that are the
/// same check.
pub fn read(files: &[PathBuf]) -> Result<Reports> {
    let mut reports = Vec::with_capacity(files.len());
    for file in files {
        reports.push((file.clone(), read_report(file)?));
    }
    // The same table measured at the same millisecond is the same check, given twice: its rows
    // would count every gate of it twice.
    // The table is named as its row names it, redacted: a report is a file anyone can edit, and
    // this refusal is printed where the rows would never be. So two reports of one table that
    // differ only in the password their source names, at the same millisecond, are one check.
    let mut seen = std::collections::HashMap::new();
    for (file, report) in &reports {
        let table = crate::source::redact_uri_password(&report.measured.source).into_owned();
        let key = (table.clone(), report.measured.taken_ms);
        if let Some(first) = seen.insert(key, file) {
            return Err(EngineError::Other(format!(
                "{} and {} are the same check, of {} at {} ms: give each report once",
                visible(&first.display().to_string()),
                visible(&file.display().to_string()),
                visible(&table),
                report.measured.taken_ms
            )));
        }
    }
    // In the order the checks ran, whatever order the files were named in; a stable sort keeps
    // the order given for checks that ran at the same millisecond.
    reports.sort_by_key(|(_, r)| r.measured.taken_ms);
    let batch = batch(reports.iter().map(|(_, r)| r))?;
    Ok(Reports {
        files: reports.into_iter().map(|(f, _)| f).collect(),
        batch,
    })
}

/// One report, as `check -o json` wrote it.
///
/// # Errors
///
/// As [`read`], for this one file.
pub fn read_report(path: &Path) -> Result<CheckReport> {
    use std::io::Read as _;
    let shown = || visible(&path.display().to_string()).into_owned();
    let unread = |e: std::io::Error| EngineError::Other(format!("--check-report {}: {e}", shown()));
    let bad = |why: &str| {
        EngineError::Other(format!(
            "{} is not a check report: {why}. A check report is what `lakeleto check -o json` \
             prints",
            shown()
        ))
    };
    let too_big = || {
        bad(&format!(
            "it holds more than {} MiB",
            MAX_REPORT_BYTES >> 20
        ))
    };
    // A regular file's size is known before a byte of it is read; anything else (a pipe, a
    // device) is read no further than the cap.
    let file = std::fs::File::open(path).map_err(unread)?;
    if file.metadata().map_err(unread)?.len() > MAX_REPORT_BYTES {
        return Err(too_big());
    }
    // Bytes first, then text: a stream cut at the cap can end mid-character, and is too big, not
    // something other than text.
    let mut bytes = Vec::new();
    file.take(MAX_REPORT_BYTES + 1)
        .read_to_end(&mut bytes)
        .map_err(unread)?;
    if bytes.len() as u64 > MAX_REPORT_BYTES {
        return Err(too_big());
    }
    let text = String::from_utf8(bytes).map_err(|_| bad("it is not text"))?;
    if text.trim().is_empty() {
        return Err(bad("it is empty"));
    }
    let value: serde_json::Value = serde_json::from_str(&text).map_err(|e| bad(&e.to_string()))?;
    let Some(object) = value.as_object() else {
        return Err(bad("it is not a JSON object"));
    };
    // The likeliest file to give by mistake: also JSON, also `check`'s, also versioned.
    if object.contains_key("taken_ms") && !object.contains_key("measured") {
        return Err(bad("it is a baseline, which `check --update` writes"));
    }
    match object.get("version").and_then(serde_json::Value::as_u64) {
        Some(v) if v == u64::from(REPORT_VERSION) => {}
        Some(v) => {
            return Err(bad(&format!(
                "it is of report version {v}, and this lakeleto reads version {REPORT_VERSION}"
            )))
        }
        None => return Err(bad("it has no `version`")),
    }
    let report: CheckReport = serde_json::from_value(value).map_err(|e| bad(&e.to_string()))?;
    if report.gates.is_empty() {
        return Err(bad("it has no gates"));
    }
    Ok(report)
}

/// The rows of `reports`: one per gate of each, in order.
fn batch<'a>(reports: impl Iterator<Item = &'a CheckReport>) -> Result<RecordBatch> {
    let rows: Vec<(&CheckReport, &crate::check::Gate)> = reports
        .flat_map(|r| r.gates.iter().map(move |g| (r, g)))
        .collect();
    let count = |n: u64| {
        i64::try_from(n)
            .map_err(|_| EngineError::Other(format!("a row count of {n} does not fit a table")))
    };
    let text = |f: fn(&CheckReport, &crate::check::Gate) -> String| -> ArrayRef {
        Arc::new(StringArray::from_iter_values(
            rows.iter().map(|(r, g)| f(r, g)),
        ))
    };
    let at = |values: Vec<Option<i64>>| -> ArrayRef {
        Arc::new(TimestampMillisecondArray::from(values).with_timezone("UTC"))
    };
    let row_count = rows
        .iter()
        .map(|(r, _)| count(r.measured.rows))
        .collect::<Result<Vec<_>>>()?;
    let baseline_row_count = rows
        .iter()
        .map(|(r, _)| r.baseline.as_ref().map(|b| count(b.rows)).transpose())
        .collect::<Result<Vec<_>>>()?;
    let columns: Vec<ArrayRef> = vec![
        at(rows
            .iter()
            .map(|(r, _)| Some(r.measured.taken_ms))
            .collect()),
        // Redacted again, though `check` wrote it redacted: a report is a file anyone can edit.
        text(|r, _| crate::source::redact_uri_password(&r.measured.source).into_owned()),
        text(|r, _| r.measured.format.clone()),
        text(|r, _| r.engine.clone()),
        text(|r, _| r.status.name().to_string()),
        text(|_, g| g.name.name().to_string()),
        text(|_, g| g.status.name().to_string()),
        Arc::new(BooleanArray::from(
            rows.iter().map(|(_, g)| g.partial).collect::<Vec<_>>(),
        )),
        text(|_, g| g.reason.clone()),
        Arc::new(StringArray::from(
            rows.iter()
                .map(|(_, g)| (!g.details.is_empty()).then(|| g.details.join("\n")))
                .collect::<Vec<_>>(),
        )),
        Arc::new(Int64Array::from(row_count)),
        Arc::new(Int64Array::from(baseline_row_count)),
        at(rows
            .iter()
            .map(|(r, _)| r.baseline.as_ref().map(|b| b.taken_ms))
            .collect()),
        at(rows.iter().map(|(r, _)| r.measured.updated_ms).collect()),
    ];
    RecordBatch::try_new(schema(), columns).map_err(|e| EngineError::Other(e.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::cast::AsArray;
    use arrow_array::Array;

    /// A report as `check` builds one, with the gates given.
    fn report(source: &str, taken_ms: i64, gates: Vec<crate::check::Gate>) -> CheckReport {
        use crate::check::{Fingerprint, FINGERPRINT_VERSION};
        let status = crate::check::overall(&gates);
        CheckReport {
            version: REPORT_VERSION,
            engine: "sql".to_string(),
            measured: Fingerprint {
                version: FINGERPRINT_VERSION,
                source: source.to_string(),
                format: "parquet".to_string(),
                taken_ms,
                method: crate::diff::StatsMethod::Exact,
                rows: 7,
                columns: Vec::new(),
                nulls: Vec::new(),
                files: Some(1),
                bytes: Some(100),
                updated_ms: Some(taken_ms - 1000),
                table_types: true,
                int96_micros: true,
            },
            baseline_path: None,
            baseline: None,
            schema: None,
            gates,
            status,
            baseline_written: false,
            contract: None,
            notes: Vec::new(),
        }
    }

    fn gate(
        name: crate::check::GateName,
        status: crate::check::Status,
        details: &[&str],
    ) -> crate::check::Gate {
        crate::check::Gate {
            name,
            status,
            reason: format!("{} because", status.name()),
            details: details.iter().map(|d| d.to_string()).collect(),
            partial: false,
        }
    }

    fn write(dir: &Path, name: &str, text: &str) -> PathBuf {
        let path = dir.join(name);
        std::fs::write(&path, text).unwrap();
        path
    }

    /// Each gate of each report is a row, the reports in the order their checks ran, whatever
    /// order they were named in, and the schema is the declared one.
    #[test]
    fn a_report_is_a_row_per_gate_in_the_order_the_checks_ran() {
        use crate::check::{GateName, Status};
        let dir = tempfile::tempdir().unwrap();
        let later = report(
            "orders.parquet",
            2_000,
            vec![
                gate(
                    GateName::Schema,
                    Status::Fail,
                    &["removed  id  Int64", "added  x  Utf8"],
                ),
                gate(GateName::RowCount, Status::Pass, &[]),
            ],
        );
        let earlier = report(
            "postgres://me:hunter2@db/x?table=orders",
            1_000,
            vec![gate(GateName::Freshness, Status::Pass, &[])],
        );
        let a = write(
            dir.path(),
            "b.json",
            &serde_json::to_string(&later).unwrap(),
        );
        let b = write(
            dir.path(),
            "a.json",
            &serde_json::to_string(&earlier).unwrap(),
        );
        let reports = read(&[a.clone(), b.clone()]).unwrap();
        assert_eq!(reports.rows(), 3);
        assert_eq!(reports.batch.schema(), schema());
        let col = |name: &str| reports.batch.column_by_name(name).unwrap().clone();
        let tables: Vec<_> = col("table_name")
            .as_string::<i32>()
            .iter()
            .flatten()
            .map(str::to_string)
            .collect();
        assert!(!tables[0].contains("hunter2"), "{tables:?}");
        assert_eq!(&tables[1..], ["orders.parquet", "orders.parquet"]);
        let gates: Vec<_> = col("gate")
            .as_string::<i32>()
            .iter()
            .flatten()
            .map(str::to_string)
            .collect();
        assert_eq!(gates, ["freshness", "schema", "row-count"]);
        let statuses: Vec<_> = col("check_status")
            .as_string::<i32>()
            .iter()
            .flatten()
            .map(str::to_string)
            .collect();
        assert_eq!(statuses, ["pass", "fail", "fail"]);
        let details = col("details");
        let details = details.as_string::<i32>();
        assert!(details.is_null(0));
        assert_eq!(details.value(1), "removed  id  Int64\nadded  x  Utf8");
        assert!(col("baseline_row_count").is_null(0));
        let at = col("checked_at");
        let at = at.as_primitive::<arrow_array::types::TimestampMillisecondType>();
        assert_eq!(at.values().to_vec(), [1_000, 2_000, 2_000]);
        // Recorded by path, the earlier check first.
        let Origin::Query { sql, tables } = reports.origin() else {
            panic!("not a query origin")
        };
        assert!(sql.is_none());
        let paths: Vec<_> = tables
            .iter()
            .map(|t| (t.name.as_str(), t.path.clone()))
            .collect();
        assert_eq!(
            paths,
            [
                (ORIGIN_NAME, b.display().to_string()),
                (ORIGIN_NAME, a.display().to_string())
            ]
        );
    }

    /// Anything but a report `check -o json` wrote is refused by its file's name, and says what
    /// it is when that is the likely mistake.
    #[test]
    fn a_file_that_is_not_a_check_report_is_refused_by_name() {
        use crate::check::{GateName, Status};
        let dir = tempfile::tempdir().unwrap();
        let good = report(
            "t.parquet",
            1,
            vec![gate(GateName::Schema, Status::Pass, &[])],
        );
        let mut newer = serde_json::to_value(&good).unwrap();
        newer["version"] = serde_json::json!(REPORT_VERSION + 1);
        let mut gateless = good.clone();
        gateless.gates.clear();
        let baseline = serde_json::to_string(&good.measured).unwrap();
        for (name, text, says) in [
            ("empty.json", "  \n".to_string(), "it is empty"),
            ("junit.xml", "<testsuites/>".to_string(), "expected value"),
            ("list.json", "[1, 2]".to_string(), "not a JSON object"),
            ("baseline.json", baseline, "it is a baseline"),
            ("newer.json", newer.to_string(), "of report version 2"),
            ("old.json", "{\"gates\": []}".to_string(), "no `version`"),
            (
                "gateless.json",
                serde_json::to_string(&gateless).unwrap(),
                "no gates",
            ),
            (
                "partial.json",
                "{\"version\": 1}".to_string(),
                "missing field",
            ),
        ] {
            let path = write(dir.path(), name, &text);
            let err = read(&[path]).unwrap_err().to_string();
            assert!(err.contains(name), "{name}: {err}");
            assert!(err.contains(says), "{name}: {err}");
            assert!(err.contains("check -o json"), "{name}: {err}");
        }
        let missing = read(&[dir.path().join("nowhere.json")])
            .unwrap_err()
            .to_string();
        assert!(
            missing.contains("--check-report") && missing.contains("nowhere.json"),
            "{missing}"
        );
    }

    /// The same check given twice, under two names, is refused: its gates would be counted twice.
    #[test]
    fn the_same_check_given_twice_is_refused() {
        use crate::check::{GateName, Status};
        let dir = tempfile::tempdir().unwrap();
        let one = serde_json::to_string(&report(
            "t.parquet",
            5,
            vec![gate(GateName::Schema, Status::Pass, &[])],
        ))
        .unwrap();
        let a = write(dir.path(), "a.json", &one);
        let b = write(dir.path(), "b.json", &one);
        let err = read(&[a.clone(), b]).unwrap_err().to_string();
        assert!(err.contains("a.json") && err.contains("b.json"), "{err}");
        assert!(err.contains("same check"), "{err}");
        // Given once, it reads.
        assert_eq!(read(&[a]).unwrap().rows(), 1);
    }

    /// A file bigger than any report, as a glob might match, is refused by its size before it is
    /// read; one that is not text is refused as that.
    #[test]
    fn a_file_bigger_than_any_report_is_refused_before_it_is_read() {
        let dir = tempfile::tempdir().unwrap();
        let big = dir.path().join("huge.json");
        // Sparse: as big as it says, with nothing written.
        std::fs::File::create(&big)
            .unwrap()
            .set_len(MAX_REPORT_BYTES + 1)
            .unwrap();
        let err = read(&[big]).unwrap_err().to_string();
        assert!(
            err.contains("huge.json") && err.contains("more than 64 MiB"),
            "{err}"
        );
        let binary = dir.path().join("table.parquet.json");
        std::fs::write(&binary, [b'P', b'A', b'R', b'1', 0xff, 0xfe]).unwrap();
        let err = read(&[binary]).unwrap_err().to_string();
        assert!(
            err.contains("table.parquet.json") && err.contains("not text"),
            "{err}"
        );
    }

    /// The same check given twice is refused without the password a hand-edited report's source
    /// may hold: the refusal is printed, to a terminal or a CI log, as the rows are written.
    #[test]
    fn the_refusal_of_a_check_given_twice_shows_no_password() {
        use crate::check::{GateName, Status};
        let dir = tempfile::tempdir().unwrap();
        let one = serde_json::to_string(&report(
            "postgres://me:hunter2@db/x?table=orders",
            5,
            vec![gate(GateName::Schema, Status::Pass, &[])],
        ))
        .unwrap();
        let a = write(dir.path(), "a.json", &one);
        let b = write(dir.path(), "b.json", &one);
        let err = read(&[a, b]).unwrap_err().to_string();
        assert!(err.contains("same check"), "{err}");
        assert!(!err.contains("hunter2"), "{err}");
        assert!(err.contains("postgres://me:***@db/x"), "{err}");
    }
}
