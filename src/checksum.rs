//! `lakeleto checksum`: a table as two numbers, its row count and the sum of its rows' digests.
//!
//! The digest is the row-digest spec's ([`crate::row_digest`]): one written form per value, the
//! same whatever wrote it, hashed. A database can compute it for its own copy of the table in its
//! own SQL, so two copies are compared by two numbers and no row leaves either.
//!
//! Every row is read, a batch at a time, through the SQL engine. Row order and column order play no
//! part, and a duplicated row counts twice.
//!
//! The sum of a table is the sum of its files', so an Iceberg, Delta or DuckLake table's can be kept
//! by file ([`State`]), and the next one reads only the files that are new or have other rows deleted.

use std::collections::BTreeMap;
use std::path::Path;

use serde::{Deserialize, Serialize};

use crate::context::RequestContext;
use crate::engine::registry::{EngineRegistry, Need};
use crate::engine::{KnownSums, NamedSource, RowSum};
use crate::error::{EngineError, Result};
use crate::row_digest::native::Checksum;
use crate::row_digest::{arrow, DEFAULT_FLOAT_DIGITS, DIGEST, SPEC_VERSION};
use crate::source::{Format, Source};

/// The report's shape, as `-o json` writes it. Raised when a field changes meaning or goes away; a
/// field added leaves it as it is.
pub const REPORT_VERSION: u32 = 1;

/// What `lakeleto checksum` found.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChecksumReport {
    pub report_version: u32,
    pub source: String,
    pub row_count: u64,
    /// The sum of the rows' digests, as text: it passes what a JSON number holds exactly.
    pub sum: String,
    /// The spec's version, and its digest. Checksums compare only where both are the same.
    pub spec: String,
    pub digest: String,
    /// Each column digested, and the form its values were written in. Two checksums compare only
    /// where they wrote every column in the same form. `exact at` and `rounded to` one number of
    /// places are the same form.
    pub columns: BTreeMap<String, String>,
    /// How many of the table's data files were read, with a [`State`]; without one, every row was.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub files: Option<FilesRead>,
}

/// The data files a checksum is of.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct FilesRead {
    pub total: u64,
    /// Those read this time. The others' sums are the state's.
    pub read: u64,
}

/// [`State::version`]. Raised when a field changes meaning; what a sum follows from is in its key.
pub const STATE_VERSION: u32 = 1;

/// The sum of each of a table's data files, for the next checksum of it. No value, name or path of
/// the table's is in it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct State {
    /// [`STATE_VERSION`].
    pub version: u32,
    #[serde(flatten)]
    pub sums: KnownSums,
}

/// Read every row of `source` and digest it, over `only` those columns when any is named.
///
/// # Errors
///
/// Whatever reading the table fails with; a database's table; an engine that runs no SQL over it;
/// a column whose type, or a value, the spec has no written form for.
pub fn checksum(
    ctx: &RequestContext,
    engines: &EngineRegistry,
    source: &Source,
    only: &[String],
) -> Result<ChecksumReport> {
    let table = [NamedSource {
        name: "t".to_string(),
        source: source.clone(),
    }];
    if source.format == Format::Database {
        return Err(EngineError::UnsupportedOperation {
            engine: "database".to_string(),
            op: "read a database table's checksum".to_string(),
            hint: "the database computes it over its own rows, in SQL, by the same spec; this \
                   command reads files and lakehouse tables"
                .to_string(),
        });
    }
    let engine = engines.resolve(Need::Query(&table))?;
    let selected = match only {
        [] => "*".to_string(),
        names => names
            .iter()
            .map(|n| format!("\"{}\"", n.replace('"', "\"\"")))
            .collect::<Vec<_>>()
            .join(", "),
    };
    let rows = engine.query_stream(ctx, &format!("SELECT {selected} FROM t"), &table, None)?;
    let columns = arrow::columns(rows.schema(), DEFAULT_FLOAT_DIGITS)
        .map_err(|e| EngineError::Other(format!("{e}; `--columns` digests the ones it names")))?;
    let mut sum = Checksum::default();
    for batch in rows {
        arrow::add(&mut sum, &batch?, &columns).map_err(|e| EngineError::Other(e.to_string()))?;
    }
    Ok(ChecksumReport {
        report_version: REPORT_VERSION,
        source: source.display(),
        row_count: sum.row_count,
        sum: sum.sum.to_string(),
        spec: SPEC_VERSION.to_string(),
        digest: DIGEST.to_string(),
        columns: columns
            .into_iter()
            .map(|c| (c.name, c.compare.to_string()))
            .collect(),
        files: None,
    })
}

/// The checksum [`checksum`] gives of an Iceberg, Delta or DuckLake table, reading only the files
/// whose sum is not in `state`; and the state for the next one, which has the files the table has now.
///
/// A file whose sum is in the state is not opened, so one that was damaged, lost or written over
/// since is not noticed.
///
/// # Errors
///
/// As [`checksum`]; a source of another format; a table with data files that are not read; a state
/// of another table's.
pub fn checksum_since(
    ctx: &RequestContext,
    engines: &EngineRegistry,
    source: &Source,
    only: &[String],
    state: Option<&State>,
) -> Result<(ChecksumReport, State)> {
    let table = [NamedSource {
        name: "t".to_string(),
        source: source.clone(),
    }];
    let engine = match source.format {
        // Its own engine would say that it runs no SQL.
        Format::Database => engines.resolve(Need::Read(source))?,
        _ => engines.resolve(Need::Query(&table))?,
    };
    let none = KnownSums::default();
    let found = engine.file_sums(ctx, source, only, state.map_or(&none, |s| &s.sums))?;
    // Those of the files that were not read are as the state has them.
    let too_large = || {
        EngineError::Other("the sums in the state are not of data files: they are too large".into())
    };
    let mut sum = Checksum::default();
    for RowSum { rows, sum: of } in found.files.iter().map(|f| f.sum) {
        sum.row_count = sum.row_count.checked_add(rows).ok_or_else(too_large)?;
        sum.sum = sum.sum.checked_add(of).ok_or_else(too_large)?;
    }
    let read = found.files.iter().filter(|f| f.read).count();
    let report = ChecksumReport {
        report_version: REPORT_VERSION,
        source: source.display(),
        row_count: sum.row_count,
        sum: sum.sum.to_string(),
        spec: SPEC_VERSION.to_string(),
        digest: DIGEST.to_string(),
        columns: found.columns,
        files: Some(FilesRead {
            total: found.files.len() as u64,
            read: read as u64,
        }),
    };
    let state = State {
        version: STATE_VERSION,
        sums: KnownSums {
            table: found.table,
            files: found.files.into_iter().map(|f| (f.key, f.sum)).collect(),
        },
    };
    Ok((report, state))
}

/// The state in the file at `path`, or `None` when there is no file.
///
/// # Errors
///
/// A file that does not read, or holds something else, or a state of another version.
pub fn read_state(path: &Path) -> Result<Option<State>> {
    let bad = |why: String| {
        EngineError::Other(format!(
            "{} is not a state `checksum --state` wrote: {why}",
            crate::diff::visible(&path.display().to_string())
        ))
    };
    // A pipe would be waited on for ever, and a device cannot be written again.
    if std::fs::metadata(path).is_ok_and(|m| !m.is_file()) {
        return Err(bad("it is not a file".to_string()));
    }
    let text = match std::fs::read_to_string(path) {
        Ok(text) => text,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(bad(e.to_string())),
    };
    let value: serde_json::Value = serde_json::from_str(&text).map_err(|e| bad(e.to_string()))?;
    match value.get("version").and_then(serde_json::Value::as_u64) {
        Some(v) if v == u64::from(STATE_VERSION) => {}
        Some(v) => {
            return Err(bad(format!(
                "it is of version {v}, and this lakeleto writes version {STATE_VERSION}; without \
                 the file, every row is read and it is written again"
            )))
        }
        None => return Err(bad("it has no `version`".to_string())),
    }
    serde_json::from_value(value)
        .map(Some)
        .map_err(|e| bad(e.to_string()))
}

/// Write `state` to `path` whole or not at all, with the directories it is in.
///
/// # Errors
///
/// Whatever writing fails with; a path that is there and is no file, and a link that is not followed
/// ([`crate::place`]).
pub fn write_state(path: &Path, state: &State) -> Result<()> {
    let text = serde_json::to_string_pretty(state)
        .map_err(|e| EngineError::Other(format!("writing the state: {e}")))?;
    crate::place::replace(path, &(text + "\n"), "the state")
}

/// The report as `-o table` prints it.
pub fn render_text(report: &ChecksumReport) -> String {
    let mut out = format!(
        "{}\n  rows  {}\n  sum   {}\n  spec  {} ({})\n",
        report.source, report.row_count, report.sum, report.spec, report.digest
    );
    if let Some(FilesRead { total, read }) = report.files {
        out += &format!("  files {total} ({read} read, {} known)\n", total - read);
    }
    out += "\ncolumns\n";
    let names = report.columns.keys().map(|n| n.chars().count());
    let width = names.max().unwrap_or(0);
    for (name, compare) in &report.columns {
        out += &format!("  {name:<width$}  {compare}\n");
    }
    out
}
