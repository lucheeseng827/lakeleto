//! `lakeleto checksum`: a table as two numbers, its row count and the sum of its rows' digests.
//!
//! The digest is the row-digest spec's ([`crate::row_digest`]): one written form per value, the
//! same whatever wrote it, hashed. A database can compute it for its own copy of the table in its
//! own SQL, so two copies are compared by two numbers and no row leaves either.
//!
//! Every row is read, a batch at a time, through the SQL engine. Row order and column order play no
//! part, and a duplicated row counts twice.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::context::RequestContext;
use crate::engine::registry::{EngineRegistry, Need};
use crate::engine::NamedSource;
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
    })
}

/// The report as `-o table` prints it.
pub fn render_text(report: &ChecksumReport) -> String {
    let mut out = format!(
        "{}\n  rows  {}\n  sum   {}\n  spec  {} ({})\n\ncolumns\n",
        report.source, report.row_count, report.sum, report.spec, report.digest
    );
    let names = report.columns.keys().map(|n| n.chars().count());
    let width = names.max().unwrap_or(0);
    for (name, compare) in &report.columns {
        out += &format!("  {name:<width$}  {compare}\n");
    }
    out
}
