//! `lakeleto checksum`: a table as two numbers, its row count and the sum of its rows' digests.
//!
//! The digest is the row-digest spec's ([`crate::row_digest`]): one written form per value, the
//! same whatever wrote it, hashed. A database can compute it for its own copy of the table in its
//! own SQL, so two copies are compared by two numbers and no row leaves either.
//!
//! Every row is read, a batch at a time, through the SQL engine, in types that hold every value
//! ([`Engine::every_row`](crate::engine::Engine::every_row)). Row order and column order play no
//! part, and a duplicated row counts twice.
//!
//! The sum of a table is the sum of its files', so an Iceberg, Delta or DuckLake table's can be kept
//! by file ([`State`]), and the next one reads only the files that are new or have other rows deleted.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::{Arc, Mutex};

use arrow_schema::{DataType, Field, Schema};
use serde::{Deserialize, Serialize};

use crate::context::{CancelToken, RequestContext};
use crate::engine::registry::{EngineRegistry, Need};
use crate::engine::{KnownSums, NamedSource, RowStream, RowSum};
use crate::error::{EngineError, Result};
use crate::row_digest::native::Checksum;
use crate::row_digest::{
    arrow, compare_as, folded, CompareAs, DEFAULT_FLOAT_DIGITS, DIGEST, SPEC_VERSION,
};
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
    let rows = rows_of(ctx, engines, source, only)?;
    let columns = arrow::columns(&typed(rows.schema()), DEFAULT_FLOAT_DIGITS).map_err(refused)?;
    let sum = digest(rows, &columns)?;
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

/// Two tables against each other: what [`compare`] found.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Comparison {
    /// The row count and the sum of each, over the columns both have.
    pub one: Checksum,
    pub other: Checksum,
    /// Each column both have, as the first names it, and the form both tables' values were written in.
    pub columns: BTreeMap<String, String>,
    /// The columns one of them has alone, which are in neither sum.
    pub only_in_one: Vec<String>,
    pub only_in_other: Vec<String>,
}

impl Comparison {
    /// Do the columns that both have hold the same rows?
    pub fn same_rows(&self) -> bool {
        self.one == self.other
    }

    /// Do both have the same columns, and the same rows in them?
    pub fn same(&self) -> bool {
        self.same_rows() && self.only_in_one.is_empty() && self.only_in_other.is_empty()
    }
}

/// Read every row of `one` and of `other`, over `only` those columns when any is named, and digest
/// both in the forms that they share: a `decimal(9,2)` beside a CSV's float is rounded as the float
/// is. Two [`checksum`]s write each table's values in the forms of its own types, and give other sums
/// there for the same rows.
///
/// Columns go by name, in capitals or not, and those that only one has are left out and named.
///
/// # Errors
///
/// As [`checksum`], of either; no column that both have; a column whose types have no form in common,
/// as a date and a text have none.
pub fn compare(
    ctx: &RequestContext,
    engines: &EngineRegistry,
    one: &Source,
    other: &Source,
    only: &[String],
) -> Result<Comparison> {
    // Side by side: read one after the other, the second waits half open for as long as the first
    // takes, and a store may hang up on it.
    let (ctx, stop) = ctx.in_parts();
    let (one, other) = side_by_side(
        &stop,
        || rows_of(&ctx, engines, one, only),
        || rows_of(&ctx, engines, other, only),
    )?;
    let (has, had) = (by_name(one.schema()), by_name(other.schema()));
    let (mut both, mut unlike) = (Vec::new(), Vec::new());
    for (name, here) in &has {
        let Some(there) = had.get(name) else {
            continue;
        };
        let ([here], [there]) = (here.as_slice(), there.as_slice()) else {
            let why = format!("two columns are named `{name}`, in capitals or not");
            return Err(refused(why));
        };
        match forms(here.data_type(), there.data_type()) {
            Some(compare) => both.push(arrow::Column {
                name: here.name().clone(),
                compare,
            }),
            None => unlike.push(format!(
                "`{}` ({} and {})",
                here.name(),
                here.data_type(),
                there.data_type()
            )),
        }
    }
    if !unlike.is_empty() {
        let why = format!("no form for both of the two types: {}", unlike.join(", "));
        return Err(refused(why));
    }
    if both.is_empty() {
        let why = "the two tables have no column in common".to_string();
        return Err(EngineError::Other(why));
    }
    let alone = |of: &Named<'_>, there: &Named<'_>| -> Vec<String> {
        of.iter()
            .filter(|(name, _)| !there.contains_key(*name))
            .flat_map(|(_, fields)| fields.iter().map(|f| f.name().clone()))
            .collect()
    };
    let (only_in_one, only_in_other) = (alone(&has, &had), alone(&had, &has));
    drop((has, had));
    let (one, other) = side_by_side(&stop, || digest(one, &both), || digest(other, &both))?;
    Ok(Comparison {
        one,
        other,
        only_in_one,
        only_in_other,
        columns: both
            .into_iter()
            .map(|c| (c.name, c.compare.to_string()))
            .collect(),
    })
}

/// A table's columns by name, in lower case: more than one of a name, where a table has that.
type Named<'a> = BTreeMap<String, Vec<&'a Field>>;

fn by_name(schema: &Schema) -> Named<'_> {
    let mut named = Named::new();
    for field in schema.fields() {
        named.entry(folded(field.name())).or_default().push(field);
    }
    named
}

/// `one` and `other` at once. The first to fail stops the other with `stop`, and its error is the one
/// returned: the other's says only that it was stopped.
fn side_by_side<A: Send, B: Send>(
    stop: &CancelToken,
    one: impl FnOnce() -> Result<A> + Send,
    other: impl FnOnce() -> Result<B>,
) -> Result<(A, B)> {
    let first = Mutex::new(None);
    let failed = |e| {
        let mut first = first
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        first.get_or_insert(e);
        stop.cancel();
    };
    let done = std::thread::scope(|scope| {
        let one = scope.spawn(|| one().map_err(failed).ok());
        let other = other().map_err(failed).ok();
        let one = one.join();
        one.unwrap_or_else(|panic| std::panic::resume_unwind(panic))
            .zip(other)
    });
    let first = first.into_inner();
    match first.unwrap_or_else(|poisoned| poisoned.into_inner()) {
        Some(e) => Err(e),
        None => done.ok_or_else(|| EngineError::Other("a table was not read".into())),
    }
}

/// The form that a column of `here` and one of `there` are both written in. A column with no value in
/// it, as in a CSV, has no type (`Null`), and is written as the other is.
fn forms(here: &DataType, there: &DataType) -> Option<CompareAs> {
    let (here, there) = match (here, there) {
        (DataType::Null, DataType::Null) => (&DataType::Utf8, &DataType::Utf8),
        (DataType::Null, typed) | (typed, DataType::Null) => (typed, typed),
        both => both,
    };
    let (here, there) = arrow::family(here).zip(arrow::family(there))?;
    compare_as(here, there, DEFAULT_FLOAT_DIGITS)
}

/// `schema`, with text for a column that has no value and so no type. A null is written the same in
/// every form.
fn typed(schema: &Schema) -> Schema {
    let fields = schema.fields().iter().map(|f| match f.data_type() {
        DataType::Null => Arc::new(f.as_ref().clone().with_data_type(DataType::Utf8)),
        _ => f.clone(),
    });
    Schema::new(fields.collect::<Vec<_>>())
}

/// A column that is not digested, and the way on without it.
fn refused(why: impl std::fmt::Display) -> EngineError {
    EngineError::Other(format!("{why}; `--columns` digests the ones it names"))
}

/// The sum of `rows` over `columns`. What else the rows hold is passed over.
fn digest(rows: RowStream, columns: &[arrow::Column]) -> Result<Checksum> {
    let mut sum = Checksum::default();
    for batch in rows {
        arrow::add(&mut sum, &batch?, columns).map_err(|e| EngineError::Other(e.to_string()))?;
    }
    Ok(sum)
}

/// Every row of `source`, over `only` those columns when any is named, by [`Engine::every_row`].
///
/// [`Engine::every_row`]: crate::engine::Engine::every_row
fn rows_of(
    ctx: &RequestContext,
    engines: &EngineRegistry,
    source: &Source,
    only: &[String],
) -> Result<RowStream> {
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
    engines
        .resolve(Need::Query(&table))?
        .every_row(ctx, source, only)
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

#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    use super::*;

    /// The other side is told to stop, whichever of the two failed, and what it says of that is not
    /// the answer.
    #[test]
    fn the_first_of_two_sums_to_fail_stops_the_other() {
        let fails = || Err::<(), _>(EngineError::Other("it broke".into()));
        let waits = |stop: &CancelToken| {
            let since = Instant::now();
            while !stop.is_cancelled() {
                assert!(since.elapsed() < Duration::from_secs(20), "never told");
                std::thread::sleep(Duration::from_millis(1));
            }
            Err::<(), _>(EngineError::Other("it was stopped".into()))
        };
        let stop = CancelToken::new();
        let one = side_by_side(&stop, fails, || waits(&stop)).unwrap_err();
        let stop = CancelToken::new();
        let other = side_by_side(&stop, || waits(&stop), fails).unwrap_err();
        for e in [one, other] {
            assert_eq!(
                e.to_string(),
                EngineError::Other("it broke".into()).to_string()
            );
        }
    }
}
