//! `lakeleto drift`: the schema variants across the files of a Parquet dataset directory.
//!
//! A directory of Parquet files is read as one table whose columns are the union of every file's
//! ([`dataset_layout`]), and a column two files give different types fails that read with the
//! first pair it meets. Drift reads the same files' footers and nothing else, and tells what the
//! read could not:
//!
//! - **variants**: the distinct schemas the files hold — the same columns, of the same types, in
//!   the same order — with how many files, rows and bytes hold each, and the partition values
//!   (`key=value` directories) their files sit under;
//! - **the reference**: the variant the others are compared with, the one most files hold unless
//!   `--ref` names a file, ties going to the variant whose first file sorts first;
//! - **each variant against the reference**: columns added, dropped, retyped and reordered;
//! - **conflicts**: every column the files give more than one type, each type with its files —
//!   the reason a read of the directory fails;
//! - **every file**: its variant, rows, bytes and partition values, and each file whose footer
//!   could not be read, with why.
//!
//! No row is read (`scanned_rows` is 0): every figure is from a footer. The files are the read's
//! own ([`crate::source::list_parquet_files`]), and their columns are read as the reader reads
//! them, so a type a variant shows is the type a read would meet. A file's nullability is recorded
//! but is not part of its variant: a reader that unions the files makes every column nullable.
//!
//! The report is a versioned artifact ([`FORMAT_VERSION`]): `-o json` writes it whole, and a
//! report of another version is refused, never read as this one.
//!
//! [`dataset_layout`]: crate::engine::local

use std::cmp::Ordering;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering as AtomicOrdering};
use std::sync::mpsc;

use arrow_schema::DataType;
use parquet::arrow::arrow_reader::{ArrowReaderMetadata, ArrowReaderOptions};
use serde::{Deserialize, Serialize};

use crate::context::RequestContext;
use crate::error::{EngineError, Result};
use crate::source::{Format, Source};

/// The version of the [`DriftReport`] `-o json` writes and `/v1/drift` answers with.
pub const FORMAT_VERSION: u32 = 1;

/// The exit code of a drift that found a kind of difference `--fail-on` names: `diff`'s, for the
/// same meaning.
pub const EXIT_FOUND: i32 = crate::diff::EXIT_FOUND;

/// The most footers read at once.
const MAX_WORKERS: usize = 16;

/// The most files of a variant the text report lists; `-o json` lists every one.
const FILES_SHOWN: usize = 10;

/// The most columns of a variant the text report lists.
const COLUMNS_SHOWN: usize = 12;

/// The most unreadable files the text report lists.
const UNREADABLE_SHOWN: usize = 20;

/// The most variants the text report shows, the most files first; `-o json` has every one.
const VARIANTS_SHOWN: usize = 50;

/// A column as a variant holds it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Column {
    pub name: String,
    pub data_type: String,
}

/// One `key=value` directory on a file's path below the dataset.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Partition {
    pub key: String,
    pub value: String,
}

/// The values one partition key takes among a variant's files.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PartitionRange {
    pub key: String,
    /// The least and greatest value, numbers compared as numbers.
    pub min: String,
    pub max: String,
    /// How many distinct values.
    pub values: usize,
    /// How many of the variant's files sit under this key.
    pub files: usize,
}

/// A column the reference and a variant both hold, with different types.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Retyped {
    pub name: String,
    pub reference_type: String,
    pub data_type: String,
}

/// How a variant's columns differ from the reference's, matched by name.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct VariantDiff {
    /// Columns this variant holds and the reference does not, in this variant's order.
    pub added: Vec<Column>,
    /// Columns the reference holds and this variant does not, in the reference's order.
    pub dropped: Vec<Column>,
    /// Columns both hold, with different types, in this variant's order.
    pub retyped: Vec<Retyped>,
    /// Whether the columns both hold are in a different order.
    pub reordered: bool,
}

impl VariantDiff {
    pub fn is_empty(&self) -> bool {
        self.added.is_empty()
            && self.dropped.is_empty()
            && self.retyped.is_empty()
            && !self.reordered
    }
}

/// One schema the files hold.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Variant {
    pub columns: Vec<Column>,
    /// How many files hold it, and their rows and bytes.
    pub files: usize,
    pub rows: u64,
    pub bytes: u64,
    /// Its first file, in the order the files sort in.
    pub first_file: String,
    /// The partition values its files sit under, key by key in the order they first appear.
    pub partitions: Vec<PartitionRange>,
    /// How it differs from the reference: empty for the reference.
    pub diff: VariantDiff,
}

/// How the reference was chosen.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ReferenceBy {
    /// The variant the most files hold, ties going to the one whose first file sorts first.
    MostFiles,
    /// The variant of the file `--ref` (`?ref=`) names.
    Named,
}

/// The variant every other is compared with.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Reference {
    /// Its index in [`DriftReport::variants`].
    pub variant: usize,
    /// The file named, or the variant's first file.
    pub file: String,
    pub chosen: ReferenceBy,
}

/// One type a conflicting column has, and the files that give it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConflictType {
    pub data_type: String,
    pub files: usize,
    /// The first file that gives it, in the order the files sort in.
    pub first_file: String,
}

/// A column the files give more than one type: what fails a read of the directory.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Conflict {
    pub column: String,
    /// Each type, in the order the files first give it.
    pub types: Vec<ConflictType>,
}

/// One file whose footer was read.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DriftFile {
    /// Its path below the dataset, `/`-separated.
    pub path: String,
    /// Its index in [`DriftReport::variants`].
    pub variant: usize,
    pub rows: u64,
    pub bytes: u64,
    pub row_groups: usize,
    pub partitions: Vec<Partition>,
    /// The columns it declares required (not nullable). Not part of its variant: a read of the
    /// directory makes every column nullable.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub not_null: Vec<String>,
}

/// A file whose footer could not be read.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Unreadable {
    pub path: String,
    pub partitions: Vec<Partition>,
    pub error: String,
}

/// A kind of difference, as `--fail-on` names it and the report's `found` lists it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Change {
    /// A variant holds a column the reference does not.
    AddedColumn,
    /// A variant lacks a column the reference holds.
    RemovedColumn,
    /// A column the files give more than one type: a read of the directory fails.
    TypeChange,
    /// A variant holds the columns it shares with the reference in a different order.
    ColumnOrder,
    /// A file whose footer could not be read.
    Unreadable,
}

impl Change {
    /// The name `--fail-on` takes and the report writes.
    pub fn name(self) -> &'static str {
        match self {
            Change::AddedColumn => "added-column",
            Change::RemovedColumn => "removed-column",
            Change::TypeChange => "type-change",
            Change::ColumnOrder => "column-order",
            Change::Unreadable => "unreadable",
        }
    }
}

/// What `--fail-on` takes: a [`Change`], or a group of them.
#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
pub enum FailOn {
    /// A variant holds a column the reference does not.
    AddedColumn,
    /// A variant lacks a column the reference holds (`dropped-column` is taken too).
    #[value(alias = "dropped-column")]
    RemovedColumn,
    /// A column the files give more than one type, which a read of the directory fails on
    /// (`type-conflict` is taken too).
    #[value(alias = "type-conflict")]
    TypeChange,
    /// A variant holds the columns it shares with the reference in another order.
    ColumnOrder,
    /// A file whose footer could not be read.
    Unreadable,
    /// A column added, removed or retyped: not their order, which a reader that finds columns by
    /// name never sees.
    Schema,
    /// Any difference at all.
    Any,
}

impl FailOn {
    /// The kinds of difference this names.
    pub fn changes(self) -> &'static [Change] {
        use Change::*;
        match self {
            FailOn::AddedColumn => &[AddedColumn],
            FailOn::RemovedColumn => &[RemovedColumn],
            FailOn::TypeChange => &[TypeChange],
            FailOn::ColumnOrder => &[ColumnOrder],
            FailOn::Unreadable => &[Unreadable],
            FailOn::Schema => &[AddedColumn, RemovedColumn, TypeChange],
            FailOn::Any => &[
                AddedColumn,
                RemovedColumn,
                TypeChange,
                ColumnOrder,
                Unreadable,
            ],
        }
    }
}

/// The schema variants across a dataset's files: see the [module](self).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DriftReport {
    /// [`FORMAT_VERSION`].
    pub format_version: u32,
    /// The dataset, as it was named.
    pub dataset: String,
    /// Rows read to make the report: always 0, every figure being from a footer.
    pub scanned_rows: u64,
    /// The variants, the most files first, ties going to the one whose first file sorts first.
    pub variants: Vec<Variant>,
    /// The variant the others are compared with: none when no footer could be read.
    pub reference: Option<Reference>,
    /// Every column the files give more than one type, in the order the files first hold it.
    pub conflicts: Vec<Conflict>,
    /// The kinds of difference found.
    pub found: Vec<Change>,
    /// Every file whose footer was read, in the order the files sort in.
    pub files: Vec<DriftFile>,
    /// Every file whose footer could not be read, in the same order.
    pub unreadable: Vec<Unreadable>,
}

impl DriftReport {
    /// Whether a kind of difference `fail_on` names was found.
    pub fn fails(&self, fail_on: &[FailOn]) -> bool {
        fail_on
            .iter()
            .flat_map(|f| f.changes())
            .any(|c| self.found.contains(c))
    }

    /// A report read back from JSON, refused when it is of another version than this build
    /// writes: never read as this one.
    pub fn from_json(text: &str) -> Result<DriftReport> {
        #[derive(Deserialize)]
        struct Version {
            format_version: Option<u32>,
        }
        let version: Version = serde_json::from_str(text)
            .map_err(|e| EngineError::Other(format!("read the drift report: {e}")))?;
        match version.format_version {
            Some(FORMAT_VERSION) => serde_json::from_str(text)
                .map_err(|e| EngineError::Other(format!("read the drift report: {e}"))),
            Some(v) => Err(EngineError::Other(format!(
                "the drift report is of format version {v}, and this build reads version \
                 {FORMAT_VERSION}"
            ))),
            None => Err(EngineError::Other(
                "the file is not a drift report: it has no format_version".to_string(),
            )),
        }
    }
}

/// What one footer said.
struct Footer {
    /// Its columns, an old timestamp in them marked ([`crate::int96::columns`]).
    columns: Vec<(String, DataType)>,
    not_null: Vec<String>,
    rows: u64,
    row_groups: usize,
    bytes: u64,
}

/// Read `f`'s footer the way the reader does: its columns as Arrow types.
/// With a `root`, the file is opened through [`crate::confine::open`], confined as it is opened.
fn footer(root: Option<&Path>, f: &Path) -> Result<Footer> {
    let file = crate::confine::open(root, f)?;
    let bytes = file.metadata()?.len();
    let footer = ArrowReaderMetadata::load(&file, ArrowReaderOptions::new())
        .map_err(EngineError::parquet)?;
    let meta = footer.metadata();
    let rows = u64::try_from(meta.file_metadata().num_rows()).unwrap_or(0);
    let row_groups = meta.num_row_groups();
    let schema = footer.schema();
    Ok(Footer {
        columns: crate::int96::columns(&footer)
            .iter()
            .map(|f| (f.name().clone(), f.data_type().clone()))
            .collect(),
        not_null: schema
            .fields()
            .iter()
            .filter(|f| !f.is_nullable())
            .map(|f| f.name().clone())
            .collect(),
        rows,
        row_groups,
        bytes,
    })
}

/// Refuse a source drift cannot read, saying why: anything but a local directory of Parquet
/// files.
fn refuse(source: &Source) -> Result<()> {
    let name = source.display();
    if source.is_remote() {
        return Err(remote_refused(&name));
    }
    match source.format {
        Format::Parquet if source.path.is_dir() => Ok(()),
        Format::Parquet => Err(EngineError::UnsupportedFormat {
            detail: format!(
                "drift compares the files of a directory, and {name} is one file: name the \
                 directory it is in"
            ),
        }),
        Format::Delta | Format::Iceberg => Err(EngineError::UnsupportedFormat {
            detail: format!(
                "{name} is a{} {} table, whose columns are its metadata's, not its files': \
                 `lakeleto diff {name}@<a> {name}@<b>` compares two of its snapshots",
                if source.format == Format::Iceberg {
                    "n"
                } else {
                    ""
                },
                if source.format == Format::Iceberg {
                    "Iceberg"
                } else {
                    "Delta"
                },
            ),
        }),
        other => Err(EngineError::UnsupportedFormat {
            detail: format!(
                "drift reads the footers of a directory of Parquet files, and {name} is {}",
                other.as_str()
            ),
        }),
    }
}

/// The refusal of an object-store location: drift reads local directories only.
pub fn remote_refused(name: &str) -> EngineError {
    EngineError::UnsupportedOperation {
        engine: "local".to_string(),
        op: format!("read the drift of {name}"),
        hint: "drift reads the footers of a local directory's files, and not yet of an object \
               store's: run it where the files are"
            .to_string(),
    }
}

/// `f`'s path below `root`, `/`-separated.
fn relative(f: &Path, root: &Path) -> String {
    let rel = f.strip_prefix(root).unwrap_or(f);
    rel.components()
        .map(|c| c.as_os_str().to_string_lossy())
        .collect::<Vec<_>>()
        .join("/")
}

/// Compare two partition values: whole numbers as numbers, before any other value, and the rest
/// as text. A total order, so a key's least and greatest value are the same however its values are
/// met, with Hive's `__HIVE_DEFAULT_PARTITION__` among numbers too.
fn natural(a: &str, b: &str) -> Ordering {
    match (a.parse::<i128>(), b.parse::<i128>()) {
        (Ok(x), Ok(y)) => x.cmp(&y).then_with(|| a.cmp(b)),
        (Ok(_), Err(_)) => Ordering::Less,
        (Err(_), Ok(_)) => Ordering::Greater,
        _ => a.cmp(b),
    }
}

/// Two types as a report shows them: their names, unless the two differ only where their names
/// do not show (a nested field's nullability or metadata), and then in full.
fn type_names(a: &DataType, b: &DataType) -> (String, String) {
    let (x, y) = (a.to_string(), b.to_string());
    if x == y {
        (format!("{a:?}"), format!("{b:?}"))
    } else {
        (x, y)
    }
}

/// `read`, with a panic in it taken as the file's failure: an unreadable file is listed, never
/// the end of the report, however the footer reader fails on it.
fn caught(read: impl FnOnce() -> Result<Footer>) -> Result<Footer> {
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(read)).unwrap_or_else(|_| {
        Err(EngineError::Other(
            "the footer reader failed on this file (it panicked)".to_string(),
        ))
    })
}

/// Read every footer, on up to [`MAX_WORKERS`] threads at once, handing each to `take` as it is
/// read, in no order.
///
/// Under `ctx`'s root, each file is confined to it as it is opened ([`crate::confine::open`]), and
/// one outside it stops the walk with the uniform refusal. Any other failure, a panic in the
/// footer reader among them, is that file's, and the walk goes on.
fn walk(
    ctx: &RequestContext,
    files: &[PathBuf],
    mut take: impl FnMut(usize, Result<Footer>),
) -> Result<()> {
    let workers = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(4)
        .clamp(1, MAX_WORKERS)
        .min(files.len().max(1));
    let next = AtomicUsize::new(0);
    let stop = AtomicBool::new(false);
    let cancelled = std::sync::Mutex::new(None);
    std::thread::scope(|scope| {
        let (tx, rx) = mpsc::channel::<(usize, Result<Footer>)>();
        for _ in 0..workers {
            let tx = tx.clone();
            let (next, stop, cancelled) = (&next, &stop, &cancelled);
            scope.spawn(move || loop {
                if stop.load(AtomicOrdering::Relaxed) {
                    return;
                }
                let i = next.fetch_add(1, AtomicOrdering::Relaxed);
                let Some(f) = files.get(i) else { return };
                let stop_with = |e: EngineError| {
                    stop.store(true, AtomicOrdering::Relaxed);
                    let mut slot = cancelled.lock().unwrap_or_else(|p| p.into_inner());
                    slot.get_or_insert(e);
                };
                // Per file: the boundary at which giving up costs nothing already read.
                if let Err(e) = ctx.check() {
                    return stop_with(e);
                }
                match caught(|| footer(ctx.root(), f)) {
                    // A file that leads out of the root refuses the whole report.
                    Err(e @ EngineError::Forbidden(_)) => return stop_with(e),
                    read => {
                        if tx.send((i, read)).is_err() {
                            return;
                        }
                    }
                }
            });
        }
        drop(tx);
        for (i, r) in rx {
            take(i, r);
        }
    });
    match cancelled.into_inner().unwrap_or_else(|p| p.into_inner()) {
        Some(e) => Err(e),
        None => Ok(()),
    }
}

/// What the walk keeps of a variant while it reads.
struct Building {
    columns: Vec<(String, DataType)>,
    first: usize,
    files: usize,
    rows: u64,
    bytes: u64,
}

/// The variants with each column of the type it is read as, and which of them each of `building` is
/// now: a column in which old timestamps are beside others is read as of one type
/// ([`crate::int96::agreed`]), and two files are of one variant that differ in nothing else.
fn as_read(building: Vec<Building>) -> (Vec<Building>, Vec<usize>) {
    use crate::int96::{agreed, alone};
    // The types of each column that has old timestamps in some file, and the one they all are.
    let columns = || building.iter().flat_map(|b| &b.columns);
    let old = columns().filter(|(_, ty)| alone(ty) != *ty);
    let mut kinds: HashMap<&str, HashSet<&DataType>> = old
        .map(|(name, _)| (name.as_str(), HashSet::new()))
        .collect();
    if kinds.is_empty() {
        let same = (0..building.len()).collect();
        return (building, same);
    }
    for (name, ty) in columns() {
        if let Some(kinds) = kinds.get_mut(name.as_str()) {
            kinds.insert(ty);
        }
    }
    let one = |(name, kinds): (&str, HashSet<&DataType>)| {
        let kinds: Vec<DataType> = kinds.into_iter().cloned().collect();
        Some((name.to_string(), agreed(&kinds).ok()?))
    };
    let types: HashMap<String, DataType> = kinds.into_iter().filter_map(one).collect();

    let mut index: HashMap<Vec<(String, DataType)>, usize> = HashMap::new();
    let mut variants: Vec<Building> = Vec::new();
    let mut now = Vec::with_capacity(building.len());
    for mut b in building {
        for (name, ty) in &mut b.columns {
            *ty = types.get(name).cloned().unwrap_or_else(|| alone(ty));
        }
        match index.get(&b.columns) {
            Some(&v) => {
                let same = &mut variants[v];
                same.first = same.first.min(b.first);
                same.files += b.files;
                same.rows = same.rows.saturating_add(b.rows);
                same.bytes = same.bytes.saturating_add(b.bytes);
                now.push(v);
            }
            None => {
                index.insert(b.columns.clone(), variants.len());
                now.push(variants.len());
                variants.push(b);
            }
        }
    }
    (variants, now)
}

/// The drift of `source`, a local directory of Parquet files: see the [module](self).
///
/// `reference` names the file whose variant the others are compared with, by its path below the
/// directory or as a path to it; without one, it is the variant the most files hold. Under
/// `ctx`'s root (a server's `--root`), each file is confined to it as it is opened: one that leads
/// out of it refuses the whole report with the uniform `403`. The caller confines `source` and
/// its listing first ([`crate::confine::entry`], [`crate::confine::members`]).
pub fn drift(
    ctx: &RequestContext,
    source: &Source,
    reference: Option<&str>,
) -> Result<DriftReport> {
    report(ctx, source, reference, None)
}

/// [`drift`], refused as too large (`413`) when the directory holds more than `max_files` files:
/// a server's bound on the report it holds and sends whole.
pub fn drift_at_most(
    ctx: &RequestContext,
    source: &Source,
    reference: Option<&str>,
    max_files: usize,
) -> Result<DriftReport> {
    report(ctx, source, reference, Some(max_files))
}

fn report(
    ctx: &RequestContext,
    source: &Source,
    reference: Option<&str>,
    max_files: Option<usize>,
) -> Result<DriftReport> {
    refuse(source)?;
    let root = &source.path;
    let files = crate::source::parquet_files(root)?;
    if files.is_empty() {
        return Err(EngineError::UnsupportedFormat {
            detail: format!("{} contains no .parquet files", source.display()),
        });
    }
    if let Some(max) = max_files.filter(|&max| files.len() > max) {
        return Err(EngineError::TooLarge(format!(
            "{} holds {} Parquet files, more than the {} a server reads the drift of in one \
             request: run `lakeleto drift` where the files are",
            source.display(),
            thousands(files.len() as u64),
            thousands(max as u64)
        )));
    }
    let named = reference.map(|r| named_file(root, &files, r)).transpose()?;

    // Each footer as it comes, its schema interned to a variant so only one copy of each is kept.
    let mut index: HashMap<Vec<(String, DataType)>, usize> = HashMap::new();
    let mut building: Vec<Building> = Vec::new();
    let mut read: Vec<Option<(usize, Footer)>> = (0..files.len()).map(|_| None).collect();
    let mut failed: Vec<Option<String>> = vec![None; files.len()];
    walk(ctx, &files, |i, footer| match footer {
        Ok(mut footer) => {
            let columns = std::mem::take(&mut footer.columns);
            let v = match index.get(&columns) {
                Some(&v) => v,
                None => {
                    let v = building.len();
                    building.push(Building {
                        columns: columns.clone(),
                        first: i,
                        files: 0,
                        rows: 0,
                        bytes: 0,
                    });
                    index.insert(columns, v);
                    v
                }
            };
            let b = &mut building[v];
            b.first = b.first.min(i);
            b.files += 1;
            b.rows = b.rows.saturating_add(footer.rows);
            b.bytes = b.bytes.saturating_add(footer.bytes);
            read[i] = Some((v, footer));
        }
        Err(e) => failed[i] = Some(e.to_string()),
    })?;
    drop(index);
    let (building, now) = as_read(building);
    for (v, _) in read.iter_mut().flatten() {
        *v = now[*v];
    }

    // The variants, the most files first, ties to the first file in sorted order.
    let mut order: Vec<usize> = (0..building.len()).collect();
    order.sort_by(|&a, &b| {
        building[b]
            .files
            .cmp(&building[a].files)
            .then(building[a].first.cmp(&building[b].first))
    });
    let mut renumber = vec![0; building.len()];
    for (new, &old) in order.iter().enumerate() {
        renumber[old] = new;
    }

    let rel: Vec<String> = files.iter().map(|f| relative(f, root)).collect();
    let parts: Vec<Vec<Partition>> = files
        .iter()
        .map(|f| {
            crate::source::hive_partitions(f, root)
                .into_iter()
                .map(|(key, value)| Partition { key, value })
                .collect()
        })
        .collect();

    let reference = match named {
        Some(at) => match &read[at] {
            Some((v, _)) => Some(Reference {
                variant: renumber[*v],
                file: rel[at].clone(),
                chosen: ReferenceBy::Named,
            }),
            None => {
                return Err(EngineError::Other(format!(
                    "the reference file {} could not be read: {}",
                    rel[at],
                    failed[at].as_deref().unwrap_or("no footer")
                )))
            }
        },
        None => order.first().map(|&old| Reference {
            variant: 0,
            file: rel[building[old].first].clone(),
            chosen: ReferenceBy::MostFiles,
        }),
    };

    let mut drift_files = Vec::new();
    let mut unreadable = Vec::new();
    // Partition values per variant: key → (files, distinct values), keys in first-seen order.
    let mut ranges: Vec<Vec<(String, usize, HashSet<String>)>> = vec![Vec::new(); building.len()];
    for (i, slot) in read.into_iter().enumerate() {
        match slot {
            Some((v, footer)) => {
                let v = renumber[v];
                for p in &parts[i] {
                    let keys = &mut ranges[v];
                    let at = match keys.iter().position(|(k, _, _)| *k == p.key) {
                        Some(at) => at,
                        None => {
                            keys.push((p.key.clone(), 0, HashSet::new()));
                            keys.len() - 1
                        }
                    };
                    keys[at].1 += 1;
                    keys[at].2.insert(p.value.clone());
                }
                drift_files.push(DriftFile {
                    path: rel[i].clone(),
                    variant: v,
                    rows: footer.rows,
                    bytes: footer.bytes,
                    row_groups: footer.row_groups,
                    partitions: parts[i].clone(),
                    not_null: footer.not_null,
                });
            }
            None => unreadable.push(Unreadable {
                path: rel[i].clone(),
                partitions: parts[i].clone(),
                error: failed[i].take().unwrap_or_default(),
            }),
        }
    }

    let reference_columns = reference
        .as_ref()
        .map(|r| building[order[r.variant]].columns.as_slice())
        .unwrap_or(&[]);
    let variants: Vec<Variant> = order
        .iter()
        .enumerate()
        .map(|(new, &old)| {
            let b = &building[old];
            Variant {
                columns: b
                    .columns
                    .iter()
                    .map(|(name, t)| Column {
                        name: name.clone(),
                        data_type: t.to_string(),
                    })
                    .collect(),
                files: b.files,
                rows: b.rows,
                bytes: b.bytes,
                first_file: rel[b.first].clone(),
                partitions: std::mem::take(&mut ranges[new])
                    .into_iter()
                    .map(|(key, files, values)| {
                        let min = values.iter().min_by(|a, b| natural(a, b)).cloned();
                        let max = values.iter().max_by(|a, b| natural(a, b)).cloned();
                        PartitionRange {
                            key,
                            min: min.unwrap_or_default(),
                            max: max.unwrap_or_default(),
                            values: values.len(),
                            files,
                        }
                    })
                    .collect(),
                diff: if reference.as_ref().is_some_and(|r| r.variant == new) {
                    VariantDiff::default()
                } else {
                    compare(reference_columns, &b.columns)
                },
            }
        })
        .collect();

    let conflicts = conflicts(&building, &rel);
    let mut found = Vec::new();
    if variants.iter().any(|v| !v.diff.added.is_empty()) {
        found.push(Change::AddedColumn);
    }
    if variants.iter().any(|v| !v.diff.dropped.is_empty()) {
        found.push(Change::RemovedColumn);
    }
    if !conflicts.is_empty() {
        found.push(Change::TypeChange);
    }
    if variants.iter().any(|v| v.diff.reordered) {
        found.push(Change::ColumnOrder);
    }
    if !unreadable.is_empty() {
        found.push(Change::Unreadable);
    }

    Ok(DriftReport {
        format_version: FORMAT_VERSION,
        dataset: source.display(),
        scanned_rows: 0,
        variants,
        reference,
        conflicts,
        found,
        files: drift_files,
        unreadable,
    })
}

/// The file `named` names among `files`: by its path below `root`, or by the path it was listed
/// at. Nothing on the filesystem is read to tell: a name from a request is matched against the
/// dataset's own files only.
fn named_file(root: &Path, files: &[PathBuf], named: &str) -> Result<usize> {
    let wanted = named.trim_start_matches("./");
    if let Some(i) = files.iter().position(|f| relative(f, root) == wanted) {
        return Ok(i);
    }
    if let Some(i) = files.iter().position(|f| f.as_path() == Path::new(named)) {
        return Ok(i);
    }
    Err(EngineError::Other(format!(
        "the reference {} is not one of the dataset's files: name a .parquet file in it, by its \
         path below the directory",
        crate::diff::visible(named)
    )))
}

/// `path`, a path to one of the files of the dataset at `dir`, as its path below `dir`: for a
/// `--ref` typed as a path from where the command runs. Both are canonicalized, so `..` and links
/// are seen through. `None` when `path` is not below `dir`, or either cannot be resolved.
pub fn below(dir: &Path, path: &Path) -> Option<String> {
    let dir = std::fs::canonicalize(dir).ok()?;
    let file = std::fs::canonicalize(path).ok()?;
    let rel = file.strip_prefix(&dir).ok()?;
    Some(
        rel.components()
            .map(|c| c.as_os_str().to_string_lossy())
            .collect::<Vec<_>>()
            .join("/"),
    )
}

/// How `columns` differ from `reference`'s, matched by name.
fn compare(reference: &[(String, DataType)], columns: &[(String, DataType)]) -> VariantDiff {
    let in_reference: BTreeMap<&str, &DataType> =
        reference.iter().map(|(n, t)| (n.as_str(), t)).collect();
    let in_variant: BTreeMap<&str, &DataType> =
        columns.iter().map(|(n, t)| (n.as_str(), t)).collect();
    let column = |(n, t): &(String, DataType)| Column {
        name: n.clone(),
        data_type: t.to_string(),
    };
    let added = columns
        .iter()
        .filter(|(n, _)| !in_reference.contains_key(n.as_str()))
        .map(column)
        .collect();
    let dropped = reference
        .iter()
        .filter(|(n, _)| !in_variant.contains_key(n.as_str()))
        .map(column)
        .collect();
    let retyped = columns
        .iter()
        .filter_map(|(n, t)| {
            let r = in_reference.get(n.as_str())?;
            (*r != t).then(|| {
                let (reference_type, data_type) = type_names(r, t);
                Retyped {
                    name: n.clone(),
                    reference_type,
                    data_type,
                }
            })
        })
        .collect();
    let shared_reference: Vec<&str> = reference
        .iter()
        .map(|(n, _)| n.as_str())
        .filter(|n| in_variant.contains_key(n))
        .collect();
    let shared_variant: Vec<&str> = columns
        .iter()
        .map(|(n, _)| n.as_str())
        .filter(|n| in_reference.contains_key(n))
        .collect();
    VariantDiff {
        added,
        dropped,
        retyped,
        reordered: shared_reference != shared_variant,
    }
}

/// Every column the variants give more than one type, in the order the files first hold it, each
/// type in the order the files first give it.
fn conflicts(building: &[Building], rel: &[String]) -> Vec<Conflict> {
    // A type a column has: the type, its files, and the index of its first file.
    type Seen<'a> = (&'a DataType, usize, usize);
    // Column → where it first shows, and its types.
    let mut by_column: HashMap<&str, (usize, Vec<Seen>)> = HashMap::new();
    for b in building {
        for (name, t) in &b.columns {
            let entry = by_column
                .entry(name.as_str())
                .or_insert((b.first, Vec::new()));
            entry.0 = entry.0.min(b.first);
            match entry.1.iter_mut().find(|(seen, _, _)| *seen == t) {
                Some(seen) => {
                    seen.1 += b.files;
                    seen.2 = seen.2.min(b.first);
                }
                None => entry.1.push((t, b.files, b.first)),
            }
        }
    }
    let mut out: Vec<(usize, Conflict)> = by_column
        .into_iter()
        .filter(|(_, (_, types))| types.len() > 1)
        .map(|(column, (first, mut types))| {
            types.sort_by_key(|&(_, _, first)| first);
            let shown: Vec<String> = types
                .iter()
                .map(|(t, _, _)| {
                    let name = t.to_string();
                    // Two types whose names are the same are shown in full.
                    if types
                        .iter()
                        .any(|(u, _, _)| u != t && u.to_string() == name)
                    {
                        format!("{t:?}")
                    } else {
                        name
                    }
                })
                .collect();
            (
                first,
                Conflict {
                    column: column.to_string(),
                    types: types
                        .iter()
                        .zip(shown)
                        .map(|(&(_, files, first), data_type)| ConflictType {
                            data_type,
                            files,
                            first_file: rel[first].clone(),
                        })
                        .collect(),
                },
            )
        })
        .collect();
    out.sort_by(|(a, x), (b, y)| a.cmp(b).then_with(|| x.column.cmp(&y.column)));
    out.into_iter().map(|(_, c)| c).collect()
}

// ---- the text report --------------------------------------------------------------------------

use crate::shift::thousands;

/// A count with its noun, `1 file` or `3 files`.
fn plural(n: impl Into<u64>, one: &str, many: &str) -> String {
    let n = n.into();
    format!("{} {}", thousands(n), if n == 1 { one } else { many })
}

/// Text from a file, safe to print: see [`crate::diff::visible`].
fn shown(text: &str) -> std::borrow::Cow<'_, str> {
    crate::diff::visible(text)
}

/// A partition range as the report writes it: `year 2020–2024 (5 values)`.
fn range_text(r: &PartitionRange) -> String {
    if r.values == 1 {
        format!("{}={}", shown(&r.key), shown(&r.min))
    } else {
        format!(
            "{} {}–{} ({} values)",
            shown(&r.key),
            shown(&r.min),
            shown(&r.max),
            thousands(r.values as u64)
        )
    }
}

/// The report as text, for a terminal.
pub fn render_text(report: &DriftReport) -> String {
    use std::fmt::Write as _;
    let mut out = String::new();
    let read: u64 = report.files.len() as u64;
    let rows: u64 = report.files.iter().map(|f| f.rows).sum();
    let _ = writeln!(
        out,
        "drift      {}  ({}, {}, from their footers: no row read)",
        shown(&report.dataset),
        plural(read + report.unreadable.len() as u64, "file", "files"),
        plural(rows, "row", "rows"),
    );
    match &report.reference {
        Some(r) => {
            let _ = writeln!(
                out,
                "reference  variant {}, {}  ({})",
                r.variant + 1,
                shown(&r.file),
                match r.chosen {
                    ReferenceBy::MostFiles => "the one most files hold; --ref names another",
                    ReferenceBy::Named => "named by --ref",
                }
            );
        }
        None => {
            let _ = writeln!(out, "reference  none: no footer could be read");
        }
    }
    let _ = writeln!(
        out,
        "variants   {}{}",
        report.variants.len(),
        if report.variants.len() == 1 {
            ": every file holds the same columns"
        } else {
            ""
        }
    );

    // Each variant's files, in one pass: a directory may hold a variant a file.
    let mut by_variant: Vec<Vec<&DriftFile>> = vec![Vec::new(); report.variants.len()];
    for f in &report.files {
        if let Some(files) = by_variant.get_mut(f.variant) {
            files.push(f);
        }
    }
    for (i, v) in report.variants.iter().enumerate() {
        let is_reference = report.reference.as_ref().is_some_and(|r| r.variant == i);
        // Past the cap, the reference is still shown, wherever it is.
        if i >= VARIANTS_SHOWN && !is_reference {
            continue;
        }
        let _ = writeln!(out);
        let _ = writeln!(
            out,
            "variant {}{}  {}, {}",
            i + 1,
            if is_reference { " (reference)" } else { "" },
            plural(v.files as u64, "file", "files"),
            plural(v.rows, "row", "rows"),
        );
        if is_reference || report.variants.len() == 1 {
            let mut cols: Vec<String> = v
                .columns
                .iter()
                .take(COLUMNS_SHOWN)
                .map(|c| format!("{} {}", shown(&c.name), shown(&c.data_type)))
                .collect();
            if v.columns.len() > COLUMNS_SHOWN {
                cols.push(format!("… and {} more", v.columns.len() - COLUMNS_SHOWN));
            }
            let _ = writeln!(out, "  columns     {}", cols.join(", "));
        }
        for r in &v.diff.retyped {
            let _ = writeln!(
                out,
                "  retyped     {}: {} in the reference, {} here",
                shown(&r.name),
                shown(&r.reference_type),
                shown(&r.data_type)
            );
        }
        for c in &v.diff.added {
            let _ = writeln!(
                out,
                "  added       {} {}",
                shown(&c.name),
                shown(&c.data_type)
            );
        }
        for c in &v.diff.dropped {
            let _ = writeln!(
                out,
                "  dropped     {} {}",
                shown(&c.name),
                shown(&c.data_type)
            );
        }
        if v.diff.reordered {
            let _ = writeln!(
                out,
                "  order       the columns it shares with the reference, in another order"
            );
        }
        if !v.partitions.is_empty() {
            let _ = writeln!(
                out,
                "  partitions  {}",
                v.partitions
                    .iter()
                    .map(range_text)
                    .collect::<Vec<_>>()
                    .join(", ")
            );
        }
        if !is_reference && report.variants.len() > 1 {
            let mut listed = by_variant[i].iter();
            for (n, f) in listed.by_ref().take(FILES_SHOWN).enumerate() {
                let _ = writeln!(
                    out,
                    "  {}{}",
                    if n == 0 {
                        "files       "
                    } else {
                        "            "
                    },
                    shown(&f.path)
                );
            }
            let more = listed.count();
            if more > 0 {
                let _ = writeln!(
                    out,
                    "              … and {} more: -o json lists every file",
                    thousands(more as u64)
                );
            }
        }
    }

    if report.variants.len() > VARIANTS_SHOWN {
        let _ = writeln!(out);
        let _ = writeln!(
            out,
            "… and {} more variants, each of fewer files: -o json lists every one",
            thousands((report.variants.len() - VARIANTS_SHOWN) as u64)
        );
    }

    if !report.conflicts.is_empty() {
        let _ = writeln!(out);
        let _ = writeln!(
            out,
            "conflicts  {} the files give more than one type, so a read of the directory fails:",
            plural(report.conflicts.len() as u64, "column", "columns")
        );
        for c in &report.conflicts {
            let types: Vec<String> = c
                .types
                .iter()
                .map(|t| {
                    format!(
                        "{} in {} (first {})",
                        shown(&t.data_type),
                        plural(t.files as u64, "file", "files"),
                        shown(&t.first_file)
                    )
                })
                .collect();
            let _ = writeln!(out, "  {}: {}", shown(&c.column), types.join("; "));
        }
    }

    if !report.unreadable.is_empty() {
        let _ = writeln!(out);
        let _ = writeln!(
            out,
            "unreadable {} whose footer could not be read:",
            plural(report.unreadable.len() as u64, "file", "files")
        );
        for u in report.unreadable.iter().take(UNREADABLE_SHOWN) {
            let mut error = shown(&u.error).into_owned();
            if error.chars().count() > 200 {
                error = error.chars().take(200).collect::<String>() + "…";
            }
            let _ = writeln!(out, "  {}  {}", shown(&u.path), error);
        }
        if report.unreadable.len() > UNREADABLE_SHOWN {
            let _ = writeln!(
                out,
                "  … and {} more: -o json lists every file",
                thousands((report.unreadable.len() - UNREADABLE_SHOWN) as u64)
            );
        }
    }

    let _ = writeln!(out);
    let _ = writeln!(
        out,
        "found      {}",
        if report.found.is_empty() {
            "nothing: every file holds the reference's columns".to_string()
        } else {
            report
                .found
                .iter()
                .map(|c| c.name())
                .collect::<Vec<_>>()
                .join(", ")
        }
    );
    // What wrote the report, last and after a blank line, so the lines above read as they did and
    // a pasted report says where it came from. `-o json` is the report alone.
    let _ = writeln!(out);
    let _ = writeln!(
        out,
        "-- generated by lakeleto v{} — {}",
        env!("CARGO_PKG_VERSION"),
        crate::RELEASES
    );
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn partition_values_compare_as_numbers_when_both_are() {
        assert_eq!(natural("9", "14"), Ordering::Less);
        assert_eq!(natural("2024-01-09", "2024-01-14"), Ordering::Less);
        assert_eq!(natural("b", "a"), Ordering::Greater);
        // Numbers that read alike sort by their text, so the order is total.
        assert_eq!(natural("07", "7"), Ordering::Less);
    }

    /// A panic in the footer reader is that file's failure, listed with the rest.
    #[test]
    fn a_panic_reading_a_footer_is_the_files_failure() {
        let read = caught(|| panic!("a reader bug"));
        let err = read.err().map(|e| e.to_string()).unwrap_or_default();
        assert!(err.contains("panicked"), "{err}");
    }

    /// A directory of a variant a file is shown up to [`VARIANTS_SHOWN`] variants, the reference
    /// among them, and says how many more `-o json` has.
    #[test]
    fn the_text_report_shows_a_bounded_number_of_variants() {
        let n = VARIANTS_SHOWN + 25;
        let variants = (0..n)
            .map(|i| Variant {
                columns: vec![Column {
                    name: format!("c{i}"),
                    data_type: "Int64".into(),
                }],
                files: 1,
                rows: 1,
                bytes: 1,
                first_file: format!("f{i}.parquet"),
                partitions: vec![],
                diff: VariantDiff::default(),
            })
            .collect();
        let files = (0..n)
            .map(|i| DriftFile {
                path: format!("f{i}.parquet"),
                variant: i,
                rows: 1,
                bytes: 1,
                row_groups: 1,
                partitions: vec![],
                not_null: vec![],
            })
            .collect();
        let report = DriftReport {
            format_version: FORMAT_VERSION,
            dataset: "d".into(),
            scanned_rows: 0,
            variants,
            reference: Some(Reference {
                variant: n - 1,
                file: format!("f{}.parquet", n - 1),
                chosen: ReferenceBy::Named,
            }),
            conflicts: vec![],
            found: vec![],
            files,
            unreadable: vec![],
        };
        let text = render_text(&report);
        assert_eq!(text.matches("\nvariant ").count(), VARIANTS_SHOWN + 1);
        assert!(text.contains(&format!("variant {n} (reference)")), "{text}");
        assert!(text.contains("… and 25 more variants"), "{text}");
    }

    /// Mixed values have one least and one greatest, whatever order they are met in: numbers
    /// first, as numbers, then text.
    #[test]
    fn partition_values_have_a_total_order() {
        // As numbers 9 < 10, and as text "10" < "5x" < "9": compared one way for some pairs and
        // the other for the rest, these have no least.
        let values = ["10", "5x", "9", "__HIVE_DEFAULT_PARTITION__"];
        let mut seen = std::collections::BTreeSet::new();
        for start in 0..values.len() {
            let mut order: Vec<&str> = values.to_vec();
            order.rotate_left(start);
            let min = order.iter().copied().min_by(|a, b| natural(a, b)).unwrap();
            let max = order.iter().copied().max_by(|a, b| natural(a, b)).unwrap();
            order.reverse();
            let rmin = order.iter().copied().min_by(|a, b| natural(a, b)).unwrap();
            let rmax = order.iter().copied().max_by(|a, b| natural(a, b)).unwrap();
            assert_eq!((min, max), (rmin, rmax));
            seen.insert((min, max));
        }
        assert_eq!(
            seen.into_iter().collect::<Vec<_>>(),
            vec![("9", "__HIVE_DEFAULT_PARTITION__")]
        );
    }

    #[test]
    fn a_report_of_another_version_is_refused() {
        let report = DriftReport {
            format_version: FORMAT_VERSION,
            dataset: "d".into(),
            scanned_rows: 0,
            variants: vec![],
            reference: None,
            conflicts: vec![],
            found: vec![],
            files: vec![],
            unreadable: vec![],
        };
        let text = serde_json::to_string(&report).unwrap();
        assert_eq!(DriftReport::from_json(&text).unwrap(), report);
        let other = text.replace(
            &format!("\"format_version\":{FORMAT_VERSION}"),
            "\"format_version\":999",
        );
        let err = DriftReport::from_json(&other).unwrap_err().to_string();
        assert!(err.contains("format version 999"), "{err}");
        let err = DriftReport::from_json("{}").unwrap_err().to_string();
        assert!(err.contains("not a drift report"), "{err}");
    }
}
