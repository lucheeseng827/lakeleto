//! A table's checksum, summed a data file at a time, for one that is taken again and again: a file
//! whose sum is known from the last time is not opened.
//!
//! What a file adds to the sum is its live rows' digests. They follow from the file, which a table
//! format never writes to again, and from what the table's metadata says of reading it: which of
//! its rows are deleted, and where each column comes from. All of that is in the file's key
//! ([`KnownFiles::keys`]), so a sum kept under a key holds for as long as the key is the same. What
//! the files' statistics say plays no part: a delete leaves them as they were.

use std::sync::atomic::{AtomicUsize, Ordering};

use sha2::{Digest, Sha256};

use super::planned::{PlannedTable, ScanColumns};
use crate::context::RequestContext;
use crate::engine::{FileSum, FileSums, KnownSums, RowSum};
use crate::error::{EngineError, Result};
use crate::row_digest::native::Checksum;
use crate::row_digest::{arrow, DEFAULT_FLOAT_DIGITS, DIGEST, SPEC_VERSION};

/// Rows read at a time.
const BATCH: usize = 8192;

/// A [`PlannedTable`] whose metadata tells one data file from another without opening either.
pub(crate) trait KnownFiles: PlannedTable {
    /// The id the table's metadata gives it, when it gives one.
    fn id(&self) -> Option<&str>;

    /// What is in the table and is in none of the files the plan reads, when something is.
    fn unread(&self) -> Option<String>;

    /// Each data file's key, in the plan's order, begun with `all`: everything that
    /// [`PlannedTable::read_file`] goes by for the file's rows, and `all` for what is the same for
    /// each of them.
    fn keys(&self, all: Key) -> Vec<Key>;
}

/// A digest of parts, each with its length before it: two are the same only where every part is.
#[derive(Clone, Default)]
pub(crate) struct Key(Sha256);

impl Key {
    pub(crate) fn with(mut self, part: impl AsRef<[u8]>) -> Key {
        let part = part.as_ref();
        self.0.update((part.len() as u64).to_le_bytes());
        self.0.update(part);
        self
    }

    pub(crate) fn hex(self) -> String {
        let bytes = self.0.finalize();
        bytes.iter().map(|b| format!("{b:02x}")).collect()
    }
}

/// The checksum of `table`'s rows by its files, over `only` those columns when any is named, without
/// opening a file `known` has the sum of.
pub(super) fn sums<T: KnownFiles>(
    ctx: &RequestContext,
    table: &T,
    only: &[String],
    known: &KnownSums,
) -> Result<FileSums> {
    if let Some((was, is)) = (known.table.as_deref().zip(table.id())).filter(|(was, is)| was != is)
    {
        return Err(EngineError::Other(format!(
            "the sums that are known are of the table {}, and this one is {}: give each table a \
             state of its own",
            crate::diff::visible(was),
            crate::diff::visible(is)
        )));
    }
    if let Some(unread) = table.unread() {
        return Err(EngineError::Other(format!(
            "{unread}: the sum of the others is not the table's checksum"
        )));
    }
    let schema = table.schema();
    let indices = only
        .iter()
        .map(|name| {
            schema.index_of(name).map_err(|_| {
                let names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
                EngineError::Other(format!(
                    "the table has no column {name:?}: its columns are {}",
                    names.join(", ")
                ))
            })
        })
        .collect::<Result<Vec<usize>>>()?;
    let scan = ScanColumns::of(schema, (!only.is_empty()).then_some(&indices))?;
    let columns = arrow::columns(&scan.schema, DEFAULT_FLOAT_DIGITS)
        .map_err(|e| EngineError::Other(format!("{e}; `--columns` digests the ones it names")))?;

    // A later Lakeleto may read a file otherwise, where this one is wrong.
    let mut all = Key::default()
        .with(env!("CARGO_PKG_VERSION"))
        .with(SPEC_VERSION)
        .with(DIGEST)
        .with(DEFAULT_FLOAT_DIGITS.to_string())
        .with(table.id().unwrap_or_default())
        .with(columns.len().to_string());
    for column in &columns {
        all = all.with(&column.name).with(column.compare.to_string());
    }
    let mut files: Vec<FileSum> = (table.keys(all).into_iter())
        .map(|key| {
            let key = key.hex();
            let sum = known.files.get(&key).copied();
            FileSum {
                key,
                read: sum.is_none(),
                sum: sum.unwrap_or_default(),
            }
        })
        .collect();

    let to_read: Vec<usize> = (0..files.len()).filter(|&i| files[i].read).collect();
    let one = |i: usize| -> Result<RowSum> {
        let mut sum = Checksum::default();
        table.read_file(ctx, i, BATCH, &scan, &mut |batch| {
            ctx.check()?;
            arrow::add(&mut sum, &batch, &columns)
                .map_err(|e| EngineError::Other(e.to_string()))?;
            Ok(true)
        })?;
        Ok(RowSum {
            rows: sum.row_count,
            sum: sum.sum,
        })
    };
    let readers = std::thread::available_parallelism().map_or(1, |n| n.get());
    let next = AtomicUsize::new(0);
    let done = std::thread::scope(|scope| {
        let read = || {
            let mut sums = Vec::new();
            while let Some(&i) = to_read.get(next.fetch_add(1, Ordering::Relaxed)) {
                match one(i) {
                    Ok(sum) => sums.push((i, sum)),
                    Err(e) => {
                        next.store(to_read.len(), Ordering::Relaxed);
                        return Err((i, e));
                    }
                }
            }
            Ok(sums)
        };
        let readers: Vec<_> = (0..readers.min(to_read.len()))
            .map(|_| scope.spawn(read))
            .collect();
        let joined = |r: std::thread::ScopedJoinHandle<'_, _>| {
            r.join()
                .unwrap_or_else(|panic| std::panic::resume_unwind(panic))
        };
        readers.into_iter().map(joined).collect::<Vec<_>>()
    });
    let mut failed: Option<(usize, EngineError)> = None;
    for read in done {
        match read {
            Ok(sums) => sums.into_iter().for_each(|(i, sum)| files[i].sum = sum),
            // The first in the plan's order, whichever was read first.
            Err((i, e)) if failed.as_ref().is_none_or(|(first, _)| i < *first) => {
                failed = Some((i, e));
            }
            Err(_) => {}
        }
    }
    if let Some((_, e)) = failed {
        return Err(e);
    }
    Ok(FileSums {
        table: table.id().map(str::to_string),
        columns: columns
            .into_iter()
            .map(|c| (c.name, c.compare.to_string()))
            .collect(),
        files,
    })
}
