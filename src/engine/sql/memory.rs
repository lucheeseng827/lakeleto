//! How much memory one SQL query's operators may hold, and where they spill past it.
//!
//! DataFusion's sort, aggregate and join reserve what they buffer from the session's memory pool.
//! With no limit (DataFusion's default pool) a reservation never fails, so a sort never spills: an
//! `ORDER BY` over every row of a file holds every row. Each session here gets its own pool of
//! [`SqlMemory::limit`] bytes, so a sort or an aggregate that outgrows it writes runs to
//! [`SqlMemory::spill_dir`] and merges them back, and an operator that cannot spill (a hash
//! join's build side) fails the query as [`EngineError::TooLarge`] instead of taking the machine.
//!
//! The pool is per session, not per process: two queries never share one, so one slow reader
//! cannot starve another's sort. What a process holds at most is then the limit times the queries
//! it runs at once.
//!
//! What the pool does not count: the batches a scan decodes before an operator takes them, and what
//! a planned table's plan holds for the length of a query (an Iceberg table's deletes). The limit
//! bounds the operators, not the process.

use std::num::NonZeroUsize;
use std::path::PathBuf;
use std::sync::{Arc, RwLock};

use datafusion::execution::disk_manager::{DiskManagerBuilder, DiskManagerMode};
use datafusion::execution::memory_pool::{FairSpillPool, MemoryPool, TrackConsumersPool};
use datafusion::execution::runtime_env::{RuntimeEnv, RuntimeEnvBuilder};
use datafusion::prelude::SessionConfig;

use crate::error::{EngineError, Result};

/// The limit when the machine's memory cannot be read: what a laptop can give one query.
pub const FALLBACK_LIMIT: usize = 4 * 1024 * 1024 * 1024;

/// The least of the limit each partition of a query is given: a few decoded batches.
const PARTITION_SHARE: usize = 16 * 1024 * 1024;

/// DataFusion's own reservation for a sort's final merge, per partition: what it keeps back so the
/// merge can run after the sort has spilled. Lowered for a small limit ([`SqlMemory::config`]).
const SORT_MERGE_RESERVATION: usize = 10 * 1024 * 1024;

/// One SQL query's memory: how much its operators may hold, and where they spill.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SqlMemory {
    /// The most bytes one query's operators reserve at once. `None`: no limit, and nothing spills.
    pub limit: Option<usize>,
    /// The directory spills are written under. `None`: the system's temporary directory.
    pub spill_dir: Option<PathBuf>,
    /// The most bytes one query may have spilled at once. `None`: DataFusion's own, 100 GiB. Past
    /// it the query is refused as too large ([`or_out_of_memory`]) and its files are removed.
    pub spill_limit: Option<u64>,
}

impl Default for SqlMemory {
    /// Half the machine's memory (its cgroup limit in a container), or [`FALLBACK_LIMIT`] where it
    /// cannot be read; spills in the system's temporary directory.
    fn default() -> Self {
        SqlMemory {
            limit: Some(machine_memory().map_or(FALLBACK_LIMIT, |bytes| bytes / 2)),
            spill_dir: None,
            spill_limit: None,
        }
    }
}

static CONFIGURED: RwLock<Option<SqlMemory>> = RwLock::new(None);

/// Set what one SQL query may hold, for this process: the CLI's `--sql-memory` and `--spill-dir`.
pub fn set_sql_memory(memory: SqlMemory) {
    *CONFIGURED
        .write()
        .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(memory);
}

/// What one SQL query may hold — see [`set_sql_memory`] — or [`SqlMemory::default`].
pub fn sql_memory() -> SqlMemory {
    CONFIGURED
        .read()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .clone()
        .unwrap_or_default()
}

impl SqlMemory {
    /// `config`, run on no more partitions than the limit gives a working share each, and its
    /// sort's merge reservation no more than its share of the limit.
    ///
    /// The pool is split fairly between the operators that can spill, one per partition, and each
    /// has to hold at least the batch it is given before it can spill anything: a share smaller
    /// than a batch fails the query rather than spilling it. So a limit too small for every core
    /// to have [`PARTITION_SHARE`] runs on fewer partitions, down to one.
    ///
    /// Each partition of a sort also keeps [`SORT_MERGE_RESERVATION`] back for its merge, outside
    /// the share it spills from; under a small limit an eighth of the limit is split between them.
    pub(super) fn config(&self, mut config: SessionConfig) -> SessionConfig {
        if let Some(limit) = self.limit {
            let cores = config.target_partitions().max(1);
            let partitions = (limit / PARTITION_SHARE).clamp(1, cores);
            if partitions < cores {
                config = config.with_target_partitions(partitions);
            }
            let share = (limit / 8 / partitions).max(64 * 1024);
            config.options_mut().execution.sort_spill_reservation_bytes =
                share.min(SORT_MERGE_RESERVATION);
        }
        config
    }

    /// A runtime of the session's own: a pool of [`Self::limit`] bytes shared fairly between the
    /// operators that can spill, and spills of at most [`Self::spill_limit`] under
    /// [`Self::spill_dir`].
    pub(super) fn runtime(&self) -> Result<Arc<RuntimeEnv>> {
        let mut builder = RuntimeEnvBuilder::new();
        if let Some(limit) = self.limit {
            // The five largest reservations are named when one is refused, so the error says what
            // held the memory.
            let pool: Arc<dyn MemoryPool> = Arc::new(TrackConsumersPool::new(
                FairSpillPool::new(limit),
                NonZeroUsize::new(5).expect("5 is not zero"),
            ));
            builder = builder.with_memory_pool(pool);
        }
        if self.spill_dir.is_some() || self.spill_limit.is_some() {
            let mut disk = DiskManagerBuilder::default();
            if let Some(dir) = &self.spill_dir {
                // DataFusion makes its directory under this one at the first spill, so a missing
                // one would fail a query only once it outgrew the limit.
                if !dir.is_dir() {
                    return Err(EngineError::Query(format!(
                        "the spill directory {} is not a directory (--spill-dir, \
                         LAKELETO_SPILL_DIR)",
                        dir.display()
                    )));
                }
                disk = disk.with_mode(DiskManagerMode::Directories(vec![dir.clone()]));
            }
            if let Some(bytes) = self.spill_limit {
                disk = disk.with_max_temp_directory_size(bytes);
            }
            builder = builder.with_disk_manager_builder(disk);
        }
        builder.build_arc().map_err(|e| {
            EngineError::Query(format!(
                "could not set up the query's memory and spill directory: {e}"
            ))
        })
    }
}

/// `e`, as [`EngineError::TooLarge`] if the query was refused memory past its limit, or disk past
/// what one query may spill.
///
/// DataFusion reports both as `Resources exhausted: …`, naming the pool's size and the largest
/// reservations, or the spill quota ([`SqlMemory::spill_limit`]); the message is kept so the
/// reader sees them. More memory is the wrong advice for the second, so it is told apart.
///
/// The advice names the flag, not its environment variable: a server that runs queries for
/// others (the plane) has a flag of the same name and an environment variable of its own.
pub(super) fn or_out_of_memory(e: EngineError) -> EngineError {
    match e {
        EngineError::Query(msg)
            if msg.contains("Resources exhausted") && msg.contains("max_temp_directory_size") =>
        {
            EngineError::TooLarge(format!(
                "the query spilled more to disk than one query may. Filter or aggregate before \
                 what sorts or groups, so fewer rows reach it: {msg}"
            ))
        }
        EngineError::Query(msg) if msg.contains("Resources exhausted") => {
            EngineError::TooLarge(format!(
                "the query needs more memory than one query may hold (--sql-memory). Raise it, \
                 or filter or aggregate before what holds rows: {msg}"
            ))
        }
        e => e,
    }
}

/// The machine's memory as this process may use it: the smaller of its cgroup's limit and the
/// physical memory, on Linux; the physical memory on macOS. `None` where it cannot be read.
///
/// Public so a server that runs several queries at once can split it between them, as the
/// plane does, rather than give each the half [`SqlMemory::default`] gives one.
pub fn machine_memory() -> Option<usize> {
    #[cfg(target_os = "linux")]
    {
        let total = std::fs::read_to_string("/proc/meminfo")
            .ok()
            .and_then(|text| meminfo_total(&text));
        let cgroup = [
            "/sys/fs/cgroup/memory.max",
            "/sys/fs/cgroup/memory/memory.limit_in_bytes",
        ]
        .iter()
        .find_map(|path| std::fs::read_to_string(path).ok())
        .and_then(|text| text.trim().parse::<usize>().ok());
        match (total, cgroup) {
            (Some(total), Some(cgroup)) => Some(total.min(cgroup)),
            (total, cgroup) => total.or(cgroup),
        }
    }
    #[cfg(target_os = "macos")]
    {
        let mut bytes: u64 = 0;
        let mut size = std::mem::size_of::<u64>();
        // SAFETY: `hw.memsize` is a 64-bit integer, and `bytes` and `size` describe a buffer of
        // exactly that size; no new value is passed.
        let status = unsafe {
            libc::sysctlbyname(
                c"hw.memsize".as_ptr(),
                (&mut bytes as *mut u64).cast(),
                &mut size,
                std::ptr::null_mut(),
                0,
            )
        };
        (status == 0 && bytes > 0).then(|| usize::try_from(bytes).unwrap_or(usize::MAX))
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    {
        None
    }
}

/// `MemTotal` in `/proc/meminfo`'s text, in bytes.
#[cfg(any(target_os = "linux", test))]
fn meminfo_total(text: &str) -> Option<usize> {
    let line = text.lines().find(|line| line.starts_with("MemTotal:"))?;
    let kib: usize = line
        .trim_start_matches("MemTotal:")
        .trim()
        .trim_end_matches("kB")
        .trim()
        .parse()
        .ok()?;
    kib.checked_mul(1024)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn meminfo_total_reads_kib() {
        let text = "MemTotal:       16473296 kB\nMemFree:  1 kB\n";
        assert_eq!(meminfo_total(text), Some(16_473_296 * 1024));
        assert_eq!(meminfo_total("MemFree: 1 kB\n"), None);
    }

    #[test]
    fn the_default_is_bounded() {
        let limit = SqlMemory::default().limit.unwrap();
        assert!(limit >= 64 * 1024 * 1024, "{limit}");
    }

    #[test]
    fn a_small_limit_runs_on_fewer_partitions_with_a_smaller_merge_reservation() {
        let small = SqlMemory {
            limit: Some(16 * 1024 * 1024),
            spill_dir: None,
            spill_limit: None,
        };
        let config = small.config(SessionConfig::new().with_target_partitions(4));
        assert_eq!(config.target_partitions(), 1);
        assert_eq!(
            config.options().execution.sort_spill_reservation_bytes,
            2 * 1024 * 1024
        );
        let middling = SqlMemory {
            limit: Some(40 * 1024 * 1024),
            spill_dir: None,
            spill_limit: None,
        };
        let config = middling.config(SessionConfig::new().with_target_partitions(4));
        assert_eq!(config.target_partitions(), 2);
        assert_eq!(
            config.options().execution.sort_spill_reservation_bytes,
            40 * 1024 * 1024 / 8 / 2
        );
        let large = SqlMemory {
            limit: Some(8 * 1024 * 1024 * 1024),
            spill_dir: None,
            spill_limit: None,
        };
        let config = large.config(SessionConfig::new().with_target_partitions(4));
        assert_eq!(config.target_partitions(), 4);
        assert_eq!(
            config.options().execution.sort_spill_reservation_bytes,
            SORT_MERGE_RESERVATION
        );
    }

    #[test]
    fn only_a_refusal_of_memory_is_too_large() {
        let refused = EngineError::Query("Resources exhausted: Failed to allocate".into());
        assert!(
            matches!(or_out_of_memory(refused), EngineError::TooLarge(m) if m.contains("--sql-memory"))
        );
        let other = EngineError::Query("column x not found".into());
        assert!(matches!(or_out_of_memory(other), EngineError::Query(_)));
    }

    #[test]
    fn a_refusal_of_spill_disk_does_not_ask_for_more_memory() {
        // DataFusion 54's words, from `disk_manager.rs`.
        let refused = EngineError::Query(
            "Resources exhausted: The used disk space during the spilling process has exceeded \
             the allowable limit of 100.0 GB. Please try increasing the config: \
             `datafusion.runtime.max_temp_directory_size`."
                .into(),
        );
        match or_out_of_memory(refused) {
            EngineError::TooLarge(m) => {
                assert!(m.contains("spilled more to disk"), "{m}");
                assert!(!m.contains("--sql-memory"), "{m}");
            }
            other => panic!("expected TooLarge, got {other:?}"),
        }
    }
}
