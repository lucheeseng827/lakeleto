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

/// The least one query is given by default, however small the machine and however many queries
/// share it: below about this a query cannot hold the batch it spills from, and fails rather than
/// spilling.
pub const LEAST_LIMIT: usize = 16 * 1024 * 1024;

/// What one query may hold by default when `queries` may run at once: half of `machine` (the
/// machine's memory, or its cgroup's limit; [`FALLBACK_LIMIT`] where it cannot be read) split
/// between them, and at least [`LEAST_LIMIT`]. Half, not all: the other half is for what the pool
/// does not count (see the module) and for the process itself. Split, because each query has a
/// pool of its own: a server that ran four queries with half the machine each could hold twice it.
pub fn default_limit(machine: Option<usize>, queries: usize) -> usize {
    let half = machine.map_or(FALLBACK_LIMIT, |bytes| bytes / 2);
    (half / queries.max(1)).max(LEAST_LIMIT)
}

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
    /// What one query at a time may hold: [`SqlMemory::shared_by`] one.
    fn default() -> Self {
        SqlMemory::shared_by(1)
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
    /// The default for a process that runs `queries` at once: [`default_limit`] of this machine's
    /// memory (its cgroup limit in a container) each, spilling in the system's temporary
    /// directory.
    pub fn shared_by(queries: usize) -> SqlMemory {
        SqlMemory {
            limit: Some(default_limit(machine_memory(), queries)),
            spill_dir: None,
            spill_limit: None,
        }
    }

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

/// The machine's memory as this process may use it: the smaller of its cgroup's limit (its own
/// cgroup's, or a tighter one above it: [`cgroup_limit`]) and the physical memory, on Linux; the
/// physical memory on macOS. `None` where it cannot be read.
///
/// Public so a server that runs several queries at once can split it between them, as the
/// plane does, rather than give each the half [`SqlMemory::default`] gives one.
pub fn machine_memory() -> Option<usize> {
    #[cfg(target_os = "linux")]
    {
        let total = std::fs::read_to_string("/proc/meminfo")
            .ok()
            .and_then(|text| meminfo_total(&text));
        let own = std::fs::read_to_string("/proc/self/cgroup").unwrap_or_default();
        let mounts = std::fs::read_to_string("/proc/self/mountinfo").unwrap_or_default();
        let cgroup = cgroup_limit(std::path::Path::new("/sys/fs/cgroup"), &own, &mounts);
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

/// The memory limit this process is held to, from the cgroup filesystem mounted at `mount`
/// (`/sys/fs/cgroup`): the smallest of the limits on its own cgroup and each one above it, as the
/// kernel applies them. `own` is `/proc/self/cgroup`'s text, which names the process's cgroup:
/// `0::<path>` under cgroup v2, `<n>:<controllers>:<path>` for v1's memory controller. `mounts`
/// is `/proc/self/mountinfo`'s, which says which cgroup each mount shows at its root.
///
/// The mount's root is always read. In a container with a cgroup namespace of its own the process
/// is there, and that is its limit; so too in one given a mount of its own cgroup, the cgroup
/// `own` names being the mount's root. A cgroup below the root (systemd's `MemoryMax=`, a container
/// sharing the host's namespace, or a worker under a container's own cgroup) is read where the
/// mount shows it, as are those between it and the root. A limit of `max` (v2) is none; v1's
/// "none" is a number past any machine, which the physical memory then bounds.
#[cfg(any(target_os = "linux", test))]
fn cgroup_limit(mount: &std::path::Path, own: &str, mounts: &str) -> Option<usize> {
    use std::path::{Component, Path, PathBuf};

    // The cgroup a mount at `at` shows at its root: the last mount there of v2's hierarchy, or of
    // one with v1's memory controller, in mountinfo's `<id> <parent> <dev> <root> <mount point>
    // <options> [<tag>…] - <type> <source> <super options>`. Unlisted, it is the hierarchy's `/`.
    // (A path with a space or the like is written escaped, matches nothing and reads as `/`.)
    let shown = |at: &Path, v1: bool| -> String {
        mounts
            .lines()
            .filter_map(|line| {
                let (mount, fs) = line.split_once(" - ")?;
                let mut mount = mount.split(' ').skip(3);
                let (root, point) = (mount.next()?, mount.next()?);
                let mut fs = fs.split(' ');
                let (kind, options) = (fs.next()?, fs.nth(1).unwrap_or_default());
                let cgroup = if v1 {
                    kind == "cgroup" && options.split(',').any(|o| o == "memory")
                } else {
                    kind == "cgroup2"
                };
                (cgroup && Path::new(point) == at).then(|| root.to_string())
            })
            .next_back()
            .unwrap_or_else(|| "/".to_string())
    };

    // The folders from the process's cgroup up to the mount's root, the root included: `path`'s
    // part below the cgroup the mount shows. A path not plainly below it (a cgroup outside this
    // namespace shows as `/../…`; one outside the mount's own cgroup is not there) reads the root
    // alone.
    fn upwards(root: &Path, shown: &str, path: &str) -> Vec<PathBuf> {
        let parts: Option<Vec<_>> = Path::new(path).strip_prefix(shown).ok().and_then(|below| {
            below
                .components()
                .filter(|c| !matches!(c, Component::CurDir))
                .map(|c| match c {
                    Component::Normal(part) => Some(part),
                    _ => None,
                })
                .collect()
        });
        let mut at = root.to_path_buf();
        let mut folders = vec![at.clone()];
        for part in parts.unwrap_or_default() {
            at.push(part);
            folders.push(at.clone());
        }
        folders
    }

    let mut v2 = "/";
    let mut v1 = "/";
    for line in own.lines() {
        let mut fields = line.splitn(3, ':');
        let (Some(id), Some(controllers), Some(path)) =
            (fields.next(), fields.next(), fields.next())
        else {
            continue;
        };
        if id == "0" && controllers.is_empty() {
            v2 = path;
        } else if controllers.split(',').any(|c| c == "memory") {
            v1 = path;
        }
    }
    let v1_root = mount.join("memory");
    upwards(mount, &shown(mount, false), v2)
        .into_iter()
        .map(|folder| folder.join("memory.max"))
        .chain(
            upwards(&v1_root, &shown(&v1_root, true), v1)
                .into_iter()
                .map(|folder| folder.join("memory.limit_in_bytes")),
        )
        .filter_map(|file| std::fs::read_to_string(file).ok())
        .filter_map(|text| text.trim().parse::<usize>().ok())
        .min()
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

    /// Half the machine, split between the queries that may run at once, and never less than a
    /// query needs to spill.
    #[test]
    fn the_default_is_half_the_machine_split_between_its_queries() {
        const GIB: usize = 1 << 30;
        assert_eq!(default_limit(Some(16 * GIB), 1), 8 * GIB);
        assert_eq!(default_limit(Some(16 * GIB), 4), 2 * GIB);
        assert_eq!(default_limit(None, 1), FALLBACK_LIMIT);
        assert_eq!(default_limit(None, 4), FALLBACK_LIMIT / 4);
        assert_eq!(default_limit(Some(64 << 20), 4), LEAST_LIMIT);
        assert_eq!(default_limit(Some(16 * GIB), 0), 8 * GIB, "none is one");
        assert_eq!(SqlMemory::default(), SqlMemory::shared_by(1));
    }

    #[test]
    fn meminfo_total_reads_kib() {
        let text = "MemTotal:       16473296 kB\nMemFree:  1 kB\n";
        assert_eq!(meminfo_total(text), Some(16_473_296 * 1024));
        assert_eq!(meminfo_total("MemFree: 1 kB\n"), None);
    }

    /// A cgroup filesystem under `dir`: each `(path, file, limit)` written, its folders made.
    fn cgroups(dir: &std::path::Path, files: &[(&str, &str, &str)]) {
        for (path, file, limit) in files {
            let at = dir.join(path.trim_start_matches('/'));
            std::fs::create_dir_all(&at).unwrap();
            std::fs::write(at.join(file), format!("{limit}\n")).unwrap();
        }
    }

    const GIB: usize = 1024 * 1024 * 1024;

    /// A service given a limit of its own (systemd's `MemoryMax=`, or a container sharing the
    /// host's cgroup namespace) is held to it, not to the root's `max`, which would leave it the
    /// host's memory and a pool it is killed before it fills.
    #[test]
    fn the_limit_is_the_cgroup_the_process_is_in() {
        let dir = tempfile::tempdir().unwrap();
        cgroups(
            dir.path(),
            &[
                ("/", "memory.max", "max"),
                ("/system.slice", "memory.max", "max"),
                ("/system.slice/lake.service", "memory.max", "1073741824"),
            ],
        );
        let own = "0::/system.slice/lake.service\n";
        assert_eq!(cgroup_limit(dir.path(), own, ""), Some(GIB));
    }

    /// Limits nest: a folder above the process's that is tighter is the one that holds.
    #[test]
    fn a_tighter_limit_above_the_process_holds() {
        let dir = tempfile::tempdir().unwrap();
        cgroups(
            dir.path(),
            &[
                ("/", "memory.max", "max"),
                ("/batch", "memory.max", "536870912"),
                ("/batch/lake", "memory.max", "max"),
            ],
        );
        assert_eq!(
            cgroup_limit(dir.path(), "0::/batch/lake\n", ""),
            Some(GIB / 2)
        );
    }

    /// In a container with a cgroup namespace of its own, the process's cgroup is the mount's
    /// root, and its limit is there.
    #[test]
    fn a_containers_limit_is_at_the_root() {
        let dir = tempfile::tempdir().unwrap();
        cgroups(dir.path(), &[("/", "memory.max", "2147483648")]);
        assert_eq!(cgroup_limit(dir.path(), "0::/\n", ""), Some(2 * GIB));
    }

    /// cgroup v1: the memory controller's own line and folder. A container without a namespace
    /// names its host path, which its mount does not show: the root it does show is its limit.
    #[test]
    fn cgroup_v1_reads_the_memory_controllers_folder() {
        let dir = tempfile::tempdir().unwrap();
        cgroups(
            dir.path(),
            &[
                ("/memory", "memory.limit_in_bytes", "9223372036854771712"),
                ("/memory/user.slice", "memory.limit_in_bytes", "268435456"),
            ],
        );
        let own = "12:pids:/user.slice\n4:cpu,memory:/user.slice\n";
        assert_eq!(cgroup_limit(dir.path(), own, ""), Some(GIB / 4));

        let dir = tempfile::tempdir().unwrap();
        cgroups(
            dir.path(),
            &[("/memory", "memory.limit_in_bytes", "536870912")],
        );
        let own = "9:memory:/docker/0123abcd\n";
        assert_eq!(cgroup_limit(dir.path(), own, ""), Some(GIB / 2));
    }

    /// `mountinfo` lines for a cgroup filesystem showing the hierarchy from `root`: v2's mounted at
    /// `dir`, v1's memory controller at `dir/memory`.
    fn mounted(dir: &std::path::Path, root: &str) -> String {
        let at = dir.display();
        format!(
            "30 24 0:26 {root} {at} rw,nosuid - cgroup2 cgroup2 rw\n\
             31 24 0:27 {root} {at}/memory rw,nosuid - cgroup cgroup rw,memory\n"
        )
    }

    /// A container sharing the host's hierarchy can be given a mount of its own cgroup only
    /// (`/docker/id` at `/sys/fs/cgroup`) while `/proc/self/cgroup` names the host's path. A
    /// cgroup below it is found under the mount by the path past the mount's root, so a worker's
    /// tighter limit is not missed for the container's.
    #[test]
    fn a_mount_of_a_cgroup_below_the_root_is_read_from_its_own_root() {
        let dir = tempfile::tempdir().unwrap();
        cgroups(
            dir.path(),
            &[
                ("/", "memory.max", "8589934592"),
                ("/worker", "memory.max", "1073741824"),
            ],
        );
        let mounts = mounted(dir.path(), "/docker/id");
        let own = "0::/docker/id/worker\n";
        assert_eq!(cgroup_limit(dir.path(), own, &mounts), Some(GIB));
        // The mount's own cgroup is its root.
        assert_eq!(
            cgroup_limit(dir.path(), "0::/docker/id\n", &mounts),
            Some(8 * GIB)
        );
        // A cgroup the mount does not show reads the root alone.
        cgroups(dir.path(), &[("/other", "memory.max", "1024")]);
        assert_eq!(
            cgroup_limit(dir.path(), "0::/other\n", &mounts),
            Some(8 * GIB)
        );

        let dir = tempfile::tempdir().unwrap();
        cgroups(
            dir.path(),
            &[
                ("/memory", "memory.limit_in_bytes", "8589934592"),
                ("/memory/worker", "memory.limit_in_bytes", "536870912"),
            ],
        );
        let mounts = mounted(dir.path(), "/docker/id");
        let own = "9:memory:/docker/id/worker\n";
        assert_eq!(cgroup_limit(dir.path(), own, &mounts), Some(GIB / 2));
    }

    /// No limit anywhere is no limit; a path that climbs above the namespace reads the root only.
    #[test]
    fn no_limit_is_none_and_a_climbing_path_reads_the_root() {
        let dir = tempfile::tempdir().unwrap();
        cgroups(
            dir.path(),
            &[("/", "memory.max", "max"), ("/a", "memory.max", "max")],
        );
        assert_eq!(cgroup_limit(dir.path(), "0::/a\n", ""), None);
        assert_eq!(cgroup_limit(dir.path(), "", ""), None);

        cgroups(
            dir.path(),
            &[
                ("/", "memory.max", "4294967296"),
                ("/b", "memory.max", "1024"),
            ],
        );
        assert_eq!(cgroup_limit(dir.path(), "0::/../b\n", ""), Some(4 * GIB));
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
