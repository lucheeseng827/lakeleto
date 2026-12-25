//! `--root`: confining what a server reads to one directory.
//!
//! `lakeleto serve` and `lakeleto mcp` both take `--root`, and both refuse the same things with
//! the same checks, so the rule lives here once. A path is checked twice: [`entry`] before it is
//! resolved, so an out-of-root path never reaches the filesystem probes that classify it, and
//! [`members`] after, for the files a table reads besides the one it was named by.
//!
//! The root is expected canonical (the CLI canonicalizes `--root` at startup), since every check
//! compares it with canonicalized paths.

use std::path::Path;

use crate::error::{EngineError, Result};
use crate::source::{Format, Source};

/// The uniform "outside `--root`" refusal. The message is deliberately the same whether the path
/// is out-of-root, non-existent, or unreadable, so a caller can't use the server as an
/// existence/type oracle over the filesystem outside the root.
pub fn out_of_root() -> EngineError {
    EngineError::Forbidden("path is outside the server root (--root)".to_string())
}

/// Is `path` a reference rather than a local path: an object-store, database or catalog URI?
/// `--root` is local-filesystem only, so [`entry`] refuses every one of them under a root.
pub fn is_reference(path: &str) -> bool {
    crate::source::is_object_uri(path)
        || crate::source::is_database_uri(path)
        || crate::catalog::is_catalog_uri(path)
}

/// A requested `path` as a server confined to `root` reads it: a relative path is the root's, so a
/// client names `sales/orders.parquet` wherever the server was started. An absolute path, a
/// reference (for [`entry`] to refuse), or any path when there is no root, is as given.
pub fn locate(root: Option<&Path>, path: &str) -> String {
    match root {
        Some(root) if !is_reference(path) && Path::new(path).is_relative() => {
            root.join(path).to_string_lossy().into_owned()
        }
        _ => path.to_string(),
    }
}

/// `path`, read under `root`, named as a client names it back: relative to the root, `.` for the
/// root itself, so what a server shows never says where on its machine the root is. [`locate`]
/// takes the name back. Named as written when the path is under the root as written, so a link in
/// a folder keeps its own name; otherwise (the root reached through a link to it, or `..` in the
/// way) from the nearest folder above it that resolves, and the rest as written, since a member of
/// an archive is no file on disk. `None` when it can't be named under the root, which [`entry`]
/// has already refused for any path a server was asked for.
pub fn named(root: &Path, path: &Path) -> Option<std::path::PathBuf> {
    use std::path::Component;
    let plain = |rel: &Path| rel.components().all(|c| matches!(c, Component::Normal(_)));
    let rel = match path.strip_prefix(root) {
        Ok(rel) if plain(rel) => rel.to_path_buf(),
        _ => {
            let mut rest = Vec::new();
            let mut at = path;
            loop {
                if let Ok(real) = std::fs::canonicalize(at) {
                    let mut rel = real.strip_prefix(root).ok()?.to_path_buf();
                    rel.extend(rest.iter().rev());
                    break rel;
                }
                rest.push(at.file_name()?.to_os_string());
                at = at.parent()?;
            }
        }
    };
    Some(if rel.as_os_str().is_empty() {
        std::path::PathBuf::from(".")
    } else {
        rel
    })
}

/// A name [`named`] gave, as it is sent: its parts joined by `/` whatever the server's system,
/// so a client reads `sub/a.csv` from a server on Windows as from one on Linux, and can send it
/// back to either.
pub fn wire_name(name: &Path) -> String {
    name.iter()
        .map(|part| part.to_string_lossy())
        .collect::<Vec<_>>()
        .join("/")
}

/// `listing`, of a folder read under `root`, with the folder, its parent and its entries
/// [`named`] from the root, and no parent for the root itself: what is above it can't be read.
/// As listed when there is no root.
pub fn named_listing(
    mut listing: crate::source::DirListing,
    root: Option<&Path>,
) -> crate::source::DirListing {
    let Some(root) = root else { return listing };
    let asked = std::path::PathBuf::from(&listing.dir);
    let Some(dir) = named(root, &asked) else {
        return listing;
    };
    let top = dir == Path::new(".");
    for entry in &mut listing.entries {
        // An entry is in the folder listed, as the listing named that; one that isn't (none is
        // today) is named on its own.
        let name = match Path::new(&entry.path).strip_prefix(&asked) {
            Ok(rest) if top => Some(rest.to_path_buf()),
            Ok(rest) => Some(dir.join(rest)),
            Err(_) => named(root, Path::new(&entry.path)),
        };
        if let Some(name) = name {
            entry.path = wire_name(&name);
        }
    }
    listing.parent = (!top).then(|| match dir.parent() {
        Some(up) if !up.as_os_str().is_empty() => wire_name(up),
        _ => ".".to_string(),
    });
    listing.dir = wire_name(&dir);
    listing
}

/// **Pre-resolve** confinement of a requested path to `root`: refuses object-store URIs and
/// anything anchored outside the root *before* [`Source::resolve`]/`detect` touches the
/// filesystem — so an out-of-root path can't be used as an existence/type/readability oracle (via
/// `detect`'s `is_dir`/`read_dir`/`sniff_magic`), nor trigger a recursive-`read_dir` DoS. A
/// missing leaf *inside* the root is allowed through so the reader still returns a normal 404;
/// one named through `..` from what is not there is not, since a reader may resolve that as text and
/// find a file outside.
/// No-op when no root is configured (the default "point at any file" behaviour).
pub fn entry(root: Option<&Path>, path: &str) -> Result<()> {
    let Some(root) = root else { return Ok(()) };
    // --root is local-filesystem only: no object-store, database or catalog references, refused
    // here before anything reaches the network. (A URI read as a path would almost always be
    // refused by the walk below too, having no ancestor that exists; this doesn't rely on it.)
    if is_reference(path) {
        return Err(out_of_root());
    }
    // `<mart>@latest` is read from `<mart>`: its marker and records are read to resolve it, so
    // that is confined too, before any of them is (a symlinked `<mart>` included), and the
    // refusal is the same whatever is or isn't there. And the name as given: a link may have it.
    if let Some(mart) = path.strip_suffix(crate::mart::LATEST) {
        under(root, Path::new(mart))?;
    }
    under(root, Path::new(path))
}

/// Refuse `path` unless it is under `root`, or would be if it were there.
fn under(root: &Path, path: &Path) -> Result<()> {
    // Walk up to the nearest existing ancestor and canonicalize it (symlinks resolved). If that
    // lies under the root the request is in-root (a missing leaf 404s later); otherwise — or when
    // nothing along the path exists — it's refused with the same error, leaking nothing.
    // Written plainly first: `link.csv/.` is there no more than `link.csv/x` is, and its parent is
    // that of `link.csv`, which would then not be looked at.
    let path: std::path::PathBuf = path.components().collect();
    let mut cur = path.as_path();
    loop {
        if let Ok(canon) = std::fs::canonicalize(cur) {
            return if canon.starts_with(root) {
                Ok(())
            } else {
                Err(out_of_root())
            };
        }
        // A link to nothing: refused as one to a file outside is, or it would tell that none is there.
        if std::fs::symlink_metadata(cur).is_ok() {
            return Err(out_of_root());
        }
        match (cur.file_name(), cur.parent()) {
            (Some(_), Some(p)) if !p.as_os_str().is_empty() => cur = p,
            // `..`, or the end of the path.
            _ => return Err(out_of_root()),
        }
    }
}

/// Confine every file the engine will actually **read** for `source` to `root`. The entry path
/// is already gated by [`entry`], but a directory dataset reads every member `.parquet`
/// (a symlink escaping the root is caught here by canonicalizing each), and a table format reads
/// whatever paths its own metadata names — Iceberg's manifest list, manifests, delete files and
/// absolute data-file paths, or Delta's `add.path` entries — any of which can point outside the
/// table dir. No-op without a root.
///
/// Note the shape of this guard: it is a per-format traversal whitelist, not a generic filesystem
/// sandbox. Each arm has to know, format by format, every file its reader will subsequently open —
/// so a new readable format needs an arm here, and its absence is a confinement hole rather than a
/// missing feature.
pub fn members(root: Option<&Path>, source: &Source) -> Result<()> {
    let Some(root) = root else { return Ok(()) };
    match source.format {
        Format::Parquet if source.path.is_dir() => {
            crate::source::list_parquet_files_within(root, &source.path)?;
        }
        #[cfg(feature = "iceberg")]
        Format::Iceberg => {
            // Re-plan with the root so every path the reader will open (manifests + delete files
            // + data files) is validated *before* it is read — gating metadata too, not just data.
            crate::iceberg::plan_with_root(&source.path, Some(root))?;
        }
        #[cfg(feature = "delta")]
        Format::Delta => {
            // Same reasoning as Iceberg, and just as necessary: a Delta `add.path` may be absolute
            // or relative-with-`..`, so the log can name data files anywhere on the filesystem.
            // The planner memoizes, so this replay and the engine's own share one pass over the log.
            crate::engine::delta::plan_with_root(&source.path, Some(root))?;
        }
        // A directory of files that DataFusion lists itself, and opens by path, following links.
        _ if source.path.is_dir() => everything(root, &source.path)?,
        // A single file. [`entry`] checked the path it was asked for, which is this one but for a
        // mart's `<mart>@latest`: that resolves to a version file, reached through whatever
        // symlink the mart's directory is, and checked here like any member. One that is not there
        // is reported here, and no reader is asked to look for it: DataFusion takes a name that no
        // file has for a pattern, which may match a link.
        _ => {
            resolved(root, &source.path)?;
        }
    }
    Ok(())
}

/// `path` with every link on it resolved, which is to be under `root`: what a reader that opens files
/// by path is given in its place, so that it reads what was checked. A file that is not there is that
/// `io` error; a link to nothing is refused uniformly, so where it points is not told.
pub fn resolved(root: &Path, path: &Path) -> Result<std::path::PathBuf> {
    match std::fs::canonicalize(path) {
        Ok(real) if real.starts_with(root) => Ok(real),
        Ok(_) => Err(out_of_root()),
        // Not there at all: no link to follow, and nothing outside the root told. The error is the
        // second look's: macOS gives `EINVAL` for a link taken away as it was being resolved, and
        // a caller that passes over what is gone looks for `NotFound`.
        Err(_) => match std::fs::symlink_metadata(path) {
            Err(gone) => Err(gone.into()),
            Ok(_) => Err(out_of_root()),
        },
    }
}

/// Refuse the mart at `dir` where its marker, a promotion record or a withdrawal is a link that leads
/// out of `root`: what they say is in the answer. A version is checked as it is read.
pub fn mart(root: Option<&Path>, dir: &Path) -> Result<()> {
    let Some(root) = root else { return Ok(()) };
    for entry in std::fs::read_dir(resolved(root, dir)?)? {
        let entry = entry?;
        let name = entry.file_name();
        let checked = if name == crate::mart::RECORDS {
            everything(root, &entry.path())
        } else if !name.to_string_lossy().ends_with(".parquet")
            && entry.file_type().is_ok_and(|kind| kind.is_symlink())
        {
            resolved(root, &entry.path()).map(drop)
        } else {
            continue;
        };
        match checked {
            // Taken away since it was listed.
            Err(EngineError::Io(e)) if e.kind() == std::io::ErrorKind::NotFound => {}
            checked => checked?,
        }
    }
    Ok(())
}

/// Refuse a directory in which anything leads out of `root`, at any depth. Only a link can: what else
/// is in a directory under the root is under it too, and is not looked at one by one.
pub(crate) fn everything(root: &Path, dir: &Path) -> Result<()> {
    let mut todo = vec![resolved(root, dir)?];
    let mut seen = std::collections::HashSet::from([todo[0].clone()]);
    while let Some(dir) = todo.pop() {
        let entries = match std::fs::read_dir(&dir) {
            Ok(entries) => entries,
            // Taken away since it was listed, as a directory being written to has it.
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            Err(e) => return Err(e.into()),
        };
        for entry in entries {
            let entry = entry?;
            let real = match entry.file_type() {
                Ok(kind) if kind.is_symlink() => match resolved(root, &entry.path()) {
                    Err(EngineError::Io(e)) if e.kind() == std::io::ErrorKind::NotFound => continue,
                    real => real?,
                },
                Ok(kind) if kind.is_dir() => entry.path(),
                _ => continue,
            };
            // Once, or a link to a directory above it would have no end.
            if real.is_dir() && seen.insert(real.clone()) {
                todo.push(real);
            }
        }
    }
    Ok(())
}

/// Open the file at `path`, a member a directory read reaches, confined to `root`: the check is
/// made as the file is opened, not only when its directory was listed ([`members`]), so a link put
/// in a member's place since is not followed out of the root. No check without a root.
///
/// - The path is resolved, links and all, and must lie under `root`: the uniform refusal if not.
///   The resolved path is what is opened, so a link put in a member's place since is not followed.
/// - On Linux 5.6 and later the kernel resolves it again, beneath `root` (`openat2`), refusing a
///   link anywhere on the way ([`beneath`]): a member, or a directory on the way, swapped for a
///   link since it resolved is refused uniformly, and nothing outside the root is opened or has its
///   type told. What it locates is confirmed under `root` by its own path before its type is looked
///   at, so a file found through the root itself swapped for a link is refused the same way.
/// - Where `openat2` is not offered (an older kernel, or a sandbox that refuses it), and on macOS,
///   the resolved path is opened without following a link in its last place (`O_NOFOLLOW`): a
///   member swapped for a link since is refused uniformly. On macOS 11 and later that open refuses
///   a link anywhere on the way too (`O_NOFOLLOW_ANY`). The check of its type before it is opened
///   still follows a directory on the way swapped for a link in that instant, so what it leads to
///   outside the root has its type told: a pipe or a device there is not a regular file. A regular
///   file there is opened, but for that open on macOS 11 and later, which refuses it uniformly. On
///   Windows the resolved path is opened as it is.
/// - On Linux and macOS, the opened file's own path (`/proc/self/fd`, `F_GETPATH`) is checked
///   under `root` too, so a file opened outside it by that path is refused, unread. Where that path
///   cannot be read back, the file is refused, naming how it is read back: the check fails closed.
///   On Windows a file reached through a directory swapped in that instant is read.
/// - A member that is not there (gone since its directory was listed) is that `io` error, which a
///   caller may report as it reports any unreadable file. A link that resolves to nothing is
///   refused uniformly: where it points is not told.
///
/// With a root or without, a member must be a regular file: a pipe, a device or a socket named
/// `*.parquet` is an `io` error. That is checked before the file is opened, so none is opened, as
/// opening a device can have effects (a tape rewinds, a watchdog starts). With `openat2` it is
/// checked on the file the kernel located, once that is confirmed under the root, and that file is
/// the one then opened. Otherwise it is checked on the path and again on what was opened, for one
/// swapped in between, and that open does not wait (`O_NONBLOCK`) or take a terminal as this
/// process's own (`O_NOCTTY`). Under a root the type is
/// checked after the root is, so what lies outside it is not told, but for the directory swapped
/// in that instant where `openat2` is not offered.
pub fn open(root: Option<&Path>, path: &Path) -> Result<std::fs::File> {
    let Some(root) = root else {
        // A link is followed, as the reader asks.
        regular_before(path, std::fs::metadata(path))?;
        let file = open_without_waiting(path, false)?;
        regular(&file, path)?;
        return Ok(file);
    };
    open_resolved(root, &resolved(root, path)?, path)
}

/// Open `real`, the canonical path of `path`, found under `root`. On Linux the kernel resolves it
/// beneath the root ([`beneath`]), so nothing swapped in on the way since it resolved is followed
/// out. Where it cannot, and on macOS, the type is checked on the path, then the file opened
/// without following a link in its last place (on macOS 11 and later, anywhere on the way): a
/// directory on the way swapped for a link between the two can lead that open out of the root,
/// where the check after it refuses what was opened.
fn open_resolved(root: &Path, real: &Path, path: &Path) -> Result<std::fs::File> {
    #[cfg(target_os = "linux")]
    if let Some(opened) = beneath(root, real, path) {
        return opened;
    }
    by_path(root, real, path)
}

/// Open `real` (canonical, under `root`) by its path, where the kernel cannot resolve it beneath
/// the root: its type checked first without following a link in its last place, then opened that
/// way ([`open_without_waiting`]), then on Linux and macOS confirmed under the root by its own path
/// ([`opened_within`]), then its type checked again.
fn by_path(root: &Path, real: &Path, path: &Path) -> Result<std::fs::File> {
    regular_before(path, std::fs::symlink_metadata(real))?;
    let file = open_without_waiting(real, true)?;
    opened_within(root, &file)?;
    regular(&file, path)?;
    Ok(file)
}

/// Open `real` (canonical, under `root`) for reading by having the kernel resolve it beneath the
/// root (`openat2`, Linux 5.6), refusing a link anywhere on the way (`RESOLVE_NO_SYMLINKS`) and
/// any step out of it (`RESOLVE_BENEATH`): the path is canonical, so a link on it is one swapped in
/// since it resolved, and is refused uniformly. It is first only located (`O_PATH`), which opens
/// nothing (no device's open runs) and reads nothing. Its own path is read back from
/// `/proc/self/fd` and checked under the root first ([`within`]: where it cannot be read back, the
/// file is refused), so a file found beneath the root's path swapped for a link since it was
/// canonicalized (which takes write access above the root) is refused uniformly, whatever it is.
/// Its type is then checked on what was located: what is not a regular file is refused, unopened.
/// It is then opened for reading through that same `/proc/self/fd` entry, so the same
/// file is opened, not whatever has its name by then; that open's own error (a file this process
/// may not read: `EACCES`, which locating it did not need) is its `io` error, as an open by path
/// gives it.
///
/// `None` where the kernel, or a sandbox in front of it, does not offer `openat2` (`ENOSYS`, or
/// `EPERM` from a seccomp filter): the caller checks and opens by path instead. The root is held
/// for the call (`O_PATH | O_DIRECTORY`) first, and a root that cannot be held is this file's own
/// `io` error ([`beneath_dir`]), not a reason to open it by path.
#[cfg(target_os = "linux")]
fn beneath(root: &Path, real: &Path, path: &Path) -> Option<Result<std::fs::File>> {
    use std::os::unix::fs::OpenOptionsExt;
    let dir = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_PATH | libc::O_DIRECTORY)
        .open(root);
    beneath_dir(dir, root, real, path)
}

/// [`beneath`] with the root held, or the error holding it, which is the file's own `io` error
/// whatever it is: only `openat2`'s own error can say that the call is not offered
/// ([`beneath_failed`]).
#[cfg(target_os = "linux")]
fn beneath_dir(
    dir: std::io::Result<std::fs::File>,
    root: &Path,
    real: &Path,
    path: &Path,
) -> Option<Result<std::fs::File>> {
    use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
    use std::os::unix::ffi::OsStrExt;
    use std::os::unix::fs::OpenOptionsExt;
    let dir = match dir {
        Ok(dir) => dir,
        Err(e) => return Some(Err(e.into())),
    };
    let located = (|| {
        let rel = real.strip_prefix(root).unwrap_or(real);
        let rel = if rel.as_os_str().is_empty() {
            Path::new(".")
        } else {
            rel
        };
        let rel = std::ffi::CString::new(rel.as_os_str().as_bytes())
            .map_err(|_| std::io::Error::from_raw_os_error(libc::EINVAL))?;
        // SAFETY: `open_how` is plain integers; all-zero is a valid value, set field by field.
        let mut how: libc::open_how = unsafe { std::mem::zeroed() };
        how.flags = (libc::O_PATH | libc::O_CLOEXEC) as u64;
        how.resolve = libc::RESOLVE_BENEATH | libc::RESOLVE_NO_SYMLINKS;
        // SAFETY: `dir` is open, `rel` is NUL-terminated, and `how` is an `open_how` of the size
        // passed; all outlive the call.
        let fd = unsafe {
            libc::syscall(
                libc::SYS_openat2,
                dir.as_raw_fd(),
                rel.as_ptr(),
                &how as *const libc::open_how,
                std::mem::size_of::<libc::open_how>(),
            )
        };
        if fd < 0 {
            return Err(std::io::Error::last_os_error());
        }
        // SAFETY: the call returned a new descriptor, owned from here on.
        Ok(unsafe { OwnedFd::from_raw_fd(fd as i32) })
    })();
    let located = match located {
        Ok(located) => located,
        Err(e) => return beneath_failed(e).map(Err),
    };
    Some((|| {
        let located = std::fs::File::from(located);
        // Under the root before its type is looked at: the root was held by its path, so one
        // swapped for a link since leads this lookup outside it, and what is there is not told.
        within(root, read_back(&located))?;
        if !located.metadata()?.is_file() {
            return Err(not_regular(path));
        }
        let own = format!("/proc/self/fd/{}", located.as_raw_fd());
        Ok(std::fs::OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NONBLOCK | libc::O_NOCTTY)
            .open(&own)?)
    })())
}

/// What a failed `openat2` in [`beneath`] means: `None` where it is not offered, so the caller
/// opens by path; the uniform refusal for a link on the way (`ELOOP`) or a step out of the root
/// (`EXDEV`); anything else is its own `io` error: a file gone since it was listed (`ENOENT`), or
/// `EAGAIN`. The kernel gives `EAGAIN` beneath a root for a `..` on the way raced by a rename or
/// mount, and with `RESOLVE_CACHED`; the path given, the canonical path's part under the root, has
/// no `..`, and that flag is not asked, so an `EAGAIN` here is the filesystem's own (a FUSE
/// daemon's, say), told as it is rather than as a path outside the root.
#[cfg(target_os = "linux")]
fn beneath_failed(e: std::io::Error) -> Option<EngineError> {
    match e.raw_os_error() {
        Some(libc::ENOSYS | libc::EPERM) => None,
        Some(libc::ELOOP | libc::EXDEV) => Some(out_of_root()),
        _ => Some(e.into()),
    }
}

/// Open `path` for reading without waiting on it, so a pipe in a file's place returns at once
/// rather than holding its reader until something writes to it. With `no_link`, a link in its last
/// place is not followed but refused uniformly, as one swapped in after the path was resolved. On
/// macOS 11 and later, so is a link anywhere on the way ([`no_link_flag`]): the path is canonical,
/// so a directory on it that is a link now was swapped for one since, and what it leads to is not
/// opened.
///
/// `O_NONBLOCK` stays set on the file. It changes nothing for a regular file, whose reads never
/// wait, and [`regular`] refuses anything else. `O_NOCTTY`: a terminal swapped in after the check
/// before the open does not become this process's controlling terminal.
#[cfg(unix)]
fn open_without_waiting(path: &Path, no_link: bool) -> Result<std::fs::File> {
    let flags = libc::O_NONBLOCK | libc::O_NOCTTY | if no_link { no_link_flag() } else { 0 };
    open_with(path, flags).map_err(|e| open_failed(e, no_link))
}

/// The flag an open is given not to follow a link: `O_NOFOLLOW`, refusing one in the last place of
/// the path. On macOS 11 and later, `O_NOFOLLOW_ANY` in its place, refusing one anywhere on the way,
/// the last place included. It is asked alone: macOS refuses the two together (`EINVAL`).
#[cfg(unix)]
fn no_link_flag() -> libc::c_int {
    #[cfg(target_os = "macos")]
    if knows_any_link(darwin_major()) {
        return libc::O_NOFOLLOW_ANY;
    }
    libc::O_NOFOLLOW
}

/// Open `path` for reading with `flags`.
#[cfg(unix)]
fn open_with(path: &Path, flags: libc::c_int) -> std::io::Result<std::fs::File> {
    use std::os::unix::fs::OpenOptionsExt;
    std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(flags)
        .open(path)
}

/// Whether the macOS this runs on, by its kernel's major version (`major`), has `O_NOFOLLOW_ANY`:
/// macOS 11 (Darwin 20) and later. What an older kernel does with the flag is not relied on, nor is
/// a kernel whose version cannot be read: either is asked `O_NOFOLLOW`, refusing a link in the last
/// place only, and the read-back after the open ([`opened_within`]) still decides whether what was
/// opened is under the root.
#[cfg(target_os = "macos")]
fn knows_any_link(major: Option<u32>) -> bool {
    major.is_some_and(|major| major >= 20)
}

/// The major version of the running kernel (`uname`): 20 for macOS 11, 24 for macOS 15. Read once.
#[cfg(target_os = "macos")]
fn darwin_major() -> Option<u32> {
    static MAJOR: std::sync::OnceLock<Option<u32>> = std::sync::OnceLock::new();
    *MAJOR.get_or_init(|| {
        // SAFETY: `utsname` is plain data, all zeros a valid value of it.
        let mut name: libc::utsname = unsafe { std::mem::zeroed() };
        // SAFETY: `name` is a `utsname` for `uname` to fill.
        if unsafe { libc::uname(&mut name) } != 0 {
            return None;
        }
        // SAFETY: `uname` filled `release` with a NUL-terminated string.
        let release = unsafe { std::ffi::CStr::from_ptr(name.release.as_ptr()) };
        release.to_str().ok()?.split('.').next()?.parse().ok()
    })
}

/// What a failed open means. Not following a link (`no_link`), a link in the last place fails the
/// open with `ELOOP` on Linux and macOS and with `EMLINK` on FreeBSD: either is the uniform
/// refusal. Anything else is the open's own error.
#[cfg(unix)]
fn open_failed(e: std::io::Error, no_link: bool) -> EngineError {
    match e.raw_os_error() {
        Some(libc::ELOOP | libc::EMLINK) if no_link => out_of_root(),
        _ => e.into(),
    }
}

/// Elsewhere a file is opened as it always was.
#[cfg(not(unix))]
fn open_without_waiting(path: &Path, _no_link: bool) -> Result<std::fs::File> {
    Ok(std::fs::File::open(path)?)
}

/// Refuse, before it is opened, what `path` was found to be (`found`) if it is not a regular file.
/// Found without following a link in its last place (under a root), a link is one swapped in since
/// the path resolved: refused uniformly, as the open would refuse it.
fn regular_before(path: &Path, found: std::io::Result<std::fs::Metadata>) -> Result<()> {
    let found = found?;
    if found.file_type().is_symlink() {
        Err(out_of_root())
    } else if found.is_file() {
        Ok(())
    } else {
        Err(not_regular(path))
    }
}

/// Refuse what an open reached that is not a regular file: a pipe, a device or a socket. Its
/// reads would wait or have effects, and none of them holds a table.
fn regular(file: &std::fs::File, path: &Path) -> Result<()> {
    if file.metadata()?.is_file() {
        Ok(())
    } else {
        Err(not_regular(path))
    }
}

/// The refusal of a file that is not a regular file, naming it.
fn not_regular(path: &Path) -> EngineError {
    std::io::Error::new(
        std::io::ErrorKind::InvalidInput,
        format!("{} is not a regular file", path.display()),
    )
    .into()
}

/// The refusal of a file whose own path could not be read back under a root: whether it lies
/// under the root cannot be told, so it is not read. It names how the path is read back
/// (`/proc/self/fd`, `F_GETPATH`), not the file, so an operator can tell why every read under
/// `--root` is refused, as where `/proc` is not mounted.
#[cfg(any(target_os = "linux", target_os = "macos"))]
fn unconfirmed() -> EngineError {
    #[cfg(target_os = "linux")]
    let why = "/proc/self/fd cannot be read";
    #[cfg(target_os = "macos")]
    let why = "its path cannot be read back (F_GETPATH)";
    EngineError::Forbidden(format!(
        "cannot confirm the file is under the server root (--root): {why}"
    ))
}

/// The path an opened file (or directory) is known by now, read back from the file itself:
/// Linux's `/proc/self/fd`.
#[cfg(target_os = "linux")]
fn read_back(file: &impl std::os::fd::AsRawFd) -> std::io::Result<std::path::PathBuf> {
    std::fs::read_link(format!("/proc/self/fd/{}", file.as_raw_fd()))
}

/// The path an opened file (or directory) is known by now, read back from the file itself:
/// macOS's `fcntl(F_GETPATH)`.
#[cfg(target_os = "macos")]
fn read_back(file: &impl std::os::fd::AsRawFd) -> std::io::Result<std::path::PathBuf> {
    use std::os::unix::ffi::OsStringExt;
    let mut buf = vec![0u8; libc::PATH_MAX as usize];
    // SAFETY: `F_GETPATH` writes at most `MAXPATHLEN` bytes (`PATH_MAX`), its NUL included, into
    // the buffer, which is that long and outlives the call.
    if unsafe { libc::fcntl(file.as_raw_fd(), libc::F_GETPATH, buf.as_mut_ptr()) } == -1 {
        return Err(std::io::Error::last_os_error());
    }
    let len = buf.iter().position(|&b| b == 0).unwrap_or(buf.len());
    buf.truncate(len);
    Ok(std::ffi::OsString::from_vec(buf).into())
}

/// Whether an opened file is under `root`, by its own path ([`read_back`]).
#[cfg(any(target_os = "linux", target_os = "macos"))]
fn opened_within(root: &Path, file: &std::fs::File) -> Result<()> {
    within(root, read_back(file))
}

/// Whether the path an opened file was read back as lies under `root`. One that could not be
/// read back is refused: the check fails closed.
#[cfg(any(target_os = "linux", target_os = "macos"))]
fn within(root: &Path, read_back: std::io::Result<std::path::PathBuf>) -> Result<()> {
    match read_back {
        Ok(real) if real.starts_with(root) => Ok(()),
        Ok(_) => Err(out_of_root()),
        Err(_) => Err(unconfirmed()),
    }
}

/// Elsewhere the checks before the open, and the open's own refusal of a link, are the ones made.
#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn opened_within(_: &Path, _: &std::fs::File) -> Result<()> {
    Ok(())
}

/// What to warn an operator of when a server starts with `root` (canonical), if anything. On
/// Linux and macOS each file of a folder read under a root is confirmed in it by its own path as
/// it is opened ([`open`]), and where this process cannot read that path back under the root,
/// every such file is refused. The root itself is checked that way here, once, so the operator
/// hears why before the first refusal rather than from a `403` on each read. Nothing changes what
/// is refused.
pub fn startup_warning(root: &Path) -> Option<String> {
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    {
        // A root this process cannot reach is not about the read-back: each read reports its own
        // error.
        let dir = probe(root)?;
        read_back_warning(root, read_back(&dir))
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    {
        let _ = root;
        None
    }
}

/// The root, held only to read its path back: `O_PATH` opens nothing for reading, so it needs no
/// read permission (a root that can be passed through but not listed is still checked) and cannot
/// wait (a pipe swapped in for the root since it was found a directory does not hold the start).
/// `O_DIRECTORY` refuses anything but a directory.
#[cfg(target_os = "linux")]
fn probe(root: &Path) -> Option<std::fs::File> {
    use std::os::unix::fs::OpenOptionsExt;
    std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_PATH | libc::O_DIRECTORY)
        .open(root)
        .ok()
}

/// The root, opened only to read its path back. macOS has no `O_PATH`, so the root is opened for
/// reading as a directory (`O_DIRECTORY`, which refuses anything else), without waiting
/// (`O_NONBLOCK`: a pipe swapped in for the root does not hold the start). A root that can be
/// passed through but not listed is not checked here; each file under it still is, as it is
/// opened.
#[cfg(target_os = "macos")]
fn probe(root: &Path) -> Option<std::fs::File> {
    open_with(root, libc::O_DIRECTORY | libc::O_NONBLOCK | libc::O_NOCTTY).ok()
}

/// The warning for a root whose own path read back as `read_back`: none where [`within`] would let
/// a file there be read.
#[cfg(any(target_os = "linux", target_os = "macos"))]
fn read_back_warning(
    root: &Path,
    read_back: std::io::Result<std::path::PathBuf>,
) -> Option<String> {
    #[cfg(target_os = "linux")]
    let unread = |e| format!("cannot read /proc/self/fd ({e})");
    #[cfg(target_os = "macos")]
    let unread = |e| format!("cannot read an opened file's path back (F_GETPATH: {e})");
    let seen = match &read_back {
        Ok(path) => format!("reads an opened file's path back as {}", path.display()),
        Err(e) => unread(e),
    };
    within(root, read_back).err().map(|_| {
        format!(
            "--root {}: this process {seen}, so each file of a folder read under --root (a \
             Parquet folder, drift) will be refused with a 403; a single file is still read",
            root.display()
        )
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Is `r` the uniform root refusal?
    fn is_out_of_root(r: Result<()>) -> bool {
        matches!(r, Err(EngineError::Forbidden(m)) if m == "path is outside the server root (--root)")
    }

    /// A temporary directory, and its canonical path for use as a root.
    fn scratch() -> (tempfile::TempDir, std::path::PathBuf) {
        let dir = tempfile::tempdir().unwrap();
        let root = std::fs::canonicalize(dir.path()).unwrap();
        (dir, root)
    }

    /// A name is sent with `/` between its folders on every system: a path joined natively (with
    /// `\` on Windows) goes out as a Linux server would send it. Only Windows tells the two apart.
    #[test]
    fn a_name_is_sent_with_slashes_on_every_system() {
        let name = Path::new("archive").join("2026").join("old.csv");
        assert_eq!(wire_name(&name), "archive/2026/old.csv");
        assert_eq!(wire_name(Path::new(".")), ".");
        assert_eq!(wire_name(Path::new("a.csv")), "a.csv");
        #[cfg(windows)]
        assert_eq!(wire_name(Path::new(r"archive\old.csv")), "archive/old.csv");

        // A listing of a folder two down names its entries, itself and its parent so.
        let (_dir, root) = scratch();
        let deep = root.join("archive").join("2026");
        std::fs::create_dir_all(&deep).unwrap();
        std::fs::write(deep.join("old.csv"), "a\n1\n").unwrap();
        let listing = crate::source::list_dir(&deep.to_string_lossy()).unwrap();
        let named = named_listing(listing, Some(&root));
        assert_eq!(named.dir, "archive/2026");
        assert_eq!(named.parent.as_deref(), Some("archive"));
        let paths: Vec<&str> = named.entries.iter().map(|e| e.path.as_str()).collect();
        assert_eq!(paths, ["archive/2026/old.csv"]);
    }

    #[test]
    fn references_are_told_from_local_paths() {
        for reference in [
            "s3://bucket/t.parquet",
            "gs://bucket/t.csv",
            "az://container/t.json",
            "sqlite:///data/app.db?table=orders",
            "postgres://u@h/db",
            "mysql://u@h/db",
            "catalog://prod/sales/orders",
        ] {
            assert!(is_reference(reference), "{reference}");
        }
        for path in [
            "/data/t.parquet",
            "t.csv",
            "./exports",
            "s3_exports/t.csv",
            "catalog",
        ] {
            assert!(!is_reference(path), "{path}");
        }
    }

    #[test]
    fn no_root_allows_anything() {
        assert!(entry(None, "/etc/passwd").is_ok());
        assert!(entry(None, "s3://bucket/key.parquet").is_ok());
        let source = Source::with_format("/anywhere", Format::Parquet);
        assert!(members(None, &source).is_ok());
    }

    #[test]
    fn a_root_refuses_references_that_are_not_local_paths() {
        let (_dir, root) = scratch();
        for path in [
            "s3://bucket/t.parquet",
            "gs://bucket/t.csv",
            "sqlite:///tmp/app.db",
            "postgres://u@h/db",
            "catalog://prod/sales/orders",
            "CATALOG://prod/",
        ] {
            assert!(
                is_out_of_root(entry(Some(&root), path)),
                "{path} was let through"
            );
        }
    }

    #[test]
    fn a_root_allows_its_own_files_and_missing_leaves_inside_it() {
        let (_dir, root) = scratch();
        let file = root.join("t.csv");
        std::fs::write(&file, "a\n1\n").unwrap();
        assert!(entry(Some(&root), file.to_str().unwrap()).is_ok());
        assert!(entry(Some(&root), root.to_str().unwrap()).is_ok());
        // A missing file under the root resolves to its existing parent, so the read gets a
        // normal "not found" rather than the root refusal.
        let missing = root.join("sub").join("none.parquet");
        assert!(entry(Some(&root), missing.to_str().unwrap()).is_ok());
    }

    #[test]
    fn a_root_refuses_paths_outside_it_whether_or_not_they_exist() {
        let (_dir, root) = scratch();
        let (_other, elsewhere) = scratch();
        let file = elsewhere.join("t.csv");
        std::fs::write(&file, "a\n1\n").unwrap();
        assert!(is_out_of_root(entry(Some(&root), file.to_str().unwrap())));
        assert!(is_out_of_root(entry(
            Some(&root),
            elsewhere.join("none.csv").to_str().unwrap()
        )));
        // `..` is resolved before the comparison, so it can't climb out.
        let climb = root
            .join("..")
            .join(elsewhere.file_name().unwrap())
            .join("t.csv");
        assert!(is_out_of_root(entry(Some(&root), climb.to_str().unwrap())));
        // Nor from a directory that is not there, or from a file, where the system resolves nothing
        // and a reader that resolves the text would.
        std::fs::write(root.join("in.csv"), "a\n1\n").unwrap();
        for from in ["none", "in.csv", "none/deeper/.."] {
            let climb = root
                .join(from)
                .join("../..")
                .join(elsewhere.file_name().unwrap())
                .join("t.csv");
            assert!(is_out_of_root(entry(Some(&root), climb.to_str().unwrap())));
        }
    }

    #[test]
    fn a_file_that_is_not_there_is_not_looked_for_by_its_reader() {
        let (_dir, root) = scratch();
        std::fs::write(root.join("a1.csv"), "a\n1\n").unwrap();
        for name in ["none.csv", "a*.csv", "a?.csv", "a[1].csv"] {
            let source = Source::with_format(root.join(name), Format::Csv);
            let refused = members(Some(&root), &source);
            assert!(
                matches!(&refused, Err(EngineError::Io(e)) if e.kind() == std::io::ErrorKind::NotFound),
                "{name}: {refused:?}"
            );
            assert!(members(None, &source).is_ok());
        }
    }

    /// A link may have the name that a mart's latest version is asked for by, and a link to nothing
    /// is refused as one to a file is.
    #[cfg(unix)]
    #[test]
    fn a_link_is_confined_by_the_name_asked_for_whatever_it_ends_in() {
        use std::os::unix::fs::symlink;
        let (_dir, root) = scratch();
        let (_other, elsewhere) = scratch();
        let ask = |name: &str| entry(Some(&root), root.join(name).to_str().unwrap());
        assert!(
            ask("data@latest").is_ok(),
            "nothing there: told as any missing file"
        );
        symlink(&elsewhere, root.join("data@latest")).unwrap();
        symlink(&elsewhere, root.join("mart")).unwrap();
        symlink(elsewhere.join("none"), root.join("gone")).unwrap();
        std::fs::write(elsewhere.join("t.csv"), "a\n1\n").unwrap();
        symlink(elsewhere.join("t.csv"), root.join("file.csv")).unwrap();
        for name in [
            "data@latest",
            "data@latest/x.csv",
            "mart@latest",
            "gone",
            "gone/x.csv",
            "mart/.",
            "file.csv/.",
            "file.csv/",
        ] {
            assert!(is_out_of_root(ask(name)), "{name}");
        }
        std::fs::create_dir(root.join("in")).unwrap();
        symlink(root.join("in"), root.join("own@latest")).unwrap();
        assert!(ask("own@latest").is_ok());
    }

    /// A directory of Parquet files is refused at the first link that leads out, before what is
    /// there has a say: whether it has Parquet files, or a mart.
    #[cfg(unix)]
    #[test]
    fn a_walk_for_parquet_files_does_not_leave_the_root() {
        use crate::source::{list_parquet_files, parquet_files_outside_marts, Unread};
        use std::os::unix::fs::symlink;
        let (_dir, root) = scratch();
        let (_other, elsewhere) = scratch();
        let dir = root.join("dir");
        std::fs::create_dir_all(dir.join("sub")).unwrap();
        std::fs::write(dir.join("sub/a.parquet"), "").unwrap();
        let out = dir.join("sub/out");
        let walked = || {
            let detected = match parquet_files_outside_marts(Some(&root), &dir) {
                Ok(files) => Ok(files.len()),
                Err(Unread::OutOfRoot) => Err(true),
                Err(Unread::Mart(_) | Unread::Tangled) => Err(false),
            };
            let source = Source::with_format(&dir, Format::Parquet);
            let checked = members(Some(&root), &source);
            assert_eq!(detected.is_ok(), checked.is_ok());
            assert!(detected.is_ok() || is_out_of_root(checked));
            detected
        };
        // Its own links are followed.
        symlink(root.join("dir/sub"), root.join("dir/again")).unwrap();
        assert_eq!(walked(), Ok(2));
        symlink(&elsewhere, &out).unwrap();
        assert_eq!(walked(), Err(true), "an empty directory outside");
        std::fs::write(elsewhere.join(".lakeleto-mart"), "{}").unwrap();
        std::fs::write(elsewhere.join("b.parquet"), "").unwrap();
        assert_eq!(walked(), Err(true));
        assert_eq!(list_parquet_files(&dir).len(), 4, "with no root it is read");
        std::fs::remove_file(&out).unwrap();
        // A file that is no part of the table may be a link to anywhere.
        symlink(elsewhere.join("notes.txt"), dir.join("notes.txt")).unwrap();
        assert_eq!(walked(), Ok(2));
        for to in ["b.parquet", "none.parquet"] {
            symlink(elsewhere.join(to), dir.join("c.parquet")).unwrap();
            assert_eq!(walked(), Err(true), "{to}");
            std::fs::remove_file(dir.join("c.parquet")).unwrap();
        }
    }

    #[cfg(unix)]
    #[test]
    fn a_link_out_of_the_root_is_refused_anywhere_in_a_directory_of_any_format() {
        use std::os::unix::fs::symlink;
        let (_dir, root) = scratch();
        let (_other, elsewhere) = scratch();
        std::fs::write(elsewhere.join("t.csv"), "a\n1\n").unwrap();
        let (dir, deep) = (root.join("dir"), root.join("dir/sub/deep"));
        std::fs::create_dir_all(&deep).unwrap();
        std::fs::write(deep.join("t.csv"), "a\n1\n").unwrap();
        // Links within the root are followed, and one that leads back up is, once.
        symlink(&dir, deep.join("up")).unwrap();
        let source = Source::with_format(&dir, Format::Csv);
        assert!(members(Some(&root), &source).is_ok());
        for to in [
            elsewhere.join("t.csv"),
            elsewhere.clone(),
            root.join("none"),
        ] {
            let link = deep.join("out");
            symlink(&to, &link).unwrap();
            assert!(is_out_of_root(members(Some(&root), &source)), "{to:?}");
            std::fs::remove_file(link).unwrap();
        }
        // One that is written to meanwhile, with files that come and go, is read as it is.
        let busy = std::sync::atomic::AtomicBool::new(true);
        std::thread::scope(|threads| {
            threads.spawn(|| {
                for i in 0.. {
                    if !busy.load(std::sync::atomic::Ordering::Relaxed) {
                        return;
                    }
                    let (new, last) = (deep.join(format!("new{i}")), deep.join(format!("{i}.csv")));
                    std::fs::write(&new, "a\n2\n").unwrap();
                    std::fs::rename(&new, &last).unwrap();
                    symlink(&last, &new).unwrap();
                    std::fs::create_dir(deep.join("some")).unwrap();
                    std::fs::remove_dir(deep.join("some")).unwrap();
                    std::fs::remove_file(&new).unwrap();
                    std::fs::remove_file(&last).unwrap();
                }
            });
            let read: Vec<_> = (0..500).map(|_| members(Some(&root), &source)).collect();
            busy.store(false, std::sync::atomic::Ordering::Relaxed);
            assert!(
                read.iter().all(|r| r.is_ok()),
                "{:?}",
                read.iter().find(|r| r.is_err())
            );
        });
    }

    #[cfg(unix)]
    #[test]
    fn a_symlink_out_of_the_root_is_refused_at_entry_and_as_a_dataset_member() {
        let (_dir, root) = scratch();
        let (_other, elsewhere) = scratch();
        let outside = elsewhere.join("part-0.parquet");
        std::fs::write(&outside, b"PAR1").unwrap();
        // Named directly.
        let link = root.join("link.parquet");
        std::os::unix::fs::symlink(&outside, &link).unwrap();
        assert!(is_out_of_root(entry(Some(&root), link.to_str().unwrap())));
        // Or as one member of a dataset directory inside the root.
        let dataset = root.join("ds");
        std::fs::create_dir(&dataset).unwrap();
        std::fs::write(dataset.join("part-1.parquet"), b"PAR1").unwrap();
        std::os::unix::fs::symlink(&outside, dataset.join("part-2.parquet")).unwrap();
        assert!(entry(Some(&root), dataset.to_str().unwrap()).is_ok());
        let source = Source::with_format(&dataset, Format::Parquet);
        assert!(is_out_of_root(members(Some(&root), &source)));
        // Without the escaping member, the dataset is fine.
        std::fs::remove_file(dataset.join("part-2.parquet")).unwrap();
        assert!(members(Some(&root), &source).is_ok());
    }

    /// A member is opened only under the root: a link out is refused, a file that is not there is
    /// its own `io` error, a link to nothing is refused without saying where it pointed, and
    /// without a root anything opens.
    #[cfg(unix)]
    #[test]
    fn a_member_is_opened_only_under_the_root() {
        let (_dir, root) = scratch();
        let outside = tempfile::tempdir().unwrap();
        let secret = outside.path().join("secret");
        std::fs::write(&secret, "s").unwrap();
        std::fs::write(root.join("in"), "i").unwrap();
        std::os::unix::fs::symlink(&secret, root.join("out")).unwrap();
        std::os::unix::fs::symlink(root.join("nowhere"), root.join("dangling")).unwrap();
        // A link that stays inside the root is read: it is resolved before the open, which only
        // refuses a link found in the resolved file's own place.
        std::os::unix::fs::symlink(root.join("in"), root.join("alias")).unwrap();

        assert!(open(Some(&root), &root.join("in")).is_ok());
        assert!(open(Some(&root), &root.join("alias")).is_ok());
        assert!(is_out_of_root(
            open(Some(&root), &root.join("out")).map(|_| ())
        ));
        assert!(is_out_of_root(
            open(Some(&root), &root.join("dangling")).map(|_| ())
        ));
        let gone = open(Some(&root), &root.join("gone")).unwrap_err();
        assert!(matches!(gone, EngineError::Io(_)), "{gone}");
        assert!(open(None, &root.join("out")).is_ok());
    }

    /// The opened file's own path is checked too: a file opened outside the root is refused,
    /// whatever path reached it.
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    #[test]
    fn an_opened_file_is_checked_by_its_own_path() {
        let (_dir, root) = scratch();
        let outside = tempfile::tempdir().unwrap();
        let secret = outside.path().join("secret");
        std::fs::write(&secret, "s").unwrap();
        std::fs::write(root.join("in"), "i").unwrap();
        let file = std::fs::File::open(&secret).unwrap();
        assert!(is_out_of_root(opened_within(&root, &file)));
        let file = std::fs::File::open(root.join("in")).unwrap();
        assert!(opened_within(&root, &file).is_ok());
    }

    /// How an opened file's path is read back here, as a refusal names it.
    #[cfg(target_os = "linux")]
    const READ_BACK: &str = "/proc/self/fd";
    #[cfg(target_os = "macos")]
    const READ_BACK: &str = "F_GETPATH";

    /// Where the opened file's own path cannot be read back, the file is refused, naming why: the
    /// check fails closed rather than leaving the one before the open to stand alone.
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    #[test]
    fn a_file_whose_path_cannot_be_read_back_is_refused() {
        let (_dir, root) = scratch();
        let refused = within(&root, Err(std::io::Error::other("unread"))).unwrap_err();
        assert!(
            matches!(&refused, EngineError::Forbidden(m) if m.contains(READ_BACK)),
            "{refused}"
        );
        assert!(within(&root, Ok(root.join("in"))).is_ok());
        assert!(is_out_of_root(within(
            &root,
            Ok(std::path::PathBuf::from("/elsewhere"))
        )));
    }

    /// A server started with a root whose files would each be refused that way is warned of once,
    /// at its start: where an opened file's path cannot be read back (`/proc/self/fd`,
    /// `F_GETPATH`), or reads back outside the root. Where it reads back the root, as here, nothing
    /// is said.
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    #[test]
    fn a_root_whose_files_would_all_be_refused_is_warned_of_at_start() {
        let (_dir, root) = scratch();
        assert_eq!(startup_warning(&root), None);
        assert_eq!(read_back_warning(&root, Ok(root.clone())), None);
        let unread = read_back_warning(&root, Err(std::io::Error::other("unread"))).unwrap();
        #[cfg(target_os = "linux")]
        let told = "cannot read /proc/self/fd (unread)";
        #[cfg(target_os = "macos")]
        let told = "cannot read an opened file's path back (F_GETPATH: unread)";
        assert!(unread.contains(told), "{unread}");
        assert!(
            unread.contains(
                "each file of a folder read under --root (a Parquet folder, drift) will be refused"
            ),
            "{unread}"
        );
        let elsewhere =
            read_back_warning(&root, Ok(std::path::PathBuf::from("/elsewhere"))).unwrap();
        assert!(elsewhere.contains("back as /elsewhere"), "{elsewhere}");
    }

    /// The root is checked without waiting on it: a pipe swapped in for it is refused at once, not
    /// waited on; so is a file. On Linux it is not opened for reading, so a root that can be passed
    /// through but not listed (`0111`) is still checked; run as root, which may list any directory,
    /// that holds either way. macOS has no `O_PATH` to do that with.
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    #[test]
    fn the_root_is_checked_without_reading_or_waiting_on_it() {
        use std::os::unix::ffi::OsStrExt;
        use std::os::unix::fs::OpenOptionsExt;
        let (_dir, root) = scratch();
        let pipe = root.join("pipe");
        let c = std::ffi::CString::new(pipe.as_os_str().as_bytes()).unwrap();
        // SAFETY: `c` is a NUL-terminated path that outlives the call.
        assert_eq!(unsafe { libc::mkfifo(c.as_ptr(), 0o600) }, 0);
        let (tx, rx) = std::sync::mpsc::channel();
        let p = pipe.clone();
        std::thread::spawn(move || {
            let _ = tx.send(probe(&p).is_some());
        });
        let got = rx.recv_timeout(std::time::Duration::from_secs(5));
        // A check still waiting for a writer, which this guards against, is let go here.
        let _ = std::fs::OpenOptions::new()
            .write(true)
            .custom_flags(libc::O_NONBLOCK)
            .open(&pipe);
        assert_eq!(got, Ok(false), "the check of a pipe returns, refusing it");
        let file = root.join("file");
        std::fs::write(&file, "f").unwrap();
        assert!(probe(&file).is_none());
        assert!(probe(&root).is_some());
        #[cfg(target_os = "linux")]
        {
            use std::os::unix::fs::PermissionsExt;
            let unlisted = root.join("unlisted");
            std::fs::create_dir(&unlisted).unwrap();
            std::fs::set_permissions(&unlisted, std::fs::Permissions::from_mode(0o111)).unwrap();
            let checked = probe(&unlisted).is_some();
            std::fs::set_permissions(&unlisted, std::fs::Permissions::from_mode(0o755)).unwrap();
            assert!(
                checked,
                "a root that can be passed through but not listed is checked"
            );
        }
    }

    /// On macOS a link anywhere on the way is refused (`O_NOFOLLOW_ANY`) from macOS 11 (Darwin
    /// 20); an older kernel, or one whose version cannot be read, is asked `O_NOFOLLOW`. The macOS
    /// this runs on is 11 or later, so it is asked `O_NOFOLLOW_ANY`, alone.
    #[cfg(target_os = "macos")]
    #[test]
    fn a_link_anywhere_on_the_way_is_refused_from_macos_11() {
        assert!(knows_any_link(Some(20)));
        assert!(knows_any_link(Some(24)));
        assert!(!knows_any_link(Some(19)));
        assert!(!knows_any_link(None));
        let major = darwin_major();
        assert!(major.is_some_and(|major| major >= 20), "{major:?}");
        assert_eq!(no_link_flag(), libc::O_NOFOLLOW_ANY);
    }

    /// Not following a link, a link in the last place is refused uniformly whichever error the
    /// platform gives the open for it: `ELOOP` (Linux, macOS) or `EMLINK` (FreeBSD). Following
    /// links, or for any other error, the open's own error stands.
    #[cfg(unix)]
    #[test]
    fn a_link_is_refused_uniformly_whichever_error_the_platform_gives() {
        let failed = |errno, no_link| {
            Err::<(), _>(open_failed(
                std::io::Error::from_raw_os_error(errno),
                no_link,
            ))
        };
        for errno in [libc::ELOOP, libc::EMLINK] {
            assert!(is_out_of_root(failed(errno, true)), "{errno}");
            assert!(!is_out_of_root(failed(errno, false)), "{errno}");
        }
        assert!(!is_out_of_root(failed(libc::ENOENT, true)));
    }

    /// The resolved path is opened without following a link in its last place: one swapped in
    /// after the path resolved is refused uniformly, not followed out of the root. Without a root,
    /// a link is followed as the reader asks.
    #[cfg(unix)]
    #[test]
    fn a_link_swapped_in_after_resolving_is_not_followed() {
        let (_dir, root) = scratch();
        let outside = tempfile::tempdir().unwrap();
        let secret = outside.path().join("secret");
        std::fs::write(&secret, "s").unwrap();
        // What `open` holds when a file it resolved has since been swapped for a link.
        let swapped = root.join("swapped");
        std::os::unix::fs::symlink(&secret, &swapped).unwrap();
        assert!(is_out_of_root(
            open_without_waiting(&swapped, true).map(|_| ())
        ));
        assert!(open_without_waiting(&swapped, false).is_ok());
        // The check before the open, made without following it, refuses it the same way.
        assert!(is_out_of_root(regular_before(
            &swapped,
            std::fs::symlink_metadata(&swapped)
        )));
    }

    /// A pipe in a file's place is refused at once, with a root or without: it is not a regular
    /// file. And one swapped in after the check before the open is refused at once too: its open
    /// does not wait for a writer.
    #[cfg(unix)]
    #[test]
    fn a_pipe_in_a_files_place_is_refused_not_waited_on() {
        use std::os::unix::ffi::OsStrExt;
        use std::os::unix::fs::OpenOptionsExt;
        let (_dir, root) = scratch();
        let pipe = root.join("p.parquet");
        let c = std::ffi::CString::new(pipe.as_os_str().as_bytes()).unwrap();
        // SAFETY: `c` is a NUL-terminated path that outlives the call.
        assert_eq!(unsafe { libc::mkfifo(c.as_ptr(), 0o600) }, 0);
        type Attempt = fn(Option<&Path>, &Path) -> Result<()>;
        let attempts: [Attempt; 2] = [
            |under, p| open(under, p).map(drop),
            // What `open` does once the check before it has passed: as for a pipe swapped in then.
            |under, p| open_without_waiting(p, under.is_some()).and_then(|f| regular(&f, p)),
        ];
        for (under, attempt) in [Some(root.clone()), None]
            .into_iter()
            .flat_map(|under| attempts.map(|a| (under.clone(), a)))
        {
            let (tx, rx) = std::sync::mpsc::channel();
            let p = pipe.clone();
            std::thread::spawn(move || {
                let _ = tx.send(attempt(under.as_deref(), &p));
            });
            let got = rx.recv_timeout(std::time::Duration::from_secs(5));
            // An open still waiting for a writer, which this guards against, is let go here.
            let _ = std::fs::OpenOptions::new()
                .write(true)
                .custom_flags(libc::O_NONBLOCK)
                .open(&pipe);
            let err = got
                .expect("the open returned instead of waiting for a writer")
                .unwrap_err();
            assert!(
                matches!(&err, EngineError::Io(e) if e.kind() == std::io::ErrorKind::InvalidInput),
                "{err}"
            );
            assert!(err.to_string().contains("not a regular file"), "{err}");
        }
    }

    /// A pipe or a device in a file's place is refused before it is opened, with a root or
    /// without: opening some devices has effects, so neither is opened at all. inotify tells of
    /// every open of the pipe; none comes from the refusals, and one from an open made here.
    #[cfg(target_os = "linux")]
    #[test]
    fn a_pipe_or_device_is_refused_before_it_is_opened() {
        use std::os::unix::ffi::OsStrExt;
        use std::os::unix::fs::OpenOptionsExt;
        let (_dir, root) = scratch();
        let pipe = root.join("p.parquet");
        let c = std::ffi::CString::new(pipe.as_os_str().as_bytes()).unwrap();
        // SAFETY: `c` is a NUL-terminated path that outlives the calls.
        assert_eq!(unsafe { libc::mkfifo(c.as_ptr(), 0o600) }, 0);
        // SAFETY: plain calls; the descriptor is closed below.
        let watch = unsafe { libc::inotify_init1(libc::IN_NONBLOCK | libc::IN_CLOEXEC) };
        assert!(watch >= 0);
        // SAFETY: `watch` is open and `c` is a NUL-terminated path.
        assert!(unsafe { libc::inotify_add_watch(watch, c.as_ptr(), libc::IN_OPEN) } >= 0);
        // The bytes of the opens told of since last asked; none waiting reads as 0.
        let opens = || {
            let mut buf = [0u8; 4096];
            // SAFETY: `buf` is writable for its length; `watch` is open and does not block.
            let n = unsafe { libc::read(watch, buf.as_mut_ptr().cast(), buf.len()) };
            n.max(0)
        };

        for under in [Some(root.as_path()), None] {
            let err = open(under, &pipe).unwrap_err();
            assert!(err.to_string().contains("not a regular file"), "{err}");
        }
        assert_eq!(opens(), 0, "a refused pipe was opened");
        // A device, reached through a link a reader follows without a root, is refused the same.
        let device = root.join("d.parquet");
        std::os::unix::fs::symlink("/dev/null", &device).unwrap();
        let err = open(None, &device).unwrap_err();
        assert!(err.to_string().contains("not a regular file"), "{err}");

        let _opened = std::fs::OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NONBLOCK)
            .open(&pipe)
            .unwrap();
        assert!(opens() > 0, "the watch tells of an open");
        // SAFETY: `watch` is open and not used after this.
        unsafe { libc::close(watch) };
    }

    /// A directory on the way swapped for a link after the path resolved is not followed out of
    /// the root: what lies outside is refused uniformly, without being opened and without its type
    /// being told. inotify tells of every open of the outside file; none comes from the refusal.
    /// A link swapped into the last place is refused the same way, and an untouched file opens.
    #[cfg(target_os = "linux")]
    #[test]
    fn a_directory_swapped_for_a_link_after_resolving_is_not_followed_out() {
        use std::io::Read;
        use std::os::unix::ffi::OsStrExt;
        let (_dir, root) = scratch();
        let (_other, elsewhere) = scratch();
        std::fs::write(elsewhere.join("f.parquet"), "outside").unwrap();
        let pipe =
            std::ffi::CString::new(elsewhere.join("p.parquet").as_os_str().as_bytes()).unwrap();
        // SAFETY: `pipe` is a NUL-terminated path that outlives the call.
        assert_eq!(unsafe { libc::mkfifo(pipe.as_ptr(), 0o600) }, 0);
        // What `open` holds when `sub`, a directory as the path resolved, is now a link out.
        std::os::unix::fs::symlink(&elsewhere, root.join("sub")).unwrap();
        let watched =
            std::ffi::CString::new(elsewhere.join("f.parquet").as_os_str().as_bytes()).unwrap();
        // SAFETY: plain calls; the descriptor is closed below.
        let watch = unsafe { libc::inotify_init1(libc::IN_NONBLOCK | libc::IN_CLOEXEC) };
        assert!(watch >= 0);
        // SAFETY: `watch` is open and `watched` is a NUL-terminated path.
        assert!(unsafe { libc::inotify_add_watch(watch, watched.as_ptr(), libc::IN_OPEN) } >= 0);
        let opens = || {
            let mut buf = [0u8; 4096];
            // SAFETY: `buf` is writable for its length; `watch` is open and does not block.
            let n = unsafe { libc::read(watch, buf.as_mut_ptr().cast(), buf.len()) };
            n.max(0)
        };

        std::fs::write(root.join("in.parquet"), "inside").unwrap();
        let inside = root.join("in.parquet");
        // Where `openat2` is not offered (an older kernel, or a seccomp filter), `open_resolved`
        // opens by path, which the second half checks; the first half holds only where the kernel
        // resolves. A failure from `openat2` other than its not being offered fails here.
        let offered = match beneath(&root, &inside, &inside) {
            None => {
                eprintln!("openat2 is not offered here: the resolve-beneath half is not run");
                false
            }
            Some(opened) => {
                opened.expect("openat2 opens the file inside the root");
                true
            }
        };
        if offered {
            for name in ["f.parquet", "p.parquet"] {
                let real = root.join("sub").join(name);
                let refused = open_resolved(&root, &real, &real).map(drop);
                assert_eq!(opens(), 0, "{name}, outside the root, was opened");
                assert!(
                    is_out_of_root(refused),
                    "{name} was not refused as outside the root"
                );
            }
            let swapped = root.join("swapped");
            std::os::unix::fs::symlink(elsewhere.join("f.parquet"), &swapped).unwrap();
            assert!(is_out_of_root(
                open_resolved(&root, &swapped, &swapped).map(drop)
            ));
            assert_eq!(opens(), 0, "a file outside the root was opened");
        }
        let mut read = String::new();
        open_resolved(&root, &inside, &inside)
            .unwrap()
            .read_to_string(&mut read)
            .unwrap();
        assert_eq!(read, "inside");

        // Where it is not offered, the open by path is what is left, and it shows what the docs
        // say remains: the outside regular file is opened, then refused by its own path, unread,
        // and the pipe is refused as not a regular file, unopened. A file inside opens.
        let real = root.join("sub").join("f.parquet");
        assert!(is_out_of_root(by_path(&root, &real, &real).map(drop)));
        assert!(
            opens() > 0,
            "by path, the outside file is opened before it is refused"
        );
        let real = root.join("sub").join("p.parquet");
        let told = by_path(&root, &real, &real).map(drop).unwrap_err();
        assert!(matches!(told, EngineError::Io(_)), "{told}");
        assert!(by_path(&root, &inside, &inside).is_ok());
        // SAFETY: `watch` is open and not used after this.
        unsafe { libc::close(watch) };
    }

    /// On macOS the open by path refuses a link anywhere on the way (`O_NOFOLLOW_ANY`), not only in
    /// its last place: what `open` holds when a directory on the way, as the path resolved, is now
    /// a link out is refused uniformly, so what the link leads to is not opened. Without a root, a
    /// link is followed as the reader asks.
    #[cfg(target_os = "macos")]
    #[test]
    fn a_link_anywhere_on_the_way_is_refused_by_the_open() {
        let (_dir, root) = scratch();
        let (_other, elsewhere) = scratch();
        std::fs::write(elsewhere.join("f.parquet"), "outside").unwrap();
        std::os::unix::fs::symlink(&elsewhere, root.join("sub")).unwrap();
        let through = root.join("sub").join("f.parquet");
        // `O_NOFOLLOW_ANY`, asked alone as the open asks it, answers a link on the way `ELOOP`.
        let alone = open_with(&through, libc::O_NOFOLLOW_ANY).map(drop);
        assert_eq!(alone.map_err(|e| e.raw_os_error()), Err(Some(libc::ELOOP)));
        assert!(is_out_of_root(
            open_without_waiting(&through, true).map(drop)
        ));
        assert!(open_without_waiting(&through, false).is_ok());
        std::fs::write(root.join("in.parquet"), "inside").unwrap();
        assert!(open_without_waiting(&root.join("in.parquet"), true).is_ok());
    }

    /// On macOS a file is opened by its path: a directory on the way swapped for a link after the
    /// path resolved does not lead the read out of the root. A regular file there is refused
    /// uniformly, unread. A pipe there is still reported as not a regular file, as the docs say
    /// remains: the check before the open follows the link. A file inside opens.
    #[cfg(target_os = "macos")]
    #[test]
    fn a_directory_swapped_for_a_link_is_not_followed_out_by_path() {
        use std::os::unix::ffi::OsStrExt;
        let (_dir, root) = scratch();
        let (_other, elsewhere) = scratch();
        std::fs::write(elsewhere.join("f.parquet"), "outside").unwrap();
        let pipe =
            std::ffi::CString::new(elsewhere.join("p.parquet").as_os_str().as_bytes()).unwrap();
        // SAFETY: `pipe` is a NUL-terminated path that outlives the call.
        assert_eq!(unsafe { libc::mkfifo(pipe.as_ptr(), 0o600) }, 0);
        std::os::unix::fs::symlink(&elsewhere, root.join("sub")).unwrap();
        let real = root.join("sub").join("f.parquet");
        assert!(is_out_of_root(by_path(&root, &real, &real).map(drop)));
        let real = root.join("sub").join("p.parquet");
        let told = by_path(&root, &real, &real).map(drop).unwrap_err();
        assert!(told.to_string().contains("not a regular file"), "{told}");
        let inside = root.join("in.parquet");
        std::fs::write(&inside, "inside").unwrap();
        assert!(by_path(&root, &inside, &inside).is_ok());
    }

    /// Where the volume ignores case, as a Mac's does by default, a root named in another case
    /// than the disk holds still reads its files, by any case: the path an opened file reads back
    /// as agrees with the canonical root. Where the volume tells case apart, nothing to check.
    #[cfg(target_os = "macos")]
    #[test]
    fn a_root_named_in_another_case_still_reads_its_files() {
        let (_dir, base) = scratch();
        std::fs::create_dir(base.join("Data")).unwrap();
        std::fs::write(base.join("Data").join("f.parquet"), "inside").unwrap();
        if !base.join("DATA").exists() {
            eprintln!("this volume tells case apart: nothing to check");
            return;
        }
        let root = std::fs::canonicalize(base.join("DATA")).unwrap();
        eprintln!("--root …/DATA is canonical as {}", root.display());
        for path in [
            root.join("f.parquet"),
            base.join("data").join("f.parquet"),
            base.join("Data").join("F.PARQUET"),
        ] {
            let opened = open(Some(&root), &path).map(drop);
            assert!(opened.is_ok(), "{}: {opened:?}", path.display());
        }
    }

    /// A root, and a file in it, named in the other Unicode form than the disk holds (an accent
    /// composed or apart) still read, where the volume takes either form for the same name, as a
    /// Mac's does. Where it does not, nothing to check.
    #[cfg(target_os = "macos")]
    #[test]
    fn names_in_another_unicode_form_still_read() {
        let (_dir, base) = scratch();
        let (apart, composed) = ("cafe\u{301}", "caf\u{e9}");
        std::fs::create_dir(base.join(apart)).unwrap();
        std::fs::write(base.join(apart).join(format!("{apart}.parquet")), "inside").unwrap();
        if !base.join(composed).exists() {
            eprintln!("this volume tells the two forms apart: nothing to check");
            return;
        }
        let root = std::fs::canonicalize(base.join(composed)).unwrap();
        eprintln!("--root in the composed form is canonical as {root:?}");
        for (dir, file) in [
            (composed, composed),
            (apart, apart),
            (composed, apart),
            (apart, composed),
        ] {
            let path = base.join(dir).join(format!("{file}.parquet"));
            let opened = open(Some(&root), &path).map(drop);
            assert!(opened.is_ok(), "{path:?}: {opened:?}");
        }
    }

    /// A file in the root with a second name outside it (a hard link) is one file. Read through
    /// its name inside, after its name outside was the last one looked up, it is read or refused
    /// uniformly, never another error. Which name an opened file reads back as is printed.
    #[cfg(target_os = "macos")]
    #[test]
    fn a_file_with_a_second_name_outside_the_root_is_read_or_refused_uniformly() {
        use std::io::Read;
        let (_dir, root) = scratch();
        let (_other, elsewhere) = scratch();
        let inside = root.join("in.parquet");
        std::fs::write(&inside, "inside").unwrap();
        std::fs::hard_link(&inside, elsewhere.join("alias.parquet")).unwrap();
        // `File`'s `Debug` shows the path the file reads back as.
        let outside = std::fs::File::open(elsewhere.join("alias.parquet")).unwrap();
        eprintln!("opened by its name outside: {outside:?}");
        drop(outside);
        eprintln!(
            "then by its name inside: {:?}",
            std::fs::File::open(&inside).unwrap()
        );
        match open(Some(&root), &inside) {
            Ok(mut file) => {
                let mut read = String::new();
                file.read_to_string(&mut read).unwrap();
                assert_eq!(read, "inside");
                eprintln!("read under the root");
            }
            Err(refused) => {
                assert!(
                    is_out_of_root(Err(refused)),
                    "neither read nor refused uniformly"
                );
                eprintln!("refused as outside the root");
            }
        }
    }

    /// A root swapped for a link after it was canonicalized (which takes write access above it)
    /// is held as the link leads, and a file is found beneath that. It is refused as outside the
    /// root before its type is looked at, so a pipe there and a regular file there are refused
    /// alike: neither is opened, and nothing tells which is which.
    #[cfg(target_os = "linux")]
    #[test]
    fn a_file_found_through_a_swapped_root_is_refused_before_its_type_is_told() {
        use std::os::unix::ffi::OsStrExt;
        let (_dir, base) = scratch();
        let root = base.join("root");
        std::fs::create_dir(&root).unwrap();
        let (_other, elsewhere) = scratch();
        std::fs::write(elsewhere.join("f.parquet"), "outside").unwrap();
        let pipe =
            std::ffi::CString::new(elsewhere.join("p.parquet").as_os_str().as_bytes()).unwrap();
        // SAFETY: `pipe` is a NUL-terminated path that outlives the call.
        assert_eq!(unsafe { libc::mkfifo(pipe.as_ptr(), 0o600) }, 0);
        // The root as it was canonicalized, moved aside, with a link out in its place.
        std::fs::rename(&root, base.join("was-root")).unwrap();
        std::os::unix::fs::symlink(&elsewhere, &root).unwrap();
        for name in ["f.parquet", "p.parquet"] {
            let real = root.join(name);
            match beneath(&root, &real, &real) {
                None => {
                    eprintln!("openat2 is not offered here: the root swap is not checked");
                    return;
                }
                Some(found) => assert!(
                    is_out_of_root(found.map(drop)),
                    "{name}, found through a swapped root, was not refused as outside it"
                ),
            }
        }
    }

    /// A file this process may not read is its own `io` error under a root, as without one. With
    /// `openat2` it is located without being read, so it is its open that fails, and that is not
    /// taken for `/proc/self/fd` being unreadable, which would refuse a whole drift (`403`). Root
    /// reads such a file anyway, so run as root this has nothing to check.
    #[cfg(target_os = "linux")]
    #[test]
    fn a_file_this_process_may_not_read_is_its_io_error() {
        use std::os::unix::fs::PermissionsExt;
        // SAFETY: a plain call.
        if unsafe { libc::geteuid() } == 0 {
            eprintln!("run as root, which reads a mode 000 file: nothing to check");
            return;
        }
        let (_dir, root) = scratch();
        let shut = root.join("shut.parquet");
        std::fs::write(&shut, "s").unwrap();
        std::fs::set_permissions(&shut, std::fs::Permissions::from_mode(0o000)).unwrap();
        for (how, refused) in [
            ("beneath the root", open(Some(&root), &shut)),
            ("by path", by_path(&root, &shut, &shut)),
            ("without a root", open(None, &shut)),
        ] {
            match refused.map(drop) {
                Err(EngineError::Io(e)) => {
                    assert_eq!(e.kind(), std::io::ErrorKind::PermissionDenied, "{how}: {e}")
                }
                other => panic!("{how}: {other:?}"),
            }
        }
    }

    /// A root that cannot be held for `openat2` is the file's own error, whatever it is: even an
    /// `ENOSYS` or `EPERM` there does not have the file opened by path, which only `openat2`'s own
    /// error can.
    #[cfg(target_os = "linux")]
    #[test]
    fn a_root_that_cannot_be_held_is_the_files_error_not_a_fallback() {
        let (_dir, root) = scratch();
        let inside = root.join("in.parquet");
        std::fs::write(&inside, "inside").unwrap();
        for errno in [libc::ENOSYS, libc::EPERM, libc::EACCES] {
            let held = Err(std::io::Error::from_raw_os_error(errno));
            match beneath_dir(held, &root, &inside, &inside) {
                Some(Err(EngineError::Io(e))) => assert_eq!(e.raw_os_error(), Some(errno)),
                other => panic!("{errno}: {other:?}"),
            }
        }
    }

    /// Where `openat2` is not offered the file is opened by path; a link or a step out found on
    /// the way is the uniform refusal; anything else is the open's own error, `EAGAIN` included:
    /// the path given has no `..` for the kernel to answer it for, so it is the filesystem's own.
    #[cfg(target_os = "linux")]
    #[test]
    fn a_failed_resolve_beneath_the_root_is_told_apart() {
        let failed = |errno| beneath_failed(std::io::Error::from_raw_os_error(errno));
        for errno in [libc::ENOSYS, libc::EPERM] {
            assert!(failed(errno).is_none(), "{errno}");
        }
        for errno in [libc::ELOOP, libc::EXDEV] {
            assert!(is_out_of_root(Err(failed(errno).unwrap())), "{errno}");
        }
        for errno in [libc::ENOENT, libc::EAGAIN] {
            match failed(errno) {
                Some(EngineError::Io(e)) => assert_eq!(e.raw_os_error(), Some(errno)),
                other => panic!("{errno}: {other:?}"),
            }
        }
    }
}
