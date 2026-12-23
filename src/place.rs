//! Where a path that a command is to write to leads, with its symbolic links followed, and a file
//! written there whole or not at all.

use std::io::Write;
use std::path::{Path, PathBuf};

use crate::error::{EngineError, Result};

/// Where a path to write to leads.
#[derive(Debug, PartialEq)]
pub(crate) enum Place {
    /// To this path, where there may be nothing yet.
    Path(PathBuf),
    /// To a file this process has open, by its number: `/dev/stdout` is 1. Its end may be anywhere
    /// in what is there already, so it is written through that descriptor, and never opened again.
    #[cfg(unix)]
    Open(i32),
    /// To a file another process has open, as `/proc/1/fd/1` in a container does.
    #[cfg(unix)]
    OpenElsewhere(PathBuf),
}

impl Place {
    /// Follow the symbolic links that `path` is, one after another, as opening it does. In a sticky
    /// folder that everyone can write to, such as `/tmp`, only the runner's own and the folder's
    /// owner's are followed, which is Linux's rule there (`fs.protected_symlinks`): anyone could
    /// have made another, to a file of the runner's.
    pub(crate) fn of(path: &Path) -> std::io::Result<Place> {
        let mut place = path.to_path_buf();
        // As many as Linux follows.
        for _ in 0..40 {
            if place.file_name().is_none() {
                return Ok(Place::Path(place));
            }
            let folder = place.parent().filter(|p| !p.as_os_str().is_empty());
            // One that is not there is an error of whoever writes to it.
            let Ok(folder) = std::fs::canonicalize(folder.unwrap_or(Path::new("."))) else {
                return Ok(Place::Path(place));
            };
            #[cfg(unix)]
            let name = place.file_name().and_then(|n| n.to_str());
            #[cfg(unix)]
            if let Some(number) = name.and_then(|n| n.parse().ok()) {
                let own = ["/dev/fd", "/proc/self/fd", "/proc/thread-self/fd"];
                if own
                    .iter()
                    .any(|own| std::fs::canonicalize(own).is_ok_and(|own| own == folder))
                {
                    return Ok(Place::Open(number));
                }
                if folder.starts_with("/proc") && folder.ends_with("fd") {
                    return Ok(Place::OpenElsewhere(place));
                }
            }
            match std::fs::read_link(&place) {
                Ok(_) if !may_follow(&place, &folder)? => {
                    let why = format!(
                        "{} is another user's symbolic link, in a folder everyone can write to",
                        place.display()
                    );
                    let denied = std::io::ErrorKind::PermissionDenied;
                    return Err(std::io::Error::new(denied, why));
                }
                Ok(target) => place = folder.join(target),
                Err(_) => return Ok(Place::Path(place)),
            }
        }
        Err(std::io::Error::other(
            "too many symbolic links, one to another",
        ))
    }
}

/// Write `text` to `path` whole or not at all, as [`NewFile`] does, so a reader never finds half of
/// it and a failed write leaves the old one. The directories it is in are made when they are missing.
///
/// # Errors
///
/// Whatever writing or renaming fails with, and a path that is there and is no file, such as
/// `/dev/null` or `/dev/stdin`: a rename would put one in its place. `what` and the path name it. A
/// symbolic link is followed as [`Place::of`] does.
pub(crate) fn replace(path: &Path, text: &str, what: &'static str) -> Result<()> {
    let named = |e: std::io::Error| error(what, path, e);
    let at = match Place::of(path).map_err(named)? {
        Place::Path(at) if !std::fs::metadata(&at).is_ok_and(|m| !m.is_file()) => at,
        _ => return Err(error(what, path, "is there, and is not a file")),
    };
    if let Some(parent) = at.parent().filter(|p| !p.as_os_str().is_empty()) {
        std::fs::create_dir_all(parent).map_err(named)?;
    }
    let mut file = NewFile::create(what, &at)?;
    file.writer().write_all(text.as_bytes()).map_err(named)?;
    file.commit()
}

/// What went wrong with the file at `path`, which `what` says it is.
pub(crate) fn error(what: &str, path: &Path, why: impl std::fmt::Display) -> EngineError {
    EngineError::Other(format!("{what} {}: {why}", path.display()))
}

/// A different 64-bit value on every call, from the random keys std seeds a `HashMap` with: no
/// crate needed for a name that only has to differ from its neighbours.
fn random_suffix() -> u64 {
    use std::hash::{BuildHasher, Hasher};
    std::collections::hash_map::RandomState::new()
        .build_hasher()
        .finish()
}

/// A file written under a temporary name beside its destination, and renamed over it only when it is
/// whole: `--out`'s, a baseline, a checksum's state.
///
/// What fails removes the temporary file and leaves the destination as it was, which matters
/// most for the binary formats: a Parquet file cut off before its footer is not a shorter file but
/// an unreadable one. Beside the destination because a rename is only atomic within one file
/// system. A run killed outright (Ctrl-C included, as the CLI has no signal handler) still leaves
/// the destination as it was, but the hidden temporary file stays behind.
///
/// On Unix the temporary file is private (0600) from the moment it exists, and at the rename it
/// takes the destination's permission bits, as a destination a shell redirect truncates keeps
/// them: a report made private stays private. A new destination gets what a plain create gives
/// it. Ownership, ACLs and the setuid, setgid and sticky bits are not carried over. A mounted
/// share can let no one but its owner change a file's bits. A new destination then has the share's,
/// and one that was there with other bits is left as it was, with an error.
///
/// A symbolic link has been followed before ([`Place::of`]), as a redirect follows it: the file it
/// leads to is replaced or made, and the link stays.
pub(crate) struct NewFile {
    /// What the file is, for what is said of it: `--out`, `the state`.
    what: &'static str,
    pub(crate) dest: PathBuf,
    pub(crate) tmp: PathBuf,
    file: Option<std::io::BufWriter<std::fs::File>>,
    committed: bool,
    /// The permission bits a file created plainly here gets, the umask applied: what a
    /// destination that does not exist yet is given at the rename.
    #[cfg(unix)]
    created_mode: u32,
}

impl NewFile {
    /// Refuse a directory or a path that names no file, then create the temporary file beside
    /// `dest`.
    pub(crate) fn create(what: &'static str, dest: &Path) -> Result<NewFile> {
        NewFile::create_with(what, dest, random_suffix)
    }

    /// [`NewFile::create`], drawing each temporary name's suffix from `suffix`, which a test
    /// chooses.
    pub(crate) fn create_with(
        what: &'static str,
        dest: &Path,
        mut suffix: impl FnMut() -> u64,
    ) -> Result<NewFile> {
        let named = |why: String| error(what, dest, why);
        if dest.is_dir() {
            return Err(named("is a directory".to_string()));
        }
        if dest.file_name().is_none() {
            return Err(named("names no file".to_string()));
        }
        // The process ID alone is not a unique name: a run killed before its rename leaves its file
        // behind, and in a container lakeleto is PID 1 on every run, so the next run would find
        // that file and stop. Two containers writing to one volume can both be PID 1 at the same
        // time, too. So the name carries a random suffix, the file is created exclusively, and a
        // name already taken is a reason to draw another, never to delete a file that may be in
        // use. Any other failure, such as a directory that does not exist, is final. The name is
        // the same length whatever the destination is called, so a destination named as long as
        // the file system allows still has a temporary name beside it.
        let mut created = None;
        for _ in 0..8 {
            let tmp = dest.with_file_name(format!(
                ".lakeleto.{}-{:016x}.tmp",
                std::process::id(),
                suffix()
            ));
            match std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&tmp)
            {
                Ok(file) => {
                    created = Some((tmp, file));
                    break;
                }
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
                Err(e) => return Err(named(e.to_string())),
            }
        }
        let (tmp, file) = created
            .ok_or_else(|| named("eight temporary names beside it were all taken".to_string()))?;
        #[cfg_attr(not(unix), allow(unused_mut))]
        let mut out = NewFile {
            what,
            dest: dest.to_path_buf(),
            tmp,
            file: Some(std::io::BufWriter::new(file)),
            committed: false,
            #[cfg(unix)]
            created_mode: 0,
        };
        // Built first, so that if this fails the file is removed as the value drops.
        #[cfg(unix)]
        out.make_private().map_err(|e| named(e.to_string()))?;
        Ok(out)
    }

    /// Note what a plain create gave the file, then make it private: no one else reads the output
    /// while it is written, or after a killed run leaves it behind.
    #[cfg(unix)]
    fn make_private(&mut self) -> std::io::Result<()> {
        use std::os::unix::fs::PermissionsExt;
        let file = self.file.as_ref().expect("made private once").get_ref();
        let created = file.metadata()?.permissions().mode() & 0o777;
        self.created_mode = created;
        match file.set_permissions(std::fs::Permissions::from_mode(0o600)) {
            Err(e) if e.kind() == std::io::ErrorKind::PermissionDenied => Ok(()),
            done => done,
        }
    }

    /// Where the output is written until [`NewFile::commit`].
    pub(crate) fn writer(&mut self) -> &mut std::io::BufWriter<std::fs::File> {
        self.file
            .as_mut()
            .expect("written only before it is committed")
    }

    /// Flush the file to disk and rename it over the destination.
    pub(crate) fn commit(mut self) -> Result<()> {
        let named = |why: String| error(self.what, &self.dest, why);
        let file = self.file.take().expect("committed once");
        let file = file
            .into_inner()
            .map_err(|e| named(e.error().to_string()))?;
        file.sync_all().map_err(|e| named(e.to_string()))?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = match std::fs::metadata(&self.dest) {
                Ok(existing) => existing.permissions().mode() & 0o777,
                Err(_) => self.created_mode,
            };
            let has = file.metadata().map_err(|e| named(e.to_string()))?;
            if has.permissions().mode() & 0o777 != mode {
                file.set_permissions(std::fs::Permissions::from_mode(mode))
                    .map_err(|e| named(e.to_string()))?;
            }
        }
        // Closed before the rename, which Windows refuses on a file that is still open.
        drop(file);
        std::fs::rename(&self.tmp, &self.dest).map_err(|e| named(e.to_string()))?;
        self.committed = true;
        Ok(())
    }
}

impl Drop for NewFile {
    fn drop(&mut self) {
        if !self.committed {
            self.file.take();
            let _ = std::fs::remove_file(&self.tmp);
        }
    }
}

/// Whether the symbolic link `link` in `folder` is to be followed: see [`Place::of`].
#[cfg(unix)]
fn may_follow(link: &Path, folder: &Path) -> std::io::Result<bool> {
    use std::os::unix::fs::MetadataExt;
    let (owner, folder) = (std::fs::symlink_metadata(link)?.uid(), folder.metadata()?);
    // SAFETY: it takes nothing and always succeeds.
    let own = unsafe { libc::geteuid() };
    Ok(folder.mode() & 0o1002 != 0o1002 || owner == own || owner == folder.uid())
}

#[cfg(not(unix))]
fn may_follow(_: &Path, _: &Path) -> std::io::Result<bool> {
    Ok(true)
}

/// Another handle on descriptor `number` of this process, which has the same place in the file.
#[cfg(unix)]
pub(crate) fn descriptor(number: i32) -> std::io::Result<std::fs::File> {
    use std::os::fd::{FromRawFd, OwnedFd};
    // SAFETY: `fcntl` takes any number, and fails on one that is not open. The descriptor it
    // answers with is new, and nothing else has it.
    let copy = unsafe { libc::fcntl(number, libc::F_DUPFD_CLOEXEC, 0) };
    if copy < 0 {
        return Err(std::io::Error::last_os_error());
    }
    Ok(unsafe { OwnedFd::from_raw_fd(copy) }.into())
}
