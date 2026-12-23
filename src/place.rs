//! Where a path that a command is to write to leads, with its symbolic links followed.

use std::path::{Path, PathBuf};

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
