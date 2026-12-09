//! Tables inside a ZIP archive, the way open data ships them: `archive.zip/member.csv`, or the
//! archive alone when it holds one table.
//!
//! A path whose nearest existing ancestor is a `.zip` file names a member of it: the rest of the
//! path, `/`-separated as ZIP names are. A member that is itself a ZIP (`outer.zip/inner.zip/t.csv`)
//! is opened in memory, under [`NESTED_MAX`]. A source keeps the archive as its path, so its size,
//! modification time and `--root` confinement are the archive's, and carries the member beside it
//! ([`crate::source::Source::member`]).
//!
//! A member is handed to its reader as a [`RemoteObject`] whose bytes are the member's, inflated
//! as they are read: every reader that reads an object as its bytes arrive reads a member with no
//! code of its own, and SQL reads one in passes, as it reads a compressed file. A read stops at
//! `--max-decompressed`, the guard a compressed file has, and fails when the member's bytes do not
//! match its checksum. Stored and deflated members are read; an encrypted member, another method,
//! and a format that is read by seeking (Parquet, Arrow) are refused by name.

use std::path::{Path, PathBuf};

use crate::error::{EngineError, Result};
use crate::source::Format;

/// The file extension that names an archive.
pub(crate) const EXTENSION: &str = "zip";

/// The most bytes a ZIP inside a ZIP is inflated to, to be opened in memory: well under
/// `--max-decompressed`, since the inner archive is held whole rather than streamed.
#[cfg_attr(not(feature = "zip"), allow(dead_code))]
pub(crate) const NESTED_MAX: u64 = 512 * 1024 * 1024;

/// The most archives opened inside an archive, one in another: `bank.zip` in
/// `bank+marketing.zip` is one. A ZIP nested deeper is refused before it is inflated, so a chain
/// of thousands of tiny archives costs a few reads, not a stack or a heap.
#[cfg_attr(not(feature = "zip"), allow(dead_code))]
pub(crate) const MAX_NESTING: usize = 4;

/// Whether `path`'s name says it is an archive.
pub(crate) fn is_archive_name(path: &Path) -> bool {
    path.extension()
        .and_then(|e| e.to_str())
        .is_some_and(|e| e.eq_ignore_ascii_case(EXTENSION))
}

/// Where `path` names a table in an archive: the archive file and the member's path in it, `/`
/// between nested archives. `None` when it names no archive: a path that exists and is not one,
/// or one no ancestor of which is an archive file. An archive named alone resolves to its one
/// table, and a member that is an archive to the one table inside it; either is refused, listing
/// what is there, when there is not exactly one.
pub(crate) fn locate(path: &Path) -> Result<Option<(PathBuf, String)>> {
    let (archive, rest) = if path.is_file() {
        if !is_archive_name(path) {
            return Ok(None);
        }
        (path.to_path_buf(), String::new())
    } else if path.exists() {
        return Ok(None);
    } else {
        match split(path) {
            Some(found) => found,
            None => return Ok(None),
        }
    };
    imp::member(&archive, &rest).map(|member| Some((archive, member)))
}

/// The browser's listing of an archive, or of a folder in one: its tables as files at the paths
/// they are read by (`data.zip/iris.csv`), its folders and the archives inside it as folders, and
/// nothing else. `None` when `path` is neither an archive nor a path inside one.
pub(crate) fn listing(path: &Path) -> Result<Option<crate::source::DirListing>> {
    let (archive, rest) = if path.is_file() && is_archive_name(path) {
        (path.to_path_buf(), String::new())
    } else if path.exists() {
        return Ok(None);
    } else {
        match split(path) {
            Some(found) => found,
            None => return Ok(None),
        }
    };
    imp::browse(&archive, &rest).map(Some)
}

/// The archive file `path` is under, and the rest of `path` below it, joined by `/`: `None` when
/// the nearest ancestor of `path` that exists is not an archive file.
fn split(path: &Path) -> Option<(PathBuf, String)> {
    let mut below = Vec::new();
    let mut at = path;
    loop {
        if at.exists() {
            if !at.is_file() || !is_archive_name(at) || below.is_empty() {
                return None;
            }
            below.reverse();
            return Some((at.to_path_buf(), below.join("/")));
        }
        below.push(at.file_name()?.to_string_lossy().into_owned());
        at = at.parent().filter(|p| !p.as_os_str().is_empty())?;
    }
}

/// Whether a member of `format` can be read from an archive: read front to back, as a member's
/// bytes arrive. Parquet, Arrow and Avro are read by seeking in the file, which an inflated member
/// cannot do but from its start each time.
pub(crate) fn readable_in_archive(format: Format) -> bool {
    !matches!(
        format,
        Format::Parquet
            | Format::Arrow
            | Format::Avro
            | Format::Iceberg
            | Format::Delta
            | Format::Database
    ) && crate::format::reader(format).is_some()
}

/// Why a member of `format` named `member` is not read from `archive`.
#[cfg_attr(not(feature = "zip"), allow(dead_code))]
fn seek_only(archive: &Path, member: &str, format: Format) -> EngineError {
    EngineError::UnsupportedFormat {
        detail: format!(
            "{member} in {} is {format}, which is read by seeking in the file: extract it from \
             the archive first",
            archive.display()
        ),
    }
}

/// Why a build without `zip` reads no table in `archive`.
#[cfg_attr(feature = "zip", allow(dead_code))]
pub(crate) fn needs_zip(archive: &Path) -> EngineError {
    EngineError::UnsupportedFormat {
        detail: format!(
            "{} is a ZIP archive: reading the tables inside one needs the `zip` feature \
             (`cargo install lakeleto --features zip`), which the release binaries and the image \
             have",
            archive.display()
        ),
    }
}

/// Hand the table `member` of the archive at `archive` to `f`, as its inflated bytes, at most
/// `--max-decompressed` of them.
pub(crate) fn with_member<T>(
    archive: &Path,
    member: &str,
    f: impl FnOnce(crate::format::Input<'_>) -> Result<T>,
) -> Result<T> {
    #[cfg(feature = "zip")]
    {
        let found = Member::open_in(archive, member, crate::source::max_decompressed())?;
        f(crate::format::Input::Object(&found)).map_err(|e| found.or_too_large(e))
    }
    #[cfg(not(feature = "zip"))]
    {
        let _ = (member, f);
        Err(needs_zip(archive))
    }
}

#[cfg(not(feature = "zip"))]
mod imp {
    use super::*;

    /// A build without `zip` refuses an archive by saying how to read it.
    pub(super) fn member(archive: &Path, _rest: &str) -> Result<String> {
        Err(needs_zip(archive))
    }

    pub(super) fn browse(archive: &Path, _rest: &str) -> Result<crate::source::DirListing> {
        Err(needs_zip(archive))
    }
}

#[cfg(feature = "zip")]
pub(crate) use imp::Member;

#[cfg(feature = "zip")]
mod imp {
    use std::fs::File;
    use std::io::{BufRead, BufReader, Cursor, Read, Seek, SeekFrom};
    use std::ops::Range;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;

    use super::*;
    use crate::format::{RemoteObject, Weighed};

    /// What a member's bytes are read through.
    const BUFFER: usize = 64 * 1024;

    /// The most bytes of archives inside archives kept inflated between reads, so each request
    /// on a member of one (a schema, a window of rows, a listing) does not inflate it again.
    const NESTED_BUDGET: usize = 256 * 1024 * 1024;

    /// Archives inside archives, inflated, by [`Holder::key`] and the member's place.
    static NESTED: Weighed<String, Vec<u8>> = Weighed::new(NESTED_BUDGET);

    #[cfg(test)]
    thread_local! {
        /// Archives inside archives inflated on this thread, for the tests that one is inflated
        /// once a version.
        static INFLATED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    }

    /// Most members listed by name in a message.
    const LISTED: usize = 12;

    /// Where an archive's own bytes are: a file, or the inflated bytes of an archive inside one,
    /// with the [`Holder::key`] they were inflated under.
    #[derive(Debug, Clone)]
    enum Holder {
        File(PathBuf),
        Bytes(Arc<Vec<u8>>, Option<Arc<str>>),
    }

    impl Holder {
        fn open(&self) -> Result<Box<dyn ReadSeek + '_>> {
            Ok(match self {
                Holder::File(path) => Box::new(File::open(path)?),
                Holder::Bytes(bytes, _) => Box::new(Cursor::new(bytes.as_slice())),
            })
        }

        /// What these bytes are, to keep what is inflated from them by: the file as of its
        /// length and modification time, or the archive and member they were inflated from.
        /// `None` when the file's version cannot be read, and then nothing is kept.
        fn key(&self) -> Option<String> {
            match self {
                Holder::File(path) => {
                    let meta = std::fs::metadata(path).ok()?;
                    let modified = meta
                        .modified()
                        .ok()?
                        .duration_since(std::time::UNIX_EPOCH)
                        .ok()?
                        .as_nanos();
                    Some(format!("{}@{}:{modified}", path.display(), meta.len()))
                }
                Holder::Bytes(_, key) => key.as_deref().map(str::to_string),
            }
        }

        /// The archive's members, as its central directory lists them.
        fn entries(&self, shown: &str) -> Result<Vec<Entry>> {
            let mut zip = zip::ZipArchive::new(self.open()?).map_err(|e| bad(shown, e))?;
            let mut out = Vec::with_capacity(zip.len());
            for i in 0..zip.len() {
                let file = zip.by_index_raw(i).map_err(|e| bad(shown, e))?;
                if !file.is_file() {
                    continue;
                }
                let start = file
                    .data_start()
                    .ok_or_else(|| EngineError::UnsupportedFormat {
                        detail: format!("{shown}: a member's data could not be found"),
                    })?;
                out.push(Entry {
                    name: file.name().map_err(|e| bad(shown, e))?.into_owned(),
                    method: match file.compression() {
                        zip::CompressionMethod::Stored => Method::Stored,
                        zip::CompressionMethod::Deflated => Method::Deflated,
                        other => Method::Other(format!("{other:?}")),
                    },
                    encrypted: file.encrypted(),
                    start,
                    stored: file.compressed_size(),
                    size: file.size(),
                    crc: file.crc32(),
                });
            }
            Ok(out)
        }
    }

    trait ReadSeek: Read + Seek {}
    impl<T: Read + Seek> ReadSeek for T {}

    #[derive(Debug, Clone, PartialEq)]
    enum Method {
        Stored,
        Deflated,
        Other(String),
    }

    /// One member, as the central directory describes it.
    #[derive(Debug, Clone)]
    struct Entry {
        name: String,
        method: Method,
        encrypted: bool,
        /// Where its stored bytes start in the archive.
        start: u64,
        /// Its stored (compressed) size.
        stored: u64,
        /// Its size, inflated, as the directory declares it.
        size: u64,
        crc: u32,
    }

    /// A member that is not there: a file not found, as a path that is not there is.
    fn not_found(what: String) -> EngineError {
        EngineError::Io(std::io::Error::new(std::io::ErrorKind::NotFound, what))
    }

    /// An archive that cannot be read as one, named.
    fn bad(shown: &str, e: zip::result::ZipError) -> EngineError {
        EngineError::UnsupportedFormat {
            detail: format!("{shown} is not a ZIP archive Lakeleto can read: {e}"),
        }
    }

    /// What a member is to a reader: a table of a format read from an archive, an archive to look
    /// inside, or neither (documentation, a hidden file, `__MACOSX`).
    enum Kind {
        Table(Format),
        Archive,
        Other,
    }

    fn kind(name: &str) -> Kind {
        let hidden = name
            .split('/')
            .any(|part| part.starts_with('.') || part == "__MACOSX");
        if hidden {
            return Kind::Other;
        }
        let path = Path::new(name);
        if is_archive_name(path) {
            return Kind::Archive;
        }
        match crate::source::format_from_name(path) {
            Some((format, None)) if readable_in_archive(format) => Kind::Table(format),
            _ => Kind::Other,
        }
    }

    /// The member `rest` names in the archive at `archive` (its one table when `rest` is empty),
    /// as the full `/`-joined path through any archive inside it.
    pub(super) fn member(archive: &Path, rest: &str) -> Result<String> {
        let (_, _, chain) = walk(
            Holder::File(archive.to_path_buf()),
            &archive_name(archive),
            rest,
            0,
        )?;
        Ok(chain)
    }

    fn archive_name(archive: &Path) -> String {
        archive.display().to_string()
    }

    /// The listing of the folder `rest` in the archive at `archive`: see [`super::listing`].
    pub(super) fn browse(archive: &Path, rest: &str) -> Result<crate::source::DirListing> {
        use crate::source::{DirEntry, DirListing};
        let shown = archive_name(archive);
        let mut holder = Holder::File(archive.to_path_buf());
        let mut inner = shown.clone();
        let mut folder = rest.trim_end_matches('/').to_string();
        let mut depth = 0;
        // Into each archive the folder is inside of.
        'outer: loop {
            let entries = holder.entries(&inner)?;
            let mut cut = folder.len();
            loop {
                let head = &folder[..cut];
                if let Some(entry) = entries
                    .iter()
                    .find(|e| e.name == head && is_archive_name(Path::new(head)))
                {
                    refuse_unreadable(&inner, entry)?;
                    refuse_deeper(&inner, entry, depth)?;
                    holder = inflate_whole(&holder, &inner, entry)?;
                    depth += 1;
                    inner = format!("{inner}/{head}");
                    folder = folder[cut..].trim_start_matches('/').to_string();
                    continue 'outer;
                }
                match head.rfind('/') {
                    Some(at) => cut = at,
                    None => break 'outer,
                }
            }
        }
        let entries = holder.entries(&inner)?;
        let prefix = if folder.is_empty() {
            String::new()
        } else {
            format!("{folder}/")
        };
        let mut out: Vec<DirEntry> = Vec::new();
        let mut seen = std::collections::HashSet::new();
        for entry in &entries {
            let Some(below) = entry.name.strip_prefix(&prefix) else {
                continue;
            };
            let (first, deeper) = match below.split_once('/') {
                Some((first, _)) => (first, true),
                None => (below, false),
            };
            if first.is_empty() || first.starts_with('.') || first == "__MACOSX" {
                continue;
            }
            let path = format!("{inner}/{prefix}{first}");
            if deeper || is_archive_name(Path::new(first)) {
                if seen.insert(first.to_string()) {
                    out.push(DirEntry {
                        name: first.to_string(),
                        path,
                        kind: "dir",
                        format: None,
                        size: (!deeper).then_some(entry.size),
                    });
                }
            } else if let Kind::Table(format) = kind(&entry.name) {
                out.push(DirEntry {
                    name: first.to_string(),
                    path,
                    kind: "file",
                    format: Some(format.as_str().to_string()),
                    size: Some(entry.size),
                });
            }
        }
        crate::source::hide_notes(&mut out);
        out.sort_by(|a, b| {
            (a.kind == "file").cmp(&(b.kind == "file")).then_with(|| {
                a.name
                    .to_ascii_lowercase()
                    .cmp(&b.name.to_ascii_lowercase())
            })
        });
        let here = if rest.is_empty() {
            shown.clone()
        } else {
            format!("{shown}/{}", rest.trim_end_matches('/'))
        };
        let parent = Path::new(&here).parent().map(|p| p.display().to_string());
        Ok(DirListing {
            dir: here,
            parent,
            entries: out,
        })
    }

    /// The archive holding the member `rest` names, its entry and its full path below `holder`;
    /// an empty `rest`, or one naming an archive, is that archive's one table. `holder` is
    /// `depth` archives inside the file.
    fn walk(
        holder: Holder,
        shown: &str,
        rest: &str,
        depth: usize,
    ) -> Result<(Holder, Entry, String)> {
        let entries = holder.entries(shown)?;
        if rest.is_empty() {
            let entry = pick(shown, &entries)?;
            return into(holder, shown, entry, "", depth);
        }
        if let Some(entry) = entries.iter().find(|e| e.name == rest) {
            return into(holder, shown, entry.clone(), "", depth);
        }
        // A member inside an archive inside this one: the longest name before the rest that is an
        // archive here.
        let mut cut = rest.len();
        while let Some(at) = rest[..cut].rfind('/') {
            let (head, tail) = (&rest[..at], &rest[at + 1..]);
            if let Some(entry) = entries
                .iter()
                .find(|e| e.name == head && is_archive_name(Path::new(head)))
            {
                return into(holder, shown, entry.clone(), tail, depth);
            }
            cut = at;
        }
        Err(not_found(format!(
            "{shown} has no member {rest}{}",
            listing(&entries)
        )))
    }

    /// `entry` of `holder`, which is `depth` archives inside the file: read as it is, or — an
    /// archive — looked inside for `rest`.
    fn into(
        holder: Holder,
        shown: &str,
        entry: Entry,
        rest: &str,
        depth: usize,
    ) -> Result<(Holder, Entry, String)> {
        refuse_unreadable(shown, &entry)?;
        match kind(&entry.name) {
            Kind::Archive => {
                refuse_deeper(shown, &entry, depth)?;
                let opened = inflate_whole(&holder, shown, &entry)?;
                // This walk's hold on the archive it came from ends here, before it goes down;
                // what NESTED keeps of the levels it inflated stays within its budget.
                drop(holder);
                let inner = format!("{shown}/{}", entry.name);
                let (holder, found, chain) = walk(opened, &inner, rest, depth + 1)?;
                Ok((holder, found, format!("{}/{chain}", entry.name)))
            }
            Kind::Table(_) | Kind::Other if !rest.is_empty() => Err(not_found(format!(
                "{shown}/{} is not an archive: it has no member {rest}",
                entry.name
            ))),
            Kind::Table(format) => {
                if !readable_in_archive(format) {
                    return Err(seek_only(Path::new(shown), &entry.name, format));
                }
                let name = entry.name.clone();
                Ok((holder, entry, name))
            }
            Kind::Other => match crate::source::format_from_name(Path::new(&entry.name)) {
                Some((format, None)) if !readable_in_archive(format) => {
                    Err(seek_only(Path::new(shown), &entry.name, format))
                }
                Some((_, Some(_))) => Err(EngineError::UnsupportedFormat {
                    detail: format!(
                        "{} in {shown} is compressed inside the archive: extract it first",
                        entry.name
                    ),
                }),
                _ => Err(EngineError::UnsupportedFormat {
                    detail: format!(
                        "{} in {shown} is no table Lakeleto reads (by its name)",
                        entry.name
                    ),
                }),
            },
        }
    }

    /// Whether a table member's name is one plain text is also written under (`.txt`, `.dat`,
    /// `.test`), or a YAML file's: such a member is the archive's table only when nothing else
    /// is, as a dataset often ships its notes as `.txt` and its settings as YAML beside its data.
    fn weak(name: &str) -> bool {
        let ext = Path::new(name)
            .extension()
            .and_then(|e| e.to_str())
            .map(str::to_ascii_lowercase);
        matches!(
            ext.as_deref(),
            Some("txt" | "dat" | "test" | "yaml" | "yml")
        )
    }

    /// The archive's one table — counting `.txt`, `.dat` and `.test` only when it holds no other —
    /// or its one archive when it holds no table: refused, listing what it holds, when there is
    /// not exactly one.
    fn pick(shown: &str, entries: &[Entry]) -> Result<Entry> {
        let all: Vec<&Entry> = entries
            .iter()
            .filter(|e| matches!(kind(&e.name), Kind::Table(_)))
            .collect();
        let strong: Vec<&Entry> = all.iter().copied().filter(|e| !weak(&e.name)).collect();
        let tables = if strong.is_empty() { all } else { strong };
        let archives: Vec<&Entry> = entries
            .iter()
            .filter(|e| matches!(kind(&e.name), Kind::Archive))
            .collect();
        match (tables.as_slice(), archives.as_slice()) {
            ([one], _) | ([], [one]) => Ok((*one).clone()),
            ([], []) => Err(EngineError::UnsupportedFormat {
                detail: format!("{shown} holds no table Lakeleto reads{}", listing(entries)),
            }),
            ([], many) => Err(EngineError::UnsupportedFormat {
                detail: format!(
                    "{shown} holds {} archives and no table: open one by its path — {}",
                    many.len(),
                    names(shown, many)
                ),
            }),
            (many, _) => Err(EngineError::UnsupportedFormat {
                detail: format!(
                    "{shown} holds {} tables: open one by its path — {}",
                    many.len(),
                    names(shown, many)
                ),
            }),
        }
    }

    fn names(shown: &str, entries: &[&Entry]) -> String {
        let mut out: Vec<String> = entries
            .iter()
            .take(LISTED)
            .map(|e| format!("{shown}/{}", e.name))
            .collect();
        if entries.len() > LISTED {
            out.push(format!("and {} more", entries.len() - LISTED));
        }
        out.join(", ")
    }

    /// `: it holds a, b, …` for a message, or nothing for an empty archive.
    fn listing(entries: &[Entry]) -> String {
        if entries.is_empty() {
            return " (it is empty)".to_string();
        }
        let mut shown: Vec<&str> = entries
            .iter()
            .take(LISTED)
            .map(|e| e.name.as_str())
            .collect();
        let more = entries.len().saturating_sub(LISTED);
        let more = if more > 0 {
            format!(" and {more} more")
        } else {
            String::new()
        };
        shown.sort_unstable();
        format!(": it holds {}{more}", shown.join(", "))
    }

    /// An archive `entry` of one that is already `depth` archives inside the file, refused when
    /// opening it would go past [`MAX_NESTING`].
    fn refuse_deeper(shown: &str, entry: &Entry, depth: usize) -> Result<()> {
        if depth < MAX_NESTING {
            return Ok(());
        }
        Err(EngineError::UnsupportedFormat {
            detail: format!(
                "{shown}/{} is nested {} ZIPs deep: Lakeleto opens ZIPs inside ZIPs \
                 {MAX_NESTING} deep at most; extract it first",
                entry.name,
                depth + 1
            ),
        })
    }

    fn refuse_unreadable(shown: &str, entry: &Entry) -> Result<()> {
        if entry.encrypted {
            return Err(EngineError::UnsupportedFormat {
                detail: format!(
                    "{} in {shown} is encrypted: Lakeleto does not read encrypted archives",
                    entry.name
                ),
            });
        }
        if let Method::Other(method) = &entry.method {
            return Err(EngineError::UnsupportedFormat {
                detail: format!(
                    "{} in {shown} is compressed with {method}: Lakeleto reads stored and \
                     deflated members; extract it first",
                    entry.name
                ),
            });
        }
        Ok(())
    }

    /// An archive inside an archive, inflated whole to be opened: refused past [`NESTED_MAX`]
    /// (or `--max-decompressed`, when lower) by its declared size before a byte is inflated, and
    /// by the bytes themselves should the declaration lie. Inflated once a version of the file:
    /// kept in [`NESTED`], when it fits its budget, for the next request on it, and requests that
    /// miss together wait for one inflation.
    fn inflate_whole(holder: &Holder, shown: &str, entry: &Entry) -> Result<Holder> {
        let cap = NESTED_MAX.min(crate::source::max_decompressed());
        let uri = format!("{shown}/{}", entry.name);
        // Before the cache too: what it keeps is exactly the declared size (checked as it was
        // inflated), so bytes kept under a cap since lowered are refused here.
        if entry.size > cap {
            return Err(EngineError::TooLarge(crate::format::codec::too_large(
                &uri, cap,
            )));
        }
        let key = holder.key().map(|k| {
            format!(
                "{k}/{}@{}:{}:{:08x}",
                entry.name, entry.start, entry.size, entry.crc
            )
        });
        let inflate = || -> Result<(Vec<u8>, Option<usize>)> {
            #[cfg(test)]
            INFLATED.with(|n| n.set(n.get() + 1));
            let member = Member::new(holder.clone(), entry.clone(), uri.clone(), cap);
            let mut out = Vec::with_capacity(usize::try_from(entry.size).unwrap_or(0));
            member
                .open(None)?
                .read_to_end(&mut out)
                .map_err(|e| member.or_too_large(EngineError::Io(e)))?;
            let weight = out.capacity();
            Ok((out, Some(weight)))
        };
        let bytes = match &key {
            Some(key) => NESTED.get_or_load(key, inflate)?,
            None => Arc::new(inflate()?.0),
        };
        Ok(Holder::Bytes(bytes, key.map(Arc::from)))
    }

    /// One member of an archive, read as its inflated bytes — see the module docs.
    #[derive(Debug)]
    pub(crate) struct Member {
        holder: Holder,
        entry: Entry,
        uri: String,
        version: String,
        cap: u64,
        /// Set by a read that went past `cap`, so the error it ends with is reported as the limit.
        tripped: AtomicBool,
    }

    impl Member {
        fn new(holder: Holder, entry: Entry, uri: String, cap: u64) -> Member {
            Member {
                version: format!("zip:{}:{}:{:08x}", entry.start, entry.size, entry.crc),
                holder,
                entry,
                uri,
                cap,
                tripped: AtomicBool::new(false),
            }
        }

        /// The member `member` of the archive at `archive`, read as at most `cap` bytes. Its
        /// version is the archive file's (length and modification time) and the member's place,
        /// size and checksum in it, so what a reader learns of one member is never applied to
        /// another, nor to the same name in a changed archive.
        pub(crate) fn open_in(archive: &Path, member: &str, cap: u64) -> Result<Member> {
            let shown = archive_name(archive);
            let (holder, entry, _) = walk(Holder::File(archive.to_path_buf()), &shown, member, 0)?;
            let meta = std::fs::metadata(archive)?;
            let modified = meta
                .modified()
                .ok()
                .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
                .map_or(0, |d| d.as_nanos());
            let mut found = Member::new(holder, entry, format!("{shown}/{member}"), cap);
            found.version = format!("{}@{modified}:{}", meta.len(), found.version);
            Ok(found)
        }

        /// `e`, or — when a read of this member went past the cap, which is then why it failed —
        /// the error that names the limit.
        pub(crate) fn or_too_large(&self, e: EngineError) -> EngineError {
            if self.tripped.load(Ordering::SeqCst) {
                return EngineError::TooLarge(crate::format::codec::too_large(&self.uri, self.cap));
            }
            e
        }

        /// The member's stored bytes, from the archive.
        fn stored(&self) -> Result<Box<dyn Read + Send + '_>> {
            Ok(match &self.holder {
                Holder::File(path) => {
                    let mut file = File::open(path)?;
                    file.seek(SeekFrom::Start(self.entry.start))?;
                    Box::new(file.take(self.entry.stored))
                }
                Holder::Bytes(bytes, _) => {
                    let start = usize::try_from(self.entry.start).unwrap_or(usize::MAX);
                    let end = start
                        .saturating_add(usize::try_from(self.entry.stored).unwrap_or(usize::MAX));
                    let slice =
                        bytes
                            .get(start..end)
                            .ok_or_else(|| EngineError::UnsupportedFormat {
                                detail: format!("{} lies outside its archive", self.uri),
                            })?;
                    Box::new(slice)
                }
            })
        }
    }

    impl RemoteObject for Member {
        fn uri(&self) -> &str {
            &self.uri
        }

        fn identity(&self) -> &str {
            ""
        }

        fn size(&self) -> u64 {
            self.entry.size
        }

        fn version(&self) -> &str {
            &self.version
        }

        /// The member's inflated bytes, or those in `range` of them: read from the start, as an
        /// inflated stream can only be.
        fn open(&self, range: Option<Range<u64>>) -> Result<Box<dyn BufRead + Send + '_>> {
            let stored = self.stored()?;
            let inflated: Box<dyn Read + Send + '_> = match self.entry.method {
                Method::Deflated => Box::new(flate2::read::DeflateDecoder::new(stored)),
                _ => stored,
            };
            let mut reader = BufReader::with_capacity(
                BUFFER,
                Checked {
                    inner: inflated,
                    hasher: crc32fast::Hasher::new(),
                    read: 0,
                    member: self,
                },
            );
            let Some(range) = range else {
                return Ok(Box::new(reader));
            };
            std::io::copy(&mut (&mut reader).take(range.start), &mut std::io::sink())?;
            Ok(Box::new(reader.take(range.end.saturating_sub(range.start))))
        }
    }

    /// A member's inflated bytes: stopped with an error at the cap, and checked against the
    /// member's declared size and checksum at their end.
    struct Checked<'a, R> {
        inner: R,
        hasher: crc32fast::Hasher,
        read: u64,
        member: &'a Member,
    }

    impl<R: Read> Read for Checked<'_, R> {
        fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
            let member = self.member;
            let left = member.cap.saturating_sub(self.read);
            if left == 0 {
                let mut one = [0u8; 1];
                if self.inner.read(&mut one)? == 0 {
                    return self.end();
                }
                member.tripped.store(true, Ordering::SeqCst);
                return Err(std::io::Error::other(crate::format::codec::too_large(
                    &member.uri,
                    member.cap,
                )));
            }
            let want = buf.len().min(usize::try_from(left).unwrap_or(usize::MAX));
            let n = self.inner.read(&mut buf[..want]).map_err(|e| {
                std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!("{} cannot be inflated: {e}", member.uri),
                )
            })?;
            if n == 0 {
                return self.end();
            }
            self.hasher.update(&buf[..n]);
            self.read += n as u64;
            Ok(n)
        }
    }

    impl<R> Checked<'_, R> {
        /// The end of the member: its bytes must be the size and checksum its directory declares.
        fn end(&mut self) -> std::io::Result<usize> {
            let member = self.member;
            let crc = std::mem::take(&mut self.hasher).finalize();
            if self.read != member.entry.size || crc != member.entry.crc {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!(
                        "{} is damaged: {} bytes with checksum {crc:08x}, where its archive says \
                         {} bytes with checksum {:08x}",
                        member.uri, self.read, member.entry.size, member.entry.crc
                    ),
                ));
            }
            // Ended once: a later read is the end again, not a second check of no bytes.
            self.hasher = crc32fast::Hasher::new_with_initial_len(crc, self.read);
            Ok(0)
        }
    }

    #[cfg(test)]
    mod tests {
        use super::*;
        use std::io::Write;
        use zip::write::SimpleFileOptions;

        /// An archive at `path` holding `members` (name, bytes), deflated unless `stored`.
        pub(crate) fn write_zip(path: &Path, members: &[(&str, &[u8])], stored: bool) {
            let mut zip = zip::ZipWriter::new(File::create(path).unwrap());
            let method = if stored {
                zip::CompressionMethod::Stored
            } else {
                zip::CompressionMethod::Deflated
            };
            for (name, bytes) in members {
                zip.start_file(
                    *name,
                    SimpleFileOptions::default().compression_method(method),
                )
                .unwrap();
                zip.write_all(bytes).unwrap();
            }
            zip.finish().unwrap();
        }

        fn zip_bytes(members: &[(&str, &[u8])]) -> Vec<u8> {
            let mut zip = zip::ZipWriter::new(Cursor::new(Vec::new()));
            for (name, bytes) in members {
                zip.start_file(*name, SimpleFileOptions::default()).unwrap();
                zip.write_all(bytes).unwrap();
            }
            zip.finish().unwrap().into_inner()
        }

        /// An archive with `n` archives one inside another before its table, `t.csv`.
        fn nest(n: usize) -> Vec<u8> {
            if n == 0 {
                return zip_bytes(&[("t.csv", b"a,b\n1,2\n")]);
            }
            zip_bytes(&[(&format!("z{n}.zip"), &nest(n - 1))])
        }

        /// The path of `t.csv` in [`nest`]`(n)`.
        fn nested_path(n: usize) -> String {
            (1..=n)
                .rev()
                .map(|k| format!("z{k}.zip/"))
                .chain(["t.csv".to_string()])
                .collect()
        }

        /// ZIPs inside ZIPs are opened four deep and no deeper. A fifth is refused, by its path
        /// or as the one table the archive leads to, and so is listing the folder it is.
        #[test]
        fn archives_are_opened_four_deep_and_no_deeper() {
            let dir = tempfile::tempdir().unwrap();
            let deepest = dir.path().join(format!("nest{MAX_NESTING}.zip"));
            std::fs::write(&deepest, nest(MAX_NESTING)).unwrap();
            let path = nested_path(MAX_NESTING);
            let by_path = locate(&deepest.join(&path)).unwrap().unwrap();
            assert_eq!(by_path, (deepest.clone(), path.clone()));
            assert_eq!(locate(&deepest).unwrap().unwrap().1, path);
            let member = Member::open_in(&deepest, &path, 1024).unwrap();
            assert_eq!(read(&member), "a,b\n1,2\n");
            let folder = path.trim_end_matches("/t.csv");
            let listed = super::super::listing(&deepest.join(folder))
                .unwrap()
                .unwrap();
            assert_eq!(listed.entries[0].name, "t.csv");

            let deeper = dir.path().join(format!("nest{}.zip", MAX_NESTING + 1));
            std::fs::write(&deeper, nest(MAX_NESTING + 1)).unwrap();
            let path = nested_path(MAX_NESTING + 1);
            for refused in [
                locate(&deeper.join(&path)).map(|_| ()),
                locate(&deeper).map(|_| ()),
                Member::open_in(&deeper, &path, 1024).map(|_| ()),
                super::super::listing(&deeper.join(path.trim_end_matches("/t.csv"))).map(|_| ()),
            ] {
                let err = refused.unwrap_err().to_string();
                assert!(err.contains("nested 5 ZIPs deep"), "{err}");
                assert!(err.contains("z1.zip"), "{err}");
            }
            // The folders above the fifth list as they did.
            let above = path.trim_end_matches("/z1.zip/t.csv");
            let listed = super::super::listing(&deeper.join(above)).unwrap().unwrap();
            assert_eq!(listed.entries[0].name, "z1.zip");
        }

        /// An archive inside an archive is inflated once a version of the file. Opening a
        /// member, finding the archive's one table and listing a folder in it again all use the
        /// bytes inflated the first time, until the file changes.
        #[test]
        fn an_archive_inside_an_archive_is_inflated_once_a_version() {
            let inflated = || INFLATED.with(std::cell::Cell::get);
            let dir = tempfile::tempdir().unwrap();
            let outer = dir.path().join("outer.zip");
            std::fs::write(&outer, nest(2)).unwrap();
            let path = nested_path(2);
            let before = inflated();
            assert_eq!(
                read(&Member::open_in(&outer, &path, 1024).unwrap()),
                "a,b\n1,2\n"
            );
            assert_eq!(inflated() - before, 2, "z2.zip, then z1.zip in it");
            assert_eq!(
                read(&Member::open_in(&outer, &path, 1024).unwrap()),
                "a,b\n1,2\n"
            );
            assert_eq!(locate(&outer).unwrap().unwrap().1, path);
            let listed = super::super::listing(&outer.join("z2.zip/z1.zip"))
                .unwrap()
                .unwrap();
            assert_eq!(listed.entries[0].name, "t.csv");
            assert_eq!(inflated() - before, 2, "nothing inflated again");

            // Another version of the file is inflated afresh, and read as it now is.
            let changed = zip_bytes(&[(
                "z2.zip",
                &zip_bytes(&[("z1.zip", &zip_bytes(&[("t.csv", b"a,b\n3,4\n5,6\n")]))]),
            )]);
            std::fs::write(&outer, changed).unwrap();
            let member = Member::open_in(&outer, &path, 1024).unwrap();
            assert_eq!(read(&member), "a,b\n3,4\n5,6\n");
            assert_eq!(inflated() - before, 4);
        }

        fn read(member: &Member) -> String {
            let mut s = String::new();
            member.open(None).unwrap().read_to_string(&mut s).unwrap();
            s
        }

        /// An archive with one table opens it, whatever else it holds; a member is read by its
        /// path, stored or deflated, and a range of it is the bytes in that range.
        #[test]
        fn a_member_is_read_by_its_path_or_as_the_archives_one_table() {
            let dir = tempfile::tempdir().unwrap();
            let csv = b"a,b\n1,2\n3,4\n";
            for stored in [false, true] {
                let zip = dir.path().join(format!("d{stored}.zip"));
                write_zip(
                    &zip,
                    &[
                        ("README.txt.docx", b"notes"),
                        (".old.csv", b"x\n1\n"),
                        ("__MACOSX/._t.csv", b"junk"),
                        ("data/t.csv", csv),
                    ],
                    stored,
                );
                assert_eq!(
                    locate(&zip).unwrap(),
                    Some((zip.clone(), "data/t.csv".to_string()))
                );
                assert_eq!(
                    locate(&zip.join("data/t.csv")).unwrap(),
                    Some((zip.clone(), "data/t.csv".to_string()))
                );
                let member = Member::open_in(&zip, "data/t.csv", u64::MAX).unwrap();
                assert_eq!(read(&member), "a,b\n1,2\n3,4\n");
                let mut part = String::new();
                member
                    .open(Some(4..7))
                    .unwrap()
                    .read_to_string(&mut part)
                    .unwrap();
                assert_eq!(part, "1,2");
                assert_eq!(member.size(), csv.len() as u64);
            }
        }

        /// A path that is not under an archive, or names a file that exists, is no member.
        #[test]
        fn a_path_that_names_no_archive_is_left_alone() {
            let dir = tempfile::tempdir().unwrap();
            let csv = dir.path().join("t.csv");
            std::fs::write(&csv, "a\n1\n").unwrap();
            assert_eq!(locate(&csv).unwrap(), None);
            assert_eq!(locate(&dir.path().join("missing/t.csv")).unwrap(), None);
            assert_eq!(locate(&csv.join("t.csv")).unwrap(), None);
        }

        /// An archive with several tables, or none, is refused with what it holds and the paths
        /// to open; a member that is not there is not found.
        #[test]
        fn an_archive_without_one_table_says_what_it_holds() {
            let dir = tempfile::tempdir().unwrap();
            let zip = dir.path().join("iris.zip");
            write_zip(
                &zip,
                &[
                    ("iris.names", b"text"),
                    ("iris.csv", b"a\n1\n"),
                    ("bezdek.csv", b"a\n1\n"),
                ],
                false,
            );
            let err = locate(&zip).unwrap_err().to_string();
            assert!(err.contains("holds 2 tables"), "{err}");
            assert!(err.contains("iris.zip/iris.csv"), "{err}");
            assert!(err.contains("iris.zip/bezdek.csv"), "{err}");
            let err = locate(&zip.join("nope.csv")).unwrap_err();
            assert!(
                matches!(&err, EngineError::Io(e) if e.kind() == std::io::ErrorKind::NotFound),
                "{err}"
            );
            assert!(err.to_string().contains("iris.names"), "{err}");

            // Notes beside the data are not a second table.
            let rice = dir.path().join("rice.zip");
            write_zip(
                &rice,
                &[
                    ("Citation_Request.txt", b"Please cite"),
                    ("rice.arff", b"@relation r"),
                ],
                false,
            );
            assert_eq!(locate(&rice).unwrap().unwrap().1, "rice.arff");
            let seeds = dir.path().join("seeds.zip");
            write_zip(&seeds, &[("seeds_dataset.txt", b"1\t2\n")], false);
            assert_eq!(locate(&seeds).unwrap().unwrap().1, "seeds_dataset.txt");

            // The browser lists the tables and folders, at the paths they are read by: not the
            // notes beside a table, but a `.txt` that is the one table.
            let listed = super::super::listing(&rice).unwrap().unwrap();
            let names: Vec<(&str, &str)> = listed
                .entries
                .iter()
                .map(|e| (e.name.as_str(), e.kind))
                .collect();
            assert_eq!(names, [("rice.arff", "file")]);
            assert_eq!(
                listed.entries[0].path,
                format!("{}/rice.arff", rice.display())
            );
            let listed = super::super::listing(&seeds).unwrap().unwrap();
            assert_eq!(listed.entries[0].name, "seeds_dataset.txt");

            let docs = dir.path().join("docs.zip");
            write_zip(&docs, &[("paper.docx", b"x")], false);
            let err = locate(&docs).unwrap_err().to_string();
            assert!(err.contains("holds no table"), "{err}");
            assert!(err.contains("paper.docx"), "{err}");
        }

        /// YAML beside the data is its settings, not a second table: listed and opened as the
        /// archive's table only when nothing else is one. Beside notes it counts as they do, so
        /// the archive names both.
        #[cfg(feature = "yaml")]
        #[test]
        fn yaml_is_the_table_only_where_nothing_else_is() {
            let dir = tempfile::tempdir().unwrap();
            let data = dir.path().join("data.zip");
            write_zip(
                &data,
                &[
                    ("datapackage.yaml", b"name: rice"),
                    ("config.yml", b"seed: 1"),
                    ("rice.csv", b"a,b\n1,2\n"),
                ],
                false,
            );
            assert_eq!(locate(&data).unwrap().unwrap().1, "rice.csv");
            let listed = super::super::listing(&data).unwrap().unwrap();
            let names: Vec<&str> = listed.entries.iter().map(|e| e.name.as_str()).collect();
            assert_eq!(names, ["rice.csv"]);

            let rows = dir.path().join("rows.zip");
            write_zip(&rows, &[("rows.yaml", b"- a: 1\n")], false);
            assert_eq!(locate(&rows).unwrap().unwrap().1, "rows.yaml");
            let listed = super::super::listing(&rows).unwrap().unwrap();
            assert_eq!(listed.entries[0].name, "rows.yaml");

            // Beside notes, it counts as much as they do: the archive names both to open by path.
            let noted = dir.path().join("noted.zip");
            write_zip(
                &noted,
                &[("rows.yaml", b"- a: 1\n"), ("README.txt", b"notes\n")],
                false,
            );
            let err = locate(&noted).unwrap_err().to_string();
            assert!(err.contains("holds 2 tables"), "{err}");
            assert!(err.contains("noted.zip/rows.yaml"), "{err}");
            assert!(err.contains("noted.zip/README.txt"), "{err}");
        }

        /// A ZIP inside a ZIP is opened, by its path or as the outer archive's one archive.
        #[test]
        fn an_archive_inside_an_archive_is_opened() {
            let dir = tempfile::tempdir().unwrap();
            let inner = zip_bytes(&[("bank-full.csv", b"age;job\n58;management\n")]);
            let zip = dir.path().join("bank.zip");
            write_zip(&zip, &[("bank.zip", &inner)], false);
            let (_, member) = locate(&zip).unwrap().unwrap();
            assert_eq!(member, "bank.zip/bank-full.csv");
            let (_, member) = locate(&zip.join("bank.zip/bank-full.csv"))
                .unwrap()
                .unwrap();
            assert_eq!(member, "bank.zip/bank-full.csv");
            let found = Member::open_in(&zip, &member, u64::MAX).unwrap();
            assert_eq!(read(&found), "age;job\n58;management\n");
            // Browsed: the outer archive holds a folder, the inner one the table.
            let outer = super::super::listing(&zip).unwrap().unwrap();
            assert_eq!(outer.entries.len(), 1);
            assert_eq!(
                (outer.entries[0].name.as_str(), outer.entries[0].kind),
                ("bank.zip", "dir")
            );
            let inner = super::super::listing(Path::new(&outer.entries[0].path))
                .unwrap()
                .unwrap();
            assert_eq!(inner.entries[0].name, "bank-full.csv");
            assert_eq!(
                inner.entries[0].path,
                format!("{}/bank.zip/bank-full.csv", zip.display())
            );
        }

        /// A member read past the cap fails naming the limit; one whose bytes are not what its
        /// directory declares fails as damaged; Parquet inside an archive is refused.
        #[test]
        fn a_member_is_capped_checked_and_refused_when_it_cannot_be_streamed() {
            let dir = tempfile::tempdir().unwrap();
            let zip = dir.path().join("big.zip");
            let rows = "1\n".repeat(10_000);
            write_zip(&zip, &[("t.csv", rows.as_bytes())], false);
            let member = Member::open_in(&zip, "t.csv", 100).unwrap();
            let mut out = Vec::new();
            let e = member
                .open(None)
                .unwrap()
                .read_to_end(&mut out)
                .unwrap_err();
            let err = member.or_too_large(EngineError::Io(e));
            assert!(matches!(err, EngineError::TooLarge(_)), "{err}");

            // Corrupt one stored byte: the checksum catches it.
            let stored = dir.path().join("stored.zip");
            write_zip(&stored, &[("t.csv", b"a,b\n1,2\n")], true);
            let mut bytes = std::fs::read(&stored).unwrap();
            let at = bytes.windows(3).position(|w| w == b"1,2").unwrap();
            bytes[at] = b'9';
            std::fs::write(&stored, bytes).unwrap();
            let member = Member::open_in(&stored, "t.csv", u64::MAX).unwrap();
            let mut out = String::new();
            let err = member
                .open(None)
                .unwrap()
                .read_to_string(&mut out)
                .unwrap_err();
            assert!(err.to_string().contains("is damaged"), "{err}");

            let pq = dir.path().join("pq.zip");
            write_zip(&pq, &[("t.parquet", b"PAR1")], false);
            let err = locate(&pq.join("t.parquet")).unwrap_err().to_string();
            assert!(err.contains("extract it from the archive first"), "{err}");
        }
    }
}
