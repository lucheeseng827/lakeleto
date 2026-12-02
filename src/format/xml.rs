//! XML, read as a table: the rows are an element that repeats, and its attributes and the text of
//! the elements inside it are the columns.
//!
//! - **Rows.** From the root down, through elements that wrap a single child, to the first element
//!   whose children include a name that repeats: its most frequent child is the row (`<entry>` in
//!   an Atom feed, the inner `<row>` of a Socrata export's `<response><row>`). Where no child name
//!   repeats, the walk goes on into the child holding the most elements, and an element whose
//!   children hold no elements of their own is one row by itself.
//! - **Columns.** A row's attributes by their names, an element inside it by its path from the
//!   row (`address.city`), an attribute of one by the element's path and its name
//!   (`country.id`). Names are local: a namespace prefix is dropped, and namespace declarations are
//!   not data. A name a row holds twice gets `_2`, `_3`… for the later ones, so no value is lost,
//!   and a name two different paths come to is made one of each the same way.
//! - **Values.** An element's own text, trimmed: its text, CDATA and character references, not its
//!   children's. An element holding only elements is not a column itself.
//!
//! Both are learned by a survey of the whole document, two streaming walks kept per version of the
//! file ([`Layout`]): a column first seen past any sample is still a column. The rows are then
//! written as CSV ([`transcode`]), which the delimited reader types and reads as it reads any CSV.
//!
//! **What is refused.** quick-xml resolves no entity a document declares, so neither an external
//! one (XXE) nor an expanding one (a "billion laughs") is read: a reference to one fails the read.
//! A document nested deeper than [`MAX_DEPTH`], with more than [`MAX_PATHS`] distinct element
//! paths or more than [`MAX_COLUMNS`] columns, or whose element names or columns' paths take more
//! than [`MAX_ROW`] bytes in all, is refused. So is a row holding more than [`MAX_COLUMNS`] values
//! or more than [`MAX_ROW`] bytes by an estimate of what is held of it, counted as it is read: its
//! text and attribute values, and each element's and attribute's path and [`ENTRY_COST`] bytes
//! besides. What the survey keeps is bounded by those, not by the file. Text is read as
//! UTF-8, or as Windows-1252 where the declaration names ISO-8859-1 or Windows-1252; UTF-16 and
//! other encodings are refused by name.

use std::collections::HashMap;
use std::io::{BufRead, BufReader, Cursor, Read};
use std::sync::Arc;

use quick_xml::events::{BytesStart, Event};

use super::{Version, Weighed};
use crate::error::{EngineError, Result};

/// The deepest an element may be nested.
pub(crate) const MAX_DEPTH: usize = 256;

/// The most distinct element paths a document may hold: what the survey's first walk keeps.
pub(crate) const MAX_PATHS: usize = 100_000;

/// The most columns a document's rows may make: Excel's own.
pub(crate) const MAX_COLUMNS: usize = 16_384;

/// The most bytes one row may hold: its values, and its elements' and attributes' paths.
pub(crate) const MAX_ROW: usize = 64 * 1024 * 1024;

/// What an element or attribute of a row is counted as holding besides its path's names: the
/// key, the value's string and their places.
pub(crate) const ENTRY_COST: usize = 64;

/// The most bytes of surveys kept, the least recently used dropped first.
const LAYOUT_BUDGET: usize = 64 * 1024 * 1024;

/// What is kept of a document's survey, by its version: one survey a version at a time, which
/// requests that miss together wait for and share.
static LAYOUTS: Weighed<Version, Layout> = Weighed::new(LAYOUT_BUDGET);

/// Where a document's rows are, and the columns they make.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Layout {
    /// The row element's path from the document, by qualified names as written.
    row: Vec<String>,
    /// Each column's place in a row and its name, in the order first met.
    columns: Vec<(Key, String)>,
    index: HashMap<Key, usize>,
    /// Whether the text is Windows-1252.
    latin1: bool,
}

/// What in a row a column holds: the `nth` element at `path` (local names below the row; none
/// for the row itself), its text, or with `attr` that attribute of it.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct Key {
    path: Vec<String>,
    attr: Option<String>,
    nth: u32,
}

impl Layout {
    /// How the document was read, for `read as:`.
    pub(crate) fn describe(&self) -> String {
        let element = self.row.last().map_or("", String::as_str);
        let mut parts = vec![format!(
            "XML rows <{element}> at /{}, {} columns",
            self.row.join("/"),
            self.columns.len()
        )];
        if self.latin1 {
            parts.push("Windows-1252".to_string());
        }
        parts.join(", ")
    }

    /// About the bytes the layout holds: each column's key and name, twice for the index.
    fn weight(&self) -> usize {
        let key = |k: &Key| {
            k.path.iter().map(|p| p.len() + 24).sum::<usize>()
                + k.attr.as_ref().map_or(0, String::len)
                + 64
        };
        self.columns
            .iter()
            .map(|(k, name)| 2 * key(k) + name.len() + 24)
            .sum::<usize>()
            + self.row.iter().map(|r| r.len() + 24).sum::<usize>()
    }

    /// The names of the columns, in order.
    #[cfg(test)]
    pub(crate) fn names(&self) -> Vec<&str> {
        self.columns.iter().map(|(_, n)| n.as_str()).collect()
    }
}

/// The layout of the document `open` gives, surveyed once a version (`version`).
pub(crate) fn layout<'a>(
    open: &dyn Fn() -> Result<Box<dyn BufRead + Send + 'a>>,
    version: Option<Version>,
    shown: &str,
) -> Result<Arc<Layout>> {
    let Some(version) = version else {
        return Ok(Arc::new(survey(open, shown)?));
    };
    LAYOUTS.get_or_load::<EngineError>(&version, || {
        let layout = survey(open, shown)?;
        let weight = layout.weight();
        Ok((layout, Some(weight)))
    })
}

/// The document's rows as CSV text under a header row, as `layout` found them.
pub(crate) fn transcode<'a>(
    raw: Box<dyn BufRead + Send + 'a>,
    layout: Arc<Layout>,
    shown: &str,
) -> Result<Box<dyn BufRead + Send + 'a>> {
    let (text, _) = decoded(raw, shown)?;
    let header =
        record(layout.columns.iter().map(|(_, name)| name.as_str())).map_err(EngineError::Other)?;
    Ok(Box::new(BufReader::new(Rows {
        walker: Walker::new(text, layout.row.clone()),
        layout,
        pending: Cursor::new(header),
        shown: shown.to_string(),
        done: false,
    })))
}

/// One CSV record, quoted where its fields need it.
fn record<'f>(fields: impl IntoIterator<Item = &'f str>) -> std::result::Result<Vec<u8>, String> {
    let mut out = csv::WriterBuilder::new()
        .terminator(csv::Terminator::Any(b'\n'))
        .from_writer(Vec::new());
    out.write_record(fields).map_err(|e| e.to_string())?;
    out.into_inner().map_err(|e| e.to_string())
}

/// A document's rows, written as CSV as they are read.
struct Rows<'a> {
    walker: Walker<Box<dyn BufRead + Send + 'a>>,
    layout: Arc<Layout>,
    /// CSV written and not yet read.
    pending: Cursor<Vec<u8>>,
    shown: String,
    done: bool,
}

impl Read for Rows<'_> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        loop {
            let n = self.pending.read(buf)?;
            if n > 0 || self.done {
                return Ok(n);
            }
            self.refill()?;
        }
    }
}

impl Rows<'_> {
    /// The next row's CSV, into [`Rows::pending`].
    fn refill(&mut self) -> std::io::Result<()> {
        let fail = |e: String| std::io::Error::other(e);
        let mut values = Vec::new();
        if self
            .walker
            .next_row(&mut values)
            .map_err(|e| fail(format!("{}: {e}", self.shown)))?
        {
            let mut fields = vec![String::new(); self.layout.columns.len()];
            for (key, value) in values {
                // A key the survey did not meet is one the document grew since: refused, not
                // dropped, as the survey is of the version being read.
                let Some(&i) = self.layout.index.get(&key) else {
                    return Err(fail(format!(
                        "{}: a row holds a value the document's survey did not find",
                        self.shown
                    )));
                };
                fields[i] = value;
            }
            let written = record(fields.iter().map(String::as_str)).map_err(fail)?;
            self.pending = Cursor::new(written);
        } else {
            self.done = true;
        }
        Ok(())
    }
}

/// The document surveyed: where its rows are, then the columns they make.
fn survey<'a>(
    open: &dyn Fn() -> Result<Box<dyn BufRead + Send + 'a>>,
    shown: &str,
) -> Result<Layout> {
    let bad = |e: String| EngineError::UnsupportedFormat {
        detail: format!("{shown} is not XML Lakeleto can read: {e}"),
    };
    let (text, latin1) = decoded(open()?, shown)?;
    let row = rows_of(text).map_err(bad)?;
    let (text, _) = decoded(open()?, shown)?;
    let mut walker = Walker::new(text, row.clone());
    let mut keys: Vec<Key> = Vec::new();
    let mut index: HashMap<Key, usize> = HashMap::new();
    let mut values = Vec::new();
    // The bytes the columns' keys take, held twice (in order and by key).
    let mut held = 0usize;
    while walker.next_row(&mut values).map_err(bad)? {
        for (key, _) in values.drain(..) {
            if !index.contains_key(&key) {
                if keys.len() == MAX_COLUMNS {
                    return Err(bad(format!(
                        "its rows make more than {MAX_COLUMNS} columns"
                    )));
                }
                held = held.saturating_add(
                    2 * (ENTRY_COST + path_bytes(&key) + key.attr.as_ref().map_or(0, String::len)),
                );
                if held > MAX_ROW {
                    return Err(bad(format!(
                        "its columns' paths take more than {} MiB",
                        MAX_ROW >> 20
                    )));
                }
                index.insert(key.clone(), keys.len());
                keys.push(key);
            }
        }
    }
    if keys.is_empty() {
        return Err(bad(format!(
            "its rows <{}> hold no values",
            row.last().map_or("", String::as_str)
        )));
    }
    let element = local(row.last().map_or("", String::as_str)).to_string();
    let names = names(&keys, &element);
    let columns: Vec<(Key, String)> = keys.into_iter().zip(names).collect();
    Ok(Layout {
        row,
        columns,
        index,
        latin1,
    })
}

/// Each key's column name: its path from the row joined by `.`, then its attribute's name; the
/// row's own text by the row element's name; `_n` for the `n`th of a name in a row; and a name
/// two keys come to made one of each with `_2`, `_3`….
fn names(keys: &[Key], element: &str) -> Vec<String> {
    let mut taken: HashMap<String, u32> = HashMap::new();
    let mut out = Vec::with_capacity(keys.len());
    for key in keys {
        let mut parts: Vec<&str> = key.path.iter().map(String::as_str).collect();
        if let Some(attr) = &key.attr {
            parts.push(attr);
        }
        let mut name = if parts.is_empty() {
            element.to_string()
        } else {
            parts.join(".")
        };
        if key.nth > 1 {
            name = format!("{name}_{}", key.nth);
        }
        let mut unique = name.clone();
        while let Some(n) = taken.get_mut(&unique) {
            *n += 1;
            unique = format!("{name}_{n}");
        }
        taken.insert(unique.clone(), 1);
        out.push(unique);
    }
    out
}

/// A qualified name's local part.
fn local(name: &str) -> &str {
    name.rsplit_once(':').map_or(name, |(_, l)| l)
}

/// One element path's counts, from the first walk.
#[derive(Debug, Default)]
struct PathStats {
    name: String,
    /// Elements at this path.
    count: u64,
    /// Elements below them, all told.
    below: u64,
    /// The paths of their child elements, in the order first met.
    children: Vec<usize>,
}

/// The row element's path, by the rule in the module docs, from one walk over the document.
fn rows_of(text: impl BufRead) -> std::result::Result<Vec<String>, String> {
    let mut xml = reader(text);
    // Path 0 is the document itself.
    let mut paths = vec![PathStats::default()];
    let mut ids: HashMap<(usize, String), usize> = HashMap::new();
    // The open elements' paths, and how many elements each holds so far.
    let mut open: Vec<(usize, u64)> = vec![(0, 0)];
    let mut buf = Vec::new();
    // The bytes the paths' names take.
    let mut names = 0usize;
    loop {
        buf.clear();
        let (start, end) = match xml.read_event_into(&mut buf).map_err(|e| e.to_string())? {
            Event::Start(e) => (Some(e.name().0.to_string()), false),
            Event::Empty(e) => (Some(e.name().0.to_string()), true),
            Event::End(_) => (None, true),
            Event::Eof => break,
            _ => (None, false),
        };
        if let Some(name) = start {
            let parent = open.last().map_or(0, |o| o.0);
            let key = (parent, name);
            let id = match ids.get(&key) {
                Some(&id) => id,
                None => {
                    if paths.len() > MAX_PATHS {
                        return Err(format!("it holds more than {MAX_PATHS} element paths"));
                    }
                    names = names.saturating_add(key.1.len());
                    if names > MAX_ROW {
                        return Err(format!(
                            "its element names take more than {} MiB",
                            MAX_ROW >> 20
                        ));
                    }
                    let id = paths.len();
                    paths.push(PathStats {
                        name: key.1.clone(),
                        ..PathStats::default()
                    });
                    paths[parent].children.push(id);
                    ids.insert(key, id);
                    id
                }
            };
            paths[id].count += 1;
            open.push((id, 0));
            if open.len() > MAX_DEPTH + 1 {
                return Err(format!("it is nested deeper than {MAX_DEPTH} elements"));
            }
        }
        if end {
            if open.len() == 1 {
                return Err("an element closes that was not opened".into());
            }
            let (id, held) = open.pop().unwrap_or((0, 0));
            paths[id].below += held;
            // What it held, and itself, its parent holds.
            if let Some(parent) = open.last_mut() {
                parent.1 += held + 1;
            }
        }
    }
    if open.len() > 1 {
        return Err("it ends inside an element".into());
    }
    let mut at = 0;
    let mut path: Vec<String> = Vec::new();
    loop {
        let kids = &paths[at].children;
        let Some(&most) = kids.iter().reduce(|best, k| {
            if paths[*k].count > paths[*best].count {
                k
            } else {
                best
            }
        }) else {
            if at == 0 {
                return Err("it holds no element".into());
            }
            return Ok(path);
        };
        if paths[most].count >= 2 {
            path.push(paths[most].name.clone());
            return Ok(path);
        }
        // Every child once: the element is a record if they hold nothing, and otherwise the
        // rows are in the child holding the most.
        if at != 0 && kids.iter().all(|k| paths[*k].children.is_empty()) {
            return Ok(path);
        }
        let Some(&largest) = kids.iter().reduce(|best, k| {
            if paths[*k].below > paths[*best].below {
                k
            } else {
                best
            }
        }) else {
            return Ok(path);
        };
        path.push(paths[largest].name.clone());
        at = largest;
    }
}

/// A quick-xml reader over `text`, as every walk here reads: end names checked, text as written.
fn reader<R: BufRead>(text: R) -> quick_xml::Reader<R> {
    let mut xml = quick_xml::Reader::from_reader(text);
    let config = xml.config_mut();
    config.check_end_names = true;
    config.trim_text(false);
    config.expand_empty_elements = false;
    xml
}

/// A walk over a document's rows: the elements at `row`, each read into its keys and values.
struct Walker<R: BufRead> {
    xml: quick_xml::Reader<R>,
    buf: Vec<u8>,
    row: Vec<String>,
    /// The open elements' qualified names, outside a row.
    stack: Vec<String>,
}

/// An element open inside a row: its key, the text it holds so far, and whether it holds
/// elements or has attributes.
struct Open {
    key: Key,
    text: String,
    parent: bool,
    attributed: bool,
    /// Where in the row's values its text goes: before its attributes and what it holds.
    at: usize,
}

impl<R: BufRead> Walker<R> {
    fn new(text: R, row: Vec<String>) -> Self {
        Walker {
            xml: reader(text),
            buf: Vec::new(),
            row,
            stack: Vec::new(),
        }
    }

    /// The next row's values into `out` (emptied first), by their keys: `false` past the last.
    fn next_row(&mut self, out: &mut Vec<(Key, String)>) -> std::result::Result<bool, String> {
        out.clear();
        loop {
            self.buf.clear();
            let (e, empty) = match self
                .xml
                .read_event_into(&mut self.buf)
                .map_err(|e| e.to_string())?
            {
                Event::Start(e) => (e.into_owned(), false),
                Event::Empty(e) => (e.into_owned(), true),
                Event::End(_) => {
                    self.stack.pop();
                    continue;
                }
                Event::GeneralRef(r) => {
                    // Outside a row its text is not read, but an entity is still refused.
                    resolve(&r)?;
                    continue;
                }
                Event::Eof => return Ok(false),
                _ => continue,
            };
            self.stack.push(e.name().0.to_string());
            if self.stack.len() > MAX_DEPTH {
                return Err(format!("it is nested deeper than {MAX_DEPTH} elements"));
            }
            if self.stack == self.row {
                self.read_row(&e, empty, out)?;
                self.stack.pop();
                return Ok(true);
            }
            if empty {
                self.stack.pop();
            }
        }
    }

    /// The row `start` opens, read to its end.
    fn read_row(
        &mut self,
        start: &BytesStart<'_>,
        empty: bool,
        out: &mut Vec<(Key, String)>,
    ) -> std::result::Result<(), String> {
        let mut size = 0usize;
        let mut seen: HashMap<Vec<String>, u32> = HashMap::new();
        let row_key = Key {
            path: Vec::new(),
            attr: None,
            nth: 1,
        };
        let at = out.len();
        let attributed = attributes(start, &row_key, out, &mut size)?;
        let mut open = vec![Open {
            key: row_key,
            text: String::new(),
            parent: false,
            attributed,
            at,
        }];
        if empty {
            return close(open.pop(), out);
        }
        loop {
            self.buf.clear();
            match self
                .xml
                .read_event_into(&mut self.buf)
                .map_err(|e| e.to_string())?
            {
                event @ (Event::Start(_) | Event::Empty(_)) => {
                    let (e, empty) = match event {
                        Event::Start(e) => (e, false),
                        Event::Empty(e) => (e, true),
                        _ => unreachable!(),
                    };
                    if self.stack.len() + open.len() > MAX_DEPTH {
                        return Err(format!("it is nested deeper than {MAX_DEPTH} elements"));
                    }
                    let parent = open.last_mut().ok_or("a row closes early")?;
                    parent.parent = true;
                    let mut path = parent.key.path.clone();
                    path.push(local(e.name().0).to_string());
                    let nth = seen.entry(path.clone()).or_insert(0);
                    *nth += 1;
                    let key = Key {
                        path,
                        attr: None,
                        nth: *nth,
                    };
                    // Its key is held while it is open and kept with its value: counted now, as
                    // the `seen` path it may add is.
                    charge(&mut size, &key, 2 * path_bytes(&key))?;
                    let at = out.len();
                    let attributed = attributes(&e, &key, out, &mut size)?;
                    let element = Open {
                        key,
                        text: String::new(),
                        parent: false,
                        attributed,
                        at,
                    };
                    if empty {
                        close(Some(element), out)?;
                    } else {
                        open.push(element);
                    }
                }
                Event::End(_) => {
                    close(open.pop(), out)?;
                    if open.is_empty() {
                        return Ok(());
                    }
                }
                Event::Text(t) => {
                    text(&mut open, &t.xml10_content(), &mut size)?;
                }
                Event::CData(c) => {
                    text(&mut open, &c.xml10_content(), &mut size)?;
                }
                Event::GeneralRef(r) => {
                    let c = resolve(&r)?;
                    text(&mut open, &c, &mut size)?;
                }
                Event::Eof => return Err("it ends inside a row".into()),
                _ => {}
            }
        }
    }
}

/// The bytes `key`'s path names take, as held.
fn path_bytes(key: &Key) -> usize {
    key.path.iter().map(|name| name.len() + 24).sum()
}

/// `key`'s entry and `len` bytes more counted toward [`MAX_ROW`] for the row.
fn charge(size: &mut usize, key: &Key, len: usize) -> std::result::Result<(), String> {
    *size = size
        .saturating_add(ENTRY_COST)
        .saturating_add(key.attr.as_ref().map_or(0, String::len))
        .saturating_add(len);
    if *size > MAX_ROW {
        return Err(format!("a row holds more than {} MiB", MAX_ROW >> 20));
    }
    Ok(())
}

/// One more value in the row `out` holds: a row holds no more than a document's columns.
fn room(out: &[(Key, String)]) -> std::result::Result<(), String> {
    if out.len() >= MAX_COLUMNS {
        return Err(format!("a row holds more than {MAX_COLUMNS} values"));
    }
    Ok(())
}

/// `s` added to the open element's text, held to [`MAX_ROW`] for the row.
fn text(open: &mut [Open], s: &str, size: &mut usize) -> std::result::Result<(), String> {
    *size = size.saturating_add(s.len());
    if *size > MAX_ROW {
        return Err(format!(
            "a row holds more than {} MiB of values",
            MAX_ROW >> 20
        ));
    }
    if let Some(element) = open.last_mut() {
        element.text.push_str(s);
    }
    Ok(())
}

/// An element closed: its text is a value when it has any, and when it holds nothing else (an
/// empty `<note/>` is a value, empty; an element of attributes or elements alone is not).
fn close(element: Option<Open>, out: &mut Vec<(Key, String)>) -> std::result::Result<(), String> {
    let element = element.ok_or("an element closes that was not opened")?;
    let text = element.text.trim();
    if !text.is_empty() || !(element.parent || element.attributed) {
        room(out)?;
        out.insert(element.at, (element.key, text.to_string()));
    }
    Ok(())
}

/// `e`'s attributes as values of `key`'s element, namespace declarations left out: whether it
/// has any.
fn attributes(
    e: &BytesStart<'_>,
    key: &Key,
    out: &mut Vec<(Key, String)>,
    size: &mut usize,
) -> std::result::Result<bool, String> {
    let mut any = false;
    for a in e.attributes() {
        let a = a.map_err(|e| e.to_string())?;
        let name = a.key.0;
        if name == "xmlns" || name.starts_with("xmlns:") {
            continue;
        }
        let value = quick_xml::escape::unescape(&a.value).map_err(|e| match e {
            quick_xml::escape::EscapeError::UnrecognizedEntity(_, name) => refused(&name),
            e => e.to_string(),
        })?;
        let attr = Key {
            path: key.path.clone(),
            attr: Some(local(name).to_string()),
            nth: key.nth,
        };
        charge(size, &attr, path_bytes(&attr) + value.len())?;
        room(out)?;
        out.push((attr, value.trim().to_string()));
        any = true;
    }
    Ok(any)
}

/// Why a reference to the entity `name` is not read.
fn refused(name: &str) -> String {
    format!("it refers to the entity &{name};, and Lakeleto reads no entity a document declares")
}

/// A reference's text: one of XML's own five entities, or a character. Any other is one the
/// document declares, and none is read.
fn resolve(r: &str) -> std::result::Result<String, String> {
    if let Some(s) = quick_xml::escape::resolve_xml_entity(r) {
        return Ok(s.to_string());
    }
    let Some(number) = r.strip_prefix('#') else {
        return Err(refused(r));
    };
    let code = match number.strip_prefix('x') {
        Some(hex) => u32::from_str_radix(hex, 16),
        None => number.parse(),
    };
    code.ok()
        .and_then(char::from_u32)
        .filter(|c| *c != '\0')
        .map(String::from)
        .ok_or_else(|| format!("&{r}; is no character"))
}

/// `raw` as UTF-8 text quick-xml reads, and whether it was Windows-1252: a UTF-8 byte-order mark
/// dropped, a declared ISO-8859-1 or Windows-1252 decoded, UTF-16 and any other encoding refused.
fn decoded<'a>(
    mut raw: Box<dyn BufRead + Send + 'a>,
    shown: &str,
) -> Result<(Box<dyn BufRead + Send + 'a>, bool)> {
    let mut head = Vec::with_capacity(1024);
    (&mut raw).take(1024).read_to_end(&mut head)?;
    let refuse = |what: &str| EngineError::UnsupportedFormat {
        detail: format!("{shown} is XML in {what}, which Lakeleto does not read: save it as UTF-8"),
    };
    if head.starts_with(&[0xFF, 0xFE]) || head.starts_with(&[0xFE, 0xFF]) {
        return Err(refuse("UTF-16"));
    }
    if head.starts_with(&[b'<', 0]) || head.starts_with(&[0, b'<']) {
        return Err(refuse("UTF-16"));
    }
    let bom = head.starts_with(&[0xEF, 0xBB, 0xBF]);
    let body = if bom { head.split_off(3) } else { head };
    let latin1 = match declared(&body) {
        None => false,
        Some(e) => match e.to_ascii_lowercase().as_str() {
            "utf-8" | "utf8" | "us-ascii" | "ascii" => false,
            "iso-8859-1" | "latin1" | "latin-1" | "l1" | "iso_8859-1" | "windows-1252"
            | "cp1252" => true,
            other if other.starts_with("utf-16") => return Err(refuse("UTF-16")),
            other => return Err(refuse(other)),
        },
    };
    let text: Box<dyn Read + Send + 'a> = Box::new(Cursor::new(body).chain(raw));
    if latin1 {
        return Ok((
            Box::new(BufReader::new(Latin1 {
                inner: text,
                pending: Vec::new(),
            })),
            true,
        ));
    }
    Ok((Box::new(BufReader::new(text)), false))
}

/// The encoding an XML declaration at the start of `head` names.
fn declared(head: &[u8]) -> Option<String> {
    let head = std::str::from_utf8(head)
        .ok()
        .or_else(|| std::str::from_utf8(&head[..head.iter().position(|&b| b >= 0x80)?]).ok())?;
    let decl = head.trim_start().strip_prefix("<?xml")?;
    let decl = &decl[..decl.find("?>")?];
    let after = &decl[decl.find("encoding")? + "encoding".len()..];
    let after = after.trim_start().strip_prefix('=')?.trim_start();
    let quote = after.chars().next().filter(|c| *c == '"' || *c == '\'')?;
    let value = &after[1..];
    Some(value[..value.find(quote)?].to_string())
}

/// Windows-1252 text read as UTF-8.
struct Latin1<'a> {
    inner: Box<dyn Read + Send + 'a>,
    pending: Vec<u8>,
}

impl Read for Latin1<'_> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        if self.pending.is_empty() {
            let mut raw = [0u8; 8 * 1024];
            let n = self.inner.read(&mut raw)?;
            if n == 0 {
                return Ok(0);
            }
            let text: String = raw[..n]
                .iter()
                .map(|&b| super::dialect::cp1252(b))
                .collect();
            self.pending = text.into_bytes();
        }
        let n = self.pending.len().min(buf.len());
        buf[..n].copy_from_slice(&self.pending[..n]);
        self.pending.drain(..n);
        Ok(n)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::context::RequestContext;
    use crate::format::csv::XML;
    use crate::format::{FormatReader, Input, ReadOptions};
    use arrow_array::{Array, Float64Array, Int64Array, RecordBatch, StringArray};
    use arrow_schema::{DataType, SchemaRef};

    fn opts() -> ReadOptions<'static> {
        ReadOptions {
            batch_size: 2,
            csv_infer_rows: 100,
            json_path: None,
        }
    }

    fn read(text: &str) -> Result<(SchemaRef, Vec<RecordBatch>)> {
        XML.read(
            &RequestContext::detached(),
            Input::Bytes(text.as_bytes()),
            &opts(),
            None,
        )
    }

    /// The layout of `text`.
    fn layout_of(text: &[u8]) -> Result<Arc<Layout>> {
        let open = || -> Result<Box<dyn BufRead + Send + '_>> { Ok(Box::new(Cursor::new(text))) };
        layout(&open, None, "t.xml")
    }

    fn names(schema: &SchemaRef) -> Vec<&str> {
        schema.fields().iter().map(|f| f.name().as_str()).collect()
    }

    fn strings(batches: &[RecordBatch], column: usize) -> Vec<Option<String>> {
        batches
            .iter()
            .flat_map(|b| {
                let a = b
                    .column(column)
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap();
                (0..a.len())
                    .map(|i| (!a.is_null(i)).then(|| a.value(i).to_string()))
                    .collect::<Vec<_>>()
            })
            .collect()
    }

    /// Where the rows are, in the shapes open data comes as: under a root; Socrata's
    /// `<response><row><row>`; an Atom feed's entries beside its two links; a document of one
    /// record; the bulk of a document past a header that repeats nothing (an SDMX message).
    #[test]
    fn the_rows_are_the_element_that_repeats() {
        let row = |text: &str| layout_of(text.as_bytes()).unwrap().row.join("/");
        assert_eq!(
            row("<rows><row><a>1</a></row><row><a>2</a></row></rows>"),
            "rows/row"
        );
        assert_eq!(
            row("<response><row><row><a>1</a></row><row><a>2</a></row></row></response>"),
            "response/row/row"
        );
        assert_eq!(
            row(concat!(
                "<feed><title>t</title><link href='a'/><link href='b'/>",
                "<entry><id>1</id></entry><entry><id>2</id></entry><entry><id>3</id></entry></feed>"
            )),
            "feed/entry"
        );
        assert_eq!(row("<config><a>1</a><b>2</b></config>"), "config");
        assert_eq!(row("<n>5</n>"), "n");
        assert_eq!(
            row(concat!(
                "<m:Data xmlns:m='m'><m:Header><m:ID>x</m:ID></m:Header>",
                "<m:DataSet><S k='1'><O v='1'/></S><S k='2'><O v='2'/></S></m:DataSet></m:Data>"
            )),
            "m:Data/m:DataSet/S"
        );
    }

    /// A row's columns: its attributes, then each element inside it by its path, an element's
    /// text before its attributes; local names, namespace declarations left out; a name a row
    /// holds twice made `_2`, and a name two paths come to made one of each.
    #[test]
    fn a_rows_columns_are_its_attributes_and_the_paths_inside_it() {
        let text = concat!(
            "<w:data xmlns:w='urn:w'>",
            "<w:data id='1'><w:country code='FR'>France</w:country>",
            "<address><city>Paris</city></address><tag>a</tag><tag>b</tag>",
            "<p q='attr'><q>child</q></p></w:data>",
            "<w:data id='2'><w:country code='DE'>Germany</w:country><empty/></w:data>",
            "</w:data>"
        );
        let layout = layout_of(text.as_bytes()).unwrap();
        assert_eq!(
            layout.names(),
            [
                "id",
                "country",
                "country.code",
                "address.city",
                "tag",
                "tag_2",
                "p.q",
                "p.q_2",
                "empty"
            ]
        );
        let (schema, batches) = read(text).unwrap();
        assert_eq!(names(&schema), layout.names());
        assert_eq!(strings(&batches, 5), [Some("b".to_string()), None]);
        // The attribute `p.q` first, then the element `p/q`, made one of each.
        assert_eq!(strings(&batches, 6), [Some("attr".to_string()), None]);
        assert_eq!(strings(&batches, 7), [Some("child".to_string()), None]);
    }

    /// Values are an element's own text, trimmed, with CDATA and references read; a value with a
    /// comma, a quote or a line break comes through the CSV whole; a value past the first rows
    /// is still a column; and the CSV is typed as CSV is.
    #[test]
    fn values_come_through_whole_and_typed() {
        let text = concat!(
            "<?xml version='1.0' encoding='UTF-8'?>\n<rows>\n",
            "  <row><n> 1 </n><s>Ada, \"the &amp; first\"</s><x>1.5</x></row>\n",
            "  <row><n>2</n><s><![CDATA[a <b>\nc]]></s><x>2</x></row>\n",
            "  <row><n>3</n><s>caf&#233; &#x41;</s><x>3</x><late>yes</late></row>\n",
            "</rows>"
        );
        let (schema, batches) = read(text).unwrap();
        assert_eq!(names(&schema), ["n", "s", "x", "late"]);
        assert_eq!(schema.field(0).data_type(), &DataType::Int64);
        assert_eq!(schema.field(2).data_type(), &DataType::Float64);
        let n: Vec<i64> = batches
            .iter()
            .flat_map(|b| {
                let a = b.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
                a.values().to_vec()
            })
            .collect();
        assert_eq!(n, [1, 2, 3]);
        assert_eq!(
            strings(&batches, 1),
            [
                Some("Ada, \"the & first\"".to_string()),
                Some("a <b>\nc".to_string()),
                Some("café A".to_string())
            ]
        );
        assert_eq!(strings(&batches, 3), [None, None, Some("yes".to_string())]);
        let x = batches[0]
            .column(2)
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        assert_eq!(x.value(0), 1.5);
    }

    /// How it was read is said: the rows' element and path, and the columns.
    #[test]
    fn how_a_document_was_read_is_said() {
        let schema = XML
            .schema(
                Input::Bytes(b"<rows><row a='1'/><row a='2'/></rows>"),
                &opts(),
            )
            .unwrap();
        assert_eq!(
            schema.read_as.as_deref(),
            Some("XML rows <row> at /rows/row, 1 columns")
        );
    }

    /// Text declared ISO-8859-1 is read as Windows-1252; a byte-order mark is dropped; UTF-16 and
    /// an encoding Lakeleto does not know are refused by name.
    #[test]
    fn encodings_are_read_or_refused_by_name() {
        let latin = b"<?xml version=\"1.0\" encoding=\"ISO-8859-1\"?><r><w>caf\xe9</w><w>x</w></r>";
        let (_, batches) = XML
            .read(
                &RequestContext::detached(),
                Input::Bytes(latin),
                &opts(),
                None,
            )
            .unwrap();
        assert_eq!(strings(&batches, 0)[0].as_deref(), Some("café"));
        let bom = "\u{feff}<r><w>1</w><w>2</w></r>";
        assert!(read(bom).is_ok());
        for (bytes, named) in [
            (&b"\xff\xfe<\0r\0>\0"[..], "UTF-16"),
            (
                b"<?xml version='1.0' encoding='Shift_JIS'?><r/>",
                "shift_jis",
            ),
        ] {
            let err = XML
                .read(
                    &RequestContext::detached(),
                    Input::Bytes(bytes),
                    &opts(),
                    None,
                )
                .unwrap_err()
                .to_string();
            assert!(err.contains(named), "{err}");
        }
    }

    /// No entity a document declares is read: an external one (XXE) is refused before anything
    /// is opened, and so is an expanding one, which takes nothing to refuse.
    #[test]
    fn no_entity_a_document_declares_is_read() {
        let secret = std::env::temp_dir().join(format!("lakeleto-xxe-{}", std::process::id()));
        std::fs::write(&secret, "the secret").unwrap();
        let xxe = format!(
            "<?xml version='1.0'?><!DOCTYPE r [<!ENTITY x SYSTEM 'file://{}'>]>\
             <r><row><a>&x;</a></row><row><a>b</a></row></r>",
            secret.display()
        );
        let err = read(&xxe).unwrap_err().to_string();
        assert!(err.contains("reads no entity"), "{err}");
        assert!(!err.contains("the secret"), "{err}");
        // The same entity named in an attribute is refused the same way.
        let in_attribute = format!(
            "<?xml version='1.0'?><!DOCTYPE r [<!ENTITY x SYSTEM 'file://{}'>]>\
             <r><row a='&x;'/><row a='b'/></r>",
            secret.display()
        );
        let err = read(&in_attribute).unwrap_err().to_string();
        let _ = std::fs::remove_file(&secret);
        assert!(err.contains("refers to the entity &x;"), "{err}");
        assert!(!err.contains("the secret"), "{err}");
        let mut bomb = String::from("<?xml version='1.0'?><!DOCTYPE r [<!ENTITY a 'aaaaaaaaaa'>");
        for i in 1..10 {
            let prev = if i == 1 {
                "a".to_string()
            } else {
                format!("a{}", i - 1)
            };
            bomb += &format!("<!ENTITY a{i} '{}'>", format!("&{prev};").repeat(10));
        }
        bomb += "]><r><row><v>&a9;</v></row><row><v>1</v></row></r>";
        let (err, peak) = crate::alloc_watch::peak(|| read(&bomb).unwrap_err().to_string());
        assert!(err.contains("reads no entity"), "{err}");
        assert!(
            peak < 1024 * 1024,
            "{peak} bytes held to refuse an entity bomb"
        );
    }

    /// What a row holds is counted as it is read, its elements' and attributes' paths with its
    /// values: a row of many empty elements is refused at [`MAX_COLUMNS`] values, and a row of
    /// deep elements by the bytes their paths take, before either is held whole.
    #[test]
    fn what_a_row_holds_is_counted_as_it_is_read() {
        let empties = format!(
            "<r><row>{}</row><row><a/></row></r>",
            "<a/>".repeat(MAX_COLUMNS * 16)
        );
        let (err, peak) = crate::alloc_watch::peak(|| read(&empties).unwrap_err().to_string());
        assert!(
            err.contains(&format!("more than {MAX_COLUMNS} values")),
            "{err}"
        );
        assert!(
            peak < 8 * 1024 * 1024,
            "{peak} bytes held for a row of empty elements"
        );
        let chain: String = (0..100)
            .map(|i| format!("<e{i}>"))
            .chain((0..100).rev().map(|i| format!("</e{i}>")))
            .collect();
        let deep = format!("<r><row>{}</row><row><x/></row></r>", chain.repeat(8000));
        let (err, peak) = crate::alloc_watch::peak(|| read(&deep).unwrap_err().to_string());
        assert!(err.contains("a row holds more than 64 MiB"), "{err}");
        assert!(
            peak < 8 * 1024 * 1024,
            "{peak} bytes held for a row of deep elements"
        );
    }

    /// Requests that miss a document's survey together wait for the one survey and share it,
    /// rather than each walking the document twice alongside it.
    #[test]
    fn a_document_is_surveyed_once_a_version() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("t.xml");
        std::fs::write(&path, "<r><row><a>1</a></row><row><a>2</a></row></r>").unwrap();
        let version = Version::of(Input::File(&path));
        assert!(version.is_some());
        let opens = std::sync::atomic::AtomicUsize::new(0);
        let start = std::sync::Barrier::new(8);
        std::thread::scope(|scope| {
            for _ in 0..8 {
                scope.spawn(|| {
                    let open = || -> Result<Box<dyn BufRead + Send + '_>> {
                        opens.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                        // Slow enough that every request misses before the first survey ends.
                        std::thread::sleep(std::time::Duration::from_millis(50));
                        Ok(Box::new(BufReader::new(std::fs::File::open(&path)?)))
                    };
                    start.wait();
                    let layout = layout(&open, version.clone(), "t.xml").unwrap();
                    assert_eq!(layout.names(), ["a"]);
                });
            }
        });
        // One survey: its two walks.
        assert_eq!(opens.load(std::sync::atomic::Ordering::SeqCst), 2);
    }

    /// A document nested past [`MAX_DEPTH`], or with more columns than [`MAX_COLUMNS`] or element
    /// paths than [`MAX_PATHS`], is refused; a row's values are held to [`MAX_ROW`].
    #[test]
    fn what_a_survey_keeps_is_held_to_its_limits() {
        let deep = format!(
            "{}{}",
            "<a>".repeat(MAX_DEPTH + 1),
            "</a>".repeat(MAX_DEPTH + 1)
        );
        let err = read(&deep).unwrap_err().to_string();
        assert!(err.contains("nested deeper"), "{err}");
        // Columns past the cap over two rows, each within a row's.
        let half = |from: usize, to: usize| -> String {
            (from..to).map(|i| format!("<c{i}>1</c{i}>")).collect()
        };
        let wide = format!(
            "<r><row>{}</row><row>{}</row></r>",
            half(0, MAX_COLUMNS / 2 + 1),
            half(MAX_COLUMNS / 2 + 1, MAX_COLUMNS + 1)
        );
        let err = read(&wide).unwrap_err().to_string();
        assert!(err.contains("columns"), "{err}");
        let paths: String = (0..=MAX_PATHS).map(|i| format!("<p{i}/>")).collect();
        let err = read(&format!("<r>{paths}</r>")).unwrap_err().to_string();
        assert!(err.contains("element paths"), "{err}");
        let mut open = vec![Open {
            key: Key {
                path: Vec::new(),
                attr: None,
                nth: 1,
            },
            text: String::new(),
            parent: false,
            attributed: false,
            at: 0,
        }];
        let mut size = MAX_ROW - 1;
        assert!(text(&mut open, "a", &mut size).is_ok());
        let err = text(&mut open, "b", &mut size).unwrap_err();
        assert!(err.contains("MiB of values"), "{err}");
    }

    /// A document is read as it streams: rows written as CSV hold one row at a time, however many
    /// the document has.
    #[test]
    fn rows_are_written_one_at_a_time() {
        let rows: String = (0..50_000)
            .map(|i| format!("<row><id>{i}</id><name>name {i}</name></row>"))
            .collect();
        let doc = format!("<rows>{rows}</rows>");
        let layout = layout_of(doc.as_bytes()).unwrap();
        let (written, peak) = crate::alloc_watch::peak(|| {
            let mut csv = transcode(Box::new(Cursor::new(doc.as_bytes())), layout, "t").unwrap();
            std::io::copy(&mut csv, &mut std::io::sink()).unwrap()
        });
        assert!(written > doc.len() as u64 / 3, "{written}");
        assert!(
            peak < 256 * 1024,
            "{peak} bytes held to write {written} bytes of rows"
        );
    }

    /// Malformed XML is refused, not read in part.
    #[test]
    fn malformed_xml_is_refused() {
        for doc in [
            "<r><row><a>1</b></row></r>",
            "<r><row><a>1</a></row>",
            "no xml at all",
        ] {
            assert!(read(doc).is_err(), "{doc}");
        }
    }
}
