//! The dialect of delimited text — its separator, whether it starts with a header, the lines
//! before the table, its encoding — sniffed from its first bytes; and the transcoder that rewrites
//! any dialect into the plain CSV arrow-csv reads.
//!
//! How much is sniffed depends on what the name promised ([`Mode`]):
//! - **`.csv`** has a header, as it always has. Its separator is a comma unless commas do not
//!   split its lines and `;`, a tab or `|` does, as Europe's spreadsheets and statistics offices
//!   write CSV. Text that is not UTF-8 is read as Windows-1252.
//! - **`.tsv`** is split on tabs, as it always is.
//! - **`.data`, `.test`, `.txt`, `.dat`** (the UCI repository's names, and most plain-text dumps)
//!   are sniffed for everything: the separator, runs of spaces and tabs among them; whether the
//!   first row is a header, which it is when it is text over columns of numbers; lines before the
//!   table (`|1x3 Cross validator`), which are skipped; spaces after each separator (`39, Private`),
//!   which are trimmed; and `?`, the UCI repository's missing value, read as null. Text that splits
//!   no way into the same number of fields is refused as no table.
//!
//! The sniff reads at most [`SAMPLE`] bytes. What it finds is the same for the same bytes, so a
//! schema, a read and SQL's passes over one file agree.

use std::io::{BufRead, Read};

use crate::error::{EngineError, Result};

/// The most bytes a dialect is sniffed from.
pub(crate) const SAMPLE: usize = 64 * 1024;

/// The most lines of the sample a dialect is sniffed from.
const LINES: usize = 500;

/// The share of a table's lines that must split into its number of fields.
const CONSISTENT: f64 = 0.9;

/// What a file's name promised about its text — see the module docs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Mode {
    Csv,
    Tsv,
    Text,
    /// XML, read through [`super::xml`] as the plain CSV it is transcoded into: never sniffed.
    Xml,
}

/// What separates a line's fields.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Sep {
    Byte(u8),
    /// Runs of spaces and tabs, outside double quotes.
    Spaces,
}

/// A text file's dialect — see the module docs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Dialect {
    pub sep: Sep,
    /// Whether the table's first line names its columns.
    pub header: bool,
    /// Lines before the table's first, skipped.
    pub skip: usize,
    /// Whether a field's surrounding spaces are dropped.
    pub trim: bool,
    /// Whether a field that is `?` is missing.
    pub question_null: bool,
    /// Whether the text is Windows-1252 rather than UTF-8.
    pub latin1: bool,
}

impl Dialect {
    /// A header row, then rows split on `delimiter`: CSV and TSV as they were always read.
    pub(crate) fn plain(delimiter: u8) -> Dialect {
        Dialect {
            sep: Sep::Byte(delimiter),
            header: true,
            skip: 0,
            trim: false,
            question_null: false,
            latin1: false,
        }
    }

    /// Whether arrow-csv (and DataFusion's own CSV reader) reads this as it is, split on
    /// `delimiter` under a header row.
    pub(crate) fn is_plain(&self, delimiter: u8) -> bool {
        *self == Dialect::plain(delimiter)
    }

    /// The dialect in words, for a message.
    pub(crate) fn describe(&self) -> String {
        let sep = match self.sep {
            Sep::Byte(b'\t') => "tab-separated".to_string(),
            Sep::Byte(b) => format!("`{}`-separated", b as char),
            Sep::Spaces => "separated by spaces".to_string(),
        };
        let mut parts = vec![sep];
        parts.push(
            if self.header {
                "with a header"
            } else {
                "with no header"
            }
            .to_string(),
        );
        if self.skip > 0 {
            parts.push(format!("after {} line(s) skipped", self.skip));
        }
        if self.latin1 {
            parts.push("Windows-1252".to_string());
        }
        parts.join(", ")
    }
}

/// The dialect of text that starts with `head`, which is the whole text when `complete`. `shown`
/// names it in a refusal.
pub(crate) fn sniff(head: &[u8], complete: bool, mode: Mode, shown: &str) -> Result<Dialect> {
    let head = head.strip_prefix(b"\xEF\xBB\xBF").unwrap_or(head);
    if mode == Mode::Text && head.contains(&0) {
        return Err(not_a_table(shown, "it is not text"));
    }
    let (text, latin1) = decode(head, complete);
    let mut lines: Vec<&str> = text
        .split('\n')
        .map(|l| l.strip_suffix('\r').unwrap_or(l))
        .collect();
    if !complete && lines.len() > 1 {
        // The last line may be cut short where the sample ends.
        lines.pop();
    }
    lines.truncate(LINES);

    match mode {
        Mode::Tsv => Ok(Dialect {
            latin1,
            ..Dialect::plain(b'\t')
        }),
        Mode::Xml => Ok(Dialect::plain(b',')),
        Mode::Csv => {
            let comma = fit(&lines, Sep::Byte(b','), false);
            let chosen = if comma.qualifies() {
                comma
            } else {
                // Commas do not split it: another separator that does.
                [Sep::Byte(b';'), Sep::Byte(b'\t'), Sep::Byte(b'|')]
                    .into_iter()
                    .map(|sep| fit(&lines, sep, false))
                    .filter(Fit::qualifies)
                    .reduce(Fit::better)
                    .unwrap_or(comma)
            };
            Ok(Dialect {
                latin1,
                ..Dialect::plain(match chosen.sep {
                    Sep::Byte(b) => b,
                    Sep::Spaces => b',',
                })
            })
        }
        Mode::Text => {
            let chosen = [
                Sep::Byte(b','),
                Sep::Byte(b';'),
                Sep::Byte(b'\t'),
                Sep::Byte(b'|'),
                Sep::Spaces,
            ]
            .into_iter()
            .map(|sep| fit(&lines, sep, true))
            .filter(Fit::qualifies)
            .reduce(Fit::better)
            .ok_or_else(|| {
                not_a_table(
                    shown,
                    "no separator splits its lines into the same number of fields",
                )
            })?;
            let trim = match chosen.sep {
                Sep::Byte(b) => spaced_after(&lines[chosen.start..], b),
                Sep::Spaces => true,
            };
            let rows: Vec<Vec<String>> = lines[chosen.start..]
                .iter()
                .filter(|l| !l.trim().is_empty())
                .take(21)
                .map(|l| split(l, chosen.sep, trim))
                .collect();
            Ok(Dialect {
                sep: chosen.sep,
                header: has_header(&rows),
                skip: chosen.start,
                trim,
                question_null: true,
                latin1,
            })
        }
    }
}

fn not_a_table(shown: &str, why: &str) -> EngineError {
    EngineError::UnsupportedFormat {
        detail: format!("{shown} is not a delimited table: {why}"),
    }
}

/// `head` as text: UTF-8, or — when it is not, but for a character cut short at the end of a
/// sample — Windows-1252, and whether it was that.
fn decode(head: &[u8], complete: bool) -> (String, bool) {
    match std::str::from_utf8(head) {
        Ok(text) => (text.to_string(), false),
        Err(e) if !complete && e.error_len().is_none() => (
            String::from_utf8_lossy(&head[..e.valid_up_to()]).into_owned(),
            false,
        ),
        Err(_) => (head.iter().map(|&b| cp1252(b)).collect(), true),
    }
}

/// The character Windows-1252 maps `b` to.
pub(crate) fn cp1252(b: u8) -> char {
    const HIGH: [char; 32] = [
        '€', '\u{81}', '‚', 'ƒ', '„', '…', '†', '‡', 'ˆ', '‰', 'Š', '‹', 'Œ', '\u{8d}', 'Ž',
        '\u{8f}', '\u{90}', '‘', '’', '“', '”', '•', '–', '—', '˜', '™', 'š', '›', 'œ', '\u{9d}',
        'ž', 'Ÿ',
    ];
    match b {
        0x80..=0x9F => HIGH[usize::from(b - 0x80)],
        b => char::from(b),
    }
}

/// How one separator splits a sample.
#[derive(Debug, Clone, Copy)]
struct Fit {
    sep: Sep,
    /// Fields per line, the most common count.
    width: usize,
    /// The table's first line: lines before it split differently.
    start: usize,
    /// The share of the table's lines with `width` fields.
    consistency: f64,
    lines: usize,
    /// The table's lines with `width` fields.
    fitting: usize,
    /// Its place in the order separators are tried, the earlier winning a tie.
    order: usize,
}

impl Fit {
    fn qualifies(&self) -> bool {
        self.width >= 2 && self.lines >= 1 && self.consistency >= CONSISTENT
    }

    /// The better of two fits: the more consistent, then the one more lines fit (a separator
    /// that fits one line after a long preamble fits less of the text), then the more fields,
    /// then the earlier.
    fn better(a: Fit, b: Fit) -> Fit {
        let key = |f: &Fit| {
            (
                (f.consistency * 1000.0).round() as i64,
                f.fitting,
                f.width,
                std::cmp::Reverse(f.order),
            )
        };
        if key(&b) > key(&a) {
            b
        } else {
            a
        }
    }
}

/// How `sep` splits `lines`; with `preamble`, lines before the first of the table's width are
/// set aside rather than counted against it.
fn fit(lines: &[&str], sep: Sep, preamble: bool) -> Fit {
    let order = match sep {
        Sep::Byte(b',') => 0,
        Sep::Byte(b';') => 1,
        Sep::Byte(b'\t') => 2,
        Sep::Byte(_) => 3,
        Sep::Spaces => 4,
    };
    let counts: Vec<Option<usize>> = lines
        .iter()
        .map(|l| (!l.trim().is_empty()).then(|| count(l, sep)))
        .collect();
    let mut tally = std::collections::BTreeMap::new();
    for n in counts.iter().flatten() {
        *tally.entry(*n).or_insert(0usize) += 1;
    }
    let width = tally
        .iter()
        .max_by_key(|(n, c)| (**c, **n))
        .map_or(0, |(n, _)| *n);
    let first = counts.iter().position(Option::is_some).unwrap_or(0);
    let start = if preamble {
        counts
            .iter()
            .position(|c| *c == Some(width))
            .unwrap_or(first)
    } else {
        first
    };
    let table: Vec<usize> = counts[start..].iter().flatten().copied().collect();
    let fitting = table.iter().filter(|n| **n == width).count();
    Fit {
        sep,
        width,
        start,
        consistency: if table.is_empty() {
            0.0
        } else {
            fitting as f64 / table.len() as f64
        },
        lines: table.len(),
        fitting,
        order,
    }
}

/// How many fields `line` splits into on `sep`.
fn count(line: &str, sep: Sep) -> usize {
    match sep {
        Sep::Byte(b) => {
            let (mut n, mut quoted) = (1, false);
            for c in line.bytes() {
                match c {
                    b'"' => quoted = !quoted,
                    c if c == b && !quoted => n += 1,
                    _ => {}
                }
            }
            n
        }
        Sep::Spaces => spaced(line).len(),
    }
}

/// Whether, in most of `lines`, every `sep` is followed by a space: `39, Private`.
fn spaced_after(lines: &[&str], sep: u8) -> bool {
    let (mut seps, mut spaced) = (0usize, 0usize);
    for line in lines.iter().filter(|l| !l.trim().is_empty()) {
        let bytes = line.as_bytes();
        for (i, b) in bytes.iter().enumerate() {
            if *b == sep {
                seps += 1;
                if bytes.get(i + 1) == Some(&b' ') {
                    spaced += 1;
                }
            }
        }
    }
    seps > 0 && spaced as f64 / seps as f64 >= CONSISTENT
}

/// `line`'s fields on `sep`, unquoted, trimmed when `trim`: for the header sniff.
fn split(line: &str, sep: Sep, trim: bool) -> Vec<String> {
    match sep {
        Sep::Spaces => spaced(line),
        Sep::Byte(b) => {
            // Split as the transcoder splits: spaces after each separator dropped first.
            let line: Vec<u8> = if trim {
                let mut out = Vec::new();
                Despaced::new(line.as_bytes(), b)
                    .read_to_end(&mut out)
                    .unwrap_or_default();
                out
            } else {
                line.as_bytes().to_vec()
            };
            let mut reader = csv::ReaderBuilder::new()
                .delimiter(b)
                .has_headers(false)
                .flexible(true)
                .trim(if trim {
                    csv::Trim::All
                } else {
                    csv::Trim::None
                })
                .from_reader(line.as_slice());
            reader
                .records()
                .next()
                .and_then(|r| r.ok())
                .map(|r| r.iter().map(str::to_string).collect())
                .unwrap_or_default()
        }
    }
}

/// `line` split on runs of spaces and tabs, a double-quoted field kept whole and unquoted.
fn spaced(line: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut chars = line.chars().peekable();
    loop {
        while chars.peek().is_some_and(|c| *c == ' ' || *c == '\t') {
            chars.next();
        }
        let Some(&first) = chars.peek() else {
            return out;
        };
        let mut field = String::new();
        if first == '"' {
            chars.next();
            for c in chars.by_ref() {
                if c == '"' {
                    break;
                }
                field.push(c);
            }
        } else {
            while let Some(&c) = chars.peek() {
                if c == ' ' || c == '\t' {
                    break;
                }
                field.push(c);
                chars.next();
            }
        }
        out.push(field);
    }
}

/// Whether the first of `rows` is a header: text over columns of numbers, or of another length
/// than a column whose values all have one. Each column with a verdict votes.
fn has_header(rows: &[Vec<String>]) -> bool {
    let Some((first, rest)) = rows.split_first() else {
        return false;
    };
    let mut votes = 0i32;
    for (j, name) in first.iter().enumerate() {
        let values: Vec<&str> = rest
            .iter()
            .filter_map(|r| r.get(j))
            .map(String::as_str)
            .filter(|v| !v.is_empty() && *v != "?")
            .collect();
        if values.is_empty() || name.is_empty() || name == "?" {
            continue;
        }
        if values.iter().all(|v| is_number(v)) {
            votes += if is_number(name) { -1 } else { 1 };
        } else if let Some(len) = values.first().map(|v| v.chars().count()) {
            if values.iter().all(|v| v.chars().count() == len) {
                votes += if name.chars().count() == len { -1 } else { 1 };
            }
        }
    }
    votes > 0
}

fn is_number(v: &str) -> bool {
    v.parse::<f64>().is_ok()
}

/// `input`, in `dialect`, rewritten as the plain CSV arrow-csv reads: comma-separated, under a
/// header (`column_1`… when it has none), `?` and surrounding spaces gone where the dialect says,
/// lines before the table and empty rows skipped. `shown` names it in an error.
pub(crate) fn transcode<'a>(
    input: Box<dyn BufRead + Send + 'a>,
    dialect: &Dialect,
    shown: &str,
) -> Box<dyn BufRead + Send + 'a> {
    Box::new(std::io::BufReader::with_capacity(
        SAMPLE,
        Transcoder::new(input, dialect.clone(), shown.to_string()),
    ))
}

/// Where a transcoder takes its records from.
enum Records<'a> {
    Delimited(csv::ByteRecordsIntoIter<Box<dyn Read + Send + 'a>>),
    Spaced(Decoded<'a>),
}

struct Transcoder<'a> {
    records: Records<'a>,
    dialect: Dialect,
    shown: String,
    /// Columns in the table, once its first row is read.
    width: Option<usize>,
    out: Vec<u8>,
    at: usize,
    line: usize,
    done: bool,
}

impl<'a> Transcoder<'a> {
    fn new(input: Box<dyn BufRead + Send + 'a>, dialect: Dialect, shown: String) -> Transcoder<'a> {
        let decoded = Decoded {
            inner: input,
            latin1: dialect.latin1,
            start: true,
            pending: Vec::new(),
            skip: dialect.skip,
        };
        let records = match dialect.sep {
            Sep::Byte(b) => Records::Delimited(
                csv::ReaderBuilder::new()
                    .delimiter(b)
                    .has_headers(false)
                    .flexible(true)
                    .trim(if dialect.trim {
                        csv::Trim::All
                    } else {
                        csv::Trim::None
                    })
                    .from_reader(if dialect.trim {
                        Box::new(Despaced::new(decoded, b)) as Box<dyn Read + Send + 'a>
                    } else {
                        Box::new(decoded)
                    })
                    .into_byte_records(),
            ),
            Sep::Spaces => Records::Spaced(decoded),
        };
        Transcoder {
            records,
            line: dialect.skip,
            dialect,
            shown,
            width: None,
            out: Vec::new(),
            at: 0,
            done: false,
        }
    }

    /// The next record's fields, or `None` at the end.
    fn next_record(&mut self) -> std::io::Result<Option<Vec<Vec<u8>>>> {
        match &mut self.records {
            Records::Delimited(records) => match records.next() {
                None => Ok(None),
                Some(Ok(record)) => {
                    self.line = record
                        .position()
                        .map_or(self.line + 1, |p| self.dialect.skip + p.line() as usize);
                    Ok(Some(record.iter().map(<[u8]>::to_vec).collect()))
                }
                Some(Err(e)) => Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!("{}: {e}", self.shown),
                )),
            },
            Records::Spaced(input) => {
                let mut line = Vec::new();
                loop {
                    line.clear();
                    if input.read_until(b'\n', &mut line)? == 0 {
                        return Ok(None);
                    }
                    self.line += 1;
                    let text = String::from_utf8_lossy(&line);
                    let text = text.trim_end_matches(['\n', '\r']);
                    if text.trim().is_empty() {
                        continue;
                    }
                    return Ok(Some(
                        spaced(text).into_iter().map(String::into_bytes).collect(),
                    ));
                }
            }
        }
    }

    /// Fill `out` with the next rows, or the header: `false` at the end.
    fn fill(&mut self) -> std::io::Result<bool> {
        // What was read of the last fill is gone: the buffer starts empty.
        let mut buf = std::mem::take(&mut self.out);
        buf.clear();
        let mut writer = csv::WriterBuilder::new().flexible(true).from_writer(buf);
        while writer.get_ref().len() < SAMPLE {
            let Some(mut fields) = self.next_record()? else {
                self.done = true;
                break;
            };
            if self.dialect.question_null {
                for f in fields.iter_mut().filter(|f| f.as_slice() == b"?") {
                    f.clear();
                }
            }
            if fields.iter().all(Vec::is_empty) {
                continue;
            }
            let width = match self.width {
                Some(width) => width,
                None => {
                    let width = fields.len();
                    self.width = Some(width);
                    if self.dialect.header {
                        writer.write_record(names(&fields)).map_err(other)?;
                        continue;
                    }
                    let generated: Vec<String> =
                        (1..=width).map(|i| format!("column_{i}")).collect();
                    writer.write_record(&generated).map_err(other)?;
                    width
                }
            };
            while fields.len() > width && fields.last().is_some_and(Vec::is_empty) {
                fields.pop();
            }
            if fields.len() > width {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!(
                        "{} line {} has {} fields, and its table has {width}",
                        self.shown,
                        self.line,
                        fields.len()
                    ),
                ));
            }
            fields.resize(width, Vec::new());
            writer.write_record(&fields).map_err(other)?;
        }
        self.out = writer.into_inner().map_err(|e| other(e.into_error()))?;
        self.at = 0;
        Ok(!self.out.is_empty())
    }
}

/// A header's names: an empty one is `column_<n>`, and a repeated one gets `_2`, `_3`….
fn names(fields: &[Vec<u8>]) -> Vec<String> {
    let mut seen = std::collections::HashSet::new();
    fields
        .iter()
        .enumerate()
        .map(|(i, f)| {
            let name = String::from_utf8_lossy(f).trim().to_string();
            let name = if name.is_empty() {
                format!("column_{}", i + 1)
            } else {
                name
            };
            let mut unique = name.clone();
            let mut n = 2;
            while !seen.insert(unique.clone()) {
                unique = format!("{name}_{n}");
                n += 1;
            }
            unique
        })
        .collect()
}

fn other(e: impl std::fmt::Display) -> std::io::Error {
    std::io::Error::other(e.to_string())
}

impl Read for Transcoder<'_> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        if self.at >= self.out.len() && (self.done || !self.fill()?) {
            return Ok(0);
        }
        let n = buf.len().min(self.out.len() - self.at);
        buf[..n].copy_from_slice(&self.out[self.at..self.at + n]);
        self.at += n;
        Ok(n)
    }
}

/// Text with the spaces after each separator and at each line's start dropped, outside quotes:
/// the parser recognises a quoted field only at its start, so `38, "a, b"` would otherwise split
/// inside the quotes.
struct Despaced<R> {
    inner: R,
    sep: u8,
    quoted: bool,
    /// Whether the last byte was a quote inside a quoted field: its end, or the first of two.
    closing: bool,
    /// Whether the last byte ended a field.
    after: bool,
}

impl<R> Despaced<R> {
    fn new(inner: R, sep: u8) -> Self {
        Despaced {
            inner,
            sep,
            quoted: false,
            closing: false,
            after: true,
        }
    }
}

impl<R: Read> Read for Despaced<R> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        loop {
            let n = self.inner.read(buf)?;
            if n == 0 {
                return Ok(0);
            }
            let mut kept = 0;
            for i in 0..n {
                let b = buf[i];
                let space = b == b' ' || (b == b'\t' && self.sep != b'\t');
                if self.after && !self.quoted && space {
                    continue;
                }
                let start = std::mem::replace(&mut self.after, false);
                if std::mem::replace(&mut self.closing, false) {
                    // `""` inside quotes is one quote; anything else after a quote ends them.
                    self.quoted = b == b'"';
                    if self.quoted {
                        buf[kept] = b;
                        kept += 1;
                        continue;
                    }
                }
                if self.quoted {
                    self.closing = b == b'"';
                } else if b == b'"' && start {
                    self.quoted = true;
                } else if b == self.sep || b == b'\n' {
                    self.after = true;
                }
                buf[kept] = b;
                kept += 1;
            }
            if kept > 0 {
                return Ok(kept);
            }
        }
    }
}

/// Text as UTF-8: a byte-order mark dropped, Windows-1252 decoded, and the lines before the table
/// skipped.
struct Decoded<'a> {
    inner: Box<dyn BufRead + Send + 'a>,
    latin1: bool,
    start: bool,
    /// Decoded bytes not yet read.
    pending: Vec<u8>,
    /// Lines still to skip.
    skip: usize,
}

impl Decoded<'_> {
    fn prepare(&mut self) -> std::io::Result<()> {
        if self.start {
            self.start = false;
            let head = self.inner.fill_buf()?;
            if head.starts_with(b"\xEF\xBB\xBF") {
                self.inner.consume(3);
            }
            let mut line = Vec::new();
            while self.skip > 0 {
                line.clear();
                if self.inner.read_until(b'\n', &mut line)? == 0 {
                    break;
                }
                self.skip -= 1;
            }
        }
        Ok(())
    }
}

impl Read for Decoded<'_> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        self.prepare()?;
        if !self.latin1 {
            return self.inner.read(buf);
        }
        if self.pending.is_empty() {
            let raw = self.inner.fill_buf()?;
            if raw.is_empty() {
                return Ok(0);
            }
            let n = raw.len().min(SAMPLE);
            let mut decoded = String::with_capacity(n * 2);
            decoded.extend(raw[..n].iter().map(|&b| cp1252(b)));
            self.inner.consume(n);
            self.pending = decoded.into_bytes();
        }
        let n = buf.len().min(self.pending.len());
        buf[..n].copy_from_slice(&self.pending[..n]);
        self.pending.drain(..n);
        Ok(n)
    }
}

impl BufRead for Decoded<'_> {
    fn fill_buf(&mut self) -> std::io::Result<&[u8]> {
        self.prepare()?;
        if !self.latin1 {
            return self.inner.fill_buf();
        }
        if self.pending.is_empty() {
            let raw = self.inner.fill_buf()?;
            let n = raw.len().min(SAMPLE);
            let decoded: String = raw[..n].iter().map(|&b| cp1252(b)).collect();
            self.inner.consume(n);
            self.pending = decoded.into_bytes();
        }
        Ok(&self.pending)
    }

    fn consume(&mut self, amt: usize) {
        if self.latin1 {
            self.pending.drain(..amt.min(self.pending.len()));
        } else {
            self.inner.consume(amt);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn text(head: &str) -> Dialect {
        sniff(head.as_bytes(), true, Mode::Text, "t").unwrap()
    }

    fn transcoded(body: &[u8], dialect: &Dialect) -> String {
        let mut out = String::new();
        transcode(Box::new(body), dialect, "t")
            .read_to_string(&mut out)
            .unwrap();
        out
    }

    fn despaced(text: &str, sep: u8) -> String {
        let mut out = String::new();
        Despaced::new(text.as_bytes(), sep)
            .read_to_string(&mut out)
            .unwrap();
        out
    }

    /// A quote opens a quoted field only at the field's start, as the parser reads it: one inside
    /// a field (`5" pipe`) is a character, and the spaces after the separators that follow it are
    /// still dropped. Inside quotes, a doubled quote is one and the field goes on.
    #[test]
    fn a_quote_opens_a_field_only_at_its_start() {
        assert_eq!(
            despaced("5\" pipe, 3, x\n6\" pipe, 4, y\n", b','),
            "5\" pipe,3,x\n6\" pipe,4,y\n"
        );
        assert_eq!(
            despaced("38, \"a, b\", \"say \"\"hi, there\"\"\", 7\n", b','),
            "38,\"a, b\",\"say \"\"hi, there\"\"\",7\n"
        );
    }

    /// The UCI repository's shapes, each sniffed as it is written.
    #[test]
    fn uci_files_are_sniffed_as_they_are_written() {
        // iris.data: commas, no header.
        let iris = text("5.1,3.5,1.4,0.2,Iris-setosa\n4.9,3.0,1.4,0.2,Iris-setosa\n7.0,3.2,4.7,1.4,Iris-versicolor\n\n");
        assert_eq!(
            (iris.sep, iris.header, iris.skip, iris.trim),
            (Sep::Byte(b','), false, 0, false)
        );
        // adult.test: a preamble line, `, ` separators, `?` missing.
        let adult = text("|1x3 Cross validator\n25, Private, 226802, 11th, ?, <=50K.\n38, Private, 89814, HS-grad, 9, <=50K.\n28, Local-gov, 336951, Assoc-acdm, 12, >50K.\n");
        assert_eq!(
            (adult.sep, adult.header, adult.skip, adult.trim),
            (Sep::Byte(b','), false, 1, true)
        );
        // seeds_dataset.txt: tabs, some doubled.
        let seeds = text("15.26\t14.84\t0.871\t1\n14.88\t14.57\t\t0.8811\t1\n14.29\t14.09\t0.905\t1\n13.84\t13.94\t0.8955\t1\n13.16\t13.82\t0.8724\t1\n");
        assert_eq!((seeds.sep, seeds.header), (Sep::Spaces, false));
        // auto-mpg.data: spaces, a tab, a quoted name with spaces.
        let mpg = text("18.0   8   307.0      130.0\t\"chevrolet chevelle malibu\"\n15.0   8   350.0      165.0\t\"buick skylark 320\"\n");
        assert_eq!((mpg.sep, mpg.header), (Sep::Spaces, false));
        // household_power_consumption.txt: `;`, a header over numbers.
        let power = text("Date;Time;Global_active_power;Voltage\n16/12/2006;17:24:00;4.216;234.840\n16/12/2006;17:25:00;5.360;233.630\n");
        assert_eq!((power.sep, power.header), (Sep::Byte(b';'), true));
        // mushroom: one-letter codes everywhere, no header.
        let mush = text("p,x,s,n\ne,x,s,y\ne,b,s,w\np,x,y,w\n");
        assert!(!mush.header);
    }

    /// A `.csv` keeps its header and its commas, unless commas do not split it and `;` does.
    #[test]
    fn a_csv_keeps_commas_unless_they_do_not_split_it() {
        let sniff_csv = |s: &str| sniff(s.as_bytes(), true, Mode::Csv, "t").unwrap();
        assert!(sniff_csv("a,b\n1,2\n3,4\n").is_plain(b','));
        assert!(
            sniff_csv("only\n1\n2\n").is_plain(b','),
            "one column stays one column"
        );
        let wine = sniff_csv(
            "\"fixed acidity\";\"volatile acidity\";\"quality\"\n7.4;0.7;5\n7.8;0.88;5\n",
        );
        assert!(wine.is_plain(b';'));
        // Decimal commas under `;`: commas split lines unevenly, `;` evenly.
        let air = sniff_csv("Date;Time;CO(GT);T;;\r\n10/03/2004;18.00.00;2,6;13,6;;\r\n10/03/2004;19.00.00;2;13,3;;\r\n");
        assert!(air.is_plain(b';'), "{air:?}");
        // Windows-1252 is read as such.
        let latin = sniff(b"nom;r\xe9gion\nCaf\xe9;\xcele\n", true, Mode::Csv, "t").unwrap();
        assert!(latin.latin1 && latin.sep == Sep::Byte(b';'));
    }

    /// Prose, binary and one-column text are no table, said so.
    #[test]
    fn text_that_is_no_table_is_refused() {
        for (body, says) in [
            (
                &b"This is a README.\nIt explains the data, briefly.\nSee also the paper\n"[..],
                "no separator",
            ),
            (&b"\x00\x01binary\x00"[..], "not text"),
        ] {
            let err = sniff(body, true, Mode::Text, "notes.txt")
                .unwrap_err()
                .to_string();
            assert!(err.contains(says), "{err}");
        }
    }

    /// The transcoder writes plain CSV: generated names, a skipped preamble, trimmed fields, `?`
    /// as empty, quoted values kept, short rows padded and empty rows dropped.
    #[test]
    fn the_transcoder_writes_plain_csv() {
        let adult = text("|1x3 Cross validator\n25, Private, ?, x\n38, \"a, b\", 9, y\n");
        let out = transcoded(
            b"|1x3 Cross validator\n25, Private, ?, x\n38, \"a, b\", 9, y\n\n",
            &adult,
        );
        assert_eq!(
            out,
            "column_1,column_2,column_3,column_4\n25,Private,,x\n38,\"a, b\",9,y\n"
        );

        let mpg = text("18.0   8\t\"chevrolet chevelle\"\n15.0 8 \"buick\"\n");
        let out = transcoded(
            b"18.0   8\t\"chevrolet chevelle\"\n15.0 8 \"buick\"\n",
            &mpg,
        );
        assert_eq!(
            out,
            "column_1,column_2,column_3\n18.0,8,chevrolet chevelle\n15.0,8,buick\n"
        );

        let air = Dialect::plain(b';');
        let mut air = air;
        air.question_null = true;
        let out = transcoded(
            b"Date;CO;;\r\n10/03/2004;2,6;;\r\n;;;\r\n11/03/2004;2\r\n",
            &air,
        );
        assert_eq!(
            out,
            "Date,CO,column_3,column_4\n10/03/2004,\"2,6\",,\n11/03/2004,2,,\n"
        );

        let latin = Dialect {
            latin1: true,
            ..Dialect::plain(b';')
        };
        let out = transcoded(b"nom;prix\nCaf\xe9;\x80\n", &latin);
        assert_eq!(out, "nom,prix\nCafé,€\n");

        let dup = Dialect::plain(b',');
        let out = transcoded(b"a,a,\n1,2,3\n", &dup);
        assert_eq!(out, "a,a_2,column_3\n1,2,3\n");
    }

    /// Text longer than one fill reads once, in order: no row is repeated or lost.
    #[test]
    fn a_long_text_is_transcoded_once() {
        let mut body = String::new();
        for i in 0..20_000 {
            body.push_str(&format!("{i};x\n"));
        }
        let d = text(&body);
        let out = transcoded(body.as_bytes(), &d);
        let lines: Vec<&str> = out.lines().collect();
        assert_eq!(lines.len(), 20_001, "a header and every row, once");
        assert_eq!(lines[1], "0,x");
        assert_eq!(lines[20_000], "19999,x");
    }

    /// A row with more fields than its table is refused with its line.
    #[test]
    fn a_row_too_wide_is_refused_with_its_line() {
        let d = text("1,2\n3,4\n5,6\n");
        let mut out = String::new();
        let err = transcode(Box::new(&b"1,2\n3,4\n5,6,7\n"[..]), &d, "t.data")
            .read_to_string(&mut out)
            .unwrap_err()
            .to_string();
        assert!(err.contains("t.data line 3 has 3 fields"), "{err}");
    }
}
