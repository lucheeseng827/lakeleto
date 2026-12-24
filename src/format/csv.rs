//! Delimited text, read by arrow-csv: CSV and TSV under a header row, and the plain-text tables
//! open data ships as (`.data`, `.txt`) — one reader, three registry entries.
//!
//! Each reads in the dialect sniffed from its first bytes ([`super::dialect`]): a `.csv` keeps its
//! commas unless they do not split it and `;`, a tab or `|` does; a `.tsv` is split on tabs; text
//! (`.data`, `.test`, `.txt`, `.dat`) is sniffed for its separator, header, preamble and `?` nulls.
//! Text in the dialect CSV always had is read as it always was. Any other is rewritten into that
//! one as it is read ([`super::dialect::transcode`]), so arrow-csv reads every dialect alike, and
//! SQL reads a file DataFusion would split otherwise in passes through this reader.
//!
//! An object in a store is read as its bytes arrive ([`Input::Object`]), in one request per read:
//! the bytes the dialect is sniffed from and the rows a schema is inferred from are the first the
//! read decodes, so they are taken once.

use std::fs::File;
use std::io::{BufRead, BufReader, Cursor, Read};
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::{ArrowError, SchemaRef};

use super::dialect::{self, Dialect, Mode};
use super::{
    batch_size_for, collect, until_cancelled, Cache, FileSchema, FormatReader, Input, Pass, PassFn,
    ReadOptions, SqlSupport, Version,
};
use crate::context::RequestContext;
use crate::error::{EngineError, Result};
use crate::source::{Codec, Format};

pub(crate) struct Delimited {
    format: Format,
    extensions: &'static [&'static str],
    /// How much of its dialect is sniffed.
    mode: Mode,
    /// [`Delimited::pass`] for this format, as SQL takes it.
    pass: PassFn,
}

pub(crate) static CSV: Delimited = Delimited {
    format: Format::Csv,
    extensions: &["csv"],
    mode: Mode::Csv,
    pass: csv_pass,
};

pub(crate) static TSV: Delimited = Delimited {
    format: Format::Tsv,
    extensions: &["tsv"],
    mode: Mode::Tsv,
    pass: tsv_pass,
};

/// Plain-text tables: the UCI repository's `.data` and `.test`, and `.txt` and `.dat` dumps.
pub(crate) static TEXT: Delimited = Delimited {
    format: Format::Text,
    extensions: &["data", "test", "txt", "dat"],
    mode: Mode::Text,
    pass: text_pass,
};

/// XML documents: their rows, as [`super::xml`] finds them, written as CSV and read as CSV is.
pub(crate) static XML: Delimited = Delimited {
    format: Format::Xml,
    extensions: &["xml"],
    mode: Mode::Xml,
    pass: xml_pass,
};

/// SQL's pass over a compressed CSV file.
fn csv_pass(
    input: Input<'_>,
    opts: &ReadOptions<'_>,
    schema: &SchemaRef,
    each: &mut dyn FnMut(RecordBatch) -> bool,
) -> Result<Pass> {
    CSV.pass(input, opts, schema, each)
}

/// SQL's pass over a compressed TSV file.
fn tsv_pass(
    input: Input<'_>,
    opts: &ReadOptions<'_>,
    schema: &SchemaRef,
    each: &mut dyn FnMut(RecordBatch) -> bool,
) -> Result<Pass> {
    TSV.pass(input, opts, schema, each)
}

/// SQL's pass over an XML document.
fn xml_pass(
    input: Input<'_>,
    opts: &ReadOptions<'_>,
    schema: &SchemaRef,
    each: &mut dyn FnMut(RecordBatch) -> bool,
) -> Result<Pass> {
    XML.pass(input, opts, schema, each)
}

/// SQL's pass over a text table.
fn text_pass(
    input: Input<'_>,
    opts: &ReadOptions<'_>,
    schema: &SchemaRef,
    each: &mut dyn FnMut(RecordBatch) -> bool,
) -> Result<Pass> {
    TEXT.pass(input, opts, schema, each)
}

/// Schemas found wider than the sample one was inferred from — a value past the first rows that
/// they did not anticipate (`77.5` where they held whole numbers): the whole file's, inferred when
/// a read or a pass met it, keyed by the file's version and the format it was read as.
static WIDER: Cache<(Version, &str), SchemaRef> = Cache::new();

/// Whether DataFusion's CSV reader reads a file as this reader does, by the file's version and
/// the format it was read as: learning it reads the file's first bytes, once a version.
static NATIVE: Cache<(Version, &str), bool> = Cache::new();

/// What a message calls `input`.
fn shown(input: Input<'_>) -> String {
    match input {
        Input::File(path) => path.display().to_string(),
        Input::Bytes(_) => "the text".to_string(),
        Input::Object(object) => object.uri().to_string(),
    }
}

impl Delimited {
    /// How arrow-csv reads text split on `delimiter`: a header row, then rows.
    fn arrow_dialect(delimiter: u8) -> arrow_csv::reader::Format {
        arrow_csv::reader::Format::default()
            .with_header(true)
            .with_delimiter(delimiter)
    }

    /// `input`'s bytes, opened once.
    fn open<'a>(&self, input: Input<'a>) -> Result<Box<dyn BufRead + Send + 'a>> {
        Ok(match input {
            Input::File(path) => Box::new(BufReader::new(File::open(path)?)),
            Input::Bytes(bytes) => Box::new(Cursor::new(bytes)),
            Input::Object(object) => object.open(None)?,
        })
    }

    /// `input`'s dialect, sniffed from its first bytes, and its bytes, opened once and still
    /// starting with them.
    fn sniffed<'a>(&self, input: Input<'a>) -> Result<(Dialect, Box<dyn BufRead + Send + 'a>)> {
        let mut raw = self.open(input)?;
        let mut head = Vec::with_capacity(dialect::SAMPLE.min(64 * 1024));
        (&mut raw)
            .take(dialect::SAMPLE as u64)
            .read_to_end(&mut head)?;
        let complete = head.len() < dialect::SAMPLE;
        let found = dialect::sniff(&head, complete, self.mode, &shown(input))?;
        let stream: Box<dyn BufRead + Send + 'a> = Box::new(Cursor::new(head).chain(raw));
        Ok((found, stream))
    }

    /// Whether `dialect` is the one this format always had, read by arrow-csv (and DataFusion) as
    /// it is: never for XML, which is always rewritten.
    fn plain(&self, dialect: &Dialect) -> bool {
        self.mode != Mode::Xml && dialect.is_plain(self.format.delimiter())
    }

    /// `input` as text arrow-csv reads, the delimiter it reads it with, and how it was read when
    /// that is not this format's own dialect: as it is in that dialect, rewritten as plain CSV in
    /// any other, and an XML document's rows written as CSV. Opened once (an XML document's
    /// survey, kept per version, aside).
    fn text<'a>(
        &self,
        input: Input<'a>,
    ) -> Result<(Box<dyn BufRead + Send + 'a>, u8, Option<String>)> {
        if self.mode == Mode::Xml {
            return self.xml_rows(input);
        }
        let (found, stream) = self.sniffed(input)?;
        if self.plain(&found) {
            return Ok((stream, self.format.delimiter(), None));
        }
        let text = dialect::transcode(stream, &found, &shown(input));
        Ok((text, b',', Some(found.describe())))
    }

    /// An XML document's rows written as CSV, and how they were found.
    #[cfg(feature = "xml")]
    fn xml_rows<'a>(
        &self,
        input: Input<'a>,
    ) -> Result<(Box<dyn BufRead + Send + 'a>, u8, Option<String>)> {
        let shown = shown(input);
        let layout = super::xml::layout(&|| self.open(input), Version::of(input), &shown)?;
        let read_as = Some(layout.describe());
        let text = super::xml::transcode(self.open(input)?, layout, &shown)?;
        Ok((text, b',', read_as))
    }

    /// A build without `xml` reads no XML document: it says how to.
    #[cfg(not(feature = "xml"))]
    fn xml_rows<'a>(
        &self,
        input: Input<'a>,
    ) -> Result<(Box<dyn BufRead + Send + 'a>, u8, Option<String>)> {
        Err(EngineError::UnsupportedFormat {
            detail: format!(
                "{} is an XML document: reading one needs the `xml` feature \
                 (`cargo install lakeleto --features xml`), which the release binaries and the \
                 image have",
                shown(input)
            ),
        })
    }

    /// Whether DataFusion's CSV reader reads `input` as this reader does: its dialect is this
    /// format's own.
    fn native(&self, input: Input<'_>) -> Result<bool> {
        if matches!(self.mode, Mode::Text | Mode::Xml) {
            return Ok(false);
        }
        let key = Version::of(input).map(|version| (version, self.format.as_str()));
        if let Some(known) = key.as_ref().and_then(|key| NATIVE.get(key)) {
            return Ok(known);
        }
        let native = self.plain(&self.head_dialect(input)?);
        if let Some(key) = key {
            NATIVE.put(key, native);
        }
        Ok(native)
    }

    /// `input`'s dialect, sniffed from its first bytes: of an object, a request for them alone,
    /// not a download of it that is dropped once they have arrived.
    fn head_dialect(&self, input: Input<'_>) -> Result<Dialect> {
        let Input::Object(object) = input else {
            return Ok(self.sniffed(input)?.0);
        };
        let end = object.size().min(dialect::SAMPLE as u64);
        let mut head = Vec::with_capacity(end as usize);
        // An empty object has no bytes to ask for, and a store refuses a range of none.
        if end > 0 {
            object.open(Some(0..end))?.read_to_end(&mut head)?;
        }
        let complete = object.size() <= dialect::SAMPLE as u64;
        dialect::sniff(&head, complete, self.mode, &shown(input))
    }

    /// The whole file's schema, when a read found it wider than its sample's.
    fn wider(&self, input: Input<'_>) -> Option<SchemaRef> {
        WIDER.get(&(Version::of(input)?, self.format.as_str()))
    }

    /// `input`'s schema inferred over every row, kept as its own when it is wider than `schema`
    /// (which a value past the sample did not fit): `None` when it is not, and the failure was
    /// the value's own.
    fn widen(&self, input: Input<'_>, schema: &SchemaRef) -> Result<Option<SchemaRef>> {
        let whole = self.infer(input, usize::MAX)?;
        if whole == *schema {
            return Ok(None);
        }
        if let Some(version) = Version::of(input) {
            WIDER.put((version, self.format.as_str()), whole.clone());
        }
        Ok(Some(whole))
    }

    /// The schema of the first `rows` rows of `input`.
    fn infer(&self, input: Input<'_>, rows: usize) -> Result<SchemaRef> {
        let (r, delimiter, _) = self.text(input)?;
        self.infer_from(r, rows, delimiter)
    }

    /// The schema of the first `rows` rows read from `r`, split on `delimiter`.
    pub(crate) fn infer_from(&self, r: impl Read, rows: usize, delimiter: u8) -> Result<SchemaRef> {
        let (schema, _) = Self::arrow_dialect(delimiter)
            .infer_schema(r, Some(rows))
            .map_err(EngineError::arrow)?;
        Ok(Arc::new(schema))
    }

    /// The rows read from `r`, decoded as `schema`, up to `row_limit` of them.
    fn decode(
        &self,
        ctx: &RequestContext,
        schema: &SchemaRef,
        r: impl Read,
        opts: &ReadOptions<'_>,
        row_limit: Option<usize>,
        delimiter: u8,
    ) -> Result<Vec<RecordBatch>> {
        let reader = self.reader(schema, r, batch_size_for(opts, row_limit), delimiter)?;
        collect(ctx, reader, row_limit)
    }

    /// The rows read from `r`, split on `delimiter` and decoded as `schema`, `batch_size` to a
    /// batch.
    fn reader<R: Read>(
        &self,
        schema: &SchemaRef,
        r: R,
        batch_size: usize,
        delimiter: u8,
    ) -> Result<arrow_csv::Reader<R>> {
        arrow_csv::reader::ReaderBuilder::new(schema.clone())
            .with_header(true)
            .with_delimiter(delimiter)
            .with_batch_size(batch_size)
            .build(r)
            .map_err(EngineError::arrow)
    }

    /// Every row of `input`, decoded as `schema` and handed to `each` until it returns `false`:
    /// SQL's [`PassFn`] for a file of this format DataFusion does not read itself. A value that
    /// does not fit `schema`, one past the rows it was inferred from, fails the pass, as it fails
    /// DataFusion's own scan. Read as [`Delimited::read`] reads, so arrow-csv is built for no
    /// reader type it was not built for already.
    fn pass(
        &self,
        input: Input<'_>,
        opts: &ReadOptions<'_>,
        schema: &SchemaRef,
        each: &mut dyn FnMut(RecordBatch) -> bool,
    ) -> Result<Pass> {
        match self.pass_as(input, opts, schema, each) {
            // A value the sampled schema does not fit: if the whole file infers wider, that is
            // its schema now, as a grid read's would be, and the query is planned again.
            Err(EngineError::Arrow(msg)) => match self.widen(input, schema)? {
                Some(_) if Version::of(input).is_some() => Ok(Pass::Widened(msg)),
                _ => Err(EngineError::Arrow(msg)),
            },
            done => done,
        }
    }

    /// [`Delimited::pass`], decoding as `schema` whatever the rows hold.
    fn pass_as(
        &self,
        input: Input<'_>,
        opts: &ReadOptions<'_>,
        schema: &SchemaRef,
        each: &mut dyn FnMut(RecordBatch) -> bool,
    ) -> Result<Pass> {
        let size = opts.batch_size;
        if self.mode == Mode::Xml {
            let (text, _, _) = self.text(input)?;
            return hand_over(self.reader(schema, text, size, b',')?, each);
        }
        let (found, stream) = self.sniffed(input)?;
        if !self.plain(&found) {
            let text = dialect::transcode(stream, &found, &shown(input));
            return hand_over(self.reader(schema, text, size, b',')?, each);
        }
        drop(stream);
        let delimiter = self.format.delimiter();
        match input {
            Input::File(path) => hand_over(
                self.reader(schema, File::open(path)?, size, delimiter)?,
                each,
            ),
            Input::Bytes(bytes) => hand_over(
                self.reader(schema, Cursor::new(bytes), size, delimiter)?,
                each,
            ),
            Input::Object(object) => hand_over(
                self.reader(schema, object.open(None)?, size, delimiter)?,
                each,
            ),
        }
    }
}

/// Every batch of `batches`, handed to `each` until it returns `false`.
fn hand_over(
    batches: impl Iterator<Item = std::result::Result<RecordBatch, ArrowError>>,
    each: &mut dyn FnMut(RecordBatch) -> bool,
) -> Result<Pass> {
    for batch in batches {
        if !each(batch.map_err(super::read_error)?) {
            break;
        }
    }
    Ok(Pass::Done)
}

impl FormatReader for Delimited {
    fn format(&self) -> Format {
        self.format
    }

    fn extensions(&self) -> &'static [&'static str] {
        self.extensions
    }

    fn built(&self) -> bool {
        self.mode != Mode::Xml || cfg!(feature = "xml")
    }

    /// DataFusion's own scan, which splits a file across every core — unless it is compressed:
    /// then a pass at a time through this reader, as DataFusion would decompress it with no limit
    /// (and on one core: a compressed file cannot be split). Text is always read in passes, as
    /// DataFusion knows none of its dialects; and a CSV or TSV whose dialect is not its format's
    /// own is too, which the SQL engine asks [`FormatReader::reads_natively`] before it registers one.
    fn sql(&self, codec: Option<Codec>) -> SqlSupport {
        match (codec, self.mode) {
            (_, Mode::Text | Mode::Xml) | (Some(_), _) => SqlSupport::Streamed(self.pass),
            (None, _) => SqlSupport::Native,
        }
    }

    fn passes(&self) -> Option<PassFn> {
        Some(self.pass)
    }

    fn reads_natively(&self, input: Input<'_>) -> Result<bool> {
        self.native(input)
    }

    /// An object is read as its bytes arrive, one request a read.
    fn streams_objects(&self) -> bool {
        true
    }

    fn compressible(&self) -> bool {
        true
    }

    fn whole_schema(
        &self,
        ctx: &RequestContext,
        input: Input<'_>,
        _opts: &ReadOptions<'_>,
    ) -> Result<SchemaRef> {
        let (text, delimiter, _) = self.text(input)?;
        self.infer_from(until_cancelled(ctx, text), usize::MAX, delimiter)
            .map_err(|e| ctx.check().err().unwrap_or(e))
    }

    fn schema(&self, input: Input<'_>, opts: &ReadOptions<'_>) -> Result<FileSchema> {
        let (text, delimiter, read_as) = self.text(input)?;
        let schema = match self.wider(input) {
            Some(schema) => schema,
            None => self.infer_from(text, opts.csv_infer_rows, delimiter)?,
        };
        Ok(FileSchema {
            schema,
            records_path: None,
            read_as,
        })
    }

    /// Up to `row_limit` rows of `input`, all of them for `None`, and the schema they are decoded
    /// as: inferred over the first `csv_infer_rows` rows, or over every row read when a limit asks
    /// for more.
    /// A value past the rows the schema was inferred from that it does not fit — `77.5` in a
    /// column of whole numbers — makes the whole file's schema its own, and the read is read again
    /// as that.
    fn read(
        &self,
        ctx: &RequestContext,
        input: Input<'_>,
        opts: &ReadOptions<'_>,
        row_limit: Option<usize>,
    ) -> Result<(SchemaRef, Vec<RecordBatch>)> {
        if let Some(schema) = self.wider(input) {
            return self.read_as(ctx, input, opts, row_limit, &schema);
        }
        match self.read_inferred(ctx, input, opts, row_limit) {
            Err(EngineError::Arrow(msg)) => {
                let infer_rows =
                    row_limit.map_or(opts.csv_infer_rows, |n| n.max(opts.csv_infer_rows));
                let sampled = self.infer(input, infer_rows)?;
                match self.widen(input, &sampled)? {
                    Some(schema) => self.read_as(ctx, input, opts, row_limit, &schema),
                    None => Err(EngineError::Arrow(msg)),
                }
            }
            done => done,
        }
    }
}

impl Delimited {
    /// Up to `row_limit` rows of `input`, decoded as `schema`.
    fn read_as(
        &self,
        ctx: &RequestContext,
        input: Input<'_>,
        opts: &ReadOptions<'_>,
        row_limit: Option<usize>,
        schema: &SchemaRef,
    ) -> Result<(SchemaRef, Vec<RecordBatch>)> {
        let (text, delimiter, _) = self.text(input)?;
        let batches = self.decode(ctx, schema, text, opts, row_limit, delimiter)?;
        Ok((schema.clone(), batches))
    }

    /// Up to `row_limit` rows of `input`, and the schema inferred from its first rows that they
    /// are decoded as — see [`FormatReader::read`].
    fn read_inferred(
        &self,
        ctx: &RequestContext,
        input: Input<'_>,
        opts: &ReadOptions<'_>,
        row_limit: Option<usize>,
    ) -> Result<(SchemaRef, Vec<RecordBatch>)> {
        // Infer over at least the rows read: a column that only widens after `csv_infer_rows`
        // rows would otherwise make the fixed-schema reader error.
        let infer_rows = row_limit.map_or(opts.csv_infer_rows, |n| n.max(opts.csv_infer_rows));
        let (text, delimiter, read_as) = self.text(input)?;
        // Not by its delimiter: text rewritten as plain CSV is split on commas too, and the file
        // under it is not that text (a header-less file's first row would be read as its header).
        let plain = read_as.is_none();
        match input {
            // A file in this format's own dialect is read as it always was: twice, the second
            // time by the reader type DataFusion's scan also builds.
            Input::File(path) if plain => {
                drop(text);
                let schema = self.infer(input, infer_rows)?;
                let batches =
                    self.decode(ctx, &schema, File::open(path)?, opts, row_limit, delimiter)?;
                Ok((schema, batches))
            }
            Input::Bytes(bytes) if plain => {
                drop(text);
                let schema = self.infer(input, infer_rows)?;
                let batches =
                    self.decode(ctx, &schema, Cursor::new(bytes), opts, row_limit, delimiter)?;
                Ok((schema, batches))
            }
            // The rows inference reads are the first the read decodes, so the bytes it takes are
            // kept as they go by and decoded from memory, ahead of the rest of the same stream. A
            // second request would download them again: for a window deep in an object, most of
            // it. Both sides are the boxed reader an object's bytes always come as, so arrow-csv
            // is built for no reader type it was not built for already: new ones slowed
            // DataFusion's own CSV scan in the release build (docs/FORMATS-PLAN.md, item 8).
            _ => {
                let mut response = text;
                let mut taken = Vec::new();
                let sampled: Box<dyn BufRead + Send + '_> = Box::new(BufReader::new(Tee {
                    inner: &mut response,
                    taken: &mut taken,
                }));
                let schema = self.infer_from(sampled, infer_rows, delimiter)?;
                let rows: Box<dyn BufRead + Send + '_> =
                    Box::new(Cursor::new(taken).chain(response));
                let batches = self.decode(ctx, &schema, rows, opts, row_limit, delimiter)?;
                Ok((schema, batches))
            }
        }
    }
}

/// A reader that keeps a copy of every byte read through it.
struct Tee<'a, R> {
    inner: R,
    taken: &'a mut Vec<u8>,
}

impl<R: Read> Read for Tee<'_, R> {
    /// Read into `buf` from the inner reader, keeping a copy of what it read.
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let n = self.inner.read(buf)?;
        self.taken.extend_from_slice(&buf[..n]);
        Ok(n)
    }
}

/// Whether a value in quotes has a line break in it, by the rules arrow-csv reads by: a quote opens a value
/// only as its first character, and two in a row inside it are one.
#[cfg_attr(not(feature = "sql"), allow(dead_code))]
pub(crate) fn breaks_in_quotes(mut text: impl BufRead, delimiter: u8) -> std::io::Result<bool> {
    #[derive(Clone, Copy, PartialEq)]
    enum At {
        /// Where a value begins.
        Start,
        /// In one with no quotes, or after its quotes.
        Plain,
        Quoted,
        /// After a quote inside quotes: the last one, or the first of two.
        Quote,
    }
    // The file's first value can have a byte-order mark before it, and no other one can.
    let mut head = Vec::new();
    text.by_ref().take(3).read_to_end(&mut head)?;
    if head == *b"\xef\xbb\xbf" {
        head.clear();
    }
    let mut text = Cursor::new(head).chain(text);
    let ends = |byte: u8| byte == delimiter || byte == b'\n' || byte == b'\r';
    let mut at = At::Start;
    loop {
        let part = text.fill_buf()?;
        let Some(last) = part.last() else {
            return Ok(false);
        };
        if at != At::Quoted && !part.contains(&b'"') {
            // As a rule: a large file is gone through at the speed of a search.
            at = if ends(*last) { At::Start } else { At::Plain };
        } else {
            for &byte in part {
                at = match (at, byte) {
                    (At::Quoted, b'\n') => return Ok(true),
                    (At::Quoted, b'"') => At::Quote,
                    (At::Quoted, _) | (At::Quote | At::Start, b'"') => At::Quoted,
                    _ if ends(byte) => At::Start,
                    _ => At::Plain,
                };
            }
        }
        let read = part.len();
        text.consume(read);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::format::testing::MemObject;
    use crate::format::RemoteObject;

    /// Also where the text comes in parts, of which one ends anywhere.
    #[test]
    fn a_line_break_inside_quotes_is_found() {
        let found = |text: &str| {
            let each = [1, 2, 3, 5, 64].map(|size| {
                breaks_in_quotes(BufReader::with_capacity(size, text.as_bytes()), b',').unwrap()
            });
            assert!(each.iter().all(|one| *one == each[0]), "{text:?} {each:?}");
            each[0]
        };
        for with in [
            "a,b\n1,\"x\ny\"\n",
            "\"a\nb\"\n1\n",
            "\u{feff}\"a\nb\"\n1\n",
            "a\r\n\"x\r\ny\"\r\n",
            // One that a quote written twice does not end.
            "a\n\"x \"\"y\"\" \nz\"\n",
            "a\n\"\"\"\n\"\n",
            // Beside quotes that open nothing.
            "a,b,c\n5\" pipe,\"x\ny\",6\" pipe\n",
            // One that nothing ends.
            "a\n\"x\n",
            // Beside a mark that is not at the beginning, and so is a value's.
            "a,b\n\u{feff}\"5 ft,\"x\ny\"\n",
        ] {
            assert!(found(with), "{with:?}");
        }
        for without in [
            "",
            "a,b\n1,2\n",
            "a,b\n\"1\",\"2\"\n\"3\",\"\"\n",
            "a,b\n5\" pipe,6\"\n7,8\n",
            "a\n\"x \"\"y\"\"\"\nz\n",
            "a\n\"x\"y\nz\n",
            "a,b\n\"x, y\",\"\"\"\"\n",
            "a\r\n\"x\"\r\ny\r\n",
        ] {
            assert!(!found(without), "{without:?}");
        }
        let tabs = "a\tb\n1,\"x\ty\n2\tz\n".as_bytes();
        assert!(!breaks_in_quotes(tabs, b'\t').unwrap() && breaks_in_quotes(tabs, b',').unwrap());
    }

    /// A file, the same bytes fetched from a store, and the object read as it arrives all read
    /// identically — the first two used to be two copies of this code, one in each of the local
    /// engine's local and remote paths.
    #[test]
    fn a_file_and_its_bytes_read_alike() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("t.tsv");
        let body = b"a\tb\n1\tx\n2\ty\n3\tz\n";
        std::fs::write(&path, body).unwrap();
        let opts = ReadOptions {
            batch_size: 2,
            csv_infer_rows: 10,
            json_path: None,
        };
        let ctx = RequestContext::detached();
        let (file_schema, from_file) = TSV.read(&ctx, Input::File(&path), &opts, None).unwrap();
        let (byte_schema, from_bytes) = TSV.read(&ctx, Input::Bytes(body), &opts, None).unwrap();
        assert_eq!(file_schema, byte_schema);
        assert_eq!(file_schema.fields().len(), 2, "split on tabs");
        assert_eq!(from_file, from_bytes);
        assert_eq!(from_file.len(), 2, "batches of two");
        let object = MemObject::new("s3://bucket/t.tsv", "v1", body.to_vec());
        let (object_schema, from_object) =
            TSV.read(&ctx, Input::Object(&object), &opts, None).unwrap();
        assert_eq!(object_schema, file_schema);
        assert_eq!(from_object, from_file);
        let (_, limited) = TSV.read(&ctx, Input::Bytes(body), &opts, Some(1)).unwrap();
        assert_eq!(limited.iter().map(|b| b.num_rows()).sum::<usize>(), 1);
        // Read as CSV, the same bytes are split on their tabs: commas do not split them, and tabs
        // do. Said so, as CSV's own dialect is not what was read.
        let as_csv = CSV.schema(Input::Bytes(body), &opts).unwrap();
        assert_eq!(as_csv.schema.fields().len(), 2);
        assert_eq!(
            as_csv.read_as.as_deref(),
            Some("tab-separated, with a header")
        );
        assert_eq!(TSV.schema(Input::Bytes(body), &opts).unwrap().read_as, None);
    }

    /// Compressed, a CSV or TSV file is read by SQL a pass at a time through this reader: every
    /// row, a batch at a time, from a file, its bytes or an object alike, and no further than the
    /// query takes.
    #[test]
    fn a_pass_hands_over_every_row_until_told_to_stop() {
        let dir = tempfile::tempdir().unwrap();
        let opts = ReadOptions {
            batch_size: 2,
            csv_infer_rows: 10,
            json_path: None,
        };
        for (reader, body) in [
            (&CSV, "a,b\n1,x\n2,y\n3,z\n"),
            (&TSV, "a\tb\n1\tx\n2\ty\n3\tz\n"),
        ] {
            let SqlSupport::Streamed(pass) = reader.sql(Some(Codec::Gzip)) else {
                panic!("{} is read natively, compressed", reader.format());
            };
            let schema = reader
                .schema(Input::Bytes(body.as_bytes()), &opts)
                .unwrap()
                .schema;
            assert_eq!(schema.fields().len(), 2, "{}", reader.format());
            let path = dir.path().join(reader.extensions()[0]);
            std::fs::write(&path, body).unwrap();
            let object = MemObject::new("s3://bucket/t", "v1", body);
            for input in [
                Input::File(&path),
                Input::Bytes(body.as_bytes()),
                Input::Object(&object),
            ] {
                let mut rows = Vec::new();
                let mut every = |batch: RecordBatch| {
                    rows.push(batch.num_rows());
                    true
                };
                let done = pass(input, &opts, &schema, &mut every).unwrap();
                assert!(matches!(done, Pass::Done));
                assert_eq!(rows, [2, 1], "{} {input:?}", reader.format());
                let mut batches = 0;
                let mut first = |_: RecordBatch| {
                    batches += 1;
                    false
                };
                pass(input, &opts, &schema, &mut first).unwrap();
                assert_eq!(batches, 1, "{} {input:?}: stops when told", reader.format());
            }
        }
    }

    /// A value past the sample that its schema does not fit — `1.5` after 1,500 whole numbers —
    /// makes the whole file's schema its own: a full read reads every row as that, and SQL's pass
    /// says the file widened, so the query is planned again over the schema the reader now gives.
    #[test]
    fn a_value_past_the_sample_widens_the_file() {
        let dir = tempfile::tempdir().unwrap();
        for (reader, name, sep) in [(&CSV, "late.csv", ";"), (&TEXT, "late.data", ",")] {
            let path = dir.path().join(name);
            let mut body = format!("id{sep}qty\n");
            for i in 0..1500 {
                body.push_str(&format!("{i}{sep}{i}\n"));
            }
            body.push_str(&format!("1500{sep}1.5\n"));
            std::fs::write(&path, &body).unwrap();
            let opts = ReadOptions {
                batch_size: 512,
                csv_infer_rows: 1000,
                json_path: None,
            };
            let input = Input::File(&path);
            let sampled = reader.schema(input, &opts).unwrap().schema;
            assert_eq!(
                sampled.field(1).data_type(),
                &arrow_schema::DataType::Int64,
                "{name}"
            );
            let mut rows = 0;
            let mut count = |b: RecordBatch| {
                rows += b.num_rows();
                true
            };
            let ended = reader.passes().unwrap()(input, &opts, &sampled, &mut count).unwrap();
            assert!(matches!(ended, Pass::Widened(_)), "{name}: {ended:?}");
            let wider = reader.schema(input, &opts).unwrap().schema;
            assert_eq!(
                wider.field(1).data_type(),
                &arrow_schema::DataType::Float64,
                "{name}"
            );
            let (schema, batches) = reader
                .read(&RequestContext::detached(), input, &opts, None)
                .unwrap();
            assert_eq!(schema, wider);
            assert_eq!(
                batches.iter().map(|b| b.num_rows()).sum::<usize>(),
                1501,
                "{name}"
            );
        }
    }

    /// Whether DataFusion reads a CSV object as Lakeleto does is learned from its first 64 KiB
    /// alone, once a version: never a request for the whole object, and none for an empty one.
    #[test]
    fn an_objects_dialect_is_sniffed_from_its_head_once_a_version() {
        let mut body = String::from("acid;sugar\n");
        while body.len() < 200 * 1024 {
            body.push_str("7.4;1.9\n");
        }
        let object = MemObject::new("s3://bucket/head.csv", "v1", body.into_bytes());
        assert!(!CSV.reads_natively(Input::Object(&object)).unwrap());
        assert!(!CSV.reads_natively(Input::Object(&object)).unwrap());
        assert_eq!(object.requests(), [Some(0..dialect::SAMPLE as u64)]);

        let empty = MemObject::new("s3://bucket/empty.csv", "v1", Vec::new());
        assert!(CSV.reads_natively(Input::Object(&empty)).unwrap());
        assert_eq!(empty.requests(), []);
    }

    /// A file in a dialect other than its format's own is read as the text it is rewritten to,
    /// though that text is split on commas too: a header-less file keeps its first row, and a
    /// `;`-separated CSV reads its columns, from a path and from bytes alike.
    #[test]
    fn a_rewritten_file_is_read_as_its_rewritten_text() {
        let dir = tempfile::tempdir().unwrap();
        for (reader, name, body, columns) in [
            (
                &TEXT,
                "iris.data",
                "5.1,3.5,Iris-setosa\n4.9,3.0,Iris-setosa\n",
                3,
            ),
            (&CSV, "wine.csv", "acid;sugar\n7.4;1.9\n7.8;2.6\n", 2),
        ] {
            let path = dir.path().join(name);
            std::fs::write(&path, body).unwrap();
            let opts = ReadOptions {
                batch_size: 512,
                csv_infer_rows: 1000,
                json_path: None,
            };
            for input in [Input::File(&path), Input::Bytes(body.as_bytes())] {
                let (schema, batches) = reader
                    .read(&RequestContext::detached(), input, &opts, None)
                    .unwrap();
                assert_eq!(schema.fields().len(), columns, "{name} {input:?}");
                assert_eq!(
                    batches.iter().map(|b| b.num_rows()).sum::<usize>(),
                    2,
                    "{name} {input:?}"
                );
            }
        }
    }

    /// `rows` CSV records under a header, every seventh with a quoted line break and padded so a
    /// few hundred fill a response's chunk.
    fn records(rows: usize) -> String {
        let pad = "x".repeat(40);
        let mut body = String::from("id,note,pad\n");
        for i in 0..rows {
            let note = if i % 7 == 0 { "\"two\nlines\"" } else { "one" };
            body.push_str(&format!("{i},{note},{pad}\n"));
        }
        body
    }

    /// Each read of a CSV object — its schema, a window inside the inference sample, one past it,
    /// every row — gives what a read of the same file does, in one request that stops with it.
    #[test]
    fn a_read_of_an_object_is_one_request_that_stops_with_it() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("big.csv");
        let body = records(50_000);
        std::fs::write(&path, &body).unwrap();
        let object = MemObject::new("s3://bucket/big.csv", "v1", body.clone());
        let opts = ReadOptions {
            batch_size: 1024,
            csv_infer_rows: 1000,
            json_path: None,
        };
        let ctx = RequestContext::detached();
        let tenth = body.len() as u64 / 10;

        // A schema, and a window inside the sample and past it: each read one request, stopped
        // where it stops, and the rows a file read gives.
        let schema = CSV.schema(Input::Object(&object), &opts).unwrap().schema;
        assert_eq!(
            schema,
            CSV.schema(Input::File(&path), &opts).unwrap().schema
        );
        assert_eq!(object.requests(), [None]);
        assert!(object.taken() < tenth, "took {} bytes", object.taken());
        for row_limit in [10, 3000] {
            object.reset();
            let read = CSV.read(&ctx, Input::Object(&object), &opts, Some(row_limit));
            let file = CSV.read(&ctx, Input::File(&path), &opts, Some(row_limit));
            assert_eq!(read.unwrap(), file.unwrap(), "{row_limit} rows");
            assert_eq!(object.requests(), [None], "{row_limit} rows");
            assert!(object.taken() < tenth, "took {} bytes", object.taken());
        }

        // Every row, past the bytes inference kept, in the same one request.
        object.reset();
        let (_, every) = CSV.read(&ctx, Input::Object(&object), &opts, None).unwrap();
        assert_eq!(every.iter().map(|b| b.num_rows()).sum::<usize>(), 50_000);
        assert_eq!(object.requests(), [None]);
        assert_eq!(object.taken(), object.size());
    }
}
