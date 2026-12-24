//! Formats read as the JSON they hold: MessagePack, CBOR and YAML.
//!
//! Each is turned into JSON text as it is read, one JSON value per top-level item, and the text is
//! read by the JSON reader ([`super::json`]). So every layout JSON has, the records path, inference,
//! widening and SQL's passes apply to these formats too, and a file reads the same rows the same
//! data written as JSON would, but for a map with two keys of one column name: JSON's reader keeps
//! one, and these refuse it.
//!
//! The text is never written down. A file or an object is wrapped as an object whose bytes are the
//! text ([`Transcoded`]), which the JSON reader reads as it reads any object:
//!
//! - each pass transcodes afresh from the start;
//! - a records member is found once per version and reached by skipping to it;
//! - what the JSON reader learns is kept under a version of the wrapper's own, so a file read as
//!   MessagePack and the same file read as JSON never share an answer.
//!
//! Bytes an engine already holds are transcoded whole, and keep nothing.
//!
//! When a transcoder finds something wrong with its input, it is kept on the wrapper (a
//! [`Verdict`]), and that is the error the read ends with, whatever the JSON reader made of the
//! stream stopping. The cases are:
//!
//! - bytes that are not the format;
//! - a value it has no JSON for;
//! - two keys of one map that are the same column name, such as `1` and `"1"`, which a JSON
//!   reader would read as one;
//! - nesting deeper than [`MAX_DEPTH`];
//! - more than [`MAX_KEYS`] keys in the maps open at once;
//! - text past `--max-decompressed`.
//!
//! An error reading the bytes underneath (a dropped connection, a decompression limit) is not the
//! transcoder's verdict, and passes through as it was.

use std::collections::hash_map::{DefaultHasher, RandomState};
use std::collections::HashSet;
use std::fs::File;
use std::hash::{BuildHasher, BuildHasherDefault, Hasher};
use std::io::{BufRead, BufReader, Read};
use std::ops::Range;
use std::sync::Mutex;

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;

use super::{FileSchema, FormatReader, Input, Pass, ReadOptions, RemoteObject, SqlSupport};
use crate::context::RequestContext;
use crate::error::{EngineError, Result};
use crate::source::{Codec, Format};

/// The deepest a value nests: an array or map inside this many others is refused. The JSON reader
/// refuses past 128 levels, in words about JSON; this says the same in the file's own terms, with
/// room for the levels a records path adds.
pub(crate) const MAX_DEPTH: usize = 120;

/// The most keys the maps open at once may hold between them. The writer keeps a fingerprint of
/// each, to find two that are the same column name, and so does the YAML parser, to find a key
/// written twice: this bounds both, whatever a header claims or a file holds.
pub(crate) const MAX_KEYS: usize = 100_000;

/// How much of a key a refusal names it by: its first bytes, as JSON text.
const NAMED: usize = 100;

/// A format read as JSON text.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Kind {
    MsgPack,
    Cbor,
    Yaml,
}

impl Kind {
    /// The format's name, as messages give it.
    pub(crate) fn name(self) -> &'static str {
        match self {
            Kind::MsgPack => "MessagePack",
            Kind::Cbor => "CBOR",
            Kind::Yaml => "YAML",
        }
    }

    /// The feature that reads it, which also names it in the version a wrapper reports.
    fn feature(self) -> &'static str {
        match self {
            Kind::MsgPack => "msgpack",
            Kind::Cbor => "cbor",
            Kind::Yaml => "yaml",
        }
    }

    /// Whether this build reads it.
    fn built(self) -> bool {
        match self {
            Kind::MsgPack => cfg!(feature = "msgpack"),
            Kind::Cbor => cfg!(feature = "cbor"),
            Kind::Yaml => cfg!(feature = "yaml"),
        }
    }

    /// `raw` as JSON text.
    fn text<'a>(
        self,
        raw: Box<dyn BufRead + Send + 'a>,
        verdict: &'a Verdict,
    ) -> Box<dyn BufRead + Send + 'a> {
        match self {
            #[cfg(feature = "msgpack")]
            Kind::MsgPack => super::msgpack::text(raw, verdict),
            #[cfg(feature = "cbor")]
            Kind::Cbor => super::cbor::text(raw, verdict),
            #[cfg(feature = "yaml")]
            Kind::Yaml => super::yaml::text(raw, verdict),
            // `with` refuses a format this build does not read before anything is opened.
            #[cfg(not(all(feature = "msgpack", feature = "cbor", feature = "yaml")))]
            _ => {
                drop(raw);
                Box::new(Unbuilt(self, verdict))
            }
        }
    }
}

/// A format this build does not read, should one get this far: its first read fails, and says so.
#[cfg(not(all(feature = "msgpack", feature = "cbor", feature = "yaml")))]
struct Unbuilt<'a>(Kind, &'a Verdict);

#[cfg(not(all(feature = "msgpack", feature = "cbor", feature = "yaml")))]
impl Read for Unbuilt<'_> {
    fn read(&mut self, _: &mut [u8]) -> std::io::Result<usize> {
        self.fill_buf().map(|_| 0)
    }
}

#[cfg(not(all(feature = "msgpack", feature = "cbor", feature = "yaml")))]
impl BufRead for Unbuilt<'_> {
    fn fill_buf(&mut self) -> std::io::Result<&[u8]> {
        Err(self.1.fail(Fault::Invalid(format!(
            "this build does not read {}",
            self.0.name()
        ))))
    }

    fn consume(&mut self, _: usize) {}
}

/// A format read through the JSON reader — see the module docs.
pub(crate) struct Transcoder {
    kind: Kind,
}

pub(crate) static MSGPACK: Transcoder = Transcoder {
    kind: Kind::MsgPack,
};
pub(crate) static CBOR: Transcoder = Transcoder { kind: Kind::Cbor };
pub(crate) static YAML: Transcoder = Transcoder { kind: Kind::Yaml };

impl Transcoder {
    /// `f` over `input` as JSON text, its error the transcoder's verdict when it has one.
    fn with<T>(&self, input: Input<'_>, f: impl FnOnce(Input<'_>) -> Result<T>) -> Result<T> {
        let kind = self.kind;
        if !kind.built() {
            return Err(refused(kind, input));
        }
        match input {
            Input::Bytes(bytes) => {
                let verdict = Verdict::default();
                let mut text = Vec::new();
                kind.text(Box::new(bytes), &verdict)
                    .read_to_end(&mut text)
                    .map_err(|e| verdict.or(e.into()))?;
                f(Input::Bytes(&text)).map_err(|e| verdict.or(e))
            }
            Input::File(_) | Input::Object(_) => {
                let wrapped = Transcoded::new(kind, input)?;
                f(Input::Object(&wrapped)).map_err(|e| wrapped.verdict.or(e))
            }
        }
    }
}

/// A build without the format's feature reads none of it: it says how to.
fn refused(kind: Kind, input: Input<'_>) -> EngineError {
    let what = match input {
        Input::File(path) => path.display().to_string(),
        Input::Bytes(_) => "this file".to_string(),
        Input::Object(object) => object.uri().to_string(),
    };
    let noun = match kind {
        Kind::MsgPack => "a MessagePack file",
        Kind::Cbor => "a CBOR file",
        Kind::Yaml => "a YAML document",
    };
    let feature = kind.feature();
    EngineError::UnsupportedFormat {
        detail: format!(
            "{what} is {noun}: reading one needs the `{feature}` feature (`cargo install \
             lakeleto --features {feature}`)"
        ),
    }
}

impl FormatReader for Transcoder {
    fn format(&self) -> Format {
        match self.kind {
            Kind::MsgPack => Format::MsgPack,
            Kind::Cbor => Format::Cbor,
            Kind::Yaml => Format::Yaml,
        }
    }

    fn extensions(&self) -> &'static [&'static str] {
        match self.kind {
            Kind::MsgPack => &["msgpack", "mpk"],
            Kind::Cbor => &["cbor"],
            // A folder lists every file its name gives a format for, and `.yml` is mostly
            // configuration: a build that cannot read YAML does not offer every one as a table.
            // `--format yaml` still says what the build lacks.
            Kind::Yaml if cfg!(feature = "yaml") => &["yaml", "yml"],
            Kind::Yaml => &[],
        }
    }

    fn built(&self) -> bool {
        self.kind.built()
    }

    fn sql(&self, _codec: Option<Codec>) -> SqlSupport {
        SqlSupport::Streamed(match self.kind {
            Kind::MsgPack => pass_msgpack,
            Kind::Cbor => pass_cbor,
            Kind::Yaml => pass_yaml,
        })
    }

    fn streams_objects(&self) -> bool {
        true
    }

    fn compressible(&self) -> bool {
        true
    }

    fn schema(&self, input: Input<'_>, opts: &ReadOptions<'_>) -> Result<FileSchema> {
        self.with(input, |input| super::json::JSON.schema(input, opts))
    }

    fn whole_schema(
        &self,
        ctx: &RequestContext,
        input: Input<'_>,
        opts: &ReadOptions<'_>,
    ) -> Result<SchemaRef> {
        self.with(input, |input| {
            super::json::JSON.whole_schema(ctx, input, opts)
        })
    }

    fn read(
        &self,
        ctx: &RequestContext,
        input: Input<'_>,
        opts: &ReadOptions<'_>,
        row_limit: Option<usize>,
    ) -> Result<(SchemaRef, Vec<RecordBatch>)> {
        self.with(input, |input| {
            super::json::JSON.read(ctx, input, opts, row_limit)
        })
    }
}

/// SQL's pass over a MessagePack file: JSON's, over its text.
fn pass_msgpack(
    input: Input<'_>,
    opts: &ReadOptions<'_>,
    schema: &SchemaRef,
    each: &mut dyn FnMut(RecordBatch) -> bool,
) -> Result<Pass> {
    MSGPACK.with(input, |input| super::json::pass(input, opts, schema, each))
}

/// SQL's pass over a CBOR file: JSON's, over its text.
fn pass_cbor(
    input: Input<'_>,
    opts: &ReadOptions<'_>,
    schema: &SchemaRef,
    each: &mut dyn FnMut(RecordBatch) -> bool,
) -> Result<Pass> {
    CBOR.with(input, |input| super::json::pass(input, opts, schema, each))
}

/// SQL's pass over a YAML file: JSON's, over its text.
fn pass_yaml(
    input: Input<'_>,
    opts: &ReadOptions<'_>,
    schema: &SchemaRef,
    each: &mut dyn FnMut(RecordBatch) -> bool,
) -> Result<Pass> {
    YAML.with(input, |input| super::json::pass(input, opts, schema, each))
}

// ---------------------------------------------------------------------------------------------
// The wrapper
// ---------------------------------------------------------------------------------------------

/// A file or an object, as the JSON text it holds — see the module docs.
///
/// Its size is the size of the bytes underneath, not of the text, which is not known until it
/// has been read through; the JSON reader counts what it holds as it reads it.
#[derive(Debug)]
struct Transcoded<'a> {
    kind: Kind,
    input: Input<'a>,
    uri: String,
    identity: String,
    version: String,
    size: u64,
    verdict: Verdict,
}

impl<'a> Transcoded<'a> {
    fn new(kind: Kind, input: Input<'a>) -> Result<Self> {
        let (uri, identity, version, size) = match input {
            Input::File(path) => {
                let meta = std::fs::metadata(path)?;
                let modified = meta
                    .modified()
                    .ok()
                    .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
                    .map_or(0, |d| d.as_nanos());
                (
                    path.display().to_string(),
                    String::new(),
                    format!("{}@{modified}", meta.len()),
                    meta.len(),
                )
            }
            Input::Object(object) => (
                object.uri().to_string(),
                object.identity().to_string(),
                object.version().to_string(),
                object.size(),
            ),
            Input::Bytes(bytes) => (
                String::new(),
                String::new(),
                String::new(),
                bytes.len() as u64,
            ),
        };
        Ok(Transcoded {
            kind,
            input,
            uri,
            identity,
            version: format!("{}:{version}", kind.feature()),
            size,
            verdict: Verdict::default(),
        })
    }
}

impl RemoteObject for Transcoded<'_> {
    fn uri(&self) -> &str {
        &self.uri
    }

    fn identity(&self) -> &str {
        &self.identity
    }

    fn size(&self) -> u64 {
        self.size
    }

    fn version(&self) -> &str {
        &self.version
    }

    /// The text, or the part of it in `range`: transcoded from the start either way, as a
    /// position in the text is not one in the bytes.
    fn open(&self, range: Option<Range<u64>>) -> Result<Box<dyn BufRead + Send + '_>> {
        let raw: Box<dyn BufRead + Send + '_> = match self.input {
            Input::File(path) => Box::new(BufReader::with_capacity(64 * 1024, File::open(path)?)),
            Input::Object(object) => object.open(None)?,
            Input::Bytes(bytes) => Box::new(bytes),
        };
        let mut text = self.kind.text(raw, &self.verdict);
        let Some(range) = range else {
            return Ok(text);
        };
        std::io::copy(&mut (&mut text).take(range.start), &mut std::io::sink())?;
        Ok(Box::new(BufReader::new(
            text.take(range.end.saturating_sub(range.start)),
        )))
    }
}

// ---------------------------------------------------------------------------------------------
// What the transcoder found
// ---------------------------------------------------------------------------------------------

/// What a transcoder found wrong with its input, kept for the read to end with. The first fault
/// is kept: a later one is what the first left behind.
#[derive(Debug, Default)]
pub(crate) struct Verdict(Mutex<Option<Fault>>);

/// A transcoder's fault, as the error it is.
#[derive(Debug, Clone)]
pub(crate) enum Fault {
    /// The bytes are not the format, or hold a value with no JSON: `EngineError::Query`, as
    /// invalid JSON is.
    Invalid(String),
    /// The text outgrew a limit, or a map is wider than [`MAX_KEYS`]: `EngineError::TooLarge`.
    TooLarge(String),
}

impl Verdict {
    /// Record `fault`, and the error the stream stops with.
    pub(crate) fn fail(&self, fault: Fault) -> std::io::Error {
        let message = match &fault {
            Fault::Invalid(m) | Fault::TooLarge(m) => m.clone(),
        };
        let mut held = super::lock(&self.0);
        if held.is_none() {
            *held = Some(fault);
        }
        std::io::Error::new(std::io::ErrorKind::InvalidData, message)
    }

    /// `e`, or the fault that is why the read failed.
    pub(crate) fn or(&self, e: EngineError) -> EngineError {
        match super::lock(&self.0).clone() {
            Some(Fault::Invalid(m)) => EngineError::Query(m),
            Some(Fault::TooLarge(m)) => EngineError::TooLarge(m),
            None => e,
        }
    }
}

// ---------------------------------------------------------------------------------------------
// Writing JSON text
// ---------------------------------------------------------------------------------------------

/// The bytes a transcoder reads, counted, with its verdict to record what is wrong with them.
#[cfg_attr(not(any(feature = "msgpack", feature = "cbor")), allow(dead_code))]
pub(crate) struct Source<'a> {
    raw: Box<dyn BufRead + Send + 'a>,
    /// Bytes read so far: where in the input a fault is.
    pub(crate) pos: u64,
    verdict: &'a Verdict,
    kind: Kind,
}

#[cfg_attr(not(any(feature = "msgpack", feature = "cbor")), allow(dead_code))]
impl<'a> Source<'a> {
    pub(crate) fn new(raw: Box<dyn BufRead + Send + 'a>, verdict: &'a Verdict, kind: Kind) -> Self {
        Source {
            raw,
            pos: 0,
            verdict,
            kind,
        }
    }

    /// The input is not the format: `what` is wrong at byte `at`.
    pub(crate) fn invalid_at(&self, at: u64, what: &str) -> std::io::Error {
        self.verdict.fail(Fault::Invalid(format!(
            "invalid {}: {what} (at byte {at})",
            self.kind.name()
        )))
    }

    /// The input holds something with no JSON, at byte `at`.
    pub(crate) fn unreadable_at(&self, at: u64, what: &str) -> std::io::Error {
        self.verdict.fail(Fault::Invalid(format!(
            "cannot read this {} as rows: {what} (at byte {at})",
            self.kind.name()
        )))
    }

    /// What the writer refused, at byte `at`, as the error it is.
    pub(crate) fn refused(&self, at: u64, refusal: Refusal) -> std::io::Error {
        match refusal {
            Refusal::Key { map } => self.unreadable_at(
                at,
                &format!(
                    "a map key is {}, which a column name cannot be",
                    if map { "a map" } else { "an array" }
                ),
            ),
            Refusal::Deep => {
                self.unreadable_at(at, &format!("values nest more than {MAX_DEPTH} deep"))
            }
            Refusal::Utf8(offset) => self.invalid_at(at + offset, "a string is not valid UTF-8"),
            Refusal::CutCharacter => {
                self.invalid_at(at, "a string ends partway through a UTF-8 character")
            }
            Refusal::Break => {
                self.invalid_at(at, "a break outside a container of indefinite length")
            }
            Refusal::HalfEntry => self.invalid_at(at, "a map ends between a key and its value"),
            Refusal::Repeated(name) => self.unreadable_at(at, &repeated(&name)),
            Refusal::Wide => self.verdict.fail(Fault::TooLarge(format!(
                "{} (at byte {at})",
                wide(self.kind.name())
            ))),
        }
    }

    /// The bytes buffered next, a read the system interrupted tried again, as `Read` asks: an
    /// error kept by the transcoder is the stream's last word, and an interruption is not one.
    /// Any other error is returned as it is, never taken for the end of the input.
    fn fill(&mut self) -> std::io::Result<&[u8]> {
        loop {
            match self.raw.fill_buf() {
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(e) => return Err(e),
                Ok([]) => return Ok(&[]),
                // Buffered: asked again (the borrow cannot leave the loop), it is handed back
                // without another read.
                Ok(_) => break,
            }
        }
        self.raw.fill_buf()
    }

    /// The next byte, or `None` at the end of the input.
    pub(crate) fn byte(&mut self) -> std::io::Result<Option<u8>> {
        let buf = self.fill()?;
        let Some(&b) = buf.first() else {
            return Ok(None);
        };
        self.raw.consume(1);
        self.pos += 1;
        Ok(Some(b))
    }

    /// The next `N` bytes, the input ending before them a truncated `what`.
    pub(crate) fn exact<const N: usize>(&mut self, what: &str) -> std::io::Result<[u8; N]> {
        let mut out = [0u8; N];
        let mut have = 0;
        while have < N {
            let buf = self.fill()?;
            if buf.is_empty() {
                return Err(self.invalid_at(self.pos, &format!("the input ends inside {what}")));
            }
            let n = buf.len().min(N - have);
            out[have..have + n].copy_from_slice(&buf[..n]);
            self.raw.consume(n);
            self.pos += n as u64;
            have += n;
        }
        Ok(out)
    }

    /// Up to `max` of the next bytes, not yet consumed ([`Source::advance`] does): empty at the
    /// end of the input.
    pub(crate) fn peek(&mut self, max: u64) -> std::io::Result<&[u8]> {
        let buf = self.fill()?;
        let n = buf.len().min(usize::try_from(max).unwrap_or(usize::MAX));
        Ok(&buf[..n])
    }

    /// Consume `n` bytes [`Source::peek`] returned.
    pub(crate) fn advance(&mut self, n: usize) {
        self.raw.consume(n);
        self.pos += n as u64;
    }
}

/// Two keys of one map that are the same column name, `name`, in words.
pub(crate) fn repeated(name: &str) -> String {
    format!("a map has two keys that are the same column name, `{name}`")
}

/// The maps open holding more than [`MAX_KEYS`] keys, in words: `kind` is the format's name.
pub(crate) fn wide(kind: &str) -> String {
    format!(
        "this {kind} has more than {MAX_KEYS} keys in a map and the maps around it, the most \
         Lakeleto reads at once"
    )
}

/// What the writer will not write, which the transcoder reports where it read it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Refusal {
    /// A map key that is an array (`map: false`) or a map.
    Key { map: bool },
    /// Nesting past [`MAX_DEPTH`].
    Deep,
    /// A string's bytes are not UTF-8: the first bad one is this far into the chunk.
    Utf8(u64),
    /// A string ends partway through a character.
    CutCharacter,
    /// A break with no container of indefinite length open.
    #[cfg_attr(not(feature = "cbor"), allow(dead_code))]
    Break,
    /// A map of indefinite length breaks after a key.
    #[cfg_attr(not(feature = "cbor"), allow(dead_code))]
    HalfEntry,
    /// A key that is the same column name as one before it in its map: its start, as JSON text.
    Repeated(String),
    /// More than [`MAX_KEYS`] keys in the maps open.
    Wide,
}

/// One container being written: how many items it has left, and whether the next is a key.
#[derive(Debug)]
struct Frame {
    map: bool,
    /// Items left (entries, for a map); `None` until a break ends it (CBOR's indefinite lengths).
    left: Option<u64>,
    /// In a map, whether the next item is a key.
    key: bool,
    /// Whether nothing has been written in it yet.
    first: bool,
    /// In a map, a fingerprint of each key written, as the JSON text it is.
    keys: HashSet<u128, BuildHasherDefault<Folded>>,
}

/// A fingerprint as the set's hash: it is one already, keyed afresh for each read, so it is
/// folded to 64 bits rather than hashed again.
#[derive(Debug, Default)]
struct Folded(u64);

impl Hasher for Folded {
    fn finish(&self) -> u64 {
        self.0
    }

    fn write(&mut self, bytes: &[u8]) {
        for chunk in bytes.chunks(8) {
            let mut word = [0u8; 8];
            word[..chunk.len()].copy_from_slice(chunk);
            self.0 = self.0.rotate_left(5) ^ u64::from_le_bytes(word);
        }
    }

    fn write_u128(&mut self, n: u128) {
        self.0 = n as u64 ^ (n >> 64) as u64;
    }
}

/// A map key being written: a fingerprint of its JSON text so far, and the start of that text to
/// name it by.
#[derive(Debug)]
struct KeyText {
    hashes: (DefaultHasher, DefaultHasher),
    start: Vec<u8>,
    /// Whether there is more of it than `start`.
    cut: bool,
}

impl KeyText {
    fn fingerprint(&self) -> u128 {
        fingerprint(&self.hashes)
    }

    /// The key, as far as `start` holds it whole, and `…` if there is more.
    fn name(&self) -> String {
        named(&self.start, self.cut)
    }
}

/// `start`, as far as it is whole UTF-8, and `…` if it was `cut` or is not whole.
fn named(start: &[u8], cut: bool) -> String {
    let whole = match std::str::from_utf8(start) {
        Ok(s) => s,
        Err(e) => std::str::from_utf8(&start[..e.valid_up_to()]).unwrap_or_default(),
    };
    if cut || whole.len() < start.len() {
        format!("{whole}…")
    } else {
        whole.to_string()
    }
}

/// A key's text, [`Writer::key_text`], as a refusal names it: its first [`NAMED`] bytes.
#[cfg_attr(not(feature = "yaml"), allow(dead_code))]
pub(crate) fn column(text: &[u8]) -> String {
    named(&text[..text.len().min(NAMED)], text.len() > NAMED)
}

/// A key's fingerprint, from the two hashes of its text.
fn fingerprint(hashes: &(DefaultHasher, DefaultHasher)) -> u128 {
    u128::from(hashes.0.finish()) << 64 | u128::from(hashes.1.finish())
}

/// JSON text written a value at a time, the punctuation between values kept by a stack of the
/// containers open: a `,` between elements, a `:` after a key, the close when a count runs out,
/// and a newline after each top-level value.
///
/// A map key that is not text is written as text: a number, `true`, `false` or `null` as its JSON
/// spelling in quotes, as Python's `json` writes one. One that is an array or a map has no such
/// spelling and is refused.
///
/// Each key's text is fingerprinted as it is written, however its bytes arrive, and a key that is
/// the same text as one before it in its map, or one past [`MAX_KEYS`] in the maps open, is
/// refused. That refusal comes once the key is whole, from [`Writer::refused`], for the
/// transcoder to report where it read the key.
#[derive(Debug, Default)]
#[cfg_attr(not(any(feature = "msgpack", feature = "cbor")), allow(dead_code))]
pub(crate) struct Writer {
    pub(crate) out: Vec<u8>,
    stack: Vec<Frame>,
    /// UTF-8 bytes of a string that a chunk ended partway through a character of.
    carry: Vec<u8>,
    /// The key being written.
    key: Option<KeyText>,
    /// The keys the maps open hold between them.
    held: usize,
    /// What writing a key found wrong.
    refusal: Option<Refusal>,
    /// Whether a map's next key is due: a map opened, or an entry ended, since this was last
    /// cleared. [`Pump`] notes where in the input the key begins.
    key_due: bool,
    /// The keys the fingerprints are taken under, chosen afresh for each read.
    seeds: (RandomState, RandomState),
}

#[cfg_attr(not(any(feature = "msgpack", feature = "cbor")), allow(dead_code))]
impl Writer {
    /// Whether the next item is a map key.
    pub(crate) fn at_key(&self) -> bool {
        self.stack.last().is_some_and(|f| f.map && f.key)
    }

    /// Whether no container is open: the next item is a top-level one.
    pub(crate) fn at_top(&self) -> bool {
        self.stack.is_empty()
    }

    /// What writing the last key found wrong, once: a key that repeats one before it in its map,
    /// or one too many in the maps open.
    pub(crate) fn refused(&mut self) -> Option<Refusal> {
        self.refusal.take()
    }

    /// How many containers are open: the depth the next one would be opened at.
    #[cfg_attr(not(feature = "yaml"), allow(dead_code))]
    pub(crate) fn depth(&self) -> usize {
        self.stack.len()
    }

    /// The JSON text `put` writes as a map key: the column it names, as this writer names it.
    /// Two keys are the same column exactly when these are the same.
    #[cfg_attr(not(feature = "yaml"), allow(dead_code))]
    pub(crate) fn key_text(put: impl FnOnce(&mut Writer)) -> Vec<u8> {
        let mut w = Writer::default();
        if w.open(true, None).is_err() {
            return Vec::new();
        }
        put(&mut w);
        // `{"`, the key's text, `"`.
        let text = w
            .out
            .get(2..w.out.len().saturating_sub(1))
            .unwrap_or_default();
        text.to_vec()
    }

    /// The fingerprint of a key whose text, [`Writer::key_text`], is `text`: the same as this
    /// writer takes of it, so two are the same exactly when the texts are.
    #[cfg_attr(not(feature = "yaml"), allow(dead_code))]
    pub(crate) fn mark(&self, text: &[u8]) -> u128 {
        let mut hashes = (self.seeds.0.build_hasher(), self.seeds.1.build_hasher());
        hashes.0.write(text);
        hashes.1.write(text);
        fingerprint(&hashes)
    }

    /// Whether the map open has a key of the fingerprint `mark`, [`Writer::mark`].
    #[cfg_attr(not(feature = "yaml"), allow(dead_code))]
    pub(crate) fn holds(&self, mark: u128) -> bool {
        self.stack
            .last()
            .is_some_and(|frame| frame.map && frame.keys.contains(&mark))
    }

    /// A key begins: fingerprint its text from here.
    fn start_key(&mut self) {
        self.key = Some(KeyText {
            hashes: (self.seeds.0.build_hasher(), self.seeds.1.build_hasher()),
            start: Vec::new(),
            cut: false,
        });
    }

    /// The text written from `from` on is more of the key being written, if one is.
    fn absorb(&mut self, from: usize) {
        if let Some(key) = &mut self.key {
            let text = &self.out[from..];
            key.hashes.0.write(text);
            key.hashes.1.write(text);
            let room = NAMED.saturating_sub(key.start.len()).min(text.len());
            key.start.extend_from_slice(&text[..room]);
            key.cut |= room < text.len();
        }
    }

    /// The key being written is whole: refused if its map has it already, or if the maps open
    /// hold too many.
    fn end_key(&mut self) {
        let (Some(key), Some(frame)) = (self.key.take(), self.stack.last_mut()) else {
            return;
        };
        if !frame.keys.insert(key.fingerprint()) {
            self.refusal.get_or_insert(Refusal::Repeated(key.name()));
            return;
        }
        self.held += 1;
        if self.held > MAX_KEYS {
            self.refusal.get_or_insert(Refusal::Wide);
        }
    }

    /// Close the frame on top: its keys are let go.
    fn pop(&mut self) {
        if let Some(frame) = self.stack.pop() {
            self.held -= frame.keys.len();
        }
    }

    /// The punctuation before an item.
    fn before(&mut self) {
        if let Some(frame) = self.stack.last_mut() {
            if frame.map && !frame.key {
                self.out.push(b':');
            } else if !frame.first {
                self.out.push(b',');
            }
            frame.first = false;
        }
    }

    /// The punctuation after an item, closing what it completed.
    fn after(&mut self) {
        loop {
            let Some(frame) = self.stack.last_mut() else {
                self.out.push(b'\n');
                return;
            };
            if frame.map && frame.key {
                frame.key = false;
                self.end_key();
                return;
            }
            frame.key = frame.map;
            let more = match &mut frame.left {
                Some(left) => {
                    *left -= 1;
                    *left > 0
                }
                None => true,
            };
            if more {
                self.key_due |= frame.map;
                return;
            }
            let close = if frame.map { b'}' } else { b']' };
            self.pop();
            self.out.push(close);
        }
    }

    /// A number, `true`, `false` or `null`, as its JSON text (quoted as a key).
    pub(crate) fn scalar(&mut self, text: &[u8]) {
        let key = self.at_key();
        self.before();
        if key {
            self.out.push(b'"');
            self.start_key();
        }
        let from = self.out.len();
        self.out.extend_from_slice(text);
        if key {
            self.absorb(from);
            self.out.push(b'"');
        }
        self.after();
    }

    /// An integer.
    pub(crate) fn int(&mut self, n: impl std::fmt::Display) {
        let mut text = Vec::with_capacity(20);
        let _ = std::io::Write::write_fmt(&mut text, format_args!("{n}"));
        self.scalar(&text);
    }

    /// A 64-bit float, as its shortest text: `null` if it is not finite, as JSON has no spelling
    /// for NaN or an infinity.
    pub(crate) fn f64(&mut self, x: f64) {
        let text = serde_json::to_vec(&x).unwrap_or_else(|_| b"null".to_vec());
        self.scalar(&text);
    }

    /// A 32-bit float, as the shortest text that is the same `f32`: `0.1`, not the `f64` it
    /// widens to (`0.10000000149011612`).
    pub(crate) fn f32(&mut self, x: f32) {
        let text = serde_json::to_vec(&x).unwrap_or_else(|_| b"null".to_vec());
        self.scalar(&text);
    }

    /// An instant, `secs` and `nanos` since the epoch: RFC 3339 text in UTC, or, outside the
    /// years that text can write, its seconds as a number.
    pub(crate) fn instant(&mut self, secs: i128, nanos: u32) {
        match rfc3339(secs, nanos) {
            Some(text) => self.string(&text),
            None if nanos == 0 => self.int(secs),
            None => self.f64(secs as f64 + f64::from(nanos) / 1e9),
        }
    }

    /// Open a string, of text or of bytes.
    pub(crate) fn open_string(&mut self) {
        if self.at_key() {
            self.start_key();
        }
        self.before();
        self.out.push(b'"');
    }

    /// Whether the text written last stopped partway through a UTF-8 character.
    #[cfg_attr(not(feature = "cbor"), allow(dead_code))]
    pub(crate) fn mid_character(&self) -> bool {
        !self.carry.is_empty()
    }

    /// Close the string open.
    pub(crate) fn close_string(&mut self) -> std::result::Result<(), Refusal> {
        if !self.carry.is_empty() {
            self.carry.clear();
            return Err(Refusal::CutCharacter);
        }
        self.out.push(b'"');
        self.after();
        Ok(())
    }

    /// A whole string, of text already known to be valid.
    pub(crate) fn string(&mut self, s: &str) {
        self.open_string();
        let from = self.out.len();
        escape(&mut self.out, s);
        self.absorb(from);
        self.out.push(b'"');
        self.after();
    }

    /// A whole string whose text is JSON's already, escaped: a key [`Writer::key_text`] gave.
    #[cfg_attr(not(feature = "yaml"), allow(dead_code))]
    pub(crate) fn escaped(&mut self, text: &[u8]) {
        self.open_string();
        let from = self.out.len();
        self.out.extend_from_slice(text);
        self.absorb(from);
        self.out.push(b'"');
        self.after();
    }

    /// The next bytes of a text string: UTF-8, whose characters may straddle chunks.
    pub(crate) fn utf8(&mut self, chunk: &[u8]) -> std::result::Result<(), Refusal> {
        let from = self.out.len();
        let wrote = self.escape_utf8(chunk);
        self.absorb(from);
        wrote
    }

    fn escape_utf8(&mut self, chunk: &[u8]) -> std::result::Result<(), Refusal> {
        let mut data = chunk;
        if !self.carry.is_empty() {
            let width = match self.carry[0] {
                0xC2..=0xDF => 2,
                0xE0..=0xEF => 3,
                _ => 4,
            };
            let take = (width - self.carry.len()).min(data.len());
            self.carry.extend_from_slice(&data[..take]);
            data = &data[take..];
            if self.carry.len() < width {
                return Ok(());
            }
            let s = std::str::from_utf8(&self.carry).map_err(|_| Refusal::Utf8(0))?;
            escape(&mut self.out, s);
            self.carry.clear();
        }
        match std::str::from_utf8(data) {
            Ok(s) => escape(&mut self.out, s),
            Err(e) => {
                let valid = e.valid_up_to();
                escape(
                    &mut self.out,
                    std::str::from_utf8(&data[..valid]).unwrap_or_default(),
                );
                if e.error_len().is_some() {
                    return Err(Refusal::Utf8((chunk.len() - data.len() + valid) as u64));
                }
                self.carry.extend_from_slice(&data[valid..]);
            }
        }
        Ok(())
    }

    /// The next bytes of a byte string, written as lower-case hex.
    pub(crate) fn hex(&mut self, chunk: &[u8]) {
        const DIGITS: &[u8; 16] = b"0123456789abcdef";
        let from = self.out.len();
        self.out.reserve(chunk.len() * 2);
        for &b in chunk {
            self.out.push(DIGITS[usize::from(b >> 4)]);
            self.out.push(DIGITS[usize::from(b & 0x0f)]);
        }
        self.absorb(from);
    }

    /// Open an array or a map of `len` items (entries, for a map), or of as many as come before
    /// a break when `len` is `None`.
    pub(crate) fn open(&mut self, map: bool, len: Option<u64>) -> std::result::Result<(), Refusal> {
        if self.at_key() {
            return Err(Refusal::Key { map });
        }
        if self.stack.len() >= MAX_DEPTH {
            return Err(Refusal::Deep);
        }
        self.before();
        self.out.push(if map { b'{' } else { b'[' });
        if len == Some(0) {
            self.out.push(if map { b'}' } else { b']' });
            self.after();
            return Ok(());
        }
        self.stack.push(Frame {
            map,
            left: len,
            key: map,
            first: true,
            keys: HashSet::default(),
        });
        self.key_due |= map;
        Ok(())
    }

    /// Close the container of indefinite length open, which a break ended.
    #[cfg_attr(not(feature = "cbor"), allow(dead_code))]
    pub(crate) fn close(&mut self) -> std::result::Result<(), Refusal> {
        let (map, key) = match self.stack.last() {
            Some(frame) if frame.left.is_none() => (frame.map, frame.key),
            _ => return Err(Refusal::Break),
        };
        if map && !key {
            return Err(Refusal::HalfEntry);
        }
        self.pop();
        self.out.push(if map { b'}' } else { b']' });
        self.after();
        Ok(())
    }
}

/// An instant as RFC 3339 text in UTC, as many fraction digits as it needs:
/// `2024-01-01T00:00:00Z`, `1970-01-01T00:00:00.5Z`. `None` outside the years 0000 to 9999,
/// which RFC 3339 has no way to write.
#[cfg_attr(not(any(feature = "msgpack", feature = "cbor")), allow(dead_code))]
fn rfc3339(secs: i128, nanos: u32) -> Option<String> {
    /// 0000-01-01T00:00:00Z and 9999-12-31T23:59:59Z, in seconds since the epoch.
    const FIRST: i128 = -62_167_219_200;
    const LAST: i128 = 253_402_300_799;
    if !(FIRST..=LAST).contains(&secs) || nanos > 999_999_999 {
        return None;
    }
    let secs = secs as i64;
    let (days, of_day) = (secs.div_euclid(86_400), secs.rem_euclid(86_400));
    let (y, m, d) = crate::mart::civil_from_days(days);
    let mut out = format!(
        "{y:04}-{m:02}-{d:02}T{:02}:{:02}:{:02}",
        of_day / 3600,
        of_day / 60 % 60,
        of_day % 60
    );
    if nanos > 0 {
        let fraction = format!("{nanos:09}");
        out.push('.');
        out.push_str(fraction.trim_end_matches('0'));
    }
    out.push('Z');
    Some(out)
}

/// `s` as the inside of a JSON string.
fn escape(out: &mut Vec<u8>, s: &str) {
    let bytes = s.as_bytes();
    let mut start = 0;
    for (i, &b) in bytes.iter().enumerate() {
        let escaped: &[u8] = match b {
            b'"' => b"\\\"",
            b'\\' => b"\\\\",
            b'\n' => b"\\n",
            b'\r' => b"\\r",
            b'\t' => b"\\t",
            0x08 => b"\\b",
            0x0c => b"\\f",
            0x00..=0x1f => {
                out.extend_from_slice(&bytes[start..i]);
                let _ = std::io::Write::write_fmt(out, format_args!("\\u{b:04x}"));
                start = i + 1;
                continue;
            }
            _ => continue,
        };
        out.extend_from_slice(&bytes[start..i]);
        out.extend_from_slice(escaped);
        start = i + 1;
    }
    out.extend_from_slice(&bytes[start..]);
}

/// A transcoder's steps as a reader of the text they write.
#[cfg_attr(not(any(feature = "msgpack", feature = "cbor")), allow(dead_code))]
pub(crate) trait Steps: Send {
    /// Read and write the next piece: `false` once the input has ended where it may.
    fn step(&mut self, src: &mut Source<'_>, w: &mut Writer) -> std::io::Result<bool>;
}

/// The text a transcoder writes, read as it is written.
#[cfg_attr(not(any(feature = "msgpack", feature = "cbor")), allow(dead_code))]
pub(crate) struct Pump<'a, S> {
    src: Source<'a>,
    w: Writer,
    steps: S,
    /// Where in `w.out` reading has reached.
    pos: usize,
    /// Where in the input the map key being read begins, a tag before it included.
    key_at: u64,
    done: bool,
    /// An error a step ended with, returned again rather than read past.
    failed: Option<std::io::ErrorKind>,
}

#[cfg_attr(not(any(feature = "msgpack", feature = "cbor")), allow(dead_code))]
impl<'a, S: Steps> Pump<'a, S> {
    pub(crate) fn new(src: Source<'a>, steps: S) -> Self {
        Pump {
            src,
            w: Writer::default(),
            steps,
            pos: 0,
            key_at: 0,
            done: false,
            failed: None,
        }
    }

    /// Text written ahead of what has been read: enough for the JSON reader's next buffer.
    const AHEAD: usize = 64 * 1024;

    fn refill(&mut self) -> std::io::Result<()> {
        if let Some(kind) = self.failed {
            return Err(std::io::Error::from(kind));
        }
        if self.pos == self.w.out.len() {
            self.w.out.clear();
            self.pos = 0;
        }
        while !self.done && self.w.out.len() - self.pos < Self::AHEAD {
            let stepped = self
                .steps
                .step(&mut self.src, &mut self.w)
                .and_then(|more| match self.w.refused() {
                    Some(refusal) => Err(self.src.refused(self.key_at, refusal)),
                    None => Ok(more),
                });
            match stepped {
                Ok(more) => {
                    if std::mem::take(&mut self.w.key_due) {
                        self.key_at = self.src.pos;
                    }
                    self.done = !more;
                }
                Err(e) => {
                    self.failed = Some(e.kind());
                    self.w.out.clear();
                    self.pos = 0;
                    return Err(e);
                }
            }
        }
        Ok(())
    }
}

impl<S: Steps> Read for Pump<'_, S> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let available = self.fill_buf()?;
        let n = available.len().min(buf.len());
        buf[..n].copy_from_slice(&available[..n]);
        self.consume(n);
        Ok(n)
    }
}

impl<S: Steps> BufRead for Pump<'_, S> {
    fn fill_buf(&mut self) -> std::io::Result<&[u8]> {
        if self.pos == self.w.out.len() {
            self.refill()?;
        }
        Ok(&self.w.out[self.pos..])
    }

    fn consume(&mut self, amt: usize) {
        self.pos = (self.pos + amt).min(self.w.out.len());
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[cfg(feature = "msgpack")]
    use serde_json::{json, Value};

    /// A read the system interrupted is tried again, as `Read` asks, not kept as the stream's end.
    #[cfg(feature = "msgpack")]
    #[test]
    fn an_interrupted_read_is_tried_again() {
        struct Once(bool, &'static [u8]);
        impl Read for Once {
            fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
                let n = self.fill_buf()?.len().min(buf.len());
                buf[..n].copy_from_slice(&self.1[..n]);
                self.consume(n);
                Ok(n)
            }
        }
        impl BufRead for Once {
            fn fill_buf(&mut self) -> std::io::Result<&[u8]> {
                if !std::mem::replace(&mut self.0, true) {
                    return Err(std::io::ErrorKind::Interrupted.into());
                }
                Ok(self.1)
            }
            fn consume(&mut self, n: usize) {
                self.1 = &self.1[n..];
            }
        }
        let verdict = Verdict::default();
        // {"a": 1}
        let mut text = Kind::MsgPack.text(Box::new(Once(false, b"\x81\xa1a\x01")), &verdict);
        let got = (0..2).find_map(|_| text.fill_buf().ok().map(<[u8]>::to_vec));
        let got: Value = serde_json::from_slice(&got.expect("the text, once tried again")).unwrap();
        assert_eq!(got, json!({"a": 1}));
    }

    /// A read that fails is the stream's failure, kept, not taken for its end: only an
    /// interruption is tried again.
    #[cfg(feature = "msgpack")]
    #[test]
    fn a_read_that_fails_is_not_the_end_of_the_input() {
        struct Fails(&'static [u8], bool);
        impl Read for Fails {
            fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
                let n = self.fill_buf()?.len().min(buf.len());
                buf[..n].copy_from_slice(&self.0[..n]);
                self.consume(n);
                Ok(n)
            }
        }
        impl BufRead for Fails {
            fn fill_buf(&mut self) -> std::io::Result<&[u8]> {
                // The bytes, then one failure, then nothing, as a connection reset may leave it.
                if self.0.is_empty() && !std::mem::replace(&mut self.1, true) {
                    return Err(std::io::ErrorKind::ConnectionReset.into());
                }
                Ok(self.0)
            }
            fn consume(&mut self, n: usize) {
                self.0 = &self.0[n..];
            }
        }
        let verdict = Verdict::default();
        // 1, then the failure where a next value would start.
        let mut text = Kind::MsgPack.text(Box::new(Fails(b"\x01", false)), &verdict);
        let mut out = Vec::new();
        let read = text.read_to_end(&mut out);
        assert!(read.is_err(), "read as {:?}", String::from_utf8_lossy(&out));
    }

    #[test]
    fn text_is_escaped_as_json_escapes_it() {
        let cases = [
            "plain",
            "quote \" and \\",
            "line\nbreak\ttab\r",
            "\u{0}\u{1f}\u{7f}é😀",
        ];
        for s in cases {
            let mut out = Vec::new();
            escape(&mut out, s);
            let quoted = format!("\"{}\"", String::from_utf8(out).unwrap());
            assert_eq!(serde_json::from_str::<String>(&quoted).unwrap(), s);
        }
    }

    /// `v` as MessagePack, every value at its widest encoding.
    #[cfg(feature = "msgpack")]
    fn msgpack(v: &Value, out: &mut Vec<u8>) {
        match v {
            Value::Null => out.push(0xc0),
            Value::Bool(b) => out.push(if *b { 0xc3 } else { 0xc2 }),
            Value::Number(n) => {
                if let Some(i) = n.as_i64() {
                    out.push(0xd3);
                    out.extend_from_slice(&i.to_be_bytes());
                } else if let Some(u) = n.as_u64() {
                    out.push(0xcf);
                    out.extend_from_slice(&u.to_be_bytes());
                } else {
                    out.push(0xcb);
                    out.extend_from_slice(&n.as_f64().unwrap().to_be_bytes());
                }
            }
            Value::String(s) => {
                out.push(0xdb);
                out.extend_from_slice(&(s.len() as u32).to_be_bytes());
                out.extend_from_slice(s.as_bytes());
            }
            Value::Array(items) => {
                out.push(0xdd);
                out.extend_from_slice(&(items.len() as u32).to_be_bytes());
                for item in items {
                    msgpack(item, out);
                }
            }
            Value::Object(members) => {
                out.push(0xdf);
                out.extend_from_slice(&(members.len() as u32).to_be_bytes());
                for (key, value) in members {
                    msgpack(&Value::String(key.clone()), out);
                    msgpack(value, out);
                }
            }
        }
    }

    /// Records that exercise inference: nesting, a list, a column that turns from integer to text
    /// partway, nulls, floats and text that needs escaping.
    #[cfg(feature = "msgpack")]
    fn records(n: usize) -> Vec<Value> {
        (0..n)
            .map(|i| {
                json!({
                    "id": i,
                    "name": format!("rec \"{i}\" é😀\n"),
                    "score": i as f64 / 4.0,
                    "flag": i % 3 == 0,
                    "maybe": if i % 5 == 0 { Value::Null } else { json!(i) },
                    "drift": if i < 30 { json!(i) } else { json!(format!("t{i}")) },
                    "user": {"handle": format!("u{i}"), "tags": [i, i + 1]},
                })
            })
            .collect()
    }

    /// What a grid read, a window far down, a schema and a SQL pass make of `input`.
    #[cfg(feature = "msgpack")]
    fn everything(
        reader: &dyn FormatReader,
        input: Input<'_>,
        json_path: Option<&str>,
    ) -> (FileSchema, Vec<Value>, Vec<Value>, Vec<Value>) {
        let opts = ReadOptions {
            batch_size: 4,
            csv_infer_rows: 100,
            json_path,
        };
        let rows = |batches: &[RecordBatch]| -> Vec<Value> {
            let mut writer = arrow_json::ArrayWriter::new(Vec::new());
            writer
                .write_batches(&batches.iter().collect::<Vec<_>>())
                .unwrap();
            writer.finish().unwrap();
            serde_json::from_slice(&writer.into_inner()).unwrap_or_default()
        };
        let ctx = RequestContext::detached();
        let schema = reader.schema(input, &opts).unwrap();
        let (_, all) = reader.read(&ctx, input, &opts, None).unwrap();
        let (_, window) = reader.window(&ctx, input, &opts, 40, 5).unwrap();
        let SqlSupport::Streamed(pass) = reader.sql(None) else {
            panic!("{:?} is read in passes", reader.format());
        };
        let mut passed = Vec::new();
        let ended = pass(input, &opts, &schema.schema, &mut |batch| {
            passed.push(batch);
            true
        })
        .unwrap();
        assert!(matches!(ended, Pass::Done), "{ended:?}");
        (schema, rows(&all), rows(&window), rows(&passed))
    }

    /// The same records as JSON and as MessagePack read alike, in every layout JSON has, from a
    /// file, from bytes and from an object in a store.
    #[cfg(feature = "msgpack")]
    #[test]
    fn messagepack_reads_as_its_json_does_in_every_layout_and_from_every_input() {
        use crate::format::testing::MemObject;

        let rows = records(50);
        let one = json!({"title": "one", "at": {"x": 1}});
        let wrapped = json!({"meta": {"count": 50}, "data": rows});
        // (layout, the value or values, a records path)
        let layouts: Vec<(&str, Vec<Value>, Option<&str>)> = vec![
            ("values", rows.clone(), None),
            ("array", vec![Value::Array(rows.clone())], None),
            ("records member", vec![wrapped.clone()], None),
            ("explicit path", vec![wrapped.clone()], Some("/data")),
            ("whole document", vec![wrapped], Some("")),
            ("one object", vec![one], None),
        ];
        let dir = tempfile::tempdir().unwrap();
        for (i, (layout, values, json_path)) in layouts.into_iter().enumerate() {
            let mut text = Vec::new();
            let mut packed = Vec::new();
            for value in &values {
                serde_json::to_writer(&mut text, value).unwrap();
                text.push(b'\n');
                msgpack(value, &mut packed);
            }
            let json_file = dir.path().join(format!("{i}.json"));
            let msgpack_file = dir.path().join(format!("{i}.msgpack"));
            std::fs::write(&json_file, &text).unwrap();
            std::fs::write(&msgpack_file, &packed).unwrap();
            let json_object = MemObject::new(&format!("s3://b/{i}.json"), "v1", text.clone());
            let msgpack_object =
                MemObject::new(&format!("s3://b/{i}.msgpack"), "v1", packed.clone());
            let inputs = [
                (Input::File(&json_file), Input::File(&msgpack_file)),
                (Input::Bytes(&text), Input::Bytes(&packed)),
                (Input::Object(&json_object), Input::Object(&msgpack_object)),
            ];
            for (as_json, as_msgpack) in inputs {
                let want = everything(&super::super::json::JSON, as_json, json_path);
                let (all, window) = match layout {
                    "whole document" | "one object" => (1, 0),
                    _ => (50, 5),
                };
                assert_eq!(
                    (want.1.len(), want.2.len(), want.3.len()),
                    (all, window, all)
                );
                // Twice: the second read finds what the first learned, kept for the version.
                for read in 0..2 {
                    let got = everything(&MSGPACK, as_msgpack, json_path);
                    let what = format!("{layout}, {as_msgpack:?}, read {read}");
                    assert_eq!(got.0.schema, want.0.schema, "{what}");
                    assert_eq!(got.0.records_path, want.0.records_path, "{what}");
                    assert_eq!(got.1, want.1, "{what}");
                    assert_eq!(got.2, want.2, "{what}");
                    assert_eq!(got.3, want.3, "{what}");
                }
            }
        }
    }

    /// What is learned of a file read as MessagePack is its own: the same path read as JSON is
    /// read afresh, and is not JSON.
    #[cfg(feature = "msgpack")]
    #[test]
    fn a_file_read_as_messagepack_and_as_json_shares_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("t.bin");
        let mut packed = Vec::new();
        msgpack(&json!([{"a": 1}, {"a": 2}]), &mut packed);
        std::fs::write(&path, &packed).unwrap();
        let opts = ReadOptions {
            batch_size: 4,
            csv_infer_rows: 100,
            json_path: None,
        };
        let schema = MSGPACK.schema(Input::File(&path), &opts).unwrap();
        assert_eq!(schema.schema.fields().len(), 1);
        let err = super::super::json::JSON
            .schema(Input::File(&path), &opts)
            .unwrap_err();
        assert!(err.to_string().contains("JSON"), "{err}");
    }

    /// The transcoder's verdict is the error a read ends with, whatever the JSON reader made of
    /// the stream stopping; an error reading the bytes underneath is not its verdict.
    #[cfg(feature = "msgpack")]
    #[test]
    fn a_read_ends_with_what_the_transcoder_found_and_not_with_what_it_did_not() {
        use crate::format::testing::MemObject;

        let opts = ReadOptions {
            batch_size: 4,
            csv_infer_rows: 100,
            json_path: None,
        };
        let ctx = RequestContext::detached();
        let mut packed = Vec::new();
        for value in records(40) {
            msgpack(&value, &mut packed);
        }
        let good = packed.len() as u64;
        packed.push(0xc1);
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("t.msgpack");
        std::fs::write(&path, &packed).unwrap();
        let object = MemObject::new("s3://b/t.msgpack", "v1", packed.clone());
        for input in [
            Input::File(&path),
            Input::Bytes(&packed),
            Input::Object(&object),
        ] {
            for err in [
                MSGPACK.schema(input, &opts).map(|_| ()).unwrap_err(),
                MSGPACK
                    .read(&ctx, input, &opts, None)
                    .map(|_| ())
                    .unwrap_err(),
            ] {
                assert!(matches!(err, EngineError::Query(_)), "{input:?}: {err:?}");
                assert_eq!(
                    err.to_string(),
                    format!(
                        "query error: invalid MessagePack: byte 0xc1 is not a MessagePack value \
                         (at byte {good})"
                    )
                );
            }
        }
        // The object's connection drops partway: that is the store's error, not the file's.
        let dropped = MemObject::new("s3://b/t.msgpack", "v2", packed).failing_after(good / 2);
        let err = MSGPACK
            .read(&ctx, Input::Object(&dropped), &opts, None)
            .map(|_| ())
            .unwrap_err();
        assert!(matches!(err, EngineError::Io(_)), "{err:?}");
    }

    /// A build without the feature says which one reads the file.
    #[cfg(not(feature = "cbor"))]
    #[test]
    fn a_build_without_the_feature_names_it() {
        let opts = ReadOptions {
            batch_size: 4,
            csv_infer_rows: 100,
            json_path: None,
        };
        let err = CBOR.schema(Input::Bytes(b"\xa0"), &opts).unwrap_err();
        assert_eq!(
            err.to_string(),
            "unsupported format: this file is a CBOR file: reading one needs the `cbor` feature \
             (`cargo install lakeleto --features cbor`)"
        );
    }
}
