//! YAML read as the JSON it holds — see [`super::transcode`] for how that text is read.
//!
//! serde-saphyr parses, under the budgets [`options`] sets, and a visitor writes each document's
//! value as a line of JSON. The parser pulls its input and calls the visitor, so it runs on a
//! thread of its own: the reader feeds it the input a chunk at a time when it asks, and takes the
//! text back a chunk at a time, at most one chunk ahead. What it holds is bounded whatever the
//! file's size, and a reader dropped early lets it go.
//!
//! The dialect is YAML 1.2's core schema, with these choices:
//!
//! - `true` and `false` (also written `True`, `TRUE`) are booleans; `yes`, `no`, `on`, `off` are
//!   text, so Norway's `NO` stays `"NO"`;
//! - a number written with a leading zero (`017`) or with `_` (`1_000`) is text: YAML 1.1 reads
//!   `017` as 15 and YAML 1.2 as 17, and an id or a postcode wants its zeros;
//! - `0o17` and `0x1F` are 15 and 31; `.nan` and `.inf` are `null`, as JSON has no spelling for
//!   either;
//! - `~`, `null` and an empty value are `null`;
//! - `!!binary` is its bytes in lower-case hex, as MessagePack's and CBOR's bytes are;
//! - another tag (`!Ref`, `!If` in a CloudFormation template) is dropped: the value reads as
//!   what it is; `!!timestamp` is refused, as nothing reads it;
//! - anchors and aliases are expanded, and merge keys (`<<`) merged, a map's own key over one
//!   merged into it and before it;
//! - a key that is a number, a boolean or `null` is its JSON text; one that is a list or a map
//!   is refused, as a column has no such name, and so is a key written twice in one map;
//! - each document of a stream is a row, as each line of JSON lines is; an empty one is none.
//!
//! Dates and times (`2024-02-29`) are text, as they are in JSON.
//!
//! What aliases expand to is bounded twice: by the parser's own alias budgets, and by the text,
//! which may be at most [`RATIO`] times the bytes read, or [`FLOOR`] for a smaller file, and
//! never more than `--max-decompressed`. Past either, the read fails with `TooLarge`.

use std::cell::{Cell, RefCell};
use std::fmt;
use std::io::{self, BufRead, Read};
use std::panic::AssertUnwindSafe;
use std::sync::mpsc::{self, Receiver, SyncSender};
use std::thread::JoinHandle;

use base64::Engine as _;
use serde::de::{self, DeserializeSeed, Deserializer, MapAccess, SeqAccess, Visitor};
use serde_saphyr::budget::BudgetBreach;
use serde_saphyr::options::NonFiniteFloatPolicy;
use serde_saphyr::{Budget, Error, Location, Options};

use super::transcode::{Fault, Refusal, Verdict, Writer, MAX_DEPTH};

/// Bytes moved at a time: input to the parser, and text back.
const CHUNK: usize = 64 * 1024;

/// The parser's thread's stack. Nesting is refused past [`MAX_DEPTH`] before the visitor goes a
/// level deeper, so this need hold that many levels of the parser's and the visitor's frames; it
/// holds several times what an unoptimised build takes.
const STACK: usize = 16 * 1024 * 1024;

/// The most text a file's bytes may expand to, as a multiple of them. A file without aliases
/// writes at most a few times its size (`a:` is `"a":null,`); the rest is room for aliases.
pub(crate) const RATIO: u64 = 16;

/// The text a file of any size may expand to: 64 MiB.
pub(crate) const FLOOR: u64 = 64 * 1024 * 1024;

/// The events of anchored values the parser keeps, to replay at their aliases, in one document.
const RECORDED_EVENTS: usize = 100_000;

/// The text of anchored values the parser keeps, in one document: 16 MiB.
const RECORDED_BYTES: usize = 16 * 1024 * 1024;

/// How deep the parser itself lets values nest: past [`MAX_DEPTH`], so that the writer's refusal,
/// which says it in the same words as MessagePack's and CBOR's, is the one given.
const PARSER_DEPTH: usize = MAX_DEPTH + 8;

/// The tag `!!binary` resolves to.
const BINARY: &str = "tag:yaml.org,2002:binary";

/// What the visitor stops the parser with: why is in the [`Sink`].
const STOPPED: &str = "stopped";

/// `raw`, YAML, as JSON text.
pub(crate) fn text<'a>(
    raw: Box<dyn BufRead + Send + 'a>,
    verdict: &'a Verdict,
) -> Box<dyn BufRead + Send + 'a> {
    Box::new(Yaml::start(raw, verdict))
}

/// The parser's settings: the dialect the module docs give, and its budgets.
fn options() -> Options {
    let mut budget = Budget::default();
    // Bounded by the text instead (see `Sink::flush`): a document is read as a stream, and the
    // defaults would refuse one of more than about 50,000 rows or 64 MiB.
    budget.max_reader_input_bytes = None;
    budget.max_events = usize::MAX;
    budget.max_nodes = usize::MAX;
    budget.max_documents = usize::MAX;
    budget.max_total_scalar_bytes =
        usize::try_from(crate::source::max_decompressed()).unwrap_or(usize::MAX);
    budget.max_depth = PARSER_DEPTH;
    budget.flow_nesting_limit = PARSER_DEPTH;
    // No `!include`: a file read as data reads no other.
    budget.max_inclusion_depth = 0;
    // What the parser keeps of anchored values, to replay at their aliases: a copy of each event,
    // about 180 bytes, so the defaults (a million, and 64 MiB of text) let one document hold some
    // 250 MiB. A tenth of the events and a quarter of the text hold some 35 MiB.
    budget.max_recorded_anchor_events = RECORDED_EVENTS;
    budget.max_recorded_anchor_bytes = RECORDED_BYTES;
    // The other alias budgets are left as they are, how many aliases and anchors, and how often
    // they are replayed, but for one: the ratio of aliases to anchors, which refuses a file that
    // uses one anchor more than a hundred times (`<<: *defaults` in each entry). What expanding
    // them writes is bounded by the text instead.
    budget.enforce_alias_anchor_ratio = false;

    let mut options = Options::default();
    options.budget = Some(budget);
    options.strict_booleans = true;
    options.leading_zero_numbers_as_strings = true;
    options.underscored_numbers_as_strings = true;
    // `!!binary` text as it is written, which the visitor decodes once it has seen the tag.
    options.ignore_binary_tag_for_string = true;
    options.non_finite_float_policy = NonFiniteFloatPolicy::PassThrough;
    // A snippet would quote the file in the error.
    options.with_snippet = false;
    options
}

// ---------------------------------------------------------------------------------------------
// The reader's side
// ---------------------------------------------------------------------------------------------

/// What the parser's thread sends the reader.
enum Up {
    /// The next chunk of input, which the reader sends down: an empty one at the end.
    Need,
    /// Text written.
    Text(Vec<u8>),
    /// All the text has been sent.
    Done,
    /// The read ends with this.
    Fault(Fault),
    /// The most the thread held on the heap at once (tests).
    #[cfg(test)]
    Peak(usize),
}

/// The text, read as the parser's thread writes it.
struct Yaml<'a> {
    raw: Box<dyn BufRead + Send + 'a>,
    verdict: &'a Verdict,
    down: Option<SyncSender<Vec<u8>>>,
    up: Option<Receiver<Up>>,
    worker: Option<JoinHandle<()>>,
    buf: Vec<u8>,
    pos: usize,
    done: bool,
    /// The error the read stopped with, given once as it was...
    pending: Option<io::Error>,
    /// ...and as its kind after that.
    failed: Option<io::ErrorKind>,
    #[cfg(test)]
    worker_peak: Option<usize>,
}

impl<'a> Yaml<'a> {
    fn start(raw: Box<dyn BufRead + Send + 'a>, verdict: &'a Verdict) -> Self {
        let (down, down_rx) = mpsc::sync_channel::<Vec<u8>>(1);
        let (up_tx, up) = mpsc::sync_channel::<Up>(1);
        let spawned = std::thread::Builder::new()
            .name("lakeleto-yaml".into())
            .stack_size(STACK)
            .spawn(move || work(down_rx, up_tx));
        let mut yaml = Yaml {
            raw,
            verdict,
            down: Some(down),
            up: Some(up),
            worker: None,
            buf: Vec::new(),
            pos: 0,
            done: false,
            pending: None,
            failed: None,
            #[cfg(test)]
            worker_peak: None,
        };
        match spawned {
            Ok(worker) => yaml.worker = Some(worker),
            Err(e) => {
                yaml.failed = Some(e.kind());
                yaml.pending = Some(e);
                yaml.stop();
            }
        }
        yaml
    }

    /// Stop with `e`: the thread is let go, and the reads after fail as this one did.
    fn fail(&mut self, e: io::Error) -> io::Error {
        self.failed = Some(e.kind());
        self.stop();
        e
    }

    /// Send the parser the next chunk of the input. An error reading it is the read's error, as
    /// it was: not the YAML's fault.
    fn feed(&mut self) -> io::Result<()> {
        let chunk = loop {
            match self.raw.fill_buf() {
                Ok(buf) => break buf[..buf.len().min(CHUNK)].to_vec(),
                Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                Err(e) => return Err(self.fail(e)),
            }
        };
        self.raw.consume(chunk.len());
        #[cfg(test)]
        crate::alloc_watch::handed_off(chunk.capacity());
        if let Some(down) = &self.down {
            // A thread that has gone says why next.
            let _ = down.send(chunk);
        }
        Ok(())
    }

    /// Let the thread go: it stops at its next send or receive, and is waited for.
    fn stop(&mut self) {
        self.down = None;
        self.up = None;
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}

impl Drop for Yaml<'_> {
    fn drop(&mut self) {
        self.stop();
    }
}

impl Read for Yaml<'_> {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        let available = self.fill_buf()?;
        let n = available.len().min(out.len());
        out[..n].copy_from_slice(&available[..n]);
        self.consume(n);
        Ok(n)
    }
}

impl BufRead for Yaml<'_> {
    fn fill_buf(&mut self) -> io::Result<&[u8]> {
        while self.pos == self.buf.len() && !self.done {
            if let Some(e) = self.pending.take() {
                return Err(e);
            }
            if let Some(kind) = self.failed {
                return Err(io::Error::from(kind));
            }
            let Some(up) = &self.up else {
                self.done = true;
                break;
            };
            match up.recv() {
                Ok(Up::Text(text)) => {
                    #[cfg(test)]
                    crate::alloc_watch::taken_over(text.capacity());
                    self.buf = text;
                    self.pos = 0;
                }
                Ok(Up::Need) => self.feed()?,
                Ok(Up::Done) => {
                    self.done = true;
                    self.stop();
                }
                Ok(Up::Fault(fault)) => {
                    let e = self.verdict.fail(fault);
                    return Err(self.fail(e));
                }
                #[cfg(test)]
                Ok(Up::Peak(peak)) => self.worker_peak = Some(peak),
                Err(_) => {
                    let e = self.verdict.fail(Fault::Invalid(
                        "the YAML reader stopped before the end of the input".into(),
                    ));
                    return Err(self.fail(e));
                }
            }
        }
        Ok(&self.buf[self.pos..])
    }

    fn consume(&mut self, amt: usize) {
        self.pos = (self.pos + amt).min(self.buf.len());
    }
}

// ---------------------------------------------------------------------------------------------
// The parser's thread
// ---------------------------------------------------------------------------------------------

thread_local! {
    /// Where the visitor writes: serde-saphyr reads documents as a type that holds no state, so
    /// the thread holds it.
    static SINK: RefCell<Option<Sink>> = const { RefCell::new(None) };
    /// Bytes of input the thread has been sent.
    static FED: Cell<u64> = const { Cell::new(0) };
}

/// The text being written, sent on a chunk at a time.
struct Sink {
    w: Writer,
    up: SyncSender<Up>,
    /// Text sent so far.
    sent: u64,
    /// Why the visitor stopped the parser, once it has.
    stop: Option<Stop>,
}

/// Why the visitor stopped the parser.
#[derive(Debug)]
enum Stop {
    /// The writer refused a value.
    Refused(Refusal),
    /// A `!!binary` value is not base64.
    NotBase64,
    /// The text outgrew a limit: why.
    TooLarge(String),
    /// The reader has gone.
    Gone,
}

impl Sink {
    /// Send the text written, unless it takes the text past what the input may expand to.
    fn flush(&mut self) -> Result<(), ()> {
        if self.w.out.is_empty() {
            return Ok(());
        }
        let sent = self.sent + self.w.out.len() as u64;
        let cap = crate::source::max_decompressed();
        if sent > cap {
            self.stop = Some(Stop::TooLarge(format!(
                "this YAML reads to more than {cap} bytes of text, the most Lakeleto reads a file \
                 to (`--max-decompressed`)"
            )));
            return Err(());
        }
        let fed = FED.with(Cell::get);
        let room = fed.saturating_mul(RATIO).max(FLOOR);
        if sent > room {
            self.stop = Some(Stop::TooLarge(format!(
                "this YAML expands to more than {room} bytes of text from {fed} bytes: its \
                 aliases (`*name`) repeat more than Lakeleto expands, which is {RATIO} times a \
                 file's size, or {} MiB for a smaller file",
                FLOOR >> 20
            )));
            return Err(());
        }
        self.sent = sent;
        let text = std::mem::take(&mut self.w.out);
        #[cfg(test)]
        crate::alloc_watch::handed_off(text.capacity());
        if self.up.send(Up::Text(text)).is_err() {
            self.stop = Some(Stop::Gone);
            return Err(());
        }
        Ok(())
    }
}

impl Stop {
    /// The fault this is, the parser's place for it at `at`.
    fn fault(self, at: Option<Location>) -> Fault {
        let at = place(at);
        match self {
            Stop::Refused(Refusal::Key { map }) => Fault::Invalid(format!(
                "cannot read this YAML as rows: a map key is a {}, which a column name cannot \
                 be{at}",
                if map { "map" } else { "list" }
            )),
            Stop::Refused(Refusal::Deep) => deep(&at),
            Stop::Refused(other) => {
                Fault::Invalid(format!("cannot read this YAML as rows: {other:?}{at}"))
            }
            Stop::NotBase64 => Fault::Invalid(format!(
                "invalid YAML: a `!!binary` value is not base64{at}"
            )),
            Stop::TooLarge(why) => Fault::TooLarge(why),
            Stop::Gone => Fault::Invalid("the YAML reader has gone".into()),
        }
    }
}

/// The thread: parse what comes down, writing the text up, and say how it ended.
fn work(down: Receiver<Vec<u8>>, up: SyncSender<Up>) {
    #[cfg(test)]
    let (last, peak) = crate::alloc_watch::peak(|| run(down, &up));
    #[cfg(not(test))]
    let last = run(down, &up);
    #[cfg(test)]
    let _ = up.send(Up::Peak(peak));
    if let Some(last) = last {
        let _ = up.send(last);
    }
}

/// Parse every document, and the last word for the reader: `None` once it has gone.
fn run(down: Receiver<Vec<u8>>, up: &SyncSender<Up>) -> Option<Up> {
    SINK.with(|sink| {
        *sink.borrow_mut() = Some(Sink {
            w: Writer::default(),
            up: up.clone(),
            sent: 0,
            stop: None,
        })
    });
    FED.with(|fed| fed.set(0));
    let mut input = Input {
        down,
        up: up.clone(),
        chunk: Vec::new(),
        pos: 0,
        ended: false,
    };
    // The first error ends the read: the parser would go on at the next document, past text
    // already sent.
    let parsed = std::panic::catch_unwind(AssertUnwindSafe(|| {
        for doc in serde_saphyr::read_with_options::<_, Doc>(&mut input, options()) {
            if let Err(e) = doc {
                return Some(e);
            }
            if stopped() {
                return None;
            }
        }
        None
    }));
    let mut sink = SINK.with(|sink| sink.borrow_mut().take())?;
    let Ok(error) = parsed else {
        return Some(Up::Fault(Fault::Invalid(
            "the YAML parser failed on this input".into(),
        )));
    };
    if sink.stop.is_none() && error.is_none() {
        let _ = sink.flush();
    }
    match (sink.stop.take(), error) {
        (Some(Stop::Gone), _) => None,
        (Some(stop), e) => Some(Up::Fault(stop.fault(e.and_then(|e| e.location())))),
        (None, Some(e)) => Some(Up::Fault(fault(&e))),
        (None, None) => Some(Up::Done),
    }
}

/// Whether the visitor has stopped the parser.
fn stopped() -> bool {
    SINK.with(|sink| sink.borrow().as_ref().is_none_or(|s| s.stop.is_some()))
}

/// The input, as the reader sends it down when asked.
struct Input {
    down: Receiver<Vec<u8>>,
    up: SyncSender<Up>,
    chunk: Vec<u8>,
    pos: usize,
    ended: bool,
}

impl Read for Input {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        while self.pos == self.chunk.len() {
            if self.ended {
                return Ok(0);
            }
            let asked = self.up.send(Up::Need).is_ok();
            match self.down.recv() {
                Ok(chunk) if asked => {
                    #[cfg(test)]
                    crate::alloc_watch::taken_over(chunk.capacity());
                    FED.with(|fed| fed.set(fed.get() + chunk.len() as u64));
                    self.ended = chunk.is_empty();
                    self.chunk = chunk;
                    self.pos = 0;
                }
                _ => {
                    note(Stop::Gone);
                    return Err(io::Error::new(
                        io::ErrorKind::BrokenPipe,
                        "the YAML reader has gone",
                    ));
                }
            }
        }
        let n = out.len().min(self.chunk.len() - self.pos);
        out[..n].copy_from_slice(&self.chunk[self.pos..self.pos + n]);
        self.pos += n;
        Ok(n)
    }
}

/// Write with `f`, and send the text on once there is a chunk of it.
fn write<E: de::Error>(f: impl FnOnce(&mut Writer) -> Result<(), Refusal>) -> Result<(), E> {
    SINK.with(|cell| {
        let mut held = cell.borrow_mut();
        let Some(sink) = held.as_mut() else {
            return Err(E::custom(STOPPED));
        };
        if sink.stop.is_some() {
            return Err(E::custom(STOPPED));
        }
        if let Err(refusal) = f(&mut sink.w) {
            sink.stop = Some(Stop::Refused(refusal));
            return Err(E::custom(STOPPED));
        }
        if sink.w.out.len() >= CHUNK && sink.flush().is_err() {
            return Err(E::custom(STOPPED));
        }
        Ok(())
    })
}

/// Note why the parser is to stop, unless it has already stopped for another reason.
fn note(why: Stop) {
    SINK.with(|cell| {
        if let Some(sink) = cell.borrow_mut().as_mut() {
            sink.stop.get_or_insert(why);
        }
    });
}

/// Stop the parser, for `why`.
fn halt<E: de::Error>(why: Stop) -> E {
    note(why);
    E::custom(STOPPED)
}

// ---------------------------------------------------------------------------------------------
// The visitor
// ---------------------------------------------------------------------------------------------

/// A document, written as one line of JSON.
struct Doc;

impl<'de> serde::Deserialize<'de> for Doc {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        Node.deserialize(d).map(|()| Doc)
    }
}

/// A value, written as its tag says: serde-saphyr hands a node over as `[value, tag]` when it is
/// asked for one by the name `__yaml_tagged`, the value first.
struct Node;

impl<'de> DeserializeSeed<'de> for Node {
    type Value = ();

    fn deserialize<D: Deserializer<'de>>(self, d: D) -> Result<(), D::Error> {
        d.deserialize_newtype_struct("__yaml_tagged", Tagged)
    }
}

struct Tagged;

impl<'de> Visitor<'de> for Tagged {
    type Value = ();

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a YAML value and its tag")
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut node: A) -> Result<(), A::Error> {
        let Some(value) = node.next_element_seed(Bare)? else {
            return Ok(());
        };
        let tag: Option<String> = node.next_element()?;
        value.write(tag.as_deref() == Some(BINARY))
    }
}

/// A map key. Its tag is not asked for, as the wrapper that hands it over would no longer read it
/// as a key: a `!!binary` key is its base64 text.
struct Key;

impl<'de> DeserializeSeed<'de> for Key {
    type Value = ();

    fn deserialize<D: Deserializer<'de>>(self, d: D) -> Result<(), D::Error> {
        d.deserialize_any(Bare)?.write(false)
    }
}

/// A value without its tag: a list or a map is written as it is read, and a scalar is held until
/// its tag has been seen.
struct Bare;

/// A value [`Bare`] read.
enum Held {
    /// A list or a map, already written.
    Written,
    Null,
    Bool(bool),
    Signed(i64),
    Unsigned(u64),
    Float(f64),
    Text(String),
}

impl Held {
    /// Write the value, as bytes if it is tagged `!!binary`.
    fn write<E: de::Error>(self, binary: bool) -> Result<(), E> {
        match self {
            Held::Written => Ok(()),
            Held::Null => write(|w| {
                w.scalar(b"null");
                Ok(())
            }),
            Held::Bool(b) => write(|w| {
                w.scalar(if b { b"true" } else { b"false" });
                Ok(())
            }),
            Held::Signed(n) => write(|w| {
                w.int(n);
                Ok(())
            }),
            Held::Unsigned(n) => write(|w| {
                w.int(n);
                Ok(())
            }),
            Held::Float(x) => write(|w| {
                w.f64(x);
                Ok(())
            }),
            Held::Text(s) if binary => {
                // YAML lets base64 break over lines.
                let clean: Vec<u8> = s.bytes().filter(|b| !b.is_ascii_whitespace()).collect();
                let bytes = base64::engine::general_purpose::STANDARD
                    .decode(clean)
                    .map_err(|_| halt::<E>(Stop::NotBase64))?;
                write(|w| {
                    w.open_string();
                    w.hex(&bytes);
                    w.close_string()
                })
            }
            Held::Text(s) => write(|w| {
                w.string(&s);
                Ok(())
            }),
        }
    }
}

impl<'de> DeserializeSeed<'de> for Bare {
    type Value = Held;

    fn deserialize<D: Deserializer<'de>>(self, d: D) -> Result<Held, D::Error> {
        d.deserialize_any(Bare)
    }
}

impl<'de> Visitor<'de> for Bare {
    type Value = Held;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a YAML value")
    }

    fn visit_unit<E>(self) -> Result<Held, E> {
        Ok(Held::Null)
    }

    fn visit_none<E>(self) -> Result<Held, E> {
        Ok(Held::Null)
    }

    fn visit_bool<E>(self, b: bool) -> Result<Held, E> {
        Ok(Held::Bool(b))
    }

    fn visit_i64<E>(self, n: i64) -> Result<Held, E> {
        Ok(Held::Signed(n))
    }

    fn visit_u64<E>(self, n: u64) -> Result<Held, E> {
        Ok(Held::Unsigned(n))
    }

    fn visit_f64<E>(self, x: f64) -> Result<Held, E> {
        Ok(Held::Float(x))
    }

    fn visit_str<E>(self, s: &str) -> Result<Held, E> {
        Ok(Held::Text(s.to_owned()))
    }

    fn visit_string<E>(self, s: String) -> Result<Held, E> {
        Ok(Held::Text(s))
    }

    // The writer's depth check comes before anything is read inside: it bounds how deep the
    // visitor recurses, however the nesting was built (by aliases too).
    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Held, A::Error> {
        write(|w| w.open(false, None))?;
        while seq.next_element_seed(Node)?.is_some() {}
        write(Writer::close)?;
        Ok(Held::Written)
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Held, A::Error> {
        write(|w| w.open(true, None))?;
        while map.next_key_seed(Key)?.is_some() {
            map.next_value_seed(Node)?;
        }
        write(Writer::close)?;
        Ok(Held::Written)
    }
}

// ---------------------------------------------------------------------------------------------
// The parser's errors
// ---------------------------------------------------------------------------------------------

/// The fault a parser's error is.
fn fault(e: &Error) -> Fault {
    let mut e = e;
    while let Error::AliasError { error, .. } | Error::WithSnippet { error, .. } = e {
        e = error;
    }
    let at = place(e.location());
    match e {
        Error::Budget {
            breach: BudgetBreach::Depth { .. },
            ..
        } => deep(&at),
        Error::Budget { breach, .. } => Fault::TooLarge(format!(
            "this YAML is past what Lakeleto reads of one: {}{at}",
            breach_words(breach)
        )),
        Error::AliasReplayCounterOverflow { .. }
        | Error::AliasReplayLimitExceeded { .. }
        | Error::AliasExpansionLimitExceeded { .. }
        | Error::AliasReplayStackDepthExceeded { .. } => Fault::TooLarge(format!(
            "this YAML's aliases (`*name`) expand to more than Lakeleto reads{at}"
        )),
        Error::DuplicateMappingKey { key, .. } => Fault::Invalid(match key {
            Some(key) => format!("invalid YAML: a map has the key `{}` twice{at}", cap(key)),
            None => format!("invalid YAML: a map has a key twice{at}"),
        }),
        Error::TaggedScalarCannotDeserializeIntoString { .. } => Fault::Invalid(format!(
            "cannot read this YAML as rows: a value has a tag nothing reads, such as \
             `!!timestamp`{at}"
        )),
        Error::RecursiveReferencesRequireWeakTypes { .. } => Fault::Invalid(format!(
            "cannot read this YAML as rows: an alias is inside the value it names, which has no \
             end{at}"
        )),
        _ => Fault::Invalid(format!("invalid YAML: {}", cap(&e.to_string()))),
    }
}

/// A budget breach, in words.
fn breach_words(breach: &BudgetBreach) -> String {
    match breach {
        BudgetBreach::Aliases { .. } => "more aliases (`*name`) than it reads".into(),
        BudgetBreach::Anchors { .. } => "more anchors (`&name`) than it reads".into(),
        BudgetBreach::ScalarBytes { .. } => {
            "more text than it reads a file to (`--max-decompressed`)".into()
        }
        BudgetBreach::RecordedAnchorEvents { .. } | BudgetBreach::RecordedAnchorBytes { .. } => {
            "an anchored value (`&name`), aliases expanded, larger than it keeps".into()
        }
        other => cap(&format!("{other:?}")),
    }
}

/// Values nested past [`MAX_DEPTH`], in the words MessagePack's and CBOR's refusal has.
fn deep(at: &str) -> Fault {
    Fault::Invalid(format!(
        "cannot read this YAML as rows: values nest more than {MAX_DEPTH} deep{at}"
    ))
}

/// Where in the file, as a message ends with it: empty when not known.
fn place(at: Option<Location>) -> String {
    match at {
        Some(at) if at.line() > 0 => format!(" (line {}, column {})", at.line(), at.column()),
        _ => String::new(),
    }
}

/// `s`, cut short: the parser's messages can quote the file.
fn cap(s: &str) -> String {
    const MOST: usize = 200;
    match s.char_indices().nth(MOST) {
        Some((end, _)) => format!("{}…", &s[..end]),
        None => s.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use std::io::Read;
    use std::time::Duration;

    use serde_json::{json, Value};

    use super::*;
    use crate::error::EngineError;

    /// `yaml` as the JSON text it reads as, or the error the read ends with.
    fn json(yaml: &[u8]) -> Result<String, EngineError> {
        let verdict = Verdict::default();
        let mut out = String::new();
        text(Box::new(yaml), &verdict)
            .read_to_string(&mut out)
            .map_err(|e| verdict.or(e.into()))?;
        Ok(out)
    }

    /// Each line of `yaml`'s text, as JSON.
    fn values(yaml: &str) -> Vec<Value> {
        json(yaml.as_bytes())
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect()
    }

    /// The message of the `Query` error `yaml` is refused with.
    fn refused(yaml: &str) -> String {
        match json(yaml.as_bytes()) {
            Err(EngineError::Query(m)) => m,
            other => panic!("{yaml:?} read as {other:?}"),
        }
    }

    #[test]
    fn text_is_a_line_of_json_per_document() {
        assert_eq!(
            json(b"a: 1\nb: [x, 2.5, true, ~]\nc: {}\n").unwrap(),
            "{\"a\":1,\"b\":[\"x\",2.5,true,null],\"c\":{}}\n"
        );
        assert_eq!(json(b"hello\n").unwrap(), "\"hello\"\n");
        assert_eq!(json(b"").unwrap(), "");
        assert_eq!(json(b"# only a comment\n").unwrap(), "");
    }

    #[test]
    fn the_dialect_is_yaml_1_2_core_and_keeps_what_text_holds() {
        let kinds = include_str!("../../tests/data/serialized/kinds.yaml");
        assert_eq!(
            values(kinds),
            [json!({
                "plain": "text with no quotes",
                "norway": "NO",
                "yes_word": "yes",
                "octal_like": 15,
                "leading_zero": "017",
                "hex": 31,
                "float_exp": 6.02e23,
                "not_a_number": null,
                "infinity": null,
                "tilde": null,
                "empty": null,
                "date_like": "2024-02-29",
                "time_like": "2024-02-29T23:59:60Z",
                "binary": "00ff6162",
                "quoted": "a \"quoted\" line\n",
                "literal": "first line\nsecond line\n",
                "folded": "one sentence\n",
                "anchor": [1, 2, 3],
                "alias": [1, 2, 3],
                "merged": {"inherited": 1, "own": 2},
                "1": "integer key",
            })]
        );
        assert_eq!(
            values("a: True\nb: FALSE\nc: off\nd: 1_000\ne: -017\nf: 0X1F\ng: 1e999\n"),
            [
                json!({"a": true, "b": false, "c": "off", "d": "1_000", "e": "-017", "f": "0X1F",
                    "g": null})
            ]
        );
    }

    #[test]
    fn tags_are_dropped_but_binary_is_hex_whichever_way_it_is_written() {
        let yaml = "r: !Ref x\ni: !If [a, b]\ns: !Sub {a: 1}\nk: !!binary |\n  AP9h\n  Yg==\n\
                    e: !!binary ''\nt: !!str 12\n";
        assert_eq!(
            values(yaml),
            [
                json!({"r": "x", "i": ["a", "b"], "s": {"a": 1}, "k": "00ff6162", "e": "",
                    "t": "12"})
            ]
        );
    }

    #[test]
    fn merge_keys_give_way_to_a_maps_own() {
        let yaml = "base: &b {a: 1, c: 3}\nx: {<<: *b, a: 9}\ny:\n  a: 9\n  <<: *b\n\
                    z: {<<: [{p: 1}, {p: 2, q: 2}]}\n";
        let got = values(yaml);
        assert_eq!(got[0]["x"], json!({"a": 9, "c": 3}));
        assert_eq!(got[0]["y"], json!({"a": 9, "c": 3}));
        // The first map merged wins over a later one, as the merge key's spec has it.
        assert_eq!(got[0]["z"], json!({"p": 1, "q": 2}));
    }

    #[test]
    fn keys_that_are_not_text_are_their_json_text() {
        assert_eq!(
            json(b"1: one\n-2: two\nfalse: f\n~: n\n1.5: h\n").unwrap(),
            "{\"1\":\"one\",\"-2\":\"two\",\"false\":\"f\",\"null\":\"n\",\"1.5\":\"h\"}\n"
        );
    }

    #[test]
    fn a_stream_is_a_row_per_document_and_an_empty_one_is_none() {
        assert_eq!(
            values("a: 1\n---\n~\n---\nb: 2\n--- !!binary AP8=\n...\n"),
            [json!({"a": 1}), json!({"b": 2}), json!("00ff")]
        );
    }

    #[test]
    fn what_has_no_json_is_refused_saying_what_and_where() {
        let complex = refused("a: 1\n? [a, b]\n: unused\n");
        assert!(complex.contains("a map key is a list"), "{complex}");
        assert!(complex.contains("(line 2,"), "{complex}");
        let map_key = refused("? {a: 1}\n: x\n");
        assert!(map_key.contains("a map key is a map"), "{map_key}");
        let twice = refused("a: 1\nb: 2\na: 3\n");
        assert!(
            twice.contains("the key `a` twice (line 3, column 1)"),
            "{twice}"
        );
        let stamp = refused("t: !!timestamp 2024-02-29\n");
        assert!(stamp.contains("`!!timestamp`"), "{stamp}");
        let recursive = refused("a: &x [*x]\n");
        assert!(
            recursive.contains("inside the value it names"),
            "{recursive}"
        );
        let binary = refused("b: !!binary \"@@@\"\n");
        assert!(binary.contains("not base64"), "{binary}");
        let syntax = refused("a: [1, 2\nb: 3\n");
        assert!(syntax.starts_with("invalid YAML: "), "{syntax}");
        assert!(syntax.contains("line"), "{syntax}");
        // Text written before the fault does not make the read pass: the first error ends it.
        let later = refused("a: 1\n---\nb: [1\n---\nc: 3\n");
        assert!(later.starts_with("invalid YAML"), "{later}");
    }

    #[test]
    fn messages_quote_the_file_only_so_far() {
        let key = "k".repeat(5_000);
        let message = refused(&format!("? {key}\n: 1\n? {key}\n: 2\n"));
        assert!(message.len() < 600, "{} bytes", message.len());
    }

    #[test]
    fn nesting_is_refused_past_the_writers_depth_however_it_is_built() {
        let deepest = format!("{}{}", "[".repeat(MAX_DEPTH), "]".repeat(MAX_DEPTH));
        assert_eq!(json(deepest.as_bytes()).unwrap(), format!("{deepest}\n"));
        let past = format!("{}{}", "[".repeat(MAX_DEPTH + 1), "]".repeat(MAX_DEPTH + 1));
        let deep = format!("values nest more than {MAX_DEPTH} deep");
        assert!(refused(&past).contains(&deep), "{}", refused(&past));
        let block = format!("{}x\n", "- ".repeat(MAX_DEPTH + 1));
        assert!(refused(&block).contains(&deep), "{}", refused(&block));

        // Far past it, in each way nesting is written: none of them overflows the thread.
        let flow = "[".repeat(100_000);
        assert!(json(flow.as_bytes()).is_err());
        let block = format!("{}x\n", "- ".repeat(100_000));
        assert!(json(block.as_bytes()).is_err());
        let maps = format!("{}x\n", "a: ".repeat(10_000));
        assert!(json(maps.as_bytes()).is_err());
        // Each anchor one level deeper than the last, so its alias carries the depth with it.
        let mut chain = String::from("l0: &l0 [x]\n");
        for i in 1..=200 {
            chain.push_str(&format!("l{i}: &l{i} [*l{}]\n", i - 1));
        }
        let message = refused(&chain);
        assert!(message.contains(&deep), "{message}");
    }

    /// Ten aliases of ten aliases, nine times over: a billion `lol`s from a page of text.
    fn laughs() -> String {
        let mut yaml = String::from("a: &a [lol, lol, lol, lol, lol, lol, lol, lol, lol, lol]\n");
        for (prev, name) in ('a'..='h').zip('b'..='i') {
            let aliases = vec![format!("*{prev}"); 10].join(", ");
            yaml.push_str(&format!("{name}: &{name} [{aliases}]\n"));
        }
        yaml
    }

    #[test]
    fn aliases_expand_only_so_far() {
        let verdict = Verdict::default();
        let laughs = laughs();
        let mut yaml = Yaml::start(Box::new(laughs.as_bytes()), &verdict);
        let (read, peak) = crate::alloc_watch::peak(|| io::copy(&mut yaml, &mut io::sink()));
        let err = verdict.or(read.unwrap_err().into());
        assert!(matches!(err, EngineError::TooLarge(_)), "{err}");
        assert!(err.to_string().contains("alias"), "{err}");
        assert!(peak < 1 << 20, "the reader held {peak} bytes");
        let worker = yaml.worker_peak.expect("the thread's peak");
        assert!(worker < 32 << 20, "the parser's thread held {worker} bytes");
    }

    #[test]
    fn a_long_value_aliased_many_times_is_refused_by_the_text_it_makes() {
        // Each alias is two bytes of input and a mebibyte of text: past the floor long before
        // the parser's own alias budgets are.
        let mut yaml = format!("a: &a {}\n", "x".repeat(1 << 20));
        for i in 0..200 {
            yaml.push_str(&format!("k{i}: *a\n"));
        }
        let err = json(yaml.as_bytes()).unwrap_err();
        assert!(matches!(err, EngineError::TooLarge(_)), "{err}");
        assert!(
            err.to_string()
                .contains(&format!("{RATIO} times a file's size")),
            "{err}"
        );
        // The same aliases over a value that is short read: the floor leaves room for them.
        let mut yaml = String::from("a: &a [1, 2, 3]\n");
        for i in 0..1_000 {
            yaml.push_str(&format!("k{i}: *a\n"));
        }
        assert_eq!(values(&yaml)[0]["k999"], json!([1, 2, 3]));
    }

    /// One document of `rows` rows, under `data`.
    fn big(rows: usize) -> String {
        let mut yaml = String::from("meta: {rows: many}\ndata:\n");
        for i in 0..rows {
            yaml.push_str(&format!(
                "- id: {i}\n  city: Oslo\n  country: NO\n  score: {}.5\n  tags: [a, b]\n",
                i % 100
            ));
        }
        yaml
    }

    #[test]
    fn a_big_document_is_read_as_a_stream() {
        let input = big(200_000);
        let verdict = Verdict::default();
        let mut yaml = Yaml::start(Box::new(input.as_bytes()), &verdict);
        let mut text = Vec::new();
        let (read, peak) = crate::alloc_watch::peak(|| {
            let mut counted = 0usize;
            let mut buf = [0u8; 8192];
            loop {
                let n = yaml.read(&mut buf)?;
                if n == 0 {
                    return Ok::<_, io::Error>(counted);
                }
                if text.len() < 200 {
                    text.extend_from_slice(&buf[..n.min(200)]);
                }
                counted += n;
            }
        });
        let total = read.unwrap();
        assert!(total > input.len() / 2, "{total} bytes of text");
        assert!(text.starts_with(b"{\"meta\":{\"rows\":\"many\"},\"data\":[{\"id\":0,"));
        assert!(peak < 1 << 20, "the reader held {peak} bytes");
        let worker = yaml.worker_peak.expect("the thread's peak");
        assert!(worker < 1 << 20, "the parser's thread held {worker} bytes");
    }

    /// A read that gives some YAML, then fails as a connection does.
    struct Failing {
        given: bool,
    }

    impl Read for Failing {
        fn read(&mut self, _: &mut [u8]) -> io::Result<usize> {
            unreachable!("read through BufRead")
        }
    }

    impl BufRead for Failing {
        fn fill_buf(&mut self) -> io::Result<&[u8]> {
            if self.given {
                Err(io::Error::new(
                    io::ErrorKind::ConnectionReset,
                    "the far end hung up",
                ))
            } else {
                Ok(b"a: 1\n---\nb: 2\n---\nc: ")
            }
        }

        fn consume(&mut self, _: usize) {
            self.given = true;
        }
    }

    #[test]
    fn an_error_reading_underneath_is_the_reads_not_the_yamls() {
        let verdict = Verdict::default();
        let mut out = String::new();
        let mut text = text(Box::new(Failing { given: false }), &verdict);
        let err = text.read_to_string(&mut out).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::ConnectionReset);
        assert_eq!(err.to_string(), "the far end hung up");
        let sentinel = verdict.or(EngineError::Query("not the YAML's".into()));
        assert!(matches!(sentinel, EngineError::Query(m) if m == "not the YAML's"));
        // Read again, it fails again rather than reading past it.
        assert_eq!(
            text.read(&mut [0u8; 16]).unwrap_err().kind(),
            io::ErrorKind::ConnectionReset
        );
    }

    #[test]
    fn a_reader_dropped_early_lets_its_thread_go() {
        let (done, finished) = mpsc::channel();
        std::thread::spawn(move || {
            let input = big(20_000);
            let verdict = Verdict::default();
            // Dropped after its first buffer, as a first window or a row limit does.
            let mut text = text(Box::new(input.as_bytes()), &verdict);
            assert!(!text.fill_buf().unwrap().is_empty());
            drop(text);
            // Dropped before it is read at all.
            drop(super::text(Box::new(input.as_bytes()), &verdict));
            // Dropped partway, through a `take` as a ranged open does.
            let mut part = String::new();
            super::text(Box::new(input.as_bytes()), &verdict)
                .take(100_000)
                .read_to_string(&mut part)
                .unwrap();
            assert_eq!(part.len(), 100_000);
            done.send(()).unwrap();
        });
        finished
            .recv_timeout(Duration::from_secs(60))
            .expect("every reader let its thread go");
    }
}
