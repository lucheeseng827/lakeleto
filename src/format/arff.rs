//! Weka's ARFF (`.arff`): a header that declares each column and its type, then its rows, comma
//! separated — how many machine-learning datasets ship, the UCI repository's among them.
//!
//! The header is the schema, so nothing is inferred and a read of the first rows reads only them:
//! - `numeric` and `real` are `Float64`, `integer` is `Int64`;
//! - a nominal attribute (`{a,b,c}`) and `string` are text, as written: nominal values that look
//!   like numbers (`{-1,1}`) stay the labels they are;
//! - `date` in ARFF's default form (`yyyy-MM-dd'T'HH:mm:ss`) is a `Timestamp`; a date declared in
//!   another form is its text;
//! - a `relational` attribute is refused.
//!
//! A row is dense (`a,'b c',?`) or sparse (`{0 a, 3 'b c'}`, every value left out being zero, or a
//! nominal attribute's first label), its values quoted with `'` or `"` and `?` missing. `%` starts a
//! comment line, and a dense row's instance weight (`…,{0.5}`) is dropped. Bytes that are not UTF-8
//! are read as Latin-1.

use std::fs::File;
use std::io::{BufRead, BufReader, Cursor, Read};
use std::sync::Arc;

use arrow_array::builder::{
    ArrayBuilder, Float64Builder, Int64Builder, StringBuilder, TimestampMillisecondBuilder,
};
use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};

use super::{batch_size_for, FileSchema, FormatReader, Input, Pass, ReadOptions, SqlSupport};
use crate::context::RequestContext;
use crate::error::{EngineError, Result};
use crate::source::{Codec, Format};

/// The ARFF reader — see the module docs.
pub(crate) struct Arff;

pub(crate) static ARFF: Arff = Arff;

/// The most columns a header may declare: a header is read whole before any row.
const MAX_ATTRIBUTES: usize = 100_000;

/// The most bytes of one line: a header or a row longer than this is not an ARFF file.
const MAX_LINE: usize = 64 * 1024 * 1024;

/// ARFF's default date format, the one read as a timestamp.
const DEFAULT_DATE: &str = "yyyy-MM-dd'T'HH:mm:ss";

impl FormatReader for Arff {
    fn format(&self) -> Format {
        Format::Arff
    }

    fn extensions(&self) -> &'static [&'static str] {
        &["arff"]
    }

    /// DataFusion has no ARFF reader: a pass through this one per query.
    fn sql(&self, _codec: Option<Codec>) -> SqlSupport {
        SqlSupport::Streamed(pass)
    }

    fn streams_objects(&self) -> bool {
        true
    }

    fn compressible(&self) -> bool {
        true
    }

    fn schema(&self, input: Input<'_>, _opts: &ReadOptions<'_>) -> Result<FileSchema> {
        let mut lines = Lines::open(input)?;
        let header = Header::read(&mut lines, &name(input))?;
        Ok(FileSchema {
            schema: header.schema(),
            records_path: None,
            read_as: None,
        })
    }

    fn read(
        &self,
        ctx: &RequestContext,
        input: Input<'_>,
        opts: &ReadOptions<'_>,
        row_limit: Option<usize>,
    ) -> Result<(SchemaRef, Vec<RecordBatch>)> {
        let mut lines = Lines::open(input)?;
        let header = Header::read(&mut lines, &name(input))?;
        let schema = header.schema();
        let mut out = Vec::new();
        let mut rows = 0usize;
        let size = batch_size_for(opts, row_limit);
        rows_of(&header, &mut lines, size, &mut |batch| {
            if ctx.check().is_err() {
                return false;
            }
            rows += batch.num_rows();
            out.push(batch);
            row_limit.is_none_or(|n| rows < n)
        })?;
        ctx.check()?;
        Ok((schema, out))
    }
}

/// SQL's pass over an ARFF file: every row, decoded as its header declares.
fn pass(
    input: Input<'_>,
    opts: &ReadOptions<'_>,
    _schema: &SchemaRef,
    each: &mut dyn FnMut(RecordBatch) -> bool,
) -> Result<Pass> {
    let mut lines = Lines::open(input)?;
    let header = Header::read(&mut lines, &name(input))?;
    rows_of(&header, &mut lines, opts.batch_size, each)?;
    Ok(Pass::Done)
}

/// What a message calls `input`.
fn name(input: Input<'_>) -> String {
    match input {
        Input::File(path) => path.display().to_string(),
        Input::Bytes(_) => "the ARFF data".to_string(),
        Input::Object(object) => object.uri().to_string(),
    }
}

/// An input's lines, numbered, as text.
struct Lines<'a> {
    reader: Box<dyn BufRead + Send + 'a>,
    number: usize,
    buf: Vec<u8>,
}

impl<'a> Lines<'a> {
    fn open(input: Input<'a>) -> Result<Lines<'a>> {
        let reader: Box<dyn BufRead + Send + 'a> = match input {
            Input::File(path) => Box::new(BufReader::new(File::open(path)?)),
            Input::Bytes(bytes) => Box::new(Cursor::new(bytes)),
            Input::Object(object) => object.open(None)?,
        };
        Ok(Lines {
            reader,
            number: 0,
            buf: Vec::new(),
        })
    }

    /// The next line, without its line ending: `None` at the end.
    fn next(&mut self) -> Result<Option<String>> {
        self.buf.clear();
        let n = (&mut self.reader)
            .take(MAX_LINE as u64 + 1)
            .read_until(b'\n', &mut self.buf)?;
        if n == 0 {
            return Ok(None);
        }
        self.number += 1;
        if self.buf.len() > MAX_LINE {
            return Err(self.error(format!("is longer than {MAX_LINE} bytes")));
        }
        while matches!(self.buf.last(), Some(b'\n' | b'\r')) {
            self.buf.pop();
        }
        if self.number == 1 && self.buf.starts_with(b"\xEF\xBB\xBF") {
            self.buf.drain(..3);
        }
        Ok(Some(match std::str::from_utf8(&self.buf) {
            Ok(text) => text.to_string(),
            // Latin-1: each byte is the code point of its value.
            Err(_) => self.buf.iter().map(|&b| char::from(b)).collect(),
        }))
    }

    fn error(&self, what: impl std::fmt::Display) -> EngineError {
        EngineError::UnsupportedFormat {
            detail: format!("ARFF line {} {what}", self.number),
        }
    }
}

/// An attribute's type, as the reader keeps its values.
#[derive(Debug, Clone, PartialEq)]
enum Kind {
    Real,
    Integer,
    Text,
    /// A nominal attribute's labels: the first is a sparse row's value where one is left out.
    Nominal(Vec<String>),
    /// A date in ARFF's default form.
    Date,
}

#[derive(Debug)]
struct Attribute {
    name: String,
    kind: Kind,
}

/// A file's header: its attributes, in order.
#[derive(Debug)]
struct Header {
    attributes: Vec<Attribute>,
}

impl Header {
    /// The header, read up to and including `@data`.
    fn read(lines: &mut Lines<'_>, shown: &str) -> Result<Header> {
        let mut attributes: Vec<Attribute> = Vec::new();
        let mut seen_relation = false;
        loop {
            let Some(line) = lines.next()? else {
                return Err(EngineError::UnsupportedFormat {
                    detail: if seen_relation || !attributes.is_empty() {
                        format!("{shown} is an ARFF file with no @data section")
                    } else {
                        format!("{shown} is not an ARFF file: it has no @relation or @attribute")
                    },
                });
            };
            let text = line.trim();
            if text.is_empty() || text.starts_with('%') {
                continue;
            }
            let (keyword, rest) = split_keyword(text);
            match keyword.to_ascii_lowercase().as_str() {
                "@relation" => seen_relation = true,
                "@attribute" => {
                    if attributes.len() >= MAX_ATTRIBUTES {
                        return Err(
                            lines.error(format!("declares more than {MAX_ATTRIBUTES} attributes"))
                        );
                    }
                    let (name, kind) = attribute(rest).map_err(|why| lines.error(why))?;
                    attributes.push(Attribute { name, kind });
                }
                "@data" => {
                    if attributes.is_empty() {
                        return Err(lines.error("starts @data before any @attribute"));
                    }
                    dedupe(&mut attributes);
                    return Ok(Header { attributes });
                }
                _ if !seen_relation && attributes.is_empty() => {
                    return Err(EngineError::UnsupportedFormat {
                        detail: format!(
                            "{shown} is not an ARFF file: its first line is not @relation, \
                             @attribute or a % comment"
                        ),
                    });
                }
                other => return Err(lines.error(format!("is `{other}`, not an ARFF declaration"))),
            }
        }
    }

    fn schema(&self) -> SchemaRef {
        Arc::new(Schema::new(
            self.attributes
                .iter()
                .map(|a| {
                    let data_type = match a.kind {
                        Kind::Real => DataType::Float64,
                        Kind::Integer => DataType::Int64,
                        Kind::Text | Kind::Nominal(_) => DataType::Utf8,
                        Kind::Date => DataType::Timestamp(TimeUnit::Millisecond, None),
                    };
                    Field::new(&a.name, data_type, true)
                })
                .collect::<Vec<_>>(),
        ))
    }
}

/// Two attributes of one name are given `_2`, `_3`…: a schema's names are one each.
fn dedupe(attributes: &mut [Attribute]) {
    let mut seen = std::collections::HashSet::new();
    for a in attributes.iter_mut() {
        if !seen.insert(a.name.clone()) {
            let mut n = 2;
            while !seen.insert(format!("{}_{n}", a.name)) {
                n += 1;
            }
            a.name = format!("{}_{n}", a.name);
        }
    }
}

/// `@keyword rest`: the keyword and what follows it.
fn split_keyword(text: &str) -> (&str, &str) {
    match text.find(char::is_whitespace) {
        Some(at) => (&text[..at], text[at..].trim_start()),
        None => (text, ""),
    }
}

/// An `@attribute` declaration's name and kind.
fn attribute(rest: &str) -> std::result::Result<(String, Kind), String> {
    let (name, after) = token(rest).ok_or("declares an attribute with no name")?;
    let spec = after.trim();
    if let Some(inner) = spec.strip_prefix('{') {
        let inner = inner
            .trim_end()
            .strip_suffix('}')
            .ok_or("declares a nominal attribute with no closing `}`")?;
        let labels = values(inner)?
            .into_iter()
            .map(|v| v.unwrap_or_default())
            .collect();
        return Ok((name, Kind::Nominal(labels)));
    }
    let (word, format) = split_keyword(spec);
    let kind = match word.to_ascii_lowercase().as_str() {
        "numeric" | "real" => Kind::Real,
        "integer" => Kind::Integer,
        "string" => Kind::Text,
        "date" => {
            let format = token(format).map(|(f, _)| f);
            match format.as_deref() {
                None | Some(DEFAULT_DATE) => Kind::Date,
                // Read as written: a date format of Java's is not translated here.
                Some(_) => Kind::Text,
            }
        }
        "relational" => {
            return Err(format!(
                "declares `{name}` relational, which Lakeleto does not read"
            ))
        }
        "" => return Err(format!("declares `{name}` with no type")),
        other => return Err(format!("declares `{name}` as `{other}`, no ARFF type")),
    };
    Ok((name, kind))
}

/// The first token of `s`, quoted with `'` or `"` or ending at whitespace, unescaped, and what
/// follows it.
fn token(s: &str) -> Option<(String, &str)> {
    let s = s.trim_start();
    let mut chars = s.char_indices();
    let (_, first) = chars.next()?;
    if first == '\'' || first == '"' {
        let mut out = String::new();
        let mut escaped = false;
        for (i, c) in chars {
            match (escaped, c) {
                (true, c) => {
                    out.push(unescape(c));
                    escaped = false;
                }
                (false, '\\') => escaped = true,
                (false, c) if c == first => return Some((out, &s[i + c.len_utf8()..])),
                (false, c) => out.push(c),
            }
        }
        return None;
    }
    let end = s.find(char::is_whitespace).unwrap_or(s.len());
    Some((s[..end].to_string(), &s[end..]))
}

fn unescape(c: char) -> char {
    match c {
        'n' => '\n',
        't' => '\t',
        'r' => '\r',
        other => other,
    }
}

/// The comma-separated values of `s`, each `None` for `?` and unquoted and trimmed otherwise.
fn values(s: &str) -> std::result::Result<Vec<Option<String>>, String> {
    let mut out = Vec::new();
    let mut chars = s.chars().peekable();
    loop {
        while chars.peek().is_some_and(|c| c.is_whitespace()) {
            chars.next();
        }
        let value = match chars.peek() {
            Some(&q) if q == '\'' || q == '"' => {
                chars.next();
                let mut v = String::new();
                let mut closed = false;
                while let Some(c) = chars.next() {
                    match c {
                        '\\' => v.push(unescape(chars.next().ok_or("ends inside a quote")?)),
                        c if c == q => {
                            closed = true;
                            break;
                        }
                        c => v.push(c),
                    }
                }
                if !closed {
                    return Err("has a quote with no end".to_string());
                }
                while chars.peek().is_some_and(|c| c.is_whitespace()) {
                    chars.next();
                }
                Some(v)
            }
            _ => {
                let mut v = String::new();
                while let Some(&c) = chars.peek() {
                    if c == ',' {
                        break;
                    }
                    v.push(c);
                    chars.next();
                }
                let v = v.trim();
                (v != "?").then(|| v.to_string())
            }
        };
        out.push(value);
        match chars.next() {
            Some(',') => continue,
            None => return Ok(out),
            Some(c) => return Err(format!("has `{c}` after a quoted value, not a comma")),
        }
    }
}

/// Every row after the header, decoded into batches of `size` rows, each handed to `each` until
/// it returns `false`.
fn rows_of(
    header: &Header,
    lines: &mut Lines<'_>,
    size: usize,
    each: &mut dyn FnMut(RecordBatch) -> bool,
) -> Result<()> {
    let schema = header.schema();
    let mut columns = Columns::new(header, size);
    while let Some(line) = lines.next()? {
        let text = line.trim();
        if text.is_empty() || text.starts_with('%') {
            continue;
        }
        let row = row(header, text).map_err(|why| lines.error(why))?;
        columns.push(header, row).map_err(|why| lines.error(why))?;
        if columns.len >= size && !each(columns.finish(&schema)?) {
            return Ok(());
        }
    }
    if columns.len > 0 {
        each(columns.finish(&schema)?);
    }
    Ok(())
}

/// One row's values, in attribute order.
fn row(header: &Header, text: &str) -> std::result::Result<Vec<Option<String>>, String> {
    let n = header.attributes.len();
    if let Some(inner) = text.strip_prefix('{') {
        // Sparse: `index value` pairs; a value left out is zero, or a nominal's first label.
        let inner = inner
            .trim_end()
            .strip_suffix('}')
            .ok_or("is a sparse row with no closing `}`")?;
        let mut out: Vec<Option<String>> = header
            .attributes
            .iter()
            .map(|a| match &a.kind {
                Kind::Nominal(labels) => labels.first().cloned(),
                Kind::Real | Kind::Integer => Some("0".to_string()),
                Kind::Text | Kind::Date => None,
            })
            .collect();
        for pair in split_pairs(inner) {
            let (index, value) = token(pair).ok_or("has an empty sparse entry")?;
            let index: usize = index
                .parse()
                .map_err(|_| format!("has `{index}` where a sparse entry's index goes"))?;
            if index >= n {
                return Err(format!("names attribute {index}, and there are {n}"));
            }
            out[index] = values(value)?
                .into_iter()
                .next()
                .ok_or("has a sparse entry with no value")?;
        }
        return Ok(out);
    }
    let mut out = values(text)?;
    // A dense row's instance weight, `{w}` after its values.
    if out.len() == n + 1 && out[n].as_deref().is_some_and(|w| w.starts_with('{')) {
        out.pop();
    }
    if out.len() != n {
        return Err(format!(
            "has {} values, and the header declares {n}",
            out.len()
        ));
    }
    Ok(out)
}

/// A sparse row's `index value` entries, split on commas outside quotes.
fn split_pairs(s: &str) -> Vec<&str> {
    let mut out = Vec::new();
    let (mut start, mut quote, mut escaped) = (0, None, false);
    for (i, c) in s.char_indices() {
        match (quote, c) {
            _ if escaped => escaped = false,
            (Some(_), '\\') => escaped = true,
            (Some(q), c) if c == q => quote = None,
            (None, '\'' | '"') => quote = Some(c),
            (None, ',') => {
                out.push(&s[start..i]);
                start = i + 1;
            }
            _ => {}
        }
    }
    if !s[start..].trim().is_empty() {
        out.push(&s[start..]);
    }
    out
}

/// The builders a batch is decoded into.
struct Columns {
    builders: Vec<Builder>,
    len: usize,
}

enum Builder {
    Real(Float64Builder),
    Integer(Int64Builder),
    Text(StringBuilder),
    Date(TimestampMillisecondBuilder),
}

impl Columns {
    fn new(header: &Header, size: usize) -> Columns {
        Columns {
            builders: header
                .attributes
                .iter()
                .map(|a| match a.kind {
                    Kind::Real => Builder::Real(Float64Builder::with_capacity(size)),
                    Kind::Integer => Builder::Integer(Int64Builder::with_capacity(size)),
                    Kind::Text | Kind::Nominal(_) => Builder::Text(StringBuilder::new()),
                    Kind::Date => Builder::Date(TimestampMillisecondBuilder::with_capacity(size)),
                })
                .collect(),
            len: 0,
        }
    }

    fn push(
        &mut self,
        header: &Header,
        row: Vec<Option<String>>,
    ) -> std::result::Result<(), String> {
        for ((builder, value), attribute) in
            self.builders.iter_mut().zip(row).zip(&header.attributes)
        {
            let bad = |v: &str| {
                format!(
                    "has `{v}` for `{}`, which is {}",
                    attribute.name,
                    kind_name(&attribute.kind)
                )
            };
            match (builder, value) {
                (Builder::Real(b), None) => b.append_null(),
                (Builder::Integer(b), None) => b.append_null(),
                (Builder::Text(b), None) => b.append_null(),
                (Builder::Date(b), None) => b.append_null(),
                (Builder::Real(b), Some(v)) => {
                    b.append_value(v.trim().parse::<f64>().map_err(|_| bad(&v))?)
                }
                (Builder::Integer(b), Some(v)) => {
                    b.append_value(integer(v.trim()).ok_or_else(|| bad(&v))?)
                }
                (Builder::Text(b), Some(v)) => b.append_value(v),
                (Builder::Date(b), Some(v)) => b.append_value(
                    arrow_cast::parse::string_to_timestamp_nanos(v.trim())
                        .map_err(|_| bad(&v))?
                        .div_euclid(1_000_000),
                ),
            }
        }
        self.len += 1;
        Ok(())
    }

    fn finish(&mut self, schema: &SchemaRef) -> Result<RecordBatch> {
        let arrays: Vec<ArrayRef> = self
            .builders
            .iter_mut()
            .map(|b| match b {
                Builder::Real(b) => b.finish_any(),
                Builder::Integer(b) => b.finish_any(),
                Builder::Text(b) => b.finish_any(),
                Builder::Date(b) => b.finish_any(),
            })
            .collect();
        self.len = 0;
        RecordBatch::try_new(schema.clone(), arrays).map_err(EngineError::arrow)
    }
}

trait FinishAny {
    fn finish_any(&mut self) -> ArrayRef;
}

impl<T: ArrayBuilder> FinishAny for T {
    fn finish_any(&mut self) -> ArrayRef {
        ArrayBuilder::finish(self)
    }
}

/// An `integer` attribute's value: an integer, or a number with no fraction (`3.0`).
fn integer(v: &str) -> Option<i64> {
    v.parse::<i64>().ok().or_else(|| {
        let f = v.parse::<f64>().ok()?;
        (f.fract() == 0.0 && f.abs() < 9.0e15).then_some(f as i64)
    })
}

fn kind_name(kind: &Kind) -> &'static str {
    match kind {
        Kind::Real => "numeric",
        Kind::Integer => "integer",
        Kind::Text | Kind::Nominal(_) => "text",
        Kind::Date => "a date",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{Array, Float64Array, Int64Array, StringArray, TimestampMillisecondArray};

    fn opts() -> ReadOptions<'static> {
        ReadOptions {
            batch_size: 2,
            csv_infer_rows: 100,
            json_path: None,
        }
    }

    fn read(text: &str) -> (SchemaRef, Vec<RecordBatch>) {
        ARFF.read(
            &RequestContext::detached(),
            Input::Bytes(text.as_bytes()),
            &opts(),
            None,
        )
        .unwrap()
    }

    fn col<T: 'static>(batches: &[RecordBatch], i: usize) -> Vec<&T> {
        batches
            .iter()
            .map(|b| b.column(i).as_any().downcast_ref::<T>().unwrap())
            .collect()
    }

    const PHISHING: &str = "@relation phishing\n\n\
        @attribute having_IP_Address  { -1,1 }\n\
        @attribute URL_Length   { 1,0,-1 }\n\
        @attribute Result  { -1,1 }\n\n\n\
        @data\n\
        -1,1,-1\n\
        1,1,-1\n\
        1,0,-1\n";

    /// The UCI phishing dataset's shape: nominal labels that look like numbers stay labels, and
    /// every row is read, in batches.
    #[test]
    fn nominal_attributes_read_as_their_labels() {
        let (schema, batches) = read(PHISHING);
        let names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
        assert_eq!(names, ["having_IP_Address", "URL_Length", "Result"]);
        assert!(schema
            .fields()
            .iter()
            .all(|f| f.data_type() == &DataType::Utf8));
        assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 3);
        let first = col::<StringArray>(&batches, 1);
        assert_eq!(first[0].value(0), "1");
        assert_eq!(first[1].value(0), "0");
    }

    /// Each type is read as its column type; quotes, `?`, comments, weights and sparse rows read
    /// as Weka writes them.
    #[test]
    fn every_type_and_row_shape_reads_as_declared() {
        let text = "% a comment\n\
            @RELATION 'weather data'\n\
            @ATTRIBUTE 'out look' {sunny, 'over cast', rainy}\n\
            @attribute temp REAL\n\
            @attribute days integer\n\
            @attribute note string\n\
            @attribute seen date\n\
            @attribute seen2 date \"dd-MM-yyyy\"\n\
            @data\n\
            sunny, 85.5, 3, 'it\\'s hot', 2026-01-02T03:04:05, 02-01-2026\n\
            % between rows\n\
            'over cast',?,4.0,\"x, y\",?,?\n\
            rainy,1,2,z,2026-01-02T00:00:00,x,{0.5}\n\
            {1 7.5, 3 'sparse'}\n";
        let (schema, batches) = read(text);
        assert_eq!(schema.field(0).name(), "out look");
        assert_eq!(schema.field(1).data_type(), &DataType::Float64);
        assert_eq!(schema.field(2).data_type(), &DataType::Int64);
        assert_eq!(
            schema.field(4).data_type(),
            &DataType::Timestamp(TimeUnit::Millisecond, None)
        );
        assert_eq!(schema.field(5).data_type(), &DataType::Utf8);
        let all = arrow_select::concat::concat_batches(&schema, &batches).unwrap();
        assert_eq!(all.num_rows(), 4);
        let look = all
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(look.value(1), "over cast");
        assert_eq!(
            look.value(3),
            "sunny",
            "a nominal left out of a sparse row is its first label"
        );
        let temp = all
            .column(1)
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        assert_eq!(temp.value(0), 85.5);
        assert!(temp.is_null(1));
        assert_eq!(temp.value(3), 7.5);
        let days = all.column(2).as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!((days.value(1), days.value(3)), (4, 0));
        let note = all
            .column(3)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(
            (note.value(0), note.value(1), note.value(3)),
            ("it's hot", "x, y", "sparse")
        );
        let seen = all
            .column(4)
            .as_any()
            .downcast_ref::<TimestampMillisecondArray>()
            .unwrap();
        assert_eq!(seen.value(0), 1_767_323_045_000);
        assert!(seen.is_null(1));
    }

    /// A read of the first rows stops there; the schema is the header's alone.
    #[test]
    fn a_limited_read_takes_only_its_rows() {
        let (_, batches) = ARFF
            .read(
                &RequestContext::detached(),
                Input::Bytes(PHISHING.as_bytes()),
                &opts(),
                Some(1),
            )
            .unwrap();
        assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 1);
        let header_only = "@relation r\n@attribute a numeric\n@data\n";
        let schema = ARFF
            .schema(Input::Bytes(header_only.as_bytes()), &opts())
            .unwrap();
        assert_eq!(schema.schema.fields().len(), 1);
        assert!(read(header_only).1.is_empty());
    }

    /// What is not ARFF, or not well-formed, is refused with its line.
    #[test]
    fn a_malformed_file_is_refused_with_its_line() {
        for (text, says) in [
            ("a,b\n1,2\n", "is not an ARFF file"),
            ("@relation r\n@attribute a numeric\n", "no @data section"),
            (
                "@relation r\n@attribute a numeric\n@data\n1,2\n",
                "line 4 has 2 values",
            ),
            (
                "@relation r\n@attribute a numeric\n@data\nx\n",
                "has `x` for `a`, which is numeric",
            ),
            (
                "@relation r\n@attribute a relational\n@data\n",
                "relational",
            ),
            ("@relation r\n@attribute a {x,y\n@data\n", "no closing `}`"),
            (
                "@relation r\n@attribute a string\n@data\n'open\n",
                "quote with no end",
            ),
        ] {
            let err = ARFF
                .read(
                    &RequestContext::detached(),
                    Input::Bytes(text.as_bytes()),
                    &opts(),
                    None,
                )
                .unwrap_err()
                .to_string();
            assert!(err.contains(says), "{text:?}: {err}");
        }
    }

    /// Latin-1 text reads as its characters; duplicate names are told apart.
    #[test]
    fn latin1_and_duplicate_names_read() {
        let mut text =
            b"@relation r\n@attribute caf\xe9 string\n@attribute caf\xe9 string\n@data\n".to_vec();
        text.extend_from_slice(b"\xeele,x\n");
        let (schema, batches) = ARFF
            .read(
                &RequestContext::detached(),
                Input::Bytes(&text),
                &opts(),
                None,
            )
            .unwrap();
        assert_eq!(schema.field(0).name(), "café");
        assert_eq!(schema.field(1).name(), "café_2");
        let v = col::<StringArray>(&batches, 0);
        assert_eq!(v[0].value(0), "île");
    }
}
