//! Avro Object Container Files (`.avro`): the files Spark, Kafka Connect, Hive, BigQuery exports
//! and fastavro write. Behind the `avro` feature; a build without it says so.
//!
//! A file is a header — the writer's schema, the codec its blocks are compressed with and a
//! 16-byte sync marker — then blocks, each saying how many rows and how many bytes it holds and
//! ending with the marker. So a file's rows are counted from its blocks' heads without decoding
//! one, and a window reads only the blocks it covers: from a local file by seeking, from an object
//! in a store by one ranged request. What a file's header and blocks say is kept per version of it.
//! An object in a store larger than [`SMALL_OBJECT`](imp::SMALL_OBJECT) is not walked to count it:
//! it is read front to back as a text file is, as far as a read needs, and its count is not known.
//!
//! The rows of a block are decoded by arrow-avro; everything else is done here, so nothing a file
//! says decides how much is read or held. The header is parsed here, within
//! [`MAX_HEADER`](imp::MAX_HEADER). Each block's framing is read and its sync marker checked here.
//! A block is inflated here, to at most [`MAX_BLOCK`](imp::MAX_BLOCK) and within
//! `--max-decompressed` a read, by the decoders this crate links anyway: deflate and snappy always,
//! zstd, bzip2 and xz with `compression`. arrow-avro is handed one block at a time, plain, as a
//! file of its own, and must give back as many rows as the block's head says. A schema in which a
//! row, or an array's item, is written in no bytes is refused, since the count in the data, not
//! its length, would then decide how long decoding runs. A panic in the decoder is the file's
//! failure, not the request's.
//!
//! A union of a type and null is that type, nullable, as arrow-avro reads it. A union of more
//! types is a struct here, with a field for each of them but null, named for it and filled for the
//! rows that hold it (`{"long": 7}`, `{"string": "seven"}`), and null where the row holds null —
//! nearly Spark's reading of one: Arrow's own union type is one that JSON, CSV and the grid's
//! profile cannot carry.

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;

use super::{FileSchema, FormatReader, Input, Pass, ReadOptions, SqlSupport};
use crate::context::RequestContext;
use crate::error::Result;
use crate::source::{Codec, Format};

/// The Avro reader — see the module docs.
pub(crate) struct Avro;

pub(crate) static AVRO: Avro = Avro;

impl FormatReader for Avro {
    fn format(&self) -> Format {
        Format::Avro
    }

    fn extensions(&self) -> &'static [&'static str] {
        &["avro"]
    }

    fn built(&self) -> bool {
        cfg!(feature = "avro")
    }

    /// Through this reader, a pass per query: DataFusion's own Avro reader inflates a block with no
    /// limit. Never compressed as a whole: its blocks are, inside the file.
    fn sql(&self, _codec: Option<Codec>) -> SqlSupport {
        SqlSupport::Streamed(pass)
    }

    /// An object is read where it lies: by a ranged request for the blocks a read needs.
    fn streams_objects(&self) -> bool {
        true
    }

    fn schema(&self, input: Input<'_>, _opts: &ReadOptions<'_>) -> Result<FileSchema> {
        Ok(FileSchema {
            schema: imp::schema(input)?,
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
        self.window(ctx, input, opts, 0, row_limit.unwrap_or(usize::MAX))
    }

    fn counts_rows(&self) -> bool {
        true
    }

    /// From its blocks' heads: `None` for an object in a store too large to walk for them.
    fn row_count(&self, input: Input<'_>) -> Result<Option<u64>> {
        imp::row_count(input)
    }

    fn window(
        &self,
        ctx: &RequestContext,
        input: Input<'_>,
        opts: &ReadOptions<'_>,
        offset: usize,
        limit: usize,
    ) -> Result<(SchemaRef, Vec<RecordBatch>)> {
        imp::window(ctx, input, opts, offset, limit)
    }
}

/// SQL's pass over every row of a file.
fn pass(
    input: Input<'_>,
    opts: &ReadOptions<'_>,
    schema: &SchemaRef,
    each: &mut dyn FnMut(RecordBatch) -> bool,
) -> Result<Pass> {
    imp::pass(input, opts, schema, each)?;
    Ok(Pass::Done)
}

#[cfg(not(feature = "avro"))]
mod imp {
    use super::*;
    use crate::error::EngineError;

    /// A build without `avro` reads no Avro file: it says how to.
    fn refused(input: Input<'_>) -> EngineError {
        let what = match input {
            Input::File(path) => path.display().to_string(),
            Input::Bytes(_) => "this file".to_string(),
            Input::Object(object) => object.uri().to_string(),
        };
        EngineError::UnsupportedFormat {
            detail: format!(
                "{what} is an Avro file: reading one needs the `avro` feature (`cargo install \
                 lakeleto --features avro`)"
            ),
        }
    }

    pub(super) fn schema(input: Input<'_>) -> Result<SchemaRef> {
        Err(refused(input))
    }

    pub(super) fn row_count(input: Input<'_>) -> Result<Option<u64>> {
        Err(refused(input))
    }

    pub(super) fn window(
        _ctx: &RequestContext,
        input: Input<'_>,
        _opts: &ReadOptions<'_>,
        _offset: usize,
        _limit: usize,
    ) -> Result<(SchemaRef, Vec<RecordBatch>)> {
        Err(refused(input))
    }

    pub(super) fn pass(
        input: Input<'_>,
        _opts: &ReadOptions<'_>,
        _schema: &SchemaRef,
        _each: &mut dyn FnMut(RecordBatch) -> bool,
    ) -> Result<()> {
        Err(refused(input))
    }
}

#[cfg(feature = "avro")]
mod imp {
    use std::borrow::Cow;
    use std::fs::File;
    use std::io::{BufRead, BufReader, ErrorKind, Read, Seek, SeekFrom};
    use std::ops::Range;
    use std::sync::Arc;

    use arrow_array::cast::AsArray;
    use arrow_array::{
        Array, ArrayRef, FixedSizeListArray, LargeListArray, ListArray, MapArray, StructArray,
        UInt32Array, UnionArray,
    };
    use arrow_avro::reader::ReaderBuilder;
    use arrow_buffer::NullBuffer;
    use arrow_schema::{ArrowError, DataType, FieldRef, Fields, Schema};

    use super::*;
    use crate::error::EngineError;
    use crate::format::{batch_size_for, RemoteObject, Version, Weighed};

    /// The most bytes a file's header is read from: its schema and the rest of its metadata.
    pub(crate) const MAX_HEADER: u64 = 16 * 1024 * 1024;

    /// How deeply a schema's JSON may nest. A record nested in a record is about four levels, so
    /// this is records some fifteen deep; past it, decoding would recurse further than a thread's
    /// stack is sure to hold.
    pub(crate) const MAX_SCHEMA_DEPTH: usize = 64;

    /// The most bytes a block is read or inflated to.
    pub(crate) const MAX_BLOCK: u64 = 64 * 1024 * 1024;

    /// The most blocks a file is walked for: past them, its count is not known and it is read
    /// front to back.
    pub(crate) const MAX_BLOCKS: usize = 1 << 20;

    /// An object in a store this small is read whole, once a version, to count its rows and find
    /// its blocks. A larger one is not walked: its count is not known, and it is read front to back.
    pub(crate) const SMALL_OBJECT: u64 = 4 * 1024 * 1024;

    /// What the layouts kept of the files read lately may weigh together.
    const LAYOUT_BUDGET: usize = 64 * 1024 * 1024;

    /// What an Avro file starts with.
    const MAGIC: [u8; 4] = *b"Obj\x01";

    /// What each file version's header and blocks say, learned once.
    static LAYOUTS: Weighed<Version, Layout> = Weighed::new(LAYOUT_BUDGET);

    /// How a file's blocks are compressed: Avro's codecs.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum Compression {
        Null,
        Deflate,
        Snappy,
        Zstd,
        Bzip2,
        Xz,
    }

    impl Compression {
        fn name(self) -> &'static str {
            match self {
                Compression::Null => "null",
                Compression::Deflate => "deflate",
                Compression::Snappy => "snappy",
                Compression::Zstd => "zstandard",
                Compression::Bzip2 => "bzip2",
                Compression::Xz => "xz",
            }
        }
    }

    /// What a file's header says.
    struct Header {
        compression: Compression,
        sync: [u8; 16],
        /// Its length: where the first block starts.
        len: u64,
        /// The header arrow-avro is given ahead of each block: the writer's schema, no codec.
        plain: Vec<u8>,
        /// The rows' schema, each union a struct.
        schema: SchemaRef,
        /// Whether a column holds a union, to be made a struct in each batch.
        unions: bool,
    }

    /// A block that holds rows.
    #[derive(Debug, Clone, Copy)]
    struct Block {
        /// Where it starts: its head.
        start: u64,
        /// Where it ends: past its sync marker.
        end: u64,
        /// The file's row it starts at.
        first_row: u64,
        rows: u64,
    }

    /// What a file's header and blocks say.
    pub(crate) struct Layout {
        header: Header,
        /// Each block that holds rows, in order, with the file's row count: `None` when the file
        /// was not walked for them.
        blocks: Option<(Vec<Block>, u64)>,
    }

    impl Layout {
        /// About the bytes it holds.
        fn weight(&self) -> usize {
            let blocks = self.blocks.as_ref().map_or(0, |(b, _)| b.len());
            blocks * std::mem::size_of::<Block>()
                + 2 * self.header.plain.len()
                + 64 * self.header.schema.flattened_fields().len()
                + 256
        }
    }

    /// The layout of `input`, learned once a version.
    fn layout(input: Input<'_>) -> Result<Arc<Layout>> {
        let Some(version) = Version::of(input) else {
            return Ok(Arc::new(read_layout(input)?));
        };
        LAYOUTS.get_or_load::<EngineError>(&version, || {
            let layout = read_layout(input)?;
            // What was read may be of a version after the one it would be kept as.
            let kept = (Version::of(input).as_ref() == Some(&version)).then(|| layout.weight());
            Ok((layout, kept))
        })
    }

    pub(super) fn schema(input: Input<'_>) -> Result<SchemaRef> {
        Ok(layout(input)?.header.schema.clone())
    }

    pub(super) fn row_count(input: Input<'_>) -> Result<Option<u64>> {
        Ok(layout(input)?.blocks.as_ref().map(|(_, rows)| *rows))
    }

    /// Read `input`'s header and, unless it is an object in a store too large for it, walk its
    /// blocks' heads.
    fn read_layout(input: Input<'_>) -> Result<Layout> {
        let at = At::open(input)?;
        if let At::Object(object) = at {
            if object.size() > SMALL_OBJECT {
                return Ok(Layout {
                    header: read_header(&at, &name(input))?,
                    blocks: None,
                });
            }
            // Read once, whole, rather than by a request per block head.
            let bytes = at.read(0..at.len())?;
            return read_walked(&At::Bytes(Cow::Owned(bytes)), &name(input));
        }
        read_walked(&at, &name(input))
    }

    fn read_walked(at: &At<'_>, name: &str) -> Result<Layout> {
        let header = read_header(at, name)?;
        let blocks = walk(at, &header, name)?;
        Ok(Layout { header, blocks })
    }

    /// The header of the file at `at`.
    fn read_header(at: &At<'_>, name: &str) -> Result<Header> {
        let len = at.len();
        let mut r = Framed::new(at.stream(0..len.min(MAX_HEADER))?, 0);
        let ended = |e: std::io::Error| {
            if e.kind() == ErrorKind::UnexpectedEof && len > MAX_HEADER {
                return EngineError::TooLarge(format!(
                    "{name}: its header is longer than {} MiB, the most Lakeleto reads an Avro \
                     file's header to",
                    MAX_HEADER >> 20
                ));
            }
            short("its header")(e)
        };
        let not_avro = || {
            invalid(if len == 0 {
                "it is empty"
            } else {
                "it does not start with `Obj` and the byte 1, as an Avro file does"
            })
        };
        if len < 4 {
            return Err(not_avro());
        }
        // A read that fails is that failure, not a file that is no Avro.
        let mut magic = [0u8; 4];
        r.exact(&mut magic).map_err(short("its magic"))?;
        if magic != MAGIC {
            return Err(not_avro());
        }
        let (mut schema, mut codec) = (None, None);
        loop {
            let mut entries = r.long().map_err(ended)?;
            if entries == 0 {
                break;
            }
            if entries < 0 {
                // A count written negative is followed by the entries' size in bytes.
                entries = entries
                    .checked_neg()
                    .ok_or_else(|| invalid("its header holds a count that cannot be"))?;
                r.long().map_err(ended)?;
            }
            for _ in 0..entries {
                let key = r.bytes().map_err(ended)?;
                let value = r.bytes().map_err(ended)?;
                match key.as_slice() {
                    b"avro.schema" => schema = Some(value),
                    b"avro.codec" => codec = Some(value),
                    _ => {}
                }
            }
        }
        let mut sync = [0u8; 16];
        r.exact(&mut sync).map_err(ended)?;
        let schema = schema.ok_or_else(|| invalid("its header has no schema"))?;
        let compression = match codec.as_deref() {
            None | Some(b"null") => Compression::Null,
            Some(b"deflate") => Compression::Deflate,
            Some(b"snappy") => Compression::Snappy,
            Some(b"zstandard") => Compression::Zstd,
            Some(b"bzip2") => Compression::Bzip2,
            Some(b"xz") => Compression::Xz,
            Some(other) => {
                return Err(invalid(&format!(
                    "its blocks are compressed with `{}`, which is not one of Avro's codecs",
                    clip(&String::from_utf8_lossy(other))
                )))
            }
        };
        if json_depth(&schema) > MAX_SCHEMA_DEPTH {
            return Err(invalid(&format!(
                "its schema nests deeper than {MAX_SCHEMA_DEPTH} levels of JSON, the most \
                 Lakeleto reads"
            )));
        }
        let plain = plain_header(&schema, &sync);
        let arrow = caught("its schema", || {
            ReaderBuilder::new()
                .build(plain.as_slice())
                .map(|reader| reader.schema())
                .map_err(|e| {
                    invalid(&format!(
                        "its schema cannot be read: {}",
                        clip(&e.to_string())
                    ))
                })
        })?;
        if arrow.fields().iter().all(|f| no_bytes(f.data_type())) {
            return Err(invalid(
                "its rows are written in no bytes (every column is null or empty), so the file \
                 cannot say how many it holds",
            ));
        }
        if let Some(field) = arrow.fields().iter().find(|f| unbounded(f.data_type())) {
            return Err(invalid(&format!(
                "column `{}` is an array whose items are written in no bytes (nulls, or records \
                 of nothing but nulls), so how many it holds is the file's say alone",
                clip(field.name())
            )));
        }
        let unions = arrow.fields().iter().any(|f| has_union(f.data_type()));
        let schema = if unions {
            let fields: Vec<FieldRef> = arrow.fields().iter().map(unionless_field).collect();
            Arc::new(Schema::new_with_metadata(fields, arrow.metadata().clone()))
        } else {
            arrow
        };
        Ok(Header {
            compression,
            sync,
            len: r.pos,
            plain,
            schema,
            unions,
        })
    }

    /// Whether a value of `t` holds a union, at any depth.
    fn has_union(t: &DataType) -> bool {
        match t {
            DataType::Union(..) => true,
            DataType::Struct(fields) => fields.iter().any(|f| has_union(f.data_type())),
            DataType::List(item)
            | DataType::LargeList(item)
            | DataType::FixedSizeList(item, _)
            | DataType::Map(item, _) => has_union(item.data_type()),
            _ => false,
        }
    }

    /// `field` with each union in it a struct: a field for each of its types but null, each
    /// nullable; the struct is null where the union holds null.
    fn unionless_field(field: &FieldRef) -> FieldRef {
        let nullable = match field.data_type() {
            DataType::Union(types, _) => {
                field.is_nullable() || types.iter().any(|(_, t)| t.data_type() == &DataType::Null)
            }
            _ => field.is_nullable(),
        };
        let mut out = field.as_ref().clone();
        out.set_data_type(unionless(field.data_type()));
        out.set_nullable(nullable);
        Arc::new(out)
    }

    fn unionless(t: &DataType) -> DataType {
        match t {
            DataType::Union(types, _) => DataType::Struct(
                types
                    .iter()
                    .filter(|(_, f)| f.data_type() != &DataType::Null)
                    .map(|(_, f)| {
                        let mut f = unionless_field(f).as_ref().clone();
                        f.set_nullable(true);
                        Arc::new(f)
                    })
                    .collect::<Fields>(),
            ),
            DataType::Struct(fields) => {
                DataType::Struct(fields.iter().map(unionless_field).collect::<Fields>())
            }
            DataType::List(item) => DataType::List(unionless_field(item)),
            DataType::LargeList(item) => DataType::LargeList(unionless_field(item)),
            DataType::FixedSizeList(item, n) => DataType::FixedSizeList(unionless_field(item), *n),
            DataType::Map(entries, sorted) => DataType::Map(unionless_field(entries), *sorted),
            other => other.clone(),
        }
    }

    /// `array` as [`unionless`] makes its type `to`.
    fn unionless_array(
        array: &ArrayRef,
        to: &DataType,
    ) -> std::result::Result<ArrayRef, ArrowError> {
        Ok(match (array.data_type(), to) {
            (DataType::Union(types, _), DataType::Struct(fields)) => {
                let union = array
                    .as_any()
                    .downcast_ref::<UnionArray>()
                    .expect("a union's array");
                let (ids, offsets) = (union.type_ids(), union.offsets());
                let at = |row: usize| offsets.map_or(row, |o| o[row] as usize);
                let mut valid = vec![false; union.len()];
                let mut fields_left = fields.iter();
                let mut columns = Vec::with_capacity(fields.len());
                for (id, branch) in types.iter() {
                    if branch.data_type() == &DataType::Null {
                        continue;
                    }
                    let child = union.child(id);
                    let rows: UInt32Array = (0..union.len())
                        .map(|row| (ids[row] == id).then(|| at(row) as u32))
                        .collect();
                    for (row, slot) in valid.iter_mut().enumerate() {
                        *slot |= ids[row] == id && child.is_valid(at(row));
                    }
                    let field = fields_left.next().expect("a field for each type but null");
                    let taken = arrow_select::take::take(child.as_ref(), &rows, None)?;
                    columns.push(unionless_array(&taken, field.data_type())?);
                }
                Arc::new(StructArray::try_new(
                    fields.clone(),
                    columns,
                    Some(NullBuffer::from(valid)),
                )?)
            }
            (DataType::Struct(_), DataType::Struct(fields)) => {
                let s = array.as_struct();
                let columns = s
                    .columns()
                    .iter()
                    .zip(fields.iter())
                    .map(|(c, f)| unionless_array(c, f.data_type()))
                    .collect::<std::result::Result<Vec<_>, _>>()?;
                Arc::new(StructArray::try_new(
                    fields.clone(),
                    columns,
                    s.nulls().cloned(),
                )?)
            }
            (DataType::List(_), DataType::List(item)) => {
                let l = array.as_list::<i32>();
                Arc::new(ListArray::try_new(
                    item.clone(),
                    l.offsets().clone(),
                    unionless_array(l.values(), item.data_type())?,
                    l.nulls().cloned(),
                )?)
            }
            (DataType::LargeList(_), DataType::LargeList(item)) => {
                let l = array.as_list::<i64>();
                Arc::new(LargeListArray::try_new(
                    item.clone(),
                    l.offsets().clone(),
                    unionless_array(l.values(), item.data_type())?,
                    l.nulls().cloned(),
                )?)
            }
            (DataType::FixedSizeList(_, n), DataType::FixedSizeList(item, _)) => {
                let l = array.as_fixed_size_list();
                Arc::new(FixedSizeListArray::try_new(
                    item.clone(),
                    *n,
                    unionless_array(l.values(), item.data_type())?,
                    l.nulls().cloned(),
                )?)
            }
            (DataType::Map(..), DataType::Map(entries, sorted)) => {
                let m = array.as_map();
                let plain: ArrayRef = Arc::new(m.entries().clone());
                let plain = unionless_array(&plain, entries.data_type())?;
                Arc::new(MapArray::try_new(
                    entries.clone(),
                    m.offsets().clone(),
                    plain.as_struct().clone(),
                    m.nulls().cloned(),
                    *sorted,
                )?)
            }
            _ => array.clone(),
        })
    }

    /// Whether a value of `t` is written in no bytes.
    fn no_bytes(t: &DataType) -> bool {
        match t {
            DataType::Null | DataType::FixedSizeBinary(0) => true,
            DataType::Struct(fields) => fields.iter().all(|f| no_bytes(f.data_type())),
            _ => false,
        }
    }

    /// Whether a value of `t` holds, at any depth, an array whose items are written in no bytes.
    fn unbounded(t: &DataType) -> bool {
        match t {
            DataType::List(item)
            | DataType::LargeList(item)
            | DataType::ListView(item)
            | DataType::LargeListView(item)
            | DataType::FixedSizeList(item, _) => {
                no_bytes(item.data_type()) || unbounded(item.data_type())
            }
            DataType::Map(entry, _) => unbounded(entry.data_type()),
            DataType::Struct(fields) => fields.iter().any(|f| unbounded(f.data_type())),
            DataType::Union(fields, _) => fields.iter().any(|(_, f)| unbounded(f.data_type())),
            DataType::Dictionary(_, values) => unbounded(values),
            _ => false,
        }
    }

    /// How deeply `json` nests its objects and arrays.
    fn json_depth(json: &[u8]) -> usize {
        let (mut depth, mut deepest, mut in_string, mut escaped) = (0usize, 0usize, false, false);
        for &b in json {
            if in_string {
                match (escaped, b) {
                    (true, _) => escaped = false,
                    (false, b'\\') => escaped = true,
                    (false, b'"') => in_string = false,
                    _ => {}
                }
                continue;
            }
            match b {
                b'"' => in_string = true,
                b'{' | b'[' => {
                    depth += 1;
                    deepest = deepest.max(depth);
                }
                b'}' | b']' => depth = depth.saturating_sub(1),
                _ => {}
            }
        }
        deepest
    }

    /// A header for `schema` whose blocks are not compressed, with the marker `sync`.
    fn plain_header(schema: &[u8], sync: &[u8; 16]) -> Vec<u8> {
        let mut out = MAGIC.to_vec();
        put_long(&mut out, 2);
        put_bytes(&mut out, b"avro.schema");
        put_bytes(&mut out, schema);
        put_bytes(&mut out, b"avro.codec");
        put_bytes(&mut out, b"null");
        put_long(&mut out, 0);
        out.extend_from_slice(sync);
        out
    }

    /// `v` as Avro writes a long: zigzag, then seven bits a byte.
    pub(crate) fn put_long(out: &mut Vec<u8>, v: i64) {
        let mut n = ((v << 1) ^ (v >> 63)) as u64;
        while n >= 0x80 {
            out.push((n as u8) | 0x80);
            n >>= 7;
        }
        out.push(n as u8);
    }

    pub(crate) fn put_bytes(out: &mut Vec<u8>, b: &[u8]) {
        put_long(out, b.len() as i64);
        out.extend_from_slice(b);
    }

    /// Each block's head from `at`, after `header`, to count the file's rows and find its blocks:
    /// `None` past [`MAX_BLOCKS`].
    fn walk(at: &At<'_>, header: &Header, name: &str) -> Result<Option<(Vec<Block>, u64)>> {
        let len = at.len();
        let (mut start, mut rows) = (header.len, 0u64);
        let mut blocks = Vec::new();
        // Every block walked counts, one that holds no rows among them: each costs two reads.
        let mut walked = 0;
        while start < len {
            if walked >= MAX_BLOCKS {
                return Ok(None);
            }
            walked += 1;
            // A head is two longs, ten bytes at most each.
            let head = at.read(start..len.min(start + 20))?;
            let mut r = Framed::new(head.as_slice(), start);
            let (count, size) = block_head(&mut r, name)?;
            rows_fit(header, count, size)?;
            let end = r
                .pos
                .checked_add(size + 16)
                .filter(|&end| end <= len)
                .ok_or_else(|| invalid("it ends inside a block"))?;
            if at.read(end - 16..end)? != header.sync {
                return Err(desynced());
            }
            if count > 0 {
                blocks.push(Block {
                    start,
                    end,
                    first_row: rows,
                    rows: count,
                });
                rows = rows.checked_add(count).ok_or_else(uncountable)?;
            }
            start = end;
        }
        Ok(Some((blocks, rows)))
    }

    /// A block's head: how many rows it holds, and how many bytes.
    fn block_head<R: BufRead>(r: &mut Framed<R>, name: &str) -> Result<(u64, u64)> {
        let count = r.long().map_err(short("a block"))?;
        let size = r.long().map_err(short("a block"))?;
        let (Ok(count), Ok(size)) = (u64::try_from(count), u64::try_from(size)) else {
            return Err(invalid("a block says it holds fewer than nothing"));
        };
        if size > MAX_BLOCK {
            return Err(block_too_large(name));
        }
        Ok((count, size))
    }

    /// A block not compressed holds a byte a row at least ([`decode`]): one that says it holds
    /// more rows than bytes is refused as it is walked or passed over, not only when decoded, so
    /// that no count or place in the file is reckoned by it.
    fn rows_fit(header: &Header, rows: u64, size: u64) -> Result<()> {
        if header.compression == Compression::Null && rows > size {
            return Err(invalid(
                "a block says it holds more rows than it has bytes for",
            ));
        }
        Ok(())
    }

    pub(super) fn window(
        ctx: &RequestContext,
        input: Input<'_>,
        opts: &ReadOptions<'_>,
        offset: usize,
        limit: usize,
    ) -> Result<(SchemaRef, Vec<RecordBatch>)> {
        let layout = layout(input)?;
        let header = &layout.header;
        let at = At::open(input)?;
        let (offset, end) = (offset as u64, (offset as u64).saturating_add(limit as u64));
        let mut batches = Vec::new();
        if offset >= end {
            return Ok((header.schema.clone(), batches));
        }
        // Where to start reading, and the row it starts at: the block holding the window's first
        // row, when the file's blocks are known, else the first.
        let (span, first_row) = match &layout.blocks {
            Some((blocks, _)) => {
                let from = blocks.partition_point(|b| b.first_row + b.rows <= offset);
                let to = blocks.partition_point(|b| b.first_row < end);
                if from >= to {
                    return Ok((header.schema.clone(), batches));
                }
                (
                    blocks[from].start..blocks[to - 1].end,
                    blocks[from].first_row,
                )
            }
            None => (header.len..at.len(), 0),
        };
        let size = batch_size_for(opts, Some(limit));
        let mut reading =
            Reading::new(&layout, at.stream(span.clone())?, span.start, input).for_request(ctx);
        let mut row = first_row;
        while row < end {
            ctx.check()?;
            let Some(rows) = reading.next_head()? else {
                break;
            };
            let stop = row.checked_add(rows).ok_or_else(uncountable)?;
            if stop <= offset {
                reading.skip()?;
            } else {
                let batch = reading.decode()?;
                let from = offset.saturating_sub(row) as usize;
                let to = (end - row).min(rows) as usize;
                slices(&batch, from, to, size, &mut |b| {
                    batches.push(b);
                    true
                });
            }
            row = stop;
        }
        Ok((header.schema.clone(), batches))
    }

    pub(super) fn pass(
        input: Input<'_>,
        opts: &ReadOptions<'_>,
        schema: &SchemaRef,
        each: &mut dyn FnMut(RecordBatch) -> bool,
    ) -> Result<()> {
        let layout = layout(input)?;
        let header = &layout.header;
        if header.schema != *schema {
            return Err(EngineError::Query(format!(
                "{}: the file changed since the query was planned; run it again",
                name(input)
            )));
        }
        let at = At::open(input)?;
        let mut reading =
            Reading::new(&layout, at.stream(header.len..at.len())?, header.len, input);
        while let Some(rows) = reading.next_head()? {
            let batch = reading.decode()?;
            if !slices(&batch, 0, rows as usize, opts.batch_size, each) {
                break;
            }
        }
        Ok(())
    }

    /// Hand `batch`'s rows `from..to` to `each` in batches of `size`, while it takes them.
    fn slices(
        batch: &RecordBatch,
        from: usize,
        to: usize,
        size: usize,
        each: &mut dyn FnMut(RecordBatch) -> bool,
    ) -> bool {
        let mut at = from;
        while at < to {
            let n = (to - at).min(size.max(1));
            if !each(batch.slice(at, n)) {
                return false;
            }
            at += n;
        }
        true
    }

    /// A read of a file's blocks, one after the other, from a block's head.
    struct Reading<'a, R> {
        layout: &'a Layout,
        r: Framed<R>,
        name: String,
        /// The next block's head, once read: its rows and bytes.
        head: Option<(u64, u64)>,
        /// What this read may yet inflate, under `--max-decompressed`.
        left: u64,
        /// The request it is read for, checked at each block passed over, when there is one.
        ctx: Option<&'a RequestContext>,
    }

    impl<'a, R: BufRead> Reading<'a, R> {
        fn new(layout: &'a Layout, r: R, at: u64, input: Input<'_>) -> Self {
            Reading {
                layout,
                r: Framed::new(r, at),
                name: name(input),
                head: None,
                left: crate::source::max_decompressed(),
                ctx: None,
            }
        }

        /// The same read, stopped at a block passed over once `ctx` is cancelled or past its
        /// deadline: a file of blocks that hold no rows is read to its end before one is decoded.
        fn for_request(mut self, ctx: &'a RequestContext) -> Self {
            self.ctx = Some(ctx);
            self
        }

        /// The next block that holds rows: how many. Blocks that hold none are passed over.
        fn next_head(&mut self) -> Result<Option<u64>> {
            loop {
                if self.r.at_end()? {
                    return Ok(None);
                }
                let (rows, size) = block_head(&mut self.r, &self.name)?;
                rows_fit(&self.layout.header, rows, size)?;
                if rows > 0 {
                    self.head = Some((rows, size));
                    return Ok(Some(rows));
                }
                self.r.skip(size).map_err(short("a block"))?;
                self.sync()?;
                if let Some(ctx) = self.ctx {
                    ctx.check()?;
                }
            }
        }

        /// Pass over the block whose head was read last.
        fn skip(&mut self) -> Result<()> {
            let (_, size) = self.head.take().expect("a head was read");
            self.r.skip(size).map_err(short("a block"))?;
            self.sync()
        }

        /// Decode the block whose head was read last.
        fn decode(&mut self) -> Result<RecordBatch> {
            let (rows, size) = self.head.take().expect("a head was read");
            let data = self.r.take(size).map_err(short("a block"))?;
            self.sync()?;
            let plain = self.inflate(data)?;
            decode(&self.layout.header, rows, &plain)
        }

        fn sync(&mut self) -> Result<()> {
            let mut sync = [0u8; 16];
            self.r.exact(&mut sync).map_err(short("a block"))?;
            if sync != self.layout.header.sync {
                return Err(desynced());
            }
            Ok(())
        }

        /// A block's bytes as they were before its codec: at most [`MAX_BLOCK`] of them, and within
        /// what this read may yet inflate.
        fn inflate(&mut self, data: Vec<u8>) -> Result<Vec<u8>> {
            let compression = self.layout.header.compression;
            if compression == Compression::Null {
                return Ok(data);
            }
            let cap = MAX_BLOCK.min(self.left);
            let over = || {
                if self.left < MAX_BLOCK {
                    EngineError::TooLarge(crate::format::codec::too_large(
                        &self.name,
                        crate::source::max_decompressed(),
                    ))
                } else {
                    block_too_large(&self.name)
                }
            };
            let plain = inflate(compression, &data, cap)?.ok_or_else(over)?;
            self.left -= plain.len() as u64;
            Ok(plain)
        }
    }

    /// `data` inflated by `compression`, or `None` past `cap` bytes.
    fn inflate(compression: Compression, data: &[u8], cap: u64) -> Result<Option<Vec<u8>>> {
        let corrupt = |e: std::io::Error| {
            invalid(&format!(
                "a {} block cannot be inflated: {e}",
                compression.name()
            ))
        };
        let read = |mut r: Box<dyn Read + '_>| -> Result<Option<Vec<u8>>> {
            let mut out = Vec::new();
            (&mut r)
                .take(cap + 1)
                .read_to_end(&mut out)
                .map_err(corrupt)?;
            Ok((out.len() as u64 <= cap).then_some(out))
        };
        match compression {
            Compression::Null => Ok((data.len() as u64 <= cap).then(|| data.to_vec())),
            Compression::Deflate => read(Box::new(flate2::read::DeflateDecoder::new(data))),
            // The compressed bytes, then the four of the inflated bytes' CRC-32, big-endian.
            Compression::Snappy => {
                let Some((body, crc)) = data.split_last_chunk::<4>() else {
                    return Err(invalid("a snappy block is shorter than its checksum"));
                };
                let len = snap::raw::decompress_len(body)
                    .map_err(|e| invalid(&format!("a snappy block cannot be inflated: {e}")))?;
                if len as u64 > cap {
                    return Ok(None);
                }
                let out = snap::raw::Decoder::new()
                    .decompress_vec(body)
                    .map_err(|e| invalid(&format!("a snappy block cannot be inflated: {e}")))?;
                if crc32fast::hash(&out) != u32::from_be_bytes(*crc) {
                    return Err(invalid("a snappy block fails its checksum"));
                }
                Ok(Some(out))
            }
            #[cfg(feature = "compression")]
            Compression::Zstd => read(Box::new(
                zstd::stream::read::Decoder::new(data).map_err(corrupt)?,
            )),
            #[cfg(feature = "compression")]
            Compression::Bzip2 => read(Box::new(bzip2::read::MultiBzDecoder::new(data))),
            #[cfg(feature = "compression")]
            Compression::Xz => read(Box::new(liblzma::read::XzDecoder::new_multi_decoder(data))),
            #[cfg(not(feature = "compression"))]
            other => Err(EngineError::UnsupportedFormat {
                detail: format!(
                    "this Avro file's blocks are {}-compressed, and this build inflates deflate \
                     and snappy only: {} needs the `compression` feature as well (`cargo install \
                     lakeleto --features avro,compression`)",
                    other.name(),
                    other.name()
                ),
            }),
        }
    }

    /// The `rows` rows of a block whose bytes, uncompressed, are `plain`: decoded by arrow-avro,
    /// handed the block as a file of its own, and as many as the block says, or the file's failure.
    fn decode(header: &Header, rows: u64, plain: &[u8]) -> Result<RecordBatch> {
        // Every row is written in a byte at least ([`no_bytes`]).
        if rows > plain.len() as u64 {
            return Err(invalid(
                "a block says it holds more rows than it has bytes for",
            ));
        }
        let mut head = Vec::with_capacity(20);
        put_long(&mut head, rows as i64);
        put_long(&mut head, plain.len() as i64);
        let file = header
            .plain
            .as_slice()
            .chain(head.as_slice())
            .chain(plain)
            .chain(&header.sync[..]);
        // One block a decoder, and a batch its rows exactly: arrow-avro's reader never comes back
        // from a block that holds bytes past its rows, and this way never reaches them.
        let batch = caught("a block", || {
            let mut reader = ReaderBuilder::new()
                .with_batch_size(rows as usize)
                .build(file)
                .map_err(|e| decode_error(&e.to_string()))?;
            reader
                .next()
                .transpose()
                .map_err(|e| decode_error(&e.to_string()))
        })?;
        let batch = match batch {
            Some(batch) if batch.num_rows() as u64 == rows => batch,
            _ => return Err(invalid("a block holds fewer rows than it says")),
        };
        if !header.unions {
            return Ok(batch);
        }
        let columns = batch
            .columns()
            .iter()
            .zip(header.schema.fields())
            .map(|(c, f)| unionless_array(c, f.data_type()))
            .collect::<std::result::Result<Vec<_>, _>>()
            .and_then(|columns| RecordBatch::try_new(header.schema.clone(), columns))
            .map_err(|e| decode_error(&e.to_string()))?;
        Ok(columns)
    }

    /// `f`, with a panic in it taken as the file's failure at `what`.
    fn caught<T>(what: &str, f: impl FnOnce() -> Result<T>) -> Result<T> {
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(f)).unwrap_or_else(|_| {
            Err(invalid(&format!(
                "the decoder failed on {what} (it panicked), which means the file does not hold \
                 what its schema says"
            )))
        })
    }

    /// An input read by position.
    enum At<'a> {
        File(File, u64),
        Bytes(Cow<'a, [u8]>),
        Object(&'a dyn RemoteObject),
    }

    impl<'a> At<'a> {
        fn open(input: Input<'a>) -> Result<At<'a>> {
            Ok(match input {
                Input::File(path) => {
                    let file = File::open(path)?;
                    let len = file.metadata()?.len();
                    At::File(file, len)
                }
                Input::Bytes(bytes) => At::Bytes(Cow::Borrowed(bytes)),
                Input::Object(object) => At::Object(object),
            })
        }

        fn len(&self) -> u64 {
            match self {
                At::File(_, len) => *len,
                At::Bytes(bytes) => bytes.len() as u64,
                At::Object(object) => object.size(),
            }
        }

        /// The bytes in `range`, all of them.
        fn read(&self, range: Range<u64>) -> Result<Vec<u8>> {
            let n = range.end - range.start;
            let mut buf = Vec::new();
            self.stream(range)?.read_to_end(&mut buf)?;
            if buf.len() as u64 != n {
                return Err(invalid("it ends sooner than its length says"));
            }
            Ok(buf)
        }

        /// The bytes in `range`, as they arrive.
        fn stream(&self, range: Range<u64>) -> Result<Box<dyn BufRead + Send + '_>> {
            if range.start > range.end || range.end > self.len() {
                return Err(invalid("a block lies past its end"));
            }
            // No bytes asked for are none read: a store refuses a range that holds none.
            if range.start == range.end {
                return Ok(Box::new(std::io::empty()));
            }
            Ok(match self {
                At::File(file, _) => {
                    let mut file = file;
                    file.seek(SeekFrom::Start(range.start))?;
                    let capacity = (range.end - range.start).clamp(64, 64 * 1024) as usize;
                    Box::new(BufReader::with_capacity(
                        capacity,
                        file.take(range.end - range.start),
                    ))
                }
                At::Bytes(bytes) => Box::new(&bytes[range.start as usize..range.end as usize]),
                At::Object(object) => object.open(Some(range))?,
            })
        }
    }

    /// Bytes read front to back, counted, with Avro's longs, lengths and sync markers in them.
    struct Framed<R> {
        r: R,
        /// Where in the file the next byte is.
        pos: u64,
    }

    impl<R: BufRead> Framed<R> {
        fn new(r: R, pos: u64) -> Self {
            Framed { r, pos }
        }

        fn at_end(&mut self) -> Result<bool> {
            Ok(self.r.fill_buf()?.is_empty())
        }

        fn exact(&mut self, buf: &mut [u8]) -> std::io::Result<()> {
            self.r.read_exact(buf)?;
            self.pos += buf.len() as u64;
            Ok(())
        }

        /// A long: zigzag-encoded, seven bits a byte, ten bytes at most.
        fn long(&mut self) -> std::io::Result<i64> {
            let mut n = 0u64;
            for i in 0..10 {
                let mut byte = [0u8];
                self.exact(&mut byte)?;
                // The tenth byte holds the 64th bit and no more.
                if i == 9 && byte[0] > 1 {
                    return Err(std::io::Error::new(
                        ErrorKind::InvalidData,
                        "a number in it runs past 64 bits",
                    ));
                }
                n |= u64::from(byte[0] & 0x7f) << (7 * i);
                if byte[0] & 0x80 == 0 {
                    return Ok((n >> 1) as i64 ^ -((n & 1) as i64));
                }
            }
            Err(std::io::Error::new(
                ErrorKind::InvalidData,
                "a number in it runs past ten bytes",
            ))
        }

        /// A length, then that many bytes.
        fn bytes(&mut self) -> std::io::Result<Vec<u8>> {
            let len = u64::try_from(self.long()?).map_err(|_| {
                std::io::Error::new(ErrorKind::InvalidData, "a length in it is negative")
            })?;
            self.take(len)
        }

        /// The next `n` bytes, read as they come rather than allocated at a length the file gives.
        fn take(&mut self, n: u64) -> std::io::Result<Vec<u8>> {
            let mut out = Vec::new();
            (&mut self.r).take(n).read_to_end(&mut out)?;
            self.pos += out.len() as u64;
            if (out.len() as u64) < n {
                return Err(ErrorKind::UnexpectedEof.into());
            }
            Ok(out)
        }

        fn skip(&mut self, n: u64) -> std::io::Result<()> {
            let skipped = std::io::copy(&mut (&mut self.r).take(n), &mut std::io::sink())?;
            self.pos += skipped;
            if skipped < n {
                return Err(ErrorKind::UnexpectedEof.into());
            }
            Ok(())
        }
    }

    /// How an input is named in a message.
    fn name(input: Input<'_>) -> String {
        match input {
            Input::File(path) => path.display().to_string(),
            Input::Bytes(_) => "this Avro file".to_string(),
            Input::Object(object) => object.uri().to_string(),
        }
    }

    /// A read error at `what`: one that ran out of bytes is the file's, as is a malformed number;
    /// any other is the disk's or the store's.
    fn short(what: &str) -> impl Fn(std::io::Error) -> EngineError + '_ {
        move |e| match e.kind() {
            ErrorKind::UnexpectedEof => invalid(&format!("it ends inside {what}")),
            ErrorKind::InvalidData => invalid(&e.to_string()),
            _ => EngineError::Io(e),
        }
    }

    /// At most 120 characters of `s`, which a file supplied.
    fn clip(s: &str) -> String {
        match s.char_indices().nth(120) {
            Some((at, _)) => format!("{}…", &s[..at]),
            None => s.to_string(),
        }
    }

    fn desynced() -> EngineError {
        invalid("a block does not end with the file's sync marker")
    }

    fn uncountable() -> EngineError {
        invalid("its blocks say they hold more rows than can be counted")
    }

    fn block_too_large(name: &str) -> EngineError {
        EngineError::TooLarge(format!(
            "{name}: a block holds more than {} MiB, the most Lakeleto reads one Avro block to",
            MAX_BLOCK >> 20
        ))
    }

    /// An input that is not the Avro it is read as.
    pub(crate) fn invalid(why: &str) -> EngineError {
        EngineError::UnsupportedFormat {
            detail: format!("not an Avro file: {why}"),
        }
    }

    /// The decoder's verdict on a block.
    fn decode_error(message: &str) -> EngineError {
        invalid(&format!("a block cannot be decoded: {}", clip(message)))
    }

    #[cfg(test)]
    mod tests {
        use std::io::Write;
        use std::path::{Path, PathBuf};
        use std::sync::mpsc;
        use std::time::Duration;

        use arrow_array::{Array, Int64Array};
        use arrow_cast::display::{ArrayFormatter, FormatOptions};
        use arrow_schema::{Field, Schema};

        use super::*;
        use crate::format::testing::MemObject;
        use crate::CancelToken;

        fn fixture(name: &str) -> PathBuf {
            Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("tests/data/avro")
                .join(name)
        }

        fn opts() -> ReadOptions<'static> {
            ReadOptions {
                batch_size: 1024,
                csv_infer_rows: 100,
                json_path: None,
            }
        }

        fn read(input: Input<'_>) -> Result<(SchemaRef, Vec<RecordBatch>)> {
            AVRO.read(&RequestContext::detached(), input, &opts(), None)
        }

        fn window_of(input: Input<'_>, offset: usize, limit: usize) -> Vec<i64> {
            let (_, batches) = AVRO
                .window(&RequestContext::detached(), input, &opts(), offset, limit)
                .unwrap();
            ids(&batches)
        }

        /// The first column of `batches`, a long.
        fn ids(batches: &[RecordBatch]) -> Vec<i64> {
            batches
                .iter()
                .flat_map(|b| {
                    b.column(0)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap()
                        .values()
                        .to_vec()
                })
                .collect()
        }

        /// Column `name` of `batches`, each value as the grid shows it.
        fn shown(batches: &[RecordBatch], name: &str) -> Vec<String> {
            let opts = FormatOptions::default().with_null("∅");
            let mut out = Vec::new();
            for b in batches {
                let column = b.column_by_name(name).unwrap();
                let f = ArrayFormatter::try_new(column.as_ref(), &opts).unwrap();
                out.extend((0..column.len()).map(|i| f.value(i).to_string()));
            }
            out
        }

        fn error<T: std::fmt::Debug>(r: Result<T>) -> String {
            r.unwrap_err().to_string()
        }

        /// `f`'s answer, from a thread of 2 MiB of stack, or a failure if it gives none in time.
        fn within<T: Send + 'static>(f: impl FnOnce() -> T + Send + 'static) -> T {
            let (tx, rx) = mpsc::channel();
            std::thread::Builder::new()
                .stack_size(2 << 20)
                .spawn(move || {
                    let _ = tx.send(f());
                })
                .unwrap();
            rx.recv_timeout(Duration::from_secs(60))
                .expect("it answers within a minute, without a panic")
        }

        const SYNC: [u8; 16] = [7; 16];

        /// One long column, `id`.
        const LONGS: &str =
            r#"{"type":"record","name":"R","fields":[{"name":"id","type":"long"}]}"#;

        /// A file with `meta` in its header, then each block's count and bytes, as given.
        fn file(meta: &[(&str, &[u8])], blocks: &[(i64, &[u8])]) -> Vec<u8> {
            let mut out = MAGIC.to_vec();
            if !meta.is_empty() {
                put_long(&mut out, meta.len() as i64);
                for (key, value) in meta {
                    put_bytes(&mut out, key.as_bytes());
                    put_bytes(&mut out, value);
                }
            }
            put_long(&mut out, 0);
            out.extend_from_slice(&SYNC);
            for (count, data) in blocks {
                put_long(&mut out, *count);
                put_bytes(&mut out, data);
                out.extend_from_slice(&SYNC);
            }
            out
        }

        /// A file of `schema`, its blocks not compressed.
        fn plain(schema: &str, blocks: &[(i64, &[u8])]) -> Vec<u8> {
            file(&[("avro.schema", schema.as_bytes())], blocks)
        }

        /// `values` as Avro writes longs, one after another.
        fn longs(values: &[i64]) -> Vec<u8> {
            let mut out = Vec::new();
            for v in values {
                put_long(&mut out, *v);
            }
            out
        }

        fn deflated(data: &[u8]) -> Vec<u8> {
            let mut e =
                flate2::write::DeflateEncoder::new(Vec::new(), flate2::Compression::default());
            e.write_all(data).unwrap();
            e.finish().unwrap()
        }

        /// `data` as an Avro snappy block holds it: compressed, then its CRC-32, big-endian.
        fn snappy(data: &[u8]) -> Vec<u8> {
            let mut out = snap::raw::Encoder::new().compress_vec(data).unwrap();
            out.extend_from_slice(&crc32fast::hash(data).to_be_bytes());
            out
        }

        /// fastavro's file of every kind of value: each column typed as Arrow types it, each value
        /// as the grid shows it.
        #[test]
        fn values_keep_their_logical_types() {
            let path = fixture("types.avro");
            let (schema, batches) = read(Input::File(&path)).unwrap();
            let types: Vec<(String, String, bool)> = schema
                .fields()
                .iter()
                .map(|f| {
                    (
                        f.name().clone(),
                        format!("{}", f.data_type()),
                        f.is_nullable(),
                    )
                })
                .collect();
            let want = [
                ("id", "Int64", false),
                ("name", "Utf8", false),
                ("score", "Float64", true),
                ("active", "Boolean", false),
                ("small", "Int32", false),
                ("ratio", "Float32", false),
                ("amount", "Decimal128(10, 2)", false),
                ("price", "Decimal128(12, 3)", false),
                ("uid", "FixedSizeBinary(16)", false),
                ("day", "Date32", false),
                ("at_ms", "Timestamp(ms, \"+00:00\")", false),
                ("at_us", "Timestamp(µs, \"+00:00\")", false),
                ("local_ms", "Timestamp(ms)", false),
                ("local_us", "Timestamp(µs)", false),
                ("clock", "Time32(ms)", false),
                ("color", "Dictionary(Int32, Utf8)", false),
            ];
            for (got, (name, t, nullable)) in types.iter().zip(want) {
                assert_eq!(
                    (got.0.as_str(), got.1.as_str(), got.2),
                    (name, t, nullable),
                    "{name}"
                );
            }
            assert_eq!(schema.fields().len(), 22);
            assert_eq!(
                format!("{}", schema.field_with_name("choice").unwrap().data_type()),
                "Struct(\"long\": Int64, \"string\": Utf8)"
            );
            assert_eq!(read_rows(&batches), 5);
            assert_eq!(shown(&batches, "score")[1..3], ["10.5", "∅"]);
            assert_eq!(shown(&batches, "amount")[3], "-12342.67");
            assert_eq!(shown(&batches, "price")[0], "-1.500");
            assert_eq!(
                shown(&batches, "uid")[1],
                "123456789abcdef0123456789abcdef1"
            );
            assert_eq!(shown(&batches, "day")[4], "2026-01-05");
            assert_eq!(shown(&batches, "at_ms")[0], "2026-03-04T05:06:07.008Z");
            assert_eq!(shown(&batches, "at_us")[1], "2026-03-04T05:06:07.000124Z");
            assert_eq!(shown(&batches, "local_us")[2], "2026-07-01T12:00:00.000002");
            assert_eq!(shown(&batches, "clock")[1], "13:14:15.016");
            assert_eq!(
                shown(&batches, "color"),
                ["RED", "GREEN", "BLUE", "RED", "GREEN"]
            );
            assert_eq!(shown(&batches, "tags")[2], "[t0, t1]");
            assert_eq!(shown(&batches, "attrs")[2], "{k0: 0, k1: 10}");
            assert_eq!(shown(&batches, "point")[1], "{x: 1.0, y: -1.0}");
            assert_eq!(
                shown(&batches, "choice")[..3],
                ["∅", "{long: 7, string: ∅}", "{long: ∅, string: seven}"]
            );
            assert_eq!(shown(&batches, "raw")[1], "01020304");
            assert_eq!(shown(&batches, "blob")[2], "00ff00ff");
        }

        fn read_rows(batches: &[RecordBatch]) -> usize {
            batches.iter().map(|b| b.num_rows()).sum()
        }

        /// A union of more types than one and null is a struct of a field for each, wherever it
        /// is — in a record, an array, a map — and writes as JSON as any struct does.
        #[test]
        fn a_union_is_a_struct_of_its_types() {
            let schema_json = r#"{"type":"record","name":"U","fields":[
                {"name":"u","type":["null","long","string"]},
                {"name":"a","type":{"type":"array","items":["long","string"]}},
                {"name":"m","type":{"type":"map","values":["long","string"]}},
                {"name":"r","type":{"type":"record","name":"In","fields":[{"name":"v","type":["long","string"]}]}}
            ]}"#;
            let mut rows = Vec::new();
            // {u: "x", a: [5, "y"], m: {k: 9}, r: {v: "z"}}
            put_long(&mut rows, 2);
            put_bytes(&mut rows, b"x");
            put_long(&mut rows, 2);
            put_long(&mut rows, 0);
            put_long(&mut rows, 5);
            put_long(&mut rows, 1);
            put_bytes(&mut rows, b"y");
            put_long(&mut rows, 0);
            put_long(&mut rows, 1);
            put_bytes(&mut rows, b"k");
            put_long(&mut rows, 0);
            put_long(&mut rows, 9);
            put_long(&mut rows, 0);
            put_long(&mut rows, 1);
            put_bytes(&mut rows, b"z");
            // {u: null, a: [], m: {}, r: {v: 3}}
            rows.extend(longs(&[0, 0, 0, 0, 3]));
            let bytes = plain(schema_json, &[(2, &rows)]);
            let (schema, batches) = read(Input::Bytes(&bytes)).unwrap();
            assert_eq!(schema, batches[0].schema());
            let mut writer = arrow_json::ArrayWriter::new(Vec::new());
            writer
                .write_batches(&batches.iter().collect::<Vec<_>>())
                .unwrap();
            writer.finish().unwrap();
            assert_eq!(
                String::from_utf8(writer.into_inner()).unwrap(),
                r#"[{"u":{"string":"x"},"a":[{"long":5},{"string":"y"}],"m":{"k":{"long":9}},"r":{"v":{"string":"z"}}},{"a":[],"m":{},"r":{"v":{"long":3}}}]"#
            );
            // The null branch is the struct's null, not a field's.
            let u = batches[0].column_by_name("u").unwrap();
            assert_eq!((u.null_count(), u.as_struct().num_columns()), (1, 2));
        }

        /// The same 300 rows in each of Avro's codecs read alike, and are counted from the blocks'
        /// heads. A build without `compression` names it for the three codecs it needs.
        #[test]
        fn every_codec_reads_the_same_rows() {
            let null = fixture("cities.null.avro");
            let (schema, batches) = read(Input::File(&null)).unwrap();
            assert_eq!(ids(&batches), (0..300).collect::<Vec<_>>());
            let cities = shown(&batches, "city");
            assert_eq!(cities[..3], ["Lisbon", "Paris", "Kyoto"]);
            assert_eq!(cities[299], "Perth");
            let population = shown(&batches, "population");
            assert_eq!(population[..3], ["∅", "1000", "2000"]);
            assert_eq!(population[7], "∅");
            for codec in ["null", "deflate", "snappy", "zstandard", "bzip2", "xz"] {
                let path = fixture(&format!("cities.{codec}.avro"));
                assert_eq!(row_count(Input::File(&path)).unwrap(), Some(300), "{codec}");
                let got = read(Input::File(&path));
                if cfg!(feature = "compression") || ["null", "deflate", "snappy"].contains(&codec) {
                    let (got_schema, got) = got.unwrap();
                    assert_eq!(got_schema, schema, "{codec}");
                    assert_eq!(got, batches, "{codec}");
                } else {
                    let err = error(got);
                    assert!(err.contains("`compression` feature"), "{codec}: {err}");
                }
            }
        }

        /// A window starts at the block holding its first row and reads no further than the block
        /// holding its last: from a file, from bytes held, and from an object in a store, by one
        /// ranged request.
        #[test]
        fn a_window_reads_the_blocks_it_covers() {
            let path = fixture("cities.snappy.avro");
            let bytes = std::fs::read(&path).unwrap();
            for (offset, limit) in [
                (0, 0),
                (0, 1),
                (0, 1000),
                (1, 18),
                (19, 3),
                (150, 25),
                (299, 5),
                (300, 5),
                (5000, 5),
            ] {
                let want: Vec<i64> = (offset as i64..300).take(limit).collect();
                assert_eq!(window_of(Input::File(&path), offset, limit), want);
                assert_eq!(window_of(Input::Bytes(&bytes), offset, limit), want);
            }

            let object = MemObject::new("s3://avro/window.avro", "v1", bytes.clone());
            assert_eq!(row_count(Input::Object(&object)).unwrap(), Some(300));
            // Read whole, once, to find its blocks.
            assert_eq!(object.requests(), [Some(0..bytes.len() as u64)]);
            object.reset();
            assert_eq!(
                window_of(Input::Object(&object), 150, 10),
                (150..160).collect::<Vec<_>>()
            );
            let requests = object.requests();
            assert_eq!(requests.len(), 1, "{requests:?}");
            let range = requests[0].clone().unwrap();
            assert!(
                range.start > 0 && range.end < bytes.len() as u64,
                "{range:?}"
            );
            assert!(
                object.taken() < bytes.len() as u64 / 4,
                "{}",
                object.taken()
            );
        }

        /// An object too large to read whole for its blocks is not counted, and a window is read
        /// from its first block on, as far as it needs.
        #[test]
        fn a_large_object_is_read_front_to_back() {
            let bytes = std::fs::read(fixture("cities.deflate.avro")).unwrap();
            let object = MemObject::new("s3://avro/large.avro", "v1", bytes.clone())
                .claiming(SMALL_OBJECT + 1);
            assert_eq!(row_count(Input::Object(&object)).unwrap(), None);
            assert_eq!(object.requests().len(), 1);
            object.reset();
            assert_eq!(
                window_of(Input::Object(&object), 150, 10),
                (150..160).collect::<Vec<_>>()
            );
            assert_eq!(object.requests().len(), 1);
            let (_, all) = read(Input::Object(&object)).unwrap();
            assert_eq!(ids(&all), (0..300).collect::<Vec<_>>());
        }

        /// SQL's pass: every row, in batches no larger than asked; it stops when told; and it reads
        /// nothing when the file is not the one the query was planned on.
        #[test]
        fn a_pass_hands_over_every_row_in_batches() {
            let path = fixture("cities.deflate.avro");
            let planned = schema(Input::File(&path)).unwrap();
            let opts = ReadOptions {
                batch_size: 7,
                ..opts()
            };
            let mut got = Vec::new();
            pass(Input::File(&path), &opts, &planned, &mut |b| {
                got.push(b);
                true
            })
            .unwrap();
            assert!(got.iter().all(|b| b.num_rows() <= 7));
            assert_eq!(ids(&got), (0..300).collect::<Vec<_>>());

            let mut taken = 0;
            pass(Input::File(&path), &opts, &planned, &mut |_| {
                taken += 1;
                taken < 3
            })
            .unwrap();
            assert_eq!(taken, 3);

            let other = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
            let err = pass(Input::File(&path), &opts, &other, &mut |_| true).unwrap_err();
            assert!(matches!(err, EngineError::Query(_)), "{err}");
        }

        /// Bytes after a block's rows are passed over, not decoded forever, and so is a block that
        /// holds bytes and no rows.
        #[test]
        fn bytes_past_a_blocks_rows_are_passed_over() {
            let mut trailing = longs(&[5]);
            trailing.extend_from_slice(&[2, 4, 6]);
            let bytes = plain(LONGS, &[(1, &trailing), (0, &[2]), (2, &longs(&[6, 7]))]);
            let (count, rows) = within(move || {
                let count = row_count(Input::Bytes(&bytes)).unwrap();
                (count, ids(&read(Input::Bytes(&bytes)).unwrap().1))
            });
            assert_eq!(count, Some(3));
            assert_eq!(rows, [5, 6, 7]);
        }

        /// A block that holds no rows is a block walked all the same: past [`MAX_BLOCKS`] of them
        /// the file is not walked, and its count is not known.
        #[test]
        fn blocks_of_no_rows_count_against_the_walk() {
            let mut blocks: Vec<(i64, &[u8])> = vec![(0, &[]); MAX_BLOCKS];
            let row = longs(&[5]);
            blocks.push((1, &row));
            let bytes = plain(LONGS, &blocks);
            let count = within(move || row_count(Input::Bytes(&bytes)).unwrap());
            assert_eq!(count, None);
        }

        /// A long's tenth byte holds its 64th bit: any more is refused, not dropped.
        #[test]
        fn a_long_past_64_bits_is_refused() {
            let mut ten = vec![0xff; 9];
            ten.push(0x01);
            assert!(Framed::new(ten.as_slice(), 0).long().is_ok());
            let mut over = vec![0xff; 9];
            over.push(0x02);
            let err = Framed::new(over.as_slice(), 0).long().unwrap_err();
            assert_eq!(err.kind(), ErrorKind::InvalidData, "{err}");
        }

        /// An object that is only a header reads as no rows in a pass, and one of no bytes is
        /// empty: neither asks its store for a range that holds no bytes.
        #[test]
        fn an_object_of_no_blocks_or_no_bytes_asks_for_no_empty_range() {
            let header = plain(LONGS, &[]);
            let object = MemObject::new("s3://b/none.avro", "v1", header);
            let schema = schema(Input::Object(&object)).unwrap();
            let mut rows = 0;
            pass(Input::Object(&object), &opts(), &schema, &mut |b| {
                rows += b.num_rows();
                true
            })
            .unwrap();
            assert_eq!(rows, 0);
            assert!(object
                .requests()
                .iter()
                .all(|r| r.as_ref().is_none_or(|r| r.start < r.end)));

            let empty = MemObject::new("s3://b/empty.avro", "v1", Vec::new());
            let err = error(schema_of(Input::Object(&empty)));
            assert!(err.contains("it is empty"), "{err}");
            assert!(empty.requests().is_empty(), "{:?}", empty.requests());
        }

        fn schema_of(input: Input<'_>) -> Result<SchemaRef> {
            schema(input)
        }

        /// A block that says it holds more rows than bytes is refused as the file is walked, so
        /// no count is reckoned by it.
        #[test]
        fn a_count_past_a_blocks_bytes_is_refused_when_walked() {
            let bytes = plain(LONGS, &[(5, &longs(&[1]))]);
            let err = error(row_count(Input::Bytes(&bytes)));
            assert!(err.contains("more rows than it has bytes for"), "{err}");
        }

        /// An object whose reader cancels `token` once it has handed over a block's worth.
        #[derive(Debug)]
        struct Cancelling {
            object: MemObject,
            token: CancelToken,
        }

        impl RemoteObject for Cancelling {
            fn uri(&self) -> &str {
                self.object.uri()
            }
            fn identity(&self) -> &str {
                self.object.identity()
            }
            fn size(&self) -> u64 {
                self.object.size()
            }
            fn version(&self) -> &str {
                self.object.version()
            }
            fn open(&self, range: Option<Range<u64>>) -> Result<Box<dyn BufRead + Send + '_>> {
                struct Reader<'a> {
                    inner: Box<dyn BufRead + Send + 'a>,
                    token: &'a CancelToken,
                    taken: u64,
                }
                impl Read for Reader<'_> {
                    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
                        let n = self.inner.read(buf)?;
                        self.consume_count(n);
                        Ok(n)
                    }
                }
                impl Reader<'_> {
                    fn consume_count(&mut self, n: usize) {
                        self.taken += n as u64;
                        if self.taken > 64 * 1024 {
                            self.token.cancel();
                        }
                    }
                }
                impl BufRead for Reader<'_> {
                    fn fill_buf(&mut self) -> std::io::Result<&[u8]> {
                        self.inner.fill_buf()
                    }
                    fn consume(&mut self, n: usize) {
                        self.inner.consume(n);
                        self.consume_count(n);
                    }
                }
                Ok(Box::new(Reader {
                    inner: self.object.open(range)?,
                    token: &self.token,
                    taken: 0,
                }))
            }
        }

        /// Blocks of no rows passed over to reach a window are each a point the read stops at
        /// when it is cancelled, not only the blocks that hold rows.
        #[test]
        fn a_read_passing_over_blocks_of_no_rows_stops_when_cancelled() {
            let empty = vec![0u8; 64 * 1024];
            let mut blocks: Vec<(i64, &[u8])> = vec![(0, &empty); 80];
            let row = longs(&[5]);
            blocks.push((1, &row));
            let bytes = plain(LONGS, &blocks);
            assert!(
                bytes.len() as u64 > SMALL_OBJECT,
                "not walked, so read front to back"
            );
            let token = CancelToken::new();
            let object = Cancelling {
                object: MemObject::new("s3://b/empty.avro", "v1", bytes),
                token: token.clone(),
            };
            let ctx = RequestContext::detached().with_cancel(token);
            let got = AVRO.window(&ctx, Input::Object(&object), &opts(), 0, 1);
            assert!(
                matches!(got, Err(EngineError::Cancelled(_))),
                "{:?}",
                got.map(|(_, b)| ids(&b))
            );
        }

        /// A block that says it holds more rows than are in it is the file's failure.
        #[test]
        fn a_block_short_of_its_rows_is_refused() {
            // More rows than bytes.
            let bytes = plain(LONGS, &[(3, &longs(&[1]))]);
            let err = within(move || error(read(Input::Bytes(&bytes))));
            assert!(err.contains("more rows than it has bytes for"), "{err}");
            // Bytes enough, rows not: the second long never ends.
            let bytes = plain(LONGS, &[(2, &[2, 0x80])]);
            let err = within(move || error(read(Input::Bytes(&bytes))));
            assert!(
                err.starts_with("unsupported format: not an Avro file: a block"),
                "{err}"
            );
            // A string longer than its block.
            let strings = r#"{"type":"record","name":"S","fields":[{"name":"s","type":"string"}]}"#;
            let bytes = plain(strings, &[(2, &[40, b'a', b'b'])]);
            let err = within(move || error(read(Input::Bytes(&bytes))));
            assert!(err.contains("not an Avro file: a block"), "{err}");
        }

        /// A schema whose rows, or whose arrays' items, are written in no bytes is refused at the
        /// header: a count in the data would say alone how long decoding runs. Each file here
        /// holds one row of a few bytes that says it holds an array of 2^62 nulls.
        #[test]
        fn what_is_written_in_no_bytes_is_refused() {
            let record =
                |fields: &str| format!(r#"{{"type":"record","name":"R","fields":[{fields}]}}"#);
            // An array of 2^62 items, then the end of the array.
            let mut huge = Vec::new();
            put_long(&mut huge, 1 << 62);
            put_long(&mut huge, 0);
            let then = |before: &[u8]| [before, &huge].concat();
            let mut keyed = Vec::new();
            put_long(&mut keyed, 1);
            put_bytes(&mut keyed, b"k");
            for (schema, row, why) in [
                (
                    record(r#"{"name":"n","type":"null"}"#),
                    vec![0],
                    "rows are written in no bytes",
                ),
                (record(""), vec![0], "rows are written in no bytes"),
                (
                    record(
                        r#"{"name":"r","type":{"type":"record","name":"E","fields":[{"name":"n","type":"null"}]}}"#,
                    ),
                    vec![0],
                    "rows are written in no bytes",
                ),
                (
                    record(r#"{"name":"a","type":{"type":"array","items":"null"}}"#),
                    then(&[]),
                    "column `a` is an array",
                ),
                (
                    record(
                        r#"{"name":"id","type":"long"},{"name":"b","type":{"type":"array","items":{"type":"record","name":"E","fields":[]}}}"#,
                    ),
                    then(&[0]),
                    "column `b` is an array",
                ),
                (
                    record(
                        r#"{"name":"m","type":{"type":"map","values":{"type":"array","items":"null"}}}"#,
                    ),
                    [then(&keyed), vec![0]].concat(),
                    "column `m` is an array",
                ),
                (
                    record(r#"{"name":"u","type":["null",{"type":"array","items":"null"}]}"#),
                    then(&[2]),
                    "column `u` is an array",
                ),
            ] {
                let bytes = plain(&schema, &[(1, &row)]);
                let err = within(move || error(read(Input::Bytes(&bytes))));
                assert!(err.contains(why), "{schema}: {err}");
            }
            // A block of such rows says more of them than it has bytes for.
            let nulls = record(r#"{"name":"n","type":"null"}"#);
            let bytes = plain(&nulls, &[(i64::MAX, &[0])]);
            assert!(error(read(Input::Bytes(&bytes))).contains("no bytes"));
            // A map of nulls is not: each entry is written with its key. (arrow-avro 58 cannot
            // decode one, and says so: that is its block's failure, not the header's.)
            let map = record(r#"{"name":"m","type":{"type":"map","values":"null"}}"#);
            assert!(schema(Input::Bytes(&plain(&map, &[]))).is_ok());
        }

        /// A block inflates to no more than [`MAX_BLOCK`] bytes, whatever its codec.
        #[test]
        fn a_block_is_inflated_no_further_than_its_limit() {
            let mut e = flate2::write::DeflateEncoder::new(Vec::new(), flate2::Compression::best());
            std::io::copy(&mut std::io::repeat(0).take(MAX_BLOCK + 1), &mut e).unwrap();
            let bomb = e.finish().unwrap();
            assert!(bomb.len() < 1 << 20);
            let bytes = file(
                &[
                    ("avro.schema", LONGS.as_bytes()),
                    ("avro.codec", b"deflate"),
                ],
                &[(1, &bomb)],
            );
            let err = within(move || read(Input::Bytes(&bytes)).unwrap_err());
            assert!(matches!(err, EngineError::TooLarge(_)), "{err}");
            assert!(err.to_string().contains("more than 64 MiB"), "{err}");

            // Snappy says how long it inflates to: one that says too long is not inflated.
            let mut claim = Vec::new();
            put_varint(&mut claim, MAX_BLOCK + 1);
            claim.extend_from_slice(&[0; 8]);
            assert_eq!(
                inflate(Compression::Snappy, &claim, MAX_BLOCK).unwrap(),
                None
            );
            // Each codec holds to the cap it is given.
            let data = longs(&(0..1000).collect::<Vec<_>>());
            for (compression, block) in [
                (Compression::Null, data.clone()),
                (Compression::Deflate, deflated(&data)),
                (Compression::Snappy, snappy(&data)),
            ] {
                let cap = data.len() as u64;
                assert_eq!(
                    inflate(compression, &block, cap).unwrap().as_deref(),
                    Some(data.as_slice())
                );
                assert_eq!(inflate(compression, &block, cap - 1).unwrap(), None);
            }
            // A block that says it is larger than the limit is not read.
            let mut huge = plain(LONGS, &[]);
            put_long(&mut huge, 1);
            put_long(&mut huge, (MAX_BLOCK + 1) as i64);
            let err = within(move || read(Input::Bytes(&huge)).unwrap_err());
            assert!(matches!(err, EngineError::TooLarge(_)), "{err}");
        }

        /// A raw varint, as snappy starts a block with its length.
        fn put_varint(out: &mut Vec<u8>, mut n: u64) {
            while n >= 0x80 {
                out.push((n as u8) | 0x80);
                n >>= 7;
            }
            out.push(n as u8);
        }

        /// A snappy block is checked against its checksum, and one too short to hold it is the
        /// file's failure.
        #[test]
        fn a_snappy_block_is_checked() {
            let snappy_file = |block: &[u8]| {
                file(
                    &[("avro.schema", LONGS.as_bytes()), ("avro.codec", b"snappy")],
                    &[(2, block)],
                )
            };
            let good = snappy(&longs(&[3, 4]));
            assert_eq!(
                ids(&read(Input::Bytes(&snappy_file(&good))).unwrap().1),
                [3, 4]
            );
            let mut bad = good.clone();
            *bad.last_mut().unwrap() ^= 1;
            let err = error(read(Input::Bytes(&snappy_file(&bad))));
            assert!(err.contains("fails its checksum"), "{err}");
            let err = error(read(Input::Bytes(&snappy_file(&[1, 2, 3]))));
            assert!(err.contains("shorter than its checksum"), "{err}");
            let err = error(read(Input::Bytes(&snappy_file(&[0xff, 0xff, 1, 2, 3, 4]))));
            assert!(err.contains("snappy block cannot be inflated"), "{err}");
        }

        /// Each block ends with the header's marker; one that does not is the file's failure,
        /// whether the file is walked for its blocks or read front to back.
        #[test]
        fn a_block_must_end_with_the_sync_marker() {
            let mut bytes = plain(LONGS, &[(1, &longs(&[1])), (1, &longs(&[2]))]);
            let last = bytes.len() - 1;
            bytes[last] ^= 1;
            let err = error(row_count(Input::Bytes(&bytes)));
            assert!(err.contains("sync marker"), "{err}");
            let object =
                MemObject::new("s3://avro/desynced.avro", "v1", bytes).claiming(SMALL_OBJECT + 1);
            let err = error(read(Input::Object(&object)));
            assert!(err.contains("sync marker"), "{err}");
        }

        /// Counts that cannot be, and counts that cannot be summed, are refused.
        #[test]
        fn counts_are_checked() {
            let bytes = plain(LONGS, &[(-1, &longs(&[1]))]);
            assert!(error(row_count(Input::Bytes(&bytes))).contains("fewer than nothing"));
            let one = longs(&[1]);
            let blocks = [(i64::MAX, &one[..]), (i64::MAX, &one), (i64::MAX, &one)];
            // Not compressed, a block holds a byte a row at least, so such counts are refused one
            // at a time; compressed, they are counted until they overflow.
            let err = error(row_count(Input::Bytes(&plain(LONGS, &blocks))));
            assert!(err.contains("more rows than it has bytes for"), "{err}");
            let deflated = file(
                &[
                    ("avro.schema", LONGS.as_bytes()),
                    ("avro.codec", b"deflate"),
                ],
                &blocks,
            );
            let err = error(row_count(Input::Bytes(&deflated)));
            assert!(err.contains("more rows than can be counted"), "{err}");
        }

        /// What is not an Avro file, or is not one whole, is refused, and says why.
        #[test]
        fn what_is_not_avro_says_why() {
            let cases: Vec<(Vec<u8>, &str)> = vec![
                (vec![], "it is empty"),
                (b"PAR1\0\0".to_vec(), "does not start with `Obj`"),
                (MAGIC.to_vec(), "ends inside its header"),
                (file(&[("avro.codec", b"null")], &[]), "has no schema"),
                (
                    file(&[("avro.schema", b"{")], &[]),
                    "its schema cannot be read",
                ),
                (
                    file(
                        &[("avro.schema", LONGS.as_bytes()), ("avro.codec", b"lz4")],
                        &[],
                    ),
                    "compressed with `lz4`, which is not one of Avro's codecs",
                ),
                (
                    {
                        let mut b = plain(LONGS, &[(1, &longs(&[1]))]);
                        b.truncate(b.len() - 3);
                        b
                    },
                    "ends inside a block",
                ),
            ];
            for (bytes, why) in cases {
                let err = error(schema(Input::Bytes(&bytes)).and_then(|_| {
                    row_count(Input::Bytes(&bytes))?;
                    read(Input::Bytes(&bytes))
                }));
                assert!(err.contains(why), "{why}: {err}");
            }
            // A name a file gives is clipped.
            let long = "z".repeat(10_000);
            let bytes = file(
                &[
                    ("avro.schema", LONGS.as_bytes()),
                    ("avro.codec", long.as_bytes()),
                ],
                &[],
            );
            assert!(error(schema(Input::Bytes(&bytes))).len() < 400);
            // A header claiming a gigabyte value, in a file of a few bytes, is not allocated for.
            let mut claim = MAGIC.to_vec();
            put_long(&mut claim, 1);
            put_bytes(&mut claim, b"avro.schema");
            put_long(&mut claim, 1 << 30);
            claim.extend_from_slice(b"{}");
            let err = error(schema(Input::Bytes(&claim)));
            assert!(err.contains("ends inside its header"), "{err}");
        }

        /// A header longer than [`MAX_HEADER`] is refused as too large.
        #[test]
        fn a_header_too_long_is_refused() {
            let pad = vec![b' '; MAX_HEADER as usize];
            let bytes = file(&[("avro.schema", LONGS.as_bytes()), ("pad", &pad)], &[]);
            let err = schema(Input::Bytes(&bytes)).unwrap_err();
            assert!(matches!(err, EngineError::TooLarge(_)), "{err}");
        }

        /// A schema that names itself cannot be a table, and one nested past
        /// [`MAX_SCHEMA_DEPTH`] is refused before it is parsed; neither runs a thread of 2 MiB out
        /// of stack. One nested deeply but within it is read.
        #[test]
        fn schemas_that_nest_too_far_are_refused() {
            let recursive = r#"{"type":"record","name":"Node","fields":[{"name":"v","type":"long"},{"name":"next","type":["null","Node"]}]}"#;
            let bytes = plain(recursive, &[]);
            assert!(within(move || schema(Input::Bytes(&bytes)).is_err()));

            let nested = |depth: usize| {
                let mut s = r#""long""#.to_string();
                for i in 0..depth {
                    s = format!(
                        r#"{{"type":"record","name":"R{i}","fields":[{{"name":"f","type":{s}}}]}}"#
                    );
                }
                s
            };
            let deep = plain(&nested(30), &[]);
            let err = within(move || error(schema(Input::Bytes(&deep))));
            assert!(err.contains("nests deeper than 64 levels"), "{err}");
            let deep = plain(&nested(20), &[]);
            assert!(within(move || schema(Input::Bytes(&deep)).is_ok()));
            // Brackets in a string are not nesting.
            let doc = format!(
                r#"{{"type":"record","name":"D","doc":"{}","fields":[{{"name":"id","type":"long"}}]}}"#,
                "{[\\\"".repeat(100)
            );
            assert!(schema(Input::Bytes(&plain(&doc, &[]))).is_ok());
        }

        /// A panic in the decoder fails the file it read, not the thread reading it.
        #[test]
        fn a_panic_in_the_decoder_is_the_files_failure() {
            let err = error(caught("a block", || -> Result<()> {
                panic!("decoder bug")
            }));
            assert!(
                err.contains("the decoder failed on a block (it panicked)"),
                "{err}"
            );
        }

        /// Every byte of a real file changed, and the file cut short at every byte: each is read
        /// to rows or to an error, never a hang or a panic past the reader.
        #[test]
        fn a_damaged_file_never_hangs_or_panics() {
            let original = std::fs::read(fixture("types.avro")).unwrap();
            let outcomes = within(move || {
                let (mut ok, mut failed) = (0, 0);
                let mut tally = |bytes: &[u8]| {
                    let read = read(Input::Bytes(bytes)).and_then(|(_, batches)| {
                        row_count(Input::Bytes(bytes))?;
                        Ok(batches)
                    });
                    match read {
                        Ok(_) => ok += 1,
                        Err(_) => failed += 1,
                    }
                };
                for at in 0..original.len() {
                    for flip in [0xff, 0x80, 0x01] {
                        let mut bytes = original.clone();
                        bytes[at] ^= flip;
                        tally(&bytes);
                    }
                    tally(&original[..at]);
                }
                (ok, failed)
            });
            assert!(outcomes.1 > 0, "{outcomes:?}");
        }

        /// What a block costs to decode on its own: a decoder built for it. Timed against the
        /// same rows in one block. Run by hand.
        #[test]
        #[ignore]
        fn a_block_costs_a_decoder() {
            let fields: Vec<String> = (0..50)
                .map(|i| match i % 3 {
                    0 => format!(r#"{{"name":"l{i}","type":"long"}}"#),
                    1 => format!(r#"{{"name":"s{i}","type":"string"}}"#),
                    _ => format!(r#"{{"name":"d{i}","type":["null","double"]}}"#),
                })
                .collect();
            let schema_json = format!(
                r#"{{"type":"record","name":"Wide","fields":[{}]}}"#,
                fields.join(",")
            );
            let mut row = Vec::new();
            for i in 0..50 {
                match i % 3 {
                    0 => put_long(&mut row, i),
                    1 => put_bytes(&mut row, b"some text"),
                    _ => {
                        put_long(&mut row, 1);
                        row.extend_from_slice(&1.5f64.to_le_bytes());
                    }
                }
            }
            for rows_a_block in [1usize, 10, 100, 1000] {
                let blocks = 10_000 / rows_a_block;
                let data = row.repeat(rows_a_block);
                let all: Vec<(i64, &[u8])> = (0..blocks)
                    .map(|_| (rows_a_block as i64, data.as_slice()))
                    .collect();
                let bytes = plain(&schema_json, &all);
                let started = std::time::Instant::now();
                let (_, batches) = read(Input::Bytes(&bytes)).unwrap();
                assert_eq!(read_rows(&batches), 10_000);
                eprintln!(
                    "{blocks} blocks of {rows_a_block} rows: {:?}",
                    started.elapsed()
                );
            }
        }
    }
}
