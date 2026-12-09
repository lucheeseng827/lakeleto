//! Excel and OpenDocument spreadsheets (`.xlsx`, `.xlsm`, `.xlsb`, `.xls`, `.ods`), read by
//! `calamine`, behind the `excel` feature: a build without it names the feature.
//!
//! A workbook is read from its first sheet that holds cells, and which sheet that was is said
//! ([`FileSchema::read_as`]), with the workbook's other sheets.
//! - **The header** is the widest of the rows of text above the sheet's typed rows, so a title
//!   above the names (or a first, narrower row of names, as `default of credit card clients.xls`
//!   has) is skipped, and a row of text below them is data. Text running past ten rows, or making
//!   up the sheet, has its first row as the header. A sheet that starts with numbers has no
//!   header, and its columns are `column_1`….
//! - **A column's type** is its cells': whole numbers are `Int64`, other numbers `Float64`, dates
//!   `Timestamp`, booleans `Boolean`, and a column that mixes kinds is text, each cell as written.
//!   An error cell (`#N/A`) and an empty one are null. Empty rows are skipped.
//!
//! A workbook is read whole into memory, so it is held to [`MAX_BYTES`] as stored, and a zipped
//! workbook (all but `.xls`) to the same inflated: by the sizes its directory declares, before
//! `calamine` opens it, which the `zip` crate holds each member to as it inflates.
//!
//! `calamine` then holds a sheet as a dense grid from its first value to its last, so two values
//! far apart would make a file of a few hundred bytes gigabytes of cells. A workbook is read by
//! the reader its bytes are for, and a sheet's grids, and the text it copies into them, are held
//! to 256 MiB unless they are dense enough and the text is what the file writes, near enough
//! (`grid::Grids::check`): an `.xlsx` or `.xlsb` sheet as its cells are read,
//! and an `.xls` or `.ods` workbook, all of whose sheets `calamine` builds at open, counted from
//! the file before it is opened.

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;

use super::{FileSchema, FormatReader, Input, Pass, ReadOptions, SqlSupport};
use crate::context::RequestContext;
use crate::error::Result;
use crate::source::{Codec, Format};

/// The most bytes a workbook is read from, stored, and inflated for a zipped one.
#[cfg_attr(not(feature = "excel"), allow(dead_code))]
pub(crate) const MAX_BYTES: u64 = 512 * 1024 * 1024;

/// The Excel reader — see the module docs.
pub(crate) struct Excel;

pub(crate) static EXCEL: Excel = Excel;

impl FormatReader for Excel {
    fn format(&self) -> Format {
        Format::Excel
    }

    fn extensions(&self) -> &'static [&'static str] {
        &["xlsx", "xlsm", "xlsb", "xls", "ods"]
    }

    fn built(&self) -> bool {
        cfg!(feature = "excel")
    }

    /// A workbook in a store is handed over as the object, not its bytes: read whole all the
    /// same, but by its version, so it is parsed once a version as a file is.
    fn streams_objects(&self) -> bool {
        true
    }

    /// DataFusion has no spreadsheet reader: a pass through this one per query.
    fn sql(&self, _codec: Option<Codec>) -> SqlSupport {
        SqlSupport::Streamed(pass)
    }

    fn schema(&self, input: Input<'_>, _opts: &ReadOptions<'_>) -> Result<FileSchema> {
        let sheet = imp::Sheet::cached(input)?;
        Ok(FileSchema {
            schema: sheet.schema(),
            records_path: None,
            read_as: Some(sheet.describe()),
        })
    }

    fn read(
        &self,
        ctx: &RequestContext,
        input: Input<'_>,
        opts: &ReadOptions<'_>,
        row_limit: Option<usize>,
    ) -> Result<(SchemaRef, Vec<RecordBatch>)> {
        let sheet = imp::Sheet::cached(input)?;
        let schema = sheet.schema();
        let mut out = Vec::new();
        let mut rows = 0usize;
        let size = super::batch_size_for(opts, row_limit);
        sheet.batches(size, &mut |batch| {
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

/// SQL's pass over a workbook's sheet.
fn pass(
    input: Input<'_>,
    opts: &ReadOptions<'_>,
    _schema: &SchemaRef,
    each: &mut dyn FnMut(RecordBatch) -> bool,
) -> Result<Pass> {
    imp::Sheet::cached(input)?.batches(opts.batch_size, each)?;
    Ok(Pass::Done)
}

#[cfg(not(feature = "excel"))]
mod imp {
    use super::*;
    use crate::error::EngineError;

    /// A build without `excel` reads no workbook: it says how to.
    pub(super) struct Sheet;

    impl Sheet {
        pub(super) fn cached(input: Input<'_>) -> Result<Sheet> {
            let what = match input {
                Input::File(path) => path.display().to_string(),
                Input::Bytes(_) => "this workbook".to_string(),
                Input::Object(object) => object.uri().to_string(),
            };
            Err(EngineError::UnsupportedFormat {
                detail: format!(
                    "{what} is a spreadsheet: reading one needs the `excel` feature \
                     (`cargo install lakeleto --features excel`), which the release binaries and \
                     the image have"
                ),
            })
        }

        pub(super) fn schema(&self) -> SchemaRef {
            unreachable!("no sheet is read without `excel`")
        }

        pub(super) fn describe(&self) -> String {
            unreachable!("no sheet is read without `excel`")
        }

        pub(super) fn batches(
            &self,
            _size: usize,
            _each: &mut dyn FnMut(RecordBatch) -> bool,
        ) -> Result<()> {
            unreachable!("no sheet is read without `excel`")
        }
    }
}

#[cfg(feature = "excel")]
mod imp {
    use std::io::{Cursor, Read};
    use std::sync::Arc;

    use arrow_array::builder::{
        BooleanBuilder, Float64Builder, Int64Builder, StringBuilder, TimestampMillisecondBuilder,
    };
    use arrow_array::ArrayRef;
    use arrow_schema::{DataType, Field, Schema, TimeUnit};
    use calamine::{Cell, Data, DataRef, Ods, Range, Reader, Xls, Xlsb, Xlsx};

    use super::*;
    use crate::error::EngineError;
    use crate::format::grid::{self, Grids, GRID_BUDGET};
    use crate::format::{Version, Weighed};

    /// The most bytes of parsed sheets kept between reads: a workbook is parsed once a version,
    /// not for every window of rows the grid asks for, schema, count or SQL pass.
    const SHEET_BUDGET: usize = 256 * 1024 * 1024;

    static SHEETS: Weighed<Version, Sheet> = Weighed::new(SHEET_BUDGET);

    #[cfg(test)]
    thread_local! {
        /// Workbooks parsed on this thread, for the tests that a version is parsed once.
        static PARSED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    }

    /// Most rows of text above a sheet's typed rows taken as a title and its header: a longer run
    /// is data under the first row's names.
    const HEADER_ROWS: usize = 10;

    /// Most other sheets named in what was read.
    const LISTED: usize = 8;

    /// A non-empty row's place in the range, 0-based, and its cells.
    type Row<'a> = (usize, &'a [Data]);

    /// A column's type, from its cells.
    #[derive(Debug, Clone, Copy, PartialEq)]
    enum Kind {
        Int,
        Float,
        Bool,
        Date,
        Text,
    }

    /// One sheet's cells, as a table: calamine's range itself, read from where the data starts.
    pub(super) struct Sheet {
        name: String,
        others: Vec<String>,
        /// The row the header was found in, 1-based, if any.
        header_row: Option<usize>,
        names: Vec<String>,
        kinds: Vec<Kind>,
        range: Range<Data>,
        /// The range's row the data starts at: its non-empty rows from here on.
        first: usize,
    }

    impl Sheet {
        /// The first sheet of the workbook `input` that holds cells, as a table: parsed once a
        /// version of the file, and kept within [`SHEET_BUDGET`] when it fits. Requests that
        /// miss together wait for one parse. Bytes have no version and are parsed each time.
        ///
        /// A sheet kept from an object is handed to a later read only once that read has fetched
        /// the object's first byte, of the version kept. A store can answer the request for an
        /// object's version and refuse its bytes (S3 asks for `kms:Decrypt` only of a `GET`), and
        /// a credential that can no longer fetch an object doesn't read it from what is kept.
        pub(super) fn cached(input: Input<'_>) -> Result<Arc<Sheet>> {
            let Some(version) = Version::of(input) else {
                return Ok(Arc::new(Sheet::read(input)?));
            };
            let mut fetched = false;
            let sheet = SHEETS.get_or_load::<EngineError>(&version, || {
                fetched = true;
                let sheet = Sheet::read(input)?;
                // A file replaced while it was read is not kept under the version it had before:
                // that version would come back only with the file restored as it was, and the
                // sheet read would be another's. An object's reads are pinned to its version.
                let unmoved = Version::of(input).as_ref() == Some(&version);
                let weight = unmoved.then(|| sheet.weight());
                Ok((sheet, weight))
            })?;
            if let (false, Input::Object(object)) = (fetched, input) {
                // Of the version kept: the request asks for it, and fails for another.
                let mut first = [0u8; 1];
                object.open(Some(0..1))?.read_exact(&mut first)?;
            }
            Ok(sheet)
        }

        /// The bytes the sheet holds, about: its cells and their text.
        fn weight(&self) -> usize {
            let (height, width) = self.range.get_size();
            let text: usize = self
                .range
                .used_cells()
                .map(|(_, _, cell)| match cell {
                    Data::String(s) | Data::DateTimeIso(s) | Data::DurationIso(s) => s.capacity(),
                    _ => 0,
                })
                .sum();
            // Saturating: a sheet that weighs more than a `usize` holds is too heavy to keep.
            height
                .saturating_mul(width)
                .saturating_mul(std::mem::size_of::<Data>())
                .saturating_add(text)
        }

        /// The first sheet of the workbook `input` that holds cells, as a table.
        pub(super) fn read(input: Input<'_>) -> Result<Sheet> {
            Sheet::read_within(input, GRID_BUDGET)
        }

        /// [`Sheet::read`], its grids held to `budget` bytes ([`Grids::check`]).
        fn read_within(input: Input<'_>, budget: u64) -> Result<Sheet> {
            #[cfg(test)]
            PARSED.with(|n| n.set(n.get() + 1));
            let shown = match input {
                Input::File(path) => path.display().to_string(),
                Input::Bytes(_) => "the workbook".to_string(),
                Input::Object(object) => object.uri().to_string(),
            };
            let bytes = load(input, &shown)?;
            check_inflated(&bytes, &shown, MAX_BYTES)?;
            let (names, found) = first_sheet(&bytes, &shown, budget)?;
            let Some((name, range)) = found else {
                return Err(EngineError::UnsupportedFormat {
                    detail: format!("{shown} has no sheet with any cells"),
                });
            };
            let others = names.into_iter().filter(|n| *n != name).collect();
            Ok(table(name, others, range))
        }

        pub(super) fn schema(&self) -> SchemaRef {
            Arc::new(Schema::new(
                self.names
                    .iter()
                    .zip(&self.kinds)
                    .map(|(name, kind)| {
                        let data_type = match kind {
                            Kind::Int => DataType::Int64,
                            Kind::Float => DataType::Float64,
                            Kind::Bool => DataType::Boolean,
                            Kind::Date => DataType::Timestamp(TimeUnit::Millisecond, None),
                            Kind::Text => DataType::Utf8,
                        };
                        Field::new(name, data_type, true)
                    })
                    .collect::<Vec<_>>(),
            ))
        }

        /// Which sheet was read, where its header was, and what other sheets there are.
        pub(super) fn describe(&self) -> String {
            let mut out = format!("sheet `{}`", self.name);
            match self.header_row {
                Some(1) => {}
                Some(n) => out.push_str(&format!(", header in row {n}")),
                None => out.push_str(", with no header"),
            }
            if !self.others.is_empty() {
                let shown: Vec<String> = self
                    .others
                    .iter()
                    .take(LISTED)
                    .map(|n| format!("`{n}`"))
                    .collect();
                let more = self.others.len().saturating_sub(LISTED);
                out.push_str(&format!(
                    "; the workbook also has {}{}",
                    shown.join(", "),
                    if more > 0 {
                        format!(" and {more} more")
                    } else {
                        String::new()
                    }
                ));
            }
            out
        }

        /// The rows, `size` to a batch, handed to `each` until it returns `false`.
        pub(super) fn batches(
            &self,
            size: usize,
            each: &mut dyn FnMut(RecordBatch) -> bool,
        ) -> Result<()> {
            let schema = self.schema();
            let mut rows = self
                .range
                .rows()
                .skip(self.first)
                .filter(|row| !is_empty(row));
            loop {
                let chunk: Vec<&[Data]> = rows.by_ref().take(size.max(1)).collect();
                if chunk.is_empty() {
                    break;
                }
                let columns: Vec<ArrayRef> = self
                    .kinds
                    .iter()
                    .enumerate()
                    .map(|(j, kind)| column(*kind, chunk.iter().map(|r| r.get(j))))
                    .collect();
                let batch =
                    RecordBatch::try_new(schema.clone(), columns).map_err(EngineError::arrow)?;
                if !each(batch) {
                    break;
                }
            }
            Ok(())
        }
    }

    /// The workbook's bytes, at most [`MAX_BYTES`] of them.
    fn load(input: Input<'_>, shown: &str) -> Result<Vec<u8>> {
        let too_large = || {
            EngineError::TooLarge(format!(
                "{shown} is larger than {MAX_BYTES} bytes, the most Lakeleto reads a workbook from"
            ))
        };
        let mut out = Vec::new();
        match input {
            Input::File(path) => {
                if std::fs::metadata(path)?.len() > MAX_BYTES {
                    return Err(too_large());
                }
                std::fs::File::open(path)?.read_to_end(&mut out)?;
            }
            Input::Bytes(bytes) => {
                if bytes.len() as u64 > MAX_BYTES {
                    return Err(too_large());
                }
                out.extend_from_slice(bytes);
            }
            Input::Object(object) => {
                // By the size its store reports, before a byte is fetched; and by the bytes, should
                // that be wrong.
                if object.size() > MAX_BYTES {
                    return Err(too_large());
                }
                object
                    .open(None)?
                    .take(MAX_BYTES + 1)
                    .read_to_end(&mut out)?;
                if out.len() as u64 > MAX_BYTES {
                    return Err(too_large());
                }
            }
        }
        Ok(out)
    }

    /// A zipped workbook (`.xlsx`, `.xlsm`, `.xlsb`, `.ods`) whose members declare more than
    /// `cap` bytes inflated is refused before `calamine`, which has no limit of its own, inflates
    /// any. The declaration is what holds the bytes: the `zip` crate `calamine` reads members
    /// through refuses a member that inflates past the size it declares, so the declared total
    /// bounds the inflated one (`a_workbook_that_understates_its_size_is_refused`). A workbook that
    /// is not a ZIP (`.xls`) is its stored bytes, held to [`MAX_BYTES`] by [`load`].
    fn check_inflated(bytes: &[u8], shown: &str, cap: u64) -> Result<()> {
        let Ok(mut zip) = zip::ZipArchive::new(Cursor::new(bytes)) else {
            return Ok(());
        };
        let mut total = 0u64;
        for i in 0..zip.len() {
            if let Ok(file) = zip.by_index_raw(i) {
                total = total.saturating_add(file.size());
            }
        }
        if total > cap {
            return Err(EngineError::TooLarge(format!(
                "{shown} inflates to {total} bytes, more than {cap}, the most Lakeleto reads a \
                 workbook to"
            )));
        }
        Ok(())
    }

    /// A compound file's first bytes: an `.xls`.
    const COMPOUND: [u8; 8] = [0xD0, 0xCF, 0x11, 0xE0, 0xA1, 0xB1, 0x1A, 0xE1];

    /// A workbook's sheet names, and its first sheet holding cells. Read by the reader its bytes
    /// are for — not by trying each in turn, as `calamine` picks one, which opens anything in a
    /// compound file as an `.xls` whatever it is named — and each sheet's grids held to `budget`
    /// before they are built: an `.xlsx` or `.xlsb` sheet as its cells are read, an `.xls` or
    /// `.ods` workbook, all of whose sheets `calamine` builds at open, counted from the file first.
    fn first_sheet(bytes: &[u8], shown: &str, budget: u64) -> Result<(Vec<String>, Found)> {
        let open = || Cursor::new(bytes);
        if bytes.starts_with(&COMPOUND) {
            grid::xls(bytes, budget).map_err(|e| bad(shown, e))?.check(
                shown,
                "the workbook",
                budget,
            )?;
            return built(Xls::new(open()).map_err(|e| bad(shown, e))?, shown);
        }
        let not_xlsx = match Xlsx::new(open()) {
            Ok(mut book) => {
                let names = book.sheet_names();
                for name in &names {
                    let range = match book.worksheet_cells_reader(name) {
                        Ok(mut cells) => streamed(shown, name, budget, || cells.next_cell())?,
                        // A chart sheet: no cells, as `calamine` reads it.
                        Err(calamine::XlsxError::NotAWorksheet(_)) => None,
                        Err(e) => return Err(bad(shown, e)),
                    };
                    if let Some(range) = range {
                        return Ok((names.clone(), Some((name.clone(), range))));
                    }
                }
                return Ok((names, None));
            }
            Err(e) => e,
        };
        let not_xlsb = match Xlsb::new(open()) {
            Ok(mut book) => {
                let names = book.sheet_names();
                for name in &names {
                    let mut cells = book
                        .worksheet_cells_reader(name)
                        .map_err(|e| bad(shown, e))?;
                    if let Some(range) = streamed(shown, name, budget, || cells.next_cell())? {
                        return Ok((names.clone(), Some((name.clone(), range))));
                    }
                }
                return Ok((names, None));
            }
            Err(e) => e,
        };
        let ods =
            zip::ZipArchive::new(open()).is_ok_and(|z| z.index_for_name("mimetype").is_some());
        if !ods {
            return Err(bad(
                shown,
                format!("it reads as no .xls, .ods, .xlsx ({not_xlsx}) or .xlsb ({not_xlsb})"),
            ));
        }
        grid::ods(bytes)
            .map_err(|e| bad(shown, e))?
            .check(shown, "the workbook", budget)?;
        built(Ods::new(open()).map_err(|e| bad(shown, e))?, shown)
    }

    /// The first sheet holding cells, and its range.
    type Found = Option<(String, Range<Data>)>;

    /// The first sheet holding cells of a workbook `calamine` has built every sheet of.
    fn built<'a, R>(mut book: R, shown: &str) -> Result<(Vec<String>, Found)>
    where
        R: Reader<Cursor<&'a [u8]>>,
        R::Error: std::fmt::Display,
    {
        let names = book.sheet_names();
        for name in &names {
            let range = book.worksheet_range(name).map_err(|e| bad(shown, e))?;
            if range.used_cells().next().is_some() {
                return Ok((names.clone(), Some((name.clone(), range))));
            }
        }
        Ok((names, None))
    }

    /// A sheet read cell by cell (`.xlsx`, `.xlsb`): its values gathered as `calamine` gathers
    /// them, a shared string still the workbook's own, and built into a range only once the grid
    /// they span and the text they hold are within `budget`. `None` for a sheet with no values.
    fn streamed<'a, E: std::fmt::Display>(
        shown: &str,
        name: &str,
        budget: u64,
        mut next: impl FnMut() -> std::result::Result<Option<Cell<DataRef<'a>>>, E>,
    ) -> Result<Option<Range<Data>>> {
        let mut cells = Vec::new();
        let mut span = grid::Span::default();
        let mut text = grid::Text::default();
        while let Some(cell) = next().map_err(|e| bad(shown, e))? {
            match cell.get_value() {
                DataRef::Empty => continue,
                // A shared string is written once, and copied into each cell holding it: known
                // by where the workbook keeps it.
                DataRef::SharedString(s) => text.shared(true, s.as_ptr() as u64, s.len() as u64),
                DataRef::String(s) | DataRef::DateTimeIso(s) | DataRef::DurationIso(s) => text.own(
                    grid::Credit {
                        cell: true,
                        bytes: true,
                    },
                    s.len() as u64,
                ),
                _ => {}
            }
            span.add(cell.get_position());
            cells.push(cell);
        }
        if cells.is_empty() {
            return Ok(None);
        }
        let mut grids = text.in_grids(Grids {
            cells: span.cells(),
            written: cells.len() as u64,
            ..Grids::default()
        });
        // Where what the sheet writes could decide the check, credited by place: a cell the sheet
        // writes again (`<c r="A1">` twice) is built once. Past what `calamine` builds, it would
        // refuse the range: refused by the check instead, as too large.
        if grids.turns_on_credit(budget) {
            if let Some(mut values) = grid::Places::of(&span) {
                grids.written = 0;
                grids.texts = 0;
                // The strings' places are made at the first string, a cleared copy of the values':
                // a sheet of numbers needs none, and a sheet of text cannot fail to count it.
                let mut strings: Option<grid::Places> = None;
                for cell in &cells {
                    let at = cell.get_position();
                    grids.written += u64::from(values.first(at));
                    let string = matches!(
                        cell.get_value(),
                        DataRef::SharedString(_)
                            | DataRef::String(_)
                            | DataRef::DateTimeIso(_)
                            | DataRef::DurationIso(_)
                    );
                    if string {
                        let strings = strings.get_or_insert_with(|| values.cleared());
                        grids.texts += u64::from(strings.first(at));
                    }
                }
            } else {
                grids.beyond = span.cells();
            }
        }
        grids.check(shown, &format!("sheet `{name}`"), budget)?;
        let cells = cells
            .into_iter()
            .map(|cell| Cell::new(cell.get_position(), Data::from(cell.get_value().clone())))
            .collect();
        Range::from_sparse(cells)
            .map(Some)
            .map_err(|e| bad(shown, e))
    }

    fn bad(shown: &str, e: impl std::fmt::Display) -> EngineError {
        EngineError::UnsupportedFormat {
            detail: format!("{shown} is not a workbook Lakeleto can read: {e}"),
        }
    }

    /// Whether a row is text where it has cells: a header row, or a title above one.
    fn is_text(row: &[Data]) -> bool {
        row.iter().any(|c| !matches!(c, Data::Empty))
            && row
                .iter()
                .all(|c| matches!(c, Data::Empty | Data::String(_)))
    }

    fn is_empty(row: &[Data]) -> bool {
        row.iter()
            .all(|c| matches!(c, Data::Empty | Data::Error(_)))
            || row.iter().all(|c| {
                matches!(c, Data::Empty) || matches!(c, Data::String(s) if s.trim().is_empty())
            })
    }

    /// A sheet's range as a table — see the module docs.
    fn table(name: String, others: Vec<String>, range: Range<Data>) -> Sheet {
        let (header_row, first, names, kinds) = layout(&range);
        Sheet {
            name,
            others,
            header_row,
            names,
            kinds,
            range,
            first,
        }
    }

    /// Where a range's header is (its row, 1-based), the range row its data starts at, and its
    /// columns' names and kinds.
    fn layout(range: &Range<Data>) -> (Option<usize>, usize, Vec<String>, Vec<Kind>) {
        // Each non-empty row, by its 0-based place in the range.
        let rows: Vec<(usize, &[Data])> = range
            .rows()
            .enumerate()
            .filter(|(_, r)| !is_empty(r))
            .collect();
        let leading = rows.iter().take_while(|(_, r)| is_text(r)).count();
        let (header, data): (Option<Row<'_>>, &[Row<'_>]) = match leading {
            0 => (None, &rows[..]),
            // A sheet of text alone, or text running longer than a title does: its first row
            // names its columns, and the rest is data.
            n if n == rows.len() || n > HEADER_ROWS => (Some(rows[0]), &rows[1..]),
            // The widest row of text before the typed rows names them: a title above it is
            // narrower, and so is a row of data below it with a cell left blank. Of two as wide,
            // the first: the other is then a row of data, not a row lost.
            n => {
                let filled = |r: &[Data]| {
                    r.iter()
                        .filter(|c| match c {
                            Data::Empty => false,
                            Data::String(s) => !s.trim().is_empty(),
                            _ => true,
                        })
                        .count()
                };
                let widest = rows[..n].iter().map(|(_, r)| filled(r)).max().unwrap_or(0);
                let at = rows[..n]
                    .iter()
                    .position(|(_, r)| filled(r) == widest)
                    .unwrap_or(n - 1);
                (Some(rows[at]), &rows[at + 1..])
            }
        };
        let width = data
            .iter()
            .map(|(_, r)| r.len())
            .chain(header.map(|(_, r)| r.len()))
            .max()
            .unwrap_or(0);
        // Columns past the last that holds anything are no columns.
        let width = (0..width)
            .rev()
            .find(|&j| {
                header.is_some_and(|(_, h)| !matches!(h.get(j), None | Some(Data::Empty)))
                    || data
                        .iter()
                        .any(|(_, r)| !matches!(r.get(j), None | Some(Data::Empty)))
            })
            .map_or(0, |j| j + 1);
        let names = names(header.map(|(_, h)| h), width);
        let kinds = (0..width)
            .map(|j| kind(data.iter().filter_map(|(_, r)| r.get(j))))
            .collect();
        (
            header.map(|(i, _)| i + 1),
            header.map_or(0, |(i, _)| i + 1),
            names,
            kinds,
        )
    }

    /// Column names from `header`'s cells: an empty one is `column_<n>`, a repeated one gets
    /// `_2`, `_3`….
    fn names(header: Option<&[Data]>, width: usize) -> Vec<String> {
        let mut seen = std::collections::HashSet::new();
        (0..width)
            .map(|j| {
                let name = match header.and_then(|h| h.get(j)) {
                    Some(Data::String(s)) if !s.trim().is_empty() => s.trim().to_string(),
                    _ => format!("column_{}", j + 1),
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

    /// A column's kind, from its cells: the one kind they share, or text.
    fn kind<'a>(cells: impl Iterator<Item = &'a Data>) -> Kind {
        let mut found: Option<Kind> = None;
        for cell in cells {
            let this = match cell {
                Data::Empty | Data::Error(_) => continue,
                Data::Int(_) => Kind::Int,
                Data::Float(f) if f.fract() == 0.0 && f.abs() < 9.0e15 => Kind::Int,
                Data::Float(_) => Kind::Float,
                Data::Bool(_) => Kind::Bool,
                Data::DateTime(d) if d.is_datetime() => Kind::Date,
                Data::DateTimeIso(s) if iso_millis(s).is_some() => Kind::Date,
                _ => Kind::Text,
            };
            found = Some(match (found, this) {
                (None, k) => k,
                (Some(a), b) if a == b => a,
                (Some(Kind::Int), Kind::Float) | (Some(Kind::Float), Kind::Int) => Kind::Float,
                _ => return Kind::Text,
            });
        }
        found.unwrap_or(Kind::Text)
    }

    /// A column of `kind` from its cells (`None` past a row's end).
    fn column<'a>(kind: Kind, cells: impl Iterator<Item = Option<&'a Data>>) -> ArrayRef {
        match kind {
            Kind::Int => {
                let mut b = Int64Builder::new();
                for c in cells {
                    b.append_option(match c {
                        Some(Data::Int(i)) => Some(*i),
                        Some(Data::Float(f)) => Some(*f as i64),
                        _ => None,
                    });
                }
                Arc::new(b.finish())
            }
            Kind::Float => {
                let mut b = Float64Builder::new();
                for c in cells {
                    b.append_option(match c {
                        Some(Data::Int(i)) => Some(*i as f64),
                        Some(Data::Float(f)) => Some(*f),
                        _ => None,
                    });
                }
                Arc::new(b.finish())
            }
            Kind::Bool => {
                let mut b = BooleanBuilder::new();
                for c in cells {
                    b.append_option(match c {
                        Some(Data::Bool(v)) => Some(*v),
                        _ => None,
                    });
                }
                Arc::new(b.finish())
            }
            Kind::Date => {
                let mut b = TimestampMillisecondBuilder::new();
                for c in cells {
                    b.append_option(match c {
                        Some(Data::DateTime(d)) => Some(millis(d)),
                        Some(Data::DateTimeIso(s)) => iso_millis(s),
                        _ => None,
                    });
                }
                Arc::new(b.finish())
            }
            Kind::Text => {
                let mut b = StringBuilder::new();
                for c in cells {
                    b.append_option(c.and_then(text));
                }
                Arc::new(b.finish())
            }
        }
    }

    /// A cell as text, as it would be written: `None` for an empty or error cell.
    fn text(cell: &Data) -> Option<String> {
        Some(match cell {
            Data::Empty | Data::Error(_) => return None,
            Data::String(s) => s.clone(),
            Data::Int(i) => i.to_string(),
            Data::Float(f) => f.to_string(),
            Data::Bool(b) => b.to_string(),
            Data::DateTime(d) if d.is_datetime() => {
                let (y, mo, da, h, mi, s, _) = d.to_ymd_hms_milli();
                format!("{y:04}-{mo:02}-{da:02} {h:02}:{mi:02}:{s:02}")
            }
            Data::DateTime(d) => d.as_f64().to_string(),
            Data::DateTimeIso(s) | Data::DurationIso(s) => s.clone(),
        })
    }

    /// An Excel date as milliseconds since the Unix epoch.
    fn millis(d: &calamine::ExcelDateTime) -> i64 {
        let (y, mo, da, h, mi, s, ms) = d.to_ymd_hms_milli();
        days_from_civil(i64::from(y), i64::from(mo), i64::from(da)) * 86_400_000
            + i64::from(h) * 3_600_000
            + i64::from(mi) * 60_000
            + i64::from(s) * 1000
            + i64::from(ms)
    }

    fn iso_millis(s: &str) -> Option<i64> {
        arrow_cast::parse::string_to_timestamp_nanos(s)
            .ok()
            .map(|n| n.div_euclid(1_000_000))
    }

    /// Days from 1970-01-01 to the given civil date (Howard Hinnant's algorithm).
    fn days_from_civil(y: i64, m: i64, d: i64) -> i64 {
        let y = if m <= 2 { y - 1 } else { y };
        let era = y.div_euclid(400);
        let yoe = y - era * 400;
        let mp = (m + 9) % 12;
        let doy = (153 * mp + 2) / 5 + d - 1;
        let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
        era * 146_097 + doe - 719_468
    }

    #[cfg(test)]
    mod tests {
        use super::*;
        use arrow_array::{Array, BooleanArray, Float64Array, Int64Array, StringArray};

        fn s(v: &str) -> Data {
            Data::String(v.to_string())
        }

        fn date(serial: f64) -> Data {
            Data::DateTime(calamine::ExcelDateTime::new(
                serial,
                calamine::ExcelDateTimeType::DateTime,
                false,
            ))
        }

        fn sheet(rows: Vec<Vec<Data>>) -> Sheet {
            let height = rows.len().max(1) as u32;
            let width = rows.iter().map(Vec::len).max().unwrap_or(1).max(1) as u32;
            let mut range = Range::new((0, 0), (height - 1, width - 1));
            for (i, row) in rows.into_iter().enumerate() {
                for (j, cell) in row.into_iter().enumerate() {
                    range.set_value((i as u32, j as u32), cell);
                }
            }
            table("Data".into(), vec!["Notes".into()], range)
        }

        fn all(sheet: &Sheet) -> RecordBatch {
            let mut out = Vec::new();
            sheet
                .batches(2, &mut |b| {
                    out.push(b);
                    true
                })
                .unwrap();
            arrow_select::concat::concat_batches(&sheet.schema(), &out).unwrap()
        }

        /// Two rows of names over the numbers, as `default of credit card clients.xls` has: the
        /// second names the columns, and each column is typed by its cells.
        #[test]
        fn the_last_row_of_names_is_the_header_and_cells_type_columns() {
            let t = sheet(vec![
                vec![Data::Empty, s("X1"), s("X2"), s("X3"), s("Y"), s("")],
                vec![s("ID"), s("LIMIT"), s("PAID"), s("WHEN"), s("Y")],
                vec![
                    Data::Float(1.0),
                    Data::Float(20000.0),
                    Data::Bool(true),
                    date(45292.5),
                    s("a"),
                ],
                vec![
                    Data::Empty,
                    Data::Empty,
                    Data::Empty,
                    Data::Empty,
                    Data::Empty,
                ],
                vec![
                    Data::Float(2.0),
                    Data::Float(1.5),
                    Data::Bool(false),
                    date(45293.0),
                    Data::Float(3.0),
                ],
            ]);
            assert_eq!(t.names, ["ID", "LIMIT", "PAID", "WHEN", "Y"]);
            assert_eq!(t.header_row, Some(2));
            assert_eq!(
                t.kinds,
                [Kind::Int, Kind::Float, Kind::Bool, Kind::Date, Kind::Text]
            );
            assert_eq!(
                t.describe(),
                "sheet `Data`, header in row 2; the workbook also has `Notes`"
            );
            let b = all(&t);
            assert_eq!(b.num_rows(), 2, "the empty row is skipped");
            let id = b.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
            assert_eq!((id.value(0), id.value(1)), (1, 2));
            let limit = b.column(1).as_any().downcast_ref::<Float64Array>().unwrap();
            assert_eq!(limit.value(1), 1.5);
            let paid = b.column(2).as_any().downcast_ref::<BooleanArray>().unwrap();
            assert!(paid.value(0));
            // 45292.5 is 2024-01-01 12:00.
            let when = b
                .column(3)
                .as_any()
                .downcast_ref::<arrow_array::TimestampMillisecondArray>()
                .unwrap();
            assert_eq!(when.value(0), 1_704_110_400_000);
            let y = b.column(4).as_any().downcast_ref::<StringArray>().unwrap();
            assert_eq!((y.value(0), y.value(1)), ("a", "3"));
        }

        /// A sheet of numbers has no header; a sheet of text alone has its first row as one.
        #[test]
        fn numbers_have_no_header_and_text_alone_has_its_first_row() {
            let t = sheet(vec![
                vec![Data::Float(1.0), Data::Float(2.0)],
                vec![Data::Float(3.0)],
            ]);
            assert_eq!(t.names, ["column_1", "column_2"]);
            assert_eq!(t.header_row, None);
            let b = all(&t);
            let second = b.column(1).as_any().downcast_ref::<Int64Array>().unwrap();
            assert!(second.is_null(1), "a short row is null past its end");

            let t = sheet(vec![vec![s("name"), s("city")], vec![s("ana"), s("porto")]]);
            assert_eq!(t.names, ["name", "city"]);
            assert_eq!(all(&t).num_rows(), 1);
        }

        /// A workbook of one sheet holding `body`'s cells, its parts `method`-compressed, each
        /// declaring the size `declared` gives it (by its name and real size) in its local header
        /// and in the central directory.
        fn workbook(
            body: &str,
            method: zip::CompressionMethod,
            declared: impl Fn(&str, u32) -> u32,
        ) -> Vec<u8> {
            workbook_with(body, None, method, declared)
        }

        /// [`workbook`], with a table of shared `strings` when there are some.
        fn workbook_with(
            body: &str,
            strings: Option<&[&str]>,
            method: zip::CompressionMethod,
            declared: impl Fn(&str, u32) -> u32,
        ) -> Vec<u8> {
            use std::io::Write;
            let shared = strings.map(|strings| {
                let items: String = strings.iter().map(|s| format!("<si><t>{s}</t></si>")).collect();
                format!(
                    "<?xml version=\"1.0\" encoding=\"UTF-8\"?><sst xmlns=\"http://schemas.openxmlformats.org/spreadsheetml/2006/main\" count=\"{n}\" uniqueCount=\"{n}\">{items}</sst>",
                    n = strings.len()
                )
            });
            let sheet = format!(
                "<?xml version=\"1.0\" encoding=\"UTF-8\"?><worksheet xmlns=\"http://schemas.openxmlformats.org/spreadsheetml/2006/main\"><sheetData>{body}</sheetData></worksheet>"
            );
            let parts: [(&str, &str); 5] = [
                (
                    "[Content_Types].xml",
                    r#"<?xml version="1.0" encoding="UTF-8"?><Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types"><Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/><Default Extension="xml" ContentType="application/xml"/><Override PartName="/xl/workbook.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml"/><Override PartName="/xl/worksheets/sheet1.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml"/></Types>"#,
                ),
                (
                    "_rels/.rels",
                    r#"<?xml version="1.0" encoding="UTF-8"?><Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships"><Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument" Target="xl/workbook.xml"/></Relationships>"#,
                ),
                (
                    "xl/workbook.xml",
                    r#"<?xml version="1.0" encoding="UTF-8"?><workbook xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main" xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships"><sheets><sheet name="Data" sheetId="1" r:id="rId1"/></sheets></workbook>"#,
                ),
                (
                    "xl/_rels/workbook.xml.rels",
                    r#"<?xml version="1.0" encoding="UTF-8"?><Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships"><Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" Target="worksheets/sheet1.xml"/></Relationships>"#,
                ),
                ("xl/worksheets/sheet1.xml", &sheet),
            ];
            let shared = shared.as_deref().map(|part| ("xl/sharedStrings.xml", part));
            let mut zip = zip::ZipWriter::new(Cursor::new(Vec::new()));
            for (name, part) in parts.into_iter().chain(shared) {
                zip.start_file(
                    name,
                    zip::write::SimpleFileOptions::default().compression_method(method),
                )
                .unwrap();
                zip.write_all(part.as_bytes()).unwrap();
            }
            let mut bytes = zip.finish().unwrap().into_inner();
            // Each header's (size field, name length field, name start) by its signature.
            let u16_at = |b: &[u8], at: usize| u16::from_le_bytes([b[at], b[at + 1]]) as usize;
            let mut at = 0;
            while at + 4 <= bytes.len() {
                let fields = match &bytes[at..at + 4] {
                    b"PK\x03\x04" => Some((at + 22, at + 26, at + 30)),
                    b"PK\x01\x02" => Some((at + 24, at + 28, at + 46)),
                    _ => None,
                };
                if let Some((size_at, len_at, name_at)) = fields {
                    let name_len = u16_at(&bytes, len_at);
                    let name =
                        String::from_utf8(bytes[name_at..name_at + name_len].to_vec()).unwrap();
                    let real = u32::from_le_bytes(bytes[size_at..size_at + 4].try_into().unwrap());
                    let size = declared(&name, real);
                    bytes[size_at..size_at + 4].copy_from_slice(&size.to_le_bytes());
                }
                at += 1;
            }
            bytes
        }

        /// A BIFF12 record of an `.xlsb` part: its type and its size, each seven bits a byte with
        /// the high bit set when another byte follows, then its body.
        fn biff12(typ: u16, body: &[u8]) -> Vec<u8> {
            let mut out = if typ < 0x80 {
                vec![typ as u8]
            } else {
                vec![(typ & 0x7F) as u8 | 0x80, (typ >> 7) as u8]
            };
            let mut len = body.len();
            loop {
                let byte = (len & 0x7F) as u8;
                len >>= 7;
                if len == 0 {
                    out.push(byte);
                    break;
                }
                out.push(byte | 0x80);
            }
            out.extend_from_slice(body);
            out
        }

        /// An `.xlsb` row header (`BrtRowHdr`) for `row`, and a number cell (`BrtCellReal`) at
        /// `col` of the row last headed.
        fn xlsb_row(row: u32) -> Vec<u8> {
            biff12(0x0000, &row.to_le_bytes())
        }

        fn xlsb_number(col: u32, v: f64) -> Vec<u8> {
            biff12(
                0x0005,
                &[&col.to_le_bytes()[..], &[0; 4], &v.to_le_bytes()].concat(),
            )
        }

        /// A text cell (`BrtCellSt`) at `col` of the row last headed: its own string, in UTF-16.
        fn xlsb_text(col: u32, s: &str) -> Vec<u8> {
            let units: Vec<u8> = s.encode_utf16().flat_map(u16::to_le_bytes).collect();
            let chars = (units.len() / 2) as u32;
            biff12(
                0x0006,
                &[
                    &col.to_le_bytes()[..],
                    &[0; 4],
                    &chars.to_le_bytes(),
                    &units,
                ]
                .concat(),
            )
        }

        /// An `.xlsb` of one sheet, `Data`, holding the cell records `cells`, as `calamine` reads
        /// one: its sheet listed in `xl/workbook.bin` by a relationship, its cells between the
        /// sheet's dimension and the end of its data.
        fn xlsb(cells: &[u8]) -> Vec<u8> {
            use std::io::Write;
            let wide = |s: &str| {
                let units: Vec<u8> = s.encode_utf16().flat_map(u16::to_le_bytes).collect();
                [&(units.len() as u32 / 2).to_le_bytes()[..], &units].concat()
            };
            // BrtBundleSh: visible, tab 1, the relationship and the name; then the end of the
            // sheets and of the book.
            let workbook = [
                biff12(
                    0x009C,
                    &[
                        &[0; 4][..],
                        &1u32.to_le_bytes(),
                        &wide("rId1"),
                        &wide("Data"),
                    ]
                    .concat(),
                ),
                biff12(0x0090, &[]),
                biff12(0x0084, &[]),
            ]
            .concat();
            let sheet = [
                biff12(0x0081, &[]),
                biff12(0x0094, &[0u8; 16]),
                biff12(0x0091, &[]),
                cells.to_vec(),
                biff12(0x0092, &[]),
            ]
            .concat();
            let rels = r#"<?xml version="1.0" encoding="UTF-8"?><Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships"><Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" Target="worksheets/sheet1.bin"/></Relationships>"#;
            let mut zip = zip::ZipWriter::new(Cursor::new(Vec::new()));
            for (name, part) in [
                ("xl/_rels/workbook.bin.rels", rels.as_bytes()),
                ("xl/workbook.bin", &workbook),
                ("xl/worksheets/sheet1.bin", &sheet),
            ] {
                zip.start_file(name, zip::write::SimpleFileOptions::default())
                    .unwrap();
                zip.write_all(part).unwrap();
            }
            zip.finish().unwrap().into_inner()
        }

        /// The fixture is an `.xlsb` `calamine` reads, cell for cell.
        #[test]
        fn an_xlsb_fixture_reads_as_its_cells() {
            let book = xlsb(
                &[
                    xlsb_row(0),
                    xlsb_number(0, 1.0),
                    xlsb_row(2),
                    xlsb_number(3, 2.5),
                ]
                .concat(),
            );
            let read = Sheet::read_within(Input::Bytes(&book), GRID_BUDGET).unwrap();
            assert_eq!(read.range.get_size(), (3, 4));
            assert_eq!(read.range.get_value((0, 0)), Some(&Data::Float(1.0)));
            assert_eq!(read.range.get_value((2, 3)), Some(&Data::Float(2.5)));
        }

        /// The cells of `rows` rows of two numbers each, as a sheet's XML.
        fn cells(rows: usize) -> String {
            (1..=rows)
                .map(|r| format!("<row r=\"{r}\"><c r=\"A{r}\"><v>{r}</v></c><c r=\"B{r}\"><v>2.5</v></c></row>"))
                .collect()
        }

        /// A workbook is held to the cap by its declared sizes, and its declared sizes hold: a
        /// sheet that inflates past the size it declares is refused as it is read, through the
        /// path `calamine` reads it by, stored or deflated. Were the `zip` crate ever to inflate past
        /// a declared size, this would fail, and the declaration would no longer bound the bytes.
        ///
        /// Built as a `.xlsx`: `.xlsm`, `.xlsb` and `.ods` are ZIPs read through the same
        /// `zip` crate, and `.xls`, which is not a ZIP, is held to the cap by its file size.
        #[test]
        fn a_workbook_that_understates_its_size_is_refused() {
            for method in [
                zip::CompressionMethod::Deflated,
                zip::CompressionMethod::Stored,
            ] {
                let honest = workbook(&cells(200), method, |_, real| real);
                let sheet = Sheet::read(Input::Bytes(&honest)).unwrap();
                assert_eq!(sheet.names, ["column_1", "column_2"], "{method:?}");

                // Declared over the cap: refused before a byte is inflated.
                let err = check_inflated(&honest, "w.xlsx", 1000).unwrap_err();
                assert!(matches!(err, EngineError::TooLarge(_)), "{method:?}: {err}");

                // The sheet declared at 100 bytes, inflating to thousands: under the cap by its
                // declaration, and refused by what it inflates to.
                let understated = workbook(&cells(200), method, |name, real| {
                    if name.ends_with("sheet1.xml") {
                        100
                    } else {
                        real
                    }
                });
                check_inflated(&understated, "w.xlsx", 2000).unwrap();
                let err = Sheet::read(Input::Bytes(&understated))
                    .err()
                    .unwrap_or_else(|| panic!("{method:?}: an understated sheet was read"));
                // The `zip` crate's own words (9.x: "File is larger than its declared uncompressed
                // size"). Matched because a sheet cut at its declared size would also fail, as XML
                // cut short, for the wrong reason; a release that rewords it fails here, to be read.
                assert!(err.to_string().contains("declared"), "{method:?}: {err}");
            }
        }

        /// A value written to one cell again and again is built once, and credited once: a sparse
        /// sheet padded with records or elements that all write one place is refused as the
        /// sparse sheet it is. Each shape writes 25,000 values, enough by count for the 100,000
        /// cells between A1 and T5000 at one in four, and two (or 21) places.
        #[test]
        fn a_value_written_to_one_cell_again_and_again_is_credited_once() {
            use crate::format::grid::fixtures::*;
            let budget = 1024 * 1024;
            let far = number(4999, 19, 2.0);
            let xls =
                |padding: Vec<u8>| xls_book(&[("Data", 0)], &[[padding, far.clone()].concat()]);
            let cases = [
                // A formula's string record, again and again after one formula.
                (
                    "string records",
                    xls([formula(0, 0, 1), rec(0x0207, &[0, 0, 0]).repeat(25_000)].concat()),
                    2,
                ),
                ("one number", xls(number(0, 0, 1.0).repeat(25_000)), 2),
                ("one run", xls(mul_rk(0, 0, &[1; 20]).repeat(1_250)), 21),
                (
                    "one xlsx cell",
                    workbook(
                        &format!(
                            r#"<row r="1">{}</row><row r="5000"><c r="T5000"><v>2</v></c></row>"#,
                            r#"<c r="A1"><v>1</v></c>"#.repeat(25_000)
                        ),
                        zip::CompressionMethod::Deflated,
                        |_, real| real,
                    ),
                    2,
                ),
                // The same through the `.xlsb` reader: a `BrtCellReal` record again and again.
                (
                    "one xlsb cell",
                    xlsb(
                        &[
                            xlsb_row(0),
                            xlsb_number(0, 1.0).repeat(25_000),
                            xlsb_row(4999),
                            xlsb_number(19, 2.0),
                        ]
                        .concat(),
                    ),
                    2,
                ),
            ];
            // Every case's outcome, so a failure names each format it holds for.
            let failed: Vec<String> = cases
                .into_iter()
                .filter_map(|(what, bytes, places)| {
                    let values = format!("for {places} values");
                    match Sheet::read_within(Input::Bytes(&bytes), budget) {
                        Ok(_) => Some(format!("{what}: a padded sparse sheet was read")),
                        Err(e @ EngineError::TooLarge(_)) if e.to_string().contains(&values) => {
                            None
                        }
                        Err(e) => Some(format!("{what}: {e}")),
                    }
                })
                .collect();
            assert!(failed.is_empty(), "{failed:#?}");
        }

        /// Sheets past the budget whose cells hold values are still read when what they write is
        /// credited by place: numbers in every cell, and string formulas, whose string record
        /// lands on the formula's own cell and is credited once with it.
        #[test]
        fn a_dense_sheet_past_the_budget_is_read_when_credited_by_place() {
            use crate::format::grid::fixtures::*;
            let budget = 256 * 1024;
            let numbers: Vec<u8> = (0..200u16)
                .flat_map(|r| (0..100u16).flat_map(move |c| number(r, c, 1.0)))
                .collect();
            let formulas: Vec<u8> = (0..120u16)
                .flat_map(|r| {
                    (0..50u16)
                        .flat_map(move |c| [string_formula(r, c), string_value("ab")].concat())
                })
                .collect();
            for (what, sheet, size) in [
                ("numbers", numbers, (200, 100)),
                ("string formulas", formulas, (120, 50)),
            ] {
                let book = xls_book(&[("Data", 0)], &[sheet]);
                let grids = grid::xls(&book, budget).unwrap();
                assert!(grids.bytes() > budget, "{what}: past the budget");
                // Each cell written once, the string formulas' strings with their formulas'.
                assert_eq!(grids.written, (size.0 * size.1) as u64, "{what}");
                let read = Sheet::read_within(Input::Bytes(&book), budget)
                    .unwrap_or_else(|e| panic!("{what}: {e}"));
                assert_eq!(read.range.get_size(), size, "{what}");
            }
        }

        /// The same through the readers that gather cells, `.xlsx` and `.xlsb`: a sheet past the
        /// budget, every cell holding a number, or text — an `.xlsx`'s one shared string, an
        /// `.xlsb`'s own string in each — is read once what it writes is credited by place.
        #[test]
        fn a_dense_xlsx_or_xlsb_sheet_past_the_budget_is_read_when_credited_by_place() {
            let budget = 256 * 1024;
            let (rows, cols) = (200u32, 100u32);
            let past = grid::Grids {
                cells: u64::from(rows * cols),
                ..grid::Grids::default()
            };
            assert!(past.bytes() > budget, "past the budget");
            // A1-style names: A … Z, AA … CV.
            let letters = |c: u32| {
                let mut c = c + 1;
                let mut name = String::new();
                while c > 0 {
                    name.insert(0, (b'A' + ((c - 1) % 26) as u8) as char);
                    c = (c - 1) / 26;
                }
                name
            };
            let xlsx_sheet = |cell: &dyn Fn(&str) -> String| -> String {
                (0..rows)
                    .map(|r| {
                        let cells: String = (0..cols)
                            .map(|c| cell(&format!("{}{}", letters(c), r + 1)))
                            .collect();
                        format!(r#"<row r="{}">{cells}</row>"#, r + 1)
                    })
                    .collect()
            };
            let xlsb_sheet = |cell: &dyn Fn(u32) -> Vec<u8>| -> Vec<u8> {
                (0..rows)
                    .flat_map(|r| {
                        [xlsb_row(r), (0..cols).flat_map(cell).collect::<Vec<u8>>()].concat()
                    })
                    .collect()
            };
            let cases = [
                (
                    "xlsx numbers",
                    workbook(
                        &xlsx_sheet(&|at| format!(r#"<c r="{at}"><v>1</v></c>"#)),
                        zip::CompressionMethod::Deflated,
                        |_, real| real,
                    ),
                ),
                (
                    "xlsx shared strings",
                    workbook_with(
                        &xlsx_sheet(&|at| format!(r#"<c r="{at}" t="s"><v>0</v></c>"#)),
                        Some(&["ab"]),
                        zip::CompressionMethod::Deflated,
                        |_, real| real,
                    ),
                ),
                ("xlsb numbers", xlsb(&xlsb_sheet(&|c| xlsb_number(c, 1.0)))),
                ("xlsb text", xlsb(&xlsb_sheet(&|c| xlsb_text(c, "ab")))),
            ];
            let failed: Vec<String> = cases
                .into_iter()
                .filter_map(
                    |(what, book)| match Sheet::read_within(Input::Bytes(&book), budget) {
                        Ok(read) if read.range.get_size() == (rows as usize, cols as usize) => None,
                        Ok(read) => Some(format!("{what}: read as {:?}", read.range.get_size())),
                        Err(e) => Some(format!("{what}: {e}")),
                    },
                )
                .collect();
            assert!(failed.is_empty(), "{failed:#?}");
        }

        /// A sheet that passes held to its records and is refused once credited by place: one long
        /// shared string written to one cell again and again is a cell's string, not ten thousand,
        /// so the text it would hold is far more than the text the file writes allows. The same
        /// sheet is read under the real budget, as the one cell it is.
        #[test]
        fn text_written_to_one_cell_again_and_again_is_refused_once_credited_by_place() {
            let budget = 256 * 1024;
            let long = "x".repeat(100);
            let book = workbook_with(
                &format!(
                    r#"<row r="1">{}</row>"#,
                    r#"<c r="A1" t="s"><v>0</v></c>"#.repeat(10_000)
                ),
                Some(&[long.as_str()]),
                zip::CompressionMethod::Deflated,
                |_, real| real,
            );
            // Held to its records, it passes: 10,000 strings allow the text they copy.
            let by_records = grid::Grids {
                cells: 1,
                written: 10_000,
                text: 10_000 * 100,
                texts: 10_000,
                text_written: 100,
                ..grid::Grids::default()
            };
            assert!(by_records.turns_on_credit(budget), "{by_records:?}");
            let err = Sheet::read_within(Input::Bytes(&book), budget)
                .err()
                .expect("credited by place, its text is refused");
            assert!(matches!(err, EngineError::TooLarge(_)), "{err}");
            assert!(err.to_string().contains("of text"), "{err}");
            let read = Sheet::read_within(Input::Bytes(&book), GRID_BUDGET).unwrap();
            assert_eq!(read.range.get_size(), (1, 1));
        }

        /// CONFIG's spreadsheet row names the cells a sheet may span as calamine 0.39's: a version
        /// that builds another count fails here until the doc says it.
        #[test]
        fn the_cell_count_config_names_is_calamines() {
            assert_eq!(calamine::MAX_CELLS, 100_000_000);
            let config = include_str!("../../docs/CONFIG.md");
            assert!(
                config.contains("(100,000,000 cells in calamine 0.39)"),
                "CONFIG's spreadsheet row names the count"
            );
        }

        /// A sheet whose few values lie far apart is refused before its grid is built, in every
        /// format and whatever the file is named; a sheet as large whose cells hold values, and the
        /// same sparse sheet under the real budget, are read. The budget is lowered so that the
        /// grids built when this fails stay small.
        #[test]
        fn a_sheet_far_larger_than_its_values_is_refused() {
            use crate::format::grid::fixtures::*;
            let budget = 1024 * 1024;
            // A value at A1 and one at T5000: 100,000 cells for two values.
            let xlsx = workbook(
                r#"<row r="1"><c r="A1"><v>1</v></c></row><row r="5000"><c r="T5000"><v>2</v></c></row>"#,
                zip::CompressionMethod::Deflated,
                |_, real| real,
            );
            let xls = xls_book(
                &[("Data", 0)],
                &[[number(0, 0, 1.0), number(4999, 19, 2.0)].concat()],
            );
            let ods = ods_book(concat!(
                r#"<table:table table:name="Data">"#,
                r#"<table:table-row><table:table-cell office:value-type="float" office:value="1"/></table:table-row>"#,
                r#"<table:table-row table:number-rows-repeated="4998"><table:table-cell/></table:table-row>"#,
                r#"<table:table-row><table:table-cell table:number-columns-repeated="19"/><table:table-cell office:value-type="float" office:value="2"/></table:table-row>"#,
                r#"</table:table>"#,
            ));
            let dir = tempfile::tempdir().unwrap();
            for (kind, bytes) in [("xlsx", &xlsx), ("xls", &xls), ("ods", &ods)] {
                let err = Sheet::read_within(Input::Bytes(bytes), budget)
                    .err()
                    .unwrap_or_else(|| panic!("{kind}: a sparse sheet was read"));
                assert!(matches!(err, EngineError::TooLarge(_)), "{kind}: {err}");
                assert!(err.to_string().contains("for 2 values"), "{kind}: {err}");
                // Named as another format: read by what it is.
                let path = dir.path().join(format!("{kind}-as.xlsx"));
                std::fs::write(&path, bytes).unwrap();
                let err = Sheet::read_within(Input::File(&path), budget).err();
                assert!(
                    matches!(err, Some(EngineError::TooLarge(_))),
                    "{kind}: {err:?}"
                );
                let sheet = Sheet::read_within(Input::Bytes(bytes), GRID_BUDGET).unwrap();
                assert_eq!(sheet.range.get_size(), (5000, 20), "{kind}");
            }
            // 40,000 cells, each a value: over the budget, and read.
            let dense = workbook(
                &cells(20_000),
                zip::CompressionMethod::Deflated,
                |_, real| real,
            );
            let sheet = Sheet::read_within(Input::Bytes(&dense), budget).unwrap();
            assert_eq!(sheet.range.get_size(), (20_000, 2));
        }

        /// A sheet whose text is copied far past what the file writes is refused before a copy is
        /// made, in every format: a long shared string in many cells (`.xlsx`, `.xls`), and a run
        /// of spaces made from a count (`.ods`). The same sheets are read under the real budget,
        /// and a large sheet of short labels in many cells is read under the lowered one.
        #[test]
        fn a_sheet_holding_far_more_text_than_its_file_writes_is_refused() {
            use crate::format::grid::fixtures::*;
            let budget = 64 * 1024;
            let long = "x".repeat(10_000);
            let refs: String = (1..=200)
                .map(|r| format!(r#"<row r="{r}"><c r="A{r}" t="s"><v>0</v></c></row>"#))
                .collect();
            let xlsx = workbook_with(
                &refs,
                Some(&[long.as_str()]),
                zip::CompressionMethod::Deflated,
                |_, real| real,
            );
            let labels: Vec<u8> = (0..200).flat_map(|r| label_sst(r, 0, 0)).collect();
            let xls = xls_book_with(
                &[sst(&[sst_string(&long, false)])],
                &[("Data", 0)],
                &[labels],
            );
            let ods = ods_book(concat!(
                r#"<table:table table:name="Data"><table:table-row>"#,
                r#"<table:table-cell office:value-type="string"><text:p>a<text:s text:c="200000"/>b</text:p></table:table-cell>"#,
                r#"</table:table-row></table:table>"#,
            ));
            for (kind, bytes) in [("xlsx", &xlsx), ("xls", &xls), ("ods", &ods)] {
                let err = Sheet::read_within(Input::Bytes(bytes), budget)
                    .err()
                    .unwrap_or_else(|| panic!("{kind}: a sheet of copied text was read"));
                assert!(matches!(err, EngineError::TooLarge(_)), "{kind}: {err}");
                assert!(err.to_string().contains("of text"), "{kind}: {err}");
                Sheet::read_within(Input::Bytes(bytes), GRID_BUDGET).unwrap();
            }
            // 20,000 cells of three short labels: over the lowered budget, and read.
            let labels: String = (1..=20_000)
                .map(|r| {
                    format!(
                        r#"<row r="{r}"><c r="A{r}" t="s"><v>{}</v></c></row>"#,
                        r % 3
                    )
                })
                .collect();
            let categorical = workbook_with(
                &labels,
                Some(&["north", "south", "east"]),
                zip::CompressionMethod::Deflated,
                |_, real| real,
            );
            let sheet = Sheet::read_within(Input::Bytes(&categorical), budget).unwrap();
            assert_eq!(sheet.range.get_size(), (20_000, 1));
        }

        /// A workbook in a store is read as the object, by its version: fetched and parsed once a
        /// version, again when the store reports another, and refused unfetched when the store
        /// reports it larger than the limit.
        #[test]
        fn a_remote_workbook_is_fetched_and_parsed_once_a_version() {
            use crate::format::testing::MemObject;
            let parsed = || PARSED.with(std::cell::Cell::get);
            let bytes = workbook(&cells(20), zip::CompressionMethod::Deflated, |_, real| real);
            let v1 = MemObject::new("s3://bucket/remote-once.xlsx", "v1", bytes.clone());
            let before = parsed();
            for _ in 0..3 {
                let sheet = Sheet::cached(Input::Object(&v1)).unwrap();
                assert_eq!(sheet.range.get_size(), (20, 2));
            }
            assert_eq!(parsed() - before, 1, "parsed once");
            assert_eq!(
                v1.requests(),
                [None, Some(0..1), Some(0..1)],
                "fetched whole once, then its first byte for each read of what was kept"
            );
            let v2 = MemObject::new("s3://bucket/remote-once.xlsx", "v2", bytes);
            Sheet::cached(Input::Object(&v2)).unwrap();
            assert_eq!(parsed() - before, 2, "another version, parsed again");
            let huge =
                MemObject::new("s3://bucket/huge.xlsx", "v1", Vec::new()).claiming(MAX_BYTES + 1);
            let err = Sheet::cached(Input::Object(&huge)).err().unwrap();
            assert!(matches!(err, EngineError::TooLarge(_)), "{err}");
            assert!(
                huge.requests().is_empty(),
                "refused before a byte is fetched"
            );
        }

        /// A sheet kept from an object is handed only to a read that can still fetch the object:
        /// once its store refuses the object's bytes, a read is refused though the version is
        /// unchanged, and the sheet isn't parsed again to find out.
        #[test]
        fn a_kept_sheet_is_read_only_by_a_read_that_can_still_fetch_its_object() {
            use crate::format::testing::MemObject;
            let parsed = || PARSED.with(std::cell::Cell::get);
            let bytes = workbook(&cells(20), zip::CompressionMethod::Deflated, |_, real| real);
            let object = MemObject::new("s3://bucket/revoked.xlsx", "v1", bytes);
            Sheet::cached(Input::Object(&object)).unwrap();
            Sheet::cached(Input::Object(&object)).unwrap();
            let before = parsed();
            object.refuse();
            let err = Sheet::cached(Input::Object(&object)).err().unwrap();
            assert!(err.to_string().contains("403 Forbidden"), "{err}");
            assert_eq!(parsed(), before, "not parsed again");
            assert_eq!(object.requests(), [None, Some(0..1), Some(0..1)]);
        }

        /// A workbook is parsed once a version of the file: its schema, each window of its rows and
        /// each SQL pass read the sheet parsed the first time, until the file changes. Bytes,
        /// which have no version, are parsed each time.
        #[test]
        fn a_workbook_is_parsed_once_a_version() {
            let parsed = || PARSED.with(std::cell::Cell::get);
            let rows = |sheet: &Sheet| {
                let mut n = 0;
                sheet
                    .batches(16, &mut |b| {
                        n += b.num_rows();
                        true
                    })
                    .unwrap();
                n
            };
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("w.xlsx");
            let deflated = zip::CompressionMethod::Deflated;
            std::fs::write(&path, workbook(&cells(50), deflated, |_, real| real)).unwrap();
            let before = parsed();
            let first = Sheet::cached(Input::File(&path)).unwrap();
            let again = Sheet::cached(Input::File(&path)).unwrap();
            assert!(Arc::ptr_eq(&first, &again));
            assert_eq!(parsed() - before, 1);
            assert_eq!(rows(&again), 50);

            // A changed file is another version, parsed again.
            std::fs::write(&path, workbook(&cells(60), deflated, |_, real| real)).unwrap();
            let changed = Sheet::cached(Input::File(&path)).unwrap();
            assert_eq!(parsed() - before, 2);
            assert_eq!(rows(&changed), 60);

            let bytes = workbook(&cells(5), deflated, |_, real| real);
            Sheet::cached(Input::Bytes(&bytes)).unwrap();
            Sheet::cached(Input::Bytes(&bytes)).unwrap();
            assert_eq!(parsed() - before, 4);
        }

        /// The widest of the rows of text above the typed ones names the columns: a row of data
        /// below it that happens to hold only text, a cell left blank or not, is data.
        #[test]
        fn a_row_of_text_under_the_header_is_data() {
            for blank in [Data::Empty, s("n/a")] {
                let t = sheet(vec![
                    vec![s("Survey 2026")],
                    vec![s("name"), s("city"), s("age")],
                    vec![s("ana"), s("porto"), blank.clone()],
                    vec![s("rui"), s("lisbon"), Data::Float(31.0)],
                ]);
                assert_eq!(t.names, ["name", "city", "age"], "{blank:?}");
                assert_eq!(t.header_row, Some(2));
                assert_eq!(all(&t).num_rows(), 2, "{blank:?}");
            }
        }

        /// A sheet of text alone is a header over every other row, however many it has: its
        /// tenth row is no header with nine rows of title above it.
        #[test]
        fn a_long_sheet_of_text_keeps_every_row() {
            let mut rows = vec![vec![s("name"), s("city")]];
            for i in 0..30 {
                rows.push(vec![s(&format!("person {i}")), s("porto")]);
            }
            let t = sheet(rows);
            assert_eq!(t.names, ["name", "city"]);
            assert_eq!(t.header_row, Some(1));
            assert_eq!(all(&t).num_rows(), 30);

            // Text over the typed rows longer than a title runs is no title either: its first row
            // is the header, and the rest of the text is data.
            let mut rows = vec![vec![s("name"), s("age")]];
            for i in 0..12 {
                rows.push(vec![s(&format!("person {i}")), s("unknown")]);
            }
            rows.push(vec![s("ana"), Data::Float(31.0)]);
            let t = sheet(rows);
            assert_eq!(t.names, ["name", "age"]);
            assert_eq!(all(&t).num_rows(), 13);
        }

        #[test]
        fn days_count_from_the_epoch() {
            assert_eq!(days_from_civil(1970, 1, 1), 0);
            assert_eq!(days_from_civil(2000, 3, 1), 11_017);
            assert_eq!(days_from_civil(1969, 12, 31), -1);
        }
    }
}
