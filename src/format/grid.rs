//! How large a workbook's sheets will be once `calamine` has read them, counted before it builds
//! them.
//!
//! `calamine` holds a sheet as a dense grid: a cell for every place between its first and last
//! value, whatever lies between, and for `.xls` and `.ods` a second grid of formulas. Two values
//! far apart in a file of a few hundred bytes make a grid of gigabytes, and `calamine` refuses only
//! past 100 million cells. [`Grids::check`] holds a sheet to a limit of Lakeleto's own: grids over
//! [`GRID_BUDGET`] bytes are built only when at least one of their cells in [`DENSITY`] holds a value
//! the file writes, so what they take grows with what the file holds, not with how far apart it
//! puts it.
//!
//! An `.xlsx` or `.xlsb` sheet is read cell by cell, and its grid is counted as it is read
//! ([`Span`]). An `.xls` or `.ods` workbook has every sheet built when `calamine` opens it, so
//! [`xls`] and [`ods`] count them from the file first, record by record and element by element the
//! way `calamine` 0.39 reads them, never fewer.

use std::io::{BufReader, Cursor, Read};

use calamine::Data;
use quick_xml::events::{BytesStart, Event};
use quick_xml::name::QName;

use crate::error::{EngineError, Result};

/// The most bytes of grids a sheet (an `.xls` or `.ods` workbook: all of its sheets) is built into
/// whatever it holds: as much as is kept of parsed sheets between reads, so any sheet within it
/// can be kept.
pub(crate) const GRID_BUDGET: u64 = 256 * 1024 * 1024;

/// Past [`GRID_BUDGET`], a grid is built only when it holds at most this many cells for each
/// value the file writes.
pub(crate) const DENSITY: u64 = 4;

/// The grids a sheet, or a workbook, will be built into.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Grids {
    /// Cells of values, empty ones among them.
    pub(crate) cells: u64,
    /// Cells of formulas (`.xls`, `.ods`), each a `String`, empty ones among them.
    pub(crate) formulas: u64,
    /// Values the file writes, each once however many cells it repeats into.
    pub(crate) written: u64,
}

impl Grids {
    /// The bytes the grids take.
    pub(crate) fn bytes(&self) -> u64 {
        let size = |n: u64, each: usize| n.saturating_mul(each as u64);
        size(self.cells, std::mem::size_of::<Data>())
            .saturating_add(size(self.formulas, std::mem::size_of::<String>()))
    }

    fn add(&mut self, other: Grids) {
        self.cells = self.cells.saturating_add(other.cells);
        self.formulas = self.formulas.saturating_add(other.formulas);
        self.written = self.written.saturating_add(other.written);
    }

    /// Refuse grids over `budget` bytes that hold more than [`DENSITY`] cells for each value
    /// written: `what` (a sheet, or a workbook) in `shown`.
    pub(crate) fn check(&self, shown: &str, what: &str, budget: u64) -> Result<()> {
        let cells = self.cells.saturating_add(self.formulas);
        if self.bytes() <= budget || cells <= DENSITY.saturating_mul(self.written) {
            return Ok(());
        }
        Err(EngineError::TooLarge(format!(
            "{shown}: {what} spans {cells} cells, {} MiB, for {} values: Lakeleto builds more than \
             {} MiB of a spreadsheet's cells only when at least one cell in {DENSITY} holds a value. \
             Clear the cells far from the table, or save the sheet as CSV",
            self.bytes() >> 20,
            self.written,
            budget >> 20,
        )))
    }
}

/// The rectangle a set of cells spans, as `calamine`'s `Range::from_sparse` makes it.
#[derive(Debug, Default, Clone, Copy)]
pub(crate) struct Span(Option<((u32, u32), (u32, u32))>);

impl Span {
    pub(crate) fn add(&mut self, (row, col): (u32, u32)) {
        self.0 = Some(match self.0 {
            None => ((row, col), (row, col)),
            Some(((r0, c0), (r1, c1))) => ((r0.min(row), c0.min(col)), (r1.max(row), c1.max(col))),
        });
    }

    /// The cells of the rectangle: none for no cells.
    pub(crate) fn cells(&self) -> u64 {
        self.0.map_or(0, |((r0, c0), (r1, c1))| {
            (u64::from(r1 - r0) + 1).saturating_mul(u64::from(c1 - c0) + 1)
        })
    }

    /// Its rows and columns, as `Range::get_size` gives them.
    #[cfg(test)]
    pub(crate) fn size(&self) -> (usize, usize) {
        self.0.map_or((0, 0), |((r0, c0), (r1, c1))| {
            ((r1 - r0) as usize + 1, (c1 - c0) as usize + 1)
        })
    }
}

/// The grids an `.xls` workbook will be built into: every sheet it lists, each grid of values and
/// of formulas, as `calamine` builds all of them at open. An error means `calamine` will not open
/// the file either.
pub(crate) fn xls(bytes: &[u8]) -> std::result::Result<Grids, String> {
    let mut book = cfb::CompoundFile::open(Cursor::new(bytes)).map_err(|e| e.to_string())?;
    let mut stream = Vec::new();
    book.open_stream("Workbook")
        .or_else(|_| book.open_stream("Book"))
        .map_err(|e| format!("no workbook stream: {e}"))?
        .read_to_end(&mut stream)
        .map_err(|e| e.to_string())?;
    Ok(xls_sheets(&stream)?
        .iter()
        .fold(Grids::default(), |mut all, sheet| {
            all.add(sheet.grids());
            all
        }))
}

/// One sheet of an `.xls` workbook, as one listing of it reads.
#[derive(Debug, Default)]
pub(crate) struct XlsSheet {
    pub(crate) values: Span,
    pub(crate) formulas: Span,
    pub(crate) written: u64,
}

impl XlsSheet {
    fn grids(&self) -> Grids {
        Grids {
            cells: self.values.cells(),
            formulas: self.formulas.cells(),
            written: self.written,
        }
    }
}

/// Each sheet the workbook stream lists (`BoundSheet8`), read from where the listing says it starts:
/// a sheet listed twice is built twice.
pub(crate) fn xls_sheets(stream: &[u8]) -> std::result::Result<Vec<XlsSheet>, String> {
    let mut starts = Vec::new();
    for record in Records(stream) {
        let (typ, data) = record?;
        match typ {
            0x0085 if data.len() >= 6 => starts.push(u32le(data) as usize),
            0x0085 => return Err("a sheet's listing is cut short".into()),
            0x000A => break,
            _ => {}
        }
    }
    starts
        .into_iter()
        .map(|start| {
            let records = stream
                .get(start..)
                .ok_or("a sheet is listed past the end of the workbook")?;
            xls_sheet(records)
        })
        .collect()
}

/// The cells one sheet's records place: those `calamine` reads, by its record types and the
/// lengths it reads them at. Records of a chart or other substream inside the sheet are skipped,
/// as it skips them.
fn xls_sheet(records: &[u8]) -> std::result::Result<XlsSheet, String> {
    let mut sheet = XlsSheet::default();
    let at = |d: &[u8]| (u32::from(u16le(d)), u32::from(u16le(&d[2..])));
    // Where a formula's string value, in the record after it, is placed.
    let mut formula_at = (0, 0);
    let mut seen_bof = false;
    let mut inner = 0usize;
    for record in Records(records) {
        let (typ, d) = record?;
        if inner > 0 {
            match typ {
                0x0809 => inner += 1,
                0x000A => inner -= 1,
                _ => {}
            }
            continue;
        }
        // The shortest of each record `calamine` reads; a shorter one fails the whole workbook
        // there, so nothing past it is built.
        let least = match typ {
            0x0203 => 14,          // Number
            0x0204 | 0x00D6 => 6,  // Label, RString
            0x0205 => 8,           // BoolErr
            0x027E | 0x00FD => 10, // RK, LabelSst
            0x00BD => 6,           // MulRk
            0x0006 => 20,          // Formula
            _ => 0,
        };
        if d.len() < least {
            break;
        }
        match typ {
            0x0809 if seen_bof => inner += 1,
            0x0809 => seen_bof = true,
            0x0203 | 0x0204 | 0x00D6 | 0x0205 | 0x027E | 0x00FD => {
                sheet.values.add(at(d));
                sheet.written += 1;
            }
            // A formula's string value.
            0x0207 => {
                sheet.values.add(formula_at);
                sheet.written += 1;
            }
            0x00BD => {
                // The length `calamine` expects, by its `u16` arithmetic as a release build does it
                // (wrapping): a record of another length fails the workbook.
                let first = u16le(&d[2..]);
                let last = u16le(&d[d.len() - 2..]);
                let n = usize::from(last.wrapping_sub(first).wrapping_add(1));
                if d.len() != 6 + 6 * n {
                    break;
                }
                // One cell for each six bytes between the columns, from the first column on.
                let cells = (d.len() - 6) / 6;
                if cells > 0 {
                    let (row, first) = at(d);
                    sheet.values.add((row, first));
                    sheet.values.add((row, first + cells as u32 - 1));
                    sheet.written += cells as u64;
                }
            }
            0x0006 => {
                formula_at = at(d);
                // Its value, when it is not a string to follow, and the formula itself.
                sheet.values.add(formula_at);
                sheet.formulas.add(formula_at);
                sheet.written += 1;
            }
            0x000A => break,
            _ => {}
        }
    }
    Ok(sheet)
}

/// The records of a BIFF stream: type and data. A `CONTINUE` is a record of its own here.
struct Records<'a>(&'a [u8]);

impl<'a> Iterator for Records<'a> {
    type Item = std::result::Result<(u16, &'a [u8]), String>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.0.is_empty() {
            return None;
        }
        if self.0.len() < 4 {
            self.0 = &[];
            return Some(Err("a record is cut short".into()));
        }
        let typ = u16le(self.0);
        let len = usize::from(u16le(&self.0[2..]));
        let Some(data) = self.0.get(4..4 + len) else {
            self.0 = &[];
            return Some(Err("a record runs past the end of the workbook".into()));
        };
        self.0 = &self.0[4 + len..];
        Some(Ok((typ, data)))
    }
}

fn u16le(b: &[u8]) -> u16 {
    u16::from_le_bytes([b[0], b[1]])
}

fn u32le(b: &[u8]) -> u32 {
    u32::from_le_bytes([b[0], b[1], b[2], b[3]])
}

/// Most rows and columns of an `.ods` table `calamine` reads, past which it drops repeats.
const ODS_ROWS: u64 = 1_048_576;
const ODS_COLUMNS: u64 = 16_384;

/// The grids an `.ods` workbook will be built into: every table of `content.xml`, as `calamine`
/// builds all of them at open — the cells it gathers row by row, then the values' and formulas'
/// grids it rebuilds them into. An error means `calamine` will not open the file either.
pub(crate) fn ods(bytes: &[u8]) -> std::result::Result<Grids, String> {
    Ok(ods_tables(bytes)?
        .iter()
        .fold(Grids::default(), |mut all, t| {
            all.add(t.grids());
            all
        }))
}

/// One table of an `.ods` workbook, as `calamine` gathers it: counted as its rows come, so the
/// count holds nothing per row.
#[derive(Debug, Default)]
pub(crate) struct OdsTable {
    /// Cells gathered row by row, a value and a formula for each.
    gathered: u64,
    values: Rebuilt,
    formulas: Rebuilt,
    written: u64,
}

/// A row as `calamine` gathers it: the cells it gathers for it, and where among them the first
/// and last value, and formula, are.
#[derive(Debug, Default, Clone, Copy)]
struct OdsRow {
    gathered: u64,
    values: Option<(u64, u64)>,
    formulas: Option<(u64, u64)>,
}

/// The grid `calamine` rebuilds a table's gathered cells into, for values or formulas: from the
/// first row holding one to the last, each as often as it repeats, as wide as the columns between
/// the first and the last.
#[derive(Debug, Default, Clone, Copy)]
struct Rebuilt {
    /// The first and last column holding one.
    cols: Option<(u64, u64)>,
    /// Rows from the first holding one through the last.
    rows: u64,
    /// Rows since the last holding one: the grid's only if another follows.
    after: u64,
}

impl Rebuilt {
    fn row(&mut self, repeats: u64, held: Option<(u64, u64)>) {
        match (held, self.cols) {
            (Some(run), None) => {
                self.cols = Some(run);
                self.rows = repeats;
            }
            (Some(run), Some(_)) => {
                self.cols = Some(widen(self.cols, run));
                self.rows = self.rows.saturating_add(self.after).saturating_add(repeats);
                self.after = 0;
            }
            (None, Some(_)) => self.after = self.after.saturating_add(repeats),
            (None, None) => {}
        }
    }

    /// Its rows and columns, as `Range::get_size` gives them.
    fn size(&self) -> (u64, u64) {
        self.cols
            .map_or((0, 0), |(lo, hi)| (self.rows, hi - lo + 1))
    }

    fn cells(&self) -> u64 {
        let (rows, cols) = self.size();
        rows.saturating_mul(cols)
    }
}

impl OdsTable {
    fn row(&mut self, repeats: u64, row: OdsRow) {
        self.gathered = self.gathered.saturating_add(row.gathered);
        self.values.row(repeats, row.values);
        self.formulas.row(repeats, row.formulas);
    }

    fn grids(&self) -> Grids {
        Grids {
            // Both what is gathered and the grids it is rebuilt into are held at once.
            cells: self.gathered.saturating_add(self.values.cells()),
            formulas: self.gathered.saturating_add(self.formulas.cells()),
            written: self.written,
        }
    }

    #[cfg(test)]
    pub(crate) fn values_size(&self) -> (u64, u64) {
        self.values.size()
    }

    #[cfg(test)]
    pub(crate) fn formulas_size(&self) -> (u64, u64) {
        self.formulas.size()
    }
}

type Xml<'a> = quick_xml::Reader<BufReader<zip::read::ZipFile<'a, Cursor<&'a [u8]>>>>;

/// Each table of an `.ods` workbook's `content.xml` that `calamine` reads: one with a name.
pub(crate) fn ods_tables(bytes: &[u8]) -> std::result::Result<Vec<OdsTable>, String> {
    let mut zip = zip::ZipArchive::new(Cursor::new(bytes)).map_err(|e| e.to_string())?;
    let content = zip
        .by_name("content.xml")
        .map_err(|e| format!("content.xml: {e}"))?;
    // Read as `calamine` reads it, so it meets the same events.
    let mut xml = quick_xml::Reader::from_reader(BufReader::new(content));
    let config = xml.config_mut();
    config.check_end_names = false;
    config.trim_text(false);
    config.check_comments = false;
    config.expand_empty_elements = true;
    let mut tables = Vec::new();
    let mut buf = Vec::new();
    loop {
        buf.clear();
        match xml.read_event_into(&mut buf).map_err(|e| e.to_string())? {
            Event::Start(e) if e.name() == QName("table:table") => {
                if attr(&e, "table:name")?.is_some() {
                    tables.push(ods_table(&mut xml)?);
                }
            }
            Event::Eof => break,
            _ => {}
        }
    }
    Ok(tables)
}

fn ods_table(xml: &mut Xml<'_>) -> std::result::Result<OdsTable, String> {
    let mut table = OdsTable::default();
    let mut rows = 0u64;
    let mut buf = Vec::new();
    loop {
        buf.clear();
        match xml.read_event_into(&mut buf).map_err(|e| e.to_string())? {
            Event::Start(e) if e.name() == QName("table:table-row") => {
                let repeats = match attr(&e, "table:number-rows-repeated")? {
                    Some(v) => quick_xml::escape::unescape(&v)
                        .map_err(|e| e.to_string())?
                        .parse::<usize>()
                        .map_err(|e| e.to_string())? as u64,
                    None => 1,
                };
                let repeats = repeats.min(ODS_ROWS.saturating_sub(rows));
                rows += repeats;
                let row = ods_row(xml, &mut table.written)?;
                table.row(repeats, row);
            }
            Event::End(e) if e.name() == QName("table:table") => return Ok(table),
            Event::Eof => return Err("a table is not closed".into()),
            _ => {}
        }
    }
}

fn ods_row(xml: &mut Xml<'_>, written: &mut u64) -> std::result::Result<OdsRow, String> {
    let mut row = OdsRow::default();
    // Empty cells are gathered only when a cell follows them.
    let mut empty = 0u64;
    let mut buf = Vec::new();
    loop {
        buf.clear();
        match xml.read_event_into(&mut buf).map_err(|e| e.to_string())? {
            Event::Start(e)
                if e.name() == QName("table:table-cell")
                    || e.name() == QName("table:covered-table-cell") =>
            {
                let name = e.name().into_inner().to_string();
                let repeats = match attr(&e, "table:number-columns-repeated")? {
                    Some(v) => v.parse::<usize>().map_err(|e| e.to_string())? as u64,
                    None => 1,
                };
                let cell = OdsCell::of(&e)?;
                row.gathered += empty.min(ODS_COLUMNS.saturating_sub(row.gathered));
                let repeats = repeats.min(ODS_COLUMNS.saturating_sub(row.gathered));
                if cell.value || cell.formula {
                    if repeats > 0 {
                        let run = (row.gathered, row.gathered + repeats - 1);
                        if cell.value {
                            row.values = Some(widen(row.values, run));
                        }
                        if cell.formula {
                            row.formulas = Some(widen(row.formulas, run));
                        }
                    }
                    row.gathered += repeats;
                    empty = 0;
                    *written += 1;
                } else {
                    empty = repeats;
                }
                if cell.text {
                    // Its text runs to the first cell's end, as `calamine` reads it.
                    skip_text(xml)?;
                } else {
                    let mut skip = Vec::new();
                    xml.read_to_end_into(QName(&name), &mut skip)
                        .map_err(|e| e.to_string())?;
                }
            }
            Event::Text(t) if t.bytes().all(|b| matches!(b, b' ' | b'\t' | b'\r' | b'\n')) => {}
            Event::End(e) if e.name() == QName("table:table-row") => return Ok(row),
            // `calamine` refuses anything else in a row.
            e => return Err(format!("a table row holds {e:?}")),
        }
    }
}

fn widen(span: Option<(u64, u64)>, (a, b): (u64, u64)) -> (u64, u64) {
    span.map_or((a, b), |(lo, hi)| (lo.min(a), hi.max(b)))
}

/// What a cell holds, as `calamine` reads its attributes.
struct OdsCell {
    value: bool,
    formula: bool,
    /// Its value is its text, read up to the end of the cell.
    text: bool,
}

impl OdsCell {
    fn of(e: &BytesStart<'_>) -> std::result::Result<OdsCell, String> {
        let mut set = false;
        let mut string = false;
        let mut error = false;
        let mut empty_string = false;
        let mut formula = false;
        for a in e.attributes().with_checks(false) {
            let a = a.map_err(|e| e.to_string())?;
            match a.key.into_inner() {
                "office:value" | "office:boolean-value" if !set => set = true,
                key @ ("office:string-value" | "office:date-value" | "office:time-value")
                    if !set =>
                {
                    set = true;
                    empty_string = key == "office:string-value" && a.value.is_empty();
                }
                "office:value-type" if !set => string = a.value == "string",
                "calcext:value-type" => error = a.value == "error",
                "table:formula" => formula = !a.value.is_empty(),
                _ => {}
            }
        }
        let text = (!set && string) || (error && empty_string);
        Ok(OdsCell {
            value: set || text,
            formula,
            text,
        })
    }
}

/// A cell's text, up to the first end of a cell, with its annotations skipped.
fn skip_text(xml: &mut Xml<'_>) -> std::result::Result<(), String> {
    let mut buf = Vec::new();
    loop {
        buf.clear();
        match xml.read_event_into(&mut buf).map_err(|e| e.to_string())? {
            Event::End(e)
                if e.name() == QName("table:table-cell")
                    || e.name() == QName("table:covered-table-cell") =>
            {
                return Ok(())
            }
            Event::Start(e) if e.name() == QName("office:annotation") => loop {
                buf.clear();
                match xml.read_event_into(&mut buf).map_err(|e| e.to_string())? {
                    Event::End(e) if e.name() == QName("office:annotation") => break,
                    Event::Eof => return Err("an annotation is not closed".into()),
                    _ => {}
                }
            },
            Event::Eof => return Err("a cell is not closed".into()),
            _ => {}
        }
    }
}

/// An attribute's raw value, as `calamine` finds it: the first of that name.
fn attr(e: &BytesStart<'_>, name: &str) -> std::result::Result<Option<String>, String> {
    for a in e.attributes().with_checks(false) {
        let a = a.map_err(|e| e.to_string())?;
        if a.key.into_inner() == name {
            return Ok(Some(a.value.into_owned()));
        }
    }
    Ok(None)
}

/// Workbooks built byte by byte, for the tests here and the reader's.
#[cfg(test)]
pub(crate) mod fixtures {
    use std::io::{Cursor, Write};

    /// A BIFF record.
    pub(crate) fn rec(typ: u16, data: &[u8]) -> Vec<u8> {
        let mut out = typ.to_le_bytes().to_vec();
        out.extend((data.len() as u16).to_le_bytes());
        out.extend(data);
        out
    }

    fn at(row: u16, col: u16) -> Vec<u8> {
        [row.to_le_bytes(), col.to_le_bytes(), 0u16.to_le_bytes()].concat()
    }

    /// The start of a BIFF8 substream of kind `dt` (5 the workbook, 0x10 a sheet, 0x20 a chart).
    pub(crate) fn bof(dt: u16) -> Vec<u8> {
        let mut data = vec![0x00, 0x06];
        data.extend(dt.to_le_bytes());
        data.extend([0u8; 12]);
        rec(0x0809, &data)
    }

    pub(crate) fn eof() -> Vec<u8> {
        rec(0x000A, &[])
    }

    pub(crate) fn number(row: u16, col: u16, v: f64) -> Vec<u8> {
        rec(0x0203, &[at(row, col), v.to_le_bytes().to_vec()].concat())
    }

    pub(crate) fn label(row: u16, col: u16, s: &str) -> Vec<u8> {
        let mut data = at(row, col);
        data.extend((s.len() as u16).to_le_bytes());
        data.push(0);
        data.extend(s.as_bytes());
        rec(0x0204, &data)
    }

    /// Whole numbers `values` in a row from column `first` on.
    pub(crate) fn mul_rk(row: u16, first: u16, values: &[i32]) -> Vec<u8> {
        let mut data = [row.to_le_bytes(), first.to_le_bytes()].concat();
        for v in values {
            data.extend(0u16.to_le_bytes());
            data.extend(((v << 2) | 2).to_le_bytes());
        }
        data.extend((first + values.len() as u16 - 1).to_le_bytes());
        rec(0x00BD, &data)
    }

    /// A formula of the number `n`, its value `n`.
    pub(crate) fn formula(row: u16, col: u16, n: u16) -> Vec<u8> {
        let mut data = at(row, col);
        data.extend(f64::from(n).to_le_bytes());
        data.extend([0u8; 6]);
        data.extend(3u16.to_le_bytes());
        data.push(0x1E);
        data.extend(n.to_le_bytes());
        rec(0x0006, &data)
    }

    /// An `.xls` workbook whose sheets are `sheets`' records, each listed by the names `listings`
    /// give it (a sheet may be listed twice, or not at all).
    pub(crate) fn xls_book(listings: &[(&str, usize)], sheets: &[Vec<u8>]) -> Vec<u8> {
        let listing = |start: u32, name: &str| {
            let mut data = start.to_le_bytes().to_vec();
            data.extend([0, 0, name.len() as u8, 0]);
            data.extend(name.as_bytes());
            rec(0x0085, &data)
        };
        let head: usize = bof(5).len()
            + listings
                .iter()
                .map(|(n, _)| listing(0, n).len())
                .sum::<usize>()
            + eof().len();
        let bodies: Vec<Vec<u8>> = sheets
            .iter()
            .map(|s| [bof(0x10), s.clone(), eof()].concat())
            .collect();
        let mut starts = Vec::new();
        let mut at = head;
        for body in &bodies {
            starts.push(at as u32);
            at += body.len();
        }
        let mut stream = bof(5);
        for (name, sheet) in listings {
            stream.extend(listing(starts[*sheet], name));
        }
        stream.extend(eof());
        for body in bodies {
            stream.extend(body);
        }
        let mut book = cfb::CompoundFile::create(Cursor::new(Vec::new())).unwrap();
        {
            let mut s = book.create_stream("Workbook").unwrap();
            s.write_all(&stream).unwrap();
            s.flush().unwrap();
        }
        book.flush().unwrap();
        book.into_inner().into_inner()
    }

    /// An `.ods` workbook whose `content.xml` spreadsheet holds `tables`.
    pub(crate) fn ods_book(tables: &str) -> Vec<u8> {
        let content = format!(
            r#"<?xml version="1.0" encoding="UTF-8"?><office:document-content xmlns:office="urn:oasis:names:tc:opendocument:xmlns:office:1.0" xmlns:table="urn:oasis:names:tc:opendocument:xmlns:table:1.0" xmlns:text="urn:oasis:names:tc:opendocument:xmlns:text:1.0" office:version="1.2"><office:body><office:spreadsheet>{tables}</office:spreadsheet></office:body></office:document-content>"#
        );
        let parts = [
            ("mimetype", "application/vnd.oasis.opendocument.spreadsheet"),
            (
                "META-INF/manifest.xml",
                r#"<?xml version="1.0" encoding="UTF-8"?><manifest:manifest xmlns:manifest="urn:oasis:names:tc:opendocument:xmlns:manifest:1.0"/>"#,
            ),
            ("content.xml", &content),
        ];
        let mut zip = zip::ZipWriter::new(Cursor::new(Vec::new()));
        for (name, part) in parts {
            zip.start_file(
                name,
                zip::write::SimpleFileOptions::default()
                    .compression_method(zip::CompressionMethod::Stored),
            )
            .unwrap();
            zip.write_all(part.as_bytes()).unwrap();
        }
        zip.finish().unwrap().into_inner()
    }
}

#[cfg(test)]
mod tests {
    use super::fixtures::*;
    use super::*;
    use calamine::Reader;

    /// Grids within the budget, or dense enough, are built; a sparse grid over the budget is not.
    #[test]
    fn a_sparse_grid_over_the_budget_is_refused() {
        let per = std::mem::size_of::<Data>() as u64;
        let grids = |cells, written| Grids {
            cells,
            formulas: 0,
            written,
        };
        grids(1000, 2).check("w", "sheet `a`", 1000 * per).unwrap();
        grids(1000, 250).check("w", "sheet `a`", per).unwrap();
        let err = grids(1000, 249).check("w", "sheet `a`", per).unwrap_err();
        assert!(matches!(err, EngineError::TooLarge(_)), "{err}");
        assert!(
            err.to_string().contains("sheet `a` spans 1000 cells"),
            "{err}"
        );
        // Formulas weigh too.
        let both = Grids {
            cells: 10,
            formulas: 1000,
            written: 2,
        };
        assert!(both.check("w", "it", 500).is_err());
    }

    /// The grids counted for each sheet an `.xls` lists are the ones `calamine` builds for it:
    /// a stray cell far from the rest, a run of numbers in one record, a formula, a chart inside
    /// the sheet (whose cells it skips), a sheet with no cells, and a sheet listed twice.
    #[test]
    fn an_xls_sheet_is_counted_as_calamine_builds_it() {
        let sheet = [
            number(0, 0, 1.0),
            label(2, 3, "x"),
            mul_rk(5, 1, &[1, 2, 3, 4]),
            bof(0x20),
            number(900, 90, 1.0),
            eof(),
            formula(7, 6, 2),
            number(40, 9, 3.0),
        ]
        .concat();
        let listings = [("A", 0), ("B", 1), ("A again", 0)];
        let book = xls_book(&listings, &[sheet, Vec::new()]);
        let mut workbook = calamine::Xls::new(Cursor::new(book.as_slice())).unwrap();
        let mut stream = Vec::new();
        cfb::CompoundFile::open(Cursor::new(book.as_slice()))
            .unwrap()
            .open_stream("Workbook")
            .unwrap()
            .read_to_end(&mut stream)
            .unwrap();
        let counted = xls_sheets(&stream).unwrap();
        assert_eq!(counted.len(), 3, "each listing is a sheet built");
        for ((name, _), sheet) in listings.iter().zip(&counted) {
            let values = workbook.worksheet_range(name).unwrap();
            let formulas = workbook.worksheet_formula(name).unwrap();
            assert_eq!(sheet.values.size(), values.get_size(), "{name}");
            assert_eq!(sheet.formulas.size(), formulas.get_size(), "{name}");
        }
        assert_eq!(counted[0].values.size(), (41, 10));
        let grids = super::xls(&book).unwrap();
        assert_eq!(grids.cells, 2 * 41 * 10);
        assert_eq!(grids.formulas, 2);
        // A number, a label, four in a run, a formula and the stray number; the chart's is not.
        assert_eq!(grids.written, 2 * 8);
    }

    /// A small, seeded generator for the differential tests below.
    struct Lcg(u64);

    impl Lcg {
        fn below(&mut self, n: u64) -> u64 {
            self.0 = self
                .0
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            (self.0 >> 33) % n
        }
    }

    /// Sixty-four workbooks of cells placed at random, of every kind of record counted, some inside
    /// a chart, one sheet listed twice: each sheet is counted at the sizes `calamine` builds.
    #[test]
    fn random_xls_sheets_are_counted_as_calamine_builds_them() {
        for seed in 0..64 {
            let mut rng = Lcg(seed);
            let sheets: Vec<Vec<u8>> = (0..2)
                .map(|_| {
                    (0..rng.below(12))
                        .flat_map(|_| {
                            let (row, col) = (rng.below(300) as u16, rng.below(60) as u16);
                            match rng.below(6) {
                                0 => number(row, col, 1.0),
                                1 => label(row, col, "x"),
                                2 => mul_rk(row, col, &vec![1; 1 + rng.below(5) as usize]),
                                3 => formula(row, col, 7),
                                4 => [bof(0x20), number(row, col, 1.0), eof()].concat(),
                                // A formula's string value.
                                _ => rec(0x0207, &[1, 0, 0, b'y']),
                            }
                        })
                        .collect()
                })
                .collect();
            let listings = [("One", 0), ("Two", 1), ("One again", 0)];
            let book = xls_book(&listings, &sheets);
            let mut workbook = calamine::Xls::new(Cursor::new(book.as_slice())).unwrap();
            let mut stream = Vec::new();
            cfb::CompoundFile::open(Cursor::new(book.as_slice()))
                .unwrap()
                .open_stream("Workbook")
                .unwrap()
                .read_to_end(&mut stream)
                .unwrap();
            let counted = xls_sheets(&stream).unwrap();
            for ((name, _), sheet) in listings.iter().zip(&counted) {
                let values = workbook.worksheet_range(name).unwrap().get_size();
                let formulas = workbook.worksheet_formula(name).unwrap().get_size();
                assert_eq!(sheet.values.size(), values, "seed {seed}, {name}");
                assert_eq!(sheet.formulas.size(), formulas, "seed {seed}, {name}");
            }
        }
    }

    /// Sixty-four workbooks of tables of rows and cells repeated at random, empty, covered, valued,
    /// with formulas with and without values, and text: each table is counted at the sizes
    /// `calamine` rebuilds it into.
    #[test]
    fn random_ods_tables_are_counted_as_calamine_builds_them() {
        for seed in 0..64 {
            let mut rng = Lcg(seed);
            let mut tables = String::new();
            for t in 0..2 {
                tables += &format!(r#"<table:table table:name="T{t}">"#);
                for _ in 0..rng.below(10) {
                    let rows = 1 + rng.below(4) * rng.below(4);
                    tables += &format!(r#"<table:table-row table:number-rows-repeated="{rows}">"#);
                    for _ in 0..1 + rng.below(5) {
                        let cols = 1 + rng.below(3) * rng.below(4);
                        let cell = if rng.below(4) == 0 {
                            "table:covered-table-cell"
                        } else {
                            "table:table-cell"
                        };
                        let cell = match rng.below(5) {
                            0 => format!(r#"<{cell} table:number-columns-repeated="{cols}"/>"#),
                            1 => format!(
                                r#"<{cell} table:number-columns-repeated="{cols}" office:value-type="float" office:value="1"/>"#
                            ),
                            2 => format!(
                                r#"<{cell} table:number-columns-repeated="{cols}" office:value-type="float" office:value="2" table:formula="of:=1+1"/>"#
                            ),
                            3 => format!(
                                r#"<{cell} table:number-columns-repeated="{cols}" table:formula="of:=[.A1]"/>"#
                            ),
                            _ => format!(
                                r#"<{cell} table:number-columns-repeated="{cols}" office:value-type="string"><text:p>t</text:p></{cell}>"#
                            ),
                        };
                        tables += &cell;
                    }
                    tables += "</table:table-row>";
                }
                tables += "</table:table>";
            }
            let book = ods_book(&tables);
            let mut workbook = calamine::Ods::new(Cursor::new(book.as_slice())).unwrap();
            let counted = ods_tables(&book).unwrap();
            assert_eq!(counted.len(), 2);
            for (t, table) in counted.iter().enumerate() {
                let name = format!("T{t}");
                let size = |(r, c): (u64, u64)| (r as usize, c as usize);
                let values = workbook.worksheet_range(&name).unwrap().get_size();
                let formulas = workbook.worksheet_formula(&name).unwrap().get_size();
                assert_eq!(size(table.values_size()), values, "seed {seed}, {name}");
                assert_eq!(size(table.formulas_size()), formulas, "seed {seed}, {name}");
            }
        }
    }

    /// The grids counted for each `.ods` table are the ones `calamine` rebuilds its cells into:
    /// empty cells before a value, repeated rows and cells, covered cells, a text cell, formulas,
    /// and a table far wider than its values.
    #[test]
    fn an_ods_table_is_counted_as_calamine_builds_it() {
        let book = ods_book(concat!(
            r#"<table:table table:name="Data">"#,
            r#"<table:table-row><table:table-cell office:value-type="float" office:value="1"/><table:table-cell table:number-columns-repeated="3"/><table:table-cell office:value-type="string"><text:p>x</text:p></table:table-cell></table:table-row>"#,
            r#"<table:table-row table:number-rows-repeated="5"><table:table-cell table:number-columns-repeated="2"/></table:table-row>"#,
            r#"<table:table-row table:number-rows-repeated="3"><table:table-cell table:number-columns-repeated="2"/><table:table-cell office:value-type="float" office:value="2" table:formula="of:=1+1" table:number-columns-repeated="4"/></table:table-row>"#,
            r#"<table:table-row> <table:covered-table-cell table:number-columns-repeated="7"/><table:table-cell office:value-type="float" office:value="3"/></table:table-row>"#,
            r#"<table:table-row table:number-rows-repeated="9"><table:table-cell/></table:table-row>"#,
            r#"</table:table>"#,
            r#"<table:table table:name="Sparse">"#,
            r#"<table:table-row><table:table-cell office:value-type="float" office:value="1"/></table:table-row>"#,
            r#"<table:table-row table:number-rows-repeated="1000"><table:table-cell/></table:table-row>"#,
            r#"<table:table-row><table:table-cell table:number-columns-repeated="100"/><table:table-cell office:value-type="float" office:value="2"/></table:table-row>"#,
            r#"</table:table>"#,
        ));
        let mut workbook = calamine::Ods::new(Cursor::new(book.as_slice())).unwrap();
        let tables = ods_tables(&book).unwrap();
        assert_eq!(tables.len(), 2);
        for (name, table) in ["Data", "Sparse"].iter().zip(&tables) {
            let size = |(r, c): (u64, u64)| (r as usize, c as usize);
            let values = workbook.worksheet_range(name).unwrap();
            let formulas = workbook.worksheet_formula(name).unwrap();
            assert_eq!(size(table.values_size()), values.get_size(), "{name}");
            assert_eq!(size(table.formulas_size()), formulas.get_size(), "{name}");
        }
        assert_eq!(tables[0].values_size(), (10, 8));
        assert_eq!(tables[1].values_size(), (1002, 101));
        let grids = super::ods(&book).unwrap();
        // Gathered: 5 + 6 + 8 in Data, 1 + 101 in Sparse, then rebuilt.
        assert_eq!(grids.cells, 19 + 102 + 10 * 8 + 1002 * 101);
        assert_eq!(grids.formulas, 19 + 102 + 3 * 4);
        assert_eq!(grids.written, 6);
    }
}
