//! How large a workbook's sheets will be once `calamine` has read them, counted before it builds
//! them.
//!
//! `calamine` holds a sheet as a dense grid: a cell for every place between its first and last
//! value, whatever lies between, and for `.xls` and `.ods` a second grid of formulas. Two values
//! far apart in a file of a few hundred bytes make a grid of gigabytes, and `calamine` refuses only
//! past 100 million cells. [`Grids::check`] holds a sheet to a limit of Lakeleto's own: grids over
//! [`GRID_BUDGET`] bytes are built only when at least one of their cells in [`DENSITY`] holds a value
//! the file writes, so what they take grows with what the file holds, not with how far apart it
//! puts it. Where that could decide the check, a cell counts once however often the file writes
//! it ([`Places`]): `calamine` builds it once.
//!
//! The text in a grid's cells counts toward [`GRID_BUDGET`] too, and past it the cells may hold
//! at most [`DENSITY`] times the sum of the text the file writes and [`TEXT_CELL`] bytes for each
//! string it writes into a cell ([`Text`]): `calamine` copies a shared string into every cell that names it,
//! and an `.ods` makes a run of spaces from a count, so a short file could otherwise make
//! gigabytes of text.
//!
//! An `.xlsx` or `.xlsb` sheet is read cell by cell, and its grid and text are counted as it is
//! read ([`Span`], [`Text`]), its shared strings still the workbook's own. An `.xls` or `.ods`
//! workbook has every sheet built when `calamine` opens it, so [`xls`] and [`ods`] count them from
//! the file first, record by record and element by element the way `calamine` 0.39 reads them,
//! never fewer — an `.xls`'s shared strings as it decodes them. The text of an `.xls`'s formulas,
//! which `calamine` renders from their tokens (names and sheet names among them, a shared formula
//! once for each cell it covers), is not counted.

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

/// Past the budget, the bytes of text each cell holding text may hold beyond the text the file
/// writes, before [`DENSITY`]: a cell's own size, as each value written stands for a cell.
pub(crate) const TEXT_CELL: u64 = std::mem::size_of::<Data>() as u64;

/// The grids a sheet, or a workbook, will be built into, and the text in them.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Grids {
    /// Cells of values, empty ones among them.
    pub(crate) cells: u64,
    /// Cells of formulas (`.xls`, `.ods`), each a `String`, empty ones among them.
    pub(crate) formulas: u64,
    /// Values the file writes, each once however many cells it repeats into; and where that
    /// could decide [`Self::check`], cells written, each once however often the file writes it.
    pub(crate) written: u64,
    /// Bytes of text the cells hold: a copy in every cell holding it.
    pub(crate) text: u64,
    /// Strings the file writes into cells, each once however many cells it repeats into; and
    /// where that could decide [`Self::check`], cells written a string, each once.
    pub(crate) texts: u64,
    /// Bytes of text the file writes: each string once, however many cells copy it.
    pub(crate) text_written: u64,
    /// The cells of a sheet spanning more than the [`calamine::MAX_CELLS`] it builds, found where
    /// its places would be counted ([`Self::turns_on_credit`]): `calamine` refuses that grid, so
    /// [`Self::check`] does. Zero for none.
    pub(crate) beyond: u64,
}

impl Grids {
    /// The bytes the grids take, without their text.
    fn grid_bytes(&self) -> u64 {
        let size = |n: u64, each: usize| n.saturating_mul(each as u64);
        size(self.cells, std::mem::size_of::<Data>())
            .saturating_add(size(self.formulas, std::mem::size_of::<String>()))
    }

    /// The bytes the grids and their text take.
    pub(crate) fn bytes(&self) -> u64 {
        self.grid_bytes().saturating_add(self.text)
    }

    fn add(&mut self, other: Grids) {
        self.cells = self.cells.saturating_add(other.cells);
        self.formulas = self.formulas.saturating_add(other.formulas);
        self.written = self.written.saturating_add(other.written);
        self.text = self.text.saturating_add(other.text);
        self.texts = self.texts.saturating_add(other.texts);
        self.text_written = self.text_written.saturating_add(other.text_written);
        // The widest sheet, not a sum: each sheet is built on its own.
        self.beyond = self.beyond.max(other.beyond);
    }

    /// Cells of values and of formulas.
    fn all_cells(&self) -> u64 {
        self.cells.saturating_add(self.formulas)
    }

    /// Grids over `budget` bytes holding more than [`DENSITY`] cells for each value written.
    fn too_sparse(&self, budget: u64) -> bool {
        self.grid_bytes() > budget && self.all_cells() > DENSITY.saturating_mul(self.written)
    }

    /// The text the cells may hold past the budget: [`DENSITY`] times the sum of what the file
    /// writes and [`TEXT_CELL`] bytes for each cell it writes a string into.
    fn text_allowed(&self) -> u64 {
        self.texts
            .saturating_mul(TEXT_CELL)
            .saturating_add(self.text_written)
            .saturating_mul(DENSITY)
    }

    /// Grids and text over `budget` bytes together whose text is more than allowed.
    fn too_wordy(&self, budget: u64) -> bool {
        self.bytes() > budget && self.text > self.text_allowed()
    }

    /// Refuse grids over `budget` bytes that hold more than [`DENSITY`] cells for each value
    /// written, and grids and text over it together whose text is more than [`DENSITY`] times the
    /// sum of what the file writes and [`TEXT_CELL`] bytes for each string it writes into a cell:
    /// `what` (a sheet, or a workbook) in `shown`. The cells are held to the budget by their own
    /// bytes, so text does not make a small grid's blank cells count against it.
    pub(crate) fn check(&self, shown: &str, what: &str, budget: u64) -> Result<()> {
        if self.beyond > 0 {
            return Err(EngineError::TooLarge(format!(
                "{shown}: {what} has a sheet spanning {} cells, more than the {} a sheet is built \
                 with. Clear the cells far from the table, or save the sheet as CSV",
                self.beyond,
                calamine::MAX_CELLS,
            )));
        }
        if self.too_sparse(budget) {
            return Err(EngineError::TooLarge(format!(
                "{shown}: {what} spans {} cells, {} MiB, for {} values: Lakeleto builds more \
                 than {} MiB of a spreadsheet's cells only when at least one cell in {DENSITY} \
                 holds a value. Clear the cells far from the table, or save the sheet as CSV",
                self.all_cells(),
                self.bytes() >> 20,
                self.written,
                budget >> 20,
            )));
        }
        if self.too_wordy(budget) {
            return Err(EngineError::TooLarge(format!(
                "{shown}: {what} holds {} MiB of text, copied from {} bytes the file writes into {} \
                 cells: Lakeleto builds more than {} MiB of a spreadsheet only when its cells hold \
                 at most {DENSITY} times the sum of the text the file writes and {TEXT_CELL} bytes \
                 for each string it writes into a cell. Save the sheet as CSV",
                self.text >> 20,
                self.text_written,
                self.texts,
                budget >> 20,
            )));
        }
        Ok(())
    }

    /// Whether what the file is credited as writing could decide [`Self::check`]: the grids are
    /// over `budget`, and pass held to the records the file writes. Places written to are never
    /// more than the records writing them, so a refusal by records stands, and under the budget
    /// nothing is refused: only here are the places counted ([`Places`]), and then within four of
    /// them for each record.
    pub(crate) fn turns_on_credit(&self, budget: u64) -> bool {
        self.bytes() > budget && !self.too_sparse(budget) && !self.too_wordy(budget)
    }
}

/// The text a sheet's cells will hold, counted as its cells are read.
#[derive(Debug, Default)]
pub(crate) struct Text {
    held: u64,
    cells: u64,
    written: u64,
    /// The strings written once and copied into cells already counted, by what names them.
    seen: std::collections::HashSet<u64>,
}

/// What a string a cell holds is credited as, named so the two cannot be swapped.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Credit {
    /// A cell holding a string: the first string written to its place.
    pub(crate) cell: bool,
    /// Its bytes as written: the first time its record is read.
    pub(crate) bytes: bool,
}

impl Text {
    /// A cell holding `len` bytes of text the file writes for it. It is credited as a cell holding
    /// a string only when `credit.cell`, and its bytes as written only when `credit.bytes`, the
    /// first time its record is read (a sheet listed twice is built twice from the same records).
    /// Each copy is held: `calamine` gathers every cell a record writes before it builds the grid.
    pub(crate) fn own(&mut self, credit: Credit, len: u64) {
        self.held = self.held.saturating_add(len);
        if credit.cell {
            self.cells += 1;
        }
        if credit.bytes {
            self.written = self.written.saturating_add(len);
        }
    }

    /// A cell holding a copy of the string `key` names, `len` bytes, written once in the file:
    /// the cell credited only when `cell`, the string the first time any cell copies it.
    pub(crate) fn shared(&mut self, cell: bool, key: u64, len: u64) {
        self.held = self.held.saturating_add(len);
        if cell {
            self.cells += 1;
        }
        if self.seen.insert(key) {
            self.written = self.written.saturating_add(len);
        }
    }

    /// `grids` with this text in them.
    pub(crate) fn in_grids(&self, grids: Grids) -> Grids {
        Grids {
            text: self.held,
            texts: self.cells,
            text_written: self.written,
            ..grids
        }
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

/// The cells of a span, each marked the first time something is written to it, so a cell written
/// again and again is credited once: `calamine` builds it once, the last write in it. A bit a
/// cell, so only for a span within the [`calamine::MAX_CELLS`] it builds.
#[derive(Debug)]
pub(crate) struct Places {
    first: (u32, u32),
    width: u64,
    cells: u64,
    bits: Vec<u64>,
}

impl Places {
    /// For `span`'s cells: `None` past [`calamine::MAX_CELLS`], a grid `calamine` refuses to build.
    pub(crate) fn of(span: &Span) -> Option<Places> {
        let cells = span.cells();
        if cells > calamine::MAX_CELLS as u64 {
            return None;
        }
        let (first, width) = span.0.map_or(((0, 0), 0), |((r0, c0), (_, c1))| {
            ((r0, c0), u64::from(c1 - c0) + 1)
        });
        Some(Places {
            first,
            width,
            cells,
            bits: vec![0; cells.div_ceil(64) as usize],
        })
    }

    /// A set of the same span with nothing written yet: for a second count over the cells the
    /// first was made for, with no second check of the span that could fail.
    pub(crate) fn cleared(&self) -> Places {
        Places {
            first: self.first,
            width: self.width,
            cells: self.cells,
            bits: vec![0; self.bits.len()],
        }
    }

    /// Whether `(row, col)` is written to now for the first time. A place outside the span never is.
    pub(crate) fn first(&mut self, (row, col): (u32, u32)) -> bool {
        let (r0, c0) = self.first;
        if row < r0 || col < c0 || u64::from(col - c0) >= self.width {
            return false;
        }
        let i = u64::from(row - r0) * self.width + u64::from(col - c0);
        if i >= self.cells {
            return false;
        }
        let bit = 1u64 << (i % 64);
        let word = &mut self.bits[(i / 64) as usize];
        let fresh = *word & bit == 0;
        *word |= bit;
        fresh
    }
}

/// The grids an `.xls` workbook will be built into: every sheet it lists, each grid of values and
/// of formulas, and the text of its values, as `calamine` builds all of them at open. The text of
/// its formulas, which `calamine` renders from their tokens, is not counted. An error means
/// `calamine` will not open the file either.
///
/// What the file writes is credited by the records writing it, and where that could decide the
/// check against `budget` ([`Grids::turns_on_credit`]), by the places they write to: the sheets
/// are walked again, a value credited only at a cell no value was written to before, and a string
/// only at a cell no string was. A formula's string value lands on its formula's cell, and a run
/// of records writing one cell again builds one cell.
pub(crate) fn xls(bytes: &[u8], budget: u64) -> std::result::Result<Grids, String> {
    let mut book = cfb::CompoundFile::open(Cursor::new(bytes)).map_err(|e| e.to_string())?;
    let mut stream = Vec::new();
    book.open_stream("Workbook")
        .or_else(|_| book.open_stream("Book"))
        .map_err(|e| format!("no workbook stream: {e}"))?
        .read_to_end(&mut stream)
        .map_err(|e| e.to_string())?;
    let total = |sheets: &[XlsSheet], text: &Text| {
        text.in_grids(sheets.iter().fold(Grids::default(), |mut all, sheet| {
            all.add(sheet.grids());
            all
        }))
    };
    let mut text = Text::default();
    let sheets = xls_sheets(&stream, &mut text, None)?;
    let grids = total(&sheets, &text);
    if !grids.turns_on_credit(budget) {
        return Ok(grids);
    }
    // A listing past what `calamine` builds has no places to count: it refuses the workbook.
    let span = |sheet: &XlsSheet| sheet.values.cells();
    if let Some(beyond) = sheets
        .iter()
        .map(span)
        .find(|&cells| cells > calamine::MAX_CELLS as u64)
    {
        return Ok(Grids { beyond, ..grids });
    }
    // The first walk's strings let go of before the second counts its own.
    text = Text::default();
    let by_place = xls_sheets(&stream, &mut text, Some(&sheets))?;
    Ok(total(&by_place, &text))
}

/// One sheet of an `.xls` workbook, as one listing of it reads.
#[derive(Debug, Default)]
pub(crate) struct XlsSheet {
    pub(crate) values: Span,
    pub(crate) formulas: Span,
    pub(crate) written: u64,
    /// Bytes of text its values hold.
    pub(crate) text: u64,
}

impl XlsSheet {
    fn grids(&self) -> Grids {
        Grids {
            cells: self.values.cells(),
            formulas: self.formulas.cells(),
            written: self.written,
            ..Grids::default()
        }
    }
}

/// What the workbook's own records, before its sheets', say its sheets are read by.
struct XlsGlobals {
    /// Where each listed sheet starts.
    starts: Vec<usize>,
    biff8: bool,
    encoding: Encoding,
    /// The bytes of each shared string, as `calamine` decodes them (at most, see [`Encoding`]).
    strings: Vec<u64>,
}

/// Each sheet the workbook stream lists (`BoundSheet8`), read from where the listing says it starts:
/// a sheet listed twice is built twice. The text its values hold is counted into `text`.
///
/// What each writes is credited by record, or with `by_place` (the same listings, walked before)
/// by place within the span the walk found: a listing spanning more than `calamine` builds is
/// refused, as `calamine` refuses the workbook.
pub(crate) fn xls_sheets(
    stream: &[u8],
    text: &mut Text,
    by_place: Option<&[XlsSheet]>,
) -> std::result::Result<Vec<XlsSheet>, String> {
    let globals = xls_globals(stream)?;
    // A sheet listed twice is built twice, but what it writes is written once.
    let mut credited = Credited::new(stream);
    globals
        .starts
        .iter()
        .enumerate()
        .map(|(i, &start)| {
            let records = stream
                .get(start..)
                .ok_or("a sheet is listed past the end of the workbook")?;
            // One listing's places at a time. Past what `calamine` builds, [`xls`] has returned
            // before this walk, so the refusal below is a guard, not a path it takes.
            let mut places = match by_place {
                None => None,
                Some(walked) => {
                    let span = walked.get(i).map_or(Span::default(), |sheet| sheet.values);
                    Some(XlsPlaces::of(&span).ok_or_else(|| {
                        format!(
                            "a sheet spans {} cells, more than the {} calamine builds",
                            span.cells(),
                            calamine::MAX_CELLS
                        )
                    })?)
                }
            };
            xls_sheet(
                stream,
                records,
                &globals,
                text,
                &mut credited,
                places.as_mut(),
            )
        })
        .collect()
}

/// The places of one listing's span written to so far: by a value, and by a string.
struct XlsPlaces {
    values: Places,
    strings: Places,
}

impl XlsPlaces {
    fn of(span: &Span) -> Option<XlsPlaces> {
        Some(XlsPlaces {
            values: Places::of(span)?,
            strings: Places::of(span)?,
        })
    }
}

/// The records of a workbook stream already credited as written, by where they are in it.
///
/// It is held to the stream's size, whatever the stream holds: one bit for every four bytes of it,
/// a record's header being four bytes, so no two records one walk reads share a bit. A walk from a
/// listing that starts out of step with another's can read a record less than four bytes from one
/// that walk read; the two share a bit, and the later one goes uncredited. That only lowers what
/// the workbook is credited as writing (its written cells, strings and text), which the budget is
/// held to: the count is stricter for it, never looser.
struct Credited(Vec<u64>);

impl Credited {
    fn new(stream: &[u8]) -> Self {
        // A bit for every place a record's data can start, up to the stream's end (an empty
        // record's last of all).
        Credited(vec![0; stream.len() / 4 / 64 + 1])
    }

    /// Whether the record whose data starts `offset` bytes into the stream is credited now, for
    /// the first time. A place past the stream's end is never credited.
    fn first(&mut self, offset: usize) -> bool {
        let slot = offset / 4;
        let Some(word) = self.0.get_mut(slot / 64) else {
            return false;
        };
        let bit = 1u64 << (slot % 64);
        let fresh = *word & bit == 0;
        *word |= bit;
        fresh
    }
}

/// The workbook's records up to their end, as `calamine` reads them: its sheets' listings, the
/// BIFF version and code page its strings are read by, and its shared strings.
fn xls_globals(stream: &[u8]) -> std::result::Result<XlsGlobals, String> {
    let mut globals = XlsGlobals {
        starts: Vec::new(),
        biff8: true,
        encoding: Encoding::Utf16Le,
        strings: Vec::new(),
    };
    for record in ContinuedRecords(stream) {
        let (typ, data, continued) = record?;
        match typ {
            0x0085 if data.len() >= 6 => globals.starts.push(u32le(data) as usize),
            0x0085 => return Err("a sheet's listing is cut short".into()),
            // CodePage.
            0x0042 if data.len() >= 2 => globals.encoding = Encoding::of(u16le(data)),
            0x0042 => return Err("a code page is cut short".into()),
            // BOF: the version strings are read by.
            0x0809 if data.len() >= 2 => {
                let version = u16le(data);
                let kind = if data.len() >= 4 {
                    u16le(&data[2..])
                } else {
                    0
                };
                globals.biff8 =
                    !matches!(version, 0x0002 | 0x0007 | 0x0200 | 0x0300 | 0x0400 | 0x0500)
                        && !(version == 0 && kind == 0x1000);
            }
            0x0809 => return Err("a BOF is cut short".into()),
            // SST: the last one is the one read.
            0x00FC => globals.strings = shared_strings(data, &continued, globals.encoding)?,
            0x000A => break,
            _ => {}
        }
    }
    Ok(globals)
}

/// The cells one sheet's records place: those `calamine` reads, by its record types and the
/// lengths it reads them at, and the text they hold. Records of a chart or other substream inside
/// the sheet are skipped, as it skips them. A record is credited as written once, the first time
/// any sheet reads it (`credited`, by its place in `stream`), and with `places` only where it
/// writes a cell no record wrote before in this sheet.
fn xls_sheet(
    stream: &[u8],
    records: &[u8],
    globals: &XlsGlobals,
    text: &mut Text,
    credited: &mut Credited,
    mut places: Option<&mut XlsPlaces>,
) -> std::result::Result<XlsSheet, String> {
    let mut sheet = XlsSheet::default();
    // Whether a value (or a string) written at a place is the first written there: always, counted
    // by record. The place is marked whether or not the record is credited.
    let new_value = |places: &mut Option<&mut XlsPlaces>, at| {
        places.as_mut().is_none_or(|p| p.values.first(at))
    };
    let new_string = |places: &mut Option<&mut XlsPlaces>, at| {
        places.as_mut().is_none_or(|p| p.strings.first(at))
    };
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
        let fresh = credited.first(d.as_ptr() as usize - stream.as_ptr() as usize);
        match typ {
            0x0809 if seen_bof => inner += 1,
            0x0809 => seen_bof = true,
            0x0203 | 0x0205 | 0x027E => {
                sheet.values.add(at(d));
                let new = new_value(&mut places, at(d));
                sheet.written += u64::from(fresh && new);
            }
            // Label, RString: a string of their own.
            0x0204 | 0x00D6 => {
                let Some(len) = string_bytes(&d[6..], globals) else {
                    break;
                };
                sheet.values.add(at(d));
                let new = new_value(&mut places, at(d));
                sheet.written += u64::from(fresh && new);
                sheet.text = sheet.text.saturating_add(len);
                let new = new_string(&mut places, at(d));
                text.own(
                    Credit {
                        cell: fresh && new,
                        bytes: fresh,
                    },
                    len,
                );
            }
            // LabelSst: a copy of a shared string; none for a string the workbook does not have.
            0x00FD => {
                let index = u32le(&d[6..]);
                if let Some(&len) = globals.strings.get(index as usize) {
                    sheet.values.add(at(d));
                    let new = new_value(&mut places, at(d));
                    sheet.written += u64::from(fresh && new);
                    sheet.text = sheet.text.saturating_add(len);
                    let new = new_string(&mut places, at(d));
                    text.shared(fresh && new, u64::from(index), len);
                }
            }
            // A formula's string value, in its formula's cell (or the first cell's, before any).
            0x0207 => {
                let Some(len) = string_bytes(d, globals) else {
                    break;
                };
                sheet.values.add(formula_at);
                let new = new_value(&mut places, formula_at);
                sheet.written += u64::from(fresh && new);
                sheet.text = sheet.text.saturating_add(len);
                let new = new_string(&mut places, formula_at);
                text.own(
                    Credit {
                        cell: fresh && new,
                        bytes: fresh,
                    },
                    len,
                );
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
                    let new = match &mut places {
                        None => cells as u64,
                        Some(places) => (0..cells as u32)
                            .filter(|i| places.values.first((row, first + i)))
                            .count() as u64,
                    };
                    sheet.written += if fresh { new } else { 0 };
                }
            }
            0x0006 => {
                formula_at = at(d);
                // Its value, when it is not a string to follow, and the formula itself.
                sheet.values.add(formula_at);
                sheet.formulas.add(formula_at);
                let new = new_value(&mut places, formula_at);
                sheet.written += u64::from(fresh && new);
            }
            0x000A => break,
            _ => {}
        }
    }
    Ok(sheet)
}

/// The bytes of the string `calamine`'s `parse_string` reads from `r` (a Label's or a formula's
/// string value): `None` where it fails.
fn string_bytes(r: &[u8], globals: &XlsGlobals) -> Option<u64> {
    let start = if globals.biff8 { 3 } else { 2 };
    if r.len() < start {
        return (r.len() == 2 && u16le(r) == 0).then_some(0);
    }
    let high_byte = globals.biff8.then(|| r[2] & 1 != 0);
    let chars = usize::from(u16le(r));
    Some(globals.encoding.decoded(&r[start..], chars, high_byte).2)
}

/// The bytes of each string of a shared string table (`SST`), read as `calamine`'s `parse_sst`
/// reads them: across the records continuing it, each continuation of a string's characters
/// starting with a byte that says how wide they are.
fn shared_strings(
    data: &[u8],
    continued: &[&[u8]],
    encoding: Encoding,
) -> std::result::Result<Vec<u64>, String> {
    if data.len() < 8 {
        return Err("a shared string table is cut short".into());
    }
    let mut r = Continued {
        data: &data[8..],
        rest: continued,
    };
    let mut strings = Vec::new();
    while !r.data.is_empty() || r.next() {
        strings.push(rich_string_bytes(&mut r, encoding)?);
    }
    Ok(strings)
}

/// One string of a shared string table: `calamine`'s `read_rich_extended_string`.
fn rich_string_bytes(
    r: &mut Continued<'_, '_>,
    encoding: Encoding,
) -> std::result::Result<u64, String> {
    let short = || "a shared string is cut short".to_string();
    if r.data.is_empty() {
        return Ok(0);
    }
    if r.data.len() < 3 {
        return Err(short());
    }
    let mut chars = usize::from(u16le(r.data));
    let flags = r.data[2];
    r.data = &r.data[3..];
    let mut high_byte = flags & 1 != 0;
    let mut runs = 0usize;
    let mut extra = 0usize;
    if flags & 8 != 0 {
        if r.data.len() < 2 {
            return Err(short());
        }
        runs = usize::from(u16le(r.data));
        r.data = &r.data[2..];
    }
    if flags & 4 != 0 {
        if r.data.len() < 4 {
            return Err(short());
        }
        // As `calamine` reads it: a negative size is a size it cannot skip.
        extra = i32::from_le_bytes([r.data[0], r.data[1], r.data[2], r.data[3]]) as usize;
        r.data = &r.data[4..];
    }
    let mut bytes = 0u64;
    while chars > 0 {
        let (read, consumed, made) = encoding.decoded(r.data, chars, Some(high_byte));
        r.data = &r.data[consumed..];
        chars -= read;
        bytes = bytes.saturating_add(made);
        if chars > 0 {
            if !r.next() || r.data.is_empty() {
                return Err(short());
            }
            high_byte = r.data[0] & 1 != 0;
            r.data = &r.data[1..];
        }
    }
    r.skip(runs * 4).ok_or_else(short)?;
    r.skip(extra).ok_or_else(short)?;
    Ok(bytes)
}

/// A record's data and the records continuing it, read on as `calamine`'s `Record` reads them.
struct Continued<'a, 'b> {
    data: &'a [u8],
    rest: &'b [&'a [u8]],
}

impl Continued<'_, '_> {
    /// On to the next continuing record: `false` when there is none.
    fn next(&mut self) -> bool {
        match self.rest.split_first() {
            Some((first, rest)) => {
                self.data = first;
                self.rest = rest;
                true
            }
            None => false,
        }
    }

    /// Past `n` bytes, across continuing records: `None` when they run out.
    fn skip(&mut self, mut n: usize) -> Option<()> {
        while n > 0 {
            if self.data.is_empty() && !self.next() {
                return None;
            }
            let step = n.min(self.data.len());
            self.data = &self.data[step..];
            n -= step;
        }
        Some(())
    }
}

/// How a workbook's code page decodes its strings, as far as their length goes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Encoding {
    Utf16Le,
    Utf16Be,
    /// Any other code page: its strings are counted at the most they can decode to.
    Other,
}

impl Encoding {
    fn of(code_page: u16) -> Encoding {
        match code_page {
            1200 => Encoding::Utf16Le,
            1201 => Encoding::Utf16Be,
            _ => Encoding::Other,
        }
    }

    /// What `calamine`'s `XlsEncoding::decode_to` does with `stream` for up to `chars`
    /// characters: the characters read, the bytes they took, and the bytes of text they make —
    /// exactly for UTF-16 text it decodes itself, and at the most it can be otherwise (another
    /// code page, or a byte-order mark the decoder takes as another encoding).
    fn decoded(self, stream: &[u8], chars: usize, high_byte: Option<bool>) -> (usize, usize, u64) {
        let utf16 = matches!(self, Encoding::Utf16Le | Encoding::Utf16Be);
        match high_byte.or(utf16.then_some(false)) {
            None => {
                let n = stream.len().min(chars);
                (n, n, 3 * n as u64)
            }
            Some(false) => {
                let n = stream.len().min(chars);
                let made = match self {
                    Encoding::Utf16Le => stream[..n]
                        .iter()
                        .map(|&b| char::from(b).len_utf8() as u64)
                        .sum(),
                    Encoding::Utf16Be => 3 * n as u64,
                    Encoding::Other => 6 * n as u64,
                };
                (n, n, made)
            }
            Some(true) => {
                let n = (stream.len() / 2).min(chars);
                let bytes = &stream[..2 * n];
                let bom = [&[0xEF, 0xBB, 0xBF][..], &[0xFF, 0xFE], &[0xFE, 0xFF]]
                    .iter()
                    .any(|mark| bytes.starts_with(mark));
                let made = match self {
                    Encoding::Other => 6 * n as u64,
                    _ if bom => 6 * n as u64,
                    Encoding::Utf16Le => utf16_bytes(bytes, u16::from_le_bytes),
                    Encoding::Utf16Be => utf16_bytes(bytes, u16::from_be_bytes),
                };
                (n, 2 * n, made)
            }
        }
    }
}

/// The UTF-8 bytes UTF-16 `bytes` decode to, a lone surrogate as the replacement character.
fn utf16_bytes(bytes: &[u8], unit: fn([u8; 2]) -> u16) -> u64 {
    // A trailing odd byte is no code unit and is left out, as `chunks_exact` would leave it.
    char::decode_utf16(bytes.as_chunks::<2>().0.iter().map(|&c| unit(c)))
        .map(|c| c.map_or(3, |c| c.len_utf8() as u64))
        .sum()
}

/// The records of a BIFF stream, each with the `CONTINUE` records after it, as `calamine`'s
/// `RecordIter` reads them.
struct ContinuedRecords<'a>(&'a [u8]);

impl<'a> Iterator for ContinuedRecords<'a> {
    type Item = std::result::Result<(u16, &'a [u8], Vec<&'a [u8]>), String>;

    fn next(&mut self) -> Option<Self::Item> {
        let (typ, data) = match Records(self.0).next()? {
            Ok(record) => record,
            Err(e) => {
                self.0 = &[];
                return Some(Err(e));
            }
        };
        self.0 = &self.0[4 + data.len()..];
        let mut continued = Vec::new();
        while self.0.len() > 4 && u16le(self.0) == 0x003C {
            let len = usize::from(u16le(&self.0[2..]));
            let Some(more) = self.0.get(4..4 + len) else {
                self.0 = &[];
                return Some(Err(
                    "a continued record runs past the end of the workbook".into()
                ));
            };
            continued.push(more);
            self.0 = &self.0[4 + len..];
        }
        Some(Ok((typ, data, continued)))
    }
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
    /// Bytes of text in the cells gathered, values' and formulas'.
    gathered_text: u64,
    /// Bytes of text in the grids rebuilt from them, of values and of formulas.
    values_text: u64,
    formulas_text: u64,
    /// Strings the file writes into cells, and their bytes, each once however often repeated.
    texts: u64,
    text_written: u64,
    /// The longest string a cell is built with: held while it is copied into the cell's repeats,
    /// and built whole even when the row is past its last column and no copy is kept.
    built: u64,
}

/// A row as `calamine` gathers it: the cells it gathers for it, where among them the first and
/// last value, and formula, are, and the bytes of text its values and formulas hold.
#[derive(Debug, Default, Clone, Copy)]
struct OdsRow {
    gathered: u64,
    values: Option<(u64, u64)>,
    formulas: Option<(u64, u64)>,
    values_text: u64,
    formulas_text: u64,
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
        // The rebuilt grids copy each row's text as often as it repeats: a row holding text holds
        // a value or a formula, so it is among the rows rebuilt.
        self.gathered_text = self
            .gathered_text
            .saturating_add(row.values_text)
            .saturating_add(row.formulas_text);
        self.values_text = self
            .values_text
            .saturating_add(row.values_text.saturating_mul(repeats));
        self.formulas_text = self
            .formulas_text
            .saturating_add(row.formulas_text.saturating_mul(repeats));
    }

    fn grids(&self) -> Grids {
        Grids {
            // Both what is gathered and the grids it is rebuilt into are held at once.
            cells: self.gathered.saturating_add(self.values.cells()),
            formulas: self.gathered.saturating_add(self.formulas.cells()),
            written: self.written,
            text: self
                .gathered_text
                .saturating_add(self.values_text)
                .saturating_add(self.formulas_text)
                .saturating_add(self.built),
            texts: self.texts,
            text_written: self.text_written,
            beyond: 0,
        }
    }

    /// Bytes of text in the rebuilt grids of values and of formulas.
    #[cfg(test)]
    pub(crate) fn text(&self) -> (u64, u64) {
        (self.values_text, self.formulas_text)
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
                let row = ods_row(xml, &mut table)?;
                table.row(repeats, row);
            }
            Event::End(e) if e.name() == QName("table:table") => return Ok(table),
            Event::Eof => return Err("a table is not closed".into()),
            _ => {}
        }
    }
}

fn ods_row(xml: &mut Xml<'_>, table: &mut OdsTable) -> std::result::Result<OdsRow, String> {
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
                let mut cell = OdsCell::of(&e)?;
                if cell.text {
                    // Its text runs to the first cell's end, as `calamine` reads it.
                    (cell.value_text, cell.value_written) = text(xml)?;
                } else {
                    let mut skip = Vec::new();
                    xml.read_to_end_into(QName(&name), &mut skip)
                        .map_err(|e| e.to_string())?;
                }
                row.gathered += empty.min(ODS_COLUMNS.saturating_sub(row.gathered));
                let repeats = repeats.min(ODS_COLUMNS.saturating_sub(row.gathered));
                // Its strings, written once, copied into each cell it repeats into.
                table.texts += u64::from(cell.value_string) + u64::from(cell.formula);
                table.built = table.built.max(cell.value_text).max(cell.formula_text);
                table.text_written = table
                    .text_written
                    .saturating_add(cell.value_written)
                    .saturating_add(cell.formula_text);
                row.values_text = row
                    .values_text
                    .saturating_add(cell.value_text.saturating_mul(repeats));
                row.formulas_text = row
                    .formulas_text
                    .saturating_add(cell.formula_text.saturating_mul(repeats));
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
                    table.written += 1;
                } else {
                    empty = repeats;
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
    /// Its value is a string (text, a string, a date or a duration): its bytes, and those the
    /// file writes of it.
    value_string: bool,
    value_text: u64,
    value_written: u64,
    /// Its formula's bytes.
    formula_text: u64,
}

impl OdsCell {
    fn of(e: &BytesStart<'_>) -> std::result::Result<OdsCell, String> {
        let mut set = false;
        let mut string = false;
        let mut error = false;
        let mut empty_string = false;
        let mut formula = false;
        let mut value_string = false;
        let mut value_text = 0;
        let mut formula_text = 0;
        // An attribute's value as `calamine` decodes it.
        let decoded = |v: &str| {
            quick_xml::escape::unescape(v)
                .map(|v| v.len() as u64)
                .map_err(|e| e.to_string())
        };
        for a in e.attributes().with_checks(false) {
            let a = a.map_err(|e| e.to_string())?;
            match a.key.into_inner() {
                "office:value" | "office:boolean-value" if !set => set = true,
                key @ ("office:string-value" | "office:date-value" | "office:time-value")
                    if !set =>
                {
                    set = true;
                    value_string = true;
                    value_text = decoded(&a.value)?;
                    empty_string = key == "office:string-value" && value_text == 0;
                }
                "office:value-type" if !set => string = a.value == "string",
                "calcext:value-type" => error = a.value == "error",
                // The last of them, as `calamine` reads them.
                "table:formula" => {
                    formula_text = decoded(&a.value)?;
                    formula = formula_text > 0;
                }
                _ => {}
            }
        }
        let text = (!set && string) || (error && empty_string);
        Ok(OdsCell {
            value: set || text,
            formula,
            text,
            value_string: value_string || text,
            value_written: value_text,
            value_text,
            formula_text,
        })
    }
}

/// A cell's text, up to the first end of a cell, with its annotations skipped, as `calamine`'s
/// `get_datatype` builds it: its bytes, and the bytes of them the file writes (a run of spaces
/// `text:s` makes from its count is written as one).
fn text(xml: &mut Xml<'_>) -> std::result::Result<(u64, u64), String> {
    let mut bytes = 0u64;
    let mut made = 0u64;
    let mut first_paragraph = true;
    let mut buf = Vec::new();
    loop {
        buf.clear();
        match xml.read_event_into(&mut buf).map_err(|e| e.to_string())? {
            Event::Text(t) => bytes = bytes.saturating_add(t.xml10_content().len() as u64),
            Event::GeneralRef(r) => {
                let len = match quick_xml::escape::resolve_xml_entity(&r) {
                    Some(s) => s.len(),
                    None => match r.resolve_char_ref().map_err(|e| e.to_string())? {
                        Some(c) => c.len_utf8(),
                        None => return Err(format!("an unknown entity &{};", &*r)),
                    },
                };
                bytes = bytes.saturating_add(len as u64);
            }
            Event::End(e)
                if e.name() == QName("table:table-cell")
                    || e.name() == QName("table:covered-table-cell") =>
            {
                return Ok((bytes, bytes.saturating_sub(made)));
            }
            Event::Start(e) if e.name() == QName("office:annotation") => loop {
                buf.clear();
                match xml.read_event_into(&mut buf).map_err(|e| e.to_string())? {
                    Event::End(e) if e.name() == QName("office:annotation") => break,
                    Event::Eof => return Err("an annotation is not closed".into()),
                    _ => {}
                }
            },
            Event::Start(e) if e.name() == QName("text:p") => {
                if first_paragraph {
                    first_paragraph = false;
                } else {
                    bytes = bytes.saturating_add(1);
                }
            }
            Event::Start(e) if e.name() == QName("text:s") => {
                // An `i32`, as `calamine` parses it: a negative count makes no spaces.
                let count = match attr(&e, "text:c")? {
                    Some(v) => quick_xml::escape::unescape(&v)
                        .map_err(|e| e.to_string())?
                        .parse::<i32>()
                        .map_err(|e| e.to_string())?
                        .max(0) as u64,
                    None => 1,
                };
                bytes = bytes.saturating_add(count);
                made = made.saturating_add(count.saturating_sub(1));
            }
            Event::Start(e)
                if e.name() == QName("text:tab") || e.name() == QName("text:line-break") =>
            {
                bytes = bytes.saturating_add(1);
            }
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

    /// An RK record: the shortest record that writes a value, 14 bytes with its header.
    pub(crate) fn rk(row: u16, col: u16) -> Vec<u8> {
        rec(
            0x027E,
            &[at(row, col), 0u32.to_le_bytes().to_vec()].concat(),
        )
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

    /// A label: a copy of the shared string at `index`.
    pub(crate) fn label_sst(row: u16, col: u16, index: u32) -> Vec<u8> {
        rec(
            0x00FD,
            &[at(row, col), index.to_le_bytes().to_vec()].concat(),
        )
    }

    /// A formula whose value is a string, in the record after it.
    pub(crate) fn string_formula(row: u16, col: u16) -> Vec<u8> {
        let mut data = at(row, col);
        data.extend([0, 0, 0, 0, 0, 0, 0xFF, 0xFF]);
        data.extend([0u8; 6]);
        data.extend(3u16.to_le_bytes());
        data.push(0x1E);
        data.extend(1u16.to_le_bytes());
        rec(0x0006, &data)
    }

    /// A formula's string value.
    pub(crate) fn string_value(s: &str) -> Vec<u8> {
        let mut data = (s.len() as u16).to_le_bytes().to_vec();
        data.push(0);
        data.extend(s.as_bytes());
        rec(0x0207, &data)
    }

    /// A string of a shared string table: one byte a character (Latin-1), or two (UTF-16) when
    /// `wide` or a character needs them.
    pub(crate) fn sst_string(s: &str, wide: bool) -> Vec<u8> {
        let units: Vec<u16> = s.encode_utf16().collect();
        let wide = wide || s.chars().any(|c| u32::from(c) > 0xFF);
        let mut out = (units.len() as u16).to_le_bytes().to_vec();
        out.push(u8::from(wide));
        if wide {
            out.extend(units.iter().flat_map(|u| u.to_le_bytes()));
        } else {
            out.extend(s.chars().map(|c| u32::from(c) as u8));
        }
        out
    }

    /// A shared string table of `strings`' bytes (`sst_string`s, or parts of them).
    pub(crate) fn sst(strings: &[Vec<u8>]) -> Vec<u8> {
        let mut data = [0u8; 8].to_vec();
        data.extend(strings.concat());
        rec(0x00FC, &data)
    }

    /// A record continuing the one before.
    pub(crate) fn continued(data: &[u8]) -> Vec<u8> {
        rec(0x003C, data)
    }

    /// An `.xls` workbook whose sheets are `sheets`' records, each listed by the names `listings`
    /// give it (a sheet may be listed twice, or not at all).
    pub(crate) fn xls_book(listings: &[(&str, usize)], sheets: &[Vec<u8>]) -> Vec<u8> {
        xls_book_with(&[], listings, sheets)
    }

    /// [`xls_book`], with the workbook's own `records` (a shared string table) after its listings.
    pub(crate) fn xls_book_with(
        records: &[Vec<u8>],
        listings: &[(&str, usize)],
        sheets: &[Vec<u8>],
    ) -> Vec<u8> {
        let stream = xls_stream(records, listings, sheets);
        let mut book = cfb::CompoundFile::create(Cursor::new(Vec::new())).unwrap();
        {
            let mut s = book.create_stream("Workbook").unwrap();
            s.write_all(&stream).unwrap();
            s.flush().unwrap();
        }
        book.flush().unwrap();
        book.into_inner().into_inner()
    }

    /// The workbook stream of [`xls_book_with`], as the compound file holds it.
    pub(crate) fn xls_stream(
        records: &[Vec<u8>],
        listings: &[(&str, usize)],
        sheets: &[Vec<u8>],
    ) -> Vec<u8> {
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
            + records.iter().map(Vec::len).sum::<usize>()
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
        for record in records {
            stream.extend(record);
        }
        stream.extend(eof());
        for body in bodies {
            stream.extend(body);
        }
        stream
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

    /// The bytes of text `calamine` holds in a range's cells, and in a range of formulas.
    fn text_of(range: &calamine::Range<Data>) -> u64 {
        range
            .used_cells()
            .map(|(_, _, c)| match c {
                Data::String(s) | Data::DateTimeIso(s) | Data::DurationIso(s) => s.len() as u64,
                _ => 0,
            })
            .sum()
    }

    fn formulas_text_of(range: &calamine::Range<String>) -> u64 {
        range.used_cells().map(|(_, _, s)| s.len() as u64).sum()
    }

    /// A sheet spanning more than `calamine` builds is refused as too large, as one past the
    /// density rule is, rather than left for `calamine` to refuse as an unreadable workbook; a
    /// workbook takes the widest of its sheets'.
    #[test]
    fn a_sheet_past_what_calamine_builds_is_refused_as_too_large() {
        let past = calamine::MAX_CELLS as u64 + 1;
        let mut book = Grids::default();
        book.add(Grids {
            beyond: past,
            ..Grids::default()
        });
        book.add(Grids::default());
        assert_eq!(book.beyond, past);
        let refused = book
            .check("f.xls", "the workbook", GRID_BUDGET)
            .unwrap_err();
        assert!(matches!(refused, EngineError::TooLarge(_)), "{refused}");
        assert!(refused.to_string().contains(&past.to_string()), "{refused}");
        assert!(Grids::default()
            .check("f.xls", "the workbook", GRID_BUDGET)
            .is_ok());
    }

    /// Text over the budget is built when it is at most four times what the file writes and 32
    /// bytes a string written into a cell; more is refused.
    #[test]
    fn text_over_the_budget_is_held_to_what_the_file_writes() {
        let text = |text, texts, text_written| Grids {
            cells: 1,
            written: 1,
            text,
            texts,
            text_written,
            ..Grids::default()
        };
        text(10_000, 1, 0).check("w", "it", 20_000).unwrap();
        let err = text(10_000, 2, 0).check("w", "it", 100).unwrap_err();
        assert!(matches!(err, EngineError::TooLarge(_)), "{err}");
        assert!(err.to_string().contains("holds 0 MiB of text"), "{err}");
        // Strings enough: a short label in many cells.
        text(10_000, 100, 0).check("w", "it", 100).unwrap();
        // Text the file writes, held once.
        text(10_000, 1, 2_500).check("w", "it", 100).unwrap();
        text(10_000, 1, 2_467).check("w", "it", 100).unwrap_err();
        // A small grid, one cell in ten a value, of text the file writes: over the budget only by
        // its text, and read.
        let wordy = Grids {
            cells: 100,
            written: 10,
            text: 100_000,
            texts: 10,
            text_written: 100_000,
            ..Grids::default()
        };
        wordy.check("w", "it", 10_000).unwrap();
    }

    /// Grids within the budget, or dense enough, are built; a sparse grid over the budget is not.
    #[test]
    fn a_sparse_grid_over_the_budget_is_refused() {
        let per = std::mem::size_of::<Data>() as u64;
        let grids = |cells, written| Grids {
            cells,
            written,
            ..Grids::default()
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
            ..Grids::default()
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
        let counted = xls_sheets(&stream, &mut Text::default(), None).unwrap();
        assert_eq!(counted.len(), 3, "each listing is a sheet built");
        for ((name, _), sheet) in listings.iter().zip(&counted) {
            let values = workbook.worksheet_range(name).unwrap();
            let formulas = workbook.worksheet_formula(name).unwrap();
            assert_eq!(sheet.values.size(), values.get_size(), "{name}");
            assert_eq!(sheet.formulas.size(), formulas.get_size(), "{name}");
        }
        assert_eq!(counted[0].values.size(), (41, 10));
        let grids = super::xls(&book, GRID_BUDGET).unwrap();
        assert_eq!(grids.cells, 2 * 41 * 10);
        assert_eq!(grids.formulas, 2);
        // A number, a label, four in a run, a formula and the stray number; the chart's is not;
        // and the sheet listed twice is written once.
        assert_eq!(grids.written, 8);
    }

    /// The text counted for each `.xls` sheet is the text `calamine` holds in it: labels, strings
    /// of formulas, and copies of shared strings, one of them wide and one carried on into the
    /// record continuing the table, read with a byte that makes its rest wide. A label of a string
    /// the table lacks makes no cell.
    #[test]
    fn an_xls_sheets_text_is_counted_as_calamine_holds_it() {
        let wide: Vec<u8> = "\u{e9} world"
            .encode_utf16()
            .flat_map(|u| u.to_le_bytes())
            .collect();
        let table = [
            sst(&[
                sst_string("alpha", false),
                sst_string("h\u{e9}llo w\u{f6}rld", true),
                // "hello é world" begun narrow, its rest carried on wide.
                [vec![13, 0, 0], b"hello ".to_vec()].concat(),
            ]),
            continued(&[vec![1], wide, sst_string("ok", false)].concat()),
        ];
        let sheet = [
            label_sst(0, 0, 0),
            label_sst(1, 0, 1),
            label_sst(2, 0, 2),
            label_sst(3, 0, 2),
            label_sst(4, 0, 3),
            label_sst(5, 0, 9),
            label(6, 1, "x"),
            string_formula(7, 2),
            string_value("str"),
            number(8, 3, 1.0),
        ]
        .concat();
        let book = xls_book_with(&table, &[("A", 0)], &[sheet]);
        let mut workbook = calamine::Xls::new(Cursor::new(book.as_slice())).unwrap();
        let values = workbook.worksheet_range("A").unwrap();
        let mut stream = Vec::new();
        cfb::CompoundFile::open(Cursor::new(book.as_slice()))
            .unwrap()
            .open_stream("Workbook")
            .unwrap()
            .read_to_end(&mut stream)
            .unwrap();
        let mut text = Text::default();
        let counted = xls_sheets(&stream, &mut text, None).unwrap();
        assert_eq!(counted[0].values.size(), values.get_size());
        assert_eq!(counted[0].text, text_of(&values));
        // alpha, héllo wörld, hello é world twice, ok, x and str.
        assert_eq!(counted[0].text, 5 + 13 + 2 * 14 + 2 + 1 + 3);
        let grids = text.in_grids(Grids::default());
        assert_eq!(grids.texts, 7);
        assert_eq!(
            grids.text_written,
            5 + 13 + 14 + 2 + 1 + 3,
            "each string once"
        );
    }

    /// The text counted for an `.ods` table is the text `calamine` holds in its grids of values and
    /// of formulas: paragraphs, runs of spaces, tabs, breaks and entities, an annotation skipped,
    /// strings, dates and formulas from attributes, all repeated across columns and rows.
    #[test]
    fn an_ods_tables_text_is_counted_as_calamine_holds_it() {
        let book = ods_book(concat!(
            r#"<table:table table:name="T">"#,
            r#"<table:table-row table:number-rows-repeated="3">"#,
            r#"<table:table-cell office:value-type="string" table:number-columns-repeated="2"><text:p>a<text:s text:c="4"/>b&amp;c</text:p><text:p>d<text:tab/>e<text:line-break/>f</text:p></table:table-cell>"#,
            r#"<table:table-cell office:value-type="string" office:string-value="x&lt;y"/>"#,
            r#"</table:table-row>"#,
            r#"<table:table-row>"#,
            r#"<table:table-cell office:value-type="date" office:date-value="2024-01-02"/>"#,
            r#"<table:table-cell office:value-type="float" office:value="2" table:formula="of:=1&amp;2" table:number-columns-repeated="3"/>"#,
            r#"<table:table-cell office:value-type="string"><office:annotation><text:p>note</text:p></office:annotation><text:p>v</text:p></table:table-cell>"#,
            r#"</table:table-row>"#,
            r#"</table:table>"#,
        ));
        let mut workbook = calamine::Ods::new(Cursor::new(book.as_slice())).unwrap();
        let tables = ods_tables(&book).unwrap();
        let values = workbook.worksheet_range("T").unwrap();
        let formulas = workbook.worksheet_formula("T").unwrap();
        assert_eq!(
            tables[0].text(),
            (text_of(&values), formulas_text_of(&formulas))
        );
        // "a    b&c", a paragraph's break, "d\te\nf": 14 bytes, twice a row, three rows; "x<y"
        // three rows; the date, "v", and "of:=1&2" thrice.
        assert_eq!(tables[0].text(), (3 * (2 * 14 + 3) + 10 + 1, 3 * 7));
    }

    /// `content.xml` written over many lines, as some writers indent it: the whitespace around a
    /// text cell's paragraphs is its text to `calamine`, and counted so.
    #[test]
    fn an_indented_ods_tables_text_is_counted_as_calamine_holds_it() {
        let book = ods_book(
            r#"
<table:table table:name="P">
  <table:table-row>
    <table:table-cell office:value-type="string">
      <text:p>one</text:p>
      <text:p>two <text:s text:c="3"/></text:p>
    </table:table-cell>
    <table:table-cell office:value-type="float" office:value="1"/>
  </table:table-row>
</table:table>
"#,
        );
        let mut workbook = calamine::Ods::new(Cursor::new(book.as_slice())).unwrap();
        let values = workbook.worksheet_range("P").unwrap();
        let tables = ods_tables(&book).unwrap();
        assert_eq!(tables[0].text(), (text_of(&values), 0));
        assert!(text_of(&values) > "one\ntwo    ".len() as u64);
    }

    /// A sheet listed under many names is built once for each, but what it writes is written once:
    /// fifty listings of one sheet of labels are refused where one is built.
    #[test]
    fn a_sheet_listed_many_times_is_credited_once() {
        let labels: Vec<u8> = (0..50)
            .flat_map(|r| label(r, 0, &"y".repeat(200)))
            .collect();
        let budget = 64 * 1024;
        let once = super::xls(
            &xls_book(&[("A", 0)], std::slice::from_ref(&labels)),
            budget,
        )
        .unwrap();
        once.check("w", "the workbook", budget).unwrap();
        let names: Vec<String> = (0..50).map(|i| format!("S{i}")).collect();
        let listings: Vec<(&str, usize)> = names.iter().map(|n| (n.as_str(), 0)).collect();
        let many = super::xls(&xls_book(&listings, &[labels]), budget).unwrap();
        assert_eq!((many.written, many.texts), (once.written, once.texts));
        assert_eq!(many.text, 50 * once.text);
        let err = many.check("w", "the workbook", budget).unwrap_err();
        assert!(matches!(err, EngineError::TooLarge(_)), "{err}");
    }

    /// What the count keeps to credit each record once is held to the stream's size, not its
    /// records': a million records that write nothing, or a million that each write the same cell
    /// again, are counted in a small part of the stream's own bytes more.
    #[test]
    fn crediting_records_takes_memory_by_the_streams_size_not_its_records() {
        let nothing = rec(0x0000, &[]);
        let quiet = nothing.repeat(1_000_000);
        let same_cell = rk(0, 0).repeat(1_000_000);
        for (what, sheet, credited) in [
            ("records with nothing", quiet, [0, 0]),
            ("values at A1", same_cell, [1_000_000, 0]),
        ] {
            // Two listings of the sheet, so its records are credited and then found credited.
            let stream = xls_stream(&[], &[("A", 0), ("B", 0)], &[sheet]);
            let (sheets, peak) = crate::alloc_watch::peak(|| {
                let mut text = Text::default();
                xls_sheets(&stream, &mut text, None).unwrap()
            });
            let written: Vec<u64> = sheets.iter().map(|s| s.written).collect();
            assert_eq!(written, credited, "{what}");
            // The bitset is a thirty-second of the stream, and all but a few hundred bytes of
            // what is held (125,264 bytes for the 4 MB stream, 437,760 for the 14 MB one): the
            // other thirty-second is room for the sheets' own small vectors, and for a `realloc`
            // the allocator counts as the old block and the new held at once.
            assert!(
                peak <= stream.len() / 16,
                "{what}: {peak} bytes held to count a {}-byte stream",
                stream.len()
            );
        }
    }

    /// Counted by place, a listing takes a bit for each cell of its span, for values and for
    /// strings, and gives them back before the next listing is counted: two listings of a sheet
    /// of a million values a cell in four apart (about four million cells) hold one listing's two
    /// bitmaps at a time, beside the bitset crediting each record once.
    #[test]
    fn places_take_a_bit_a_cell_one_listing_at_a_time() {
        let sheet: Vec<u8> = (0..1_000u16)
            .flat_map(|r| (0..1_000u16).flat_map(move |k| rk(r, 4 * k)))
            .collect();
        let stream = xls_stream(&[], &[("A", 0), ("B", 0)], &[sheet]);
        let walked = xls_sheets(&stream, &mut Text::default(), None).unwrap();
        let span = walked[0].values.cells();
        assert_eq!(span, 1_000 * 3_997);
        let (by_place, peak) = crate::alloc_watch::peak(|| {
            let mut text = Text::default();
            xls_sheets(&stream, &mut text, Some(&walked)).unwrap()
        });
        let written: Vec<u64> = by_place.iter().map(|s| s.written).collect();
        assert_eq!(written, [1_000_000, 0]);
        let bitset = stream.len() as u64 / 32;
        let bitmaps = 2 * span / 8;
        assert!(
            // A quarter of a listing's bitmaps for what else is held: two listings' at once is
            // past it.
            (peak as u64) <= bitset + bitmaps + bitmaps / 4,
            "{peak} bytes held: the bitset {bitset} and one listing's bitmaps {bitmaps}"
        );
    }

    /// An `.ods` cell's string is built whole before `calamine` drops the copies past a row's last
    /// column, and is counted though none is kept; a negative run of spaces makes none, as it
    /// reads it.
    #[test]
    fn an_ods_string_built_past_the_last_column_is_counted() {
        let book = ods_book(concat!(
            r#"<table:table table:name="T"><table:table-row>"#,
            r#"<table:table-cell office:value-type="float" office:value="1" table:number-columns-repeated="16384"/>"#,
            r#"<table:table-cell office:value-type="string"><text:p>a<text:s text:c="200000"/></text:p></table:table-cell>"#,
            r#"</table:table-row><table:table-row>"#,
            r#"<table:table-cell office:value-type="string"><text:p>b<text:s text:c="-5"/></text:p></table:table-cell>"#,
            r#"</table:table-row></table:table>"#,
        ));
        let mut workbook = calamine::Ods::new(Cursor::new(book.as_slice())).unwrap();
        let values = workbook.worksheet_range("T").unwrap();
        let tables = ods_tables(&book).unwrap();
        assert_eq!(tables[0].text(), (text_of(&values), 0));
        assert_eq!(
            text_of(&values),
            1,
            "the long string kept in no cell, and \"b\""
        );
        assert!(super::ods(&book).unwrap().text >= 200_001);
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
            let counted = xls_sheets(&stream, &mut Text::default(), None).unwrap();
            let by_place = xls_sheets(&stream, &mut Text::default(), Some(&counted)).unwrap();
            for (((name, _), sheet), placed) in listings.iter().zip(&counted).zip(&by_place) {
                let values = workbook.worksheet_range(name).unwrap();
                let formulas = workbook.worksheet_formula(name).unwrap();
                assert_eq!(
                    sheet.values.size(),
                    values.get_size(),
                    "seed {seed}, {name}"
                );
                assert_eq!(
                    sheet.formulas.size(),
                    formulas.get_size(),
                    "seed {seed}, {name}"
                );
                // By place, what a listing writes is the cells `calamine` leaves holding a value
                // or a formula; the sheet listed again writes nothing new.
                let mut used = used_places(&values);
                used.extend(used_places(&formulas));
                used.sort_unstable();
                used.dedup();
                let expected = if *name == "One again" {
                    0
                } else {
                    used.len() as u64
                };
                assert_eq!(placed.written, expected, "seed {seed}, {name}");
            }
        }
    }

    /// The places of a range holding something, as `calamine` builds it.
    fn used_places<T: calamine::CellType>(range: &calamine::Range<T>) -> Vec<(u32, u32)> {
        let Some((r0, c0)) = range.start() else {
            return Vec::new();
        };
        range
            .used_cells()
            .map(|(r, c, _)| (r0 + r as u32, c0 + c as u32))
            .collect()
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

    /// Sixty-four workbooks of labels, copies of shared strings (some wide, some past the table's
    /// end) and formulas' strings at distinct places: each sheet's text is counted as the text
    /// `calamine` holds in it.
    #[test]
    fn random_xls_text_is_counted_as_calamine_holds_it() {
        let words = ["a", "bc", "d\u{e9}f", "", "ghij\u{2603}"];
        for seed in 0..64 {
            let mut rng = Lcg(seed);
            let strings: Vec<Vec<u8>> = (0..3)
                .map(|_| {
                    let word = words[rng.below(words.len() as u64) as usize];
                    sst_string(word, rng.below(2) == 1)
                })
                .collect();
            let mut used = std::collections::HashSet::new();
            let mut sheet = Vec::new();
            for _ in 0..rng.below(16) {
                let (row, col) = (rng.below(40) as u16, rng.below(10) as u16);
                if !used.insert((row, col)) {
                    continue;
                }
                let word = words[rng.below(words.len() as u64) as usize];
                sheet.extend(match rng.below(4) {
                    0 => label(row, col, word),
                    1 => label_sst(row, col, rng.below(4) as u32),
                    2 => [string_formula(row, col), string_value(word)].concat(),
                    _ => number(row, col, 1.0),
                });
            }
            let book = xls_book_with(&[sst(&strings)], &[("S", 0)], &[sheet]);
            let mut workbook = calamine::Xls::new(Cursor::new(book.as_slice())).unwrap();
            let values = workbook.worksheet_range("S").unwrap();
            let mut stream = Vec::new();
            cfb::CompoundFile::open(Cursor::new(book.as_slice()))
                .unwrap()
                .open_stream("Workbook")
                .unwrap()
                .read_to_end(&mut stream)
                .unwrap();
            let counted = xls_sheets(&stream, &mut Text::default(), None).unwrap();
            assert_eq!(counted[0].values.size(), values.get_size(), "seed {seed}");
            assert_eq!(counted[0].text, text_of(&values), "seed {seed}");
        }
    }

    /// Sixty-four workbooks of text cells — paragraphs, runs of spaces, tabs, entities, strings and
    /// dates from attributes, formulas — repeated at random across columns and rows: each table's
    /// text is counted as the text `calamine` holds in its grids.
    #[test]
    fn random_ods_text_is_counted_as_calamine_holds_it() {
        for seed in 0..64 {
            let mut rng = Lcg(seed);
            let mut tables = String::from(r#"<table:table table:name="T">"#);
            for _ in 0..1 + rng.below(6) {
                let rows = 1 + rng.below(3) * rng.below(3);
                tables += &format!(r#"<table:table-row table:number-rows-repeated="{rows}">"#);
                for _ in 0..1 + rng.below(4) {
                    let cols = 1 + rng.below(3);
                    let spaces = rng.below(5);
                    tables += &match rng.below(6) {
                        0 => format!(
                            r#"<table:table-cell table:number-columns-repeated="{cols}" office:value-type="string"><text:p>x<text:s text:c="{spaces}"/>y&amp;z</text:p><text:p>w<text:tab/></text:p></table:table-cell>"#
                        ),
                        1 => format!(
                            r#"<table:table-cell table:number-columns-repeated="{cols}" office:value-type="string" office:string-value="s&lt;{spaces}"/>"#
                        ),
                        2 => format!(
                            r#"<table:table-cell table:number-columns-repeated="{cols}" office:value-type="date" office:date-value="2024-0{}-01"/>"#,
                            1 + spaces
                        ),
                        3 => format!(
                            r#"<table:table-cell table:number-columns-repeated="{cols}" office:value-type="float" office:value="1" table:formula="of:=[.A{spaces}]&amp;1"/>"#
                        ),
                        4 => {
                            format!(r#"<table:table-cell table:number-columns-repeated="{cols}"/>"#)
                        }
                        _ => format!(
                            r#"<table:table-cell table:number-columns-repeated="{cols}" office:value-type="string"><text:p>caf&#233;<text:line-break/>{spaces}</text:p></table:table-cell>"#
                        ),
                    };
                }
                tables += "</table:table-row>";
            }
            tables += "</table:table>";
            let book = ods_book(&tables);
            let mut workbook = calamine::Ods::new(Cursor::new(book.as_slice())).unwrap();
            let counted = ods_tables(&book).unwrap();
            let values = workbook.worksheet_range("T").unwrap();
            let formulas = workbook.worksheet_formula("T").unwrap();
            assert_eq!(
                counted[0].text(),
                (text_of(&values), formulas_text_of(&formulas)),
                "seed {seed}"
            );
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

    /// UTF-16 counts as the UTF-8 it decodes to: one byte for `A`, two for `é`, four for a
    /// surrogate pair, three for a lone surrogate's replacement character; a trailing odd byte
    /// is no code unit and counts nothing.
    #[test]
    fn utf16_counts_as_the_utf8_it_decodes_to() {
        let le = |units: &[u16]| {
            units
                .iter()
                .flat_map(|u| u.to_le_bytes())
                .collect::<Vec<u8>>()
        };
        let be = |units: &[u16]| {
            units
                .iter()
                .flat_map(|u| u.to_be_bytes())
                .collect::<Vec<u8>>()
        };
        let units = [0x0041, 0x00E9, 0xD83D, 0xDE00, 0xD800];
        assert_eq!(utf16_bytes(&le(&units), u16::from_le_bytes), 1 + 2 + 4 + 3);
        assert_eq!(utf16_bytes(&be(&units), u16::from_be_bytes), 1 + 2 + 4 + 3);
        let mut odd = le(&[0x0041]);
        odd.push(0x42);
        assert_eq!(utf16_bytes(&odd, u16::from_le_bytes), 1);
        assert_eq!(utf16_bytes(&[], u16::from_le_bytes), 0);
    }
}
