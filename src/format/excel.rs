//! Excel and OpenDocument spreadsheets (`.xlsx`, `.xlsm`, `.xlsb`, `.xls`, `.ods`), read by
//! `calamine`, behind the `excel` feature: a build without it names the feature.
//!
//! A workbook is read from its first sheet that holds cells, and which sheet that was is said
//! ([`FileSchema::read_as`]), with the workbook's other sheets.
//! - **The header** is the last of the rows of text the sheet starts with, so a title above the
//!   names (or a second row of names, as `default of credit card clients.xls` has) is skipped. A
//!   sheet that starts with numbers has no header, and its columns are `column_1`….
//! - **A column's type** is its cells': whole numbers are `Int64`, other numbers `Float64`, dates
//!   `Timestamp`, booleans `Boolean`, and a column that mixes kinds is text, each cell as written.
//!   An error cell (`#N/A`) and an empty one are null. Empty rows are skipped.
//!
//! A workbook is read whole into memory, so it is held to [`MAX_BYTES`] as stored, and a zipped
//! workbook (all but `.xls`) to the same inflated, by the sizes its directory declares, before
//! `calamine` opens it.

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

    /// DataFusion has no spreadsheet reader: a pass through this one per query.
    fn sql(&self, _codec: Option<Codec>) -> SqlSupport {
        SqlSupport::Streamed(pass)
    }

    fn schema(&self, input: Input<'_>, _opts: &ReadOptions<'_>) -> Result<FileSchema> {
        let sheet = imp::Sheet::read(input)?;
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
        let sheet = imp::Sheet::read(input)?;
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
    imp::Sheet::read(input)?.batches(opts.batch_size, each)?;
    Ok(Pass::Done)
}

#[cfg(not(feature = "excel"))]
mod imp {
    use super::*;
    use crate::error::EngineError;

    /// A build without `excel` reads no workbook: it says how to.
    pub(super) struct Sheet;

    impl Sheet {
        pub(super) fn read(input: Input<'_>) -> Result<Sheet> {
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
    use calamine::{Data, Reader};

    use super::*;
    use crate::error::EngineError;

    /// Most rows of text above a sheet's typed rows taken as a title and its header: a longer run
    /// is data under the first row's names.
    const HEADER_ROWS: usize = 10;

    /// Most other sheets named in what was read.
    const LISTED: usize = 8;

    /// A non-empty row's number, 1-based, and its cells.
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

    /// One sheet's cells, as a table.
    pub(super) struct Sheet {
        name: String,
        others: Vec<String>,
        /// The row the header was found in, 1-based, if any.
        header_row: Option<usize>,
        names: Vec<String>,
        kinds: Vec<Kind>,
        rows: Vec<Vec<Data>>,
    }

    impl Sheet {
        /// The first sheet of the workbook `input` that holds cells, as a table.
        pub(super) fn read(input: Input<'_>) -> Result<Sheet> {
            let shown = match input {
                Input::File(path) => path.display().to_string(),
                Input::Bytes(_) => "the workbook".to_string(),
                Input::Object(object) => object.uri().to_string(),
            };
            let bytes = load(input, &shown)?;
            check_inflated(&bytes, &shown)?;
            let mut book = calamine::open_workbook_auto_from_rs(Cursor::new(bytes.as_slice()))
                .map_err(|e| bad(&shown, e))?;
            let names = book.sheet_names();
            let mut found = None;
            for name in &names {
                let range = book.worksheet_range(name).map_err(|e| bad(&shown, e))?;
                if range.used_cells().next().is_some() {
                    found = Some((name.clone(), range));
                    break;
                }
            }
            let Some((name, range)) = found else {
                return Err(EngineError::UnsupportedFormat {
                    detail: format!("{shown} has no sheet with any cells"),
                });
            };
            let others = names.into_iter().filter(|n| *n != name).collect();
            Ok(table(name, others, range.rows()))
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
            for chunk in self.rows.chunks(size.max(1)) {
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

    /// A zipped workbook (`.xlsx`, `.xlsb`, `.ods`) whose members declare more than
    /// [`MAX_BYTES`] inflated is refused before `calamine` inflates them, which it does with no
    /// limit of its own. A workbook that is not a ZIP (`.xls`) is its stored bytes.
    fn check_inflated(bytes: &[u8], shown: &str) -> Result<()> {
        let Ok(mut zip) = zip::ZipArchive::new(Cursor::new(bytes)) else {
            return Ok(());
        };
        let mut total = 0u64;
        for i in 0..zip.len() {
            if let Ok(file) = zip.by_index_raw(i) {
                total = total.saturating_add(file.size());
            }
        }
        if total > MAX_BYTES {
            return Err(EngineError::TooLarge(format!(
                "{shown} inflates to {total} bytes, more than {MAX_BYTES}, the most Lakeleto \
                 reads a workbook to"
            )));
        }
        Ok(())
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

    /// A sheet's rows as a table — see the module docs.
    fn table<'a>(
        name: String,
        others: Vec<String>,
        rows: impl Iterator<Item = &'a [Data]>,
    ) -> Sheet {
        let rows: Vec<(usize, &[Data])> = rows
            .enumerate()
            .filter(|(_, r)| !is_empty(r))
            .map(|(i, r)| (i + 1, r))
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
        Sheet {
            name,
            others,
            header_row: header.map(|(i, _)| i),
            names,
            kinds,
            rows: data.iter().map(|(_, r)| r.to_vec()).collect(),
        }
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
            table(
                "Data".into(),
                vec!["Notes".into()],
                rows.iter().map(Vec::as_slice),
            )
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
