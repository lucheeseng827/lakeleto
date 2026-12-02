//! Open data as it is downloaded: tables inside ZIP archives, Weka's ARFF, the UCI repository's
//! header-less `.data`, plain-text tables split on spaces, `;`-separated CSV and spreadsheets —
//! each read in the grid, and in SQL to the same rows.
//!
//! The shapes are the UCI repository's (phishing websites, iris, adult, seeds, auto-mpg, wine
//! quality, bank marketing), written here small rather than committed. `ops/open_data_oracle.py`
//! reads the real downloads against pandas and scipy.

use std::path::Path;

use arrow_array::RecordBatch;
use lakeleto::engine::Engine;
use lakeleto::{LocalReaderEngine, RequestContext, Source};

fn ctx() -> RequestContext {
    RequestContext::detached()
}

fn rows(batches: &[RecordBatch]) -> Vec<Vec<String>> {
    use arrow_cast::display::{ArrayFormatter, FormatOptions};
    let opts = FormatOptions::default().with_null("∅");
    let mut out = Vec::new();
    for b in batches {
        let cols: Vec<ArrayFormatter<'_>> = b
            .columns()
            .iter()
            .map(|c| ArrayFormatter::try_new(c.as_ref(), &opts).unwrap())
            .collect();
        for i in 0..b.num_rows() {
            out.push(cols.iter().map(|c| c.value(i).to_string()).collect());
        }
    }
    out
}

/// A source's column names and types, how it was read, and every row, as the grid reads it.
type Grid = (Vec<(String, String)>, Option<String>, Vec<Vec<String>>);

/// A source as the grid reads it.
fn grid(path: &Path) -> Grid {
    let engine = LocalReaderEngine::default();
    let source = Source::detect(path).unwrap();
    let schema = engine.schema(&ctx(), &source).unwrap();
    let batch = engine.preview(&ctx(), &source, 100_000).unwrap();
    let columns = schema
        .columns
        .iter()
        .map(|c| (c.name.clone(), c.data_type.clone()))
        .collect();
    (columns, schema.read_as, rows(&batch.batches))
}

/// Every row of a source, as SQL reads it, ordered as the file is.
#[cfg(feature = "sql")]
fn sql(path: &Path) -> Vec<Vec<String>> {
    use lakeleto::engine::sql::DataFusionEngine;
    use lakeleto::engine::NamedSource;
    let named = [NamedSource {
        name: "t".to_string(),
        source: Source::detect(path).unwrap(),
    }];
    let rb = DataFusionEngine::new()
        .query(&ctx(), "SELECT * FROM t", &named)
        .unwrap();
    rows(&rb.batches)
}

fn names(columns: &[(String, String)]) -> Vec<&str> {
    columns.iter().map(|(n, _)| n.as_str()).collect()
}

const IRIS: &str =
    "5.1,3.5,1.4,0.2,Iris-setosa\n4.9,3.0,1.4,0.2,Iris-setosa\n7.0,3.2,4.7,1.4,Iris-versicolor\n\n";
const ADULT_TEST: &str = "|1x3 Cross validator\n25, Private, 226802, ?, <=50K.\n38, Private, 89814, HS-grad, <=50K.\n28, Local-gov, 336951, Assoc-acdm, >50K.\n";
const SEEDS: &str = "15.26\t14.84\t0.871\t1\n14.88\t14.57\t\t0.8811\t1\n14.29\t14.09\t0.905\t1\n";
const AUTO_MPG: &str = "18.0   8   307.0      130.0\t\"chevrolet chevelle malibu\"\n15.0   8   350.0      ?\t\"buick skylark 320\"\n";
const WINE: &str = "\"fixed acidity\";\"volatile acidity\";\"quality\"\n7.4;0.7;5\n7.8;0.88;5\n";
const ARFF: &str = "% UCI phishing websites, three of its 31 attributes\n@relation phishing\n\n\
    @attribute having_IP_Address  { -1,1 }\n@attribute URL_Length   { 1,0,-1 }\n\
    @attribute Result  { -1,1 }\n\n@data\n-1,1,-1\n1,1,-1\n1,0,-1\n";

/// The World Bank API's XML, namespaced, its rows one element below another of the same name.
#[cfg(feature = "xml")]
const WORLD_BANK: &str = r#"<?xml version="1.0" encoding="utf-8"?>
<wb:data page="1" pages="1" xmlns:wb="http://www.worldbank.org">
  <wb:data>
    <wb:indicator id="SP.POP.TOTL">Population, total</wb:indicator>
    <wb:country id="FR">France</wb:country>
    <wb:date>2020</wb:date>
    <wb:value>67571107</wb:value>
    <wb:unit />
  </wb:data>
  <wb:data>
    <wb:indicator id="SP.POP.TOTL">Population, total</wb:indicator>
    <wb:country id="DE">Germany</wb:country>
    <wb:date>2020</wb:date>
    <wb:value>83160871</wb:value>
    <wb:unit />
  </wb:data>
</wb:data>"#;

/// An XML document reads as a table: its repeated element the rows, attributes and the text of
/// what they hold the columns, typed as CSV is, and how it was read said.
#[cfg(feature = "xml")]
#[test]
fn xml_reads_its_repeated_element_as_rows() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("population.xml");
    std::fs::write(&path, WORLD_BANK).unwrap();
    let (columns, read_as, data) = grid(&path);
    assert_eq!(
        columns,
        [
            ("indicator", "Utf8"),
            ("indicator.id", "Utf8"),
            ("country", "Utf8"),
            ("country.id", "Utf8"),
            ("date", "Int64"),
            ("value", "Int64"),
            // Always empty: a column of nulls, as an empty CSV column is.
            ("unit", "Null"),
        ]
        .map(|(n, t)| (n.to_string(), t.to_string()))
    );
    assert_eq!(
        read_as.as_deref(),
        Some("XML rows <wb:data> at /wb:data/wb:data, 7 columns")
    );
    assert_eq!(
        data,
        [
            [
                "Population, total",
                "SP.POP.TOTL",
                "France",
                "FR",
                "2020",
                "67571107",
                "∅"
            ],
            [
                "Population, total",
                "SP.POP.TOTL",
                "Germany",
                "DE",
                "2020",
                "83160871",
                "∅"
            ],
        ]
    );
}

/// A build without `xml` reads no XML document, and says which feature does.
#[cfg(not(feature = "xml"))]
#[test]
fn xml_needs_its_feature() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("population.xml");
    std::fs::write(&path, "<rows><row><a>1</a></row><row><a>2</a></row></rows>").unwrap();
    let source = Source::detect(&path).unwrap();
    let err = LocalReaderEngine::default()
        .schema(&ctx(), &source)
        .unwrap_err()
        .to_string();
    assert!(err.contains("needs the `xml` feature"), "{err}");
}

/// The UCI repository's text shapes, each read as it is written: the separator, the header or its
/// absence, the line before the table, `?` and the spaces after each comma.
#[test]
fn uci_text_reads_as_it_is_written() {
    let dir = tempfile::tempdir().unwrap();
    let write = |name: &str, body: &str| {
        let path = dir.path().join(name);
        std::fs::write(&path, body).unwrap();
        path
    };

    let (columns, read_as, data) = grid(&write("iris.data", IRIS));
    assert_eq!(
        names(&columns),
        ["column_1", "column_2", "column_3", "column_4", "column_5"]
    );
    assert_eq!(columns[0].1, "Float64");
    assert_eq!(read_as.as_deref(), Some("`,`-separated, with no header"));
    assert_eq!(data.len(), 3);
    assert_eq!(data[2][4], "Iris-versicolor");

    let (columns, read_as, data) = grid(&write("adult.test", ADULT_TEST));
    assert_eq!(columns.len(), 5);
    assert_eq!(columns[2].1, "Int64");
    assert_eq!(
        read_as.as_deref(),
        Some("`,`-separated, with no header, after 1 line(s) skipped")
    );
    assert_eq!(
        data[0],
        ["25", "Private", "226802", "∅", "<=50K."],
        "trimmed, `?` null"
    );

    let (columns, _, data) = grid(&write("seeds_dataset.txt", SEEDS));
    assert_eq!(columns.len(), 4, "a doubled tab is one separator");
    assert_eq!(data[1], ["14.88", "14.57", "0.8811", "1"]);

    let (columns, _, data) = grid(&write("auto-mpg.data", AUTO_MPG));
    assert_eq!(columns.len(), 5);
    assert_eq!(data[0][4], "chevrolet chevelle malibu");
    assert_eq!(data[1][3], "∅");

    let (columns, read_as, data) = grid(&write("winequality-red.csv", WINE));
    assert_eq!(
        names(&columns),
        ["fixed acidity", "volatile acidity", "quality"]
    );
    assert_eq!(read_as.as_deref(), Some("`;`-separated, with a header"));
    assert_eq!(data[1], ["7.8", "0.88", "5"]);

    // A comma CSV is read as it always was, and says nothing of how.
    let (_, read_as, _) = grid(&write("plain.csv", "a,b\n1,2\n"));
    assert_eq!(read_as, None);

    // Prose is no table.
    let notes = write(
        "README.txt",
        "This dataset was donated in 1988.\nSee the paper, below.\nThanks.\n",
    );
    let err = LocalReaderEngine::default()
        .schema(&ctx(), &Source::detect(&notes).unwrap())
        .unwrap_err()
        .to_string();
    assert!(err.contains("is not a delimited table"), "{err}");
}

/// An ARFF file reads as its header declares.
#[test]
fn arff_reads_as_its_header_declares() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("Training Dataset.arff");
    std::fs::write(&path, ARFF).unwrap();
    let (columns, _, data) = grid(&path);
    assert_eq!(
        names(&columns),
        ["having_IP_Address", "URL_Length", "Result"]
    );
    assert!(
        columns.iter().all(|(_, t)| t == "Utf8"),
        "nominal labels stay labels"
    );
    assert_eq!(
        data,
        [["-1", "1", "-1"], ["1", "1", "-1"], ["1", "0", "-1"]]
    );
}

/// SQL reads every shape to the rows the grid reads.
#[cfg(feature = "sql")]
#[test]
fn sql_reads_open_data_as_the_grid_does() {
    let dir = tempfile::tempdir().unwrap();
    #[allow(unused_mut)]
    let mut files = vec![
        ("iris.data", IRIS),
        ("adult.test", ADULT_TEST),
        ("seeds_dataset.txt", SEEDS),
        ("auto-mpg.data", AUTO_MPG),
        ("winequality-red.csv", WINE),
        ("phishing.arff", ARFF),
    ];
    #[cfg(feature = "xml")]
    files.push(("population.xml", WORLD_BANK));
    for (name, body) in files {
        let path = dir.path().join(name);
        std::fs::write(&path, body).unwrap();
        let (_, _, want) = grid(&path);
        assert_eq!(sql(&path), want, "{name}");
    }
}

#[cfg(feature = "zip")]
mod zipped {
    use super::*;
    use std::io::Write;

    /// An archive at `path` holding `members` (name, bytes), deflated.
    pub(super) fn write_zip(path: &Path, members: &[(&str, &[u8])]) {
        let mut zip = zip::ZipWriter::new(std::fs::File::create(path).unwrap());
        for (name, bytes) in members {
            zip.start_file(*name, zip::write::SimpleFileOptions::default())
                .unwrap();
            zip.write_all(bytes).unwrap();
        }
        zip.finish().unwrap();
    }

    fn zip_bytes(members: &[(&str, &[u8])]) -> Vec<u8> {
        let mut zip = zip::ZipWriter::new(std::io::Cursor::new(Vec::new()));
        for (name, bytes) in members {
            zip.start_file(*name, zip::write::SimpleFileOptions::default())
                .unwrap();
            zip.write_all(bytes).unwrap();
        }
        zip.finish().unwrap().into_inner()
    }

    /// A download as the UCI repository ships it — a ZIP with the table, its notes and a hidden
    /// older copy — opens as its one table, by the archive's path or the table's.
    #[test]
    fn a_zip_opens_as_its_one_table() {
        let dir = tempfile::tempdir().unwrap();
        let zip = dir.path().join("phishing+websites.zip");
        write_zip(
            &zip,
            &[
                (
                    ".old.arff",
                    b"@relation old\n@attribute a numeric\n@data\n1\n",
                ),
                ("Training Dataset.arff", ARFF.as_bytes()),
                ("Phishing Websites Features.docx", b"PK\x03\x04 not read"),
            ],
        );
        let plain = dir.path().join("plain.arff");
        std::fs::write(&plain, ARFF).unwrap();
        let want = grid(&plain);
        assert_eq!(grid(&zip), want);
        assert_eq!(grid(&zip.join("Training Dataset.arff")), want);
        let source = Source::detect(&zip).unwrap();
        assert_eq!(
            source.display(),
            format!("{}/Training Dataset.arff", zip.display())
        );
        #[cfg(feature = "sql")]
        assert_eq!(sql(&zip), want.2);
    }

    /// Each shape reads from inside an archive as it reads beside it, nested archives too; an
    /// archive with several tables names them.
    #[test]
    fn every_shape_reads_from_an_archive_as_it_does_beside_it() {
        let dir = tempfile::tempdir().unwrap();
        let inner = zip_bytes(&[("bank-full.csv", WINE.as_bytes())]);
        let zip = dir.path().join("uci.zip");
        write_zip(
            &zip,
            &[
                ("iris/iris.data", IRIS.as_bytes()),
                ("adult/adult.test", ADULT_TEST.as_bytes()),
                ("wine/winequality-red.csv", WINE.as_bytes()),
                ("bank.zip", &inner),
            ],
        );
        for (member, body, name) in [
            ("iris/iris.data", IRIS, "iris.data"),
            ("adult/adult.test", ADULT_TEST, "adult.test"),
            ("bank.zip/bank-full.csv", WINE, "bank-full.csv"),
        ] {
            let plain = dir.path().join(name);
            std::fs::write(&plain, body).unwrap();
            let want = grid(&plain);
            assert_eq!(grid(&zip.join(member)), want, "{member}");
            #[cfg(feature = "sql")]
            assert_eq!(sql(&zip.join(member)), want.2, "{member}");
        }
        // Two tables (`adult.test` counts only when nothing else would): named, to choose from.
        let err = Source::detect(&zip).unwrap_err().to_string();
        assert!(err.contains("holds 2 tables"), "{err}");
        assert!(err.contains("uci.zip/iris/iris.data"), "{err}");
    }

    /// The browser lists an archive as a folder, and inside it the tables at the paths they are
    /// read by.
    #[test]
    fn the_browser_lists_an_archive_as_a_folder_of_its_tables() {
        let dir = tempfile::tempdir().unwrap();
        let zip = dir.path().join("iris.zip");
        write_zip(
            &zip,
            &[
                ("Index", b"index"),
                ("iris.data", IRIS.as_bytes()),
                ("iris.names", b"notes"),
            ],
        );
        let listing = lakeleto::source::list_dir(&dir.path().to_string_lossy()).unwrap();
        let entry = listing
            .entries
            .iter()
            .find(|e| e.name == "iris.zip")
            .unwrap();
        assert_eq!(entry.kind, "dir");
        let inside = lakeleto::source::list_dir(&entry.path).unwrap();
        let listed: Vec<(String, Option<String>)> = inside
            .entries
            .iter()
            .map(|e| (e.name.clone(), e.format.clone()))
            .collect();
        assert_eq!(
            listed,
            [("iris.data".to_string(), Some("text".to_string()))]
        );
        assert_eq!(grid(Path::new(&inside.entries[0].path)).2.len(), 3);
    }
}

/// A spreadsheet reads from its first sheet: the last row of names above the numbers is the
/// header, and each column is typed by its cells.
#[cfg(feature = "excel")]
#[test]
fn a_workbook_reads_from_its_first_sheet() {
    use std::io::Write;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("default of credit card clients.xlsx");
    // A workbook as Excel writes one, cut to what calamine needs, its text inline.
    let sheet = r#"<?xml version="1.0" encoding="UTF-8"?>
<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main"><sheetData>
<row r="1"><c r="B1" t="inlineStr"><is><t>X1</t></is></c><c r="C1" t="inlineStr"><is><t>Y</t></is></c></row>
<row r="2"><c r="A2" t="inlineStr"><is><t>ID</t></is></c><c r="B2" t="inlineStr"><is><t>LIMIT_BAL</t></is></c><c r="C2" t="inlineStr"><is><t>default</t></is></c></row>
<row r="3"><c r="A3"><v>1</v></c><c r="B3"><v>20000.5</v></c><c r="C3" t="b"><v>1</v></c></row>
<row r="4"><c r="A4"><v>2</v></c><c r="B4"><v>120000</v></c><c r="C4" t="b"><v>0</v></c></row>
</sheetData></worksheet>"#;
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
        ("xl/worksheets/sheet1.xml", sheet),
    ];
    let mut zip = zip::ZipWriter::new(std::fs::File::create(&path).unwrap());
    for (name, body) in parts {
        zip.start_file(name, zip::write::SimpleFileOptions::default())
            .unwrap();
        zip.write_all(body.as_bytes()).unwrap();
    }
    zip.finish().unwrap();

    let (columns, read_as, data) = grid(&path);
    assert_eq!(
        columns,
        [
            ("ID".to_string(), "Int64".to_string()),
            ("LIMIT_BAL".to_string(), "Float64".to_string()),
            ("default".to_string(), "Boolean".to_string()),
        ]
    );
    assert_eq!(read_as.as_deref(), Some("sheet `Data`, header in row 2"));
    assert_eq!(data, [["1", "20000.5", "true"], ["2", "120000.0", "false"]]);
    #[cfg(feature = "sql")]
    assert_eq!(sql(&path), data);
}
