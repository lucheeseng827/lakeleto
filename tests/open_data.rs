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
    grid_of(&Source::detect(path).unwrap())
}

/// A source as the grid reads it, however it was described.
fn grid_of(source: &Source) -> Grid {
    let engine = LocalReaderEngine::default();
    let schema = engine.schema(&ctx(), source).unwrap();
    let batch = engine.preview(&ctx(), source, 100_000).unwrap();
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
    sql_of(Source::detect(path).unwrap())
}

/// Every row of a source, as SQL reads it, however it was described.
#[cfg(feature = "sql")]
fn sql_of(source: Source) -> Vec<Vec<String>> {
    use lakeleto::engine::sql::DataFusionEngine;
    use lakeleto::engine::NamedSource;
    let named = [NamedSource {
        name: "t".to_string(),
        source,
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

/// An Avro file, as fastavro writes one (`tests/data/avro.py`): read in the grid from its blocks,
/// found by its magic number when its name says nothing, and read by SQL to the same rows.
#[cfg(feature = "avro")]
#[test]
fn avro_reads_its_blocks_as_rows() {
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/data/avro/cities.deflate.avro");
    let (columns, read_as, data) = grid(&path);
    assert_eq!(
        columns,
        [("id", "Int64"), ("city", "Utf8"), ("population", "Int64")]
            .map(|(n, t)| (n.to_string(), t.to_string()))
    );
    assert_eq!(read_as, None);
    assert_eq!(data.len(), 300);
    assert_eq!(data[7], ["7", "Accra", "∅"]);
    assert_eq!(data[8], ["8", "Lima", "8000"]);
    let engine = LocalReaderEngine::default();
    let schema = engine
        .schema(&ctx(), &Source::detect(&path).unwrap())
        .unwrap();
    assert_eq!(schema.row_count, Some(300));

    let dir = tempfile::tempdir().unwrap();
    let unnamed = dir.path().join("cities");
    std::fs::copy(&path, &unnamed).unwrap();
    assert_eq!(
        Source::detect(&unnamed).unwrap().format,
        lakeleto::Format::Avro
    );

    #[cfg(feature = "sql")]
    {
        assert_eq!(sql(&path), data);
        use lakeleto::engine::sql::DataFusionEngine;
        use lakeleto::engine::NamedSource;
        let named = [NamedSource {
            name: "t".to_string(),
            source: Source::detect(&path).unwrap(),
        }];
        let rb = DataFusionEngine::new()
            .query(
                &ctx(),
                "SELECT count(*), count(population), sum(population) FROM t WHERE city = 'Accra'",
                &named,
            )
            .unwrap();
        // Ids 7, 17, … 297: thirty rows, five of them (7, 77, 147, 217, 287) with no population.
        assert_eq!(rows(&rb.batches), [["30", "25", "3825000"]]);
        // Every kind of value, unions and maps among them, through SQL as the grid reads them.
        let kinds = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/data/avro/types.avro");
        assert_eq!(sql(&kinds), grid(&kinds).2);
    }
}

/// A build without `avro` reads no Avro file, and says which feature does.
#[cfg(not(feature = "avro"))]
#[test]
fn avro_needs_its_feature() {
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/data/avro/cities.null.avro");
    let source = Source::detect(&path).unwrap();
    let err = LocalReaderEngine::default()
        .schema(&ctx(), &source)
        .unwrap_err()
        .to_string();
    assert!(err.contains("needs the `avro` feature"), "{err}");
}

/// A file under `tests/data/serialized/`, written by msgpack-python, cbor2 or ruamel.yaml
/// (`tests/data/serialized.py`): the same document in each format, and in JSON beside it.
fn serialized(name: &str) -> std::path::PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/data/serialized")
        .join(name)
}

/// MessagePack, as msgpack-python writes it, reads to the rows the same document written as JSON
/// does: in the grid, from the records member it finds or the one it is given, one value after
/// another, and in SQL.
#[cfg(feature = "msgpack")]
#[test]
fn messagepack_reads_as_its_json_does() {
    let json = grid(&serialized("cities.json"));
    assert_eq!(json.2.len(), 200);
    assert_eq!(json.2[7][..4], ["7", "Turin", "IT", "∅"]);
    let path = serialized("cities.msgpack");
    assert_eq!(
        Source::detect(&path).unwrap().format,
        lakeleto::Format::MsgPack
    );
    assert_eq!(grid(&path), json);
    let given = Source::detect(&path)
        .unwrap()
        .with_json_path(Some("data"))
        .unwrap();
    let (columns, _, data) = grid_of(&given);
    assert_eq!((columns, data), (json.0.clone(), json.2.clone()));
    assert_eq!(
        grid(&serialized("stream.msgpack")),
        grid(&serialized("stream.jsonl"))
    );
    // Compressed, it is read through its codec and then as MessagePack.
    let dir = tempfile::tempdir().unwrap();
    let gz = dir.path().join("cities.msgpack.gz");
    let mut w = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
    std::io::Write::write_all(&mut w, &std::fs::read(&path).unwrap()).unwrap();
    std::fs::write(&gz, w.finish().unwrap()).unwrap();
    assert_eq!(
        Source::detect(&gz).unwrap().format,
        lakeleto::Format::MsgPack
    );
    assert_eq!(grid(&gz), json);

    let (columns, _, data) = grid(&serialized("kinds.msgpack"));
    let kinds: Vec<(&str, &str, &str)> = columns
        .iter()
        .zip(&data[0])
        .map(|((n, t), v)| (n.as_str(), t.as_str(), v.as_str()))
        .collect();
    let keys = r#"Struct("1": Utf8, "-2": Utf8, "false": Utf8, "null": Utf8, "1.5": Utf8)"#;
    assert_eq!(
        kinds,
        [
            ("ts32", "Utf8", "2023-11-14T22:13:20Z"),
            ("ts64", "Utf8", "2023-11-14T22:13:20.123456789Z"),
            ("ts96", "Utf8", "1969-12-31T23:59:59.5Z"),
            ("bin", "Utf8", "00ff6162"),
            (
                "ext",
                r#"Struct("type": Int64, "data": Utf8)"#,
                "{type: 5, data: 0102}"
            ),
            // Past i64, as JSON text of the same number reads.
            ("u64", "Float64", "1.8446744073709552e19"),
            ("i64", "Int64", "-9223372036854775808"),
            ("nan", "Null", "∅"),
            ("inf", "Null", "∅"),
            (
                "keys",
                keys,
                "{1: one, -2: minus two, false: no, null: nothing, 1.5: half}"
            ),
            ("f32", "Float64", "0.1"),
        ]
    );

    #[cfg(feature = "sql")]
    {
        assert_eq!(sql(&path), json.2);
        assert_eq!(sql_of(given), json.2);
    }
}

/// A build without `msgpack` reads no MessagePack file, and says which feature does.
#[cfg(not(feature = "msgpack"))]
#[test]
fn messagepack_needs_its_feature() {
    let source = Source::detect(serialized("cities.msgpack")).unwrap();
    let err = LocalReaderEngine::default()
        .schema(&ctx(), &source)
        .unwrap_err()
        .to_string();
    assert!(err.contains("needs the `msgpack` feature"), "{err}");
}

/// CBOR, as cbor2 writes it, reads to the rows the same document written as JSON does: in the
/// grid, as a CBOR sequence, found by its self-describe tag when its name says nothing, and in SQL.
#[cfg(feature = "cbor")]
#[test]
fn cbor_reads_as_its_json_does() {
    let json = grid(&serialized("cities.json"));
    let path = serialized("cities.cbor");
    assert_eq!(
        Source::detect(&path).unwrap().format,
        lakeleto::Format::Cbor
    );
    assert_eq!(grid(&path), json);
    assert_eq!(
        grid(&serialized("stream.cbor")),
        grid(&serialized("stream.jsonl"))
    );

    let kinds_path = serialized("kinds.cbor");
    let (columns, _, data) = grid(&kinds_path);
    let kinds: Vec<(&str, &str, &str)> = columns
        .iter()
        .zip(&data[0])
        .map(|((n, t), v)| (n.as_str(), t.as_str(), v.as_str()))
        .collect();
    // cbor2 writes keys in canonical order: shortest first.
    let keys = r#"Struct("1": Utf8, "-2": Utf8, "false": Utf8, "null": Utf8, "1.5": Utf8)"#;
    assert_eq!(
        kinds,
        [
            // Bignums: 2^64 and -2^64 - 1, past i64, as JSON text of the same numbers reads.
            ("big", "Float64", "1.8446744073709552e19"),
            ("bin", "Utf8", "00ff6162"),
            ("nan", "Null", "∅"),
            // An unknown tag (32, a URI) is the item it tags.
            ("uri", "Utf8", "https://example.org/a"),
            // A date string (tag 0) is the text as written, leap second and offset kept.
            ("date", "Utf8", "2024-02-29T23:59:60.5+01:00"),
            ("half", "Float64", "1.5"),
            // 2^200, written as its nearest float, read as JSON reads that float's text.
            ("huge", "Float64", "1.6069380442589903e60"),
            (
                "keys",
                keys,
                "{1: one, -2: minus two, false: no, null: nothing, 1.5: half}"
            ),
            ("epoch", "Utf8", "2023-11-14T22:13:20Z"),
            ("simple", r#"Struct("simple": Int64)"#, "{simple: 99}"),
            ("epoch_f", "Utf8", "2023-11-14T22:13:20.25Z"),
            ("neg_big", "Float64", "-1.8446744073709552e19"),
            ("undefined", "Null", "∅"),
        ]
    );

    let dir = tempfile::tempdir().unwrap();
    let unnamed = dir.path().join("kinds");
    std::fs::copy(&kinds_path, &unnamed).unwrap();
    assert_eq!(
        Source::detect(&unnamed).unwrap().format,
        lakeleto::Format::Cbor
    );
    assert_eq!(grid(&unnamed).2, data);

    #[cfg(feature = "sql")]
    assert_eq!(sql(&path), json.2);
}

/// A build without `cbor` reads no CBOR file, and says which feature does.
#[cfg(not(feature = "cbor"))]
#[test]
fn cbor_needs_its_feature() {
    let source = Source::detect(serialized("cities.cbor")).unwrap();
    let err = LocalReaderEngine::default()
        .schema(&ctx(), &source)
        .unwrap_err()
        .to_string();
    assert!(err.contains("needs the `cbor` feature"), "{err}");
}

/// A float in JSON reads as the number its text writes, to the last bit, whichever way the file
/// is read: one object parsed whole, or an array and JSON Lines streamed; in the grid and in SQL.
/// The texts are as Python writes them; the first was read one unit in the last place off.
#[test]
fn json_floats_read_as_written_to_the_last_bit() {
    let texts = [
        "1.6069380442589903e+60",
        "2.2250738585072014e-308",
        "5e-324",
        "1.7976931348623157e+308",
        "0.1",
        "123456.789012345",
        "-9.869604401089358e-200",
    ];
    let object = format!(
        "{{{}}}",
        texts
            .iter()
            .enumerate()
            .map(|(i, t)| format!("\"f{i}\": {t}"))
            .collect::<Vec<_>>()
            .join(", ")
    );
    let dir = tempfile::tempdir().unwrap();
    let files = [
        ("one.json", object.clone()),
        ("rows.json", format!("[{object}, {object}]")),
        ("rows.jsonl", format!("{object}\n{object}\n")),
    ];
    let bits = |row: &[String]| -> Vec<u64> {
        row.iter()
            .map(|v| v.parse::<f64>().unwrap().to_bits())
            .collect()
    };
    let want: Vec<u64> = texts
        .iter()
        .map(|t| t.parse::<f64>().unwrap().to_bits())
        .collect();
    for (name, text) in files {
        let path = dir.path().join(name);
        std::fs::write(&path, text).unwrap();
        let (columns, _, data) = grid(&path);
        assert!(columns.iter().all(|(_, t)| t == "Float64"), "{columns:?}");
        for row in &data {
            assert_eq!(bits(row), want, "{name} in the grid: {row:?}");
        }
        #[cfg(feature = "sql")]
        for row in sql(&path) {
            assert_eq!(bits(&row), want, "{name} in SQL: {row:?}");
        }
    }
}

/// YAML, as ruamel.yaml writes it, reads to the rows the same document written as JSON does: in
/// the grid, from the records member it finds or the one it is given, a stream of documents as a
/// row each, compressed, and in SQL. What YAML has and JSON does not reads as YAML 1.2's core
/// schema has it, and a key JSON has no text for is refused.
#[cfg(feature = "yaml")]
#[test]
fn yaml_reads_as_its_json_does() {
    let json = grid(&serialized("cities.json"));
    let path = serialized("cities.yaml");
    assert_eq!(
        Source::detect(&path).unwrap().format,
        lakeleto::Format::Yaml
    );
    assert_eq!(grid(&path), json);
    let given = Source::detect(&path)
        .unwrap()
        .with_json_path(Some("data"))
        .unwrap();
    let (columns, _, data) = grid_of(&given);
    assert_eq!((columns, data), (json.0.clone(), json.2.clone()));
    assert_eq!(
        grid(&serialized("stream.yaml")),
        grid(&serialized("stream.jsonl"))
    );

    let dir = tempfile::tempdir().unwrap();
    let yml = dir.path().join("cities.yml");
    std::fs::copy(&path, &yml).unwrap();
    assert_eq!(grid(&yml), json);
    let gz = dir.path().join("cities.yaml.gz");
    let mut w = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
    std::io::Write::write_all(&mut w, &std::fs::read(&path).unwrap()).unwrap();
    std::fs::write(&gz, w.finish().unwrap()).unwrap();
    assert_eq!(Source::detect(&gz).unwrap().format, lakeleto::Format::Yaml);
    assert_eq!(grid(&gz), json);

    let (columns, _, data) = grid(&serialized("kinds.yaml"));
    let kinds: Vec<(&str, &str, &str)> = columns
        .iter()
        .zip(&data[0])
        .map(|((n, t), v)| (n.as_str(), t.as_str(), v.as_str()))
        .collect();
    assert_eq!(
        kinds,
        [
            ("plain", "Utf8", "text with no quotes"),
            // YAML 1.2: `NO` and `yes` are text; only true and false are booleans.
            ("norway", "Utf8", "NO"),
            ("yes_word", "Utf8", "yes"),
            ("octal_like", "Int64", "15"),
            // A leading zero is text, as a postcode or an account number is written.
            ("leading_zero", "Utf8", "017"),
            ("hex", "Int64", "31"),
            ("float_exp", "Float64", "6.02e23"),
            // Not finite, as JSON has no number for: null, as the JSON reader reads NaN.
            ("not_a_number", "Null", "∅"),
            ("infinity", "Null", "∅"),
            ("tilde", "Null", "∅"),
            ("empty", "Null", "∅"),
            // Dates and times are the text as written: `!!timestamp` is YAML 1.1's.
            ("date_like", "Utf8", "2024-02-29"),
            ("time_like", "Utf8", "2024-02-29T23:59:60Z"),
            ("binary", "Utf8", "00ff6162"),
            ("quoted", "Utf8", "a \"quoted\" line\n"),
            ("literal", "Utf8", "first line\nsecond line\n"),
            ("folded", "Utf8", "one sentence\n"),
            ("anchor", "List(Int64)", "[1, 2, 3]"),
            ("alias", "List(Int64)", "[1, 2, 3]"),
            // A map's own keys first, then those merged into it (`<<`).
            (
                "merged",
                r#"Struct("own": Int64, "inherited": Int64)"#,
                "{own: 2, inherited: 1}"
            ),
            ("1", "Utf8", "integer key"),
        ]
    );

    let err = LocalReaderEngine::default()
        .schema(
            &ctx(),
            &Source::detect(serialized("complex_key.yaml")).unwrap(),
        )
        .unwrap_err();
    assert!(matches!(err, lakeleto::EngineError::Query(_)), "{err:?}");
    let err = err.to_string();
    assert!(err.contains("a map key is a list"), "{err}");

    #[cfg(feature = "sql")]
    {
        assert_eq!(sql(&path), json.2);
        assert_eq!(sql_of(given), json.2);
        assert_eq!(sql(&gz), json.2);
    }
}

/// YAML whose aliases expand past what Lakeleto expands is too large, not invalid: the error's
/// kind is `TooLarge` from the engine, and through SQL, whether the expansion is in the first
/// document or in one far down a stream.
#[cfg(feature = "yaml")]
#[test]
fn yaml_aliases_past_the_limit_are_too_large() {
    let dir = tempfile::tempdir().unwrap();
    // A mebibyte, aliased 200 times: 200 MiB of text from 1 MiB of file.
    let bomb = |at: &str| {
        let mut doc = format!("{at}a: &a {}\n", "x".repeat(1 << 20));
        for i in 0..200 {
            doc.push_str(&format!("k{i}: *a\n"));
        }
        doc
    };
    let first = dir.path().join("first.yaml");
    std::fs::write(&first, bomb("")).unwrap();
    let late = dir.path().join("late.yaml");
    let mut stream: String = (0..2_000).map(|i| format!("---\nid: {i}\n")).collect();
    stream.push_str(&bomb("---\n"));
    std::fs::write(&late, stream).unwrap();

    let err = LocalReaderEngine::default()
        .schema(&ctx(), &Source::detect(&first).unwrap())
        .unwrap_err();
    assert!(matches!(err, lakeleto::EngineError::TooLarge(_)), "{err:?}");
    assert!(err.to_string().contains("aliases (`*name`)"), "{err}");

    #[cfg(feature = "sql")]
    for path in [&first, &late] {
        use lakeleto::engine::sql::DataFusionEngine;
        use lakeleto::engine::NamedSource;
        let named = [NamedSource {
            name: "t".to_string(),
            source: Source::detect(path).unwrap(),
        }];
        let Err(err) = DataFusionEngine::new().query(&ctx(), "SELECT count(*) FROM t", &named)
        else {
            panic!("{} read", path.display());
        };
        assert!(
            matches!(err, lakeleto::EngineError::TooLarge(_)),
            "{}: {err:?}",
            path.display()
        );
    }
}

/// A build without `yaml` reads no YAML file and says which feature does. It does not claim
/// `.yaml` or `.yml` either: those are mostly configuration, not tables.
#[cfg(not(feature = "yaml"))]
#[test]
fn yaml_needs_its_feature() {
    let path = serialized("cities.yaml");
    let source = Source::with_format(&path, lakeleto::Format::Yaml);
    let err = LocalReaderEngine::default()
        .schema(&ctx(), &source)
        .unwrap_err()
        .to_string();
    assert!(err.contains("needs the `yaml` feature"), "{err}");
    assert!(
        Source::detect(&path).map_or(true, |s| s.format != lakeleto::Format::Yaml),
        "a build without `yaml` claims `.yaml`"
    );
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
