//! JSON and CSV in an object store, read from a stand-in for S3 on localhost: the grid streams the
//! object — a request per read, read only as far as the read goes, a located JSON records member
//! by its byte range — and SQL streams JSON a pass per query, rather than either fetching it whole
//! for every read. A sorted SQL window over either counts what matches in the passes that sort it,
//! rather than in a download of its own.
//!
//! Run with: `cargo test --features object-store,sql --test object_store_text`.
#![cfg(feature = "object-store")]

use arrow_array::Int64Array;
use lakeleto::engine::Engine;
use lakeleto::{LocalReaderEngine, RequestContext, Source};

#[path = "support/fake_s3.rs"]
mod fake_s3;
use fake_s3::FakeS3;

/// `rows` NDJSON records of about sixty bytes each.
fn records(rows: usize) -> String {
    let pad = "x".repeat(40);
    (0..rows)
        .map(|i| format!("{{\"id\": {i}, \"pad\": \"{pad}\"}}\n"))
        .collect()
}

#[test]
fn the_grid_reads_a_json_object_only_as_far_as_its_window() {
    let s3 = FakeS3::start();
    // Far larger than any socket buffers what a reader leaves unread, so what is sent shows it.
    let body = records(800_000);
    s3.put("big.ndjson", body.clone());
    let engine = LocalReaderEngine::default().with_store_options(s3.options());
    let source = Source::resolve("s3://bucket/big.ndjson", None).unwrap();
    let ctx = RequestContext::detached();
    let schema = engine.schema(&ctx, &source).unwrap();
    let columns: Vec<_> = schema.columns.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(columns, ["id", "pad"]);

    // Its layout and schema known, a window is a HEAD for the version and a GET stopped with it.
    s3.reset();
    let head = engine.preview(&ctx, &source, 10).unwrap();
    assert_eq!(head.num_rows(), 10);
    assert_eq!(s3.requests(), ["HEAD big.ndjson", "GET big.ndjson"]);
    let half = body.len() as u64 / 2;
    assert!(
        s3.sent() < half,
        "sent {} of {} bytes",
        s3.sent(),
        body.len()
    );
}

#[test]
fn a_json_objects_records_are_fetched_by_their_range_once_located() {
    let s3 = FakeS3::start();
    let body = "{\"meta\": {\"n\": 2}, \"data\": [{\"a\": 1}, {\"a\": 2}]}";
    s3.put("member.json", body);
    let engine = LocalReaderEngine::default().with_store_options(s3.options());
    let source = Source::resolve("s3://bucket/member.json", None).unwrap();
    let ctx = RequestContext::detached();
    assert_eq!(engine.preview(&ctx, &source, 10).unwrap().num_rows(), 2);

    s3.reset();
    assert_eq!(engine.preview(&ctx, &source, 10).unwrap().num_rows(), 2);
    let (first, last) = (body.find('[').unwrap(), body.rfind(']').unwrap());
    assert_eq!(
        s3.requests(),
        [
            "HEAD member.json".to_string(),
            format!("GET member.json bytes={first}-{last}")
        ]
    );
}

/// `rows` CSV records of about fifty bytes each, under a header.
fn csv_records(rows: usize) -> String {
    let pad = "x".repeat(40);
    let mut body = String::from("id,pad\n");
    for i in 0..rows {
        body.push_str(&format!("{i},{pad}\n"));
    }
    body
}

/// A CSV object's schema, a preview and a window past the inference sample are each one `HEAD`
/// and one `GET`, whose transfer the read cuts short where it stops reading.
#[test]
fn the_grid_reads_a_csv_object_only_as_far_as_its_window() {
    use lakeleto::engine::ScanSpec;
    let s3 = FakeS3::start();
    let body = csv_records(800_000);
    s3.put("big.csv", body.clone());
    let engine = LocalReaderEngine::default().with_store_options(s3.options());
    let source = Source::resolve("s3://bucket/big.csv", None).unwrap();
    let ctx = RequestContext::detached();
    let one_request = |what: &str| {
        assert_eq!(s3.requests(), ["HEAD big.csv", "GET big.csv"], "{what}");
        // Not a count of the bytes sent, which once read 51% of the object for a read of 12% of
        // it: the rest was in socket buffers, as capping them showed (the window then sent 5.4 MB
        // for the 4.8 MB it reads). The reader closing the transfer early is what stops it. The
        // check needs the object bigger than what the read leaves buffered, so that the sender is
        // still writing when the reader hangs up: about 10.5 MB of the 38 MB was sent normally,
        // 19.5 MB at worst under full-suite load.
        assert!(
            s3.cut_short("big.csv", std::time::Duration::from_secs(10)),
            "{what}: the whole object was sent, {} of {} bytes",
            s3.sent(),
            body.len()
        );
        s3.reset();
    };

    // The schema, inferred from the sample at the start of the object.
    let schema = engine.schema(&ctx, &source).unwrap();
    let columns: Vec<_> = schema.columns.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(columns, ["id", "pad"]);
    one_request("schema");

    // A preview, and a window well past the sample: its schema inferred, and its rows read, from
    // the one response.
    assert_eq!(engine.preview(&ctx, &source, 10).unwrap().num_rows(), 10);
    one_request("preview");
    let spec = ScanSpec {
        offset: 100_000,
        limit: 10,
        ..Default::default()
    };
    let window = engine.scan(&ctx, &source, &spec).unwrap().batch;
    let ids = window.batches[0]
        .column_by_name("id")
        .unwrap()
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap()
        .value(0);
    assert_eq!(ids, 100_000);
    one_request("window");
}

#[cfg(feature = "sql")]
mod sql {
    use super::*;
    use lakeleto::engine::sql::DataFusionEngine;
    use lakeleto::{NamedSource, RowBatch};

    /// How many of `requests` download an object: GETs of it whole. A GET of its first 64 KiB
    /// alone is the dialect sniff that decides whether DataFusion reads it as Lakeleto does, made
    /// once a version of the object; any other ranged GET fails the count.
    fn downloads(requests: &[String]) -> usize {
        let gets: Vec<&String> = requests.iter().filter(|r| r.starts_with("GET ")).collect();
        let heads = gets.iter().filter(|r| r.contains(" bytes=")).count();
        assert!(heads <= 1, "{requests:?}");
        for head in gets.iter().filter(|r| r.contains(" bytes=")) {
            let end: u64 = head
                .rsplit_once("bytes=0-")
                .and_then(|(_, end)| end.parse().ok())
                .unwrap_or_else(|| panic!("not a read of the first bytes: {head}"));
            assert!(end < 64 * 1024, "{head}");
        }
        gets.len() - heads
    }

    /// The object at `key`, as table `t`.
    fn table(key: &str) -> [NamedSource; 1] {
        [NamedSource {
            name: "t".to_string(),
            source: Source::resolve(format!("s3://bucket/{key}"), None).unwrap(),
        }]
    }

    /// The one integer a `count(*)` answers.
    fn count(rows: &RowBatch) -> i64 {
        rows.batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0)
    }

    #[test]
    fn sql_streams_a_json_object_a_pass_per_query() {
        let s3 = FakeS3::start();
        let body = records(800_000);
        s3.put("big.ndjson", body.clone());
        let engine = DataFusionEngine::with_store_options(s3.options());
        let ctx = RequestContext::detached();
        let tables = table("big.ndjson");
        let n = engine
            .query(&ctx, "SELECT count(*) AS n FROM t", &tables)
            .unwrap();
        assert_eq!(count(&n), 800_000);

        // A query with its rows stops its pass, and the transfer with it.
        s3.reset();
        let few = engine
            .query(&ctx, "SELECT id FROM t LIMIT 5", &tables)
            .unwrap();
        assert_eq!(few.num_rows(), 5);
        let half = body.len() as u64 / 2;
        assert!(
            s3.sent() < half,
            "sent {} of {} bytes",
            s3.sent(),
            body.len()
        );
    }

    /// A sorted grid window counts what matches in the pass that sorts it: for an object, one
    /// download a page rather than a second one for the count. Tied or not, as a streamed table
    /// skips the parallel probe that a tie would follow with a second read.
    #[test]
    fn a_sorted_window_over_a_json_object_counts_its_matches_in_the_same_pass() {
        use lakeleto::engine::{FilterOp, FilterSpec, ScanSpec, SortSpec};
        let s3 = FakeS3::start();
        s3.put("sorted.ndjson", records(10_000));
        let engine = DataFusionEngine::with_store_options(s3.options());
        let source = Source::resolve("s3://bucket/sorted.ndjson", None).unwrap();
        let ctx = RequestContext::detached();
        let window = |column: &str, filters: Vec<FilterSpec>| ScanSpec {
            limit: 10,
            sort: Some(SortSpec {
                column: column.into(),
                descending: true,
            }),
            filters,
            ..Default::default()
        };
        let first_id = |rows: &RowBatch| {
            rows.batches[0]
                .column_by_name("id")
                .unwrap()
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0)
        };
        // Its layout and schema learned, so what follows is the window's own requests.
        engine
            .scan(&ctx, &source, &window("id", Vec::new()))
            .unwrap();

        // Every record holds the same `pad`, so a sort by it is all ties, and the object's first
        // record comes first.
        for (column, filters, matched, first) in [
            ("id", Vec::new(), 10_000, 9_999),
            (
                "id",
                vec![FilterSpec {
                    column: "id".into(),
                    op: FilterOp::Lt,
                    value: "250".into(),
                }],
                250,
                249,
            ),
            ("pad", Vec::new(), 10_000, 0),
        ] {
            s3.reset();
            let res = engine
                .scan(&ctx, &source, &window(column, filters))
                .unwrap();
            assert_eq!(res.matched_rows, matched, "sorted by {column}");
            assert_eq!(first_id(&res.batch), first, "sorted by {column}");
            assert_eq!(
                s3.requests(),
                ["HEAD sorted.ndjson", "GET sorted.ndjson"],
                "sorted by {column}"
            );
        }
    }

    /// A sorted grid window over a CSV object is one download of it, tied or not: its rows are
    /// sorted by key and then by their place in the object, and counted by the TopK that keeps the
    /// best of them — not downloaded again for a tie, or for the count.
    #[test]
    fn a_sorted_window_over_a_csv_object_is_one_download_tied_or_not() {
        use lakeleto::engine::{FilterOp, FilterSpec, ScanSpec, SortSpec};
        let s3 = FakeS3::start();
        // `grp` holds seven values, `id` one per row. Under the 10 MiB at which DataFusion splits
        // a file across partitions, so each pass over it is one GET of the object.
        let rows = 20_000;
        let mut body = String::from("id,grp,pad\n");
        for i in 0..rows {
            body.push_str(&format!("{i},{},{}\n", i % 7, "x".repeat(40)));
        }
        s3.put("sorted.csv", body);
        let engine = DataFusionEngine::with_store_options(s3.options());
        let source = Source::resolve("s3://bucket/sorted.csv", None).unwrap();
        let ctx = RequestContext::detached();
        let window = |column: &str, filters: Vec<FilterSpec>| ScanSpec {
            limit: 10,
            sort: Some(SortSpec {
                column: column.into(),
                descending: true,
            }),
            filters,
            ..Default::default()
        };
        let threes = vec![FilterSpec {
            column: "grp".into(),
            op: FilterOp::Eq,
            value: "3".into(),
        }];
        let matching_three = (0..rows).filter(|i| i % 7 == 3).count();
        let first_id = |rows: &RowBatch| {
            rows.batches[0]
                .column_by_name("id")
                .unwrap()
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0)
        };

        // The first of the tied rows is the earliest in the object.
        for (column, filters, matched, first) in [
            ("id", Vec::new(), rows, 19_999),
            ("grp", Vec::new(), rows, 6),
            ("id", threes, matching_three, 19_995),
        ] {
            s3.reset();
            let res = engine
                .scan(&ctx, &source, &window(column, filters))
                .unwrap();
            assert_eq!(res.matched_rows, matched, "sorted by {column}");
            assert_eq!(first_id(&res.batch), first, "sorted by {column}");
            // Registering the table infers its schema from the object's first rows, in a GET of
            // its own; the window's one pass is the other.
            assert_eq!(
                downloads(&s3.requests()),
                2,
                "sorted by {column}: {:?}",
                s3.requests()
            );
        }
    }

    /// Neither where the rows are that the types are inferred from, nor where DataFusion would share the
    /// object among the cores, which is from 10 MiB on.
    #[test]
    fn a_line_break_inside_quotes_ends_no_row_of_a_csv_object() {
        let s3 = FakeS3::start();
        let engine = DataFusionEngine::with_store_options(s3.options());
        let ctx = RequestContext::detached();
        for (key, rows, plain) in [("some.csv", 3_000, 0), ("many.csv", 400_000, 2_000)] {
            let mut body = String::from("id,address\n");
            for i in 0..rows {
                let between = if i < plain { ", " } else { "\n" };
                body.push_str(&format!("{i},\"{i} Long Street{between}Berlin\"\n"));
            }
            assert_eq!(body.len() > 10 << 20, plain > 0);
            s3.put(key, body);
            let sql = "SELECT count(DISTINCT id) FROM t WHERE address LIKE '%Berlin'";
            assert_eq!(count(&engine.query(&ctx, sql, &table(key)).unwrap()), rows);
        }
    }

    /// One that takes too long is not asked for again when the time is up.
    #[test]
    fn a_csv_object_that_comes_too_late_is_asked_for_once() {
        let s3 = FakeS3::start();
        s3.put("late.csv", csv_records(10));
        s3.on_request(|request| {
            if request == "GET late.csv" {
                std::thread::sleep(std::time::Duration::from_secs(3));
            }
        });
        let engine = DataFusionEngine::with_store_options(s3.options());
        let ctx = RequestContext::detached().with_timeout(std::time::Duration::from_secs(1));
        assert!(engine
            .query(&ctx, "SELECT * FROM t", &table("late.csv"))
            .is_err());
        assert!(downloads(&s3.requests()) <= 1, "{:?}", s3.requests());
    }

    /// A sorted window deep into a CSV object, past the 50,000 rows a one-pass read would keep, is
    /// one download of it: the pass that samples where the window falls keeps the rows it reads
    /// on disk, and the one that keeps the rows around the window reads them back. The count and
    /// the window are a sort of every row's.
    #[test]
    fn a_deep_sorted_window_over_a_csv_object_is_one_download() {
        use lakeleto::engine::{ScanSpec, SortSpec};
        let s3 = FakeS3::start();
        // Under the 10 MiB at which DataFusion splits a file across partitions, so each pass over
        // it is one GET of the object.
        let rows = 60_000;
        let mut body = String::from("id,grp\n");
        for i in 0..rows {
            body.push_str(&format!("{i},{}\n", i % 7));
        }
        s3.put("deep.csv", body);
        let engine = DataFusionEngine::with_store_options(s3.options());
        let source = Source::resolve("s3://bucket/deep.csv", None).unwrap();
        let ctx = RequestContext::detached();
        let mut want: Vec<i64> = (0..rows).collect();
        want.sort_by_key(|&i| (i % 7, i));
        let offset = 55_000;
        let spec = ScanSpec {
            offset,
            limit: 10,
            sort: Some(SortSpec {
                column: "grp".into(),
                descending: false,
            }),
            ..Default::default()
        };
        let res = engine.scan(&ctx, &source, &spec).unwrap();
        assert_eq!(res.matched_rows, rows as usize);
        let ids = res.batch.batches[0]
            .column_by_name("id")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .values()
            .to_vec();
        assert_eq!(ids, want[offset..offset + 10]);
        // Registering the table infers its schema from the object's first rows, in a GET of its
        // own; the window's first pass is the other.
        assert_eq!(downloads(&s3.requests()), 2, "{:?}", s3.requests());
    }

    /// A sorted window deep into a JSON object, past the 50,000 rows a one-pass read would keep,
    /// is one download of it: the pass that samples where the window falls keeps the rows it reads
    /// on disk, and the one that keeps the rows around the window reads them back. The count and
    /// the window are a sort of every row's.
    #[test]
    fn a_deep_sorted_window_over_a_json_object_is_one_download() {
        use lakeleto::engine::{ScanSpec, SortSpec};
        let s3 = FakeS3::start();
        let rows = 60_000;
        s3.put("deep.ndjson", records(rows));
        let engine = DataFusionEngine::with_store_options(s3.options());
        let source = Source::resolve("s3://bucket/deep.ndjson", None).unwrap();
        let ctx = RequestContext::detached();
        // Its layout and schema learned, so what follows is the window's own requests.
        let first = ScanSpec {
            limit: 1,
            ..Default::default()
        };
        engine.scan(&ctx, &source, &first).unwrap();
        s3.reset();
        // Every record holds the same `pad`, so the window is the records at its offset, in order.
        let offset = 55_000;
        let spec = ScanSpec {
            offset,
            limit: 10,
            sort: Some(SortSpec {
                column: "pad".into(),
                descending: false,
            }),
            ..Default::default()
        };
        let res = engine.scan(&ctx, &source, &spec).unwrap();
        assert_eq!(res.matched_rows, rows);
        let ids = res.batch.batches[0]
            .column_by_name("id")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .values()
            .to_vec();
        assert_eq!(ids, (55_000..55_010).collect::<Vec<i64>>());
        assert_eq!(s3.requests(), ["HEAD deep.ndjson", "GET deep.ndjson"]);
    }

    #[test]
    fn sql_over_a_json_object_reads_a_value_its_sample_did_not_see() {
        let s3 = FakeS3::start();
        let mut body: String = (0..20_001).map(|i| format!("{{\"v\": {i}}}\n")).collect();
        body.push_str("{\"v\": \"late text\"}\n");
        s3.put("drift.ndjson", body);
        let engine = DataFusionEngine::with_store_options(s3.options());
        let ctx = RequestContext::detached();
        // Planned over the sampled integers this fails, until the object is found to hold text.
        let late = engine
            .query(
                &ctx,
                "SELECT count(*) AS n FROM t WHERE v = 'late text'",
                &table("drift.ndjson"),
            )
            .unwrap();
        assert_eq!(count(&late), 1);
    }
}

/// An `.xlsx` of a header row and `rows` rows: `id`, and `name` with `tag` in it.
#[cfg(feature = "excel")]
fn workbook(rows: usize, tag: &str) -> Vec<u8> {
    use std::io::Write;
    let cell =
        |r: usize, text: &str| format!(r#"<c r="B{r}" t="inlineStr"><is><t>{text}</t></is></c>"#);
    let mut body = format!(
        r#"<row r="1"><c r="A1" t="inlineStr"><is><t>id</t></is></c>{}</row>"#,
        cell(1, "name")
    );
    for i in 0..rows {
        let r = i + 2;
        body += &format!(
            r#"<row r="{r}"><c r="A{r}"><v>{i}</v></c>{}</row>"#,
            cell(r, &format!("{tag}{i}"))
        );
    }
    let sheet = format!(
        r#"<?xml version="1.0" encoding="UTF-8"?><worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main"><sheetData>{body}</sheetData></worksheet>"#
    );
    let parts = [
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
        ("xl/worksheets/sheet1.xml", sheet.as_str()),
    ];
    let mut zip = zip::ZipWriter::new(std::io::Cursor::new(Vec::new()));
    for (name, part) in parts {
        zip.start_file(name, zip::write::SimpleFileOptions::default())
            .unwrap();
        zip.write_all(part.as_bytes()).unwrap();
    }
    zip.finish().unwrap().into_inner()
}

/// A workbook in an object store is fetched and parsed once a version, as a file is: each read
/// after the first is a `HEAD` for its version and a `GET` of its first byte, not another
/// download. Changed, it is fetched again; its `GET`s refused, it isn't read from what was kept.
#[cfg(feature = "excel")]
#[test]
fn a_workbook_object_is_fetched_once_a_version() {
    let s3 = FakeS3::start();
    s3.put("book.xlsx", workbook(3, "a"));
    let engine = LocalReaderEngine::default().with_store_options(s3.options());
    let source = Source::resolve("s3://bucket/book.xlsx", None).unwrap();
    let ctx = RequestContext::detached();
    let schema = engine.schema(&ctx, &source).unwrap();
    let columns: Vec<_> = schema.columns.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(columns, ["id", "name"]);
    s3.reset();
    for _ in 0..3 {
        assert_eq!(engine.preview(&ctx, &source, 10).unwrap().num_rows(), 3);
    }
    // Each read: a `HEAD` for its version, and its first byte to show it can still be fetched.
    let read = ["HEAD book.xlsx", "GET book.xlsx bytes=0-0"];
    assert_eq!(s3.requests(), read.repeat(3));
    s3.put("book.xlsx", workbook(5, "b"));
    s3.reset();
    assert_eq!(engine.preview(&ctx, &source, 10).unwrap().num_rows(), 5);
    assert!(
        s3.requests().contains(&"GET book.xlsx".to_string()),
        "{:?}",
        s3.requests()
    );
    // The version unchanged, but its bytes no longer for this credential: the read is refused.
    s3.refuse_gets("book.xlsx");
    s3.reset();
    let err = engine.preview(&ctx, &source, 10).err().unwrap();
    assert!(err.to_string().contains("403"), "{err}");
    assert_eq!(s3.requests(), read);
}

/// A workbook replaced between the `HEAD` a read asks for its version and the first byte it
/// fetches isn't read from the sheet kept for the version before: that fetch names the version,
/// and the store refuses it for the replacement. The next read finds the new version and reads it.
#[cfg(feature = "excel")]
#[test]
fn a_workbook_replaced_mid_read_is_not_read_from_what_was_kept() {
    use std::sync::atomic::{AtomicBool, Ordering};
    let s3 = FakeS3::start();
    s3.put("swap.xlsx", workbook(3, "a"));
    let engine = LocalReaderEngine::default().with_store_options(s3.options());
    let source = Source::resolve("s3://bucket/swap.xlsx", None).unwrap();
    let ctx = RequestContext::detached();
    assert_eq!(engine.preview(&ctx, &source, 10).unwrap().num_rows(), 3);
    // Once: as the next read fetches the first byte of the version its `HEAD` found.
    let store = s3.clone();
    let swapped = AtomicBool::new(false);
    s3.on_request(move |request| {
        if request == "GET swap.xlsx bytes=0-0" && !swapped.swap(true, Ordering::SeqCst) {
            store.put("swap.xlsx", workbook(5, "b"));
        }
    });
    let err = engine.preview(&ctx, &source, 10).err().unwrap();
    assert!(
        err.to_string().contains("changed while it was being read"),
        "{err}"
    );
    assert_eq!(engine.preview(&ctx, &source, 10).unwrap().num_rows(), 5);
}
