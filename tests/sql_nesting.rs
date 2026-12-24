//! A query that nests deep — a long `a AND b AND c`, a sum of many terms, a `UNION` of many sides, a
//! chain of `WITH` tables — is answered up to 2,000 levels of one kind and 5,000 in all, and refused
//! beyond them, by an error that says so. None of these ends the process: every query here runs on a
//! test's thread, whose stack is as small as that of a server's.
//!
//! Run with: `cargo test --features sql --test sql_nesting`.
#![cfg(feature = "sql")]

use std::path::{Path, PathBuf};
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{ArrayRef, Int64Array, RecordBatch};
use parquet::arrow::ArrowWriter;

use lakeleto::engine::sql::{ensure_read_only, DataFusionEngine};
use lakeleto::engine::{Engine, FilterOp, FilterSpec, NamedSource, ScanSpec, SortSpec};
use lakeleto::{RequestContext, Source};

/// A table `t` of ten rows: `id` from 0 to 9, and `k`, which is `id % 3`.
fn table(dir: &Path) -> PathBuf {
    let ids = Int64Array::from_iter_values(0..10);
    let ks = Int64Array::from_iter_values((0..10).map(|id| id % 3));
    let columns: [(&str, ArrayRef); 2] = [("id", Arc::new(ids)), ("k", Arc::new(ks))];
    let batch = RecordBatch::try_from_iter(columns).unwrap();
    let path = dir.join("t.parquet");
    let file = std::fs::File::create(&path).unwrap();
    let mut writer = ArrowWriter::try_new(file, batch.schema(), None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    path
}

/// The one number that `sql` gives over `table`, or its error.
fn asked(table: &Path, sql: &str) -> Result<i64, String> {
    let named = NamedSource {
        name: "t".to_string(),
        source: Source::detect(table).unwrap(),
    };
    let ctx = RequestContext::detached();
    let rows = DataFusionEngine::default().query(&ctx, sql, &[named]);
    let rows = rows.map_err(|e| e.to_string())?;
    let first = rows.batches.iter().find(|b| b.num_rows() > 0).unwrap();
    Ok(first.column(0).as_primitive::<Int64Type>().value(0))
}

/// `n` times what `one` writes for each number, with `by` between them.
fn chain(n: usize, by: &str, one: impl Fn(usize) -> String) -> String {
    (0..n).map(one).collect::<Vec<_>>().join(by)
}

/// `WITH` tables, each made of the one before it.
fn with(n: usize, one: impl Fn(usize) -> String) -> String {
    let tables = chain(n, ", ", |i| match i {
        0 => "c0 AS (SELECT id, k FROM t)".to_string(),
        i => format!("c{i} AS ({})", one(i)),
    });
    format!("WITH {tables} SELECT count(*) FROM c{}", n - 1)
}

/// A `CASE` of `n` branches, of which those for `id` from 4 to 9 are taken, each with what `then` says.
fn rules(n: usize, then: &str, end: &str) -> String {
    let branches = chain(n, " ", |i| format!("WHEN id = {} {then}", i + 4));
    format!("CASE {branches} {end}")
}

#[test]
fn a_query_is_answered_up_to_the_levels_it_may_nest() {
    let dir = tempfile::tempdir().unwrap();
    let t = table(dir.path());
    let count = |condition: String| format!("SELECT count(*) FROM t WHERE {condition}");
    let queries = [
        (
            count(chain(1_990, " OR ", |i| format!("id = {}", i + 5))),
            5,
        ),
        (
            count(chain(800, " AND ", |i| format!("id <> {}", i + 5))),
            5,
        ),
        (count(format!("true{}", " = true".repeat(1_990))), 10),
        (
            format!(
                "SELECT sum({}) FROM t",
                chain(600, " + ", |_| "id".to_string())
            ),
            600 * 45,
        ),
        (
            format!(
                "SELECT count(*) FROM ({})",
                chain(400, " UNION ALL ", |_| "SELECT id FROM t".to_string())
            ),
            4_000,
        ),
        (with(500, |i| format!("SELECT * FROM c{}", i - 1)), 10),
        // Values in one list are no levels, nor are a CASE's branches or a SELECT's columns.
        (
            count(format!(
                "id IN ({})",
                chain(50_000, ", ", |i| (i + 5).to_string())
            )),
            5,
        ),
        (
            format!(
                "SELECT sum(CASE {} END) FROM t",
                chain(3_000, " ", |i| format!("WHEN id = {i} THEN {i}"))
            ),
            45,
        ),
        // Those of a CASE that is a condition are planned as conditions, a few of them here.
        (count(rules(60, "THEN false", "ELSE true END")), 4),
        (count(rules(60, "THEN 'a'", "ELSE 'b' END = 'a'")), 6),
        // Of these, more than two give each answer, or one is not known: they stay as they are.
        (
            count(format!(
                "CASE {} ELSE 'none' END = 'r3'",
                chain(2_500, " ", |i| format!("WHEN id = {i} THEN 'r{}'", i % 10))
            )),
            1,
        ),
        (count(rules(2_500, "THEN true", "ELSE k > 1 END")), 7),
        (count(rules(2_500, "THEN 7", "END IN (7, 8)")), 6),
        (
            format!(
                "SELECT count(*) FROM (SELECT {} d FROM t) WHERE d IS NOT NULL",
                rules(2_500, "THEN DATE '2024-05-06'", "END")
            ),
            6,
        ),
        // Conditions of tables that stand beside one another do not come together.
        (
            format!(
                "WITH {} SELECT count(*) FROM t {}",
                chain(30, ", ", |j| {
                    let one_of = chain(170, " OR ", |i| format!("id = {}", i + j));
                    format!("c{j} AS (SELECT id FROM t WHERE {one_of})")
                }),
                chain(30, " ", |j| format!("LEFT JOIN c{j} ON c{j}.id = t.id"))
            ),
            10,
        ),
    ];
    for (sql, expected) in queries {
        let start = &sql[..sql.len().min(60)];
        assert_eq!(asked(&t, &sql), Ok(expected), "{start}…");
    }
}

#[test]
fn a_query_that_nests_deeper_is_refused_and_told_why() {
    let dir = tempfile::tempdir().unwrap();
    let t = table(dir.path());
    let n = 20_000;
    let count = |condition: String| format!("SELECT count(*) FROM t WHERE {condition}");
    let again = |head: &str, more: &str| format!("{head}{}", more.repeat(n));
    let chains = [
        count(chain(n, " AND ", |i| format!("id <> {i}"))),
        count(chain(n, " OR ", |i| format!("(id = {i} AND k > {i})"))),
        count(chain(n, " AND ", |i| {
            format!("id NOT IN (SELECT {i} FROM t)")
        })),
        count(chain(n, " AND ", |i| {
            format!("EXISTS (SELECT 1 FROM t b WHERE b.id = {i})")
        })),
        count(format!("id{}", " IS NULL".repeat(n))),
        count(format!("id{}", " IN (1)".repeat(n))),
        format!("SELECT {} FROM t", chain(n, "+", |_| "1".to_string())),
        format!("SELECT {}", chain(n, " || ", |_| "'a'".to_string())),
        again("SELECT id", "::int") + " FROM t",
        again("SELECT DATE '2024-01-01'", " + INTERVAL '1 day'"),
        again("SELECT now()", " AT TIME ZONE 'UTC'"),
        again("SELECT 1", " UNION ALL SELECT 1"),
        again("SELECT 1", " EXCEPT SELECT 1"),
        again("SELECT count(*) FROM t a", " CROSS JOIN t"),
        "EXPLAIN ".repeat(n) + "SELECT 1",
        "SELECT ".to_string() + &"x -> ".repeat(n) + "1",
        "SELECT count(*) FROM (t".to_string() + &" CROSS JOIN t".repeat(n) + ")",
        format!(
            "EXPLAIN {}",
            count(chain(n, " AND ", |i| format!("id <> {i}")))
        ),
    ];
    // A CASE is seen to be a condition once it is planned, not by its text.
    let cases = [
        count(rules(n, "THEN false", "ELSE true END")),
        count(rules(n, "THEN 'a'", "ELSE 'b' END = 'a'")),
        count(rules(n, "THEN 1", "END IN (2)")),
        count(rules(
            n,
            "THEN DATE '2024-05-06'",
            "END <> DATE '2024-05-07'",
        )),
        // Half of these give what the others do, but not as it is written.
        count(format!(
            "CASE {} ELSE 0 END = 1",
            chain(n, " ", |i| format!(
                "WHEN id = {i} THEN {}",
                ["1", "1 + 0", "'1'::int"][i % 3]
            ))
        )),
        // Of fewer branches, but that many levels with the conditions around it.
        count(format!(
            "{} AND {}",
            rules(1_500, "THEN false", "ELSE true END"),
            chain(1_000, " AND ", |i| format!("id <> {i}"))
        )),
    ];
    for sql in chains.iter().chain(&cases) {
        let said = asked(&t, sql).unwrap_err();
        let start = &sql[..60];
        assert!(
            said.contains("nests more than 2000 levels"),
            "{start}…: {said}"
        );
    }
    // Tables that are made of one another, of fewer levels each than they come to.
    let steps = [
        again("SELECT * FROM t", " PIVOT (max(k) FOR id IN (1))"),
        with(n, |i| format!("SELECT * FROM c{}", i - 1)),
        with(1_900, |i| {
            format!("SELECT id, count(*) k FROM c{} GROUP BY id", i - 1)
        }),
        with(60, |i| {
            let one_of = chain(98, " OR ", |k| format!("(id = {k} AND k <> 5)"));
            format!("SELECT * FROM c{} WHERE {one_of}", i - 1)
        }),
        // By a name of two parts, which the table before has as one.
        format!(
            "WITH \"m.c0\" AS (SELECT id FROM t), {} SELECT count(*) FROM m.c2999",
            chain(2_999, ", ", |i| format!(
                "\"m.c{}\" AS (SELECT id FROM m.c{i})",
                i + 1
            ))
        ),
    ];
    for sql in &steps {
        for said in [
            asked(&t, sql).unwrap_err(),
            ensure_read_only(sql).unwrap_err().to_string(),
        ] {
            let start = &sql[..80];
            assert!(said.contains("5000 levels deep in all"), "{start}…: {said}");
        }
    }
    let nested = |open: &str, inner: &str, close: &str| {
        format!("SELECT {}{inner}{}", open.repeat(n), close.repeat(n))
    };
    let brackets = [
        nested("(", "1", ")"),
        nested("(SELECT ", "1", ")"),
        nested("abs(", "1", ")"),
        nested("[", "1", "]"),
        nested("INTERVAL ", "'1 day'", ""),
        nested("CAST(NULL AS ", "int", ")"),
        format!(
            "SELECT CAST(NULL AS {}int{})",
            "ARRAY<".repeat(n),
            ">".repeat(n)
        ),
        format!(
            "SELECT CAST(NULL AS {}int{})",
            "STRUCT<a ".repeat(n),
            ">".repeat(n)
        ),
        format!(
            "SELECT CAST(NULL AS {}int{})",
            "Nullable(".repeat(n),
            ")".repeat(n)
        ),
        again("SELECT NULL::int", "[]"),
        // What may stand in a type, and looks like the end of one.
        format!(
            "SELECT CAST(NULL AS {}int",
            format!("{}STRUCT<a NUMERIC(1,-1), a ", "ARRAY<".repeat(95)).repeat(200)
        ),
        again("SELECT CAST(NULL AS ", "STRUCT<a SET('x'), and "),
        again("SELECT CAST(NULL AS ", "STRUCT<a m.\"x\", b "),
        format!(
            "SELECT CAST(NULL AS {}int{})",
            "ARRAY<".repeat(60),
            format!(">{}", "[]".repeat(60)).repeat(60)
        ),
        format!(
            "SELECT * FROM t MATCH_RECOGNIZE (PATTERN ({}a{}) DEFINE a AS true)",
            "(".repeat(n),
            ")".repeat(n)
        ),
    ];
    for sql in &brackets {
        let said = asked(&t, sql).unwrap_err();
        let start = &sql[..60];
        assert!(said.contains("more than 100 brackets"), "{start}…: {said}");
    }
    // The parser's own bound, on what it does count.
    let said = asked(&t, &nested("- ", "1", "")).unwrap_err();
    assert!(said.contains("Recursion"), "{said}");
    // What a caller asks before it hands a query on.
    for sql in chains.iter().chain(&brackets) {
        assert!(ensure_read_only(sql).is_err(), "{}…", &sql[..60]);
    }
}

/// Lists that a running query makes a chain of, one level for four: the keys of a sort that keeps the
/// first rows, those of a join, and the bounds of `min` and `max`. And conditions on either side of a
/// join, which can come together.
#[test]
fn a_list_that_nests_as_it_runs_is_bounded_too() {
    let dir = tempfile::tempdir().unwrap();
    let t = table(dir.path());
    let columns = |n: usize| {
        let columns = chain(n, ", ", |i| format!("id c{i}"));
        format!("(SELECT {columns} FROM t)")
    };
    let sorted = |n: usize| {
        let ids = "SELECT max(id) id FROM t GROUP BY id";
        let keys = chain(n, ", ", |i| format!("id > {i}"));
        format!("SELECT id FROM ({ids} UNION ALL {ids}) ORDER BY id DESC, {keys} LIMIT 1")
    };
    let joined = |n: usize| {
        let (columns, keys) = (columns(n), chain(n, ", ", |i| format!("c{i}")));
        format!("SELECT count(*) FROM {columns} a JOIN {columns} b USING ({keys})")
    };
    let largest = |n: usize| {
        let largest = chain(n, ", ", |i| format!("max(c{i})"));
        format!("SELECT {largest} FROM {}", columns(n))
    };
    let conditions = |tables: usize, n: usize| {
        let table = |j: usize| {
            let on = chain(n, " AND ", |i| format!("a{j}.id + b{j}.id > {i} - 9999"));
            format!("(t a{j} JOIN t b{j} ON a{j}.id = b{j}.id AND {on})")
        };
        format!(
            "SELECT count(*) FROM {}",
            chain(tables, " CROSS JOIN ", table)
        )
    };
    for (sql, expected) in [
        (sorted(100), 9),
        (joined(100), 10),
        (largest(300), 9),
        (conditions(2, 50), 100),
    ] {
        assert_eq!(asked(&t, &sql), Ok(expected), "{}…", &sql[..60]);
    }
    for sql in [sorted(21_000), conditions(6, 1_000)] {
        let said = asked(&t, &sql).unwrap_err();
        assert!(
            said.contains("5000 levels deep in all"),
            "{}…: {said}",
            &sql[..60]
        );
    }
}

/// A query can make a type as deep as it likes, by a cast or a list of lists at a time, and
/// whatever reads the rows goes down it: a column's type nests 100 levels at the most.
#[test]
fn a_type_that_nests_too_deep_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let t = table(dir.path());
    let lists = |tables: usize, each: usize| {
        let (open, close) = ("[".repeat(each), "]".repeat(each));
        let list = |i: usize| format!("SELECT {open}id{close} id, k FROM c{}", i - 1);
        with(tables + 1, list).replace("count(*)", "id")
    };
    let named = NamedSource {
        name: "t".to_string(),
        source: Source::detect(&t).unwrap(),
    };
    let ask = |sql: &str| {
        let ctx = RequestContext::detached();
        let rows = DataFusionEngine::default().query(&ctx, sql, std::slice::from_ref(&named));
        rows.map(|rows| rows.num_rows()).map_err(|e| e.to_string())
    };
    assert_eq!(ask(&lists(2, 45)), Ok(10));
    let said = ask(&lists(5, 40)).unwrap_err();
    assert!(said.contains("`id` nests more than 100 levels"), "{said}");
    // It is told before it is planned that so many would take too long to.
    let said = ask(&lists(500, 40)).unwrap_err();
    assert!(said.contains("5000 levels deep in all"), "{said}");

    let cast = |cast: &str, n: usize| {
        let ty = format!("{}Int64{}", "List(".repeat(n), ")".repeat(n));
        format!("SELECT {cast}(NULL, '{ty}') FROM t")
    };
    assert_eq!(ask(&cast("arrow_cast", 40)), Ok(10));
    for name in ["arrow_cast", "ARROW_TRY_CAST", "\"arrow_cast\""] {
        let said = ask(&cast(name, 20_000)).unwrap_err();
        assert!(said.contains("more than 100 brackets"), "{name}: {said}");
    }
    // Text is text where nothing takes it for a type.
    let text = format!("'{}'", "(".repeat(20_000));
    assert_eq!(ask(&format!("SELECT {text} FROM t")), Ok(10));
    let beside = format!("SELECT {text} a, arrow_cast({text}, 'Utf8') b, {text} c FROM t");
    assert_eq!(ask(&beside), Ok(10));
}

/// A file may hold a column that nests deeper than a query may make one, and is read as before.
#[test]
fn a_file_of_a_deep_column_is_read() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("deep.json");
    let deep = format!("{}1{}", "[".repeat(110), "]".repeat(110));
    std::fs::write(&path, format!("[{{\"id\": 7, \"deep\": {deep}}}]")).unwrap();
    let named = NamedSource {
        name: "t".to_string(),
        source: Source::detect(&path).unwrap(),
    };
    let ask = |sql: &str| {
        let ctx = RequestContext::detached();
        let rows = DataFusionEngine::default().query(&ctx, sql, std::slice::from_ref(&named));
        rows.map(|rows| rows.num_rows()).map_err(|e| e.to_string())
    };
    for sql in [
        "SELECT id FROM t",
        "SELECT count(*) FROM t",
        "SELECT * FROM (SELECT deep FROM t)",
    ] {
        assert_eq!(ask(sql), Ok(1), "{sql}");
    }
    let said = ask("SELECT [deep] AS more FROM t").unwrap_err();
    assert!(said.contains("`more` nests more than 100 levels"), "{said}");
}

/// `<` compares far more often than it opens a type, and brackets that close count no more.
#[test]
fn a_long_query_that_does_not_nest_is_not_taken_to() {
    let dir = tempfile::tempdir().unwrap();
    let t = table(dir.path());
    let columns = |one: &str| chain(300, ", ", |i| format!("{one} c{i}"));
    for one in [
        "id < 5",
        "(id + 1) * 2",
        "[id, k][1]",
        "abs(coalesce(id, 1))",
        "id + CASE WHEN id < 5 THEN 1 ELSE 2 END",
        "INTERVAL '1 day'",
        "CAST(id AS bigint) << 2 >> 1",
    ] {
        let sql = format!("SELECT count(*) FROM (SELECT {} FROM t)", columns(one));
        assert_eq!(asked(&t, &sql), Ok(10), "{one}");
    }
    // A column may have the name that a type begins with.
    for one in [
        "array < 5",
        "array < id",
        "CASE WHEN array < id THEN id WHEN array < 3 THEN 1 END",
    ] {
        let of = "(SELECT id, id AS \"array\" FROM t)";
        let sql = format!("SELECT count(*) FROM (SELECT {} FROM {of})", columns(one));
        assert_eq!(asked(&t, &sql), Ok(10), "{one}");
    }
    let sql = format!(
        "SELECT count(*) FROM (SELECT id, id AS \"array\" FROM t) WHERE {}",
        chain(300, " AND ", |_| "array < id + 1".to_string())
    );
    assert_eq!(asked(&t, &sql), Ok(10));
    let name = |name: &str| format!("(SELECT id, id AS \"{name}\" FROM t) s");
    for one in [
        "s.array < s.id OR s.array = s.id",
        "s.struct < s.id OR s.struct = s.id",
    ] {
        let of = name(&one[2..one.find(' ').unwrap()]);
        let sql = format!(
            "SELECT count(*) FROM {of} WHERE {}",
            chain(150, " AND ", |_| format!("({one})"))
        );
        assert_eq!(asked(&t, &sql), Ok(10), "{one}");
        let sql = format!(
            "SELECT count(*) FROM {of} WHERE {}",
            chain(150, " OR ", |_| one.to_string())
        );
        assert_eq!(asked(&t, &sql), Ok(10), "{one}");
    }
    let sides = chain(110, " UNION ALL ", |_| {
        format!("SELECT id FROM {} WHERE array < id + 1", name("array"))
    });
    let sql = format!("SELECT count(*) FROM ({sides})");
    assert_eq!(asked(&t, &sql), Ok(1_100));
    // Tables made of one another, each of so many conditions that all of them come to more than one
    // expression may have.
    let steps = with(24, |i| {
        let one_of = chain(98, " OR ", |k| format!("(id = {k} AND k <> 5)"));
        format!("SELECT * FROM c{} WHERE {one_of}", i - 1)
    });
    assert_eq!(asked(&t, &steps), Ok(10));
}

/// The grid's filters are made one condition each.
#[test]
fn the_grid_takes_as_many_filters_as_a_query_may_nest() {
    let dir = tempfile::tempdir().unwrap();
    let source = Source::detect(table(dir.path())).unwrap();
    let ctx = RequestContext::detached();
    let filtered = |n: usize, sort: bool| {
        let filters = (0..n).map(|i| FilterSpec {
            column: "id".to_string(),
            op: FilterOp::Ne,
            value: (i + 5).to_string(),
        });
        let spec = ScanSpec {
            limit: 100,
            filters: filters.collect(),
            sort: sort.then(|| SortSpec {
                column: "k".to_string(),
                descending: true,
            }),
            ..ScanSpec::default()
        };
        let read = DataFusionEngine::default().scan(&ctx, &source, &spec);
        read.map(|rows| rows.batch.num_rows())
            .map_err(|e| e.to_string())
    };
    for sort in [false, true] {
        assert_eq!(filtered(300, sort), Ok(5));
        let said = filtered(10_000, sort).unwrap_err();
        assert!(said.contains("nests more than 2000 levels"), "{said}");
    }
}
