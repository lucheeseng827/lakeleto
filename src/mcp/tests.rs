//! The MCP server driven in memory: whole sessions through [`serve`], as a client would run them.

use std::io::Cursor;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow_array::{ArrayRef, Float64Array, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use serde_json::{json, Value};

use super::tools::SLEEP;
use super::*;
use crate::engine::registry::EngineRegistry;

/// The limits the tests run with, unless a test says otherwise.
fn limits() -> Limits {
    Limits {
        default_scan: 1_000,
        max_rows: 100,
        max_bytes: 32 * 1024,
        timeout: Duration::from_secs(30),
        timeout_is_a_flag: true,
    }
}

/// A temporary root holding `people.parquet` (300 rows: `id`, `name`, `score`, with `score` null
/// on every tenth row) and `people.csv` (the same 300 rows).
struct Fixture {
    _dir: tempfile::TempDir,
    root: PathBuf,
}

/// Write the fixture's two tables into a fresh temporary root.
fn fixture() -> Fixture {
    let dir = tempfile::tempdir().unwrap();
    let root = std::fs::canonicalize(dir.path()).unwrap();
    let ids: Vec<i64> = (0..300).collect();
    let names: Vec<String> = ids.iter().map(|i| format!("person-{i:03}")).collect();
    let scores: Vec<Option<f64>> = ids
        .iter()
        .map(|i| (i % 10 != 0).then_some(*i as f64 / 2.0))
        .collect();
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8, false),
        Field::new("score", DataType::Float64, true),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from(ids.clone())) as ArrayRef,
            Arc::new(StringArray::from(names.clone())) as ArrayRef,
            Arc::new(Float64Array::from(scores.clone())) as ArrayRef,
        ],
    )
    .unwrap();
    let file = std::fs::File::create(root.join("people.parquet")).unwrap();
    let mut writer = parquet::arrow::ArrowWriter::try_new(file, schema, None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    let mut csv = String::from("id,name,score\n");
    for i in 0..300 {
        let score = scores[i].map(|s| s.to_string()).unwrap_or_default();
        csv.push_str(&format!("{},{},{}\n", ids[i], names[i], score));
    }
    std::fs::write(root.join("people.csv"), csv).unwrap();
    Fixture { _dir: dir, root }
}

/// This build's engines, confined to `root` if given.
fn tools(root: Option<&Path>, limits: Limits) -> Tools {
    Tools::new(EngineRegistry::local(), root.map(Path::to_path_buf), limits)
}

/// Run a session that sends `lines`, then closes its end; return every message the server wrote.
fn session_raw(tools: Tools, lines: &[String]) -> Vec<Value> {
    let input: String = lines.iter().map(|l| format!("{l}\n")).collect();
    let mut out = Vec::new();
    serve(Cursor::new(input.into_bytes()), &mut out, tools).unwrap();
    String::from_utf8(out)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).expect("every line the server writes is JSON"))
        .collect()
}

/// [`session_raw`] with JSON messages rather than raw lines.
fn session(tools: Tools, messages: &[Value]) -> Vec<Value> {
    let lines: Vec<String> = messages.iter().map(Value::to_string).collect();
    session_raw(tools, &lines)
}

/// A JSON-RPC request.
fn request(id: i64, method: &str, params: Value) -> Value {
    json!({ "jsonrpc": "2.0", "id": id, "method": method, "params": params })
}

/// A `tools/call` request for tool `name`.
fn call(id: i64, name: &str, args: Value) -> Value {
    request(id, "tools/call", json!({ "name": name, "arguments": args }))
}

/// The reply to request `id`, which must be there.
fn reply(messages: &[Value], id: i64) -> &Value {
    messages
        .iter()
        .find(|m| m["id"] == json!(id))
        .unwrap_or_else(|| panic!("no reply to request {id} in {messages:?}"))
}

/// A tool call's result: whether it is an error, and its text parsed as JSON.
fn outcome(messages: &[Value], id: i64) -> (bool, Value) {
    let result = &reply(messages, id)["result"];
    let text = result["content"][0]["text"].as_str().expect("text content");
    (
        result["isError"].as_bool().unwrap(),
        serde_json::from_str(text).expect("the text is JSON"),
    )
}

/// Call one tool in a fresh session and return its outcome.
fn one_call(tools: Tools, name: &str, args: Value) -> (bool, Value) {
    let messages = session(tools, &[call(1, name, args)]);
    outcome(&messages, 1)
}

// ---- the lifecycle ---------------------------------------------------------------------------

#[test]
fn initialize_agrees_on_the_clients_revision_or_offers_the_newest() {
    for (asked, agreed) in [
        (json!("2025-11-25"), "2025-11-25"),
        (json!("2025-06-18"), "2025-06-18"),
        (json!("2025-03-26"), "2025-03-26"),
        (json!("2024-11-05"), "2024-11-05"),
        (json!("2026-07-28"), "2025-11-25"),
        (json!("1.0"), "2025-11-25"),
        (Value::Null, "2025-11-25"),
    ] {
        let messages = session(
            tools(None, limits()),
            &[request(
                1,
                "initialize",
                json!({ "protocolVersion": asked }),
            )],
        );
        let result = &reply(&messages, 1)["result"];
        assert_eq!(
            result["protocolVersion"],
            json!(agreed),
            "asked for {asked}"
        );
        assert_eq!(result["serverInfo"]["name"], json!("lakeleto"));
        assert_eq!(result["capabilities"]["tools"]["listChanged"], json!(false));
        assert!(result["instructions"]
            .as_str()
            .unwrap()
            .contains("describe"));
    }
}

#[test]
fn a_later_revisions_discovery_probe_gets_method_not_found_so_the_client_falls_back() {
    // A 2026-07-28 client asks `server/discover` first. Any error but its two modern rejection
    // codes marks a server of an earlier revision, and the client falls back to `initialize`.
    let messages = session(
        tools(None, limits()),
        &[request(1, "server/discover", json!({}))],
    );
    assert_eq!(
        reply(&messages, 1)["error"]["code"],
        json!(METHOD_NOT_FOUND)
    );
}

#[test]
fn ping_is_answered_and_notifications_are_not() {
    let messages = session(
        tools(None, limits()),
        &[
            json!({ "jsonrpc": "2.0", "method": "notifications/initialized" }),
            json!({ "jsonrpc": "2.0", "method": "notifications/cancelled",
                    "params": { "requestId": 99 } }),
            // A response to a request of the server's (it sends none) is not answered either.
            json!({ "jsonrpc": "2.0", "id": 5, "result": {} }),
            request(1, "ping", json!({})),
        ],
    );
    assert_eq!(messages.len(), 1, "{messages:?}");
    assert_eq!(reply(&messages, 1)["result"], json!({}));
}

#[test]
fn malformed_messages_get_json_rpc_errors() {
    let lines = [
        "this is not json".to_string(),
        json!([request(1, "ping", json!({}))]).to_string(),
        "42".to_string(),
        json!({ "jsonrpc": "1.0", "id": 2, "method": "ping" }).to_string(),
        json!({ "jsonrpc": "2.0", "id": null, "method": "ping" }).to_string(),
        json!({ "jsonrpc": "2.0", "id": 3 }).to_string(),
        String::new(),
    ];
    let messages = session_raw(tools(None, limits()), &lines);
    let codes: Vec<(Value, Value)> = messages
        .iter()
        .map(|m| (m["id"].clone(), m["error"]["code"].clone()))
        .collect();
    assert_eq!(
        codes,
        vec![
            (Value::Null, json!(PARSE_ERROR)),
            (Value::Null, json!(INVALID_REQUEST)),
            (Value::Null, json!(INVALID_REQUEST)),
            (json!(2), json!(INVALID_REQUEST)),
            (Value::Null, json!(INVALID_REQUEST)),
            (json!(3), json!(INVALID_REQUEST)),
        ],
        "a blank line gets no reply; every other line one error"
    );
}

#[test]
fn a_malformed_tool_call_is_a_protocol_error() {
    let messages = session(
        tools(None, limits()),
        &[
            request(1, "tools/call", json!({ "arguments": {} })),
            call(2, "drop_table", json!({})),
            request(3, "tools/call", json!({ "name": "list", "arguments": [1] })),
        ],
    );
    for id in 1..=3 {
        assert_eq!(reply(&messages, id)["error"]["code"], json!(INVALID_PARAMS));
    }
}

#[test]
fn tools_list_offers_what_this_build_and_root_can_run() {
    let names = |root: Option<&Path>| -> Vec<String> {
        let messages = session(
            tools(root, limits()),
            &[request(1, "tools/list", json!({}))],
        );
        let tools = reply(&messages, 1)["result"]["tools"]
            .as_array()
            .unwrap()
            .clone();
        for tool in &tools {
            assert_eq!(tool["inputSchema"]["type"], json!("object"));
            assert_eq!(tool["annotations"]["readOnlyHint"], json!(true));
        }
        tools
            .iter()
            .map(|t| t["name"].as_str().unwrap().to_string())
            .collect()
    };
    let f = fixture();
    let open = names(None);
    let confined = names(Some(&f.root));
    for core in ["list", "describe", "preview", "profile"] {
        assert!(open.contains(&core.to_string()) && confined.contains(&core.to_string()));
    }
    // SQL runs on the SQL engine over files, or on a database's own engine over its tables.
    let queryable = cfg!(any(
        feature = "sql",
        feature = "sqlite",
        feature = "postgres",
        feature = "mysql"
    ));
    assert_eq!(open.contains(&"query".to_string()), queryable);
    // A database computes its own checksum, so its engine alone does not bring the tool.
    for names in [&open, &confined] {
        let offered = names.contains(&"checksum".to_string());
        assert_eq!(offered, cfg!(feature = "sql"));
    }
    assert_eq!(
        open.contains(&"catalog_ls".to_string()),
        cfg!(feature = "catalog")
    );
    // A root refuses every catalog reference, so the catalog tool isn't offered under one.
    assert!(!confined.contains(&"catalog_ls".to_string()));
    // The tests' own tool is callable, never listed.
    assert!(!open.contains(&SLEEP.to_string()));
}

// ---- the tools -------------------------------------------------------------------------------

#[test]
fn describe_answers_from_a_parquet_footer_without_reading_rows() {
    let f = fixture();
    let (is_error, out) = one_call(
        tools(Some(&f.root), limits()),
        "describe",
        json!({ "path": "people.parquet" }),
    );
    assert!(!is_error, "{out}");
    assert_eq!(out["format"], json!("parquet"));
    assert_eq!(out["row_count"], json!(300));
    assert!(out["size_bytes"].as_u64().unwrap() > 0);
    assert!(out["statistics"].as_str().unwrap().contains("footer"));
    let columns = out["columns"].as_array().unwrap();
    assert_eq!(columns.len(), 3);
    assert_eq!(
        columns[0],
        json!({ "name": "id", "data_type": "Int64", "nullable": false,
                "null_count": 0, "min": "0", "max": "299" })
    );
    assert_eq!(columns[2]["null_count"], json!(30));
    assert_eq!(columns[2]["max"], json!("149.5"));
}

#[test]
fn describe_a_csv_infers_its_types_and_says_it_stores_no_statistics() {
    let f = fixture();
    let (is_error, out) = one_call(
        tools(Some(&f.root), limits()),
        "describe",
        json!({ "path": "people.csv" }),
    );
    assert!(!is_error, "{out}");
    assert_eq!(out["format"], json!("csv"));
    assert_eq!(out["row_count"], Value::Null);
    assert!(out["statistics"]
        .as_str()
        .unwrap()
        .contains("profile scans rows"));
    let columns = out["columns"].as_array().unwrap();
    assert_eq!(columns[0]["data_type"], json!("Int64"));
    assert!(columns.iter().all(|c| c.get("min").is_none()));
}

#[test]
fn preview_returns_rows_as_arrays_in_column_order() {
    let f = fixture();
    let (is_error, out) = one_call(
        tools(Some(&f.root), limits()),
        "preview",
        json!({ "path": "people.parquet", "rows": 3, "offset": 10 }),
    );
    assert!(!is_error, "{out}");
    assert_eq!(out["offset"], json!(10));
    assert_eq!(out["row_count"], json!(300));
    assert_eq!(
        out["columns"],
        json!([{ "name": "id", "data_type": "Int64" }, { "name": "name", "data_type": "Utf8" },
               { "name": "score", "data_type": "Float64" }])
    );
    // A null cell is a null in its place, not a missing key.
    assert_eq!(
        out["rows"],
        json!([
            [10, "person-010", null],
            [11, "person-011", 5.5],
            [12, "person-012", 6.0]
        ])
    );
    assert_eq!(out["truncated"], json!(true));
    assert!(out["note"].as_str().unwrap().contains("offset"));
}

#[test]
fn preview_of_the_last_rows_is_not_truncated_and_can_pick_columns() {
    let f = fixture();
    let (is_error, out) = one_call(
        tools(Some(&f.root), limits()),
        "preview",
        json!({ "path": "people.csv", "rows": "5", "offset": 298, "columns": ["name"] }),
    );
    assert!(!is_error, "{out}");
    assert_eq!(out["rows"], json!([["person-298"], ["person-299"]]));
    assert!(out.get("truncated").is_none(), "{out}");
}

#[test]
fn rows_are_capped_by_count_and_by_bytes() {
    let f = fixture();
    // `--max-rows` caps what a call may ask for.
    let few = Limits {
        max_rows: 4,
        ..limits()
    };
    let (_, out) = one_call(
        tools(Some(&f.root), few),
        "preview",
        json!({ "path": "people.csv", "rows": 1000 }),
    );
    assert_eq!(out["rows"].as_array().unwrap().len(), 4);
    assert_eq!(out["truncated"], json!(true));
    // `--max-bytes` cuts the rows that don't fit, and the result says how many it left out.
    let small = Limits {
        max_bytes: 1024,
        ..limits()
    };
    let messages = session(
        tools(Some(&f.root), small),
        &[call(
            1,
            "preview",
            json!({ "path": "people.csv", "rows": 100 }),
        )],
    );
    let text = reply(&messages, 1)["result"]["content"][0]["text"]
        .as_str()
        .unwrap();
    assert!(text.len() <= 1024, "{} bytes", text.len());
    let (is_error, out) = outcome(&messages, 1);
    assert!(!is_error);
    let kept = out["rows"].as_array().unwrap().len();
    assert!(kept > 0 && kept < 100, "{kept} rows kept");
    assert_eq!(out["truncated"], json!(true));
    let note = out["note"].as_str().unwrap();
    assert!(
        note.starts_with(&format!("{} more rows", 100 - kept)),
        "{note}"
    );
}

#[test]
fn a_result_is_never_sent_over_the_byte_cap_even_when_its_columns_alone_would_be() {
    // Three hundred long column names: their header alone is about 20 KB.
    let dir = tempfile::tempdir().unwrap();
    let root = std::fs::canonicalize(dir.path()).unwrap();
    let names: Vec<String> = (0..300)
        .map(|i| format!("measurement_with_a_rather_long_name_{i:03}"))
        .collect();
    let mut csv = names.join(",");
    csv.push('\n');
    for r in 0..3 {
        let cells: Vec<String> = (0..300).map(|c| (r * 300 + c).to_string()).collect();
        csv.push_str(&cells.join(","));
        csv.push('\n');
    }
    std::fs::write(root.join("wide.csv"), csv).unwrap();
    let small = Limits {
        max_bytes: 4096,
        ..limits()
    };
    // `preview` can't fit its columns, let alone a row: refused, not sent over the cap.
    let (is_error, out) = one_call(
        tools(Some(&root), small.clone()),
        "preview",
        json!({ "path": "wide.csv" }),
    );
    assert!(is_error, "{out}");
    assert_eq!(out["error"], json!("too_large"));
    assert!(out["message"].as_str().unwrap().contains("fewer columns"));
    // Asked for fewer columns, it fits.
    let (is_error, out) = one_call(
        tools(Some(&root), small.clone()),
        "preview",
        json!({ "path": "wide.csv", "columns": [names[0], names[299]] }),
    );
    assert!(!is_error, "{out}");
    assert_eq!(out["rows"], json!([[0, 299], [300, 599], [600, 899]]));
    // `describe` cuts its columns to the cap instead, and says so.
    let messages = session(
        tools(Some(&root), small),
        &[call(1, "describe", json!({ "path": "wide.csv" }))],
    );
    let text = reply(&messages, 1)["result"]["content"][0]["text"]
        .as_str()
        .unwrap();
    assert!(text.len() <= 4096, "{} bytes", text.len());
    let (is_error, out) = outcome(&messages, 1);
    assert!(!is_error);
    assert_eq!(out["truncated"], json!(true));
}

#[test]
fn profile_scans_and_scan_zero_reads_the_footer() {
    let f = fixture();
    let (is_error, out) = one_call(
        tools(Some(&f.root), limits()),
        "profile",
        json!({ "path": "people.csv", "scan": 50 }),
    );
    assert!(!is_error, "{out}");
    assert_eq!(out["scanned_rows"], json!(50));
    assert_eq!(out["columns"][0]["name"], json!("id"));
    // A distribution is the web app's and `profile -o json`'s, not the agent's: none here.
    for column in out["columns"].as_array().unwrap() {
        assert!(column.get("histogram").is_none(), "{column}");
        assert!(column.get("top_values").is_none(), "{column}");
    }
    let (_, out) = one_call(
        tools(Some(&f.root), limits()),
        "profile",
        json!({ "path": "people.parquet", "scan": 0 }),
    );
    assert_eq!(out["scanned_rows"], json!(0));
    assert_eq!(out["row_count"], json!(300));
}

#[test]
fn list_shows_the_roots_tables_without_empty_fields() {
    let f = fixture();
    std::fs::create_dir(f.root.join("archive")).unwrap();
    std::fs::write(f.root.join("notes.txt"), "not a table").unwrap();
    let (is_error, out) = one_call(tools(Some(&f.root), limits()), "list", json!({}));
    assert!(!is_error, "{out}");
    let names: Vec<&str> = out["entries"]
        .as_array()
        .unwrap()
        .iter()
        .map(|e| e["name"].as_str().unwrap())
        .collect();
    assert_eq!(names, ["archive", "people.csv", "people.parquet"]);
    let archive = &out["entries"][0];
    assert_eq!(archive["kind"], json!("dir"));
    assert!(archive.get("size").is_none() && archive.get("format").is_none());
}

/// Under a root, `list` names the folder, its parent and each entry from the root, as an agent
/// names a path back, whether the folder was asked for relative or absolute; the root's own
/// listing has no parent, and nothing listed says where the root is.
#[test]
fn list_names_paths_from_the_root() {
    let f = fixture();
    std::fs::create_dir(f.root.join("archive")).unwrap();
    std::fs::write(f.root.join("archive/old.csv"), "a\n1\n").unwrap();
    let shown = f.root.display().to_string();
    let call = |args| one_call(tools(Some(&f.root), limits()), "list", args);
    let paths = |out: &Value| -> Vec<String> {
        out["entries"]
            .as_array()
            .unwrap()
            .iter()
            .map(|e| e["path"].as_str().unwrap().to_string())
            .collect()
    };
    let (is_error, top) = call(json!({}));
    assert!(!is_error, "{top}");
    assert_eq!(top["dir"], json!("."));
    assert!(top.get("parent").is_none(), "{top}");
    assert_eq!(paths(&top), ["archive", "people.csv", "people.parquet"]);
    for asked in ["archive".to_string(), format!("{shown}/archive")] {
        let (is_error, sub) = call(json!({ "path": asked }));
        assert!(!is_error, "{sub}");
        assert_eq!(sub["dir"], json!("archive"), "{asked}");
        assert_eq!(sub["parent"], json!("."), "{asked}");
        assert_eq!(paths(&sub), ["archive/old.csv"], "{asked}");
        assert!(!sub.to_string().contains(&shown), "{asked}: {sub}");
    }
}

#[test]
fn refusals_say_what_kind_they_are() {
    let f = fixture();
    let outside = tempfile::tempdir().unwrap();
    let elsewhere = outside.path().join("secret.csv");
    std::fs::write(&elsewhere, "a\n1\n").unwrap();
    let cases = [
        ("describe", json!({ "path": elsewhere }), "forbidden"),
        (
            "describe",
            json!({ "path": "/etc/passwd", "format": "csv" }),
            "forbidden",
        ),
        ("list", json!({ "path": outside.path() }), "forbidden"),
        (
            "preview",
            json!({ "path": "s3://bucket/t.parquet" }),
            "forbidden",
        ),
        (
            "describe",
            json!({ "path": "missing.parquet" }),
            "not_found",
        ),
        ("describe", json!({}), "invalid_arguments"),
        ("describe", json!({ "path": 7 }), "invalid_arguments"),
        (
            "preview",
            json!({ "path": "people.csv", "rows": -1 }),
            "invalid_arguments",
        ),
        (
            "preview",
            json!({ "path": "people.csv", "columns": "id" }),
            "invalid_arguments",
        ),
    ];
    for (tool, args, kind) in cases {
        let (is_error, out) = one_call(tools(Some(&f.root), limits()), tool, args.clone());
        assert!(is_error, "{tool} {args} was not refused: {out}");
        assert_eq!(out["error"], json!(kind), "{tool} {args}: {out}");
        assert!(out["message"].as_str().is_some_and(|m| !m.is_empty()));
    }
}

#[test]
fn a_deadline_the_engine_notices_is_a_deadline_refusal() {
    let f = fixture();
    let now = Limits {
        timeout: Duration::ZERO,
        ..limits()
    };
    let (is_error, out) = one_call(
        tools(Some(&f.root), now),
        "describe",
        json!({ "path": "people.parquet" }),
    );
    assert!(is_error);
    assert_eq!(out["error"], json!("deadline"));
}

#[cfg(feature = "sql")]
#[test]
fn query_runs_read_only_sql_over_the_tables_it_names() {
    let f = fixture();
    let (is_error, out) = one_call(
        tools(Some(&f.root), limits()),
        "query",
        json!({ "sql": "SELECT count(*) AS n, max(score) AS top FROM t WHERE score IS NOT NULL",
                "path": "people.parquet" }),
    );
    assert!(!is_error, "{out}");
    assert_eq!(out["rows"], json!([[270, 149.5]]));
    let (is_error, out) = one_call(
        tools(Some(&f.root), limits()),
        "query",
        json!({ "sql": "SELECT a.id FROM a JOIN b ON a.id = b.id ORDER BY a.id LIMIT 2",
                "tables": [{ "name": "a", "path": "people.csv" },
                           { "name": "b", "path": "people.parquet" }] }),
    );
    assert!(!is_error, "{out}");
    assert_eq!(out["rows"], json!([[0], [1]]));
    // One row past `rows` is what tells a cut result from a complete one.
    let (_, out) = one_call(
        tools(Some(&f.root), limits()),
        "query",
        json!({ "sql": "SELECT id FROM t", "path": "people.csv", "rows": 2 }),
    );
    assert_eq!(out["rows"], json!([[0], [1]]));
    assert_eq!(out["truncated"], json!(true));
    for (sql, kind) in [
        ("DROP TABLE t", "query"),
        ("SELECT 1; DELETE FROM t", "query"),
        ("INSERT INTO t VALUES (1, 'x', 1.0)", "query"),
    ] {
        let (is_error, out) = one_call(
            tools(Some(&f.root), limits()),
            "query",
            json!({ "sql": sql, "path": "people.csv" }),
        );
        assert!(is_error, "{sql}");
        assert_eq!(out["error"], json!(kind), "{sql}: {out}");
    }
    let (is_error, out) = one_call(
        tools(Some(&f.root), limits()),
        "query",
        json!({ "sql": "SELECT 1" }),
    );
    assert!(is_error);
    assert_eq!(out["error"], json!("invalid_arguments"));
}

/// `checksum` of `people.parquet` against `against`, which holds `text`, with `more` arguments.
#[cfg(feature = "sql")]
fn against(f: &Fixture, text: &str, more: Value) -> (bool, Value) {
    std::fs::write(f.root.join("other.csv"), text).unwrap();
    let mut args = json!({ "path": "people.parquet", "against": "other.csv" });
    for (key, value) in more.as_object().unwrap() {
        args[key] = value.clone();
    }
    one_call(tools(Some(&f.root), limits()), "checksum", args)
}

#[cfg(feature = "sql")]
#[test]
fn checksum_says_whether_two_tables_hold_the_same_rows() {
    let f = fixture();
    let csv = std::fs::read_to_string(f.root.join("people.csv")).unwrap();
    // The same rows in another format, the last of them first.
    let mut lines: Vec<&str> = csv.lines().collect();
    lines[1..].reverse();
    let (is_error, out) = against(&f, &lines.join("\n"), json!({}));
    assert!(!is_error, "{out}");
    assert_eq!(out["same"], json!(true), "{out}");
    assert_eq!(out["row_count"], json!(300));
    assert_eq!(out["against"]["row_count"], json!(300));
    assert_eq!(out["against"]["sum"], out["sum"]);
    assert_eq!(out["columns"][0]["name"], json!("id"));
    assert!(out.get("only_in_path").is_none(), "{out}");

    // One value, one row less, and one row twice.
    let one_row = "7,person-007,3.5\n";
    for (other, rows) in [
        (csv.replace(one_row, "7,person-007,3.6\n"), 300),
        (csv.replace(one_row, ""), 299),
        (format!("{csv}{one_row}"), 301),
    ] {
        assert_ne!(other, csv);
        let (is_error, out) = against(&f, &other, json!({}));
        assert!(!is_error, "{out}");
        assert_eq!(out["same"], json!(false), "{out}");
        assert_eq!(out["against"]["row_count"], json!(rows));
    }
    // The value is of a column that is left out.
    let other = csv.replace(one_row, "7,person-007,3.6\n");
    let (_, out) = against(&f, &other, json!({ "columns": ["id", "name"] }));
    assert_eq!(out["same"], json!(true), "{out}");

    // A format its name does not say, and records inside a document, are of that side alone.
    std::fs::write(f.root.join("export"), &csv).unwrap();
    let rows: Vec<Value> = csv.lines().skip(1).map(|l| l.split(',').collect()).map(|c: Vec<&str>| {
        json!({ "id": c[0].parse::<i64>().unwrap(), "name": c[1], "score": c[2].parse::<f64>().ok() })
    }).collect();
    let document = json!({ "others": [{ "id": 1 }], "data": rows }).to_string();
    std::fs::write(f.root.join("document.json"), document).unwrap();
    for (other, how, value) in [
        ("export", "against_format", "csv"),
        ("document.json", "against_json_path", "data"),
    ] {
        let mut args = json!({ "path": "people.parquet", "against": other });
        args[how] = json!(value);
        let (is_error, out) = one_call(tools(Some(&f.root), limits()), "checksum", args);
        assert!(!is_error, "{out}");
        assert_eq!(out["same"], json!(true), "{out}");
    }

    // What says how to read `against` says nothing without it.
    let args = json!({ "path": "people.parquet", "against_format": "csv" });
    let (is_error, out) = one_call(tools(Some(&f.root), limits()), "checksum", args);
    assert!(is_error, "{out}");
    assert_eq!(out["error"], json!("invalid_arguments"));

    // Alone, it is the command's number.
    let (is_error, out) = one_call(
        tools(Some(&f.root), limits()),
        "checksum",
        json!({ "path": "people.parquet" }),
    );
    assert!(!is_error, "{out}");
    let ctx = crate::context::RequestContext::detached();
    let source = crate::source::Source::detect(f.root.join("people.parquet")).unwrap();
    let report = crate::checksum::checksum(&ctx, &EngineRegistry::local(), &source, &[]).unwrap();
    assert_eq!(out["sum"], json!(report.sum));
    assert!(out.get("same").is_none(), "{out}");
}

/// Two files whose rows differ only past what a CSV's types, or a JSON's, are sampled from.
#[cfg(feature = "sql")]
#[test]
fn checksum_sees_a_value_past_the_rows_that_types_are_sampled_from() {
    let f = fixture();
    let call = |one: (&str, String), other: (&str, String)| {
        std::fs::write(f.root.join(one.0), one.1).unwrap();
        std::fs::write(f.root.join(other.0), other.1).unwrap();
        let args = json!({ "path": one.0, "against": other.0 });
        let (is_error, out) = one_call(tools(Some(&f.root), limits()), "checksum", args);
        assert!(!is_error, "{out}");
        assert_eq!(out["against"]["row_count"], out["row_count"], "{out}");
        out["same"].as_bool().unwrap()
    };
    let rows = |sampled: usize, row: &str, last: &str| -> String {
        std::iter::repeat_n(row, sampled).chain([last]).collect()
    };
    let times = |last: &str| rows(3000, "2026-01-01T00:00:00\n", last);
    for (one, other, same) in [
        (
            "2026-01-02T00:00:00.123\n",
            "2026-01-02T00:00:00.124\n",
            false,
        ),
        ("2026-01-02T00:00:00.123\n", "2026-01-02T00:00:00\n", false),
        (
            "2026-01-02T00:00:00.120\n",
            "2026-01-02T00:00:00.12\n",
            true,
        ),
    ] {
        let csv = |last| format!("at\n{}", times(last));
        assert_eq!(
            call(("a.csv", csv(one)), ("b.csv", csv(other))),
            same,
            "{one}{other}"
        );
        // Split on `;`, it is read by another reader.
        let split = |last: &str| format!("at;n\n{}", times(last).replace('\n', ";1\n"));
        assert_eq!(
            call(("a.csv", split(one)), ("b.csv", split(other))),
            same,
            "{one}{other}"
        );
        assert!(call(("a.csv", split(one)), ("b.csv", split(one))));
    }
    // Empty as far as the sample goes.
    let late = |last: &str| format!("id,note\n{}", rows(3000, "1,\n", last));
    assert!(!call(("a.csv", late("1,x\n")), ("b.csv", late("1,y\n"))));
    assert!(!call(("a.csv", late("1,x\n")), ("b.csv", late("1,\n"))));
    assert!(call(("a.csv", late("1,x\n")), ("b.csv", late("1,x\n"))));
    // A field that no record of the sample has.
    let json = |last: &str| rows(30_000, "{\"id\":1}\n", last);
    let (one, other) = ("{\"id\":1,\"note\":\"x\"}\n", "{\"id\":1,\"note\":\"y\"}\n");
    assert!(!call(("a.ndjson", json(one)), ("b.ndjson", json(other))));
    assert!(!call(
        ("a.ndjson", json(one)),
        ("b.ndjson", json("{\"id\":1}\n"))
    ));
    assert!(call(("a.ndjson", json(one)), ("b.ndjson", json(one))));
    // Several files, which a server with no root may be asked for, are read by DataFusion itself.
    let folder = |name: &str, last: &str| {
        std::fs::create_dir_all(f.root.join(name)).unwrap();
        for part in ["1.csv", "2.csv"] {
            let text = format!("at\n{}", times(last));
            std::fs::write(f.root.join(name).join(part), text).unwrap();
        }
    };
    for (one, other, same) in [("123", "124", false), ("123", "123", true)] {
        folder("one", &format!("2026-01-02T00:00:00.{one}\n"));
        folder("other", &format!("2026-01-02T00:00:00.{other}\n"));
        let all = |name: &str| f.root.join(name).join("*.csv").display().to_string();
        let args = json!({ "path": all("one"), "against": all("other") });
        let (is_error, out) = one_call(tools(None, limits()), "checksum", args);
        assert!(!is_error, "{out}");
        assert_eq!(out["same"], json!(same), "{out}");
    }
}

/// Of a folder of CSV files each is held to the first one's columns, and the types are of all of them.
#[cfg(feature = "sql")]
#[test]
fn checksum_takes_a_folder_of_csv_files_of_one_table() {
    let f = fixture();
    let call = |files: &[&str], one: &str| {
        let at = f.root.join("parts");
        _ = std::fs::remove_dir_all(&at);
        std::fs::create_dir(&at).unwrap();
        for (n, text) in files.iter().enumerate() {
            std::fs::write(at.join(format!("{n}.csv")), text).unwrap();
        }
        std::fs::write(f.root.join("one.csv"), one).unwrap();
        let args = json!({ "path": "parts", "format": "csv", "against": "one.csv" });
        one_call(tools(Some(&f.root), limits()), "checksum", args)
    };
    let time = "2026-01-01T00:00:00";
    for (files, one) in [
        // Whole numbers in one file and others in the next; no value, and then one.
        (
            ["id,v\n1,2\n", "id,v\n3,4.5\n"],
            "id,v\n1,2\n3,4.5\n".to_string(),
        ),
        (
            ["id,v\n1,2.5\n", "id,v\n3,4\n"],
            "id,v\n1,2.5\n3,4\n".into(),
        ),
        (["id,v\n1,\n", "id,v\n3,4.50\n"], "id,v\n1,\n3,4.5\n".into()),
        (["id,v\n1,4.50\n", "id,v\n3,\n"], "id,v\n1,4.5\n3,\n".into()),
        (["id,v\n1,2\n", "id,v\n3,x\n"], "id,v\n1,2\n3,x\n".into()),
        (["id,v\n1,2\n", ""], "id,v\n1,2\n".into()),
        (
            ["id,v\n1,2026-01-01\n", "id,v\n3,2026-01-01T00:00:00.5\n"],
            format!("id,v\n1,{time}\n3,{time}.5\n"),
        ),
        (
            [
                "id,v\n1,2026-01-01T00:00:00.123456\n",
                "id,v\n3,2026-01-01T00:00:00\n",
            ],
            format!("id,v\n1,{time}.123456\n3,{time}\n"),
        ),
    ] {
        let (is_error, out) = call(&files, &one);
        assert!(!is_error, "{files:?}: {out}");
        assert_eq!(out["same"], json!(true), "{files:?}: {out}");
    }
    // A file of more than one part of what a store hands over at once, with times of two precisions.
    let long = |half: &str, before: &str| {
        let times = (0..6_000).map(|n| match n < 4_000 {
            true => format!("{n},{before}\n"),
            false => format!("{n},{time}{half}\n"),
        });
        format!("id,v\n{}", times.collect::<String>())
    };
    for before in [time, "2026-01-01"] {
        let (is_error, out) = call(&[&long(".5", before)], &long(".500", time));
        assert!(!is_error, "{out}");
        assert_eq!(out["same"], json!(true), "{out}");
        let (_, out) = call(&[&long(".5", before)], &long(".501", time));
        assert_eq!(out["same"], json!(false), "{out}");
    }
    for (other, says) in [
        ("v,id\n4,3\n", "column 1 is `id` in 0.csv and `v` in 1.csv"),
        ("id\n3\n", "column 2 is `v` in 0.csv and nothing in 1.csv"),
        (
            "id,v,w\n3,4,5\n",
            "column 3 is nothing in 0.csv and `w` in 1.csv",
        ),
        ("id,V\n3,4\n", "column 2 is `v` in 0.csv and `V` in 1.csv"),
    ] {
        // With the values of the second file under the names of the first.
        let (is_error, out) = call(&["id,v\n1,2\n", other], "id,v\n1,2\n4,3\n");
        assert!(is_error, "{other}: {out}");
        let message = out["message"].as_str().unwrap();
        assert!(message.contains(says), "{message}");
        assert!(!message.contains(&*f.root.to_string_lossy()), "{message}");
    }
}

/// Whole numbers that no `i64` holds, next to each other, in each layout of a JSON file.
#[cfg(feature = "sql")]
#[test]
fn checksum_sees_every_digit_of_a_large_whole_number_in_json() {
    let f = fixture();
    let call = |one: (&str, String), other: (&str, String)| {
        std::fs::write(f.root.join(one.0), one.1).unwrap();
        std::fs::write(f.root.join(other.0), other.1).unwrap();
        let args = json!({ "path": one.0, "against": other.0 });
        one_call(tools(Some(&f.root), limits()), "checksum", args)
    };
    let same = |one: (&str, String), other: (&str, String)| {
        let (is_error, out) = call(one, other);
        assert!(!is_error, "{out}");
        out["same"].as_bool().unwrap()
    };
    let lines = |x: &str| format!("{{\"id\":1,\"x\":{x}}}\n{{\"id\":2,\"x\":5}}\n");
    let array = |x: &str| format!("[{{\"x\":{x},\"id\":1}},{{\"id\":2,\"x\":5}}]");
    let csv = |x: &str| format!("id,x\n1,{x}\n2,5\n");
    for (a, b) in [
        ("9223372036854775808", "9223372036854775809"),
        ("18446744073709551614", "18446744073709551615"),
        ("-9223372036854775809", "-9223372036854775810"),
        ("99999999999999999999999", "99999999999999999999998"),
    ] {
        assert!(!same(("a.ndjson", lines(a)), ("b.ndjson", lines(b))), "{a}");
        assert!(!same(("a.json", array(a)), ("b.ndjson", lines(b))), "{a}");
        assert!(same(("a.json", array(a)), ("b.ndjson", lines(a))), "{a}");
        assert!(same(("a.json", array(a)), ("b.csv", csv(a))), "{a}");
        assert!(!same(("a.json", array(a)), ("b.csv", csv(b))), "{a}");
    }
    // The largest and the smallest that are held are numbers, as they were.
    for x in ["9223372036854775807", "-9223372036854775808"] {
        let (is_error, out) = call(("a.ndjson", lines(x)), ("b.csv", csv(x)));
        assert!(!is_error, "{out}");
        assert_eq!(out["same"], json!(true), "{out}");
        assert_eq!(
            out["columns"][1]["form"], out["columns"][0]["form"],
            "{out}"
        );
    }
    // So is what is no whole number, and digits in a text are none.
    for (a, b) in [
        ("1e30", "1000000000000000000000000000000.0"),
        ("1E+30", "10.0e29"),
    ] {
        let note = |x: &str| {
            let digits = "\\\"99999999999999999999999,";
            lines(x).replace("\"id\":1", &format!("\"id\":1,\"note\":\"{digits}\""))
        };
        assert!(same(("a.ndjson", note(a)), ("b.ndjson", note(b))), "{a}");
    }
    // A document that is one record.
    let one = |x: &str| format!("{{\"id\": 1,\n \"x\": {x}\n}}");
    let (a, b) = ("18446744073709551614", "18446744073709551615");
    assert!(!same(("a.json", one(a)), ("b.json", one(b))));
    assert!(same(("a.json", one(a)), ("b.json", one(a))));
    assert!(same(("a.json", one("1e30")), ("b.json", one("10e29"))));
    let (a, b) = ("99999999999999999999999", "99999999999999999999998");
    assert!(!same(("a.json", one(a)), ("b.json", one(b))));
    assert!(same(("a.json", one(a)), ("b.json", one(a))));
    assert!(same(
        ("a.json", one(a)),
        ("b.ndjson", format!("{{\"x\":{a},\"id\":1}}"))
    ));
    // One that is read from inside a document.
    for (other, is) in [(a, true), (b, false)] {
        for (name, x) in [("a.json", a), ("b.json", other)] {
            let doc = format!("{{\"n\": {b}, \"data\": {}}}", one(x));
            std::fs::write(f.root.join(name), doc).unwrap();
        }
        let args = json!({ "path": "a.json", "against": "b.json", "json_path": "/data", "against_json_path": "/data" });
        let (is_error, out) = one_call(tools(Some(&f.root), limits()), "checksum", args);
        assert!(!is_error, "{out}");
        assert_eq!(out["same"], json!(is), "{out}");
    }
}

/// A long whole number in one field makes no text of the floats of another.
#[cfg(feature = "sql")]
#[test]
fn checksum_takes_a_float_beside_a_long_whole_number_for_a_float() {
    let f = fixture();
    let long = "18446744073709551614";
    let line = |id: &str, x: &str, of: &str| format!("{{\"id\":{id},\"x\":{x},\"of\":{of}}}");
    for (id, of) in [
        (long, "1"),
        ("99999999999999999999", "1"),
        ("1", &format!("[{long}]")),
    ] {
        for (a, b, one) in [("a.ndjson", "b.ndjson", false), ("a.json", "b.json", true)] {
            let text = |x: &str, y: &str| match one {
                true => line(id, x, of),
                false => format!("{}\n{}\n", line(id, "1e20", of), line("2", y, of)),
            };
            std::fs::write(f.root.join(a), text("1e20", "1.0")).unwrap();
            std::fs::write(f.root.join(b), text("10.0E+19", "1")).unwrap();
            let args = json!({ "path": a, "against": b, "columns": ["id", "x"] });
            let (is_error, out) = one_call(tools(Some(&f.root), limits()), "checksum", args);
            assert!(!is_error, "{id} {a}: {out}");
            assert_eq!(out["same"], json!(true), "{id} {a}: {out}");
        }
    }
}

/// So for a format that is read as JSON is: a map with `id`, and in the last one another field.
#[cfg(all(feature = "sql", feature = "msgpack"))]
#[test]
fn checksum_sees_a_field_that_messagepack_has_late() {
    let f = fixture();
    for (name, last) in [("a", "x"), ("b", "y"), ("c", "x")] {
        let mut body = b"\x81\xa2id\x01".repeat(30_000);
        body.extend_from_slice(b"\x82\xa2id\x01\xa4note\xa1");
        body.extend_from_slice(last.as_bytes());
        std::fs::write(f.root.join(format!("{name}.msgpack")), body).unwrap();
    }
    for (other, same) in [("b.msgpack", false), ("c.msgpack", true)] {
        let args = json!({ "path": "a.msgpack", "against": other });
        let (is_error, out) = one_call(tools(Some(&f.root), limits()), "checksum", args);
        assert!(!is_error, "{out}");
        assert_eq!(out["same"], json!(same), "{out}");
        assert_eq!(out["row_count"], json!(30_001), "{out}");
    }
}

/// A column with no value in it has no type in a CSV: it is compared as the other table's is.
#[cfg(feature = "sql")]
#[test]
fn checksum_compares_a_column_with_no_value() {
    let f = fixture();
    let csv = "id,name,score\n1,,\n";
    std::fs::write(f.root.join("empty.csv"), csv).unwrap();
    for (other, same) in [
        ("id,name,score\n1,,\n", true),
        ("id,name,score\n1,,2.5\n", false),
    ] {
        std::fs::write(f.root.join("other.csv"), other).unwrap();
        let args = json!({ "path": "empty.csv", "against": "other.csv" });
        let (is_error, out) = one_call(tools(Some(&f.root), limits()), "checksum", args);
        assert!(!is_error, "{out}");
        assert_eq!(out["same"], json!(same), "{out}");
    }
    let (is_error, out) = against(&f, csv, json!({}));
    assert!(!is_error, "{out}");
    let args = json!({ "path": "empty.csv" });
    let (is_error, out) = one_call(tools(Some(&f.root), limits()), "checksum", args);
    assert!(!is_error, "{out}");
    assert_eq!(out["row_count"], json!(1), "{out}");
}

/// A column that is named in other capitals, and a type with no form that the other table lacks.
#[cfg(feature = "sql")]
#[test]
fn checksum_takes_the_columns_that_both_tables_have() {
    let f = fixture();
    let csv = std::fs::read_to_string(f.root.join("people.csv")).unwrap();
    let capitals = csv.replacen("id,name,score", "ID,Name,SCORE", 1);
    let (is_error, out) = against(&f, &capitals, json!({ "columns": ["iD", "name"] }));
    assert!(!is_error, "{out}");
    assert_eq!(out["same"], json!(true), "{out}");
    assert_eq!(out["columns"].as_array().unwrap().len(), 2, "{out}");
    let (is_error, out) = against(&f, &capitals, json!({ "columns": ["ids"] }));
    assert!(is_error, "{out}");
    let message = out["message"].as_str().unwrap();
    assert!(message.contains("no column is named `ids`"), "{message}");
    let twice = csv.replacen("id,name,score", "ID,Id,score", 1);
    let (is_error, out) = against(&f, &twice, json!({ "columns": ["id"] }));
    assert!(is_error, "{out}");
    let message = out["message"].as_str().unwrap();
    assert!(message.contains("`id` could be `ID` or `Id`"), "{message}");

    let call = |one: &str, other: &str| {
        std::fs::write(f.root.join("one.ndjson"), one).unwrap();
        std::fs::write(f.root.join("other.ndjson"), other).unwrap();
        let args = json!({ "path": "one.ndjson", "against": "other.ndjson" });
        one_call(tools(Some(&f.root), limits()), "checksum", args)
    };
    let (is_error, out) = call("{\"id\":1,\"tags\":[1]}\n", "{\"id\":1}\n");
    assert!(!is_error, "{out}");
    assert_eq!(out["same"], json!(false));
    assert_eq!(out["same_in_shared_columns"], json!(true));
    assert_eq!(out["only_in_path"], json!(["tags"]));
    let (is_error, out) = call("{\"tags\":[1],\"id\":1}\n", "{\"id\":1,\"tags\":[1]}\n");
    assert!(is_error, "{out}");
    let message = out["message"].as_str().unwrap();
    assert!(
        message.contains("`tags`") && !message.contains("`id`"),
        "{message}"
    );
    let (is_error, out) = call("{\"id\":1,\"ID\":2}\n", "{\"id\":1}\n");
    assert!(is_error, "{out}");
    assert!(
        out["message"]
            .as_str()
            .unwrap()
            .contains("two columns are named `id`"),
        "{out}"
    );
}

/// The first table's failure is the answer, not that the second was stopped for it.
#[cfg(feature = "sql")]
#[test]
fn checksum_says_why_one_table_cannot_be_read() {
    let f = fixture();
    let whole = std::fs::read(f.root.join("people.parquet")).unwrap();
    std::fs::write(f.root.join("broken.parquet"), &whole[..whole.len() - 20]).unwrap();
    for (path, against) in [
        ("broken.parquet", "people.csv"),
        ("people.csv", "broken.parquet"),
    ] {
        let args = json!({ "path": path, "against": against });
        let (is_error, out) = one_call(tools(Some(&f.root), limits()), "checksum", args);
        assert!(is_error, "{out}");
        assert_ne!(out["error"], json!("cancelled"), "{out}");
        assert!(out["message"].as_str().unwrap().contains("arquet"), "{out}");
    }
}

/// The room for a result is shared by what is in it, and one that has none says the cap it was given.
#[cfg(feature = "sql")]
#[test]
fn checksum_fits_the_smallest_results_it_may_give() {
    let f = fixture();
    std::fs::write(f.root.join("one.csv"), "id,name\n1,x\n").unwrap();
    std::fs::write(f.root.join("other.csv"), "id,name,landed\n1,x,2\n").unwrap();
    let args = json!({ "path": "one.csv", "against": "other.csv" });
    let mut fitted = false;
    for max_bytes in (300..1500).step_by(25) {
        let limits = Limits {
            max_bytes,
            ..limits()
        };
        let (is_error, out) = one_call(tools(Some(&f.root), limits), "checksum", args.clone());
        if is_error {
            assert!(!fitted, "{max_bytes}: {out}");
            assert_eq!(out["error"], json!("too_large"), "{out}");
            let cap = format!("{max_bytes}-byte cap");
            assert!(out["message"].as_str().unwrap().contains(&cap), "{out}");
        } else {
            fitted = true;
            assert_eq!(out["same"], json!(false), "{out}");
            assert!(out.to_string().len() <= max_bytes, "{max_bytes}: {out}");
        }
    }
    let limits = Limits {
        max_bytes: 1024,
        ..limits()
    };
    let (is_error, out) = one_call(tools(Some(&f.root), limits), "checksum", args);
    assert!(
        !is_error && out["only_in_against"] == json!(["landed"]),
        "{out}"
    );
}

/// Column names that would not all fit are cut, wherever they are, and said to be.
#[cfg(feature = "sql")]
#[test]
fn checksum_cuts_a_long_list_of_columns() {
    let f = fixture();
    let wide = |of: &str| {
        let names: Vec<String> = (0..2000).map(|n| format!("{of}_{n:04}")).collect();
        format!("id,{}\n1{}\n", names.join(","), ",2".repeat(2000))
    };
    std::fs::write(f.root.join("one.csv"), wide("left")).unwrap();
    std::fs::write(f.root.join("other.csv"), wide("right")).unwrap();
    let limits = limits();
    let max = limits.max_bytes;
    let args = json!({ "path": "one.csv", "against": "other.csv" });
    let (is_error, out) = one_call(tools(Some(&f.root), limits), "checksum", args);
    assert!(!is_error, "{out}");
    assert!(out.to_string().len() <= max, "{}", out.to_string().len());
    assert_eq!(out["same_in_shared_columns"], json!(true));
    assert_eq!(out["columns"][0]["name"], json!("id"));
    let kept = |list: &str| out[list].as_array().unwrap().len();
    assert!(kept("only_in_path") > 0 && kept("only_in_against") > 0);
    let left_out = 4000 - kept("only_in_path") - kept("only_in_against");
    let note = out["note"].as_str().unwrap();
    assert!(
        note.starts_with(&format!("{left_out} more columns")),
        "{note}"
    );
}

/// A server that has its tables on another one's machine does not read them here, and one that
/// caps a query's rows would give the checksum of some of them.
#[cfg(feature = "sql")]
#[test]
fn checksum_is_not_offered_of_tables_that_another_server_reads() {
    use crate::engine::remote::RemoteEngine;
    let remote: Arc<dyn crate::engine::Engine> =
        Arc::new(RemoteEngine::new("http://127.0.0.1:9".to_string(), None));
    let engines = EngineRegistry::new(remote.clone()).with_sql(remote);
    assert!(engines.has_sql() && !engines.has_sql_here());
    let ctx = crate::context::RequestContext::detached();
    let source = crate::source::Source::with_format("t.csv", crate::source::Format::Csv);
    let refused = crate::checksum::checksum(&ctx, &engines, &source, &[]).unwrap_err();
    assert!(refused.to_string().contains("read every row"), "{refused}");
}

#[cfg(feature = "sql")]
#[test]
fn checksum_never_says_same_of_tables_with_other_columns() {
    let f = fixture();
    let csv = std::fs::read_to_string(f.root.join("people.csv")).unwrap();
    // Names in capitals are the same names; a column more is not the same table.
    let with = |last: &str| -> String {
        let rows = csv.lines().skip(1).map(|l| format!("{l},{last}\n"));
        std::iter::once("ID,Name,SCORE,landed\n".to_string())
            .chain(rows)
            .collect()
    };
    let (is_error, out) = against(&f, &with("x"), json!({}));
    assert!(!is_error, "{out}");
    assert_eq!(out["same"], json!(false), "{out}");
    assert_eq!(out["same_in_shared_columns"], json!(true));
    assert_eq!(out["only_in_path"], json!([]));
    assert_eq!(out["only_in_against"], json!(["landed"]));
    let (_, out) = one_call(
        tools(Some(&f.root), limits()),
        "checksum",
        json!({ "path": "other.csv", "against": "people.parquet" }),
    );
    assert_eq!(out["same"], json!(false), "{out}");
    assert_eq!(out["only_in_path"], json!(["landed"]));

    // A column that is text in one of them has no form in common with a number.
    let words = csv.replace("\n7,", "\nseven,");
    let (is_error, out) = against(&f, &words, json!({}));
    assert!(is_error, "{out}");
    let message = out["message"].as_str().unwrap();
    assert!(message.contains("`id` (Int64 and Utf8"), "{message}");
    assert!(message.contains("`columns` digests"), "{message}");

    let (is_error, out) = against(&f, "a,b\n1,2\n", json!({}));
    assert!(is_error, "{out}");
    // Nor does either path lead out of the root.
    let (is_error, out) = one_call(
        tools(Some(&f.root), limits()),
        "checksum",
        json!({ "path": "people.csv", "against": "/etc/hosts", "against_format": "csv" }),
    );
    assert!(is_error);
    assert_eq!(out["error"], json!("forbidden"));
}

#[cfg(feature = "sql")]
#[test]
fn checksum_compares_a_decimal_with_a_float() {
    use arrow_array::Decimal128Array;
    let f = fixture();
    let amounts = Decimal128Array::from(vec![Some(1050), None, Some(-225)])
        .with_precision_and_scale(9, 2)
        .unwrap();
    let batch = RecordBatch::try_from_iter([("amount", Arc::new(amounts) as ArrayRef)]).unwrap();
    let file = std::fs::File::create(f.root.join("people.parquet")).unwrap();
    let mut writer = parquet::arrow::ArrowWriter::try_new(file, batch.schema(), None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    // By itself each is written in its own type's form, and gives another sum.
    let (_, out) = against(&f, "amount\n10.5\n\"\"\n-2.25\n", json!({}));
    assert_eq!(out["same"], json!(true), "{out}");
    assert_eq!(out["columns"][0]["form"], json!("rounded to 6 place(s)"));
    let (_, out) = against(&f, "amount\n10.5\n\"\"\n-2.26\n", json!({}));
    assert_eq!(out["same"], json!(false), "{out}");
}

#[cfg(feature = "sqlite")]
#[test]
fn a_databases_sql_runs_on_the_database_and_its_tables_are_listed() {
    // An empty file is a valid SQLite database, and a recursive CTE makes rows without a table, so
    // no fixture has to be written through a pool that opens the file read-only.
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("empty.db");
    std::fs::File::create(&db).unwrap();
    let uri = format!("sqlite://{}", db.display());
    let numbers = "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 1000) \
                   SELECT i FROM n";
    let (is_error, out) = one_call(
        tools(None, limits()),
        "query",
        json!({ "sql": numbers, "path": uri, "rows": 3 }),
    );
    assert!(!is_error, "{out}");
    // A CTE's column has no declared type, which the database engine reads as text.
    assert_eq!(out["rows"], json!([["1"], ["2"], ["3"]]));
    assert_eq!(out["truncated"], json!(true));
    let (is_error, out) = one_call(
        tools(None, limits()),
        "query",
        json!({ "sql": "DELETE FROM n", "path": uri }),
    );
    assert!(is_error);
    assert_eq!(out["error"], json!("query"));
    let (is_error, out) = one_call(tools(None, limits()), "list", json!({ "path": uri }));
    assert!(!is_error, "{out}");
    assert_eq!(out["entries"], json!([]));
    // A root is local files only.
    let f = fixture();
    let (is_error, out) = one_call(
        tools(Some(&f.root), limits()),
        "list",
        json!({ "path": uri }),
    );
    assert!(is_error);
    assert_eq!(out["error"], json!("forbidden"));
}

// ---- concurrency, cancellation and deadlines ---------------------------------------------------

#[test]
fn a_slow_call_holds_up_neither_a_ping_nor_the_end_of_the_session() {
    let started = Instant::now();
    let messages = session(
        tools(None, limits()),
        &[
            call(1, SLEEP, json!({ "ms": 300 })),
            request(2, "ping", json!({})),
        ],
    );
    // The ping is answered first; the session still waits for the call before it ends.
    assert_eq!(messages[0]["id"], json!(2));
    assert_eq!(outcome(&messages, 1), (false, json!({ "slept": 300 })));
    assert!(started.elapsed() >= Duration::from_millis(300));
}

#[test]
fn a_cancelled_call_is_not_answered() {
    let messages = session(
        tools(None, limits()),
        &[
            call(7, SLEEP, json!({ "ms": 500 })),
            json!({ "jsonrpc": "2.0", "method": "notifications/cancelled",
                    "params": { "requestId": 7, "reason": "the user stopped it" } }),
            request(8, "ping", json!({})),
        ],
    );
    assert_eq!(messages.len(), 1, "{messages:?}");
    assert_eq!(messages[0]["id"], json!(8));
}

#[test]
fn a_call_whose_engine_ignores_its_deadline_is_answered_when_it_passes() {
    let quick = Limits {
        timeout: Duration::from_millis(50),
        ..limits()
    };
    let started = Instant::now();
    let messages = session(
        tools(None, quick),
        &[call(1, SLEEP, json!({ "ms": 5_000 }))],
    );
    let elapsed = started.elapsed();
    let (is_error, out) = outcome(&messages, 1);
    assert!(is_error);
    assert_eq!(out["error"], json!("deadline"));
    // `lakeleto mcp`'s deadline is a flag, which the answer points at.
    assert!(out.to_string().contains("--timeout"), "{out}");
    // Answered at the deadline and its grace, not when the sleep would have ended.
    assert!(elapsed < Duration::from_secs(3), "{elapsed:?}");
    assert!(elapsed >= Duration::from_millis(50) + GRACE, "{elapsed:?}");
}

/// `lakeleto mcp --timeout 18446744073709551615`: a timeout too long to keep is no deadline, as it
/// is for the call's own context, and the call is answered when it ends rather than panicking the
/// server on its first call.
#[test]
fn a_timeout_too_long_to_keep_is_no_deadline() {
    let forever = Limits {
        timeout: Duration::from_secs(u64::MAX),
        ..limits()
    };
    let messages = session(tools(None, forever), &[call(1, SLEEP, json!({ "ms": 20 }))]);
    let (is_error, out) = outcome(&messages, 1);
    assert!(!is_error, "{out}");
    assert_eq!(out["slept"], json!(20));
}

#[test]
fn a_call_past_the_running_limit_is_refused_as_busy() {
    let mut messages: Vec<Value> = (1..=MAX_RUNNING as i64)
        .map(|id| call(id, SLEEP, json!({ "ms": 300 })))
        .collect();
    let over = MAX_RUNNING as i64 + 1;
    messages.push(call(over, SLEEP, json!({ "ms": 0 })));
    let replies = session(tools(None, limits()), &messages);
    assert_eq!(replies.len(), MAX_RUNNING + 1);
    let (is_error, out) = outcome(&replies, over);
    assert!(is_error);
    assert_eq!(out["error"], json!("busy"));
    for id in 1..=MAX_RUNNING as i64 {
        assert_eq!(outcome(&replies, id), (false, json!({ "slept": 300 })));
    }
}

#[test]
fn an_id_already_running_is_refused() {
    let messages = session(
        tools(None, limits()),
        &[
            call(1, SLEEP, json!({ "ms": 200 })),
            call(1, SLEEP, json!({ "ms": 0 })),
        ],
    );
    assert_eq!(messages.len(), 2, "{messages:?}");
    assert_eq!(messages[0]["error"]["code"], json!(INVALID_REQUEST));
    assert_eq!(messages[1]["result"]["isError"], json!(false));
}
