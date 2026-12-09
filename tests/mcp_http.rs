//! `POST /v1/mcp`: the MCP tools of `lakeleto mcp` on `serve`, over MCP's streamable HTTP
//! transport, under the server's token.
//!
//! `cargo test --features serve,mcp --test mcp_http`
#![cfg(all(feature = "serve", feature = "mcp"))]

use std::io::Cursor;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use axum::body::{to_bytes, Body};
use axum::http::{header, HeaderMap, Request, StatusCode};
use serde_json::{json, Value};
use tower::ServiceExt;

use lakeleto::api::router;
use lakeleto::mcp::{Limits, Tools};
use lakeleto::workspace::LocalStore;
use lakeleto::EngineRegistry;

const TOKEN: &str = "mcp-test-token";

/// `tables/` holding `orders.parquet` and `orders.csv` (the same 1,000 rows), with a CSV beside
/// it, outside it, that no call may read.
struct Fixture {
    _dir: tempfile::TempDir,
    base: PathBuf,
    root: PathBuf,
}

fn fixture() -> Fixture {
    let dir = tempfile::tempdir().unwrap();
    let base = std::fs::canonicalize(dir.path()).unwrap();
    let root = base.join("tables");
    std::fs::create_dir_all(&root).unwrap();
    let ids: Vec<i64> = (0..1_000).collect();
    let cities: Vec<&str> = ids
        .iter()
        .map(|i| ["Oslo", "Lima", "Pune"][*i as usize % 3])
        .collect();
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("city", DataType::Utf8, false),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from(ids.clone())) as ArrayRef,
            Arc::new(StringArray::from(cities.clone())) as ArrayRef,
        ],
    )
    .unwrap();
    let file = std::fs::File::create(root.join("orders.parquet")).unwrap();
    let mut writer = parquet::arrow::ArrowWriter::try_new(file, schema, None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    let mut csv = String::from("id,city\n");
    for (id, city) in ids.iter().zip(&cities) {
        csv.push_str(&format!("{id},{city}\n"));
    }
    std::fs::write(root.join("orders.csv"), csv).unwrap();
    std::fs::write(base.join("secret.csv"), "k,v\na,1\n").unwrap();
    Fixture {
        _dir: dir,
        base,
        root,
    }
}

/// `serve --root <root> --token TOKEN` on loopback, as the CLI builds it.
fn app(f: &Fixture) -> axum::Router {
    router(
        EngineRegistry::local(),
        10_000,
        Some(TOKEN.to_string()),
        Some(f.root.clone()),
        true,
        Arc::new(LocalStore::at(f.base.join("home")).unwrap()),
    )
}

/// What one POST got back.
struct Answer {
    status: StatusCode,
    headers: HeaderMap,
    body: Vec<u8>,
}

impl Answer {
    fn json(&self) -> Value {
        serde_json::from_slice(&self.body).unwrap_or_else(|e| {
            panic!(
                "not JSON ({e}): {:?} {}",
                self.status,
                String::from_utf8_lossy(&self.body)
            )
        })
    }
}

/// Send `body` to `method /v1/mcp` as a client does — the token, JSON, both answer types
/// accepted — plus `extra` headers, which replace any of those they name.
async fn send(app: &axum::Router, method: &str, body: &str, extra: &[(&str, &str)]) -> Answer {
    let mut headers = vec![
        ("authorization", format!("Bearer {TOKEN}")),
        ("content-type", "application/json".to_string()),
        ("accept", "application/json, text/event-stream".to_string()),
    ];
    for &(name, value) in extra {
        headers.retain(|(n, _)| !n.eq_ignore_ascii_case(name));
        if !value.is_empty() {
            headers.push((name, value.to_string()));
        }
    }
    let mut req = Request::builder().method(method).uri("/v1/mcp");
    for (name, value) in &headers {
        req = req.header(*name, value.as_str());
    }
    let res = app
        .clone()
        .oneshot(req.body(Body::from(body.to_string())).unwrap())
        .await
        .unwrap();
    let status = res.status();
    let headers = res.headers().clone();
    let body = to_bytes(res.into_body(), 1 << 22).await.unwrap().to_vec();
    Answer {
        status,
        headers,
        body,
    }
}

/// POST one JSON-RPC message and return what came back.
async fn post(app: &axum::Router, msg: &Value) -> Answer {
    send(app, "POST", &msg.to_string(), &[]).await
}

fn request(id: u64, method: &str, params: Value) -> Value {
    json!({ "jsonrpc": "2.0", "id": id, "method": method, "params": params })
}

fn call(id: u64, name: &str, arguments: Value) -> Value {
    request(
        id,
        "tools/call",
        json!({ "name": name, "arguments": arguments }),
    )
}

/// A `tools/call` answer: whether it was refused, and its result's text as JSON.
fn outcome(reply: &Value) -> (bool, Value) {
    let result = &reply["result"];
    let text = result["content"][0]["text"].as_str().expect("text content");
    (
        result["isError"].as_bool().unwrap(),
        serde_json::from_str(text).unwrap(),
    )
}

#[tokio::test]
async fn a_client_session_over_http() {
    let f = fixture();
    let app = app(&f);

    let init = post(
        &app,
        &request(
            1,
            "initialize",
            json!({ "protocolVersion": "2025-11-25", "capabilities": {},
                    "clientInfo": { "name": "test", "version": "0" } }),
        ),
    )
    .await;
    assert_eq!(init.status, StatusCode::OK);
    assert_eq!(
        init.headers[header::CONTENT_TYPE],
        "application/json",
        "a request is answered in the body, not on a stream"
    );
    // A session names the client's calls for cancelling them, and nothing more.
    let session = init.headers["mcp-session-id"].to_str().unwrap().to_string();
    assert_eq!(session.len(), 32, "{session}");
    assert!(session.bytes().all(|b| b.is_ascii_hexdigit()), "{session}");
    let init = init.json();
    assert_eq!(init["id"], json!(1));
    assert_eq!(init["result"]["protocolVersion"], json!("2025-11-25"));
    assert_eq!(
        init["result"]["serverInfo"]["version"],
        json!(env!("CARGO_PKG_VERSION"))
    );

    // A notification is accepted, with nothing to say back.
    let note = post(
        &app,
        &json!({ "jsonrpc": "2.0", "method": "notifications/initialized" }),
    )
    .await;
    assert_eq!(note.status, StatusCode::ACCEPTED);
    assert!(note.body.is_empty());
    // A cancellation, with the session or without one, of a call that isn't running: accepted,
    // and nothing more. (src/api/mcp_http.rs cancels running calls.)
    let cancelled = json!({ "jsonrpc": "2.0", "method": "notifications/cancelled",
                            "params": { "requestId": 9 } })
    .to_string();
    for headers in [&[("mcp-session-id", session.as_str())][..], &[]] {
        let cancel = send(&app, "POST", &cancelled, headers).await;
        assert_eq!(cancel.status, StatusCode::ACCEPTED);
        assert!(cancel.body.is_empty());
    }
    // A request in the session is answered as one without it.
    let ping = request(3, "ping", json!({})).to_string();
    let pinged = send(&app, "POST", &ping, &[("mcp-session-id", session.as_str())]).await;
    assert_eq!(pinged.status, StatusCode::OK);
    assert!(pinged.headers.get("mcp-session-id").is_none());

    let tools = post(&app, &request(2, "tools/list", json!({})))
        .await
        .json();
    let names: Vec<&str> = tools["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t["name"].as_str().unwrap())
        .collect();
    assert!(
        names.starts_with(&["list", "describe", "preview", "profile"]),
        "{names:?}"
    );
    assert!(
        !names.contains(&"catalog_ls"),
        "a root refuses catalogs: {names:?}"
    );

    // A relative path is the root's.
    let (is_error, described) = outcome(
        &post(
            &app,
            &call(3, "describe", json!({ "path": "orders.parquet" })),
        )
        .await
        .json(),
    );
    assert!(!is_error, "{described}");
    assert_eq!(described["row_count"], json!(1000));
    assert_eq!(described["columns"][0]["max"], json!("999"));

    let (_, rows) = outcome(
        &post(
            &app,
            &call(4, "preview", json!({ "path": "orders.csv", "rows": 2 })),
        )
        .await
        .json(),
    );
    assert_eq!(rows["rows"], json!([[0, "Oslo"], [1, "Lima"]]));

    // A result the server's `--default-scan` bounds: all 1,000 rows, under its 10,000.
    let (_, profile) = outcome(
        &post(&app, &call(5, "profile", json!({ "path": "orders.csv" })))
            .await
            .json(),
    );
    assert_eq!(profile["scanned_rows"], json!(1000));

    // What the root doesn't hold is refused as a result, for the agent to read.
    let outside = f.base.join("secret.csv");
    for path in [
        outside.to_str().unwrap(),
        "../secret.csv",
        "/etc/hosts",
        "s3://bucket/orders.parquet",
        "catalog://lake/sales.orders",
    ] {
        let reply = post(
            &app,
            &call(6, "describe", json!({ "path": path, "format": "csv" })),
        )
        .await;
        assert_eq!(reply.status, StatusCode::OK, "{path}");
        let (is_error, refused) = outcome(&reply.json());
        assert!(is_error, "{path}: {refused}");
        assert_eq!(refused["error"], json!("forbidden"), "{path}: {refused}");
    }

    // A request this server can't answer is a JSON-RPC error, for the request it names.
    let unknown = post(&app, &request(7, "resources/list", json!({}))).await;
    assert_eq!(unknown.status, StatusCode::OK);
    assert_eq!(unknown.json()["error"]["code"], json!(-32601));
}

#[tokio::test]
async fn the_transport_refuses_what_it_cannot_take() {
    let f = fixture();
    let app = app(&f);
    let ping = request(1, "ping", json!({})).to_string();

    // The server's token, as every /v1 route.
    let anonymous = send(&app, "POST", &ping, &[("authorization", "")]).await;
    assert_eq!(anonymous.status, StatusCode::UNAUTHORIZED);
    let wrong = send(&app, "POST", &ping, &[("authorization", "Bearer nope")]).await;
    assert_eq!(wrong.status, StatusCode::UNAUTHORIZED);

    // No stream to open, and no session to end: the server keeps none to end.
    for method in ["GET", "DELETE"] {
        let answer = send(&app, method, "", &[]).await;
        assert_eq!(answer.status, StatusCode::METHOD_NOT_ALLOWED, "{method}");
        let allow = answer.headers[header::ALLOW].to_str().unwrap();
        assert!(allow.contains("POST"), "{method}: Allow: {allow}");
    }

    // A web page reaches the server only from its own origin, by a loopback name: not from
    // another origin, and not by a name rebound to 127.0.0.1, which sends that name as both.
    for (host, origin, status) in [
        ("127.0.0.1:8080", "", StatusCode::OK),
        ("evil.example:8080", "", StatusCode::OK),
        ("127.0.0.1:8080", "http://127.0.0.1:8080", StatusCode::OK),
        ("localhost:8080", "http://localhost:8080", StatusCode::OK),
        ("[::1]:8080", "http://[::1]:8080", StatusCode::OK),
        (
            "127.0.0.1:8080",
            "http://evil.example",
            StatusCode::FORBIDDEN,
        ),
        (
            "127.0.0.1:8080",
            "http://127.0.0.1:9090",
            StatusCode::FORBIDDEN,
        ),
        (
            "evil.example:8080",
            "http://evil.example:8080",
            StatusCode::FORBIDDEN,
        ),
        ("127.0.0.1:8080", "null", StatusCode::FORBIDDEN),
    ] {
        let answer = send(&app, "POST", &ping, &[("host", host), ("origin", origin)]).await;
        assert_eq!(answer.status, status, "Host: {host}, Origin: {origin}");
    }

    // A revision this transport speaks, named after `initialize`; 2024-11-05 spoke HTTP+SSE.
    for (revision, status) in [
        ("2025-11-25", StatusCode::OK),
        ("2025-06-18", StatusCode::OK),
        ("2025-03-26", StatusCode::OK),
        ("2024-11-05", StatusCode::BAD_REQUEST),
        ("2099-01-01", StatusCode::BAD_REQUEST),
    ] {
        let answer = send(&app, "POST", &ping, &[("mcp-protocol-version", revision)]).await;
        assert_eq!(answer.status, status, "{revision}");
    }
    // `initialize` asking for 2024-11-05 over HTTP is offered the newest revision instead.
    let init = post(
        &app,
        &request(2, "initialize", json!({ "protocolVersion": "2024-11-05" })),
    )
    .await
    .json();
    assert_eq!(init["result"]["protocolVersion"], json!("2025-11-25"));

    // One JSON message, declared as JSON: a form a page may post without asking is refused.
    let form = send(&app, "POST", &ping, &[("content-type", "text/plain")]).await;
    assert_eq!(form.status, StatusCode::UNSUPPORTED_MEDIA_TYPE);
    let charset = send(
        &app,
        "POST",
        &ping,
        &[("content-type", "application/json; charset=utf-8")],
    )
    .await;
    assert_eq!(charset.status, StatusCode::OK);

    // A message with no `id` to answer is an HTTP error carrying the JSON-RPC one.
    for body in [
        "{not json",
        r#"[{"jsonrpc":"2.0","id":1,"method":"ping"}]"#,
        r#"{"jsonrpc":"2.0","id":{"x":1},"method":"ping"}"#,
    ] {
        let answer = send(&app, "POST", body, &[]).await;
        assert_eq!(answer.status, StatusCode::BAD_REQUEST, "{body}");
        let error = answer.json();
        assert_eq!(error["id"], Value::Null, "{body}");
        assert!(error["error"]["code"].is_i64(), "{body}: {error}");
    }

    // A server advertises the endpoint, so a client can tell it is there.
    let req = Request::builder()
        .uri("/v1/engines")
        .header("authorization", format!("Bearer {TOKEN}"))
        .body(Body::empty())
        .unwrap();
    let res = app.clone().oneshot(req).await.unwrap();
    let engines: Value =
        serde_json::from_slice(&to_bytes(res.into_body(), 1 << 20).await.unwrap()).unwrap();
    let endpoints = engines["endpoints"].as_array().unwrap();
    assert!(
        endpoints.iter().any(|e| e == "POST /v1/mcp"),
        "{endpoints:?}"
    );
}

/// The messages both transports must answer alike.
fn messages(root: &Path) -> Vec<Value> {
    let outside = root.parent().unwrap().join("secret.csv");
    vec![
        request(
            1,
            "initialize",
            json!({ "protocolVersion": "2025-06-18", "capabilities": {} }),
        ),
        request(2, "ping", json!({})),
        request(3, "tools/list", json!({})),
        call(4, "describe", json!({ "path": "orders.parquet" })),
        call(5, "preview", json!({ "path": "orders.csv", "rows": 3 })),
        call(
            6,
            "profile",
            json!({ "path": "orders.parquet", "scan": 10 }),
        ),
        call(7, "list", json!({})),
        call(8, "describe", json!({ "path": outside, "format": "csv" })),
        call(9, "describe", json!({ "path": "s3://bucket/x.parquet" })),
        call(10, "no_such_tool", json!({})),
        request(
            11,
            "tools/call",
            json!({ "name": "describe", "arguments": [1] }),
        ),
        request(12, "resources/list", json!({})),
        json!({ "jsonrpc": "1.0", "id": 13, "method": "ping" }),
        request(14, "tools/call", json!({})),
    ]
}

#[tokio::test]
async fn a_message_means_the_same_on_either_transport() {
    let f = fixture();
    let msgs = messages(&f.root);

    // stdio, as `lakeleto mcp --root <root>` runs with its default limits and the server's scan.
    let input: String = msgs.iter().map(|m| format!("{m}\n")).collect();
    let tools = Tools::new(
        EngineRegistry::local(),
        Some(f.root.clone()),
        Limits::defaults(10_000),
    );
    let mut output = Vec::new();
    let stdio = tokio::task::spawn_blocking(move || {
        lakeleto::mcp::serve(Cursor::new(input), &mut output, tools).unwrap();
        output
    })
    .await
    .unwrap();
    let mut by_stdio: Vec<Value> = String::from_utf8(stdio)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    by_stdio.sort_by_key(|reply| reply["id"].as_u64());

    let app = app(&f);
    let mut by_http = Vec::new();
    for msg in &msgs {
        by_http.push(post(&app, msg).await.json());
    }

    assert_eq!(by_stdio.len(), msgs.len());
    for (stdio, http) in by_stdio.iter().zip(&by_http) {
        assert_eq!(stdio, http);
    }
    // And the table covers both answers and refusals.
    assert!(by_http
        .iter()
        .any(|r| r["result"]["isError"] == json!(true)));
    assert!(by_http.iter().any(|r| r.get("error").is_some()));
}
