//! HTTP API tests for `lakeleto serve` (`--features serve`). Drives the router with
//! `tower::oneshot` — no socket. Run with: `cargo test --features serve`.
#![cfg(feature = "serve")]

use std::sync::Arc;

use axum::body::{to_bytes, Body};
use axum::http::{Request, StatusCode};
use tower::ServiceExt; // oneshot

use lakeleto::api::router;
use lakeleto::engine::Engine;
use lakeleto::workspace::{LocalStore, WorkspaceStore};
use lakeleto::EngineRegistry;
use lakeleto::LocalReaderEngine;
use lakeleto::RequestContext;

const CSV: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/examples/people.csv");

/// A throwaway workspace store for tests that don't exercise workspaces — a fixed, reused temp
/// subdir (never written to by these routers, so no isolation concern).
fn generic_store() -> Arc<dyn WorkspaceStore> {
    let dir = std::env::temp_dir().join("lakeleto-test-generic-store");
    Arc::new(LocalStore::at(dir).unwrap())
}

fn app() -> axum::Router {
    let read: Arc<dyn Engine> = Arc::new(LocalReaderEngine::default());
    router(
        EngineRegistry::new(read),
        10_000,
        None,
        None,
        true,
        generic_store(),
    )
}

fn app_auth(token: &str) -> axum::Router {
    let read: Arc<dyn Engine> = Arc::new(LocalReaderEngine::default());
    // loopback = true, so the `?token=` query form is accepted (the local browser flow).
    router(
        EngineRegistry::new(read),
        10_000,
        Some(token.to_string()),
        None,
        true,
        generic_store(),
    )
}

/// A token-gated router bound to a *non-loopback* address (loopback = false), where the
/// `?token=` query credential must be refused and only the header accepted.
fn app_auth_net(token: &str) -> axum::Router {
    let read: Arc<dyn Engine> = Arc::new(LocalReaderEngine::default());
    router(
        EngineRegistry::new(read),
        10_000,
        Some(token.to_string()),
        None,
        false,
        generic_store(),
    )
}

/// A router confined to `root` via `--root` (loopback, no token). Root is canonicalized, as the
/// CLI does, so the confinement's `starts_with` check is robust to symlinked path prefixes.
fn app_root(root: std::path::PathBuf) -> axum::Router {
    let read: Arc<dyn Engine> = Arc::new(LocalReaderEngine::default());
    let root = std::fs::canonicalize(&root).unwrap();
    router(
        EngineRegistry::new(read),
        10_000,
        None,
        Some(root),
        true,
        generic_store(),
    )
}

/// A router over an explicit workspace store (for the workspace-endpoint tests). loopback, no
/// token, no root — pass a store shared across requests within a test to observe persistence.
fn app_store(store: Arc<dyn WorkspaceStore>) -> axum::Router {
    let read: Arc<dyn Engine> = Arc::new(LocalReaderEngine::default());
    router(EngineRegistry::new(read), 10_000, None, None, true, store)
}

async fn get_json(uri: &str) -> (StatusCode, serde_json::Value) {
    get_json_on(app(), uri).await
}

#[tokio::test]
async fn healthz_ok() {
    let resp = app()
        .oneshot(
            Request::builder()
                .uri("/healthz")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
}

#[tokio::test]
async fn engines_lists_endpoints() {
    let (status, json) = get_json("/v1/engines").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(json["sql_available"], serde_json::json!(false));
    assert!(!json["endpoints"].as_array().unwrap().is_empty());
}

#[tokio::test]
async fn schema_endpoint() {
    let (status, json) = get_json(&format!("/v1/schema?path={CSV}")).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(json["columns"].as_array().unwrap().len(), 5);
}

#[tokio::test]
async fn preview_endpoint_respects_limit() {
    let (status, json) = get_json(&format!("/v1/preview?path={CSV}&limit=3")).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(json["num_rows"].as_u64().unwrap(), 3);
    assert_eq!(json["rows"].as_array().unwrap().len(), 3);
}

#[tokio::test]
async fn profile_endpoint() {
    let (status, json) = get_json(&format!("/v1/profile?path={CSV}")).await;
    assert_eq!(status, StatusCode::OK);
    let score = json["columns"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["name"] == "score")
        .unwrap();
    assert_eq!(score["null_count"].as_u64().unwrap(), 2);

    // Its distribution: the six scores binned, the cities counted (ties in value order).
    let binned: u64 = score["histogram"]
        .as_array()
        .expect("a numeric column has bins")
        .iter()
        .map(|b| b["count"].as_u64().unwrap())
        .sum();
    assert_eq!(binned, 6);
    assert_eq!(
        score["histogram"].as_array().unwrap().last().unwrap()["hi"],
        score["max"]
    );
    assert!(score.get("top_values").is_none());
    let city = json["columns"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["name"] == "city")
        .unwrap();
    assert_eq!(
        city["top_values"][0],
        serde_json::json!({ "value": "London", "count": 2 })
    );
    assert_eq!(
        city["top_values"][1],
        serde_json::json!({ "value": "New York", "count": 2 })
    );
    assert!(city.get("histogram").is_none());
}

#[tokio::test]
async fn profile_endpoint_leaves_out_distributions_on_request() {
    let (_, with) = get_json(&format!("/v1/profile?path={CSV}")).await;
    let (status, without) = get_json(&format!("/v1/profile?path={CSV}&distributions=false")).await;
    assert_eq!(status, StatusCode::OK);
    let columns = |p: &serde_json::Value| p["columns"].as_array().unwrap().clone();
    assert_eq!(columns(&with).len(), columns(&without).len());
    for (mut a, b) in columns(&with).into_iter().zip(columns(&without)) {
        assert!(
            b.get("histogram").is_none() && b.get("top_values").is_none(),
            "{b}"
        );
        let fields = a.as_object_mut().unwrap();
        fields.remove("histogram");
        fields.remove("top_values");
        assert_eq!(a, b);
    }
    let (status, _) = get_json(&format!("/v1/profile?path={CSV}&distributions=true")).await;
    assert_eq!(status, StatusCode::OK);
    let (status, json) = get_json(&format!("/v1/profile?path={CSV}&distributions=maybe")).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(
        json["error"].as_str().unwrap().contains("true or false"),
        "{json}"
    );
}

#[tokio::test]
async fn query_without_sql_engine_is_501() {
    // Router built with sql = None → the query endpoint reports the missing feature.
    let body = serde_json::json!({ "sql": "SELECT 1", "file": CSV }).to_string();
    let resp = app()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/query")
                .header("content-type", "application/json")
                .body(Body::from(body))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::NOT_IMPLEMENTED);
}

#[tokio::test]
async fn missing_file_is_not_found() {
    let (status, json) = get_json("/v1/schema?path=/no/such/file.parquet").await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert!(json["error"].is_string());
}

async fn get_raw(uri: &str) -> (StatusCode, String, Vec<u8>) {
    let resp = app()
        .oneshot(Request::builder().uri(uri).body(Body::empty()).unwrap())
        .await
        .unwrap();
    let status = resp.status();
    let ct = resp
        .headers()
        .get(axum::http::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_string();
    let bytes = to_bytes(resp.into_body(), usize::MAX)
        .await
        .unwrap()
        .to_vec();
    (status, ct, bytes)
}

#[tokio::test]
async fn root_serves_the_embedded_spa() {
    let (status, ct, body) = get_raw("/").await;
    assert_eq!(status, StatusCode::OK);
    assert!(ct.starts_with("text/html"), "content-type was {ct}");
    assert!(String::from_utf8_lossy(&body).contains("Lakeleto"));
}

#[tokio::test]
async fn spa_fallback_for_client_routes() {
    // A non-API path that isn't a real asset → index.html, so client-side routing works.
    let (status, ct, _) = get_raw("/some/client/route").await;
    assert_eq!(status, StatusCode::OK);
    assert!(ct.starts_with("text/html"));
}

#[tokio::test]
async fn unknown_api_path_is_404_not_the_spa() {
    // The `/v1/*` namespace must 404 as JSON, never fall through to the SPA.
    let (status, ct, _) = get_raw("/v1/bogus").await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert!(ct.starts_with("application/json"), "content-type was {ct}");
}

const DIR: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/examples");

#[tokio::test]
async fn rows_endpoint_windows_offset_limit() {
    let (status, json) = get_json(&format!("/v1/rows?path={CSV}&offset=1&limit=2")).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(json["num_rows"].as_u64().unwrap(), 2);
    assert_eq!(json["offset"].as_u64().unwrap(), 1);
    assert_eq!(
        json["rows"].as_array().unwrap()[0]["id"].as_i64().unwrap(),
        2
    );
}

#[tokio::test]
async fn rows_endpoint_sorts_descending() {
    let (status, json) = get_json(&format!("/v1/rows?path={CSV}&sort=id&desc=1&limit=3")).await;
    assert_eq!(status, StatusCode::OK);
    // people.csv has ids 1..8 → first row after DESC sort is 8.
    assert_eq!(
        json["rows"].as_array().unwrap()[0]["id"].as_i64().unwrap(),
        8
    );
}

#[tokio::test]
async fn rows_endpoint_filters() {
    // London appears twice (Ada, Alan).
    let (status, json) =
        get_json(&format!("/v1/rows?path={CSV}&filter=city:contains:London")).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(json["matched_rows"].as_u64().unwrap(), 2);
}

/// `/v1/rows` shows a timestamp labelled `UTC`, as pandas and pyarrow label tz-aware UTC data, and
/// filters on the text it shows, in a build with no time zone database as in one with it.
#[tokio::test]
async fn rows_endpoint_shows_and_filters_a_utc_timestamp() {
    use arrow_array::{ArrayRef, RecordBatch, TimestampMicrosecondArray};
    use arrow_schema::{DataType, Field, Schema, TimeUnit};
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("events.parquet");
    let at = DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
    let schema = Arc::new(Schema::new(vec![Field::new("at", at, true)]));
    let values =
        TimestampMicrosecondArray::from(vec![1_704_164_645_123_456, 1_719_791_999_000_000])
            .with_timezone("UTC");
    let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(values) as ArrayRef]).unwrap();
    let file = std::fs::File::create(&path).unwrap();
    let mut w = parquet::arrow::ArrowWriter::try_new(file, schema, None).unwrap();
    w.write(&batch).unwrap();
    w.close().unwrap();
    let path = path.display();

    let (status, json) = get_json(&format!("/v1/rows?path={path}")).await;
    assert_eq!(status, StatusCode::OK, "{json}");
    assert_eq!(
        json["rows"][0]["at"], "2024-01-02T03:04:05.123456Z",
        "{json}"
    );
    assert_eq!(json["rows"][1]["at"], "2024-06-30T23:59:59Z", "{json}");

    let (status, json) = get_json(&format!("/v1/rows?path={path}&filter=at:contains:59Z")).await;
    assert_eq!(status, StatusCode::OK, "{json}");
    assert_eq!(json["matched_rows"], 1, "{json}");
}

#[tokio::test]
async fn list_endpoint_lists_data_files() {
    let (status, json) = get_json(&format!("/v1/list?dir={DIR}")).await;
    assert_eq!(status, StatusCode::OK);
    let names: Vec<&str> = json["entries"]
        .as_array()
        .unwrap()
        .iter()
        .map(|e| e["name"].as_str().unwrap())
        .collect();
    assert!(names.contains(&"people.csv"), "entries were {names:?}");
}

#[tokio::test]
async fn rows_endpoint_projects_columns() {
    let (status, json) = get_json(&format!("/v1/rows?path={CSV}&cols=score,id&limit=2")).await;
    assert_eq!(status, StatusCode::OK);
    let cols: Vec<&str> = json["columns"]
        .as_array()
        .unwrap()
        .iter()
        .map(|c| c["name"].as_str().unwrap())
        .collect();
    assert_eq!(cols, vec!["score", "id"]);
}

#[tokio::test]
async fn stats_endpoint_over_filtered_view() {
    let (status, json) =
        get_json(&format!("/v1/stats?path={CSV}&filter=city:contains:London")).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        json["row_count"].as_u64().unwrap(),
        2,
        "London appears twice"
    );
    // The Profile tab reads this endpoint: the distributions are the filtered view's.
    let column = |name: &str| {
        json["columns"]
            .as_array()
            .unwrap()
            .iter()
            .find(|c| c["name"] == name)
            .unwrap()
            .clone()
    };
    assert_eq!(
        column("city")["top_values"],
        serde_json::json!([{ "value": "London", "count": 2 }])
    );
    let binned: u64 = column("score")["histogram"]
        .as_array()
        .unwrap()
        .iter()
        .map(|b| b["count"].as_u64().unwrap())
        .sum();
    assert_eq!(binned, 2);
    // A share of the column is over the filtered rows' values, which `values` counts; the
    // profile's `scanned_rows` counts the rows read before the filter.
    assert_eq!(column("score")["values"], 2);
    assert_eq!(column("city")["values"], 2);
}

#[tokio::test]
async fn auth_gates_v1_when_token_set() {
    let uri = format!("/v1/schema?path={CSV}");
    // No token → 401.
    let r = app_auth("s3cret")
        .oneshot(Request::builder().uri(&uri).body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::UNAUTHORIZED);
    // Bearer header → 200.
    let r = app_auth("s3cret")
        .oneshot(
            Request::builder()
                .uri(&uri)
                .header("authorization", "Bearer s3cret")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::OK);
    // ?token= query param → 200 (used by export downloads / deep-links).
    let r = app_auth("s3cret")
        .oneshot(
            Request::builder()
                .uri(format!("{uri}&token=s3cret"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::OK);
    // Wrong token → 401.
    let r = app_auth("s3cret")
        .oneshot(
            Request::builder()
                .uri(&uri)
                .header("authorization", "Bearer nope")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::UNAUTHORIZED);
}

/// A blank token is no token anyone was meant to have: `serve` and `open` refuse to start with
/// one, as `flight` does, wherever it came from, rather than serving to anyone who sends
/// `Authorization: Bearer ` with nothing after it.
#[test]
fn a_blank_token_is_refused_before_the_server_starts() {
    let run = |args: &[&str], env: Option<&str>| {
        let mut cmd = std::process::Command::new(env!("CARGO_BIN_EXE_lakeleto"));
        cmd.args(args).env_remove("LAKELETO_TOKEN");
        if let Some(value) = env {
            cmd.env("LAKELETO_TOKEN", value);
        }
        let out = cmd.output().unwrap();
        assert!(!out.status.success(), "{args:?} started");
        String::from_utf8_lossy(&out.stderr).into_owned()
    };
    // The address is one no server could take, so the only way to reach it is to start.
    let serve = ["serve", "--addr", "not-an-address"];
    for blank in ["", "   "] {
        let err = run(&[&serve[..], &["--token", blank]].concat(), None);
        assert!(
            err.contains("the token is empty"),
            "--token {blank:?}: {err}"
        );
        let err = run(&serve, Some(blank));
        assert!(err.contains("the token is empty"), "env {blank:?}: {err}");
    }
    let err = run(
        &["open", CSV, "--addr", "not-an-address", "--token", " "],
        None,
    );
    assert!(err.contains("the token is empty"), "open: {err}");
}

/// A router given an empty token is one nobody can use, not one anybody can.
#[tokio::test]
async fn an_empty_token_matches_no_request() {
    let uri = format!("/v1/schema?path={CSV}");
    for credential in [Some("Bearer "), Some("Bearer"), None] {
        let mut req = Request::builder().uri(&uri);
        if let Some(value) = credential {
            req = req.header("authorization", value);
        }
        let r = app_auth("")
            .oneshot(req.body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(r.status(), StatusCode::UNAUTHORIZED, "{credential:?}");
    }
    let r = app_auth("")
        .oneshot(
            Request::builder()
                .uri(format!("{uri}&token="))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn query_token_rejected_on_non_loopback_bind() {
    let uri = format!("/v1/schema?path={CSV}");
    // Over a non-loopback bind, the `?token=` query form must NOT authenticate…
    let r = app_auth_net("s3cret")
        .oneshot(
            Request::builder()
                .uri(format!("{uri}&token=s3cret"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        r.status(),
        StatusCode::UNAUTHORIZED,
        "query token over the network"
    );
    // …but the Authorization header still does.
    let r = app_auth_net("s3cret")
        .oneshot(
            Request::builder()
                .uri(&uri)
                .header("authorization", "Bearer s3cret")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::OK, "header token over the network");
}

#[tokio::test]
async fn root_confines_v1_file_access() {
    // A confinement root with a valid CSV inside it.
    let root = tempfile::tempdir().unwrap();
    let inside = root.path().join("in.csv");
    std::fs::write(&inside, "a,b\n1,2\n").unwrap();
    // A *separate* dir with an equally valid CSV → genuinely outside the root.
    let other = tempfile::tempdir().unwrap();
    let outside = other.path().join("out.csv");
    std::fs::write(&outside, "a,b\n3,4\n").unwrap();

    // A file inside the root reads fine.
    let r = app_root(root.path().to_path_buf())
        .oneshot(
            Request::builder()
                .uri(format!("/v1/schema?path={}", inside.display()))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::OK, "in-root read allowed");

    // A readable, valid data file outside the root is forbidden (403) — confinement fires after
    // the source resolves, so this is a real out-of-root block, not a format rejection.
    let r = app_root(root.path().to_path_buf())
        .oneshot(
            Request::builder()
                .uri(format!("/v1/schema?path={}", outside.display()))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        r.status(),
        StatusCode::FORBIDDEN,
        "out-of-root read blocked"
    );
}

/// Write a one-column, two-row Parquet file. Used by the footer-profile test, and by the Delta
/// fixture so its confinement guard (which canonicalizes) points at a file that really exists.
fn write_tiny_parquet(path: &std::path::Path) {
    use arrow_array::{ArrayRef, Int64Array, RecordBatch};
    use arrow_schema::{DataType, Field, Schema};
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![Arc::new(Int64Array::from(vec![1_i64, 2])) as ArrayRef],
    )
    .unwrap();
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).unwrap();
    }
    let mut w =
        parquet::arrow::ArrowWriter::try_new(std::fs::File::create(path).unwrap(), schema, None)
            .unwrap();
    w.write(&batch).unwrap();
    w.close().unwrap();
}

/// Write a `_delta_log/` under `dir` whose single `add` names `add_path` verbatim.
#[cfg(feature = "delta")]
fn write_delta_log(dir: &std::path::Path, add_path: &str) {
    let log = dir.join("_delta_log");
    std::fs::create_dir_all(&log).unwrap();
    let schema_string = serde_json::json!({
        "type": "struct",
        "fields": [{"name": "id", "type": "long", "nullable": true, "metadata": {}}]
    })
    .to_string();
    let meta = serde_json::json!({"metaData": {
        "id": "t", "format": {"provider": "parquet", "options": {}},
        "schemaString": schema_string, "partitionColumns": [],
        "configuration": {}, "createdTime": 0
    }});
    let add = serde_json::json!({"add": {
        "path": add_path, "partitionValues": {},
        "size": 1, "modificationTime": 0, "dataChange": true
    }});
    std::fs::write(
        log.join("00000000000000000000.json"),
        format!("{meta}\n{add}\n"),
    )
    .unwrap();
}

#[tokio::test]
#[cfg(feature = "delta")]
async fn root_confines_delta_data_files_named_by_the_log() {
    // The entry path is inside the root, so `confine_entry` passes — the table dir really is where
    // the user says it is. The escape is in the log: a Delta `add.path` may be absolute, and the
    // reader resolves it verbatim. Without a `Format::Delta` arm in `confine_members` this served
    // a file from outside the root with a 200.
    let other = tempfile::tempdir().unwrap();
    let outside = other.path().join("secret.parquet");
    write_tiny_parquet(&outside);

    let root = tempfile::tempdir().unwrap();
    let escaping = root.path().join("escaping");
    write_delta_log(&escaping, &outside.display().to_string());

    let r = app_root(root.path().to_path_buf())
        .oneshot(
            Request::builder()
                .uri(format!("/v1/schema?path={}", escaping.display()))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        r.status(),
        StatusCode::FORBIDDEN,
        "a Delta log naming a file outside --root must be blocked"
    );

    // Control: the same shape entirely inside the root still reads, so the guard is confining
    // rather than simply rejecting Delta.
    let ok = root.path().join("ok");
    write_delta_log(&ok, "part-0.parquet");
    write_tiny_parquet(&ok.join("part-0.parquet"));
    let r = app_root(root.path().to_path_buf())
        .oneshot(
            Request::builder()
                .uri(format!("/v1/schema?path={}", ok.display()))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        r.status(),
        StatusCode::OK,
        "in-root delta table still reads"
    );
}

#[tokio::test]
async fn root_confines_v1_list() {
    // Browsing a directory outside the confinement root is forbidden (a separate call site from
    // /v1/schema — guards against a route that forgets to confine).
    let root = tempfile::tempdir().unwrap();
    let other = tempfile::tempdir().unwrap();
    let r = app_root(root.path().to_path_buf())
        .oneshot(
            Request::builder()
                .uri(format!("/v1/list?dir={}", other.path().display()))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        r.status(),
        StatusCode::FORBIDDEN,
        "out-of-root browse blocked"
    );

    // Browsing the root itself (the default dir when confined) is allowed.
    let r = app_root(root.path().to_path_buf())
        .oneshot(
            Request::builder()
                .uri("/v1/list")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::OK, "in-root browse allowed");
}

/// `GET` `uri` from `router`, as its status and JSON body.
async fn json_from(router: axum::Router, uri: &str) -> (StatusCode, serde_json::Value) {
    let r = router
        .oneshot(Request::builder().uri(uri).body(Body::empty()).unwrap())
        .await
        .unwrap();
    let status = r.status();
    let bytes = to_bytes(r.into_body(), usize::MAX).await.unwrap();
    (status, serde_json::from_slice(&bytes).unwrap())
}

/// Under `--root`, a listing and `info` name every path from the root, as a client names it back,
/// however the folder was asked for: relative, absolute, or through a link to the root. Nothing
/// they answer says where on the machine the root is, and a listing of the root has no parent.
#[cfg(unix)]
#[tokio::test]
async fn under_a_root_listings_and_info_name_paths_from_the_root() {
    let dir = tempfile::tempdir().unwrap();
    let root = std::fs::canonicalize(dir.path()).unwrap();
    std::fs::create_dir(root.join("sub")).unwrap();
    std::fs::write(root.join("sub/a.csv"), "x\n1\n").unwrap();
    std::fs::write(root.join("top.csv"), "x\n1\n").unwrap();
    let elsewhere = tempfile::tempdir().unwrap();
    let link = elsewhere.path().join("link");
    std::os::unix::fs::symlink(&root, &link).unwrap();
    let shown = root.display().to_string();
    let app = || app_root(root.clone());

    let (status, top) = json_from(app(), "/v1/list").await;
    assert_eq!(status, StatusCode::OK, "{top}");
    assert_eq!(top["dir"], ".");
    assert_eq!(top["parent"], serde_json::Value::Null);
    let paths = |listing: &serde_json::Value| -> Vec<String> {
        listing["entries"]
            .as_array()
            .unwrap()
            .iter()
            .map(|e| e["path"].as_str().unwrap().to_string())
            .collect()
    };
    assert_eq!(paths(&top), ["sub", "top.csv"]);

    for asked in [
        "sub".to_string(),
        format!("{shown}/sub"),
        format!("{}/sub", link.display()),
    ] {
        let (status, sub) = json_from(app(), &format!("/v1/list?dir={asked}")).await;
        assert_eq!(status, StatusCode::OK, "{asked}: {sub}");
        assert_eq!(sub["dir"], "sub", "{asked}");
        assert_eq!(sub["parent"], ".", "{asked}");
        assert_eq!(paths(&sub), ["sub/a.csv"], "{asked}");
        assert!(!sub.to_string().contains(&shown), "{asked}: {sub}");
    }

    // Each name a listing gives reads back as what it names.
    let (status, again) = json_from(app(), "/v1/list?dir=.").await;
    assert_eq!(status, StatusCode::OK, "{again}");
    assert_eq!(again["dir"], ".");
    for asked in ["sub/a.csv".to_string(), format!("{shown}/sub/a.csv")] {
        let (status, info) = json_from(app(), &format!("/v1/info?path={asked}")).await;
        assert_eq!(status, StatusCode::OK, "{asked}: {info}");
        assert_eq!(info["path"], "sub/a.csv", "{asked}");
        assert_eq!(info["format"], "csv");
        assert!(!info.to_string().contains(&shown), "{asked}: {info}");
    }

    // Without a root, paths are as asked, as before.
    let unconfined = || {
        router(
            EngineRegistry::new(Arc::new(LocalReaderEngine::default())),
            10_000,
            None,
            None,
            true,
            generic_store(),
        )
    };
    let (status, free) = json_from(unconfined(), &format!("/v1/list?dir={shown}/sub")).await;
    assert_eq!(status, StatusCode::OK, "{free}");
    assert_eq!(free["dir"], format!("{shown}/sub"));
    assert_eq!(free["parent"], shown);
    assert_eq!(paths(&free), [format!("{shown}/sub/a.csv")]);
    let (_, info) = json_from(unconfined(), &format!("/v1/info?path={shown}/sub/a.csv")).await;
    assert_eq!(info["path"], format!("{shown}/sub/a.csv"));
}

#[tokio::test]
async fn root_confinement_is_not_a_filesystem_oracle() {
    // With --root set, an out-of-root path must be refused BEFORE the source is resolved, so the
    // response can't distinguish exists/absent/readable/type for files outside the root.
    let root = tempfile::tempdir().unwrap();
    let other = tempfile::tempdir().unwrap();
    // An existing, readable, non-data file (no data extension → would otherwise hit a magic sniff).
    let secret = other.path().join("secret");
    std::fs::write(&secret, b"topsecret").unwrap();

    // Existing out-of-root file → 403 (not a 400/500 from sniffing its bytes).
    let r = app_root(root.path().to_path_buf())
        .oneshot(
            Request::builder()
                .uri(format!("/v1/schema?path={}", secret.display()))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        r.status(),
        StatusCode::FORBIDDEN,
        "existing out-of-root file"
    );

    // Non-existent out-of-root path → the SAME 403 (not 404), so the two are indistinguishable.
    let r = app_root(root.path().to_path_buf())
        .oneshot(
            Request::builder()
                .uri(format!("/v1/schema?path={}/nope", other.path().display()))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        r.status(),
        StatusCode::FORBIDDEN,
        "missing out-of-root path"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn root_confines_dataset_symlink_member() {
    // A dataset directory INSIDE the root whose member `.parquet` is a symlink pointing OUTSIDE
    // the root must be refused — confinement validates the files actually read, not just the dir.
    let root = tempfile::tempdir().unwrap();
    let ds = root.path().join("ds");
    std::fs::create_dir_all(&ds).unwrap();
    let other = tempfile::tempdir().unwrap();
    // The symlink target only needs to exist (its content is never read — we refuse first).
    let target = other.path().join("secret.parquet");
    std::fs::write(&target, b"not-really-parquet").unwrap();
    std::os::unix::fs::symlink(&target, ds.join("x.parquet")).unwrap();

    let r = app_root(root.path().to_path_buf())
        .oneshot(
            Request::builder()
                .uri(format!("/v1/schema?path={}", ds.display()))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        r.status(),
        StatusCode::FORBIDDEN,
        "symlinked out-of-root dataset member"
    );
}

#[tokio::test]
async fn root_confines_v1_query() {
    // A query naming a table file outside the root is forbidden — confinement runs before the
    // SQL-engine requirement, so this holds even in a build without the sql feature (sql = None).
    let root = tempfile::tempdir().unwrap();
    let other = tempfile::tempdir().unwrap();
    let outside = other.path().join("out.csv");
    std::fs::write(&outside, "a,b\n1,2\n").unwrap();

    let body =
        serde_json::json!({ "sql": "SELECT * FROM t", "file": outside.display().to_string() })
            .to_string();
    let r = app_root(root.path().to_path_buf())
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/query")
                .header("content-type", "application/json")
                .body(Body::from(body))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        r.status(),
        StatusCode::FORBIDDEN,
        "out-of-root query table blocked"
    );
}

/// A query of any depth is answered or refused as the caller's mistake, by a server that goes on.
#[cfg(feature = "sql")]
#[tokio::test]
async fn a_query_that_nests_too_deep_is_a_bad_request() {
    let app = router(
        EngineRegistry::local(),
        10_000,
        None,
        None,
        true,
        generic_store(),
    );
    for (conditions, status) in [(20_000, StatusCode::BAD_REQUEST), (300, StatusCode::OK)] {
        let conditions: Vec<_> = (0..conditions).map(|i| format!("{i} >= 0")).collect();
        let sql = format!("SELECT count(*) FROM t WHERE {}", conditions.join(" AND "));
        let body = serde_json::json!({ "sql": sql, "file": CSV }).to_string();
        let request = Request::builder()
            .method("POST")
            .uri("/v1/query")
            .header("content-type", "application/json")
            .body(Body::from(body))
            .unwrap();
        let r = app.clone().oneshot(request).await.unwrap();
        assert_eq!(r.status(), status);
        let bytes = to_bytes(r.into_body(), usize::MAX).await.unwrap();
        let said = String::from_utf8_lossy(&bytes);
        let refused = said.contains("nests more than 2000 levels");
        assert_eq!(refused, status == StatusCode::BAD_REQUEST, "{said}");
    }
}

/// A link that a `<mart>@latest` could name is no way to a listing, and a folder that a link leads
/// out of is refused without a word of what is there.
#[cfg(unix)]
#[tokio::test]
async fn under_root_a_link_out_tells_nothing_of_where_it_leads() {
    let base = tempfile::tempdir().unwrap();
    let (root, outside) = (base.path().join("root"), base.path().join("out"));
    std::fs::create_dir_all(root.join("data")).unwrap();
    std::fs::create_dir_all(outside.join("clients/acme")).unwrap();
    std::fs::write(outside.join("clients/acme/.lakeleto-mart"), "{}").unwrap();
    std::fs::write(outside.join("salaries.csv"), "id,v\n1,2\n").unwrap();
    for link in ["plain", "some@latest", "data/ref"] {
        std::os::unix::fs::symlink(&outside, root.join(link)).unwrap();
    }
    let mart = root.join("mart");
    std::fs::create_dir_all(mart.join("promoted")).unwrap();
    std::fs::write(mart.join(".lakeleto-mart"), "{}").unwrap();
    let record = r#"{"record":1,"version":"v20261130T005320Z","promoted_at_ms":1,"lakeleto_version":"0",
        "checks":[{"gate":"schema","status":"passed","reason":"SECRET"}]}"#;
    std::fs::create_dir(outside.join("records")).unwrap();
    std::fs::write(outside.join("records/000001.json"), record).unwrap();
    std::fs::write(mart.join("v20261130T005320Z.parquet"), "").unwrap();
    std::os::unix::fs::symlink(
        outside.join("records/000001.json"),
        mart.join("promoted/000001.json"),
    )
    .unwrap();
    // One whose records are elsewhere altogether, and one that says elsewhere what was withdrawn.
    for (name, link, to) in [
        ("mart2", "promoted", "records"),
        ("mart3", "v20261130T005320Z.withdrawn", "salaries.csv"),
    ] {
        std::fs::create_dir(root.join(name)).unwrap();
        std::fs::write(root.join(name).join(".lakeleto-mart"), "{}").unwrap();
        std::fs::write(root.join(name).join("v20261130T005320Z.parquet"), "").unwrap();
        std::os::unix::fs::symlink(outside.join(to), root.join(name).join(link)).unwrap();
    }
    // A table's metadata: the file that is read, or the directory it is in.
    let metadata = r#"{"schema":{"type":"struct","fields":[
        {"id":1,"name":"SECRET","type":"long","required":false}]},"last-updated-ms":1}"#;
    std::fs::create_dir_all(outside.join("metadata")).unwrap();
    std::fs::write(outside.join("metadata/v1.metadata.json"), metadata).unwrap();
    std::fs::create_dir_all(outside.join("log")).unwrap();
    std::fs::write(
        outside.join("log/00000000000000000000.json"),
        r#"{"SECRET":"#,
    )
    .unwrap();
    for (link, to) in [
        ("ice/metadata/v1.metadata.json", "metadata/v1.metadata.json"),
        ("ice2/metadata", "metadata"),
        (
            "delta/_delta_log/00000000000000000000.json",
            "log/00000000000000000000.json",
        ),
        ("delta2/_delta_log", "log"),
    ] {
        std::fs::create_dir_all(root.join(link).parent().unwrap()).unwrap();
        std::os::unix::fs::symlink(outside.join(to), root.join(link)).unwrap();
    }
    for (uri, refused) in [
        ("/v1/list?dir=plain", true),
        ("/v1/list?dir=some@latest", true),
        ("/v1/mart?path=some@latest", true),
        ("/v1/mart?path=some@latest/clients/acme", true),
        ("/v1/schema?path=data", true),
        ("/v1/schema?path=data&format=parquet", true),
        ("/v1/schema?path=mart@latest", true),
        ("/v1/schema?path=mart/v20261130T005320Z.parquet", true),
        ("/v1/mart?path=mart", true),
        ("/v1/mart?path=mart2", true),
        ("/v1/mart?path=mart3", true),
        ("/v1/mart?path=none", false),
        #[cfg(feature = "iceberg")]
        ("/v1/schema?path=ice", true),
        #[cfg(feature = "iceberg")]
        ("/v1/files?path=ice2", true),
        #[cfg(feature = "delta")]
        ("/v1/schema?path=delta", true),
        #[cfg(feature = "delta")]
        ("/v1/files?path=delta2", true),
    ] {
        let app = router(
            EngineRegistry::new(Arc::new(LocalReaderEngine::default())),
            10_000,
            None,
            Some(std::fs::canonicalize(&root).unwrap()),
            true,
            generic_store(),
        );
        let r = app
            .oneshot(Request::builder().uri(uri).body(Body::empty()).unwrap())
            .await
            .unwrap();
        let status = r.status();
        let body = to_bytes(r.into_body(), usize::MAX).await.unwrap();
        let body = String::from_utf8_lossy(&body);
        assert!(!status.is_success(), "{uri}: {body}");
        assert_eq!(
            status == StatusCode::FORBIDDEN,
            refused,
            "{uri}: {status} {body}"
        );
        for told in ["acme", "salaries", "SECRET"] {
            assert!(!body.contains(told), "{uri}: {body}");
        }
    }
}

/// A directory whose links lead to the same ones over and over is refused by every read of it, with a
/// root or without, whatever the format it is asked for in and whatever else is in it.
#[cfg(all(feature = "sql", unix))]
#[tokio::test]
async fn a_directory_of_tangled_links_is_refused_by_every_read() {
    let base = tempfile::tempdir().unwrap();
    let root = std::fs::canonicalize(base.path()).unwrap();
    // One that looks like a Delta table, and one whose links are where no Parquet file is looked for.
    for (name, before) in [("log", ""), ("hidden", "_")] {
        let at = |i: usize| root.join(name).join(format!("{before}{i}"));
        std::fs::create_dir_all(root.join(name).join("_delta_log")).unwrap();
        for i in 0..40 {
            std::fs::create_dir(at(i)).unwrap();
            for link in ["a", "b"] {
                std::os::unix::fs::symlink(at(i + 1), at(i).join(link)).unwrap();
            }
        }
        std::fs::create_dir(at(40)).unwrap();
        std::fs::write(at(40).join("t.csv"), "id\n1\n").unwrap();
        write_tiny_parquet(&at(40).join("t.parquet"));
    }
    for root in [None, Some(root.clone())] {
        for uri in [
            "/v1/schema?path=log&format=parquet",
            "/v1/rows?path=log&format=parquet",
            "/v1/rows?path=log&format=parquet&sort=id",
            "/v1/files?path=log&format=parquet",
            "/v1/rows?path=log&format=csv&sort=id",
            "/v1/rows?path=hidden&format=csv&sort=id",
        ] {
            let named = format!("path={}/", base.path().display());
            let app = router(
                EngineRegistry::new(Arc::new(LocalReaderEngine::default()))
                    .with_sql(Arc::new(lakeleto::engine::sql::DataFusionEngine::new())),
                10_000,
                None,
                root.clone(),
                true,
                generic_store(),
            );
            let uri = match &root {
                Some(_) => uri.to_string(),
                None => uri.replace("path=", &named),
            };
            let r = app
                .oneshot(Request::builder().uri(&uri).body(Body::empty()).unwrap())
                .await
                .unwrap();
            let status = r.status();
            let body = to_bytes(r.into_body(), usize::MAX).await.unwrap();
            let body = String::from_utf8_lossy(&body);
            assert!(!status.is_success(), "{uri}: {body}");
            assert!(body.contains("over and over"), "{uri}: {status} {body}");
        }
    }
}

/// A Parquet file is read through a link by SQL too, whatever the file it leads to is called: a
/// cache keeps its files under their digests, and links to them.
#[cfg(all(feature = "sql", unix))]
#[tokio::test]
async fn under_root_sql_reads_a_parquet_file_through_a_link_to_any_name() {
    let base = tempfile::tempdir().unwrap();
    let root = std::fs::canonicalize(base.path()).unwrap();
    std::fs::create_dir_all(root.join("blobs")).unwrap();
    write_tiny_parquet(&root.join("blobs/3f1c9ab2"));
    std::os::unix::fs::symlink("blobs/3f1c9ab2", root.join("train.parquet")).unwrap();
    std::fs::copy(root.join("blobs/3f1c9ab2"), root.join("p[1].PARQUET")).unwrap();
    // Told as a URL for its `[`, in which the space of its extension is written another way.
    std::fs::create_dir(root.join("blobs[1]")).unwrap();
    std::fs::copy(
        root.join("blobs/3f1c9ab2"),
        root.join("blobs[1]/data.part 1"),
    )
    .unwrap();
    std::os::unix::fs::symlink("blobs[1]/data.part 1", root.join("part.parquet")).unwrap();
    for (path, confined) in [
        ("part.parquet", true),
        ("part.parquet", false),
        ("train.parquet", true),
        ("p%5B1%5D.PARQUET", true),
        ("train.parquet", false),
        ("p%5B1%5D.PARQUET", false),
    ] {
        let app = router(
            EngineRegistry::new(Arc::new(LocalReaderEngine::default()))
                .with_sql(Arc::new(lakeleto::engine::sql::DataFusionEngine::new())),
            10_000,
            None,
            confined.then(|| root.clone()),
            true,
            generic_store(),
        );
        let uri = format!("/v1/rows?path={}/{path}&sort=id", root.display());
        let r = app
            .oneshot(Request::builder().uri(&uri).body(Body::empty()).unwrap())
            .await
            .unwrap();
        let status = r.status();
        let body = to_bytes(r.into_body(), usize::MAX).await.unwrap();
        let body = String::from_utf8_lossy(&body);
        assert!(
            status.is_success() && body.contains(r#"{"id":2}"#),
            "{uri} {confined}: {status} {body}"
        );
    }
}

/// With no root a pattern is read, and of the files that it matches those that are Parquet by name.
#[cfg(feature = "sql")]
#[test]
fn a_pattern_of_parquet_files_reads_those_among_others() {
    let base = tempfile::tempdir().unwrap();
    for name in ["part-0.parquet", "part-1.parquet"] {
        write_tiny_parquet(&base.path().join(name));
    }
    std::fs::write(base.path().join("_SUCCESS"), "").unwrap();
    std::fs::write(base.path().join("README"), "notes").unwrap();
    for (pattern, rows) in [("*", 4), ("part-*", 4), ("*.par*", 4), ("part-0.*", 2)] {
        let read = std::process::Command::new(env!("CARGO_BIN_EXE_lakeleto"))
            .args(["query", "SELECT count(*) AS n FROM t", "-o", "json"])
            .args(["--format", "parquet", "--file"])
            .arg(base.path().join(pattern))
            .output()
            .unwrap();
        let out = String::from_utf8_lossy(&read.stdout).replace([' ', '\n'], "");
        assert!(
            out.contains(&format!("\"n\":{rows}")),
            "{pattern}: {read:?}"
        );
    }
}

/// Under `--root`, nothing outside is read by a path that the system and DataFusion resolve
/// differently: `..` from what is no directory, a name that DataFusion takes for a pattern, and a
/// link among the files of a directory that it lists itself.
#[cfg(all(feature = "sql", unix))]
#[tokio::test]
async fn under_root_the_sql_engine_reads_only_what_was_checked() {
    let base = tempfile::tempdir().unwrap();
    let (root, outside) = (base.path().join("root"), base.path().join("out"));
    std::fs::create_dir_all(root.join("dir")).unwrap();
    std::fs::create_dir(&outside).unwrap();
    std::fs::write(outside.join("t.csv"), "id,v\n1,outside\n").unwrap();
    let inside = "id,v\n1,inside\n";
    std::fs::write(root.join("in.csv"), inside).unwrap();
    // Named as a pattern is, beside what it would match.
    std::fs::write(root.join("a[1].csv"), inside).unwrap();
    std::fs::write(root.join("a1.csv"), "id,v\n1,another\n").unwrap();
    std::os::unix::fs::symlink(outside.join("t.csv"), root.join("link.csv")).unwrap();
    std::os::unix::fs::symlink(outside.join("t.csv"), root.join("dir/link.csv")).unwrap();
    // `deep/../..` is `p` to the system, and as text it is where the root is.
    std::fs::create_dir_all(root.join("p/q/r")).unwrap();
    std::fs::create_dir(root.join("p/out")).unwrap();
    std::fs::write(root.join("p/out/t.csv"), inside).unwrap();
    std::os::unix::fs::symlink(root.join("p/q/r"), root.join("deep")).unwrap();

    let app = || {
        router(
            EngineRegistry::new(Arc::new(LocalReaderEngine::default()))
                .with_sql(Arc::new(lakeleto::engine::sql::DataFusionEngine::new())),
            10_000,
            None,
            Some(std::fs::canonicalize(&root).unwrap()),
            true,
            generic_store(),
        )
    };
    // Each route that the SQL engine answers, and the reader's own beside them.
    let ask = |path: &str, format: Option<&str>| {
        let path: String = url::form_urlencoded::byte_serialize(path.as_bytes()).collect();
        let format = format.map_or(String::new(), |f| format!("&format={f}"));
        let get = |route: &str, rest: &str| {
            Request::builder()
                .uri(format!("/v1/{route}?path={path}{format}{rest}"))
                .body(Body::empty())
                .unwrap()
        };
        [
            get("rows", "&sort=id"),
            get("export", "&fmt=csv&sort=id"),
            get("stats", ""),
            get("preview", ""),
        ]
    };
    let query = |path: &str, format: Option<&str>| {
        let table = serde_json::json!({ "name": "t", "path": path, "format": format });
        let body = serde_json::json!({ "sql": "SELECT * FROM t", "tables": [table] });
        Request::builder()
            .method("POST")
            .uri("/v1/query")
            .header("content-type", "application/json")
            .body(Body::from(body.to_string()))
            .unwrap()
    };
    let (csv, no) = (Some("csv"), None);
    for (path, format, read) in [
        ("in.csv", no, true),
        ("a[1].csv", no, true),
        ("dir/../in.csv", no, true),
        ("deep/../../out/t.csv", no, true),
        ("none/../../out/t.csv", no, false),
        ("in.csv/../../out/t.csv", no, false),
        ("link.csv", no, false),
        ("link.csv/.", no, false),
        ("lin*.csv", no, false),
        ("lin?.csv", no, false),
        ("lin[k].csv", no, false),
        ("dir/*.csv", no, false),
        ("dir", csv, false),
        ("dir/", csv, false),
    ] {
        let mut asked = Vec::from(ask(path, format));
        asked.push(query(path, format));
        for request in asked {
            let what = format!("{} {path}", request.uri().path());
            let r = app().oneshot(request).await.unwrap();
            let status = r.status();
            let body = to_bytes(r.into_body(), usize::MAX).await.unwrap();
            let body = String::from_utf8_lossy(&body);
            assert!(
                !body.contains(",outside") && !body.contains("\"outside\""),
                "{what}: {body}"
            );
            assert!(!body.contains("another"), "{what}: {body}");
            if read {
                assert!(
                    status.is_success() && body.contains("inside"),
                    "{what}: {status} {body}"
                );
            } else {
                let refused = [StatusCode::FORBIDDEN, StatusCode::NOT_FOUND];
                assert!(refused.contains(&status), "{what}: {status} {body}");
                // Nor does the refusal say where the root is.
                assert!(!body.contains("/root"), "{what}: {body}");
            }
        }
    }
}

/// A link to a folder of CSVs reads the files that its own name says, as with no root, and not those that
/// the name of the folder it leads to does.
#[cfg(all(feature = "sql", unix))]
#[tokio::test]
async fn under_root_a_link_to_a_folder_reads_the_files_of_its_own_extension() {
    let base = tempfile::tempdir().unwrap();
    let root = std::fs::canonicalize(base.path()).unwrap();
    for folder in ["v1.2", "blobs"] {
        std::fs::create_dir(root.join(folder)).unwrap();
        std::fs::write(root.join(folder).join("a.csv"), "id\n2\n").unwrap();
    }
    std::fs::write(root.join("blobs/README.txt"), "one, two\nthree\n").unwrap();
    std::os::unix::fs::symlink("v1.2", root.join("current")).unwrap();
    std::os::unix::fs::symlink("blobs", root.join("set.csv")).unwrap();
    for path in ["current", "set.csv"] {
        for confined in [true, false] {
            let app = router(
                EngineRegistry::new(Arc::new(LocalReaderEngine::default()))
                    .with_sql(Arc::new(lakeleto::engine::sql::DataFusionEngine::new())),
                10_000,
                None,
                confined.then(|| root.clone()),
                true,
                generic_store(),
            );
            let uri = format!("/v1/rows?path={}/{path}&format=csv&sort=id", root.display());
            let r = app
                .oneshot(Request::builder().uri(&uri).body(Body::empty()).unwrap())
                .await
                .unwrap();
            let status = r.status();
            let body = to_bytes(r.into_body(), usize::MAX).await.unwrap();
            let body = String::from_utf8_lossy(&body);
            assert!(
                status.is_success() && body.contains(r#""rows":[{"id":2}]"#),
                "{uri} {confined}: {status} {body}"
            );
        }
    }
}

/// A path that is not UTF-8 is another path as text, which nothing has checked: a link can have that
/// name, and lead out. Such a file is not read by SQL, and is refused without its path.
#[cfg(all(feature = "sql", target_os = "linux"))]
#[tokio::test]
async fn under_root_the_sql_engine_reads_no_other_file_for_a_name_that_is_not_utf8() {
    use std::os::unix::{ffi::OsStrExt, fs::symlink};
    let base = tempfile::tempdir().unwrap();
    let (root, outside) = (base.path().join("root"), base.path().join("out"));
    std::fs::create_dir_all(&outside).unwrap();
    std::fs::write(outside.join("t.csv"), "id,v\n1,outside\n").unwrap();
    let latin1 = std::ffi::OsStr::from_bytes(b"caf\xe9");
    std::fs::create_dir_all(root.join(latin1)).unwrap();
    std::fs::write(root.join(latin1).join("t.csv"), "id,v\n1,inside\n").unwrap();
    symlink(&outside, root.join("caf\u{fffd}")).unwrap();
    symlink(root.join(latin1).join("t.csv"), root.join("file.csv")).unwrap();
    symlink(root.join(latin1), root.join("folder")).unwrap();
    let root = std::fs::canonicalize(&root).unwrap();

    for (path, format) in [
        ("file.csv", "csv"),
        ("folder/t.csv", "csv"),
        ("folder", "csv"),
    ] {
        let table = serde_json::json!({ "name": "t", "path": path, "format": format });
        let query = serde_json::json!({ "sql": "SELECT * FROM t", "tables": [table] });
        let get = |uri: String| Request::builder().uri(uri).body(Body::empty()).unwrap();
        for request in [
            get(format!("/v1/rows?path={path}&format={format}&sort=id")),
            get(format!(
                "/v1/export?path={path}&format={format}&fmt=csv&sort=id"
            )),
            Request::builder()
                .method("POST")
                .uri("/v1/query")
                .header("content-type", "application/json")
                .body(Body::from(query.to_string()))
                .unwrap(),
        ] {
            let what = format!("{} {path}", request.uri().path());
            let app = router(
                EngineRegistry::new(Arc::new(LocalReaderEngine::default()))
                    .with_sql(Arc::new(lakeleto::engine::sql::DataFusionEngine::new())),
                10_000,
                None,
                Some(root.clone()),
                true,
                generic_store(),
            );
            let r = app.oneshot(request).await.unwrap();
            let status = r.status();
            let body = to_bytes(r.into_body(), usize::MAX).await.unwrap();
            let body = String::from_utf8_lossy(&body);
            assert_eq!(status, StatusCode::BAD_REQUEST, "{what}: {body}");
            assert!(body.contains("not UTF-8"), "{what}: {body}");
            assert!(!body.contains("/root"), "{what}: {body}");
        }
    }
}

/// Under `--root`, a relative path is the root's on every route that takes one, wherever the
/// server was started: it answers what the same file named absolutely answers, and one that climbs
/// out of the root is refused as any path outside it is.
#[tokio::test]
async fn under_root_a_relative_path_is_the_roots_on_every_route() {
    let base = tempfile::tempdir().unwrap();
    let root = base.path().join("root");
    write_tiny_parquet(&root.join("data/orders.parquet"));
    // Where `..` leads: beside the root, not in it.
    write_tiny_parquet(&base.path().join("secret.parquet"));
    write_tiny_parquet(&base.path().join("data/secret.parquet"));
    let out = root.join("out");
    std::fs::create_dir(&out).unwrap();
    let (_s, store) = temp_store();
    let rooted = || app_writes(Some(&root), &out, store.clone());
    let (_, ws) = send(
        rooted(),
        "POST",
        "/v1/workspaces",
        Some(serde_json::json!({ "name": "rooted" })),
    )
    .await;
    let ws = ws["id"].as_str().unwrap().to_string();

    let canonical = std::fs::canonicalize(&root).unwrap();
    let absolute = (
        canonical.join("data/orders.parquet").display().to_string(),
        canonical.join("data").display().to_string(),
    );
    let ways = [
        (
            "relative",
            ("data/orders.parquet".to_string(), "data".to_string()),
        ),
        ("absolute", absolute.clone()),
        (
            "outside",
            ("../secret.parquet".to_string(), "../data".to_string()),
        ),
    ];
    // Each route, with FILE a table and DIR a directory of them.
    let routes: Vec<(&str, String, Option<&str>)> = vec![
        ("GET", "/v1/schema?path=FILE".into(), None),
        ("GET", "/v1/files?path=FILE".into(), None),
        ("GET", "/v1/info?path=FILE".into(), None),
        ("GET", "/v1/preview?path=FILE".into(), None),
        ("GET", "/v1/profile?path=FILE".into(), None),
        ("GET", "/v1/rows?path=FILE".into(), None),
        ("GET", "/v1/stats?path=FILE".into(), None),
        ("GET", "/v1/export?path=FILE&fmt=csv".into(), None),
        ("HEAD", "/v1/export?path=FILE&fmt=csv".into(), None),
        ("GET", "/v1/diff?left=FILE&right=ABS".into(), None),
        ("GET", "/v1/diff?left=ABS&right=FILE".into(), None),
        ("GET", "/v1/drift?path=DIR".into(), None),
        ("GET", "/v1/list?dir=DIR".into(), None),
        (
            "POST",
            "/v1/query".into(),
            Some(r#"{"sql": "SELECT count(*) AS n FROM t", "file": "FILE"}"#),
        ),
        (
            "POST",
            "/v1/query".into(),
            Some(
                r#"{"sql": "SELECT count(*) AS n FROM o", "tables": [{"name": "o", "path": "FILE"}]}"#,
            ),
        ),
        (
            "POST",
            "/v1/tables".into(),
            Some(r#"{"name": "NAME", "file": "FILE"}"#),
        ),
        (
            "POST",
            "/v1/tables".into(),
            Some(
                r#"{"name": "NAME", "sql": "SELECT * FROM o", "tables": [{"name": "o", "path": "FILE"}]}"#,
            ),
        ),
        (
            "POST",
            format!("/v1/workspaces/{ws}/runs"),
            Some(r#"{"path": "FILE", "limit": 10}"#),
        ),
    ];
    for (i, (method, uri, body)) in routes.iter().enumerate() {
        let mut answers = Vec::new();
        for (way, (file, dir)) in &ways {
            let uri = uri
                .replace("FILE", &enc(file))
                .replace("DIR", &enc(dir))
                .replace("ABS", &enc(&absolute.0));
            let body = body.map(|b| {
                let b = b
                    .replace("FILE", file)
                    .replace("NAME", &format!("t{i}_{way}"));
                serde_json::from_str::<serde_json::Value>(&b).unwrap()
            });
            let (st, json) = send(rooted(), method, &uri, body).await;
            answers.push((st, json));
        }
        let what = format!("{method} {uri} {body:?}");
        let [(relative, why), (absolutely, _), (outside, _)] = &answers[..] else {
            unreachable!()
        };
        assert_eq!(relative, absolutely, "{what}: {why}");
        assert_ne!(*relative, StatusCode::FORBIDDEN, "{what}: {why}");
        assert_eq!(*outside, StatusCode::FORBIDDEN, "{what}");
        // Every route answers a plain table, but SQL needs the engine.
        let needs_sql = body.is_some_and(|b| b.contains("sql"));
        if cfg!(feature = "sql") || !needs_sql {
            assert!(relative.is_success(), "{what}: {relative} {why}");
        }
    }

    // A relative path is the root's even where the server's own directory holds that file.
    let (st, _) = send(rooted(), "GET", "/v1/schema?path=examples/people.csv", None).await;
    assert_eq!(st, StatusCode::NOT_FOUND);
    // With no root, a relative path is the server's own directory's, as it always was.
    let (st, _) = send(app(), "GET", "/v1/schema?path=examples/people.csv", None).await;
    assert_eq!(st, StatusCode::OK);
}

#[tokio::test]
async fn spa_and_healthz_exempt_from_auth() {
    // The page must load (and health checks pass) without a token.
    let r = app_auth("s3cret")
        .oneshot(
            Request::builder()
                .uri("/healthz")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::OK);
    let r = app_auth("s3cret")
        .oneshot(Request::builder().uri("/").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::OK);
}

#[tokio::test]
async fn export_endpoint_returns_csv_attachment() {
    let resp = app()
        .oneshot(
            Request::builder()
                .uri(format!("/v1/export?path={CSV}&fmt=csv"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let dispo = resp
        .headers()
        .get(axum::http::header::CONTENT_DISPOSITION)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    assert!(dispo.contains("attachment"), "disposition was {dispo}");
    let bytes = to_bytes(resp.into_body(), usize::MAX).await.unwrap();
    assert!(String::from_utf8_lossy(&bytes).starts_with("id,name,city,score,active"));
}

// ---- an export is the whole view or refused ---------------------------------------------

/// The most rows `GET /v1/export` holds, as `/v1/engines` states it.
const EXPORT_ROWS: usize = 1_000_000;

/// A Parquet file at `path` of one `Int64` column `n`, holding `0..rows`.
fn write_counting(path: &std::path::Path, rows: usize) {
    use arrow_array::{Int64Array, RecordBatch};
    use arrow_schema::{DataType, Field, Schema};
    let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, false)]));
    let n = Int64Array::from_iter_values(0..rows as i64);
    let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(n)]).unwrap();
    let mut w =
        parquet::arrow::ArrowWriter::try_new(std::fs::File::create(path).unwrap(), schema, None)
            .unwrap();
    w.write(&batch).unwrap();
    w.close().unwrap();
}

/// `GET` `uri` against `app`: the status and the body.
async fn get_body(app: axum::Router, uri: &str) -> (StatusCode, Vec<u8>) {
    let resp = app
        .oneshot(Request::builder().uri(uri).body(Body::empty()).unwrap())
        .await
        .unwrap();
    let status = resp.status();
    let bytes = to_bytes(resp.into_body(), usize::MAX).await.unwrap();
    (status, bytes.to_vec())
}

/// An export holds every row of the view, up to the most an export holds, or none: one row past
/// that is a 413 naming the bound, never that many rows of a larger table, which a dashboard or a
/// spreadsheet would take for the whole of it.
#[tokio::test]
async fn an_export_past_its_row_bound_is_refused_not_cut() {
    let dir = tempfile::tempdir().unwrap();
    let at_bound = dir.path().join("at_bound.parquet");
    let past_bound = dir.path().join("past_bound.parquet");
    write_counting(&at_bound, EXPORT_ROWS);
    write_counting(&past_bound, EXPORT_ROWS + 1);

    let uri = |path: &std::path::Path| format!("/v1/export?path={}&fmt=csv", path.display());
    let (status, body) = get_body(app(), &uri(&at_bound)).await;
    assert_eq!(status, StatusCode::OK);
    let text = String::from_utf8(body).unwrap();
    assert_eq!(
        text.lines().count(),
        EXPORT_ROWS + 1,
        "a header and every row"
    );
    assert_eq!(text.lines().last(), Some("999999"));

    let (status, body) = get_body(app(), &uri(&past_bound)).await;
    let why = String::from_utf8_lossy(&body);
    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE, "{why}");
    assert!(why.contains("more than 1000000 rows"), "{why}");
    assert!(!why.starts_with("n\n"), "no part of the export is sent");
}

/// A sorted or filtered view that the engine sorted or filtered over part of its table (the
/// local reader's working set, with no SQL engine to read it whole) cannot be proved whole, so
/// its export is refused; the same view unsorted and unfiltered is read whole, and exports.
#[tokio::test]
async fn an_export_of_a_view_read_over_part_of_its_table_is_refused() {
    let small_set = || {
        let mut local = LocalReaderEngine::default();
        local.scan_cap = 5;
        let read: Arc<dyn Engine> = Arc::new(local);
        router(
            EngineRegistry::new(read),
            10_000,
            None,
            None,
            true,
            generic_store(),
        )
    };
    for view in ["sort=id&desc=true", "filter=id%3Agt%3A0"] {
        let (status, body) = get_body(
            small_set(),
            &format!("/v1/export?path={CSV}&fmt=csv&{view}"),
        )
        .await;
        let why = String::from_utf8_lossy(&body);
        assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE, "{view}: {why}");
        assert!(why.contains("first 5 rows"), "{view}: {why}");
    }
    let (status, body) = get_body(small_set(), &format!("/v1/export?path={CSV}&fmt=csv")).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        String::from_utf8(body).unwrap().lines().count(),
        9,
        "a header and 8 rows"
    );
}

/// What a release server does: a sorted or filtered view goes to the SQL engine, which sorts and
/// filters the whole table, so it is never refused for being read over part of it. A sorted view
/// of the whole table is refused past the cap and exports at it, and a filtered view of a table
/// past the cap exports whole when it is under it.
#[tokio::test]
#[cfg(feature = "sql")]
async fn an_export_through_the_sql_engine_is_whole_or_past_its_bound() {
    let dir = tempfile::tempdir().unwrap();
    let at_bound = dir.path().join("at_bound.parquet");
    let past_bound = dir.path().join("past_bound.parquet");
    write_counting(&at_bound, EXPORT_ROWS);
    write_counting(&past_bound, EXPORT_ROWS + 1);
    let uri = |path: &std::path::Path, view: &str| {
        format!("/v1/export?path={}&fmt=csv&{view}", path.display())
    };

    let (status, body) = get_body(app_sql(), &uri(&past_bound, "sort=n&desc=true")).await;
    let why = String::from_utf8_lossy(&body);
    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE, "{why}");
    assert!(why.contains("more than 1000000 rows"), "{why}");

    let (status, body) = get_body(app_sql(), &uri(&at_bound, "sort=n&desc=true")).await;
    assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&body));
    let text = String::from_utf8(body).unwrap();
    assert_eq!(
        text.lines().count(),
        EXPORT_ROWS + 1,
        "a header and every row"
    );
    assert_eq!(
        text.lines().nth(1),
        Some("999999"),
        "sorted over the whole table"
    );
    assert_eq!(text.lines().last(), Some("0"));

    let (status, body) = get_body(app_sql(), &uri(&past_bound, "filter=n%3Alt%3A10")).await;
    assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&body));
    let text = String::from_utf8(body).unwrap();
    assert_eq!(text.lines().count(), 11, "a header and ten rows: {text}");
}

// ---- result encoding: JSON by default, Arrow IPC on request ---------------------------

const ARROW_MIME: &str = "application/vnd.apache.arrow.stream";

/// Like [`get_raw`] but with an explicit `Accept` (or none at all). Returns status,
/// content-type, the response headers, and the body bytes.
async fn get_accept(
    uri: &str,
    accept: Option<&str>,
) -> (StatusCode, String, axum::http::HeaderMap, Vec<u8>) {
    let mut builder = Request::builder().uri(uri);
    if let Some(a) = accept {
        builder = builder.header(axum::http::header::ACCEPT, a);
    }
    let resp = app()
        .oneshot(builder.body(Body::empty()).unwrap())
        .await
        .unwrap();
    let status = resp.status();
    let headers = resp.headers().clone();
    let ct = headers
        .get(axum::http::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_string();
    let bytes = to_bytes(resp.into_body(), usize::MAX)
        .await
        .unwrap()
        .to_vec();
    (status, ct, headers, bytes)
}

fn header(headers: &axum::http::HeaderMap, name: &str) -> String {
    headers
        .get(name)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_string()
}

#[tokio::test]
async fn rows_without_accept_stay_json() {
    // No `Accept` at all — a plain `curl`, and the shape every existing client depends on.
    for uri in [
        format!("/v1/preview?path={CSV}&limit=2"),
        format!("/v1/rows?path={CSV}&limit=2"),
    ] {
        let (status, ct, _, body) = get_accept(&uri, None).await;
        assert_eq!(status, StatusCode::OK, "{uri}");
        assert!(
            ct.starts_with("application/json"),
            "{uri} content-type: {ct}"
        );
        let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(json["num_rows"].as_u64().unwrap(), 2, "{uri}");
    }
}

#[tokio::test]
async fn rows_with_wildcard_accept_stay_json() {
    // THE SPA REGRESSION GUARD. `frontend/src/api.ts` sends no `Accept` of its own, so the
    // browser supplies `*/*` and the code unconditionally calls `r.json()`. If `*/*` ever
    // negotiates to Arrow, every grid, preview and query in the UI breaks at once.
    for accept in ["*/*", "application/json", "text/html,*/*;q=0.8"] {
        let (status, ct, _, body) =
            get_accept(&format!("/v1/preview?path={CSV}&limit=2"), Some(accept)).await;
        assert_eq!(status, StatusCode::OK, "Accept: {accept}");
        assert!(
            ct.starts_with("application/json"),
            "Accept: {accept} got content-type {ct}"
        );
        let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(json["rows"].as_array().unwrap().len(), 2);
    }
}

#[tokio::test]
async fn preview_with_the_arrow_token_returns_an_ipc_stream() {
    let (status, ct, headers, body) =
        get_accept(&format!("/v1/preview?path={CSV}&limit=3"), Some(ARROW_MIME)).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(ct, ARROW_MIME, "content-type was {ct}");
    // The body is a real Arrow IPC stream, not JSON that happens to be labelled binary.
    let rb = lakeleto::render::from_arrow_ipc(&body).expect("body parses as an IPC stream");
    assert_eq!(rb.num_rows(), 3);
    assert_eq!(rb.schema.fields().len(), 5);
    assert_eq!(rb.schema.field(0).name(), "id");
    // `capped` has no JSON body to ride on here, so it travels as a header.
    assert_eq!(header(&headers, "x-lakeleto-capped"), "false");
}

#[tokio::test]
async fn an_empty_arrow_window_keeps_its_columns() {
    // The JSON arm reports `columns` explicitly; the Arrow arm has to carry them in the
    // stream's schema message, with no batch to infer them from.
    let (status, ct, _, body) =
        get_accept(&format!("/v1/preview?path={CSV}&limit=0"), Some(ARROW_MIME)).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(ct, ARROW_MIME);
    let rb = lakeleto::render::from_arrow_ipc(&body).unwrap();
    assert_eq!(rb.num_rows(), 0);
    assert_eq!(rb.schema.fields().len(), 5);
}

#[tokio::test]
async fn rows_arrow_arm_carries_the_window_counts_in_headers() {
    // Everything `RowsWindow` states inline in JSON — the numbers the virtual scrollbar is
    // sized from — must still reach a client that asked for Arrow.
    let uri = format!("/v1/rows?path={CSV}&offset=1&limit=2");
    let (_, _, json_headers, json_body) = get_accept(&uri, None).await;
    assert!(
        header(&json_headers, "x-lakeleto-offset").is_empty(),
        "JSON arm adds no sidecars"
    );
    let json: serde_json::Value = serde_json::from_slice(&json_body).unwrap();

    let (status, ct, headers, body) = get_accept(&uri, Some(ARROW_MIME)).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(ct, ARROW_MIME);
    let rb = lakeleto::render::from_arrow_ipc(&body).unwrap();
    assert_eq!(rb.num_rows(), 2);

    // The headers say exactly what the JSON body says, field for field.
    assert_eq!(
        header(&headers, "x-lakeleto-offset"),
        json["offset"].to_string()
    );
    assert_eq!(
        header(&headers, "x-lakeleto-num-rows"),
        json["num_rows"].to_string()
    );
    assert_eq!(
        header(&headers, "x-lakeleto-matched-rows"),
        json["matched_rows"].to_string()
    );
    assert_eq!(
        header(&headers, "x-lakeleto-total-known"),
        json["total_known"].to_string()
    );
    assert_eq!(
        header(&headers, "x-lakeleto-scanned-rows"),
        json["scanned_rows"].to_string()
    );
    assert_eq!(
        header(&headers, "x-lakeleto-bounded"),
        json["bounded"].to_string()
    );
    // Booleans are spelled "true"/"false", not 1/0.
    assert!(matches!(
        header(&headers, "x-lakeleto-bounded").as_str(),
        "true" | "false"
    ));
}

#[tokio::test]
async fn an_unknown_accept_is_answered_with_json_never_406() {
    // Negotiation cannot fail: the IPC codec is always compiled, and JSON always answers.
    let (status, ct, _, _) = get_accept(
        &format!("/v1/preview?path={CSV}&limit=1"),
        Some("application/x-nonsense"),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert!(ct.starts_with("application/json"), "content-type was {ct}");
}

// ---- workspaces -----------------------------------------------------------------------

async fn send(
    app: axum::Router,
    method: &str,
    uri: &str,
    body: Option<serde_json::Value>,
) -> (StatusCode, serde_json::Value) {
    let builder = Request::builder().method(method).uri(uri);
    let req = match body {
        Some(v) => builder
            .header("content-type", "application/json")
            .body(Body::from(v.to_string()))
            .unwrap(),
        None => builder.body(Body::empty()).unwrap(),
    };
    let resp = app.oneshot(req).await.unwrap();
    let status = resp.status();
    let bytes = to_bytes(resp.into_body(), usize::MAX).await.unwrap();
    let json = serde_json::from_slice(&bytes).unwrap_or(serde_json::Value::Null);
    (status, json)
}

#[tokio::test]
async fn workspace_crud_run_history_and_cached_result() {
    let dir = tempfile::tempdir().unwrap();
    let store: Arc<dyn WorkspaceStore> = Arc::new(LocalStore::at(dir.path()).unwrap());

    // create
    let (st, ws) = send(
        app_store(store.clone()),
        "POST",
        "/v1/workspaces",
        Some(serde_json::json!({ "name": "demo" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let id = ws["id"].as_str().unwrap().to_string();
    assert_eq!(ws["name"], "demo");

    // save a connection onto it
    let mut doc = ws.clone();
    doc["connections"] = serde_json::json!([{ "id": "c1", "label": "people", "path": CSV }]);
    let (st, saved) = send(
        app_store(store.clone()),
        "PUT",
        &format!("/v1/workspaces/{id}"),
        Some(doc),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(saved["connections"].as_array().unwrap().len(), 1);

    // run a scan of the CSV → recorded, and cached because this run asks to be
    let (st, run) = send(
        app_store(store.clone()),
        "POST",
        &format!("/v1/workspaces/{id}/runs"),
        Some(serde_json::json!({ "path": CSV, "limit": 100, "preview": 3, "cache": true })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "run resp: {run}");
    assert_eq!(run["run"]["status"], "ok");
    assert_eq!(run["num_rows"].as_u64().unwrap(), 3, "preview window");
    assert_eq!(run["run"]["cached"], true, "opted in, so it is cached");
    let run_id = run["run"]["id"].as_str().unwrap().to_string();

    // history carries the run
    let (st, hist) = send(
        app_store(store.clone()),
        "GET",
        &format!("/v1/workspaces/{id}/history"),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(hist["history"].as_array().unwrap().len(), 1);

    // the cached result re-opens without re-running (full scan, 8 rows in people.csv)
    let (st, res) = send(
        app_store(store.clone()),
        "GET",
        &format!("/v1/workspaces/{id}/runs/{run_id}?limit=100"),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(res["num_rows"].as_u64().unwrap(), 8);

    // delete → gone
    let (st, _) = send(
        app_store(store.clone()),
        "DELETE",
        &format!("/v1/workspaces/{id}"),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let (st, _) = send(
        app_store(store.clone()),
        "GET",
        &format!("/v1/workspaces/{id}"),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::NOT_FOUND);
}

/// A saved query and a run keep the flattening their SQL was written against, so reopening either
/// runs it again over the columns it named — `"user.name"` does not exist unflattened.
#[tokio::test]
async fn saved_queries_and_runs_keep_their_flattening() {
    let dir = tempfile::tempdir().unwrap();
    let store: Arc<dyn WorkspaceStore> = Arc::new(LocalStore::at(dir.path()).unwrap());
    let (_, ws) = send(
        app_store(store.clone()),
        "POST",
        "/v1/workspaces",
        Some(serde_json::json!({ "name": "flat" })),
    )
    .await;
    let id = ws["id"].as_str().unwrap().to_string();

    let mut doc = ws.clone();
    doc["saved_queries"] = serde_json::json!([{
        "id": "q1", "name": "names", "sql": "SELECT \"user.name\" FROM t", "flatten": "all"
    }]);
    let (st, _) = send(
        app_store(store.clone()),
        "PUT",
        &format!("/v1/workspaces/{id}"),
        Some(doc),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let (_, reread) = send(
        app_store(store.clone()),
        "GET",
        &format!("/v1/workspaces/{id}"),
        None,
    )
    .await;
    assert_eq!(reread["saved_queries"][0]["flatten"], "all", "{reread}");

    let data = write_nested_people(dir.path());
    let runs = format!("/v1/workspaces/{id}/runs");
    let (st, run) = send(
        app_store(store.clone()),
        "POST",
        &runs,
        Some(serde_json::json!({ "path": data, "flatten": "all", "preview": 5 })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{run}");
    assert_eq!(run["run"]["flatten"], "all");
    assert_eq!(column_names(&run), ["id", "user.name", "user.geo.lat"]);
    let (_, plain) = send(
        app_store(store.clone()),
        "POST",
        &runs,
        Some(serde_json::json!({ "path": data, "preview": 1 })),
    )
    .await;
    assert!(plain["run"].get("flatten").is_none(), "{plain}");

    let (_, hist) = send(
        app_store(store.clone()),
        "GET",
        &format!("/v1/workspaces/{id}/history"),
        None,
    )
    .await;
    let recorded: Vec<_> = hist["history"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r["flatten"].clone())
        .collect();
    assert!(recorded.contains(&serde_json::json!("all")), "{hist}");
}

/// A run read at an explicit records path says so in its record, as it does for flattening:
/// the path decides which rows and columns its SQL sees.
#[tokio::test]
async fn runs_record_the_records_path_they_read_at() {
    let dir = tempfile::tempdir().unwrap();
    let store: Arc<dyn WorkspaceStore> = Arc::new(LocalStore::at(dir.path()).unwrap());
    let (_, ws) = send(
        app_store(store.clone()),
        "POST",
        "/v1/workspaces",
        Some(serde_json::json!({ "name": "paths" })),
    )
    .await;
    let runs = format!("/v1/workspaces/{}/runs", ws["id"].as_str().unwrap());
    let data = dir.path().join("two.json");
    std::fs::write(
        &data,
        r#"{"users": [{"a": 1}], "groups": [{"b": 2}, {"b": 3}]}"#,
    )
    .unwrap();
    let data = data.to_str().unwrap();

    let (st, run) = send(
        app_store(store.clone()),
        "POST",
        &runs,
        Some(serde_json::json!({ "path": data, "json_path": "groups", "preview": 5 })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{run}");
    assert_eq!(
        run["run"]["json_path"], "/groups",
        "recorded as the pointer it read"
    );
    assert_eq!(column_names(&run), ["b"]);
    // `""` is a path too — the whole document, unwrapped by nothing — so it is recorded, empty,
    // not dropped as if the run had none: the app refuses to reopen either kind as detection.
    let (st, whole) = send(
        app_store(store.clone()),
        "POST",
        &runs,
        Some(serde_json::json!({ "path": data, "json_path": "", "preview": 1 })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{whole}");
    assert_eq!(whole["run"]["json_path"], "", "{whole}");
    assert_eq!(column_names(&whole), ["users", "groups"]);
    let (_, plain) = send(
        app_store(store.clone()),
        "POST",
        &runs,
        Some(serde_json::json!({ "path": data, "preview": 1 })),
    )
    .await;
    assert!(plain["run"].get("json_path").is_none(), "{plain}");

    // A saved query keeps the path its SQL was written against — the empty one too, which is a
    // path (the whole document), not the absence of one.
    let id = ws["id"].as_str().unwrap();
    let mut doc = ws.clone();
    doc["saved_queries"] = serde_json::json!([
        { "id": "q1", "name": "groups", "sql": "SELECT b FROM t", "json_path": "/groups" },
        { "id": "q2", "name": "whole", "sql": "SELECT users FROM t", "json_path": "" },
        { "id": "q3", "name": "detected", "sql": "SELECT * FROM t" }
    ]);
    let (st, _) = send(
        app_store(store.clone()),
        "PUT",
        &format!("/v1/workspaces/{id}"),
        Some(doc),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let (_, reread) = send(
        app_store(store.clone()),
        "GET",
        &format!("/v1/workspaces/{id}"),
        None,
    )
    .await;
    let saved = &reread["saved_queries"];
    assert_eq!(saved[0]["json_path"], "/groups", "{reread}");
    assert_eq!(saved[1]["json_path"], "", "{reread}");
    assert!(saved[2].get("json_path").is_none(), "{reread}");
}

/// A saved query's `viz` (protocol 1.4) is the web app's: the server keeps it verbatim through a
/// save and a fetch, whatever its shape, and a query saved without one comes back without the key.
#[tokio::test]
async fn workspace_keeps_a_saved_querys_viz_verbatim() {
    let dir = tempfile::tempdir().unwrap();
    let store: Arc<dyn WorkspaceStore> = Arc::new(LocalStore::at(dir.path()).unwrap());
    let (st, ws) = send(
        app_store(store.clone()),
        "POST",
        "/v1/workspaces",
        Some(serde_json::json!({ "name": "charts" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let id = ws["id"].as_str().unwrap().to_string();

    // A shape the server has never heard of, nested, with a key it does not know: kept as is.
    let viz = serde_json::json!({
        "view": "chart",
        "chart": { "kind": "bar", "x": "city", "y": "revenue" },
        "later": { "palette": ["a", "b"], "stacked": true, "n": 2.5 }
    });
    let mut doc = ws.clone();
    doc["saved_queries"] = serde_json::json!([
        { "id": "q1", "name": "revenue by city", "sql": "SELECT city, sum(amount) AS revenue FROM t GROUP BY city", "viz": viz },
        { "id": "q2", "name": "plain", "sql": "SELECT * FROM t" }
    ]);
    let (st, saved) = send(
        app_store(store.clone()),
        "PUT",
        &format!("/v1/workspaces/{id}"),
        Some(doc),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "save: {saved}");

    let (st, got) = send(
        app_store(store.clone()),
        "GET",
        &format!("/v1/workspaces/{id}"),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let queries = got["saved_queries"].as_array().unwrap();
    assert_eq!(queries[0]["viz"], viz, "kept verbatim");
    assert!(
        queries[1].as_object().unwrap().get("viz").is_none(),
        "a query without a chart has no viz key: {}",
        queries[1]
    );
}

#[tokio::test]
async fn workspace_export_import_round_trip() {
    let dir = tempfile::tempdir().unwrap();
    let store: Arc<dyn WorkspaceStore> = Arc::new(LocalStore::at(dir.path()).unwrap());
    let (_s, ws) = send(
        app_store(store.clone()),
        "POST",
        "/v1/workspaces",
        Some(serde_json::json!({ "name": "exp" })),
    )
    .await;
    let id = ws["id"].as_str().unwrap().to_string();
    send(
        app_store(store.clone()),
        "POST",
        &format!("/v1/workspaces/{id}/runs"),
        Some(serde_json::json!({ "path": CSV, "limit": 10 })),
    )
    .await;

    let (st, bundle) = send(
        app_store(store.clone()),
        "GET",
        &format!("/v1/workspaces/{id}/export"),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(bundle["bundle_version"], 1);
    assert_eq!(bundle["history"].as_array().unwrap().len(), 1);

    let (st, imported) = send(
        app_store(store.clone()),
        "POST",
        "/v1/workspaces/import",
        Some(bundle.clone()),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_ne!(
        imported["id"],
        serde_json::json!(id),
        "import mints a fresh id"
    );
    assert_eq!(imported["name"], "exp");
}

#[tokio::test]
async fn workspace_run_against_missing_workspace_is_not_found() {
    // A run against a workspace id that doesn't exist must 404 BEFORE any engine work — the
    // query is never executed (its record could not be stored anywhere).
    let (st, _) = send(
        app(),
        "POST",
        "/v1/workspaces/ws-does-not-exist/runs",
        Some(serde_json::json!({ "path": CSV, "limit": 10 })),
    )
    .await;
    assert_eq!(st, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn workspace_run_is_confined_by_root() {
    let ws_dir = tempfile::tempdir().unwrap();
    let store: Arc<dyn WorkspaceStore> = Arc::new(LocalStore::at(ws_dir.path()).unwrap());
    // A root that does NOT contain the CSV.
    let root = tempfile::tempdir().unwrap();
    let read: Arc<dyn Engine> = Arc::new(LocalReaderEngine::default());
    let confined = router(
        EngineRegistry::new(read),
        10_000,
        None,
        Some(std::fs::canonicalize(root.path()).unwrap()),
        true,
        store,
    );
    // A run pointing at the out-of-root CSV is refused (confine_entry, before any store access).
    let (st, _) = send(
        confined,
        "POST",
        "/v1/workspaces/ws-x/runs",
        Some(serde_json::json!({ "path": CSV, "limit": 10 })),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn workspace_history_sync_and_raw_result_round_trip() {
    let dir = tempfile::tempdir().unwrap();
    let store: Arc<dyn WorkspaceStore> = Arc::new(LocalStore::at(dir.path()).unwrap());

    let (_, ws) = send(
        app_store(store.clone()),
        "POST",
        "/v1/workspaces",
        Some(serde_json::json!({ "name": "sync" })),
    )
    .await;
    let id = ws["id"].as_str().unwrap().to_string();

    // Sync-append a run record produced elsewhere (no engine work on this server).
    let rec = serde_json::json!({
        "id": "run-ext-1", "at_ms": 7, "sql": "SELECT * FROM t",
        "source_path": "/elsewhere/t.csv", "status": "ok", "row_count": 8,
        "duration_ms": 3, "cached": true
    });
    let (st, _) = send(
        app_store(store.clone()),
        "POST",
        &format!("/v1/workspaces/{id}/history"),
        Some(rec),
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    // Upload the run's raw Parquet result (a real file, made through the OSS pipeline)…
    let source = lakeleto::Source::resolve(CSV, None).unwrap();
    let rb = LocalReaderEngine::default()
        .preview(&RequestContext::detached(), &source, 10)
        .unwrap();
    let parquet = lakeleto::render::to_parquet(&rb).unwrap();
    let put = Request::builder()
        .method("PUT")
        .uri(format!("/v1/workspaces/{id}/runs/run-ext-1/result"))
        .header("content-type", "application/vnd.apache.parquet")
        .body(Body::from(parquet.clone()))
        .unwrap();
    let resp = app_store(store.clone()).oneshot(put).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    // …garbage bytes are parse-rejected, never cached…
    let bad = Request::builder()
        .method("PUT")
        .uri(format!("/v1/workspaces/{id}/runs/run-ext-1/result"))
        .body(Body::from("not parquet"))
        .unwrap();
    let resp = app_store(store.clone()).oneshot(bad).await.unwrap();
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);

    // …the raw download round-trips byte-for-byte…
    let get = Request::builder()
        .method("GET")
        .uri(format!("/v1/workspaces/{id}/runs/run-ext-1/result"))
        .body(Body::empty())
        .unwrap();
    let resp = app_store(store.clone()).oneshot(get).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let dl = to_bytes(resp.into_body(), usize::MAX).await.unwrap();
    assert_eq!(dl.as_ref(), parquet.as_slice());

    // …and the windowed JSON view reads the synced cache like a locally-run result.
    let (st, rows) = send(
        app_store(store.clone()),
        "GET",
        &format!("/v1/workspaces/{id}/runs/run-ext-1?limit=3"),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(rows["num_rows"], 3);
    assert_eq!(rows["rows"][0]["name"], "Ada");
}

#[tokio::test]
async fn a_run_does_not_cache_its_result_unless_asked() {
    // A query result is dataset content, and the store is a trait — with a RemoteStore configured
    // this handler would upload those rows off the machine. So caching is stated per run, and the
    // history record reports what was actually written rather than what the caller hoped for.
    // Keep the `TempDir` alive for the test body: `tempdir().path()` alone would delete the
    // directory the moment the temporary drops, leaving `LocalStore` pointed at nothing.
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(LocalStore::at(dir.path()).unwrap()) as Arc<dyn WorkspaceStore>;
    let (_, ws) = send(
        app_store(store.clone()),
        "POST",
        "/v1/workspaces",
        Some(serde_json::json!({ "name": "no-cache" })),
    )
    .await;
    let id = ws["id"].as_str().unwrap().to_string();

    let (st, run) = send(
        app_store(store.clone()),
        "POST",
        &format!("/v1/workspaces/{id}/runs"),
        Some(serde_json::json!({ "path": CSV, "limit": 100, "preview": 3 })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "the run itself still succeeds: {run}");
    assert_eq!(run["num_rows"].as_u64().unwrap(), 3, "rows still come back");
    assert_eq!(
        run["run"]["cached"], false,
        "the record must not claim a result the store was never given"
    );
    let run_id = run["run"]["id"].as_str().unwrap().to_string();

    // The run is in history — not caching a result is not the same as not recording the run.
    let (st, hist) = send(
        app_store(store.clone()),
        "GET",
        &format!("/v1/workspaces/{id}/history"),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(hist["history"].as_array().unwrap().len(), 1);

    // But there is nothing to re-open, because nothing was written.
    let (st, _) = send(
        app_store(store.clone()),
        "GET",
        &format!("/v1/workspaces/{id}/runs/{run_id}?limit=100"),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::NOT_FOUND, "no result bytes were stored");
}

#[tokio::test]
async fn rows_endpoint_supports_the_full_filter_vocabulary() {
    // people.csv: 8 rows; `score` is null for Linus and Barbara; two Londoners; two New Yorkers.
    for (filter, want, why) in [
        (
            "city:notcontains:London",
            6,
            "the six who are not in London",
        ),
        ("name:startswith:A", 2, "Ada, Alan"),
        ("name:endswith:a", 2, "Ada, Barbara"),
        ("name:endswith:e", 2, "Grace, Katherine"),
        ("city:in:London,Helsinki", 3, "two Londoners plus Linus"),
        ("city:in:London,%20Helsinki", 3, "list members are trimmed"),
        ("score:isnull:", 2, "Linus and Barbara have no score"),
        ("score:notnull:", 6, "the complement of the nulls"),
        ("score:isnull", 2, "a unary filter needs no trailing colon"),
        (
            "city:in:",
            0,
            "an empty list matches nothing rather than everything",
        ),
    ] {
        let (status, json) = get_json(&format!("/v1/rows?path={CSV}&filter={filter}")).await;
        assert_eq!(status, StatusCode::OK, "{filter}");
        assert_eq!(
            json["matched_rows"].as_u64().unwrap(),
            want,
            "{filter} should match {why}"
        );
    }
}

#[tokio::test]
async fn a_negative_text_filter_does_not_match_null_cells() {
    // The subtle one. `city` is never null here, but `score` is — and "does not contain 9" must
    // not quietly report the rows whose score is unknown as satisfying it. Both `contains` and
    // `notcontains` are false on a null, so the two partition the NON-null rows, not all rows.
    let (_, has) = get_json(&format!("/v1/rows?path={CSV}&filter=score:contains:9")).await;
    let (_, has_not) = get_json(&format!("/v1/rows?path={CSV}&filter=score:notcontains:9")).await;
    let (_, not_null) = get_json(&format!("/v1/rows?path={CSV}&filter=score:notnull:")).await;
    let n = |v: &serde_json::Value| v["matched_rows"].as_u64().unwrap();
    assert_eq!(
        n(&has) + n(&has_not),
        n(&not_null),
        "contains + notcontains must cover exactly the non-null rows"
    );
}

#[tokio::test]
async fn export_renders_every_advertised_format() {
    for (fmt, ext, mime, probe) in [
        ("csv", "csv", "text/csv", "id,name,city"),
        ("tsv", "tsv", "text/tab-separated-values", "id\tname\tcity"),
        ("ndjson", "ndjson", "application/x-ndjson", "{\"id\":1"),
        ("json", "json", "application/json", "[{"),
    ] {
        let r = app()
            .oneshot(
                Request::builder()
                    .uri(format!("/v1/export?path={CSV}&fmt={fmt}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(r.status(), StatusCode::OK, "fmt={fmt}");
        let headers = r.headers().clone();
        assert_eq!(headers["content-type"], mime, "fmt={fmt}");
        assert!(
            headers["content-disposition"]
                .to_str()
                .unwrap()
                .ends_with(&format!(".{ext}\"")),
            "fmt={fmt}: filename should carry the right extension"
        );
        let body =
            String::from_utf8(to_bytes(r.into_body(), usize::MAX).await.unwrap().to_vec()).unwrap();
        assert!(
            body.contains(probe),
            "fmt={fmt} body was: {}",
            &body[..80.min(body.len())]
        );
    }

    // NDJSON is one object per line, which is the entire reason to offer it over `json`.
    let r = app()
        .oneshot(
            Request::builder()
                .uri(format!("/v1/export?path={CSV}&fmt=ndjson"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let body =
        String::from_utf8(to_bytes(r.into_body(), usize::MAX).await.unwrap().to_vec()).unwrap();
    let lines: Vec<&str> = body.lines().filter(|l| !l.trim().is_empty()).collect();
    assert_eq!(lines.len(), 8, "one line per row");
    for l in lines {
        serde_json::from_str::<serde_json::Value>(l).expect("each line parses on its own");
    }
}

/// A JSON document read whole is one row whose columns are lists of records. Arrow's CSV writer
/// refuses a nested column, so that view could be read but not exported as CSV or TSV; each nested
/// cell is written as the JSON the grid shows for it.
#[tokio::test]
async fn export_writes_a_nested_column_as_json_text() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("two.json");
    std::fs::write(
        &path,
        r#"{"users":[{"a":1}],"groups":[{"b":2},{"b":3}],"note":"x"}"#,
    )
    .unwrap();
    let p = path.display();
    for (fmt, want) in [
        (
            "csv",
            "users,groups,note\n\"[{\"\"a\"\":1}]\",\"[{\"\"b\"\":2},{\"\"b\"\":3}]\",x\n",
        ),
        (
            "tsv",
            "users\tgroups\tnote\n\"[{\"\"a\"\":1}]\"\t\"[{\"\"b\"\":2},{\"\"b\"\":3}]\"\tx\n",
        ),
    ] {
        let r = app()
            .oneshot(
                Request::builder()
                    .uri(format!("/v1/export?path={p}&json_path=&fmt={fmt}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let status = r.status();
        let body =
            String::from_utf8(to_bytes(r.into_body(), usize::MAX).await.unwrap().to_vec()).unwrap();
        assert_eq!(status, StatusCode::OK, "fmt={fmt}: {body}");
        assert_eq!(body, want, "fmt={fmt}");
    }
}

/// A router with the SQL engine wired, which is what a real `serve --features sql` is. It matters
/// for filters specifically: the engine registry routes any non-plain window over a format
/// DataFusion can read — i.e. every filtered scan of a CSV/Parquet source — to DataFusion, so the
/// SQL `WHERE` builder, not the Arrow kernel path, answers them.
#[cfg(feature = "sql")]
fn app_sql() -> axum::Router {
    let read: Arc<dyn Engine> = Arc::new(LocalReaderEngine::default());
    let sql: Arc<dyn Engine> = Arc::new(lakeleto::engine::sql::DataFusionEngine::new());
    router(
        EngineRegistry::new(read).with_sql(sql),
        10_000,
        None,
        None,
        true,
        generic_store(),
    )
}

#[tokio::test]
#[cfg(feature = "sql")]
async fn the_two_filter_implementations_agree() {
    // There are two implementations of every operator — Arrow compute kernels in `column_mask`
    // and generated SQL in `where_clause` — and which one runs depends on how the binary was
    // built. If they disagree, the same filter shows different rows to different users, which is
    // worse than either being wrong on its own.
    for filter in [
        "city:contains:London",
        "city:notcontains:London",
        "name:startswith:A",
        "name:endswith:a",
        "city:in:London,Helsinki",
        "city:in:",
        "score:isnull:",
        "score:notnull:",
        "score:gt:88",
        "name:eq:Ada",
        "name:ne:Ada",
        // LIKE metacharacters, matched literally. No fixture value contains `%` or `_`, so each of
        // these matches ZERO rows on the Arrow path — and an unescaped SQL translation would turn
        // them into wildcards matching everything, which is exactly the divergence this test
        // exists to catch. (`%25` is a literal `%` after URI decoding.)
        "name:contains:_",
        "city:contains:%25",
        "name:startswith:_",
        "name:endswith:%25",
        "city:notcontains:%25", // …and its negation must then match all 8, not zero
    ] {
        let uri = format!("/v1/rows?path={CSV}&filter={filter}&limit=100");
        let (s_local, local) = get_json(&uri).await;
        let r = app_sql()
            .oneshot(Request::builder().uri(&uri).body(Body::empty()).unwrap())
            .await
            .unwrap();
        let s_sql = r.status();
        let sql: serde_json::Value =
            serde_json::from_slice(&to_bytes(r.into_body(), usize::MAX).await.unwrap()).unwrap();
        assert_eq!(s_local, StatusCode::OK, "{filter} (local): {local}");
        assert_eq!(s_sql, StatusCode::OK, "{filter} (sql): {sql}");
        // The full row-id sets, not just the counts — two implementations can disagree while
        // matching the same NUMBER of rows, and equal counts would mask exactly that.
        let ids = |v: &serde_json::Value| -> Vec<i64> {
            let mut ids: Vec<i64> = v["rows"]
                .as_array()
                .unwrap()
                .iter()
                .map(|r| r["id"].as_i64().unwrap())
                .collect();
            ids.sort_unstable();
            ids
        };
        assert_eq!(
            ids(&local),
            ids(&sql),
            "{filter}: the two engines selected different rows"
        );
        assert_eq!(
            local["matched_rows"], sql["matched_rows"],
            "{filter}: local matched {} but sql matched {}",
            local["matched_rows"], sql["matched_rows"]
        );
    }
}

/// `GET` `uri` against `app` — [`get_json`] for a router other than the default one.
#[cfg(feature = "sql")]
async fn get_json_from(app: axum::Router, uri: &str) -> (StatusCode, serde_json::Value) {
    let resp = app
        .oneshot(Request::builder().uri(uri).body(Body::empty()).unwrap())
        .await
        .unwrap();
    let status = resp.status();
    let bytes = to_bytes(resp.into_body(), usize::MAX).await.unwrap();
    let json = serde_json::from_slice(&bytes).unwrap_or(serde_json::Value::Null);
    (status, json)
}

/// A JSON grid in a `sql` build — what every release binary and the Docker image are.
///
/// The API used to send every sorted or filtered window to DataFusion, which could not
/// register JSON then, so sorting or filtering *any* column of a `.json`/`.ndjson` file failed
/// with "the `sql` engine cannot read json sources yet" — in the builds users download, while the
/// lean build (no SQL engine, so the local reader answered) worked. The default `app()` has no SQL
/// engine, which is why no test saw it. DataFusion now reads JSON through the local reader, so the
/// sorted and filtered windows here go through SQL — and both builds must give the same answer.
#[tokio::test]
#[cfg(feature = "sql")]
async fn json_grid_sorts_filters_and_exports_with_sql_compiled_in() {
    let dir = tempfile::tempdir().unwrap();
    let rows: Vec<serde_json::Value> = serde_json::from_str(
        r#"[{"id":1,"name":"Ada","city":"London"},
            {"id":2,"name":"Grace","city":"New York"},
            {"id":3,"name":"Alan","city":"London"},
            {"id":4,"name":"Edsger","city":"Amsterdam"}]"#,
    )
    .unwrap();
    let array = dir.path().join("people.json");
    std::fs::write(&array, serde_json::to_string(&rows).unwrap()).unwrap();
    let ndjson = dir.path().join("people.ndjson");
    let lines: Vec<String> = rows.iter().map(|r| r.to_string()).collect();
    std::fs::write(&ndjson, lines.join("\n")).unwrap();

    for path in [&array, &ndjson] {
        let p = path.display();
        let sort = format!("/v1/rows?path={p}&sort=id&desc=1&limit=2");
        let filter = format!("/v1/rows?path={p}&filter=city:eq:London");

        let (status, sorted) = get_json_from(app_sql(), &sort).await;
        assert_eq!(status, StatusCode::OK, "sort {p}: {sorted}");
        assert_eq!(sorted["rows"][0]["id"], 4, "sort {p}: {sorted}");

        let (status, filtered) = get_json_from(app_sql(), &filter).await;
        assert_eq!(status, StatusCode::OK, "filter {p}: {filtered}");
        assert_eq!(filtered["matched_rows"], 2, "filter {p}: {filtered}");

        // A tie (two London rows) comes in file order in both builds.
        let tied = format!("/v1/rows?path={p}&sort=city");
        let (status, tied_rows) = get_json_from(app_sql(), &tied).await;
        assert_eq!(status, StatusCode::OK, "tied {p}: {tied_rows}");
        let ids: Vec<_> = tied_rows["rows"]
            .as_array()
            .unwrap()
            .iter()
            .map(|r| r["id"].as_i64().unwrap())
            .collect();
        assert_eq!(ids, [4, 1, 3, 2], "tied {p}: London's rows in file order");

        // Same rows as the build without a SQL engine.
        for (uri, sql) in [(&sort, &sorted), (&filter, &filtered), (&tied, &tied_rows)] {
            let (_, local) = get_json(uri).await;
            assert_eq!(local["rows"], sql["rows"], "{uri}: the two builds disagree");
        }

        // `/v1/export` of a filtered view routes the same way.
        let resp = app_sql()
            .oneshot(
                Request::builder()
                    .uri(format!("/v1/export?path={p}&filter=city:eq:London&fmt=csv"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK, "export {p}");
        let body = to_bytes(resp.into_body(), usize::MAX).await.unwrap();
        let body = String::from_utf8_lossy(&body);
        assert_eq!(
            body.lines().filter(|l| !l.trim().is_empty()).count(),
            3,
            "export {p}: header + 2 rows, got {body}"
        );
    }
}

/// An unwrapped JSON document says where its rows came from, and nothing else grows the field.
#[tokio::test]
async fn schema_reports_the_records_path_it_unwrapped() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("api.json");
    std::fs::write(&path, r#"{"meta":{"n":2},"data":[{"id":1},{"id":2}]}"#).unwrap();
    let (status, json) = get_json(&format!("/v1/schema?path={}", path.display())).await;
    assert_eq!(status, StatusCode::OK, "{json}");
    assert_eq!(json["records_path"], "/data");

    let (_, csv) = get_json(&format!("/v1/schema?path={CSV}")).await;
    assert!(csv.get("records_path").is_none(), "{csv}");
}

/// `?json_path=` picks the records detection would not, on every read route that takes a path.
#[tokio::test]
async fn json_path_selects_records_on_schema_and_rows() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("two.json");
    std::fs::write(&path, r#"{"users":[{"a":1}],"groups":[{"b":2},{"b":3}]}"#).unwrap();
    let p = path.display();

    let (status, schema) = get_json(&format!("/v1/schema?path={p}&json_path=groups")).await;
    assert_eq!(status, StatusCode::OK, "{schema}");
    assert_eq!(schema["records_path"], "/groups");

    let (status, rows) =
        get_json(&format!("/v1/rows?path={p}&json_path=groups&sort=b&desc=1")).await;
    assert_eq!(status, StatusCode::OK, "{rows}");
    assert_eq!(rows["rows"][0]["b"], 3);

    // An empty path is a path — the whole document, unwrapped by nothing — on every route that
    // reads, not a missing one: the app sends it as `json_path=`.
    let (status, schema) = get_json(&format!("/v1/schema?path={p}&json_path=")).await;
    assert_eq!(status, StatusCode::OK, "{schema}");
    assert!(schema.get("records_path").is_none(), "{schema}");
    assert_eq!(schema["columns"][0]["name"], "users", "{schema}");
    for route in ["rows", "stats"] {
        let (status, body) = get_json(&format!("/v1/{route}?path={p}&json_path=")).await;
        assert_eq!(status, StatusCode::OK, "{route}: {body}");
        assert_eq!(body["columns"][1]["name"], "groups", "{route}: {body}");
    }

    // A path that names nothing is the caller's mistake, said as a 400.
    let (status, err) = get_json(&format!("/v1/schema?path={p}&json_path=/nope")).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{err}");
}

/// NDJSON with a nested `user`; row 2 has none.
fn write_nested_people(dir: &std::path::Path) -> std::path::PathBuf {
    let path = dir.join("people.ndjson");
    std::fs::write(
        &path,
        concat!(
            r#"{"id":1,"user":{"name":"Grace","geo":{"lat":40.7}}}"#,
            "\n",
            r#"{"id":2,"user":null}"#,
            "\n",
            r#"{"id":3,"user":{"name":"Ada","geo":{"lat":51.5}}}"#,
            "\n",
        ),
    )
    .unwrap();
    path
}

fn column_names(schema: &serde_json::Value) -> Vec<String> {
    schema["columns"]
        .as_array()
        .unwrap()
        .iter()
        .map(|c| c["name"].as_str().unwrap().to_string())
        .collect()
}

#[tokio::test]
async fn flatten_spreads_struct_columns_on_every_read_endpoint() {
    let dir = tempfile::tempdir().unwrap();
    let path = write_nested_people(dir.path());
    let p = path.display();

    // A bare `?flatten` is every level.
    let (status, schema) = get_json(&format!("/v1/schema?path={p}&flatten")).await;
    assert_eq!(status, StatusCode::OK, "{schema}");
    assert_eq!(column_names(&schema), ["id", "user.name", "user.geo.lat"]);

    let (status, rows) = get_json(&format!(
        "/v1/rows?path={p}&flatten=all&sort=user.geo.lat&desc=1"
    ))
    .await;
    assert_eq!(status, StatusCode::OK, "{rows}");
    assert_eq!(rows["rows"][0]["user.name"], "Ada");

    let (status, preview) = get_json(&format!("/v1/preview?path={p}&flatten=1&limit=5")).await;
    assert_eq!(status, StatusCode::OK, "{preview}");
    assert_eq!(column_names(&preview), ["id", "user.name", "user.geo"]);

    let (status, stats) = get_json(&format!(
        "/v1/stats?path={p}&flatten&filter=user.name:eq:Grace"
    ))
    .await;
    assert_eq!(status, StatusCode::OK, "{stats}");
    assert_eq!(stats["row_count"], 1);

    let (status, profile) = get_json(&format!("/v1/profile?path={p}&flatten")).await;
    assert_eq!(status, StatusCode::OK, "{profile}");
    assert_eq!(profile["columns"].as_array().unwrap().len(), 3);

    // `none` turns it off, and a value that is neither is the caller's mistake.
    let (_, schema) = get_json(&format!("/v1/schema?path={p}&flatten=none")).await;
    assert_eq!(column_names(&schema), ["id", "user"]);
    let (status, err) = get_json(&format!("/v1/schema?path={p}&flatten=deep")).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{err}");
}

/// `id` and a `user: {name, geo: {lat}}` struct, as Parquet — a format the SQL engine reads, so a
/// flattened grid window goes to DataFusion in a `sql` build.
#[cfg(feature = "sql")]
fn write_nested_parquet(path: &std::path::Path) {
    use arrow_array::{
        Array, ArrayRef, Float64Array, Int64Array, RecordBatch, StringArray, StructArray,
    };
    use arrow_schema::{DataType, Field, Schema};
    let geo = StructArray::from(vec![(
        Arc::new(Field::new("lat", DataType::Float64, true)),
        Arc::new(Float64Array::from(vec![40.7, 51.5, 60.2])) as ArrayRef,
    )]);
    let user = StructArray::from(vec![
        (
            Arc::new(Field::new("name", DataType::Utf8, true)),
            Arc::new(StringArray::from(vec!["Grace", "Ada", "Linus"])) as ArrayRef,
        ),
        (
            Arc::new(Field::new("geo", geo.data_type().clone(), true)),
            Arc::new(geo) as ArrayRef,
        ),
    ]);
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("user", user.data_type().clone(), true),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![Arc::new(Int64Array::from(vec![1, 2, 3])), Arc::new(user)],
    )
    .unwrap();
    let mut w =
        parquet::arrow::ArrowWriter::try_new(std::fs::File::create(path).unwrap(), schema, None)
            .unwrap();
    w.write(&batch).unwrap();
    w.close().unwrap();
}

/// The SQL tab's **Save as table…**: its SQL over its source read as the tab reads it — here
/// flattened, so the SQL names a struct's field — written whole as a new table.
#[tokio::test]
#[cfg(feature = "sql")]
async fn post_tables_reads_a_table_as_the_sql_tab_does() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("users.parquet");
    write_nested_parquet(&path);
    let out = tempfile::tempdir().unwrap();
    let (_s, store) = temp_store();
    let (st, t) = send(
        app_writes(None, out.path(), store),
        "POST",
        "/v1/tables",
        Some(serde_json::json!({
            "name": "results/names",
            "sql": r#"SELECT id, "user.name" AS name FROM t ORDER BY id"#,
            "tables": [{ "name": "t", "path": path, "flatten": "all" }],
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED, "{t}");
    assert_eq!(t["rows"], 3);
    assert_eq!(t["columns"], serde_json::json!(["id", "name"]));
    // Without the flattening the field is not a column, and nothing is written.
    let (_s, store) = temp_store();
    let (st, err) = send(
        app_writes(None, out.path(), store),
        "POST",
        "/v1/tables",
        Some(serde_json::json!({
            "name": "results/unflattened",
            "sql": r#"SELECT id, "user.name" AS name FROM t ORDER BY id"#,
            "tables": [{ "name": "t", "path": path }],
        })),
    )
    .await;
    assert_ne!(st, StatusCode::CREATED, "{err}");
    assert!(!out.path().join("results/unflattened.parquet").exists());
}

/// A flattened grid over Parquet in a `sql` build sorts and filters through DataFusion — over the
/// whole file — and must show the rows the local engine would; a query names the fields too.
#[tokio::test]
#[cfg(feature = "sql")]
async fn a_flattened_grid_and_query_agree_with_sql_compiled_in() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("users.parquet");
    write_nested_parquet(&path);
    let p = path.display();

    let uri = format!("/v1/rows?path={p}&flatten&sort=user.name&desc=1&filter=user.geo.lat:gt:45");
    let (status, by_sql) = get_json_from(app_sql(), &uri).await;
    assert_eq!(status, StatusCode::OK, "{by_sql}");
    let (_, by_local) = get_json(&uri).await;
    assert_eq!(by_sql["rows"], by_local["rows"]);
    let ids: Vec<_> = by_sql["rows"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r["id"].as_i64().unwrap())
        .collect();
    assert_eq!(ids, [3, 2], "Linus, then Ada");

    let body = serde_json::json!({
        "sql": r#"SELECT "user.name" AS name FROM u WHERE "user.geo.lat" < 55 ORDER BY id"#,
        "tables": [{"name": "u", "path": path, "flatten": "all"}],
    })
    .to_string();
    let resp = app_sql()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/query")
                .header("content-type", "application/json")
                .body(Body::from(body))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let json: serde_json::Value =
        serde_json::from_slice(&to_bytes(resp.into_body(), usize::MAX).await.unwrap()).unwrap();
    let names: Vec<_> = json["rows"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r["name"].as_str().unwrap().to_string())
        .collect();
    assert_eq!(names, ["Grace", "Ada"]);
}

/// SQL over a JSON document DataFusion's own reader cannot open — pretty-printed, wrapped in an
/// envelope with two candidate arrays — registered through the local reader, records path and all.
#[tokio::test]
#[cfg(feature = "sql")]
async fn sql_queries_json_the_way_the_grid_reads_it() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("api.json");
    std::fs::write(
        &path,
        r#"{
  "meta": {"page": 1},
  "users": [
    {"id": 1, "city": "London"},
    {"id": 2, "city": "Oslo"},
    {"id": 3, "city": "London"}
  ],
  "groups": [{"g": "a"}]
}"#,
    )
    .unwrap();
    let body = serde_json::json!({
        "sql": "SELECT city, count(*) AS n FROM t GROUP BY city ORDER BY n DESC, city",
        "tables": [{"name": "t", "path": path, "json_path": "users"}],
    })
    .to_string();
    let resp = app_sql()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/query")
                .header("content-type", "application/json")
                .body(Body::from(body))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = resp.status();
    let json: serde_json::Value =
        serde_json::from_slice(&to_bytes(resp.into_body(), usize::MAX).await.unwrap()).unwrap();
    assert_eq!(status, StatusCode::OK, "{json}");
    assert_eq!(
        json["rows"],
        serde_json::json!([{"city": "London", "n": 2}, {"city": "Oslo", "n": 1}])
    );
}

#[tokio::test]
async fn engines_reports_the_limits_it_will_enforce() {
    // A client that knows the caps can show them before a user hits one, instead of explaining a
    // rejection afterwards.
    let (status, json) = get_json("/v1/engines").await;
    assert_eq!(status, StatusCode::OK);
    let limits = &json["limits"];
    assert_eq!(limits["max_query_rows"].as_u64().unwrap(), 100_000);
    assert_eq!(limits["default_query_rows"].as_u64().unwrap(), 10_000);
    assert_eq!(limits["max_run_rows"].as_u64().unwrap(), 100_000);
    assert_eq!(limits["max_export_rows"].as_u64().unwrap(), 1_000_000);
    assert!(limits["max_export_bytes"].as_u64().unwrap() > 0);
    // `null` means unlimited. No build caps database connections: 0.6's open-source cap of two is
    // gone, and the field stays so a client that reads it sees no cap rather than no field.
    assert!(limits.get("max_db_connections").is_some());
    assert!(limits["max_db_connections"].is_null());
}

/// `GET /v1/engines` from `app`, as JSON.
async fn engines_of(app: axum::Router) -> serde_json::Value {
    let r = app
        .oneshot(
            Request::builder()
                .uri("/v1/engines")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::OK);
    serde_json::from_slice(&to_bytes(r.into_body(), usize::MAX).await.unwrap()).unwrap()
}

/// The `engine` name of every entry in a `/v1/engines` answer's `engines` list.
#[cfg(any(feature = "sql", feature = "sqlite"))]
fn engine_names(engines: &serde_json::Value) -> Vec<String> {
    engines["engines"]
        .as_array()
        .unwrap()
        .iter()
        .map(|e| e["engine"].as_str().unwrap().to_string())
        .collect()
}

/// The endpoints a `/v1/engines` answer advertises.
fn advertised(engines: &serde_json::Value) -> Vec<String> {
    engines["endpoints"]
        .as_array()
        .unwrap()
        .iter()
        .map(|e| e.as_str().unwrap().to_string())
        .collect()
}

#[tokio::test]
async fn engines_names_the_protocol_and_every_engine() {
    let engines = engines_of(app()).await;
    assert_eq!(engines["protocol"], lakeleto::protocol::PROTOCOL_VERSION);
    assert_eq!(engines["protocol"], "1.17");
    // A server that only reads has one engine, and it is the one `engine` names.
    assert_eq!(engines["engines"].as_array().unwrap().len(), 1);
    assert_eq!(engines["engines"][0], engines["engine"]);
    // No engine here runs SQL, so the query endpoint, which would answer every request with a
    // 501, isn't offered. Everything else is.
    let endpoints = advertised(&engines);
    assert!(
        !endpoints.iter().any(|e| e == "POST /v1/query"),
        "{endpoints:?}"
    );
    assert!(endpoints.iter().any(|e| e == "GET /v1/engines"));
    assert!(endpoints.iter().any(|e| e.starts_with("GET /v1/rows")));
}

#[tokio::test]
#[cfg(feature = "sql")]
async fn engines_lists_the_sql_engine_after_the_read_engine() {
    let engines = engines_of(app_sql()).await;
    assert_eq!(
        engine_names(&engines),
        ["local (built-in reader)", "sql (DataFusion)"]
    );
    assert_eq!(engines["engines"][1]["sql"], true);
    assert_eq!(engines["sql_available"], true);
    assert!(advertised(&engines).iter().any(|e| e == "POST /v1/query"));
}

/// A server with a database engine and no SQL engine runs SQL on databases only. It offers the
/// query endpoint, and says it has no SQL over files.
#[tokio::test]
#[cfg(feature = "sqlite")]
async fn a_server_with_only_a_database_engine_offers_queries_but_no_sql_over_files() {
    let read: Arc<dyn Engine> = Arc::new(LocalReaderEngine::default());
    let dbe: Arc<dyn Engine> = Arc::new(lakeleto::engine::database::DatabaseEngine::new());
    let engines = engines_of(router(
        EngineRegistry::new(read).with_database(dbe),
        10_000,
        None,
        None,
        true,
        generic_store(),
    ))
    .await;
    let names = engine_names(&engines);
    assert_eq!(names.len(), 2, "{names:?}");
    assert!(names[1].starts_with("database ("), "{names:?}");
    assert_eq!(engines["sql_available"], false);
    assert!(advertised(&engines).iter().any(|e| e == "POST /v1/query"));
}

/// Every response says which protocol the server speaks, so a client learns it from whatever it
/// asked first: an answer, the health check, the page, an error, a route that doesn't exist, and
/// a request the token gate refused.
#[tokio::test]
async fn every_response_names_the_protocol() {
    for (app, uri, status) in [
        (app(), "/v1/engines".to_string(), StatusCode::OK),
        (app(), "/healthz".to_string(), StatusCode::OK),
        (app(), "/".to_string(), StatusCode::OK),
        (
            app(),
            "/v1/schema?path=/no/such/file.parquet".to_string(),
            StatusCode::NOT_FOUND,
        ),
        (
            app(),
            "/v1/no-such-route".to_string(),
            StatusCode::NOT_FOUND,
        ),
        (
            app_auth("s3cret"),
            format!("/v1/schema?path={CSV}"),
            StatusCode::UNAUTHORIZED,
        ),
    ] {
        let r = app
            .oneshot(Request::builder().uri(&uri).body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(r.status(), status, "{uri}");
        assert_eq!(
            r.headers()
                .get(lakeleto::protocol::PROTOCOL_HEADER)
                .and_then(|v| v.to_str().ok()),
            Some(lakeleto::protocol::PROTOCOL_VERSION),
            "{uri}"
        );
    }
}

#[tokio::test]
async fn preview_and_profile_clamp_a_caller_limit_to_the_query_cap() {
    // `POST /v1/query` was bounded, but `GET /v1/preview?limit=` and `GET /v1/profile?scan=` took
    // the caller's number verbatim — so `?limit=999999999` materialised the whole table. Both now
    // clamp to the same ceiling. A fixture BIGGER than the cap makes the clamp observable; with a
    // small fixture an oversized ask returns every row and the test would pass even unclamped.
    let cap = 100_000u64; // QUERY_CAP, also advertised as /v1/engines limits.max_query_rows
                          // Twice the cap, so a clamped scan (~cap) is unmistakably smaller than the whole file. A
                          // fixture only one row over the cap can't tell the two apart — batch reads round to a boundary.
    let rows = 2 * cap;
    let dir = tempfile::tempdir().unwrap();
    let big = dir.path().join("big.csv");
    {
        use std::io::Write;
        let mut f = std::io::BufWriter::new(std::fs::File::create(&big).unwrap());
        writeln!(f, "id").unwrap();
        for i in 0..rows {
            writeln!(f, "{i}").unwrap();
        }
    }
    let path = big.display().to_string();

    // preview: an oversized limit returns exactly the cap, not the whole (2*cap) table.
    let (st, v) = get_json(&format!("/v1/preview?path={path}&limit=999999999")).await;
    assert_eq!(st, StatusCode::OK, "preview: {v}");
    assert_eq!(v["rows"].as_array().unwrap().len() as u64, cap);

    // profile: an oversized scan walks ~cap rows (bounded by the clamp), never the whole 2*cap file.
    let (st, p) = get_json(&format!("/v1/profile?path={path}&scan=999999999")).await;
    assert_eq!(st, StatusCode::OK, "profile: {p}");
    let scanned = p["scanned_rows"].as_u64().unwrap();
    assert!(
        (cap..2 * cap).contains(&scanned),
        "scan clamped to ~{cap}, got {scanned} (unclamped would be {rows})"
    );

    // The clamp bounds only the upper end: `limit=0` (an explicit "no rows" probe) still returns
    // zero rows rather than being rewritten to 1.
    let (st, z) = get_json(&format!("/v1/preview?path={path}&limit=0")).await;
    assert_eq!(st, StatusCode::OK, "preview limit=0: {z}");
    assert_eq!(z["rows"].as_array().unwrap().len(), 0);
}

#[tokio::test]
async fn profile_scan_zero_reaches_the_footer_fast_path() {
    // `?scan=0` selects the near-instant footer-statistics profile (Parquet only), signalled by
    // `scanned_rows == 0`. The caller-limit clamp must bound only the upper end — a lower clamp of
    // 1 would rewrite 0 → 1 and silently scan a single row instead, disabling the fast path.
    let dir = tempfile::tempdir().unwrap();
    let pq = dir.path().join("t.parquet");
    write_tiny_parquet(&pq); // 2 rows
    let path = pq.display().to_string();

    let (st, p) = get_json(&format!("/v1/profile?path={path}&scan=0")).await;
    assert_eq!(st, StatusCode::OK, "profile scan=0: {p}");
    assert_eq!(
        p["scanned_rows"].as_u64().unwrap(),
        0,
        "scan=0 → footer path is marked by scanned_rows==0"
    );
    assert_eq!(
        p["row_count"].as_u64().unwrap(),
        2,
        "the footer reports the exact row count without scanning"
    );

    // A positive scan actually walks rows, confirming 0 is the special-cased fast path.
    let (st, p2) = get_json(&format!("/v1/profile?path={path}&scan=10")).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(p2["scanned_rows"].as_u64().unwrap(), 2);
}

#[tokio::test]
#[cfg(feature = "sql")]
async fn the_advertised_query_cap_is_the_one_enforced() {
    // An advertised limit that the server does not actually apply is worse than no limit at all,
    // so this asks for more than the cap and checks the answer is clamped rather than obeyed.
    let (_, engines) = {
        let r = app_sql()
            .oneshot(
                Request::builder()
                    .uri("/v1/engines")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let st = r.status();
        let v: serde_json::Value =
            serde_json::from_slice(&to_bytes(r.into_body(), usize::MAX).await.unwrap()).unwrap();
        (st, v)
    };
    let cap = engines["limits"]["max_query_rows"].as_u64().unwrap();

    // A fixture BIGGER than the cap, or the clamp is invisible and this test passes even if the
    // handler honours the oversized ask — an advertised limit tested with eight rows tests nothing.
    let dir = tempfile::tempdir().unwrap();
    let big = dir.path().join("big.csv");
    {
        use std::io::Write;
        let mut f = std::io::BufWriter::new(std::fs::File::create(&big).unwrap());
        writeln!(f, "id").unwrap();
        for i in 0..=cap {
            writeln!(f, "{i}").unwrap(); // cap + 1 data rows
        }
    }

    let query = |limit: Option<u64>| {
        let mut body =
            serde_json::json!({ "sql": "select * from t", "file": big.display().to_string() });
        if let Some(l) = limit {
            body["limit"] = serde_json::json!(l);
        }
        async move {
            let r = app_sql()
                .oneshot(
                    Request::builder()
                        .method("POST")
                        .uri("/v1/query")
                        .header("content-type", "application/json")
                        .body(Body::from(serde_json::to_vec(&body).unwrap()))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(r.status(), StatusCode::OK);
            serde_json::from_slice::<serde_json::Value>(
                &to_bytes(r.into_body(), usize::MAX).await.unwrap(),
            )
            .unwrap()
        }
    };

    // Asking for MORE than the advertised cap is clamped to it, and the truncation is declared.
    let out = query(Some(cap + 1)).await;
    assert_eq!(
        out["num_rows"].as_u64().unwrap(),
        cap,
        "clamped to the advertised cap"
    );
    assert_eq!(out["capped"], true, "a truncated result must say so");

    // Naming no limit gets the advertised default, not the cap and not everything.
    let deflt = engines["limits"]["default_query_rows"].as_u64().unwrap();
    let out = query(None).await;
    assert_eq!(
        out["num_rows"].as_u64().unwrap(),
        deflt,
        "the advertised default applies"
    );
    assert_eq!(
        out["capped"], true,
        "the default filled → declared as possibly-truncated"
    );
}

#[tokio::test]
async fn info_reports_a_size_for_a_local_file() {
    // The size lookup grew a branch for remote objects; this pins that the local one still
    // answers from the filesystem, which is the case every test-suite run actually exercises.
    let (status, json) = get_json(&format!("/v1/info?path={CSV}")).await;
    assert_eq!(status, StatusCode::OK);
    let on_disk = std::fs::metadata(CSV).unwrap().len();
    assert_eq!(json["size_bytes"].as_u64().unwrap(), on_disk);
    assert_eq!(json["format"], "csv");
}

/// A table that is a directory — a partitioned Parquet dataset — is sized by the files under it,
/// as `lakeleto info` sizes it; its own entry is 4 KiB whatever it holds.
#[tokio::test]
async fn info_sizes_a_table_directory_by_its_files() {
    let dir = tempfile::tempdir().unwrap();
    let table = dir.path().join("events");
    let mut total = 0;
    for (part, ids) in [
        ("day=1/part-0.parquet", 0..50),
        ("day=2/part-0.parquet", 50..200),
    ] {
        let out = table.join(part);
        std::fs::create_dir_all(out.parent().unwrap()).unwrap();
        let batch = arrow_array::RecordBatch::try_from_iter([(
            "id",
            std::sync::Arc::new(arrow_array::Int64Array::from_iter_values(ids))
                as arrow_array::ArrayRef,
        )])
        .unwrap();
        let mut w = parquet::arrow::ArrowWriter::try_new(
            std::fs::File::create(&out).unwrap(),
            batch.schema(),
            None,
        )
        .unwrap();
        w.write(&batch).unwrap();
        w.close().unwrap();
        total += std::fs::metadata(&out).unwrap().len();
    }
    let (status, json) = get_json(&format!("/v1/info?path={}", table.display())).await;
    assert_eq!(status, StatusCode::OK, "{json}");
    assert_eq!(json["format"], "parquet", "{json}");
    assert_eq!(json["size_bytes"].as_u64().unwrap(), total, "{json}");
}

/// `GET /v1/info` answers in the shape `lakeleto info -o json` prints (`render::SourceInfo`): these
/// keys, in this order, with `credentials` only for a catalog table.
#[tokio::test]
async fn info_answers_in_the_shape_lakeleto_info_prints() {
    let (status, json) = get_json(&format!("/v1/info?path={CSV}")).await;
    assert_eq!(status, StatusCode::OK);
    let keys: Vec<&str> = json
        .as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .collect();
    assert_eq!(
        keys,
        [
            "path",
            "format",
            "engine",
            "size_bytes",
            "row_count",
            "columns"
        ]
    );
}

/// A [`WorkspaceStore`] double that records whether any call ever HANDED IT result rows. This is
/// the strongest statement a router-level test can make about egress: the store trait is the only
/// door result bytes leave through (`RemoteStore` is just this trait over HTTP), so "the store was
/// never given a result" is "nothing could have been uploaded", without needing a live server.
struct RecordingStore {
    inner: LocalStore,
    // Held so the backing directory outlives the store; a bare `tempdir().path()` would drop the
    // `TempDir` at once and delete the directory out from under `LocalStore`.
    _dir: tempfile::TempDir,
    result_writes: std::sync::atomic::AtomicUsize,
    /// Times a result was read back, as rows or as bytes.
    result_reads: std::sync::atomic::AtomicUsize,
}

impl RecordingStore {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        Self {
            inner: LocalStore::at(dir.path()).unwrap(),
            _dir: dir,
            result_writes: std::sync::atomic::AtomicUsize::new(0),
            result_reads: std::sync::atomic::AtomicUsize::new(0),
        }
    }
    fn result_writes(&self) -> usize {
        self.result_writes.load(std::sync::atomic::Ordering::SeqCst)
    }
    fn result_reads(&self) -> usize {
        self.result_reads.load(std::sync::atomic::Ordering::SeqCst)
    }
}

impl WorkspaceStore for RecordingStore {
    fn list(&self) -> lakeleto::error::Result<Vec<lakeleto::workspace::WorkspaceMeta>> {
        self.inner.list()
    }
    fn create(&self, name: &str) -> lakeleto::error::Result<lakeleto::workspace::Workspace> {
        self.inner.create(name)
    }
    fn get(&self, id: &str) -> lakeleto::error::Result<lakeleto::workspace::Workspace> {
        self.inner.get(id)
    }
    fn save_if(
        &self,
        id: &str,
        ws: &lakeleto::workspace::Workspace,
        expected: Option<u64>,
    ) -> lakeleto::error::Result<lakeleto::workspace::Workspace> {
        self.inner.save_if(id, ws, expected)
    }
    fn delete(&self, id: &str) -> lakeleto::error::Result<()> {
        self.inner.delete(id)
    }
    fn history(&self, id: &str) -> lakeleto::error::Result<Vec<lakeleto::workspace::RunRecord>> {
        self.inner.history(id)
    }
    fn append_run(
        &self,
        id: &str,
        rec: &lakeleto::workspace::RunRecord,
        result: Option<&lakeleto::engine::RowBatch>,
    ) -> lakeleto::error::Result<()> {
        if result.is_some() {
            self.result_writes
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }
        self.inner.append_run(id, rec, result)
    }
    fn run_result(
        &self,
        id: &str,
        run_id: &str,
        offset: usize,
        limit: usize,
    ) -> lakeleto::error::Result<lakeleto::engine::RowBatch> {
        self.result_reads
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.inner.run_result(id, run_id, offset, limit)
    }
    fn put_result_bytes(
        &self,
        id: &str,
        run_id: &str,
        parquet: &[u8],
    ) -> lakeleto::error::Result<()> {
        self.result_writes
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.inner.put_result_bytes(id, run_id, parquet)
    }
    fn run_result_bytes(&self, id: &str, run_id: &str) -> lakeleto::error::Result<Vec<u8>> {
        self.result_reads
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.inner.run_result_bytes(id, run_id)
    }
    fn has_result(&self, id: &str, run_id: &str) -> lakeleto::error::Result<bool> {
        self.inner.has_result(id, run_id)
    }
    fn export(&self, id: &str) -> lakeleto::error::Result<lakeleto::workspace::WorkspaceBundle> {
        self.inner.export(id)
    }
    fn import(
        &self,
        bundle: &lakeleto::workspace::WorkspaceBundle,
    ) -> lakeleto::error::Result<lakeleto::workspace::Workspace> {
        self.inner.import(bundle)
    }
}

#[tokio::test]
async fn an_uncached_run_never_hands_result_rows_to_the_store() {
    // The LocalStore test above proves an uncached result cannot be RE-OPENED; this one proves
    // the stronger no-egress statement — with a store that could be remote, the router never even
    // OFFERED it the rows. A store that is never given a result has nothing to upload.
    let store = std::sync::Arc::new(RecordingStore::new());
    let dyn_store: std::sync::Arc<dyn WorkspaceStore> = store.clone();
    let router = || {
        let read: Arc<dyn Engine> = Arc::new(LocalReaderEngine::default());
        lakeleto::api::router(
            EngineRegistry::new(read),
            10_000,
            None,
            None,
            true,
            dyn_store.clone(),
        )
    };

    let (_, ws) = send(
        router(),
        "POST",
        "/v1/workspaces",
        Some(serde_json::json!({ "name": "egress" })),
    )
    .await;
    let id = ws["id"].as_str().unwrap().to_string();

    // Default: no `cache` field → the store must never see a byte of the result.
    let (st, run) = send(
        router(),
        "POST",
        &format!("/v1/workspaces/{id}/runs"),
        Some(serde_json::json!({ "path": CSV, "preview": 3 })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{run}");
    assert_eq!(
        store.result_writes(),
        0,
        "no result was offered to the store"
    );

    // Opt-in: the same run WITH the flag hands the store exactly one result.
    let (st, _) = send(
        router(),
        "POST",
        &format!("/v1/workspaces/{id}/runs"),
        Some(serde_json::json!({ "path": CSV, "preview": 3, "cache": true })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(
        store.result_writes(),
        1,
        "opting in is what writes, and only once"
    );
}

/// `HEAD …/runs/{run_id}/result` is how `RemoteStore::has_result` asks whether a run has a result:
/// it is answered from the store's `has_result`, and the result is not read to answer it.
#[tokio::test]
async fn the_head_of_a_result_is_answered_without_reading_it() {
    let store = std::sync::Arc::new(RecordingStore::new());
    let dyn_store: std::sync::Arc<dyn WorkspaceStore> = store.clone();
    let router = || {
        let read: Arc<dyn Engine> = Arc::new(LocalReaderEngine::default());
        lakeleto::api::router(
            EngineRegistry::new(read),
            10_000,
            None,
            None,
            true,
            dyn_store.clone(),
        )
    };
    let (_, ws) = send(
        router(),
        "POST",
        "/v1/workspaces",
        Some(serde_json::json!({ "name": "head" })),
    )
    .await;
    let id = ws["id"].as_str().unwrap().to_string();
    let (st, run) = send(
        router(),
        "POST",
        &format!("/v1/workspaces/{id}/runs"),
        Some(serde_json::json!({ "path": CSV, "preview": 3, "cache": true })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{run}");
    let run_id = run["run"]["id"].as_str().unwrap().to_string();
    let result = |run: &str| format!("/v1/workspaces/{id}/runs/{run}/result");

    let (st, _) = send(router(), "HEAD", &result(&run_id), None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(
        store.result_reads(),
        0,
        "answered without reading the result"
    );
    let (st, _) = send(router(), "HEAD", &result("run-none"), None).await;
    assert_eq!(st, StatusCode::NOT_FOUND, "no result is a 404, as the GET");
    assert_eq!(store.result_reads(), 0);
    // A run id that would leave the results directory is refused by the store's id check.
    let (st, _) = send(router(), "HEAD", &result("..%2Fx"), None).await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "an id with a path in it");
    let (st, _) = send(router(), "GET", &result(&run_id), None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(store.result_reads(), 1, "the GET reads it");
}

#[tokio::test]
#[cfg(feature = "sqlite")]
async fn the_query_cap_binds_the_database_engine_too() {
    // The cap's other implementation. DataFusion pushes a plan-level LIMIT; the database engine
    // cannot rewrite the user's SQL, so it streams and STOPS at the cap — and this test feeds it
    // a query whose full result is far larger than what it asks for, because a cap tested with
    // fewer rows than the cap tests nothing. A recursive CTE generates the rows server-side, so
    // no fixture data is written: an empty file is a valid, empty SQLite database, and the pool
    // opens it read-only.
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("empty.db");
    std::fs::File::create(&db).unwrap();
    let uri = format!("sqlite://{}", db.display());

    let read: Arc<dyn Engine> = Arc::new(LocalReaderEngine::default());
    let dbe: Arc<dyn Engine> = Arc::new(lakeleto::engine::database::DatabaseEngine::new());
    let app = router(
        EngineRegistry::new(read).with_database(dbe),
        10_000,
        None,
        None,
        true,
        generic_store(),
    );

    let asked: usize = 500;
    let body = serde_json::json!({
        // 100k rows if left unbounded — the stream must stop at `asked`, not fetch and trim.
        "sql": "WITH RECURSIVE t(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM t WHERE i < 100000) SELECT i FROM t",
        "tables": [{ "name": "t", "path": uri }],
        "limit": asked,
    });
    let r = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/query")
                .header("content-type", "application/json")
                .body(Body::from(serde_json::to_vec(&body).unwrap()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::OK);
    let out: serde_json::Value =
        serde_json::from_slice(&to_bytes(r.into_body(), usize::MAX).await.unwrap()).unwrap();
    assert_eq!(
        out["num_rows"].as_u64().unwrap() as usize,
        asked,
        "clamped to the ask"
    );
    assert_eq!(out["capped"], true, "a filled cap is declared");
    // And the rows really are the first `asked` of the sequence, not an arbitrary window.
    // Compared as rendered text: SQLite types a computed CTE column dynamically, so the batch
    // mapper may land it as Utf8 rather than Int64 — the sequence check is what matters here.
    let cell = |idx: usize| -> String {
        let v = &out["rows"][idx]["i"];
        v.as_i64()
            .map(|n| n.to_string())
            .unwrap_or_else(|| v.as_str().unwrap_or("").to_string())
    };
    assert_eq!(cell(0), "1", "row 0 was {}", out["rows"][0]);
    assert_eq!(cell(asked - 1), asked.to_string());
}

/// The Arrow arm over **DataFusion** results, not just the local reader's.
///
/// `to_arrow_ipc` now refuses a `RowBatch` whose batches disagree with its declared schema, and
/// the SQL engine is the one producer where the declared schema and the batches come from two
/// different places: `RowBatch::schema` is taken from `df.schema()`, the batches from the
/// execution plan. If those two ever drifted in a way the check treats as a mismatch, every
/// Arrow response from a `--features sql` server would turn into a 400 — a worse bug than the
/// one the check exists to prevent. Both DataFusion-backed Arrow paths are pinned here: the
/// filtered `/v1/rows` scan (which the engine registry routes to DataFusion) and `POST /v1/query`.
#[tokio::test]
#[cfg(feature = "sql")]
async fn datafusion_results_still_encode_on_the_arrow_arm() {
    // A filtered window: the engine registry sends this to DataFusion rather than the Arrow
    // kernels.
    let r = app_sql()
        .oneshot(
            Request::builder()
                .uri(format!(
                    "/v1/rows?path={CSV}&limit=5&filter=city:contains:a"
                ))
                .header(axum::http::header::ACCEPT, ARROW_MIME)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::OK, "the DataFusion scan encodes");
    let body = to_bytes(r.into_body(), usize::MAX).await.unwrap().to_vec();
    let rb = lakeleto::render::from_arrow_ipc(&body).expect("a real IPC stream");
    assert!(!rb.schema.fields().is_empty());

    // ...and a projection + aggregate, whose output schema DataFusion synthesises rather than
    // inheriting from the source.
    let sql = serde_json::json!({
        "sql": "SELECT city, count(*) AS n FROM t GROUP BY city ORDER BY city",
        "file": CSV,
    })
    .to_string();
    let r = app_sql()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/query")
                .header("content-type", "application/json")
                .header(axum::http::header::ACCEPT, ARROW_MIME)
                .body(Body::from(sql))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::OK, "the DataFusion query encodes");
    let body = to_bytes(r.into_body(), usize::MAX).await.unwrap().to_vec();
    let rb = lakeleto::render::from_arrow_ipc(&body).expect("a real IPC stream");
    assert_eq!(rb.schema.fields().len(), 2);
    assert_eq!(rb.schema.field(1).name(), "n");
    assert!(rb.num_rows() > 0);
}

/// REGRESSION. The batch-vs-schema guard on the Arrow arm must not compare *nullability*.
///
/// A `UNION ALL` whose two arms disagree about nullability is the standard case where
/// DataFusion's `df.schema()` and the batches its execution plan emits legitimately differ: the
/// literal arm is `NOT NULL`, the column arm is nullable, and the declared union schema does not
/// have to match either batch field for field. An earlier revision of
/// `render::ensure_batches_match_schema` compared `is_nullable()` and turned this correct query
/// into a `400` on the Arrow arm — while the JSON arm, which does no such check, still answered
/// `200`. A negotiated encoding that rejects what the default encoding accepts is a bug in the
/// encoding, not in the query.
#[tokio::test]
#[cfg(feature = "sql")]
async fn a_union_with_mixed_nullability_still_encodes_on_the_arrow_arm() {
    let sql = serde_json::json!({
        "sql": "SELECT city FROM t UNION ALL SELECT NULL UNION ALL SELECT 'zzz'",
        "file": CSV,
    })
    .to_string();

    for (accept, label) in [
        (Some(ARROW_MIME), "arrow arm"),
        (None, "json arm — the control"),
    ] {
        let mut req = Request::builder().method("POST").uri("/v1/query");
        req = req.header("content-type", "application/json");
        if let Some(a) = accept {
            req = req.header(axum::http::header::ACCEPT, a);
        }
        let r = app_sql()
            .oneshot(req.body(Body::from(sql.clone())).unwrap())
            .await
            .unwrap();
        assert_eq!(
            r.status(),
            StatusCode::OK,
            "{label}: a mixed-nullability UNION ALL must encode"
        );

        if accept.is_some() {
            let body = to_bytes(r.into_body(), usize::MAX).await.unwrap().to_vec();
            let rb = lakeleto::render::from_arrow_ipc(&body).expect("a real IPC stream");
            assert_eq!(rb.schema.fields().len(), 1);
            // The NULL and the literal both survive: more rows than the source alone.
            assert!(rb.num_rows() >= 2);
        }
    }
}

// ---------------------------------------------------------------------------------------------
// `POST /v1/query` with `stream: true` — the Arrow IPC body written as the engine produces it
// ---------------------------------------------------------------------------------------------

/// A CSV big enough that DataFusion produces several batches, so the response is a stream of more
/// than one IPC message rather than a buffer with a stream's content-type.
#[cfg(feature = "sql")]
fn big_csv(dir: &std::path::Path) -> String {
    let path = dir.join("big.csv");
    let mut body = String::from("id,name\n");
    for i in 0..30_000 {
        body.push_str(&format!("{i},row-{i}\n"));
    }
    std::fs::write(&path, body).unwrap();
    path.to_string_lossy().into_owned()
}

#[cfg(feature = "sql")]
async fn post_query_stream(
    body: serde_json::Value,
) -> (StatusCode, axum::http::HeaderMap, Vec<u8>) {
    let req = Request::builder()
        .method("POST")
        .uri("/v1/query")
        .header("content-type", "application/json")
        .header("accept", ARROW_MIME)
        .body(Body::from(body.to_string()))
        .unwrap();
    let resp = app_sql().oneshot(req).await.unwrap();
    let status = resp.status();
    let headers = resp.headers().clone();
    let bytes = to_bytes(resp.into_body(), usize::MAX).await.unwrap();
    (status, headers, bytes.to_vec())
}

/// The streamed body decodes to the same rows the buffered one returns, and it is a *complete* IPC
/// stream — the end-of-stream marker is what distinguishes a finished result from an abandoned one,
/// so `from_arrow_ipc` succeeding is the assertion that matters most here.
#[tokio::test]
#[cfg(feature = "sql")]
async fn a_streamed_query_decodes_to_the_same_rows_as_a_buffered_one() {
    let dir = tempfile::tempdir().unwrap();
    let csv = big_csv(dir.path());

    let (status, headers, streamed) = post_query_stream(serde_json::json!({
        "sql": "SELECT id, name FROM t", "file": csv, "limit": 25_000, "stream": true
    }))
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        headers.get("content-type").unwrap(),
        ARROW_MIME,
        "a streamed result is still an Arrow IPC stream"
    );

    let rb = lakeleto::render::from_arrow_ipc(&streamed).expect("a complete IPC stream");
    assert_eq!(rb.num_rows(), 25_000);
    assert!(
        rb.batches.len() > 1,
        "the point is that it arrives in pieces; got {} batch(es)",
        rb.batches.len()
    );

    // Byte-identical to the buffered encoding of the same query, so the flag changes when bytes
    // arrive and not what they say.
    let (status, _, buffered) = post_query_stream(serde_json::json!({
        "sql": "SELECT id, name FROM t", "file": csv, "limit": 25_000
    }))
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        streamed, buffered,
        "streaming must not change the encoding, only its timing"
    );
}

/// `capped` cannot be a header on a streaming response — it is not knowable before the first byte —
/// so the cap itself is sent instead and the client derives the same fact. This pins that the
/// information is preserved rather than dropped.
#[tokio::test]
#[cfg(feature = "sql")]
async fn a_streamed_response_reports_the_cap_in_place_of_capped() {
    let dir = tempfile::tempdir().unwrap();
    let csv = big_csv(dir.path());
    let (status, headers, body) = post_query_stream(serde_json::json!({
        "sql": "SELECT id FROM t", "file": csv, "limit": 100, "stream": true
    }))
    .await;

    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        headers.get("x-lakeleto-row-cap").unwrap(),
        "100",
        "the client needs the cap to compute `capped` itself"
    );
    assert!(
        headers.get("x-lakeleto-capped").is_none(),
        "a streaming response must not claim to know something it cannot"
    );

    // And the cap really bounds the result, not just the header.
    let rb = lakeleto::render::from_arrow_ipc(&body).unwrap();
    assert_eq!(rb.num_rows(), 100);
    // capped, derived the way a client would: rows received == the cap it was told about.
    assert_eq!(rb.num_rows(), 100);
}

/// `POST /v1/query` for `sql` over `csv`, streamed or not.
#[cfg(feature = "sql")]
fn query_request(csv: &str, sql: &str, stream: bool) -> Request<Body> {
    Request::builder()
        .method("POST")
        .uri("/v1/query")
        .header("content-type", "application/json")
        .header("accept", ARROW_MIME)
        .body(Body::from(
            serde_json::json!({ "sql": sql, "file": csv, "limit": 30_000, "stream": stream })
                .to_string(),
        ))
        .unwrap()
}

/// A stream counts among the queries that may run at once only while it opens. Four clients that
/// open a stream bigger than the server buffers and never read it leave the next query answered at
/// once; before, they held every place, and it waited its ten seconds for a 503.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[cfg(feature = "sql")]
async fn streams_nobody_reads_do_not_hold_the_query_places() {
    let dir = tempfile::tempdir().unwrap();
    let csv = big_csv(dir.path());
    let app = app_sql();
    let mut unread = Vec::new();
    for _ in 0..4 {
        let resp = app
            .clone()
            .oneshot(query_request(&csv, "SELECT id, name FROM t", true))
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        unread.push(resp);
    }
    let answered = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        app.clone()
            .oneshot(query_request(&csv, "SELECT count(*) AS n FROM t", false)),
    )
    .await
    .expect("answered without waiting for a place")
    .unwrap();
    assert_eq!(answered.status(), StatusCode::OK);
    drop(unread);
}

/// A stream read to its end gives its delivery place back: more streams than the limit, one after
/// another on one server, all answer, whole.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[cfg(feature = "sql")]
async fn streams_read_to_the_end_free_their_places() {
    let dir = tempfile::tempdir().unwrap();
    let csv = big_csv(dir.path());
    let app = app_sql();
    for i in 0..20 {
        let resp = app
            .clone()
            .oneshot(query_request(&csv, "SELECT id, name FROM t", true))
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK, "stream {i}");
        let bytes = to_bytes(resp.into_body(), usize::MAX).await.unwrap();
        let rb = lakeleto::render::from_arrow_ipc(&bytes).expect("a complete IPC stream");
        assert_eq!(rb.num_rows(), 30_000, "stream {i}");
    }
}

/// Streams being delivered are bounded on their own: past sixteen, one more is refused at once
/// with 503 and `Retry-After`, taking no query's place, and a place frees when a client goes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[cfg(feature = "sql")]
async fn streams_past_the_delivery_limit_are_refused_at_once() {
    let dir = tempfile::tempdir().unwrap();
    let csv = big_csv(dir.path());
    let app = app_sql();
    let mut unread = Vec::new();
    for _ in 0..16 {
        let resp = app
            .clone()
            .oneshot(query_request(&csv, "SELECT id, name FROM t", true))
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        unread.push(resp);
    }
    let started = std::time::Instant::now();
    let refused = app
        .clone()
        .oneshot(query_request(&csv, "SELECT id FROM t", true))
        .await
        .unwrap();
    assert!(
        started.elapsed() < std::time::Duration::from_secs(2),
        "refused at once"
    );
    assert_eq!(refused.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert!(refused.headers().contains_key("retry-after"));
    let body: serde_json::Value =
        serde_json::from_slice(&to_bytes(refused.into_body(), usize::MAX).await.unwrap()).unwrap();
    assert!(
        body["error"].as_str().unwrap().contains("streamed answers"),
        "{body}"
    );
    // The refusal took no place: an ordinary query answers.
    let answered = app
        .clone()
        .oneshot(query_request(&csv, "SELECT count(*) AS n FROM t", false))
        .await
        .unwrap();
    assert_eq!(answered.status(), StatusCode::OK);
    // A client that goes frees its stream's place.
    drop(unread.pop());
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    loop {
        let resp = app
            .clone()
            .oneshot(query_request(&csv, "SELECT id FROM t", true))
            .await
            .unwrap();
        if resp.status() == StatusCode::OK {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "a stream's place was not freed when its client went"
        );
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    drop(unread);
}

/// Streaming is refused over JSON rather than silently buffered. The JSON body carries aggregate
/// counts that do not exist until the last row is read, so honouring the flag there would mean
/// returning a different document — a wire change wearing a flag's clothing.
#[tokio::test]
#[cfg(feature = "sql")]
async fn streaming_is_refused_over_json_rather_than_ignored() {
    let req = Request::builder()
        .method("POST")
        .uri("/v1/query")
        .header("content-type", "application/json")
        // No `accept: arrow`.
        .body(Body::from(
            serde_json::json!({ "sql": "SELECT 1 AS a", "file": CSV, "stream": true }).to_string(),
        ))
        .unwrap();
    let resp = app_sql().oneshot(req).await.unwrap();
    let status = resp.status();
    let bytes = to_bytes(resp.into_body(), usize::MAX).await.unwrap();
    let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert!(
        body["error"]
            .as_str()
            .unwrap_or_default()
            .contains("stream"),
        "the refusal should name the flag: {body}"
    );
}

/// A query that cannot be planned is still a 4xx with a message, because the plan is opened before
/// the response exists. Once a body has started the status is spent, so this is the boundary worth
/// pinning: everything knowable up front stays knowable.
#[tokio::test]
#[cfg(feature = "sql")]
async fn a_planning_failure_is_still_a_status_code_not_a_truncated_stream() {
    let (status, _, body) = post_query_stream(serde_json::json!({
        "sql": "SELECT no_such_column FROM t", "file": CSV, "stream": true
    }))
    .await;
    assert!(
        status.is_client_error() || status.is_server_error(),
        "expected an error status, got {status}"
    );
    assert!(
        lakeleto::render::from_arrow_ipc(&body).is_err(),
        "an error response must not decode as a result"
    );
}

/// An empty result still produces a well-formed stream — schema message, no batches, end-of-stream
/// marker — rather than an empty body a reader cannot interpret.
#[tokio::test]
#[cfg(feature = "sql")]
async fn an_empty_streamed_result_is_still_a_valid_ipc_stream() {
    let (status, _, body) = post_query_stream(serde_json::json!({
        "sql": "SELECT * FROM t WHERE 1 = 0", "file": CSV, "stream": true
    }))
    .await;
    assert_eq!(status, StatusCode::OK);
    let rb = lakeleto::render::from_arrow_ipc(&body).expect("a valid, empty IPC stream");
    assert_eq!(rb.num_rows(), 0);
    assert!(
        !rb.schema.fields().is_empty(),
        "the schema travels even with no rows — a client still needs the columns"
    );
}

/// A catalog reference is not a path under `--root`, so it is refused before anything resolves it,
/// whether or not the build reads catalogs: as a source, and as a directory to browse.
#[tokio::test]
async fn a_catalog_reference_is_refused_under_root() {
    let root = tempfile::tempdir().unwrap();
    for uri in [
        "/v1/schema?path=catalog%3A%2F%2Fprod%2Fsales%2Forders",
        "/v1/preview?path=catalog%3A%2F%2Fprod%2Fsales%2Forders",
        "/v1/list?dir=catalog%3A%2F%2F",
        "/v1/list?dir=catalog%3A%2F%2Fprod%2Fsales%2F",
    ] {
        let r = app_root(root.path().to_path_buf())
            .oneshot(Request::builder().uri(uri).body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(r.status(), StatusCode::FORBIDDEN, "{uri}");
        let body = to_bytes(r.into_body(), usize::MAX).await.unwrap();
        assert!(
            String::from_utf8_lossy(&body).contains("outside the server root"),
            "{uri}: {}",
            String::from_utf8_lossy(&body)
        );
    }
}

// ---- new tables: `POST /v1/tables` and saving a run as a table ---------------------------

/// A server that writes new tables under `write_dir`, with the SQL engine when the build has it.
fn app_writes(
    root: Option<&std::path::Path>,
    write_dir: &std::path::Path,
    store: Arc<dyn WorkspaceStore>,
) -> axum::Router {
    let read: Arc<dyn Engine> = Arc::new(LocalReaderEngine::default());
    let registry = EngineRegistry::new(read);
    #[cfg(feature = "sql")]
    let registry = registry.with_sql(Arc::new(lakeleto::engine::sql::DataFusionEngine::new()));
    lakeleto::api::router_with_writes(
        registry,
        10_000,
        None,
        root.map(|r| std::fs::canonicalize(r).unwrap()),
        true,
        store,
        Some(lakeleto::table_out::WriteDir::open(write_dir).unwrap()),
    )
}

fn temp_store() -> (tempfile::TempDir, Arc<dyn WorkspaceStore>) {
    let dir = tempfile::tempdir().unwrap();
    let store: Arc<dyn WorkspaceStore> = Arc::new(LocalStore::at(dir.path()).unwrap());
    (dir, store)
}

#[tokio::test]
async fn a_server_without_a_write_dir_writes_nothing_and_says_so() {
    let (st, body) = send(
        app(),
        "POST",
        "/v1/tables",
        Some(serde_json::json!({ "name": "t", "file": CSV })),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN, "{body}");
    assert!(
        body["error"].as_str().unwrap().contains("--write-dir"),
        "{body}"
    );

    let (st, _) = send(
        app(),
        "POST",
        "/v1/workspaces/ws-x/runs/run-y/table",
        Some(serde_json::json!({ "name": "t" })),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    let (_, engines) = get_json("/v1/engines").await;
    assert!(engines.get("writes").is_none(), "{engines}");
    let endpoints = engines["endpoints"].as_array().unwrap();
    assert!(
        !endpoints
            .iter()
            .any(|e| e.as_str().unwrap().contains("/table")),
        "write endpoints advertised by a server that cannot write: {endpoints:?}"
    );
}

#[tokio::test]
async fn post_tables_copies_a_table_and_never_replaces_one() {
    let out = tempfile::tempdir().unwrap();
    let (_s, store) = temp_store();
    let body = serde_json::json!({ "name": "copies/people", "file": CSV });

    let (st, t) = send(
        app_writes(None, out.path(), store.clone()),
        "POST",
        "/v1/tables",
        Some(body.clone()),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED, "{t}");
    assert_eq!(t["rows"], 8);
    assert_eq!(t["name"], "copies/people");
    let path = std::path::PathBuf::from(t["path"].as_str().unwrap());
    assert!(
        path.ends_with("copies/people.parquet"),
        "{}",
        path.display()
    );
    let prov = lakeleto::table_out::read_provenance(&path)
        .unwrap()
        .expect("provenance in the footer");
    match &prov.from {
        lakeleto::table_out::Origin::Query { sql, tables } => {
            assert_eq!(sql, &None, "a copy has no SQL");
            assert_eq!(tables.len(), 1);
            assert!(tables[0].path.ends_with("people.csv"), "{tables:?}");
        }
        other => panic!("unexpected origin {other:?}"),
    }

    // The same name again is refused, and the table is left exactly as it was.
    let before = std::fs::read(&path).unwrap();
    let (st, err) = send(
        app_writes(None, out.path(), store.clone()),
        "POST",
        "/v1/tables",
        Some(body),
    )
    .await;
    assert_eq!(st, StatusCode::CONFLICT, "{err}");
    assert_eq!(std::fs::read(&path).unwrap(), before);

    // A name that is a path is refused before anything is read.
    for bad in ["../escape", "/abs", "a/b/c/d", "dot.ted"] {
        let (st, err) = send(
            app_writes(None, out.path(), store.clone()),
            "POST",
            "/v1/tables",
            Some(serde_json::json!({ "name": bad, "file": CSV })),
        )
        .await;
        assert_eq!(st, StatusCode::BAD_REQUEST, "`{bad}`: {err}");
    }
    assert!(!out.path().parent().unwrap().join("escape.parquet").exists());

    // The server says it writes, where, and which endpoints do it.
    let (_, engines) = send(
        app_writes(None, out.path(), store),
        "GET",
        "/v1/engines",
        None,
    )
    .await;
    let canon = std::fs::canonicalize(out.path()).unwrap();
    assert_eq!(engines["writes"]["dir"], canon.display().to_string());
    let endpoints: Vec<&str> = engines["endpoints"]
        .as_array()
        .unwrap()
        .iter()
        .map(|e| e.as_str().unwrap())
        .collect();
    assert!(endpoints.contains(&"POST /v1/tables"), "{endpoints:?}");
    assert!(
        endpoints.contains(&"POST /v1/workspaces/{id}/runs/{run_id}/table"),
        "{endpoints:?}"
    );
}

/// Status and headers of one request, for the tests that are about a header.
async fn headers_of(app: axum::Router, uri: &str) -> (StatusCode, axum::http::HeaderMap) {
    let resp = app
        .oneshot(Request::builder().uri(uri).body(Body::empty()).unwrap())
        .await
        .unwrap();
    (resp.status(), resp.headers().clone())
}

/// A `UNION ALL` with a literal row: the literal widens `id` (`Int64`) to `Float64`, and its side
/// cannot be null where the file's can. The table is written with the result's columns, as the
/// plan computed them, and every row is in it.
#[cfg(feature = "sql")]
#[tokio::test]
async fn post_tables_writes_a_union_all_with_a_literal_row() {
    let out = tempfile::tempdir().unwrap();
    let (_s, store) = temp_store();
    let (st, t) = send(
        app_writes(None, out.path(), store),
        "POST",
        "/v1/tables",
        Some(serde_json::json!({
            "name": "ids_and_one_more",
            "file": CSV,
            "sql": "SELECT id, name FROM t UNION ALL SELECT 2.5, 'Zed'",
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED, "{t}");
    assert_eq!(t["rows"], 9);
    assert_eq!(t["columns"], serde_json::json!(["id", "name"]));

    let file = std::fs::File::open(t["path"].as_str().unwrap()).unwrap();
    let reader = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(file)
        .unwrap()
        .build()
        .unwrap();
    let mut ids = Vec::new();
    for batch in reader {
        let batch = batch.unwrap();
        assert_eq!(
            batch.schema().field(0).data_type(),
            &arrow_schema::DataType::Float64
        );
        let col = batch
            .column(0)
            .as_any()
            .downcast_ref::<arrow_array::Float64Array>()
            .unwrap();
        ids.extend(col.iter().flatten());
    }
    ids.sort_by(f64::total_cmp);
    assert_eq!(ids.len(), 9);
    assert!(ids.contains(&2.5), "{ids:?}");
}

#[tokio::test]
async fn an_export_of_a_new_table_says_which_table_and_when() {
    let out = tempfile::tempdir().unwrap();
    let (_s, store) = temp_store();
    let (st, t) = send(
        app_writes(None, out.path(), store.clone()),
        "POST",
        "/v1/tables",
        Some(serde_json::json!({ "name": "marts/people", "file": CSV })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED, "{t}");
    let path = t["path"].as_str().unwrap().to_string();
    let prov = lakeleto::table_out::read_provenance(std::path::Path::new(&path))
        .unwrap()
        .unwrap();
    let expected = format!(
        "name=\"marts/people\", created_at_ms={}, rows=8, provenance_version={}, \
         lakeleto_version=\"{}\"",
        prov.created_at_ms,
        prov.provenance_version,
        env!("CARGO_PKG_VERSION")
    );

    // Whatever the view: a filtered, projected export still names the table the rows came from,
    // and its row count, not the view's.
    for query in [
        "fmt=csv",
        "fmt=json&cols=name",
        "fmt=csv&filter=score:gt:90",
    ] {
        let (st, headers) = headers_of(
            app_writes(None, out.path(), store.clone()),
            &format!("/v1/export?path={path}&{query}"),
        )
        .await;
        assert_eq!(st, StatusCode::OK, "{query}");
        assert_eq!(
            headers
                .get(lakeleto::protocol::PROVENANCE_HEADER)
                .map(|v| v.to_str().unwrap().to_string()),
            Some(expected.clone()),
            "{query}"
        );
    }

    // A file Lakeleto did not write has no provenance, and the export says nothing about one.
    let (st, headers) = headers_of(app(), &format!("/v1/export?path={CSV}&fmt=csv")).await;
    assert_eq!(st, StatusCode::OK);
    assert!(headers.get(lakeleto::protocol::PROVENANCE_HEADER).is_none());
}

#[tokio::test]
async fn under_root_a_new_table_reads_only_inside_it_and_opens_like_any_table() {
    let root = tempfile::tempdir().unwrap();
    let inside = root.path().join("people.csv");
    std::fs::copy(CSV, &inside).unwrap();
    let out = root.path().join("out");
    std::fs::create_dir(&out).unwrap();
    let (_s, store) = temp_store();

    // A source outside `--root` is refused, as it is on every read.
    let (st, _) = send(
        app_writes(Some(root.path()), &out, store.clone()),
        "POST",
        "/v1/tables",
        Some(serde_json::json!({ "name": "t", "file": CSV })),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);
    assert!(!out.join("t.parquet").exists());

    let (st, t) = send(
        app_writes(Some(root.path()), &out, store.clone()),
        "POST",
        "/v1/tables",
        Some(serde_json::json!({ "name": "t", "file": inside.to_str().unwrap() })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED, "{t}");

    // The new table is an ordinary source: the same server previews it.
    let path = t["path"].as_str().unwrap();
    let (st, preview) = send(
        app_writes(Some(root.path()), &out, store),
        "GET",
        &format!("/v1/preview?path={path}&limit=100"),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{preview}");
    assert_eq!(preview["num_rows"], 8);
}

#[tokio::test]
async fn a_run_records_whether_it_stopped_at_its_cap() {
    let (_s, store) = temp_store();
    let out = tempfile::tempdir().unwrap();
    let app = || app_writes(None, out.path(), store.clone());
    let (_, ws) = send(
        app(),
        "POST",
        "/v1/workspaces",
        Some(serde_json::json!({ "name": "caps" })),
    )
    .await;
    let runs = format!("/v1/workspaces/{}/runs", ws["id"].as_str().unwrap());
    // people.csv has 8 rows: a cap below it truncates, a cap at or above it does not.
    for (limit, truncated, rows) in [(3, true, 3), (8, false, 8), (100, false, 8)] {
        let (st, run) = send(
            app(),
            "POST",
            &runs,
            Some(serde_json::json!({ "path": CSV, "limit": limit, "cache": true })),
        )
        .await;
        assert_eq!(st, StatusCode::OK, "{run}");
        assert_eq!(run["run"]["truncated"], truncated, "limit {limit}: {run}");
        assert_eq!(run["run"]["row_count"], rows, "limit {limit}: {run}");
    }
}

#[tokio::test]
async fn only_a_whole_cached_run_is_saved_as_a_table() {
    let (_s, store) = temp_store();
    let out = tempfile::tempdir().unwrap();
    let app = || app_writes(None, out.path(), store.clone());
    let (_, ws) = send(
        app(),
        "POST",
        "/v1/workspaces",
        Some(serde_json::json!({ "name": "save" })),
    )
    .await;
    let id = ws["id"].as_str().unwrap().to_string();
    let run = |limit: usize, cache: bool| {
        let uri = format!("/v1/workspaces/{id}/runs");
        async move {
            let body = serde_json::json!({ "path": CSV, "limit": limit, "cache": cache });
            send(app(), "POST", &uri, Some(body)).await
        }
    };
    let save = |run_id: String, name: &'static str| {
        let uri = format!("/v1/workspaces/{id}/runs/{run_id}/table");
        async move {
            send(
                app(),
                "POST",
                &uri,
                Some(serde_json::json!({ "name": name })),
            )
            .await
        }
    };

    // Stopped at its cap: the first 3 rows are not the answer, so they are not saved as one.
    let (_, short) = run(3, true).await;
    let (st, err) = save(short["run"]["id"].as_str().unwrap().into(), "short").await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "{err}");
    assert!(err["error"].as_str().unwrap().contains("row cap"), "{err}");
    assert!(!out.path().join("short.parquet").exists());

    // Not cached: nothing to save.
    let (_, uncached) = run(100, false).await;
    let (st, err) = save(uncached["run"]["id"].as_str().unwrap().into(), "uncached").await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "{err}");
    assert!(err["error"].as_str().unwrap().contains("cache"), "{err}");

    // An unknown run is a 404.
    let (st, _) = save("run-does-not-exist".into(), "nope").await;
    assert_eq!(st, StatusCode::NOT_FOUND);

    // Whole and cached: saved, with the run named in its provenance.
    let (_, whole) = run(100, true).await;
    let run_id = whole["run"]["id"].as_str().unwrap().to_string();
    let (st, t) = save(run_id.clone(), "from_run").await;
    assert_eq!(st, StatusCode::CREATED, "{t}");
    assert_eq!(t["rows"], 8);
    let prov =
        lakeleto::table_out::read_provenance(std::path::Path::new(t["path"].as_str().unwrap()))
            .unwrap()
            .unwrap();
    match prov.from {
        lakeleto::table_out::Origin::Run {
            workspace,
            run_id: saved,
            ..
        } => {
            assert_eq!(workspace, id);
            assert_eq!(saved, run_id);
        }
        other => panic!("unexpected origin {other:?}"),
    }
    // And once only.
    let (st, _) = save(run_id, "from_run").await;
    assert_eq!(st, StatusCode::CONFLICT);
}

#[tokio::test]
#[cfg(feature = "sql")]
async fn post_tables_writes_a_query_result_as_a_new_table() {
    let out = tempfile::tempdir().unwrap();
    let (_s, store) = temp_store();
    let sql = "SELECT city, count(*) AS people FROM t GROUP BY city ORDER BY city";
    let (st, t) = send(
        app_writes(None, out.path(), store),
        "POST",
        "/v1/tables",
        Some(serde_json::json!({ "name": "marts/people_by_city", "file": CSV, "sql": sql })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED, "{t}");
    assert_eq!(t["columns"], serde_json::json!(["city", "people"]));
    assert_eq!(t["rows"], 6, "six distinct cities in people.csv");
    let prov =
        lakeleto::table_out::read_provenance(std::path::Path::new(t["path"].as_str().unwrap()))
            .unwrap()
            .unwrap();
    assert_eq!(
        prov.from,
        lakeleto::table_out::Origin::Query {
            sql: Some(sql.to_string()),
            tables: vec![lakeleto::table_out::OriginTable {
                name: "t".to_string(),
                path: match &prov.from {
                    lakeleto::table_out::Origin::Query { tables, .. } => tables[0].path.clone(),
                    _ => unreachable!(),
                },
            }],
        }
    );

    // A write is not a way around the read-only SQL guard.
    let (st, err) = send(
        app_writes(None, out.path(), temp_store().1),
        "POST",
        "/v1/tables",
        Some(serde_json::json!({
            "name": "sneaky",
            "file": CSV,
            "sql": "COPY (SELECT 1) TO 'x.parquet'"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "{err}");
    assert!(!out.path().join("sneaky.parquet").exists());
}

// ---- GET /v1/diff ---------------------------------------------------------------------------

/// `GET` `uri` on `app`: the status and the JSON body.
async fn get_json_on(app: axum::Router, uri: &str) -> (StatusCode, serde_json::Value) {
    let resp = app
        .oneshot(Request::builder().uri(uri).body(Body::empty()).unwrap())
        .await
        .unwrap();
    let status = resp.status();
    let bytes = to_bytes(resp.into_body(), usize::MAX).await.unwrap();
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(serde_json::Value::Null),
    )
}

fn enc(s: &str) -> String {
    lakeleto::api::encode_query(s)
}

/// `/v1/diff` answers with the report `lakeleto diff -o json` prints for the same two tables,
/// field for field, and the server lists it among its endpoints.
#[tokio::test]
async fn diff_endpoint_answers_what_lakeleto_diff_reports() {
    let dir = tempfile::tempdir().unwrap();
    let left = dir.path().join("old.csv");
    let right = dir.path().join("new.csv");
    std::fs::write(&left, "id,v\n1,a\n2,b\n").unwrap();
    std::fs::write(&right, "id,v,w\n1,a,x\n2,c,y\n3,d,z\n").unwrap();

    let (status, report) = get_json(&format!(
        "/v1/diff?left={}&right={}",
        enc(&left.display().to_string()),
        enc(&right.display().to_string())
    ))
    .await;
    assert_eq!(status, StatusCode::OK, "{report}");

    // The same comparison, made by the library the command calls.
    let engines = EngineRegistry::new(Arc::new(LocalReaderEngine::default()));
    let direct = lakeleto::diff::diff_snapshots(
        &RequestContext::detached(),
        &engines,
        (&lakeleto::Source::resolve(&left, None).unwrap(), None),
        (&lakeleto::Source::resolve(&right, None).unwrap(), None),
        &lakeleto::diff::DiffOptions::default(),
    )
    .unwrap();
    assert_eq!(report, serde_json::to_value(&direct).unwrap());
    let found: Vec<&str> = report["found"]
        .as_array()
        .unwrap()
        .iter()
        .map(|f| f.as_str().unwrap())
        .collect();
    assert!(found.contains(&"added-column"), "{report}");
    assert!(found.contains(&"row-count"), "{report}");

    let (_, engines) = get_json("/v1/engines").await;
    assert!(
        engines["endpoints"]
            .as_array()
            .unwrap()
            .iter()
            .any(|e| e.as_str().unwrap().starts_with("GET /v1/diff")),
        "{engines}"
    );
}

/// `distributions=true` adds each shared column's shift, as `lakeleto diff --distributions` does,
/// against `shift_threshold`; without it the report has none.
#[tokio::test]
async fn diff_endpoint_compares_distributions_on_request() {
    let dir = tempfile::tempdir().unwrap();
    let left = dir.path().join("old.csv");
    let right = dir.path().join("new.csv");
    let rows = |shift: usize| -> String {
        let mut csv = String::from("n,ch\n");
        for i in 0..200 {
            let ch = if i % 10 < 2 + shift { "phone" } else { "web" };
            csv.push_str(&format!("{},{ch}\n", i + shift * 50));
        }
        csv
    };
    std::fs::write(&left, rows(0)).unwrap();
    std::fs::write(&right, rows(2)).unwrap();
    let (l, r) = (
        enc(&left.display().to_string()),
        enc(&right.display().to_string()),
    );

    let (_, plain) = get_json(&format!("/v1/diff?left={l}&right={r}")).await;
    assert!(plain.get("distributions").is_none(), "{plain}");

    let (status, report) = get_json(&format!(
        "/v1/diff?left={l}&right={r}&distributions=true&shift_threshold=0.3"
    ))
    .await;
    assert_eq!(status, StatusCode::OK, "{report}");
    let d = &report["distributions"];
    assert_eq!(d["threshold"], 0.3);
    let column = |name: &str| {
        d["columns"]
            .as_array()
            .unwrap()
            .iter()
            .find(|c| c["name"] == name)
            .unwrap()
            .clone()
    };
    // n moved up by 100 over a span of 300: half its values passed every one of the left's.
    assert_eq!(column("n")["shift"], 0.5);
    assert_eq!(column("n")["changed"], true);
    // phone 20% → 40%: a fifth of the values, under 0.3.
    assert_eq!(column("ch")["shift"], 0.2);
    assert_eq!(column("ch")["changed"], false);
    assert!(report["found"]
        .as_array()
        .unwrap()
        .contains(&serde_json::json!("distribution")));
}

/// What the command line refuses as a usage error, the endpoint refuses as a bad request, saying
/// why, before reading anything; a key with no SQL engine names the feature.
#[tokio::test]
async fn diff_endpoint_refuses_what_the_command_refuses() {
    let dir = tempfile::tempdir().unwrap();
    let a = dir.path().join("a.csv");
    std::fs::write(&a, "id\n1\n").unwrap();
    let a = enc(&a.display().to_string());

    for (query, says) in [
        (format!("left={a}"), "`left` and `right`"),
        (format!("left={a}&right={a}&fast=true&scan=10"), "give one"),
        (format!("left={a}&right={a}&sample=3"), "give a key"),
        (format!("left={a}&right={a}&scan=0"), "one row or more"),
        (format!("left={a}&right={a}&scan=many"), "count of rows"),
        (
            format!("left={a}&right={a}&fast=true&distributions=true"),
            "`fast` reads none",
        ),
        (
            format!("left={a}&right={a}&shift_threshold=0.2"),
            "give both",
        ),
        (
            format!("left={a}&right={a}&distributions=true&shift_threshold=2"),
            "at most 1",
        ),
        (
            format!("left={a}&right={a}&distributions=maybe"),
            "true or false",
        ),
    ] {
        let (status, body) = get_json(&format!("/v1/diff?{query}")).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{query}: {body}");
        assert!(
            body["error"].as_str().unwrap().contains(says),
            "{query}: {body}"
        );
    }
    // This server runs no SQL, and a key compares rows in it.
    let (status, body) = get_json(&format!("/v1/diff?left={a}&right={a}&key=id")).await;
    assert_eq!(status, StatusCode::NOT_IMPLEMENTED, "{body}");
    assert!(body["error"].as_str().unwrap().contains("sql"), "{body}");
}

// ---- GET /v1/drift --------------------------------------------------------------------------

/// A one-column Parquet file of `t` at `path`, its directories made.
fn write_typed_parquet(path: &std::path::Path, t: arrow_schema::DataType) {
    use arrow_array::{new_null_array, RecordBatch};
    use arrow_schema::{Field, Schema};
    let schema = Arc::new(Schema::new(vec![Field::new("amount", t.clone(), true)]));
    let batch = RecordBatch::try_new(schema.clone(), vec![new_null_array(&t, 2)]).unwrap();
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    let mut w =
        parquet::arrow::ArrowWriter::try_new(std::fs::File::create(path).unwrap(), schema, None)
            .unwrap();
    w.write(&batch).unwrap();
    w.close().unwrap();
}

/// `/v1/drift` answers with the report `lakeleto drift -o json` prints for the same directory,
/// field for field, names the file, the column, both types and the partition, and the server lists
/// it among its endpoints.
#[tokio::test]
async fn drift_endpoint_answers_what_lakeleto_drift_reports() {
    use arrow_schema::DataType;
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("events");
    for day in ["01", "02", "03"] {
        write_typed_parquet(
            &data.join(format!("day={day}/p.parquet")),
            DataType::Float64,
        );
    }
    write_typed_parquet(&data.join("day=04/p.parquet"), DataType::Int32);

    let (status, report) = get_json(&format!(
        "/v1/drift?path={}",
        enc(&data.display().to_string())
    ))
    .await;
    assert_eq!(status, StatusCode::OK, "{report}");
    let direct = lakeleto::drift::drift(
        &RequestContext::detached(),
        &lakeleto::Source::resolve(&data, None).unwrap(),
        None,
    )
    .unwrap();
    assert_eq!(report, serde_json::to_value(&direct).unwrap());
    assert_eq!(report["format_version"], 1);
    assert_eq!(report["scanned_rows"], 0);
    let conflict = &report["conflicts"][0];
    assert_eq!(conflict["column"], "amount");
    assert_eq!(conflict["types"][0]["data_type"], "Float64");
    assert_eq!(conflict["types"][1]["data_type"], "Int32");
    assert_eq!(conflict["types"][1]["first_file"], "day=04/p.parquet");
    let odd = report["files"]
        .as_array()
        .unwrap()
        .iter()
        .find(|f| f["path"] == "day=04/p.parquet")
        .unwrap();
    assert_eq!(odd["partitions"][0]["value"], "04");

    // `ref` names the file the others are compared with, by its path below the directory.
    let (status, named) = get_json(&format!(
        "/v1/drift?path={}&ref={}",
        enc(&data.display().to_string()),
        enc("day=04/p.parquet")
    ))
    .await;
    assert_eq!(status, StatusCode::OK, "{named}");
    assert_eq!(named["reference"]["chosen"], "named");
    assert_eq!(named["reference"]["file"], "day=04/p.parquet");

    let (_, engines) = get_json("/v1/engines").await;
    assert!(
        engines["endpoints"]
            .as_array()
            .unwrap()
            .iter()
            .any(|e| e.as_str().unwrap().starts_with("GET /v1/drift")),
        "{engines}"
    );
}

/// A directory whose files give a column two types fails its read with a 400 the web app knows by
/// its text (`SCHEMA_MISMATCH` in frontend/src/drifts.ts): what offers the Drift view on the tab.
/// The drift of the same directory names the column, both types and the odd file.
#[tokio::test]
async fn a_directory_read_failing_on_a_retyped_column_says_so_in_the_words_the_ui_routes_on() {
    use arrow_schema::DataType;
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("events");
    for day in ["01", "02", "03"] {
        write_typed_parquet(
            &data.join(format!("day={day}/p.parquet")),
            DataType::Float64,
        );
    }
    write_typed_parquet(&data.join("day=04/p.parquet"), DataType::Int32);
    let path = enc(&data.display().to_string());

    for endpoint in ["schema", "rows"] {
        let (status, body) = get_json(&format!("/v1/{endpoint}?path={path}")).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{endpoint}: {body}");
        let error = body["error"].as_str().unwrap();
        assert!(
            error.contains("parquet dataset schema mismatch: column `amount`"),
            "{endpoint}: {error}"
        );
    }
    let (status, report) = get_json(&format!("/v1/drift?path={path}")).await;
    assert_eq!(status, StatusCode::OK, "{report}");
    assert_eq!(report["conflicts"][0]["column"], "amount");
    assert_eq!(report["conflicts"][0]["types"][1]["data_type"], "Int32");
    assert_eq!(
        report["conflicts"][0]["types"][1]["first_file"],
        "day=04/p.parquet"
    );
}

/// What `/v1/drift` refuses: no `path`; a single file; an object-store prefix; a `ref` that is not
/// one of the directory's files, a path outside it among them, which is matched by name and never
/// opened.
#[tokio::test]
async fn drift_endpoint_refuses_what_it_cannot_read() {
    use arrow_schema::DataType;
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("t");
    write_typed_parquet(&data.join("a.parquet"), DataType::Int64);
    let outside = tempfile::tempdir().unwrap();
    let stray = outside.path().join("x.parquet");
    write_typed_parquet(&stray, DataType::Int64);
    let d = enc(&data.display().to_string());

    for (query, says) in [
        (String::new(), "needs `path`"),
        (
            format!(
                "path={}",
                enc(&data.join("a.parquet").display().to_string())
            ),
            "is one file",
        ),
        (
            format!("path={d}&ref={}", enc(&stray.display().to_string())),
            "not one of the dataset's files",
        ),
        (
            format!("path={d}&ref=../t/a.parquet"),
            "not one of the dataset's files",
        ),
    ] {
        let (status, body) = get_json(&format!("/v1/drift?{query}")).await;
        assert!(status.is_client_error(), "{query}: {status} {body}");
        assert!(
            body["error"].as_str().unwrap_or_default().contains(says),
            "{query}: {body}"
        );
    }
    let (status, body) = get_json("/v1/drift?path=s3%3A%2F%2Fbucket%2Fevents%2F").await;
    assert_eq!(status, StatusCode::NOT_IMPLEMENTED, "{body}");
    assert!(
        body["error"]
            .as_str()
            .unwrap()
            .contains("not yet of an object store's"),
        "{body}"
    );
}

/// Under `--root`, a directory outside it is refused as any read is, and so is a directory inside
/// it whose files lead out of it: each of its files is confined, a symlinked one included.
#[cfg(unix)]
#[tokio::test]
async fn drift_endpoint_is_confined_to_the_root() {
    use arrow_schema::DataType;
    let root = tempfile::tempdir().unwrap();
    let inside = root.path().join("in");
    write_typed_parquet(&inside.join("a.parquet"), DataType::Int64);
    let other = tempfile::tempdir().unwrap();
    let out = other.path().join("out");
    write_typed_parquet(&out.join("b.parquet"), DataType::Int64);

    let app = || app_root(root.path().to_path_buf());
    let (status, body) = get_json_on(
        app(),
        &format!("/v1/drift?path={}", enc(&inside.display().to_string())),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let (status, _) = get_json_on(
        app(),
        &format!("/v1/drift?path={}", enc(&out.display().to_string())),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::FORBIDDEN,
        "a directory outside the root"
    );

    std::os::unix::fs::symlink(out.join("b.parquet"), inside.join("leak.parquet")).unwrap();
    let (status, _) = get_json_on(
        app(),
        &format!("/v1/drift?path={}", enc(&inside.display().to_string())),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::FORBIDDEN,
        "a file of it leading out of the root"
    );

    // An object-store prefix under --root is refused as every reference is there: the root is
    // local paths only, and the refusal is the same whatever is named.
    let (status, body) = get_json_on(app(), "/v1/drift?path=s3%3A%2F%2Fbucket%2Fevents%2F").await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    assert!(
        body["error"]
            .as_str()
            .unwrap()
            .contains("outside the server root"),
        "{body}"
    );
}

/// A copy of the Delta table delta-rs wrote (versions 2 and 3, from a checkpoint), at `to`.
#[cfg(feature = "delta")]
fn delta_copy(to: &std::path::Path) {
    fn copy(from: &std::path::Path, to: &std::path::Path) {
        std::fs::create_dir_all(to).unwrap();
        for entry in std::fs::read_dir(from).unwrap() {
            let entry = entry.unwrap();
            let target = to.join(entry.file_name());
            if entry.file_type().unwrap().is_dir() {
                copy(&entry.path(), &target);
            } else {
                std::fs::copy(entry.path(), &target).unwrap();
            }
        }
    }
    copy(
        &std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/data/delta_checkpointed"),
        to,
    );
}

/// `left=<table>@2` compares a Delta version with the table now, by its metadata, as
/// `lakeleto diff t@2 t` does; a key with a snapshot is refused, since a snapshot's rows are not
/// read.
#[cfg(feature = "delta")]
#[tokio::test]
async fn diff_endpoint_compares_a_delta_version_with_the_table_now() {
    let dir = tempfile::tempdir().unwrap();
    let table = dir.path().join("orders");
    delta_copy(&table);
    let now = enc(&table.display().to_string());
    let then = enc(&format!("{}@2", table.display()));

    let (status, report) = get_json(&format!("/v1/diff?left={then}&right={now}")).await;
    assert_eq!(status, StatusCode::OK, "{report}");
    assert_eq!(report["stats"]["method"], "metadata", "{report}");
    assert_eq!(report["left"]["snapshot"], "2", "{report}");
    assert_eq!(report["right"]["snapshot"], "3", "{report}");
    assert_eq!(report["rows"]["left"], 4, "{report}");
    assert_eq!(report["rows"]["right"], 5, "{report}");

    // Each of these reads rows or footers, which a snapshot's are not.
    for (extra, says) in [
        ("scan=10", "`--scan`"),
        ("fast=true", "`--fast`"),
        ("key=id", "`--key`"),
    ] {
        let (status, body) = get_json(&format!("/v1/diff?left={then}&right={now}&{extra}")).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{extra}: {body}");
        assert!(
            body["error"].as_str().unwrap().contains(says),
            "{extra}: {body}"
        );
    }
}

/// Under `--root` a diff reads tables inside it, and refuses what is outside it the same way
/// whether or not it exists. A snapshot address is refused there even inside the root: a
/// snapshot's metadata can name files anywhere, and only the table as it is now is confined.
#[cfg(feature = "delta")]
#[tokio::test]
async fn diff_endpoint_under_root_confines_both_sides_and_refuses_snapshots() {
    let root = tempfile::tempdir().unwrap();
    let table = root.path().join("orders");
    delta_copy(&table);
    let inside = std::fs::canonicalize(&table).unwrap();
    let now = enc(&inside.display().to_string());
    let app = || app_root(root.path().to_path_buf());

    let (status, report) = get_json_on(app(), &format!("/v1/diff?left={now}&right={now}")).await;
    assert_eq!(status, StatusCode::OK, "{report}");
    assert_eq!(report["found"], serde_json::json!([]), "{report}");

    let then = enc(&format!("{}@2", inside.display()));
    let (status, body) = get_json_on(app(), &format!("/v1/diff?left={then}&right={now}")).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    assert!(
        body["error"].as_str().unwrap().contains("snapshot"),
        "{body}"
    );

    // Outside the root: a table that is there and one that is not answer alike, on either side.
    let other = tempfile::tempdir().unwrap();
    let there = other.path().join("orders");
    delta_copy(&there);
    let refusals: Vec<String> = [
        format!("{}@2", there.display()),
        format!("{}@2", other.path().join("missing").display()),
        there.display().to_string(),
    ]
    .iter()
    .map(|outside| enc(outside))
    .collect();
    let mut errors = Vec::new();
    for outside in &refusals {
        for query in [
            format!("left={outside}&right={now}"),
            format!("left={now}&right={outside}"),
        ] {
            let (status, body) = get_json_on(app(), &format!("/v1/diff?{query}")).await;
            assert_eq!(status, StatusCode::FORBIDDEN, "{query}: {body}");
            errors.push(body["error"].as_str().unwrap().to_string());
        }
    }
    errors.dedup();
    assert_eq!(
        errors.len(),
        1,
        "outside the root is told one way: {errors:?}"
    );

    // A link inside the root to a table outside it: `<link>@2` is refused before the link is
    // followed, so whether what it points at is there does not change the answer.
    #[cfg(unix)]
    {
        let link = inside.parent().unwrap().join("alias");
        let aliased = enc(&format!("{}@2", link.display()));
        let mut answers = Vec::new();
        for target in [there.clone(), other.path().join("missing")] {
            let _ = std::fs::remove_file(&link);
            std::os::unix::fs::symlink(&target, &link).unwrap();
            answers.push(get_json_on(app(), &format!("/v1/diff?left={aliased}&right={now}")).await);
        }
        assert_eq!(answers[0].0, StatusCode::FORBIDDEN, "{}", answers[0].1);
        assert_eq!(
            answers[0], answers[1],
            "a link's target outside the root is not told apart"
        );
    }
}

/// Through a remote engine a diff is refused before anything is read, as
/// `lakeleto diff --remote-url` is.
#[cfg(feature = "remote")]
#[test]
fn diff_endpoint_refuses_a_remote_engine() {
    let dir = tempfile::tempdir().unwrap();
    let a = dir.path().join("a.csv");
    std::fs::write(&a, "id\n1\n").unwrap();
    let a = enc(&a.display().to_string());
    // Nothing listens on port 9: a request reaching it would fail, not be refused. The engine
    // wraps a blocking HTTP client, which must not be dropped inside the runtime: this reference
    // outlives it, so the router's are never the last.
    let remote: Arc<dyn Engine> = Arc::new(lakeleto::engine::remote::RemoteEngine::new(
        "http://127.0.0.1:9",
        None,
    ));
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let (status, body) = runtime.block_on(async {
        let app = router(
            EngineRegistry::new(remote.clone())
                .with_sql(remote.clone())
                .with_database(remote.clone()),
            10_000,
            None,
            None,
            true,
            generic_store(),
        );
        get_json_on(app, &format!("/v1/diff?left={a}&right={a}")).await
    });
    drop(runtime);
    drop(remote);
    assert_eq!(status, StatusCode::NOT_IMPLEMENTED, "{body}");
    assert!(
        body["error"].as_str().unwrap().contains("lakeleto diff"),
        "{body}"
    );
}

// ---- a saved query's export: `GET /v1/workspaces/{id}/queries/{query_id}/export` ------------

/// A server with the SQL engine over `store`, confined to `root` when given.
#[cfg(feature = "sql")]
fn app_sql_store(root: Option<&std::path::Path>, store: Arc<dyn WorkspaceStore>) -> axum::Router {
    let read: Arc<dyn Engine> = Arc::new(LocalReaderEngine::default());
    let sql: Arc<dyn Engine> = Arc::new(lakeleto::engine::sql::DataFusionEngine::new());
    router(
        EngineRegistry::new(read).with_sql(sql),
        10_000,
        None,
        root.map(|r| std::fs::canonicalize(r).unwrap()),
        true,
        store,
    )
}

/// `GET` `uri` against `app`: the status, the headers and the body's bytes.
#[cfg(any(feature = "sql", feature = "sqlite"))]
async fn get_bytes(app: axum::Router, uri: &str) -> (StatusCode, axum::http::HeaderMap, Vec<u8>) {
    let resp = app
        .oneshot(Request::builder().uri(uri).body(Body::empty()).unwrap())
        .await
        .unwrap();
    let status = resp.status();
    let headers = resp.headers().clone();
    let bytes = to_bytes(resp.into_body(), usize::MAX)
        .await
        .unwrap()
        .to_vec();
    (status, headers, bytes)
}

/// A workspace in `store` with `connections`, `saved_queries` and `variables` as given; its id.
#[cfg(any(feature = "sql", feature = "sqlite"))]
async fn workspace_with(
    store: &Arc<dyn WorkspaceStore>,
    connections: serde_json::Value,
    saved_queries: serde_json::Value,
    variables: serde_json::Value,
) -> String {
    let (st, ws) = send(
        app_store(store.clone()),
        "POST",
        "/v1/workspaces",
        Some(serde_json::json!({ "name": "dash" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let id = ws["id"].as_str().unwrap().to_string();
    let mut doc = ws.clone();
    doc["connections"] = connections;
    doc["saved_queries"] = saved_queries;
    doc["variables"] = variables;
    let (st, saved) = send(
        app_store(store.clone()),
        "PUT",
        &format!("/v1/workspaces/{id}"),
        Some(doc),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "save: {saved}");
    id
}

#[tokio::test]
#[cfg(feature = "sql")]
async fn a_saved_query_exports_its_result_run_now() {
    let (_dir, store) = temp_store();
    let id = workspace_with(
        &store,
        serde_json::json!([{ "id": "c1", "label": "people", "path": CSV }]),
        serde_json::json!([{ "id": "q1", "name": "people by city / 2026", "connection_id": "c1",
            "sql": "SELECT city, count(*) AS n FROM t GROUP BY city ORDER BY city" }]),
        serde_json::json!([]),
    )
    .await;
    let uri = format!("/v1/workspaces/{id}/queries/q1/export?fmt=csv");
    let (st, headers, body) = get_bytes(app_sql_store(None, store.clone()), &uri).await;
    let text = String::from_utf8_lossy(&body).to_string();
    assert_eq!(st, StatusCode::OK, "{text}");
    assert_eq!(header(&headers, "content-type"), "text/csv");
    assert_eq!(header(&headers, "cache-control"), "no-store");
    assert_eq!(
        header(&headers, "content-disposition"),
        "attachment; filename=\"people-by-city-2026.csv\""
    );
    let lines: Vec<&str> = text.lines().collect();
    assert_eq!(lines[0], "city,n");
    assert!(lines.contains(&"London,2"), "{text}");

    // Live: the URL answers with the query as it is saved now, not as it was.
    let (_, mut ws) = send(
        app_store(store.clone()),
        "GET",
        &format!("/v1/workspaces/{id}"),
        None,
    )
    .await;
    ws["saved_queries"][0]["sql"] = serde_json::json!("SELECT count(*) AS people FROM t");
    let (st, _) = send(
        app_store(store.clone()),
        "PUT",
        &format!("/v1/workspaces/{id}"),
        Some(ws),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let (st, _, body) = get_bytes(app_sql_store(None, store.clone()), &uri).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(String::from_utf8_lossy(&body), "people\n8\n");

    // Parquet, for a dashboard that wants the types.
    let (st, headers, body) = get_bytes(
        app_sql_store(None, store.clone()),
        &format!("/v1/workspaces/{id}/queries/q1/export?fmt=parquet"),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(
        header(&headers, "content-type"),
        "application/vnd.apache.parquet"
    );
    assert_eq!(&body[..4], b"PAR1");
}

#[tokio::test]
#[cfg(feature = "sql")]
async fn a_saved_query_export_puts_in_the_workspace_variables_or_names_the_missing() {
    let (_dir, store) = temp_store();
    let dir = std::path::Path::new(CSV)
        .parent()
        .unwrap()
        .display()
        .to_string();
    let id = workspace_with(
        &store,
        serde_json::json!([{ "id": "c1", "label": "people", "path": "{{ data }}/people.csv" }]),
        serde_json::json!([
            { "id": "q1", "name": "in a city", "connection_id": "c1",
              "sql": "SELECT name FROM t WHERE city = '{{city}}' ORDER BY name" },
            { "id": "q2", "name": "unset", "connection_id": "c1",
              "sql": "SELECT name FROM t WHERE city = '{{town}}' AND score > {{min}}" }
        ]),
        serde_json::json!([{ "key": "data", "value": dir }, { "key": "city", "value": "London" }]),
    )
    .await;
    let (st, _, body) = get_bytes(
        app_sql_store(None, store.clone()),
        &format!("/v1/workspaces/{id}/queries/q1/export"),
    )
    .await;
    let text = String::from_utf8_lossy(&body).to_string();
    assert_eq!(st, StatusCode::OK, "{text}");
    assert_eq!(text.lines().next(), Some("name"));
    assert_eq!(text.lines().count(), 3, "two Londoners: {text}");

    let (st, _, body) = get_bytes(
        app_sql_store(None, store.clone()),
        &format!("/v1/workspaces/{id}/queries/q2/export"),
    )
    .await;
    let text = String::from_utf8_lossy(&body).to_string();
    assert_eq!(st, StatusCode::BAD_REQUEST, "{text}");
    assert!(
        text.contains("`{{town}}`, `{{min}}`"),
        "names every unset key: {text}"
    );
}

#[tokio::test]
#[cfg(feature = "sql")]
async fn a_saved_query_export_refuses_what_it_cannot_run_as_saved() {
    let (_dir, store) = temp_store();
    let id = workspace_with(
        &store,
        serde_json::json!([{ "id": "c1", "label": "people", "path": CSV }]),
        serde_json::json!([
            { "id": "q1", "name": "ok", "connection_id": "c1", "sql": "SELECT * FROM t" },
            { "id": "q2", "name": "no source", "sql": "SELECT * FROM t" },
            { "id": "q3", "name": "gone", "connection_id": "c9", "sql": "SELECT * FROM t" },
            { "id": "q4", "name": "writes", "connection_id": "c1",
              "sql": "COPY (SELECT * FROM t) TO '/tmp/lakeleto-export-test.csv'" },
            { "id": "q5", "name": "empty", "connection_id": "c1", "sql": "  " }
        ]),
        serde_json::json!([]),
    )
    .await;
    let get = |uri: String| {
        let store = store.clone();
        async move {
            let (st, _, body) = get_bytes(app_sql_store(None, store), &uri).await;
            (st, String::from_utf8_lossy(&body).to_string())
        }
    };
    let q = |rest: &str| format!("/v1/workspaces/{id}/queries/{rest}");

    let (st, why) = get(q("q2/export")).await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "{why}");
    assert!(why.contains("names no connection"), "{why}");
    let (st, why) = get(q("q3/export")).await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "{why}");
    assert!(why.contains("no longer has"), "{why}");
    let (st, why) = get(q("q4/export")).await;
    assert!(!st.is_success(), "the read-only guard holds: {st} {why}");
    assert!(!std::path::Path::new("/tmp/lakeleto-export-test.csv").exists());
    let (st, why) = get(q("q5/export")).await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "{why}");
    let (st, why) = get(q("nope/export")).await;
    assert_eq!(st, StatusCode::NOT_FOUND, "{why}");
    let (st, why) = get("/v1/workspaces/nope/queries/q1/export".to_string()).await;
    assert_eq!(st, StatusCode::NOT_FOUND, "{why}");
    // The query decides what is read: no path, sort, filter or columns from the URL.
    for extra in [
        "path=/etc/passwd",
        "filter=city:eq:London",
        "sort=name",
        "cols=name",
    ] {
        let (st, why) = get(q(&format!("q1/export?{extra}"))).await;
        assert_eq!(st, StatusCode::BAD_REQUEST, "{extra}: {why}");
    }
    let (st, why) = get(q("q1/export?fmt=xlsx")).await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "{why}");
    // A workspace id that is not one is refused before any path is built from it.
    let (st, why) = get("/v1/workspaces/..%2F..%2Fetc/queries/q1/export".to_string()).await;
    assert!(!st.is_success(), "{st} {why}");
}

#[tokio::test]
#[cfg(feature = "sql")]
async fn a_saved_query_export_is_confined_to_the_root() {
    let (_dir, store) = temp_store();
    let root = tempfile::tempdir().unwrap();
    let id = workspace_with(
        &store,
        serde_json::json!([{ "id": "c1", "label": "people", "path": CSV }]),
        serde_json::json!([{ "id": "q1", "name": "outside", "connection_id": "c1",
            "sql": "SELECT * FROM t" }]),
        serde_json::json!([]),
    )
    .await;
    let (st, _, body) = get_bytes(
        app_sql_store(Some(root.path()), store.clone()),
        &format!("/v1/workspaces/{id}/queries/q1/export"),
    )
    .await;
    assert_eq!(
        st,
        StatusCode::FORBIDDEN,
        "{}",
        String::from_utf8_lossy(&body)
    );
}

#[tokio::test]
#[cfg(feature = "sql")]
async fn a_saved_query_export_reads_its_source_as_the_query_does() {
    // A nested JSON source the query reads flattened, at a records path.
    let (_dir, store) = temp_store();
    let data = tempfile::tempdir().unwrap();
    let file = data.path().join("users.json");
    std::fs::write(
        &file,
        r#"{"data": [{"id": 1, "user": {"name": "Ada"}}, {"id": 2, "user": {"name": "Grace"}}]}"#,
    )
    .unwrap();
    let id = workspace_with(
        &store,
        serde_json::json!([{ "id": "c1", "label": "users", "path": file.display().to_string() }]),
        serde_json::json!([{ "id": "q1", "name": "names", "connection_id": "c1",
            "flatten": "all", "json_path": "/data",
            "sql": "SELECT \"user.name\" AS name FROM t ORDER BY id" }]),
        serde_json::json!([]),
    )
    .await;
    let (st, _, body) = get_bytes(
        app_sql_store(None, store.clone()),
        &format!("/v1/workspaces/{id}/queries/q1/export"),
    )
    .await;
    let text = String::from_utf8_lossy(&body).to_string();
    assert_eq!(st, StatusCode::OK, "{text}");
    assert_eq!(text, "name\nAda\nGrace\n");
}

#[tokio::test]
async fn engines_lists_a_saved_query_export_only_where_sql_runs() {
    let (_, without) = get_json("/v1/engines").await;
    let listed = |v: &serde_json::Value| {
        v["endpoints"].as_array().unwrap().iter().any(|e| {
            e.as_str()
                .unwrap()
                .starts_with("GET /v1/workspaces/{id}/queries/{query_id}/export")
        })
    };
    assert!(!listed(&without), "no SQL engine, so not offered");
    #[cfg(feature = "sql")]
    {
        let (st, with) = get_json_from(app_sql(), "/v1/engines").await;
        assert_eq!(st, StatusCode::OK);
        assert!(listed(&with));
    }
}

/// On a server with a database engine and no SQL over files, a saved query on a database exports
/// (its SQL names the database's own tables), one on a file is refused as `POST /v1/query` would
/// refuse it, and a result past the export's row cap is refused, not cut.
#[tokio::test]
#[cfg(feature = "sqlite")]
async fn a_saved_query_on_a_database_exports_whole_or_not_at_all() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("empty.db");
    std::fs::File::create(&db).unwrap();
    let (_store_dir, store) = temp_store();
    let id = workspace_with(
        &store,
        serde_json::json!([
            { "id": "db", "label": "db", "path": format!("sqlite://{}", db.display()) },
            { "id": "file", "label": "people", "path": CSV }
        ]),
        serde_json::json!([
            { "id": "q1", "name": "three", "connection_id": "db",
              "sql": "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 3) SELECT i FROM n" },
            { "id": "q2", "name": "file", "connection_id": "file", "sql": "SELECT * FROM t" },
            { "id": "q3", "name": "too many", "connection_id": "db",
              "sql": "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 1000005) SELECT i FROM n" }
        ]),
        serde_json::json!([]),
    )
    .await;
    let app = || {
        let read: Arc<dyn Engine> = Arc::new(LocalReaderEngine::default());
        let dbe: Arc<dyn Engine> = Arc::new(lakeleto::engine::database::DatabaseEngine::new());
        router(
            EngineRegistry::new(read).with_database(dbe),
            10_000,
            None,
            None,
            true,
            store.clone(),
        )
    };
    let (st, _, body) = get_bytes(app(), &format!("/v1/workspaces/{id}/queries/q1/export")).await;
    assert_eq!(st, StatusCode::OK, "{}", String::from_utf8_lossy(&body));
    assert_eq!(String::from_utf8_lossy(&body), "i\n1\n2\n3\n");

    let (st, _, body) = get_bytes(app(), &format!("/v1/workspaces/{id}/queries/q2/export")).await;
    assert_eq!(
        st,
        StatusCode::NOT_IMPLEMENTED,
        "{}",
        String::from_utf8_lossy(&body)
    );

    let (st, _, body) = get_bytes(app(), &format!("/v1/workspaces/{id}/queries/q3/export")).await;
    let why = String::from_utf8_lossy(&body);
    assert_eq!(st, StatusCode::PAYLOAD_TOO_LARGE, "{why}");
    assert!(why.contains("more than 1000000 rows"), "{why}");
}

/// `HEAD` of a saved query's export answers from the workspace alone: a dashboard asks it before
/// each refresh, and running the query for a body nobody reads would run it twice per refresh.
#[tokio::test]
#[cfg(feature = "sql")]
async fn a_saved_query_export_head_does_not_run_the_query() {
    let (_dir, store) = temp_store();
    let id = workspace_with(
        &store,
        serde_json::json!([{ "id": "c1", "label": "people", "path": CSV }]),
        // SQL that fails when run: a HEAD that ran it would not answer 200.
        serde_json::json!([{ "id": "q1", "name": "broken", "connection_id": "c1",
            "sql": "SELECT no_such_column FROM t" }]),
        serde_json::json!([]),
    )
    .await;
    let head = |uri: String| {
        let app = app_sql_store(None, store.clone());
        async move {
            let resp = app
                .oneshot(
                    Request::builder()
                        .method("HEAD")
                        .uri(uri)
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            let status = resp.status();
            let headers = resp.headers().clone();
            let body = to_bytes(resp.into_body(), usize::MAX).await.unwrap();
            (status, headers, body.len())
        }
    };
    let (st, headers, len) =
        head(format!("/v1/workspaces/{id}/queries/q1/export?fmt=parquet")).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(len, 0);
    assert_eq!(
        header(&headers, "content-type"),
        "application/vnd.apache.parquet"
    );
    assert!(headers.get("etag").is_none() && headers.get("last-modified").is_none());
    let (st, _, _) = head(format!("/v1/workspaces/{id}/queries/q9/export")).await;
    assert_eq!(st, StatusCode::NOT_FOUND);
    let (st, _, _) = head(format!("/v1/workspaces/{id}/queries/q1/export?path=x")).await;
    assert_eq!(st, StatusCode::BAD_REQUEST);
    // What a GET refuses without running anything, a HEAD refuses too: no 200 for an export the
    // GET would answer with a 400.
    let (_, mut ws) = send(
        app_store(store.clone()),
        "GET",
        &format!("/v1/workspaces/{id}"),
        None,
    )
    .await;
    ws["saved_queries"].as_array_mut().unwrap().extend([
        serde_json::json!({ "id": "q2", "name": "no source", "sql": "SELECT 1" }),
        serde_json::json!({ "id": "q3", "name": "unset", "connection_id": "c1",
                "sql": "SELECT * FROM t WHERE city = '{{city}}'" }),
    ]);
    let (st, _) = send(
        app_store(store.clone()),
        "PUT",
        &format!("/v1/workspaces/{id}"),
        Some(ws),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    for q in ["q2", "q3"] {
        let (st, _, _) = head(format!("/v1/workspaces/{id}/queries/{q}/export")).await;
        assert_eq!(st, StatusCode::BAD_REQUEST, "HEAD of {q}");
    }
    // And a GET of it does run it, and says why it failed.
    let (st, _, body) = get_bytes(
        app_sql_store(None, store.clone()),
        &format!("/v1/workspaces/{id}/queries/q1/export"),
    )
    .await;
    assert_eq!(
        st,
        StatusCode::BAD_REQUEST,
        "{}",
        String::from_utf8_lossy(&body)
    );
}

/// Through a remote engine a saved query's export is refused before anything is read: the peer
/// caps rows without saying so, and a dashboard showing the first rows would not say so either.
#[cfg(feature = "remote")]
#[test]
fn a_saved_query_export_refuses_a_remote_engine() {
    let (_dir, store) = temp_store();
    let mut ws = store.create("remote").unwrap();
    ws.connections.push(
        serde_json::from_value(serde_json::json!({ "id": "c1", "label": "people", "path": CSV }))
            .unwrap(),
    );
    ws.saved_queries.push(
        serde_json::from_value(serde_json::json!({
            "id": "q1", "name": "everyone", "connection_id": "c1", "sql": "SELECT * FROM t"
        }))
        .unwrap(),
    );
    let id = ws.id.clone();
    store.save(&id, &ws).unwrap();
    // Nothing listens on port 9: a request reaching it would fail, not be refused. The engine
    // wraps a blocking HTTP client, which must not be dropped inside the runtime.
    let remote: Arc<dyn Engine> = Arc::new(lakeleto::engine::remote::RemoteEngine::new(
        "http://127.0.0.1:9",
        None,
    ));
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let (status, body) = runtime.block_on(async {
        let app = router(
            EngineRegistry::new(remote.clone())
                .with_sql(remote.clone())
                .with_database(remote.clone()),
            10_000,
            None,
            None,
            true,
            store.clone(),
        );
        get_json_on(app, &format!("/v1/workspaces/{id}/queries/q1/export")).await
    });
    drop(runtime);
    drop(remote);
    assert_eq!(status, StatusCode::NOT_IMPLEMENTED, "{body}");
    assert!(
        body["error"]
            .as_str()
            .unwrap()
            .contains("export a saved query"),
        "{body}"
    );
}

/// A table inside a ZIP under `--root` reads, and lists, by the path through the archive: the
/// archive is what is confined. One outside the root is refused like any other file there.
#[cfg(feature = "zip")]
#[tokio::test]
async fn a_table_in_an_archive_is_confined_by_the_archive() {
    use std::io::Write;
    let write_zip = |path: &std::path::Path| {
        let mut zip = zip::ZipWriter::new(std::fs::File::create(path).unwrap());
        zip.start_file("data/t.csv", zip::write::SimpleFileOptions::default())
            .unwrap();
        zip.write_all(b"a,b\n1,2\n").unwrap();
        zip.finish().unwrap();
    };
    let root = tempfile::tempdir().unwrap();
    let inside = std::fs::canonicalize(root.path()).unwrap().join("d.zip");
    write_zip(&inside);
    let other = tempfile::tempdir().unwrap();
    let outside = other.path().join("d.zip");
    write_zip(&outside);

    let (status, body) = get_json_on(
        app_root(root.path().to_path_buf()),
        &format!("/v1/schema?path={}/data/t.csv", inside.display()),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["format"], "csv");
    assert_eq!(body["columns"].as_array().unwrap().len(), 2);

    let (status, body) = get_json_on(
        app_root(root.path().to_path_buf()),
        &format!("/v1/list?dir={}", inside.display()),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["entries"][0]["name"], "data");

    for path in [
        format!("{}/data/t.csv", outside.display()),
        outside.display().to_string(),
    ] {
        let (status, _) = get_json_on(
            app_root(root.path().to_path_buf()),
            &format!("/v1/schema?path={path}"),
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{path}");
    }
}

/// What a request to `uri`, addressed to `host` (no `Host` header when `None`), is answered with,
/// and its body as text.
async fn addressed(app: axum::Router, uri: &str, host: Option<&str>) -> (StatusCode, String) {
    let mut req = Request::builder().uri(uri);
    if let Some(host) = host {
        req = req.header("host", host);
    }
    let r = app.oneshot(req.body(Body::empty()).unwrap()).await.unwrap();
    let status = r.status();
    let body = to_bytes(r.into_body(), 1 << 20).await.unwrap();
    (status, String::from_utf8_lossy(&body).into_owned())
}

/// A server with no token answers only requests addressed to it by an IP address or `localhost`.
/// A web page whose DNS name was pointed at this machine (DNS rebinding) sends its own name as
/// the `Host`, and every route refuses it, the UI and `/healthz` included, with a 403 that names
/// the flag that takes the name.
#[tokio::test]
async fn a_server_with_no_token_refuses_a_request_addressed_to_another_name() {
    let schema = format!("/v1/schema?path={CSV}");
    for uri in [
        "/",
        "/index.html",
        "/healthz",
        "/v1/engines",
        schema.as_str(),
    ] {
        for host in [
            "evil.example",
            "evil.example:8080",
            "EVIL.example.:8080",
            "localhost.evil.example:8080",
            "127.0.0.1.nip.io:8080",
        ] {
            let (status, body) = addressed(app(), uri, Some(host)).await;
            assert_eq!(status, StatusCode::FORBIDDEN, "{uri} as {host}: {body}");
            assert!(body.contains("--allowed-host"), "{body}");
            assert!(body.contains("rebinding"), "{body}");
        }
    }
    // A write is refused before its body is read.
    let r = app()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/query")
                .header("host", "evil.example:8080")
                .header("content-type", "application/json")
                .body(Body::from(r#"{"sql":"select 1"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::FORBIDDEN);
}

/// The names a server with no token is reached by on this machine all still work: `localhost`
/// (and a `*.localhost` name, which browsers keep on this machine), any IP address, loopback or
/// not, with or without a port, and a request with no `Host` at all, which no browser sends.
#[tokio::test]
async fn a_server_with_no_token_answers_ip_addresses_and_localhost() {
    let schema = format!("/v1/schema?path={CSV}");
    for uri in ["/healthz", schema.as_str()] {
        for host in [
            None,
            Some("localhost"),
            Some("localhost:8080"),
            Some("LocalHost.:8080"),
            Some("lakeleto.localhost:8080"),
            Some("127.0.0.1"),
            Some("127.0.0.1:8080"),
            Some("[::1]:8080"),
            Some("[::1]"),
            Some("192.168.1.20:8080"),
            Some("[2001:db8::7]:8080"),
        ] {
            let (status, body) = addressed(app(), uri, host).await;
            assert_eq!(status, StatusCode::OK, "{uri} as {host:?}: {body}");
        }
    }
}

/// A request whose target names a host (`GET http://evil.example/…`) is held to that name too,
/// whatever its `Host` says; and a `Host` that is not text is refused.
#[tokio::test]
async fn a_server_with_no_token_checks_every_name_a_request_carries() {
    let (status, _) = addressed(
        app(),
        "http://evil.example:8080/healthz",
        Some("127.0.0.1:8080"),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let (status, _) = addressed(
        app(),
        "http://127.0.0.1:8080/healthz",
        Some("127.0.0.1:8080"),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let r = app()
        .oneshot(
            Request::builder()
                .uri("/healthz")
                .header(
                    "host",
                    axum::http::HeaderValue::from_bytes(b"caf\xe9.example").unwrap(),
                )
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::FORBIDDEN);
}

/// A server with a token answers any name: the token is what a page that rebound a name lacks.
#[tokio::test]
async fn a_server_with_a_token_answers_any_name() {
    let r = app_auth("s3cret")
        .oneshot(
            Request::builder()
                .uri(format!("/v1/schema?path={CSV}"))
                .header("host", "lakeleto.internal:8080")
                .header("authorization", "Bearer s3cret")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::OK);
    let (status, _) = addressed(app_auth("s3cret"), "/", Some("lakeleto.internal")).await;
    assert_eq!(status, StatusCode::OK);
}

// ---- a workspace save that cannot silently lose work (N0, protocol 1.15) ----

/// One request to a workspace route, with headers: the status, the `ETag` and the body.
async fn ws_call(
    store: &Arc<dyn WorkspaceStore>,
    method: &str,
    id: &str,
    if_match: Option<&str>,
    body: Option<&serde_json::Value>,
) -> (StatusCode, Option<String>, serde_json::Value) {
    let mut builder = Request::builder()
        .method(method)
        .uri(format!("/v1/workspaces/{id}"));
    if let Some(v) = if_match {
        builder = builder.header("if-match", v);
    }
    let req = match body {
        Some(v) => builder
            .header("content-type", "application/json")
            .body(Body::from(v.to_string()))
            .unwrap(),
        None => builder.body(Body::empty()).unwrap(),
    };
    let resp = app_store(store.clone()).oneshot(req).await.unwrap();
    let status = resp.status();
    let etag = resp
        .headers()
        .get("etag")
        .map(|v| v.to_str().unwrap().to_string());
    let bytes = to_bytes(resp.into_body(), usize::MAX).await.unwrap();
    let json = serde_json::from_slice(&bytes).unwrap_or(serde_json::Value::Null);
    (status, etag, json)
}

#[tokio::test]
async fn two_clients_on_one_version_the_second_save_is_a_409_with_the_document_as_it_is() {
    let dir = tempfile::tempdir().unwrap();
    let store: Arc<dyn WorkspaceStore> = Arc::new(LocalStore::at(dir.path()).unwrap());
    let id = store.create("shared").unwrap().id;

    // Both load it. The ETag is the document's version, quoted.
    let (st, etag, doc) = ws_call(&store, "GET", &id, None, None).await;
    assert_eq!(st, StatusCode::OK);
    let etag = etag.expect("GET names the version");
    assert_eq!(etag, format!("\"{}\"", doc["updated_at_ms"]));

    // The first saves two tabs, holding that version.
    let mut first = doc.clone();
    first["tabs"] = serde_json::json!([
        { "id": "a1", "kind": "data", "ref_id": "c1" },
        { "id": "a2", "kind": "data", "ref_id": "c2" },
    ]);
    let (st, etag1, saved) = ws_call(&store, "PUT", &id, Some(&etag), Some(&first)).await;
    assert_eq!(st, StatusCode::OK, "{saved}");
    let etag1 = etag1.expect("a save names the new version");
    assert_ne!(etag1, etag);

    // The second, still holding the old one, is refused and handed the document as it is now.
    let mut second = doc.clone();
    second["tabs"] = serde_json::json!([{ "id": "b1", "kind": "data", "ref_id": "c3" }]);
    let (st, etag_now, body) = ws_call(&store, "PUT", &id, Some(&etag), Some(&second)).await;
    assert_eq!(st, StatusCode::CONFLICT, "{body}");
    assert_eq!(etag_now.as_deref(), Some(etag1.as_str()));
    assert!(
        body["error"].as_str().unwrap().contains("changed since"),
        "{body}"
    );
    let tabs: Vec<&str> = body["current"]["tabs"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t["id"].as_str().unwrap())
        .collect();
    assert_eq!(
        tabs,
        ["a1", "a2"],
        "the first writer's tabs are still there"
    );
    assert_eq!(store.get(&id).unwrap().tabs.len(), 2, "nothing was written");

    // With the version it was handed, the second saves.
    let (st, _, saved) = ws_call(&store, "PUT", &id, Some(&etag1), Some(&second)).await;
    assert_eq!(st, StatusCode::OK, "{saved}");
    assert_eq!(saved["tabs"].as_array().unwrap().len(), 1);
}

#[tokio::test]
async fn a_save_with_no_if_match_is_taken_as_before_and_one_that_cannot_be_read_is_a_400() {
    let dir = tempfile::tempdir().unwrap();
    let store: Arc<dyn WorkspaceStore> = Arc::new(LocalStore::at(dir.path()).unwrap());
    let id = store.create("solo").unwrap().id;
    let (_, etag, mut doc) = ws_call(&store, "GET", &id, None, None).await;
    let etag = etag.unwrap();

    // An older client sends no precondition, and its body still says the version it loaded: the
    // save is taken, twice over.
    doc["name"] = "first".into();
    let (st, ..) = ws_call(&store, "PUT", &id, None, Some(&doc)).await;
    assert_eq!(st, StatusCode::OK);
    doc["name"] = "second".into();
    let (st, _, saved) = ws_call(&store, "PUT", &id, None, Some(&doc)).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(saved["name"], "second");

    // `*` asks only that the workspace exists.
    let (st, ..) = ws_call(&store, "PUT", &id, Some("*"), Some(&doc)).await;
    assert_eq!(st, StatusCode::OK);
    // A weak tag, and a list of tags, are read for their versions.
    let now = format!("\"{}\"", store.get(&id).unwrap().updated_at_ms);
    let (st, ..) = ws_call(&store, "PUT", &id, Some(&format!("W/{now}")), Some(&doc)).await;
    assert_eq!(st, StatusCode::OK);
    let now = format!("\"{}\"", store.get(&id).unwrap().updated_at_ms);
    let (st, ..) = ws_call(
        &store,
        "PUT",
        &id,
        Some(&format!("{etag}, {now}")),
        Some(&doc),
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    // A precondition that cannot be read is refused: taking it for none would overwrite.
    for bad in ["\"yesterday\"", "12", "\"12", "", "\"-3\""] {
        let before = store.get(&id).unwrap().updated_at_ms;
        let (st, _, body) = ws_call(&store, "PUT", &id, Some(bad), Some(&doc)).await;
        assert_eq!(st, StatusCode::BAD_REQUEST, "{bad:?}: {body}");
        assert!(
            body["error"].as_str().unwrap().contains("If-Match"),
            "{body}"
        );
        assert_eq!(
            store.get(&id).unwrap().updated_at_ms,
            before,
            "{bad:?} wrote"
        );
    }
    // A workspace that is not there is a 404, with or without one.
    let (st, ..) = ws_call(&store, "PUT", "ws-nope", Some(&etag), Some(&doc)).await;
    assert_eq!(st, StatusCode::NOT_FOUND);
}

// ---- open tabs are each caller's own (protocol 1.16) ----

/// One request to a route under a workspace: the status, the `ETag` and the body.
async fn ws_sub_call(
    store: &Arc<dyn WorkspaceStore>,
    method: &str,
    path: &str,
    if_match: Option<&str>,
    body: Option<serde_json::Value>,
) -> (StatusCode, Option<String>, serde_json::Value) {
    let mut builder = Request::builder().method(method).uri(path);
    if let Some(v) = if_match {
        builder = builder.header("if-match", v);
    }
    let req = match body {
        Some(v) => builder
            .header("content-type", "application/json")
            .body(Body::from(v.to_string()))
            .unwrap(),
        None => builder.body(Body::empty()).unwrap(),
    };
    let resp = app_store(store.clone()).oneshot(req).await.unwrap();
    let status = resp.status();
    let etag = resp
        .headers()
        .get("etag")
        .map(|v| v.to_str().unwrap().to_string());
    let bytes = to_bytes(resp.into_body(), usize::MAX).await.unwrap();
    let json = serde_json::from_slice(&bytes).unwrap_or(serde_json::Value::Null);
    (status, etag, json)
}

#[tokio::test]
async fn tabs_are_kept_beside_the_workspace_and_saved_under_their_own_version() {
    let dir = tempfile::tempdir().unwrap();
    let store: Arc<dyn WorkspaceStore> = Arc::new(LocalStore::at(dir.path()).unwrap());
    let id = store.create("shared").unwrap().id;
    let tabs = format!("/v1/workspaces/{id}/tabs");
    let (_, ws_etag, _) = ws_call(&store, "GET", &id, None, None).await;

    // Never saved: `tabs` is null at version 0, which is what a first save names.
    let (st, etag, body) = ws_sub_call(&store, "GET", &tabs, None, None).await;
    assert_eq!(st, StatusCode::OK, "{body}");
    assert_eq!(
        body,
        serde_json::json!({ "tabs": null, "updated_at_ms": 0 })
    );
    assert_eq!(etag.as_deref(), Some("\"0\""));

    let two = serde_json::json!({ "tabs": [
        { "id": "a1", "kind": "connection", "ref_id": "", "view": { "sql": "SELECT 1" } },
        { "id": "a2", "kind": "connection", "ref_id": "", "view": { "sql": "SELECT 2" } },
    ]});
    let (st, etag1, saved) =
        ws_sub_call(&store, "PUT", &tabs, Some("\"0\""), Some(two.clone())).await;
    assert_eq!(st, StatusCode::OK, "{saved}");
    assert_eq!(
        saved["tabs"], two["tabs"],
        "a tab's view comes back as it went in"
    );
    let etag1 = etag1.expect("a save names the new version");
    assert_eq!(etag1, format!("\"{}\"", saved["updated_at_ms"]));

    // A second window, still at "never saved", is refused and handed the tabs as they are.
    let one = serde_json::json!({ "tabs": [{ "id": "b1", "kind": "connection", "ref_id": "", "view": {} }] });
    let (st, etag_now, body) =
        ws_sub_call(&store, "PUT", &tabs, Some("\"0\""), Some(one.clone())).await;
    assert_eq!(st, StatusCode::CONFLICT, "{body}");
    assert_eq!(etag_now.as_deref(), Some(etag1.as_str()));
    assert_eq!(body["current"]["tabs"], two["tabs"]);
    assert!(
        body["error"].as_str().unwrap().contains("changed since"),
        "{body}"
    );
    let (st, ..) = ws_sub_call(&store, "PUT", &tabs, Some("yesterday"), Some(one.clone())).await;
    assert_eq!(st, StatusCode::BAD_REQUEST);
    // Closing every tab is saved as that, not as "never saved".
    let (st, _, closed) = ws_sub_call(
        &store,
        "PUT",
        &tabs,
        Some(&etag1),
        Some(serde_json::json!({ "tabs": [] })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(closed["tabs"], serde_json::json!([]));
    let (_, _, again) = ws_sub_call(&store, "GET", &tabs, None, None).await;
    assert_eq!(again["tabs"], serde_json::json!([]));

    // None of it touched the workspace document or its version.
    let (_, ws_etag_now, doc) = ws_call(&store, "GET", &id, None, None).await;
    assert_eq!(ws_etag_now, ws_etag);
    assert_eq!(doc["tabs"], serde_json::json!([]));

    // An export carries the caller's tabs, so an import reopens on them.
    ws_sub_call(&store, "PUT", &tabs, None, Some(two.clone())).await;
    let (st, _, bundle) = ws_sub_call(
        &store,
        "GET",
        &format!("/v1/workspaces/{id}/export"),
        None,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(bundle["workspace"]["tabs"], two["tabs"]);

    // Imported, the bundle's tabs are the importer's own again, and the new document has none.
    let (st, _, imported) =
        ws_sub_call(&store, "POST", "/v1/workspaces/import", None, Some(bundle)).await;
    assert_eq!(st, StatusCode::OK, "{imported}");
    assert_eq!(imported["tabs"], serde_json::json!([]));
    let new_id = imported["id"].as_str().unwrap();
    let (_, _, theirs) = ws_sub_call(
        &store,
        "GET",
        &format!("/v1/workspaces/{new_id}/tabs"),
        None,
        None,
    )
    .await;
    assert_eq!(theirs["tabs"], two["tabs"]);

    // No workspace, no tabs.
    let (st, ..) = ws_sub_call(&store, "GET", "/v1/workspaces/ws-nope/tabs", None, None).await;
    assert_eq!(st, StatusCode::NOT_FOUND);
    let (st, ..) = ws_sub_call(
        &store,
        "PUT",
        "/v1/workspaces/ws-nope/tabs",
        None,
        Some(one),
    )
    .await;
    assert_eq!(st, StatusCode::NOT_FOUND);
}

/// A store that keeps no tabs of its own answers `501`, which is what tells a client to keep
/// them in the workspace document as before.
#[tokio::test]
async fn a_store_that_keeps_no_tabs_says_so_with_a_501() {
    let store: Arc<dyn WorkspaceStore> = Arc::new(RecordingStore::new());
    let id = store.create("old store").unwrap().id;
    let tabs = format!("/v1/workspaces/{id}/tabs");
    let (st, _, body) = ws_sub_call(&store, "GET", &tabs, None, None).await;
    assert_eq!(st, StatusCode::NOT_IMPLEMENTED, "{body}");
    let (st, ..) = ws_sub_call(
        &store,
        "PUT",
        &tabs,
        None,
        Some(serde_json::json!({ "tabs": [] })),
    )
    .await;
    assert_eq!(st, StatusCode::NOT_IMPLEMENTED);
    // Its export is the document as it is, and an import keeps a bundle's tabs in the new
    // document, the only place such a store has for them.
    let mut doc = store.get(&id).unwrap();
    doc.tabs = vec![lakeleto::workspace::Tab {
        id: "t1".into(),
        kind: "connection".into(),
        ref_id: String::new(),
        view: serde_json::json!({ "sql": "SELECT 1" }),
    }];
    store.save(&id, &doc).unwrap();
    let (st, _, bundle) = ws_sub_call(
        &store,
        "GET",
        &format!("/v1/workspaces/{id}/export"),
        None,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(bundle["workspace"]["tabs"][0]["id"], "t1");
    let (st, _, imported) =
        ws_sub_call(&store, "POST", "/v1/workspaces/import", None, Some(bundle)).await;
    assert_eq!(st, StatusCode::OK, "{imported}");
    assert_eq!(imported["tabs"][0]["id"], "t1");
}

// ---- notes (protocol 1.17) ----

/// A note is part of the workspace document. A `PUT` from a client that does not know notes
/// (its JSON has no `notes` key) keeps them; one with `"notes": []` removes them.
#[tokio::test]
async fn a_put_without_a_notes_key_keeps_the_notes_and_an_empty_list_removes_them() {
    let dir = tempfile::tempdir().unwrap();
    let store: Arc<dyn WorkspaceStore> = Arc::new(LocalStore::at(dir.path()).unwrap());
    let id = store.create("with notes").unwrap().id;
    let (_, _, mut doc) = ws_call(&store, "GET", &id, None, None).await;
    assert!(
        doc.get("notes").is_none(),
        "no notes key until there are notes: {doc}"
    );

    doc["notes"] = serde_json::json!([{
        "id": "n1", "title": "runbook/first", "body_md": "# Hello\n\n<script>alert(1)</script>",
        "created_at_ms": 1, "updated_at_ms": 2, "anchors": [{ "conn": "c1" }],
    }]);
    let (st, _, saved) = ws_call(&store, "PUT", &id, None, Some(&doc)).await;
    assert_eq!(st, StatusCode::OK, "{saved}");
    // The body is kept as it was written: the server never reads or renders it.
    assert_eq!(saved["notes"][0]["body_md"], doc["notes"][0]["body_md"]);
    assert_eq!(saved["notes"][0]["anchors"][0]["conn"], "c1");

    let mut older = saved.clone();
    older.as_object_mut().unwrap().remove("notes");
    older["name"] = "from an older client".into();
    let (st, _, kept) = ws_call(&store, "PUT", &id, None, Some(&older)).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(kept["name"], "from an older client");
    assert_eq!(kept["notes"][0]["id"], "n1");

    let mut cleared = kept.clone();
    cleared["notes"] = serde_json::json!([]);
    let (st, _, gone) = ws_call(&store, "PUT", &id, None, Some(&cleared)).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(gone["notes"], serde_json::json!([]));
}
