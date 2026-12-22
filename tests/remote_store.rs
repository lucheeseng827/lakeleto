//! `RemoteStore` round-trip against a live in-process `lakeleto serve` — proving the
//! store-swap seam end-to-end over real HTTP: another server that speaks
//! `/v1/workspaces/*` (here: our own router, backed by a `LocalStore`; in production:
//! a second `lakeleto serve` or the Lakeleto Cloud plane) is a drop-in workspace backend.
//! Run with: `cargo test --features serve,remote --test remote_store`.
#![cfg(all(feature = "serve", feature = "remote"))]

use std::sync::Arc;

use lakeleto::api::router;
use lakeleto::engine::Engine;
use lakeleto::workspace::{new_run_id, now_ms, LocalStore, RunRecord, RunStatus, WorkspaceStore};
use lakeleto::workspace_remote::RemoteStore;
use lakeleto::EngineRegistry;
use lakeleto::RequestContext;
use lakeleto::{LocalReaderEngine, Source};

const CSV: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/examples/people.csv");

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn remote_store_round_trips_against_a_live_server() {
    // The "plane": an in-process lakeleto serve router over its own LocalStore.
    let dir = tempfile::tempdir().unwrap();
    let backend: Arc<dyn WorkspaceStore> = Arc::new(LocalStore::at(dir.path()).unwrap());
    let read: Arc<dyn Engine> = Arc::new(LocalReaderEngine::default());
    let app = router(EngineRegistry::new(read), 10_000, None, None, true, backend);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });

    // The client side runs on a blocking thread (RemoteStore is sync, like every store).
    tokio::task::spawn_blocking(move || {
        let rs = RemoteStore::new(format!("http://{addr}"), None);

        // CRUD.
        let ws = rs.create("synced from the laptop").unwrap();
        assert_eq!(rs.list().unwrap().len(), 1);
        let mut fetched = rs.get(&ws.id).unwrap();
        fetched.name = "renamed remotely".into();
        assert_eq!(rs.save(&ws.id, &fetched).unwrap().name, "renamed remotely");

        // Local execution → synced record + cached result bytes.
        let source = Source::resolve(CSV, None).unwrap();
        let rb = LocalReaderEngine::default()
            .preview(&RequestContext::detached(), &source, 10)
            .unwrap();
        let rec = RunRecord {
            id: new_run_id(),
            at_ms: now_ms(),
            sql: Some("SELECT * FROM t".into()),
            source_path: CSV.into(),
            format: Some("csv".into()),
            status: RunStatus::Ok,
            error: None,
            row_count: Some(rb.num_rows() as u64),
            duration_ms: 1,
            cached: true,
            flatten: None,
            json_path: None,
            truncated: Some(false),
        };
        rs.append_run(&ws.id, &rec, Some(&rb)).unwrap();

        // The synced history + a windowed read of the remote cache.
        let hist = rs.history(&ws.id).unwrap();
        assert_eq!(hist.len(), 1);
        assert_eq!(hist[0].id, rec.id);
        let win = rs.run_result(&ws.id, &rec.id, 0, 3).unwrap();
        assert_eq!(win.num_rows(), 3);

        // Whether a run has a result, asked with `HEAD`: the server's own store answers.
        assert!(rs.has_result(&ws.id, &rec.id).unwrap());
        assert!(!rs.has_result(&ws.id, &new_run_id()).unwrap());

        // Portable bundle round-trip mints a fresh id server-side.
        let bundle = rs.export(&ws.id).unwrap();
        assert_eq!(bundle.bundle_version, 1);
        let imported = rs.import(&bundle).unwrap();
        assert_ne!(imported.id, ws.id);

        // Remote errors keep their class: a missing workspace is NotFound here too.
        assert!(rs.get("ws-does-not-exist").is_err());

        rs.delete(&ws.id).unwrap();
        assert!(rs.get(&ws.id).is_err());
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn failed_result_upload_never_records_history() {
    // append_run must upload the result BEFORE posting the history record (same ordering as
    // LocalStore: cache first, record second). Force the upload to fail — a run id the
    // server's path-safety check rejects — and the history must stay empty: no record may
    // ever claim `cached: true` for bytes that never landed.
    let dir = tempfile::tempdir().unwrap();
    let backend: Arc<dyn WorkspaceStore> = Arc::new(LocalStore::at(dir.path()).unwrap());
    let read: Arc<dyn Engine> = Arc::new(LocalReaderEngine::default());
    let app = router(EngineRegistry::new(read), 10_000, None, None, true, backend);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });

    tokio::task::spawn_blocking(move || {
        let rs = RemoteStore::new(format!("http://{addr}"), None);
        let ws = rs.create("ordering").unwrap();
        let source = Source::resolve(CSV, None).unwrap();
        let rb = LocalReaderEngine::default()
            .preview(&RequestContext::detached(), &source, 5)
            .unwrap();
        let rec = RunRecord {
            id: "run..not-path-safe".into(), // rejected by the server's safe_id on the PUT
            at_ms: now_ms(),
            sql: Some("SELECT * FROM t".into()),
            source_path: CSV.into(),
            format: Some("csv".into()),
            status: RunStatus::Ok,
            error: None,
            row_count: Some(rb.num_rows() as u64),
            duration_ms: 1,
            cached: true,
            flatten: None,
            json_path: None,
            truncated: Some(false),
        };
        assert!(rs.append_run(&ws.id, &rec, Some(&rb)).is_err());
        // The upload failed first, so the lying history record was never posted.
        assert!(rs.history(&ws.id).unwrap().is_empty());
    })
    .await
    .unwrap();
}

/// The queue's `cache-opt-in` done-when, over real HTTP: on a server whose workspaces are another
/// server's (`RemoteStore`), a run with default settings sends that server its history record,
/// `cached: false`, and no result: the far server's results route is never asked. Opting in sends
/// exactly one. The router-level test in `tests/api.rs` proves the store is never offered the
/// rows; this proves nothing reaches the wire.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_uncached_run_sends_the_far_store_no_result() {
    use axum::body::{to_bytes, Body};
    use axum::http::{Request, StatusCode};
    use tower::ServiceExt;

    // The far server, recording every request it is sent as `METHOD path`.
    let dir = tempfile::tempdir().unwrap();
    let far_store: Arc<dyn WorkspaceStore> = Arc::new(LocalStore::at(dir.path()).unwrap());
    let read: Arc<dyn Engine> = Arc::new(LocalReaderEngine::default());
    let seen = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
    let kept = seen.clone();
    let far = router(
        EngineRegistry::new(read),
        10_000,
        None,
        None,
        true,
        far_store.clone(),
    )
    .layer(axum::middleware::from_fn(
        move |req: axum::extract::Request, next: axum::middleware::Next| {
            let kept = kept.clone();
            async move {
                kept.lock()
                    .unwrap()
                    .push(format!("{} {}", req.method(), req.uri().path()));
                next.run(req).await
            }
        },
    ));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, far).await.unwrap();
    });
    let results_sent = || {
        seen.lock()
            .unwrap()
            .iter()
            .filter(|r| r.ends_with("/result") && !r.starts_with("HEAD "))
            .count()
    };

    // The near server, its workspaces the far server's. A blocking client is made, and dropped,
    // off the async threads.
    let remote: Arc<dyn WorkspaceStore> = tokio::task::spawn_blocking(move || {
        Arc::new(RemoteStore::new(format!("http://{addr}"), None)) as Arc<dyn WorkspaceStore>
    })
    .await
    .unwrap();
    std::mem::forget(remote.clone());
    let read: Arc<dyn Engine> = Arc::new(LocalReaderEngine::default());
    let near = router(EngineRegistry::new(read), 10_000, None, None, true, remote);
    let ask = |method: &str, uri: String, body: serde_json::Value| {
        let near = near.clone();
        let req = Request::builder()
            .method(method)
            .uri(uri)
            .header("content-type", "application/json")
            .body(Body::from(body.to_string()))
            .unwrap();
        async move {
            let resp = near.oneshot(req).await.unwrap();
            let status = resp.status();
            let body = to_bytes(resp.into_body(), usize::MAX).await.unwrap();
            (
                status,
                serde_json::from_slice::<serde_json::Value>(&body).unwrap(),
            )
        }
    };

    let (status, ws) = ask(
        "POST",
        "/v1/workspaces".into(),
        serde_json::json!({ "name": "egress" }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{ws}");
    let id = ws["id"].as_str().unwrap().to_string();

    // Default settings: no `cache`.
    let run_uri = format!("/v1/workspaces/{id}/runs");
    let (status, run) = ask(
        "POST",
        run_uri.clone(),
        serde_json::json!({ "path": CSV, "preview": 3 }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{run}");
    assert_eq!(
        results_sent(),
        0,
        "no result reached the far server: {:?}",
        seen.lock().unwrap()
    );
    let history = {
        let (far_store, id) = (far_store.clone(), id.clone());
        tokio::task::spawn_blocking(move || far_store.history(&id).unwrap())
            .await
            .unwrap()
    };
    assert_eq!(history.len(), 1, "the record did");
    assert!(!history[0].cached);
    let run_id = history[0].id.clone();
    let has = {
        let (far_store, id) = (far_store.clone(), id.clone());
        tokio::task::spawn_blocking(move || far_store.has_result(&id, &run_id).unwrap())
            .await
            .unwrap()
    };
    assert!(!has, "the far server holds no result for it");

    // Opted in: exactly one result is sent.
    let (status, run) = ask(
        "POST",
        run_uri,
        serde_json::json!({ "path": CSV, "preview": 3, "cache": true }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{run}");
    assert_eq!(results_sent(), 1, "{:?}", seen.lock().unwrap());
}
