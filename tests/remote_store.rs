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

/// A save through `RemoteStore` carries its precondition to the far server, and a far refusal
/// is a conflict here too, not a gateway error: a server syncing its workspaces (`serve
/// --workspace-remote`) hands its own client the same 409 (N0).
#[tokio::test]
async fn a_stale_save_through_the_remote_store_is_a_conflict_not_a_gateway_error() {
    let dir = tempfile::tempdir().unwrap();
    let far_store: Arc<dyn WorkspaceStore> = Arc::new(LocalStore::at(dir.path()).unwrap());
    let read: Arc<dyn Engine> = Arc::new(LocalReaderEngine::default());
    let app = router(
        EngineRegistry::new(read),
        10_000,
        None,
        None,
        true,
        far_store.clone(),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });

    tokio::task::spawn_blocking(move || {
        let rs = RemoteStore::new(format!("http://{addr}"), None);
        let ws = rs.create("shared").unwrap();
        let (mut a, mut b) = (rs.get(&ws.id).unwrap(), rs.get(&ws.id).unwrap());

        a.name = "the first".into();
        let saved = rs.save_if(&ws.id, &a, Some(a.updated_at_ms)).unwrap();
        assert!(saved.updated_at_ms > ws.updated_at_ms);

        b.name = "the second".into();
        let err = rs.save_if(&ws.id, &b, Some(b.updated_at_ms)).unwrap_err();
        assert!(
            matches!(err, lakeleto::EngineError::Conflict(_)),
            "a far 409 is a conflict: {err:?}"
        );
        assert_eq!(far_store.get(&ws.id).unwrap().name, "the first");

        // With the far server's version, and with none, it saves.
        let ok = rs.save_if(&ws.id, &b, Some(saved.updated_at_ms)).unwrap();
        assert_eq!(ok.name, "the second");
        assert_eq!(rs.save(&ws.id, &a).unwrap().name, "the first");
    })
    .await
    .unwrap();
}

/// A caller's tabs go through `RemoteStore` to the far server, under their own version, and a
/// far server that has no such route is told apart from a workspace that is not there.
#[tokio::test]
async fn tabs_go_to_the_far_server_and_one_without_the_route_is_unsupported() {
    let dir = tempfile::tempdir().unwrap();
    let far_store: Arc<dyn WorkspaceStore> = Arc::new(LocalStore::at(dir.path()).unwrap());
    let read: Arc<dyn Engine> = Arc::new(LocalReaderEngine::default());
    let app = router(
        EngineRegistry::new(read),
        10_000,
        None,
        None,
        true,
        far_store.clone(),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });

    // A far server from before the route: it has the workspace, and a JSON 404 for its tabs.
    let old = axum::Router::new().route(
        "/v1/workspaces/{id}",
        axum::routing::get(|| async {
            axum::Json(serde_json::json!({
                "id": "ws-old", "name": "old", "created_at_ms": 1, "updated_at_ms": 2
            }))
        }),
    );
    let old_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let old_addr = old_listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(old_listener, old).await.unwrap();
    });

    tokio::task::spawn_blocking(move || {
        let rs = RemoteStore::new(format!("http://{addr}"), None);
        let ws = rs.create("synced").unwrap();
        let none = rs.tabs(&ws.id, "ignored").unwrap();
        assert_eq!((none.tabs, none.updated_at_ms), (None, 0));
        let tab = lakeleto::workspace::Tab {
            id: "t1".into(),
            kind: "connection".into(),
            ref_id: String::new(),
            view: serde_json::json!({ "sql": "SELECT 1" }),
        };
        let saved = rs
            .save_tabs(&ws.id, "ignored", std::slice::from_ref(&tab), Some(0))
            .unwrap();
        assert_eq!(saved.tabs.as_ref().unwrap()[0].view["sql"], "SELECT 1");
        // The far server keeps them under its own caller, whatever name was passed here.
        assert_eq!(far_store.tabs(&ws.id, "").unwrap(), saved);
        let err = rs.save_tabs(&ws.id, "ignored", &[], Some(0)).unwrap_err();
        assert!(matches!(err, lakeleto::EngineError::Conflict(_)), "{err:?}");
        // A workspace that is not there is still a 404.
        let err = rs.tabs("ws-nope", "x").unwrap_err();
        assert!(matches!(err, lakeleto::EngineError::Io(_)), "{err:?}");

        let old = RemoteStore::new(format!("http://{old_addr}"), None);
        for r in [
            old.tabs("ws-old", "x").map(|_| ()),
            old.save_tabs("ws-old", "x", &[], None).map(|_| ()),
        ] {
            assert!(
                matches!(r, Err(lakeleto::EngineError::UnsupportedOperation { .. })),
                "a far server with no tabs route: {r:?}"
            );
        }
    })
    .await
    .unwrap();
}

/// A far server from before notes reads a workspace, drops the field it does not know and
/// answers `200` with the rest. Through `RemoteStore` that must not pass for a save: the notes
/// were sent and are gone, and the person who wrote them would learn it at the next reload.
#[tokio::test]
async fn a_far_server_that_drops_notes_fails_the_save_out_loud() {
    let old = axum::Router::new().route(
        "/v1/workspaces/{id}",
        axum::routing::put(
            |axum::Json(mut doc): axum::Json<serde_json::Value>| async move {
                doc.as_object_mut().unwrap().remove("notes");
                axum::Json(doc)
            },
        ),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, old).await.unwrap();
    });

    tokio::task::spawn_blocking(move || {
        let rs = RemoteStore::new(format!("http://{addr}"), None);
        let mut doc: lakeleto::workspace::Workspace = serde_json::from_value(serde_json::json!({
            "id": "ws-1", "name": "far", "created_at_ms": 1, "updated_at_ms": 2,
        }))
        .unwrap();
        // With no notes to lose, the save is the far server's to answer, as before.
        assert_eq!(rs.save(&doc.id, &doc).unwrap().name, "far");
        doc.notes = Some(Vec::new());
        assert!(
            rs.save(&doc.id, &doc).is_ok(),
            "an empty list loses nothing"
        );

        doc.notes = Some(vec![serde_json::from_value(serde_json::json!({
            "id": "n1", "title": "kept?", "body_md": "an hour of writing",
        }))
        .unwrap()]);
        let err = rs.save(&doc.id, &doc).unwrap_err();
        assert!(
            matches!(err, lakeleto::EngineError::UnsupportedOperation { .. }),
            "{err:?}"
        );
        let said = err.to_string();
        assert!(said.contains("notes") && said.contains("1.17"), "{said}");
    })
    .await
    .unwrap();
}

/// A far server whose store keeps no tabs answers `501`. That is "not kept here", the same as
/// a far server without the route, so a client keeps its tabs in the document and an export or
/// an import still works. It used to come back as a gateway error.
#[tokio::test]
async fn a_far_501_for_tabs_is_unsupported_and_an_import_still_works() {
    let doc = || {
        serde_json::json!({
            "id": "ws-1", "name": "far", "created_at_ms": 1, "updated_at_ms": 2,
            "tabs": [{ "id": "t1", "kind": "connection", "ref_id": "", "view": {} }],
        })
    };
    let no_tabs = || async {
        (
            axum::http::StatusCode::NOT_IMPLEMENTED,
            axum::Json(serde_json::json!({ "error": "this store keeps no tabs" })),
        )
    };
    let far = axum::Router::new()
        .route(
            "/v1/workspaces/{id}/tabs",
            axum::routing::get(no_tabs).put(no_tabs),
        )
        .route(
            "/v1/workspaces/{id}/export",
            axum::routing::get(move || async move {
                axum::Json(
                    serde_json::json!({ "bundle_version": 1, "workspace": doc(), "history": [] }),
                )
            }),
        )
        .route(
            "/v1/workspaces/import",
            axum::routing::post(|axum::Json(b): axum::Json<serde_json::Value>| async move {
                axum::Json(b["workspace"].clone())
            }),
        )
        .route(
            "/v1/workspaces/{id}",
            axum::routing::put(|axum::Json(d): axum::Json<serde_json::Value>| async move {
                axum::Json(d)
            }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, far).await.unwrap();
    });
    tokio::task::spawn_blocking(move || {
        let rs = RemoteStore::new(format!("http://{addr}"), None);
        for r in [
            rs.tabs("ws-1", "x").map(|_| ()),
            rs.save_tabs("ws-1", "x", &[], None).map(|_| ()),
        ] {
            assert!(
                matches!(r, Err(lakeleto::EngineError::UnsupportedOperation { .. })),
                "{r:?}"
            );
        }
        let bundle = lakeleto::workspace::export_with_tabs(&rs, "ws-1", "x").unwrap();
        assert_eq!(
            bundle.workspace.tabs.len(),
            1,
            "the document's, where none are kept"
        );
        let one = lakeleto::workspace::ONE_CALLER;
        let ws = lakeleto::workspace::import_with_tabs(&rs, &bundle, one).unwrap();
        assert_eq!(ws.tabs.len(), 1);
    })
    .await
    .unwrap();
}

/// A save with notes to a far server that says it is from before them is refused before it is
/// sent, so nothing of it is half saved.
#[tokio::test]
async fn a_save_with_notes_is_not_sent_to_a_far_server_from_before_them() {
    let puts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let seen = puts.clone();
    let far = axum::Router::new()
        .route(
            "/v1/engines",
            axum::routing::get(|| async { axum::Json(serde_json::json!({ "protocol": "1.16" })) }),
        )
        .route(
            "/v1/workspaces/{id}",
            axum::routing::put(move |axum::Json(d): axum::Json<serde_json::Value>| {
                seen.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                async move { axum::Json(d) }
            }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, far).await.unwrap();
    });
    tokio::task::spawn_blocking(move || {
        let rs = RemoteStore::new(format!("http://{addr}"), None);
        let mut doc: lakeleto::workspace::Workspace = serde_json::from_value(serde_json::json!({
            "id": "ws-1", "name": "far", "created_at_ms": 1, "updated_at_ms": 2,
            "notes": [{ "id": "n1", "title": "t", "body_md": "b" }],
        }))
        .unwrap();
        let err = rs.save(&doc.id, &doc).unwrap_err();
        assert!(
            matches!(err, lakeleto::EngineError::UnsupportedOperation { .. }),
            "{err:?}"
        );
        assert!(err.to_string().contains("nothing was saved"), "{err}");
        assert_eq!(puts.load(std::sync::atomic::Ordering::SeqCst), 0);
        doc.notes = None;
        rs.save(&doc.id, &doc).unwrap();
        assert_eq!(puts.load(std::sync::atomic::Ordering::SeqCst), 1);
    })
    .await
    .unwrap();
}
