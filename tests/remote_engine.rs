//! `RemoteEngine` **row** round-trip against a live in-process `lakeleto serve` — the remote
//! read path end to end over real HTTP. The metadata calls (`schema`/`profile`) were already
//! wired; these cover the part that makes the seam usable: `preview` and `query` returning
//! actual rows, encoded as an Arrow IPC stream.
//!
//! What is being proven is *fidelity*, not just plumbing. The same endpoints answer JSON to a
//! browser, and a JSON rendering is lossy in ways that matter to an engine: types collapse to
//! whatever a JSON scalar can carry, and an empty window loses its columns. So each test
//! asserts on the Arrow types and values the client gets back, not on row counts alone.
//!
//! Run with: `cargo test --features serve,remote --test remote_engine`.
#![cfg(all(feature = "serve", feature = "remote"))]

use std::path::Path;
use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef, BooleanArray, Float64Array, Int64Array, RecordBatch, StringArray,
    TimestampMicrosecondArray,
};
use arrow_schema::{DataType, Field, Schema, TimeUnit};

use lakeleto::api::router;
use lakeleto::engine::remote::RemoteEngine;
use lakeleto::engine::{Engine, FilterOp, FilterSpec, ProfileOptions, ScanSpec, SortSpec};
use lakeleto::workspace::{LocalStore, WorkspaceStore};
use lakeleto::RequestContext;
use lakeleto::{EngineRegistry, LocalReaderEngine, NamedSource, Source};

/// 2^53 + 1 — the smallest integer an IEEE-754 double cannot represent. Any client that routes
/// this column through a JSON number rounds it to 9007199254740992; the Arrow arm must not.
const BIG_INT: i64 = 9_007_199_254_740_993;

fn fixture_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8, true),
        Field::new("score", DataType::Float64, true),
        Field::new("active", DataType::Boolean, true),
        // A timestamp is the clearest "not stringified" witness: the JSON rendering of this
        // column is a string, so a client reading JSON cannot get the Arrow type back.
        Field::new(
            "seen",
            DataType::Timestamp(TimeUnit::Microsecond, None),
            true,
        ),
    ]))
}

/// Write a five-column, three-row Parquet fixture covering int / string / float / bool /
/// timestamp, with the out-of-double-range integer in row 1.
fn write_fixture(path: &Path) {
    let schema = fixture_schema();
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from(vec![1, BIG_INT, -7])) as ArrayRef,
            Arc::new(StringArray::from(vec![
                Some("alpha"),
                Some("beta"),
                Some("gamma"),
            ])) as ArrayRef,
            Arc::new(Float64Array::from(vec![Some(1.5), None, Some(3.25)])) as ArrayRef,
            Arc::new(BooleanArray::from(vec![Some(true), Some(false), None])) as ArrayRef,
            Arc::new(TimestampMicrosecondArray::from(vec![
                1_700_000_000_000_000,
                1_700_000_000_000_001,
                1_700_000_000_000_002,
            ])) as ArrayRef,
        ],
    )
    .unwrap();
    let mut w =
        parquet::arrow::ArrowWriter::try_new(std::fs::File::create(path).unwrap(), schema, None)
            .unwrap();
    w.write(&batch).unwrap();
    w.close().unwrap();
}

/// A throwaway workspace store — these tests never touch workspace endpoints.
fn store() -> Arc<dyn WorkspaceStore> {
    let dir = std::env::temp_dir().join("lakeleto-test-remote-engine-store");
    Arc::new(LocalStore::at(dir).unwrap())
}

/// Start an in-process `lakeleto serve` on an ephemeral port; returns the address to point a
/// [`RemoteEngine`] at. `sql` is the engine backing `POST /v1/query` (`None` → the endpoint
/// reports the missing feature, exactly as a server built without `sql` does).
async fn serve(sql: Option<Arc<dyn Engine>>) -> std::net::SocketAddr {
    serve_with_token(sql, None).await
}

/// [`serve`], plus a bearer token the server will require on every `/v1/*` request.
async fn serve_with_token(
    sql: Option<Arc<dyn Engine>>,
    token: Option<String>,
) -> std::net::SocketAddr {
    let read: Arc<dyn Engine> = Arc::new(LocalReaderEngine::default());
    let engines = match sql {
        Some(sql) => EngineRegistry::new(read).with_sql(sql),
        None => EngineRegistry::new(read),
    };
    let app = router(engines, 10_000, token, None, true, store());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    addr
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn preview_round_trips_arrow_types_over_http() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("fixture.parquet");
    write_fixture(&path);
    let addr = serve(None).await;

    // The client side is blocking, like every Engine.
    tokio::task::spawn_blocking(move || {
        let engine = RemoteEngine::new(format!("http://{addr}"), None);
        let source = Source::resolve(&path, None).unwrap();
        let rb = engine
            .preview(&RequestContext::detached(), &source, 10)
            .unwrap();

        // The schema survives the wire whole — same fields, same types, same order. A JSON
        // round-trip would hand back five strings-and-numbers with types re-inferred.
        assert_eq!(rb.schema.as_ref(), fixture_schema().as_ref());
        assert_eq!(rb.num_rows(), 3);
        let batch = &rb.batches[0];
        assert_eq!(batch.column(0).data_type(), &DataType::Int64);
        assert_eq!(batch.column(3).data_type(), &DataType::Boolean);
        assert_eq!(
            batch.column(4).data_type(),
            &DataType::Timestamp(TimeUnit::Microsecond, None)
        );

        // Values, not just types.
        let names = batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(names.value(0), "alpha");
        let scores = batch
            .column(2)
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        assert!(scores.is_null(1), "the null score stays null, not 0.0");
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn preview_preserves_an_integer_a_json_number_would_round() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("fixture.parquet");
    write_fixture(&path);
    let addr = serve(None).await;

    tokio::task::spawn_blocking(move || {
        let engine = RemoteEngine::new(format!("http://{addr}"), None);
        let source = Source::resolve(&path, None).unwrap();
        let rb = engine
            .preview(&RequestContext::detached(), &source, 10)
            .unwrap();
        let ids = rb.batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("id comes back as an Int64 array");
        assert_eq!(ids.value(1), BIG_INT);
        // Belt and braces: the value the double-rounding failure mode would produce.
        assert_ne!(ids.value(1), 9_007_199_254_740_992);
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_zero_row_window_still_carries_its_columns() {
    // The fidelity case that is easiest to get wrong: with no batches to read a schema off,
    // an implementation that infers the schema from the first batch returns "no columns".
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("fixture.parquet");
    write_fixture(&path);
    let addr = serve(None).await;

    tokio::task::spawn_blocking(move || {
        let engine = RemoteEngine::new(format!("http://{addr}"), None);
        let source = Source::resolve(&path, None).unwrap();
        let rb = engine
            .preview(&RequestContext::detached(), &source, 0)
            .unwrap();
        assert_eq!(rb.num_rows(), 0);
        assert!(rb.is_empty());
        assert_eq!(rb.schema.fields().len(), 5);
        assert_eq!(rb.schema.field(0).name(), "id");
        assert_eq!(
            rb.schema.field(4).data_type(),
            &fixture_schema().field(4).data_type().clone()
        );
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn query_against_a_server_without_sql_reports_the_missing_feature() {
    // The server answers 501 with a body explaining which feature is missing. That message has
    // to reach the user — a bare "HTTP status client error (501 Not Implemented)" tells an
    // operator nothing about what to rebuild.
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("fixture.parquet");
    write_fixture(&path);
    let addr = serve(None).await;

    tokio::task::spawn_blocking(move || {
        let engine = RemoteEngine::new(format!("http://{addr}"), None);
        let source = Source::resolve(&path, None).unwrap();
        let tables = vec![NamedSource {
            name: "t".to_string(),
            source,
        }];
        let msg = match engine.query(&RequestContext::detached(), "SELECT 1", &tables) {
            // `RowBatch` is not `Debug` (it is raw Arrow), so unwrap the error by hand.
            Err(e) => e.to_string(),
            Ok(rb) => panic!(
                "a server with no SQL engine answered {} rows",
                rb.num_rows()
            ),
        };
        assert!(msg.contains("sql"), "unreadable remote error: {msg}");
        assert!(
            msg.contains("/v1/query"),
            "error should name the endpoint: {msg}"
        );
    })
    .await
    .unwrap();
}

#[cfg(feature = "sql")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn query_and_query_capped_return_typed_rows() {
    use lakeleto::engine::sql::DataFusionEngine;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("fixture.parquet");
    write_fixture(&path);
    let sql: Arc<dyn Engine> = Arc::new(DataFusionEngine::new());
    let addr = serve(Some(sql)).await;

    tokio::task::spawn_blocking(move || {
        let engine = RemoteEngine::new(format!("http://{addr}"), None);
        let source = Source::resolve(&path, None).unwrap();
        let tables = vec![NamedSource {
            name: "t".to_string(),
            source,
        }];

        let rb = engine
            .query(
                &RequestContext::detached(),
                "SELECT id, name FROM t ORDER BY id DESC",
                &tables,
            )
            .unwrap();
        assert_eq!(rb.num_rows(), 3);
        assert_eq!(rb.schema.fields().len(), 2);
        let ids = rb.batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("id stays an Int64 through SQL and the wire");
        assert_eq!(ids.value(0), BIG_INT);

        // The cap is pushed into the request, so the server plans with it.
        let capped = engine
            .query_capped(
                &RequestContext::detached(),
                "SELECT id FROM t ORDER BY id DESC",
                &tables,
                1,
            )
            .unwrap();
        assert_eq!(capped.num_rows(), 1);
        // ...and the column shape is unchanged by capping.
        assert_eq!(capped.schema.fields().len(), 1);
    })
    .await
    .unwrap();
}

/// A source's read options travel with it — on the metadata and row calls as query parameters,
/// and inside `POST /v1/query`'s table list — so the peer reads it as the caller asked.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_flattened_source_is_read_flattened_by_the_peer() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("people.ndjson");
    std::fs::write(
        &path,
        "{\"id\":1,\"user\":{\"name\":\"Grace\"}}\n{\"id\":2,\"user\":{\"name\":\"Ada\"}}\n",
    )
    .unwrap();
    let addr = serve(None).await;

    tokio::task::spawn_blocking(move || {
        let engine = RemoteEngine::new(format!("http://{addr}"), None);
        let source = Source::resolve(&path, None)
            .unwrap()
            .with_flatten(Some(lakeleto::Flatten::All));
        let ctx = RequestContext::detached();
        let schema = engine.schema(&ctx, &source).unwrap();
        let cols: Vec<&str> = schema.columns.iter().map(|c| c.name.as_str()).collect();
        assert_eq!(cols, ["id", "user.name"]);
        let rb = engine.preview(&ctx, &source, 10).unwrap();
        let names = rb.batches[0]
            .column_by_name("user.name")
            .expect("the peer flattened the rows too")
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .clone();
        assert_eq!(names.value(1), "Ada");
    })
    .await
    .unwrap();
}

#[cfg(feature = "sql")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_query_tables_read_options_reach_the_peer() {
    use arrow_array::StructArray;
    use lakeleto::engine::sql::DataFusionEngine;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("users.parquet");
    let user = StructArray::from(vec![(
        Arc::new(Field::new("name", DataType::Utf8, true)),
        Arc::new(StringArray::from(vec!["Grace", "Ada"])) as ArrayRef,
    )]);
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("user", user.data_type().clone(), true),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![Arc::new(Int64Array::from(vec![1, 2])), Arc::new(user)],
    )
    .unwrap();
    let mut w =
        parquet::arrow::ArrowWriter::try_new(std::fs::File::create(&path).unwrap(), schema, None)
            .unwrap();
    w.write(&batch).unwrap();
    w.close().unwrap();
    let sql: Arc<dyn Engine> = Arc::new(DataFusionEngine::new());
    let addr = serve(Some(sql)).await;

    tokio::task::spawn_blocking(move || {
        let engine = RemoteEngine::new(format!("http://{addr}"), None);
        let source = Source::resolve(&path, None)
            .unwrap()
            .with_flatten(Some(lakeleto::Flatten::All));
        // `"user.name"` only exists if the peer registered the table flattened.
        let rb = engine
            .query(
                &RequestContext::detached(),
                r#"SELECT "user.name" FROM t ORDER BY id DESC"#,
                &[NamedSource {
                    name: "t".to_string(),
                    source,
                }],
            )
            .unwrap();
        assert_eq!(rb.num_rows(), 2);
        assert_eq!(rb.schema.field(0).name(), "user.name");
    })
    .await
    .unwrap();
}

// ---- error surfacing: every call, not half of them --------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_rejected_token_surfaces_the_servers_own_message_on_metadata_calls_too() {
    // `send` exists because `error_for_status` throws the server's `{"error": …}` body away.
    // `schema` and `profile` used to call `error_for_status` anyway, so exactly the calls a
    // misconfigured client makes first reported "HTTP status client error (401 Unauthorized)"
    // and nothing about the token. Both must now carry the server's own sentence.
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("fixture.parquet");
    write_fixture(&path);
    let addr = serve_with_token(None, Some("the-right-token".to_string())).await;

    tokio::task::spawn_blocking(move || {
        let engine = RemoteEngine::new(format!("http://{addr}"), Some("the-wrong-token".into()));
        let source = Source::resolve(&path, None).unwrap();

        let err = engine
            .schema(&RequestContext::detached(), &source)
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("unauthorized"),
            "the server's message, not a bare status: {err}"
        );
        assert!(
            err.contains("Authorization: Bearer"),
            "the server explains how to send the token: {err}"
        );
        assert!(
            err.contains("/v1/schema"),
            "the error names the call: {err}"
        );

        // `profile` is the other `get_json` caller — it must not have its own error path.
        let err = engine
            .profile(&RequestContext::detached(), &source, 100)
            .unwrap_err()
            .to_string();
        assert!(err.contains("unauthorized"), "{err}");
        assert!(err.contains("/v1/profile"), "{err}");
    })
    .await
    .unwrap();
}

/// A profile without distributions asks the peer for none, and has none; the default one keeps
/// them, so a remote `diff` is spared the work and nothing else changes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_profile_without_distributions_reaches_the_peer() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("fixture.parquet");
    write_fixture(&path);
    let addr = serve(None).await;

    tokio::task::spawn_blocking(move || {
        let engine = RemoteEngine::new(format!("http://{addr}"), None);
        let source = Source::resolve(&path, None).unwrap();
        let ctx = RequestContext::detached();
        let with = engine.profile(&ctx, &source, 100).unwrap();
        assert!(with.columns.iter().any(|c| c.histogram.is_some()));
        assert!(with.columns.iter().any(|c| c.top_values.is_some()));
        let without = engine
            .profile_with(&ctx, &source, 100, ProfileOptions::WITHOUT_DISTRIBUTIONS)
            .unwrap();
        assert!(without
            .columns
            .iter()
            .all(|c| c.histogram.is_none() && c.top_values.is_none()));
        for (a, b) in with.columns.iter().zip(&without.columns) {
            assert_eq!(
                (a.null_count, a.distinct, &a.min, &a.max),
                (b.null_count, b.distinct, &b.min, &b.max),
                "{}",
                a.name
            );
        }
    })
    .await
    .unwrap();
}

// ---- the response byte cap ---------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_response_that_declares_more_than_the_cap_is_refused_before_it_is_read() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("fixture.parquet");
    write_fixture(&path);
    let addr = serve(None).await;

    tokio::task::spawn_blocking(move || {
        // 64 bytes is far under any real Arrow stream; the point is the cap, not the number.
        let engine = RemoteEngine::new(format!("http://{addr}"), None).with_max_response_bytes(64);
        let source = Source::resolve(&path, None).unwrap();
        let err = match engine.preview(&RequestContext::detached(), &source, 10) {
            Err(e) => e.to_string(),
            Ok(rb) => panic!("buffered an over-cap body ({} rows)", rb.num_rows()),
        };
        assert!(err.contains("too large"), "{err}");
        assert!(err.contains("64-byte cap"), "{err}");
        assert!(
            err.contains("declares"),
            "a response with a Content-Length is refused on the declaration, before the body \
             is read at all: {err}"
        );
    })
    .await
    .unwrap();
}

/// A hand-rolled HTTP/1.1 server that answers any request with a **chunked** body of at least
/// `total` bytes and no `Content-Length`.
///
/// `axum` always sets a `Content-Length`, so the only way to exercise the second half of the
/// guard — the bound on the read itself, which is what catches a peer that declares no length
/// (or lies about one) — is to speak HTTP by hand.
fn chunked_server(total: usize) -> std::net::SocketAddr {
    use std::io::{Read, Write};

    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    std::thread::spawn(move || {
        let Some(Ok(mut sock)) = listener.incoming().next() else {
            return;
        };
        let mut scratch = [0u8; 2048];
        let _ = sock.read(&mut scratch); // the request; its contents do not matter here
        if sock
            .write_all(
                b"HTTP/1.1 200 OK\r\n\
                  Content-Type: application/vnd.apache.arrow.stream\r\n\
                  Transfer-Encoding: chunked\r\n\r\n",
            )
            .is_err()
        {
            return;
        }
        let chunk = vec![b'x'; 4096];
        let mut sent = 0usize;
        // Every write is allowed to fail: the client hangs up the moment it hits its cap, which
        // is the behaviour under test.
        while sent < total {
            if sock
                .write_all(format!("{:x}\r\n", chunk.len()).as_bytes())
                .and_then(|()| sock.write_all(&chunk))
                .and_then(|()| sock.write_all(b"\r\n"))
                .is_err()
            {
                return;
            }
            sent += chunk.len();
        }
        let _ = sock.write_all(b"0\r\n\r\n");
    });
    addr
}

#[test]
fn a_chunked_response_cannot_run_past_the_byte_cap() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("fixture.parquet");
    write_fixture(&path);
    let addr = chunked_server(1024 * 1024);

    let engine = RemoteEngine::new(format!("http://{addr}"), None).with_max_response_bytes(2048);
    let source = Source::resolve(&path, None).unwrap();
    let err = match engine.preview(&RequestContext::detached(), &source, 10) {
        Err(e) => e.to_string(),
        Ok(rb) => panic!(
            "buffered an unbounded chunked body ({} rows)",
            rb.num_rows()
        ),
    };
    assert!(err.contains("too large"), "{err}");
    assert!(err.contains("2048-byte cap"), "{err}");
    assert!(
        !err.contains("declares"),
        "with no Content-Length the read bound is what must fire: {err}"
    );
}

/// A database source must be refused before any of it reaches the wire.
///
/// `RemoteEngine` sends `source.uri()` verbatim, because the peer is what resolves the string. For
/// a database source that URI *is* the connection string, password included, so transmitting it
/// would hand the credential to another server and write it into that server's request log. The
/// engine used to only document that; now it refuses.
///
/// The endpoint here is deliberately a closed port. If the guard did not fire, the call would fail
/// trying to connect — so `Forbidden` rather than a transport error is what proves nothing was
/// sent, which is the property worth testing. Asserting on the message alone could not distinguish
/// "refused before sending" from "sent, then rejected".
#[test]
fn a_database_source_is_refused_before_it_can_reach_a_peer() {
    // Port 1 on loopback: reserved, and nothing this test controls is listening.
    let engine = RemoteEngine::new("http://127.0.0.1:1", None);
    const URI: &str = "postgres://app:hunter2@db.internal:5432/sales?table=orders";

    let explicit = Source::with_format(URI, lakeleto::Format::Database);
    // The same URI with no format at all: still unresolved, so a format-only check would let this
    // one through and the scheme test is what catches it.
    let inferred = Source::unresolved(URI, None).unwrap();

    for source in [&explicit, &inferred] {
        let mut failures = vec![engine
            .schema(&RequestContext::detached(), source)
            .expect_err("schema must refuse a database source")];
        // `RowBatch` has no `Debug`, so unlike `schema` above these two cannot use `expect_err`
        // (it has to format the `Ok` value) and go through `.err().expect(..)` instead.
        failures.push(
            engine
                .preview(&RequestContext::detached(), source, 10)
                .err()
                .expect("preview must refuse a database source"),
        );
        failures.push(
            engine
                .query(
                    &RequestContext::detached(),
                    "select 1",
                    &[NamedSource {
                        name: "t".into(),
                        source: source.clone(),
                    }],
                )
                .err()
                .expect("query must refuse a database source"),
        );
        // An export through the server, and its `HEAD`, which asks the server nothing first.
        let everything = ScanSpec {
            limit: 1,
            ..Default::default()
        };
        failures.push(
            lakeleto::engine::Peer::export(
                &engine,
                &RequestContext::detached(),
                source,
                &everything,
                "csv",
                1024,
            )
            .expect_err("export must refuse a database source"),
        );
        failures.push(
            lakeleto::engine::Peer::export_head(
                &engine,
                &RequestContext::detached(),
                source,
                &everything,
                "csv",
                1024,
            )
            .expect_err("export_head must refuse a database source"),
        );

        for err in failures {
            let msg = err.to_string();
            assert!(
                msg.contains("will not read a database source"),
                "expected the guard to refuse before connecting, got: {msg}"
            );
            assert!(
                !msg.contains("hunter2"),
                "the refusal must not quote the credential it is protecting: {msg}"
            );
        }
    }
}

/// Serve `app` on an ephemeral port, for a stand-in that is not a `lakeleto serve`.
async fn serve_app(app: axum::Router) -> std::net::SocketAddr {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    addr
}

/// The client's capabilities are the server's, as `GET /v1/engines` reports them. None of it is
/// made up.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn capabilities_are_the_servers_as_v1_engines_reports_them() {
    let addr = serve(None).await;
    tokio::task::spawn_blocking(move || {
        let engine = RemoteEngine::new(format!("http://{addr}"), None);
        assert_eq!(engine.endpoint(), format!("http://{addr}"));
        let caps = engine.capabilities();
        assert_eq!(caps.engine, format!("remote (HTTP @ http://{addr})"));
        assert_eq!(caps.formats, lakeleto::engine::readable_formats());
        assert!(!caps.sql, "the server has no SQL engine");
        assert!(caps.profile && caps.remote);
        assert!(
            caps.scan && caps.filtered_stats,
            "the server's read engine does both, and so this client asks it to"
        );

        let server = engine.server(&RequestContext::detached()).unwrap();
        assert_eq!(
            server.protocol.as_deref(),
            Some(lakeleto::protocol::PROTOCOL_VERSION)
        );
        assert_eq!(server.version.as_deref(), Some(env!("CARGO_PKG_VERSION")));
        assert_eq!(server.engines.len(), 1);
        assert!(server.engines[0].scan, "the server's own engine scans");
    })
    .await
    .unwrap();
}

/// `lakeleto engines --remote-url` against a live server lists it, and succeeds.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn engines_lists_a_live_server() {
    let addr = serve(None).await;
    tokio::task::spawn_blocking(move || {
        let cli = lakeleto::cli::Cli {
            output: Some(lakeleto::render::Output::Table),
            out: None,
            engine: lakeleto::cli::EngineChoice::Auto,
            remote_url: Some(format!("http://{addr}")),
            remote_token: None,
            format: None,
            json_path: None,
            flatten: None,
            max_decompressed: lakeleto::source::DEFAULT_MAX_DECOMPRESSED,
            sql_memory: None,
            spill_dir: None,
            openlineage: None,
            #[cfg(feature = "openlineage")]
            lineage_from: None,
            unpromoted: false,
            cmd: lakeleto::cli::Cmd::Engines,
        };
        assert_eq!(lakeleto::cli::run(cli).unwrap(), 0);
    })
    .await
    .unwrap();
}

#[cfg(feature = "sql")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_server_that_runs_sql_is_reported_as_running_it() {
    use lakeleto::engine::sql::DataFusionEngine;

    let addr = serve(Some(Arc::new(DataFusionEngine::new()))).await;
    tokio::task::spawn_blocking(move || {
        let engine = RemoteEngine::new(format!("http://{addr}"), None);
        assert!(engine.capabilities().sql);
        let server = engine.server(&RequestContext::detached()).unwrap();
        let names: Vec<&str> = server.engines.iter().map(|e| e.engine.as_str()).collect();
        assert_eq!(names, ["local (built-in reader)", "sql (DataFusion)"]);
    })
    .await
    .unwrap();
}

/// A server that serves part of `/v1` and no `/v1/engines`, as a hosted plane does: the client
/// reports its capabilities as unknown rather than guessing them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_server_without_v1_engines_has_unknown_capabilities() {
    let app = axum::Router::new().route("/v1/preview", axum::routing::get(|| async { "" }));
    let addr = serve_app(app).await;
    tokio::task::spawn_blocking(move || {
        let engine = RemoteEngine::new(format!("http://{addr}"), None);
        let caps = engine.capabilities();
        assert_eq!(
            caps.engine,
            format!("remote (HTTP @ http://{addr}), capabilities unknown")
        );
        assert!(caps.formats.is_empty(), "{:?}", caps.formats);
        assert!(!caps.sql && !caps.profile && !caps.scan && !caps.filtered_stats);
        assert!(caps.remote);
        let err = engine
            .server(&RequestContext::detached())
            .expect_err("there is no /v1/engines to answer");
        assert!(err.to_string().contains("/v1/engines"), "{err}");
    })
    .await
    .unwrap();
}

/// The server is asked once and its answer kept; an ask that failed is made again, since a server
/// that was down may be up.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_servers_answer_is_kept_and_a_failed_ask_is_made_again() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use axum::http::StatusCode;
    use axum::response::IntoResponse;

    // Fails the first ask and answers the rest, counting them.
    let asked = Arc::new(AtomicUsize::new(0));
    let counter = asked.clone();
    let app = axum::Router::new().route(
        "/v1/engines",
        axum::routing::get(move || {
            let counter = counter.clone();
            async move {
                if counter.fetch_add(1, Ordering::SeqCst) == 0 {
                    return (
                        StatusCode::SERVICE_UNAVAILABLE,
                        axum::Json(serde_json::json!({ "error": "warming up" })),
                    )
                        .into_response();
                }
                axum::Json(serde_json::json!({
                    "version": "9.9.9",
                    "protocol": "1.3",
                    "engine": {
                        "engine": "reader",
                        "formats": ["parquet"],
                        "sql": false,
                        "profile": true,
                        "remote": false,
                    },
                    "sql_available": true,
                    "a field this client has never heard of": [1, 2, 3],
                }))
                .into_response()
            }
        }),
    );
    let addr = serve_app(app).await;
    tokio::task::spawn_blocking(move || {
        let engine = RemoteEngine::new(format!("http://{addr}"), None);
        let ctx = RequestContext::detached();
        let err = engine.server(&ctx).expect_err("the first ask fails");
        assert!(err.to_string().contains("warming up"), "{err}");

        let caps = engine.capabilities();
        assert_eq!(caps.formats, ["parquet"]);
        assert!(caps.sql && caps.profile);
        let server = engine.server(&ctx).unwrap();
        engine.capabilities();
        assert_eq!(server.protocol.as_deref(), Some("1.3"));
        assert_eq!(server.version.as_deref(), Some("9.9.9"));
        assert!(server.engines.is_empty(), "this server predates the list");
        assert_eq!(
            asked.load(Ordering::SeqCst),
            2,
            "asked again after the failure, then never again"
        );
    })
    .await
    .unwrap();
}

/// A server can read through another one. A `lakeleto serve` whose read engine is remote reports
/// the far server's formats at `/v1/engines`, asking for them off its async threads, where the
/// blocking client may wait.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_server_reading_through_another_reports_the_far_servers_formats() {
    use axum::body::{to_bytes, Body};
    use axum::http::{Request, StatusCode};
    use tower::ServiceExt;

    let far = serve(None).await;
    // Built, and below dropped, where the blocking client may build and drop its runtime.
    let remote = tokio::task::spawn_blocking(move || {
        Arc::new(RemoteEngine::new(format!("http://{far}"), None)) as Arc<dyn Engine>
    })
    .await
    .unwrap();
    let near = router(
        EngineRegistry::new(remote.clone()),
        10_000,
        None,
        None,
        true,
        store(),
    );
    let r = near
        .oneshot(
            Request::builder()
                .uri("/v1/engines")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::OK);
    let json: serde_json::Value =
        serde_json::from_slice(&to_bytes(r.into_body(), usize::MAX).await.unwrap()).unwrap();
    assert_eq!(
        json["engine"]["engine"],
        format!("remote (HTTP @ http://{far})")
    );
    assert_eq!(
        json["engine"]["formats"],
        serde_json::json!(lakeleto::engine::readable_formats())
    );
    tokio::task::spawn_blocking(move || drop(remote))
        .await
        .unwrap();
}

// ---- new tables through a remote engine -------------------------------------------------

/// A [`RemoteEngine`] pointed at `peer`, built where its blocking client may build its runtime.
/// Drop the last reference with [`drop_blocking`], for the same reason.
async fn remote_to(peer: std::net::SocketAddr) -> Arc<dyn Engine> {
    tokio::task::spawn_blocking(move || {
        Arc::new(RemoteEngine::new(format!("http://{peer}"), None)) as Arc<dyn Engine>
    })
    .await
    .unwrap()
}

async fn drop_blocking(engine: Arc<dyn Engine>) {
    tokio::task::spawn_blocking(move || drop(engine))
        .await
        .unwrap();
}

/// A server that writes new tables under `out` and reads everything through `remote`: the
/// shape an embedder could build.
fn writing_front(
    remote: Arc<dyn Engine>,
    out: &Path,
    store: Arc<dyn WorkspaceStore>,
) -> axum::Router {
    lakeleto::api::router_with_writes(
        EngineRegistry::new(remote),
        10_000,
        None,
        None,
        true,
        store,
        Some(lakeleto::table_out::WriteDir::open(out).unwrap()),
    )
}

async fn send_json(
    app: axum::Router,
    method: &str,
    uri: &str,
    body: serde_json::Value,
) -> (axum::http::StatusCode, serde_json::Value) {
    use tower::ServiceExt;
    let resp = app
        .oneshot(
            axum::http::Request::builder()
                .method(method)
                .uri(uri)
                .header("content-type", "application/json")
                .body(axum::body::Body::from(body.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = resp.status();
    let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
        .await
        .unwrap();
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(serde_json::Value::Null),
    )
}

/// `POST /v1/tables` refuses an engine whose peer caps rows without saying so, before it asks
/// the peer anything: the table could be the answer's first rows under the answer's name.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_server_reading_through_a_remote_engine_writes_no_table() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("fixture.parquet");
    write_fixture(&path);
    let out = tempfile::tempdir().unwrap();
    let remote = remote_to(serve(None).await).await;
    let (status, body) = send_json(
        writing_front(remote.clone(), out.path(), store()),
        "POST",
        "/v1/tables",
        serde_json::json!({ "name": "copy", "file": path.to_str().unwrap() }),
    )
    .await;
    assert_eq!(status, axum::http::StatusCode::NOT_IMPLEMENTED, "{body}");
    assert!(
        body["error"].as_str().unwrap().contains("first rows"),
        "{body}"
    );
    assert_eq!(std::fs::read_dir(out.path()).unwrap().count(), 0);
    drop_blocking(remote).await;
}

/// A run through a remote engine that comes back short of its cap is not recorded as whole —
/// the peer may have cut it at its own cap — so it cannot be saved as a table either.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_run_through_a_remote_engine_is_not_recorded_as_whole() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("fixture.parquet");
    write_fixture(&path);
    let out = tempfile::tempdir().unwrap();
    let home = tempfile::tempdir().unwrap();
    let store: Arc<dyn WorkspaceStore> = Arc::new(LocalStore::at(home.path()).unwrap());
    let remote = remote_to(serve(None).await).await;
    let front = || writing_front(remote.clone(), out.path(), store.clone());

    let (_, ws) = send_json(
        front(),
        "POST",
        "/v1/workspaces",
        serde_json::json!({ "name": "remote" }),
    )
    .await;
    let id = ws["id"].as_str().unwrap().to_string();
    let (status, run) = send_json(
        front(),
        "POST",
        &format!("/v1/workspaces/{id}/runs"),
        serde_json::json!({ "path": path.to_str().unwrap(), "limit": 100, "cache": true }),
    )
    .await;
    assert_eq!(status, axum::http::StatusCode::OK, "{run}");
    assert_eq!(run["run"]["row_count"], 3, "{run}");
    assert!(
        run["run"].get("truncated").is_none(),
        "claimed to know: {run}"
    );

    let run_id = run["run"]["id"].as_str().unwrap();
    let (status, err) = send_json(
        front(),
        "POST",
        &format!("/v1/workspaces/{id}/runs/{run_id}/table"),
        serde_json::json!({ "name": "saved" }),
    )
    .await;
    assert_eq!(status, axum::http::StatusCode::BAD_REQUEST, "{err}");
    assert_eq!(std::fs::read_dir(out.path()).unwrap().count(), 0);
    drop_blocking(remote).await;
}

/// `check` through a server counts every row: its counts are one aggregate row, which no cap on
/// a result cuts, of a table larger than the server's default limit (10,000) and its cap
/// (100,000). They match the same table counted here; the server's files are not seen from here.
#[cfg(feature = "sql")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_check_through_a_server_counts_every_row_past_its_caps() {
    use lakeleto::check::{measure, Counting};
    use lakeleto::engine::sql::DataFusionEngine;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("big.csv");
    let mut text = String::from("id,name\n");
    for i in 0..120_000 {
        if i % 7 == 0 {
            text.push_str(&format!("{i},\n"));
        } else {
            text.push_str(&format!("{i},n{i}\n"));
        }
    }
    std::fs::write(&path, text).unwrap();
    let addr = serve(Some(Arc::new(DataFusionEngine::new()))).await;

    tokio::task::spawn_blocking(move || {
        let ctx = RequestContext::detached();
        let remote: Arc<dyn Engine> = Arc::new(RemoteEngine::new(format!("http://{addr}"), None));
        let far_engines = EngineRegistry::new(remote.clone())
            .with_sql(remote.clone())
            .with_database(remote);
        let far_source = Source::unresolved(path.to_str().unwrap(), None).unwrap();
        let far = measure(&ctx, &far_engines, &far_source, Counting::Auto, 0).unwrap();
        let engine = far.engine;
        let far = far.fingerprint;
        assert_eq!(engine, "remote");

        let read: Arc<dyn Engine> = Arc::new(LocalReaderEngine::default());
        let near_engines = EngineRegistry::new(read).with_sql(Arc::new(DataFusionEngine::new()));
        let near_source = Source::resolve(&path, None).unwrap();
        let near = measure(&ctx, &near_engines, &near_source, Counting::Auto, 0)
            .unwrap()
            .fingerprint;

        assert_eq!(far.rows, 120_000);
        assert_eq!(far.rows, near.rows);
        assert_eq!(far.nulls, near.nulls);
        let name = far.nulls.iter().find(|c| c.name == "name").unwrap();
        assert_eq!(name.nulls, Some(120_000 / 7 + 1));
        // The server's files, as `GET /v1/files` says: the same the check counts here, so its
        // files and freshness gates answer through a server too.
        assert!(near.files.is_some());
        assert_eq!(
            (far.files, far.bytes, far.updated_ms),
            (near.files, near.bytes, near.updated_ms)
        );
    })
    .await
    .unwrap();
}

// ---- the grid's window over `GET /v1/rows` -----------------------------------------------

/// Forty rows with nulls in the columns the windows sort on, a city whose name holds `:` and `,`
/// (the grammar's own separators), and a column whose name holds a space.
fn write_window_fixture(path: &Path) {
    let cities = ["London", "Paris", "St. Louis, MO: east", "Berlin"];
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("city", DataType::Utf8, true),
        Field::new("n", DataType::Int64, true),
        Field::new("sold at", DataType::Float64, true),
    ]));
    let ids: Vec<i64> = (0..40).collect();
    let city: Vec<Option<&str>> = ids
        .iter()
        .map(|i| (i % 5 != 0).then(|| cities[*i as usize % 4]))
        .collect();
    let n: Vec<Option<i64>> = ids
        .iter()
        .map(|i| (i % 7 != 3).then_some((i * 37) % 11))
        .collect();
    let sold: Vec<Option<f64>> = ids
        .iter()
        .map(|i| (i % 6 != 1).then_some(*i as f64 * 1.25 - 10.0))
        .collect();
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from(ids)) as ArrayRef,
            Arc::new(StringArray::from(city)) as ArrayRef,
            Arc::new(Int64Array::from(n)) as ArrayRef,
            Arc::new(Float64Array::from(sold)) as ArrayRef,
        ],
    )
    .unwrap();
    let mut w =
        parquet::arrow::ArrowWriter::try_new(std::fs::File::create(path).unwrap(), schema, None)
            .unwrap();
    w.write(&batch).unwrap();
    w.close().unwrap();
}

fn filter(column: &str, op: FilterOp, value: &str) -> FilterSpec {
    FilterSpec {
        column: column.to_string(),
        op,
        value: value.to_string(),
    }
}

fn sort(column: &str, descending: bool) -> Option<SortSpec> {
    Some(SortSpec {
        column: column.to_string(),
        descending,
    })
}

/// The windows the grid asks for, the awkward ones included: a descending sort over nulls, a
/// filter value holding the grammar's separators, a projection, a window of one row, the largest
/// a server serves, and one past the end.
fn windows() -> Vec<ScanSpec> {
    let window = |offset: usize, limit: usize| ScanSpec {
        offset,
        limit,
        ..Default::default()
    };
    vec![
        window(0, 100),
        ScanSpec {
            sort: sort("n", true),
            ..window(3, 5)
        },
        ScanSpec {
            sort: sort("n", false),
            ..window(30, 10)
        },
        ScanSpec {
            sort: sort("city", true),
            filters: vec![filter("n", FilterOp::Gt, "3")],
            ..window(0, 100)
        },
        ScanSpec {
            filters: vec![filter("city", FilterOp::Eq, "St. Louis, MO: east")],
            projection: Some(vec!["sold at".to_string(), "id".to_string()]),
            ..window(0, 100)
        },
        ScanSpec {
            filters: vec![
                filter("city", FilterOp::Contains, "o"),
                filter("sold at", FilterOp::NotNull, ""),
            ],
            sort: sort("sold at", true),
            ..window(2, 4)
        },
        ScanSpec {
            filters: vec![filter("city", FilterOp::IsNull, "")],
            ..window(0, 100)
        },
        ScanSpec {
            filters: vec![filter("city", FilterOp::In, "London,Paris")],
            sort: sort("id", true),
            ..window(1, 3)
        },
        window(7, 1),
        window(0, lakeleto::protocol::ROWS_MAX_LIMIT),
        window(100, 10),
    ]
}

fn concat(batch: &lakeleto::RowBatch) -> RecordBatch {
    arrow_select::concat::concat_batches(&batch.schema, &batch.batches).unwrap()
}

/// A window read through a server is the window the server's engine reads itself: the same
/// rows in the same order, the same columns, the same counts. The local read is the oracle, so
/// what is checked is the wire, both halves of it: the request the client encodes and the
/// answer it decodes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_window_read_through_a_server_is_the_window_read_here() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cities.parquet");
    write_window_fixture(&path);
    let addr = serve(None).await;

    tokio::task::spawn_blocking(move || {
        let remote = RemoteEngine::new(format!("http://{addr}"), None);
        let local = LocalReaderEngine::default();
        let source = Source::resolve(&path, None).unwrap();
        let ctx = RequestContext::detached();
        for spec in windows() {
            let want = local.scan(&ctx, &source, &spec).unwrap();
            let got = remote
                .scan(&ctx, &source, &spec)
                .unwrap_or_else(|e| panic!("{spec:?}: {e}"));
            assert_eq!(concat(&got.batch), concat(&want.batch), "{spec:?}");
            assert_eq!(
                (
                    got.matched_rows,
                    got.total_known,
                    got.scanned_rows,
                    got.bounded,
                    got.offset
                ),
                (
                    want.matched_rows,
                    want.total_known,
                    want.scanned_rows,
                    want.bounded,
                    want.offset
                ),
                "{spec:?}"
            );
        }
        // Not vacuous: the windows read rows, and the sorted ones put nulls last.
        let sorted = remote
            .scan(
                &ctx,
                &source,
                &ScanSpec {
                    sort: sort("n", true),
                    ..ScanSpec {
                        offset: 0,
                        limit: 100,
                        ..Default::default()
                    }
                },
            )
            .unwrap();
        let n = concat(&sorted.batch);
        let n = n
            .column(2)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .clone();
        assert_eq!(n.len(), 40);
        assert!(n.is_null(39) && !n.is_null(0), "nulls sort last");
        assert_eq!(n.value(0), 10);
    })
    .await
    .unwrap();
}

/// The profile of a filtered table read through a server is the one read here.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn filtered_stats_through_a_server_are_the_stats_read_here() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cities.parquet");
    write_window_fixture(&path);
    let addr = serve(None).await;

    tokio::task::spawn_blocking(move || {
        let remote = RemoteEngine::new(format!("http://{addr}"), None);
        let local = LocalReaderEngine::default();
        let source = Source::resolve(&path, None).unwrap();
        let ctx = RequestContext::detached();
        for filters in [
            vec![],
            vec![filter("city", FilterOp::Eq, "St. Louis, MO: east")],
            vec![
                filter("n", FilterOp::Ge, "4"),
                filter("sold at", FilterOp::NotNull, ""),
            ],
        ] {
            let want = local.stats(&ctx, &source, &filters, 10_000).unwrap();
            let got = remote.stats(&ctx, &source, &filters, 10_000).unwrap();
            // Compared whole, fractions too: serde_json is built with `float_roundtrip`, so a
            // float comes back the number it was sent as.
            let whole = |p: &lakeleto::engine::TableProfile| serde_json::to_value(p).unwrap();
            assert_eq!(whole(&got), whole(&want), "{filters:?}");
            let fractions = |p: &lakeleto::engine::TableProfile| -> Vec<u64> {
                p.columns
                    .iter()
                    .map(|c| c.null_fraction.to_bits())
                    .collect()
            };
            assert_eq!(fractions(&got), fractions(&want), "{filters:?}");
        }
        // With no filters, the scan limit travels: the server profiles five rows, not its own
        // default.
        let five = remote.stats(&ctx, &source, &[], 5).unwrap();
        assert_eq!(five.scanned_rows, 5);
        assert_eq!(
            five.scanned_rows,
            local.stats(&ctx, &source, &[], 5).unwrap().scanned_rows
        );
        let all = remote.stats(&ctx, &source, &[], 10_000).unwrap();
        let some = remote
            .stats(
                &ctx,
                &source,
                &[filter("city", FilterOp::Eq, "St. Louis, MO: east")],
                10_000,
            )
            .unwrap();
        let distinct = |p: &lakeleto::engine::TableProfile| {
            p.columns
                .iter()
                .find(|c| c.name == "city")
                .unwrap()
                .distinct
        };
        assert_eq!(
            (distinct(&all), distinct(&some)),
            (4, 1),
            "the filter travelled"
        );
    })
    .await
    .unwrap();
}

/// A window the grammar would carry as another one is refused before anything is sent: the
/// server here counts every request, and sees none past `/v1/engines`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_window_the_grammar_cannot_carry_never_leaves_the_client() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let asked = Arc::new(AtomicUsize::new(0));
    let counted = asked.clone();
    let app = axum::Router::new().fallback(move || {
        counted.fetch_add(1, Ordering::SeqCst);
        async { (axum::http::StatusCode::IM_A_TEAPOT, "asked") }
    });
    let addr = serve_app(app).await;

    tokio::task::spawn_blocking(move || {
        let remote = RemoteEngine::new(format!("http://{addr}"), None);
        let source = Source::resolve(Path::new("cities.parquet"), None).unwrap();
        let ctx = RequestContext::detached();
        let err = remote
            .scan(
                &ctx,
                &source,
                &ScanSpec {
                    limit: 10,
                    filters: vec![filter("a:b", FilterOp::Eq, "x")],
                    ..Default::default()
                },
            )
            .err()
            .expect("a column named `a:b` reads back as the column `a`");
        assert!(err.to_string().contains("`a:b`"), "{err}");
        let err = remote
            .stats(&ctx, &source, &[filter("a:b", FilterOp::Eq, "x")], 100)
            .expect_err("the same filter, to /v1/stats");
        assert!(err.to_string().contains("`a:b`"), "{err}");
        // An export reads a whole table through a window one row past its cap, and takes fewer
        // rows back as the whole table: a server would cut this one short.
        let err = remote
            .scan(
                &ctx,
                &source,
                &ScanSpec {
                    limit: lakeleto::protocol::ROWS_MAX_LIMIT + 1,
                    ..Default::default()
                },
            )
            .err()
            .expect("more rows than a server serves at a time");
        assert!(err.to_string().contains("10001 rows"), "{err}");
        assert_eq!(asked.load(Ordering::SeqCst), 0, "nothing was sent");

        // And a window it can carry is sent, so the count above means something.
        let err = remote
            .scan(
                &ctx,
                &source,
                &ScanSpec {
                    limit: 10,
                    ..Default::default()
                },
            )
            .err()
            .expect("a teapot serves no rows");
        assert!(err.to_string().contains("/v1/rows: HTTP 418"), "{err}");
        assert_eq!(asked.load(Ordering::SeqCst), 1);
    })
    .await
    .unwrap();
}

/// A server that sends rows without the counts the grid is sized by is not speaking the contract,
/// and its answer is an error, not a window with made-up counts.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_window_without_its_counts_is_an_error() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cities.parquet");
    write_window_fixture(&path);
    let rows = {
        let local = LocalReaderEngine::default();
        let source = Source::resolve(&path, None).unwrap();
        let rb = local
            .preview(&RequestContext::detached(), &source, 3)
            .unwrap();
        lakeleto::render::to_arrow_ipc(&rb).unwrap()
    };
    for (missing, header, value) in [
        ("x-lakeleto-matched-rows", "x-lakeleto-num-rows", "3"),
        ("x-lakeleto-num-rows", "x-lakeleto-matched-rows", "40"),
    ] {
        let rows = rows.clone();
        let app = axum::Router::new().route(
            "/v1/rows",
            axum::routing::get(move || {
                let rows = rows.clone();
                async move {
                    (
                        [
                            (
                                axum::http::header::CONTENT_TYPE,
                                "application/vnd.apache.arrow.stream",
                            ),
                            (axum::http::HeaderName::from_static(header), value),
                        ],
                        rows,
                    )
                }
            }),
        );
        let addr = serve_app(app).await;
        let path = path.clone();
        tokio::task::spawn_blocking(move || {
            let remote = RemoteEngine::new(format!("http://{addr}"), None);
            let source = Source::resolve(&path, None).unwrap();
            let err = remote
                .scan(
                    &RequestContext::detached(),
                    &source,
                    &ScanSpec {
                        limit: 10,
                        ..Default::default()
                    },
                )
                .err()
                .expect("the counts are missing");
            assert!(err.to_string().contains(missing), "{err}");
        })
        .await
        .unwrap();
    }
}

/// A window whose headers say what its body does not, or say it in other words than the
/// contract's, is refused: each header is read, none passed over, none guessed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_window_whose_counts_are_wrong_or_unreadable_is_an_error() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cities.parquet");
    write_window_fixture(&path);
    let rows = {
        let local = LocalReaderEngine::default();
        let source = Source::resolve(&path, None).unwrap();
        let rb = local
            .preview(&RequestContext::detached(), &source, 3)
            .unwrap();
        lakeleto::render::to_arrow_ipc(&rb).unwrap()
    };
    let good = [
        ("x-lakeleto-offset", "0"),
        ("x-lakeleto-num-rows", "3"),
        ("x-lakeleto-matched-rows", "40"),
        ("x-lakeleto-total-known", "true"),
        ("x-lakeleto-scanned-rows", "40"),
        ("x-lakeleto-bounded", "false"),
    ];
    // (the header changed, its value, what the error names, the window's limit)
    let cases: [(&str, &str, &str, usize); 7] = [
        ("x-lakeleto-offset", "0", "", 10),
        ("x-lakeleto-num-rows", "5", "5 rows", 10),
        (
            "x-lakeleto-num-rows",
            "3",
            "3 rows came back for 2 asked",
            2,
        ),
        (
            "x-lakeleto-total-known",
            "yes",
            "`x-lakeleto-total-known: yes`",
            10,
        ),
        ("x-lakeleto-bounded", "1", "`x-lakeleto-bounded: 1`", 10),
        (
            "x-lakeleto-matched-rows",
            "-1",
            "`x-lakeleto-matched-rows: -1`",
            10,
        ),
        (
            "x-lakeleto-scanned-rows",
            "40.0",
            "`x-lakeleto-scanned-rows: 40.0`",
            10,
        ),
    ];
    for (name, value, named, limit) in cases {
        let headers: Vec<(String, String)> = good
            .iter()
            .map(|(k, v)| {
                let v = if *k == name { value } else { v };
                (k.to_string(), v.to_string())
            })
            .collect();
        let rows = rows.clone();
        let app = axum::Router::new().route(
            "/v1/rows",
            axum::routing::get(move || {
                let rows = rows.clone();
                let headers = headers.clone();
                async move {
                    let mut r = axum::response::Response::new(axum::body::Body::from(rows));
                    r.headers_mut().insert(
                        axum::http::header::CONTENT_TYPE,
                        "application/vnd.apache.arrow.stream".parse().unwrap(),
                    );
                    for (k, v) in headers {
                        r.headers_mut().insert(
                            axum::http::HeaderName::from_bytes(k.as_bytes()).unwrap(),
                            v.parse().unwrap(),
                        );
                    }
                    r
                }
            }),
        );
        let addr = serve_app(app).await;
        let path = path.clone();
        tokio::task::spawn_blocking(move || {
            let remote = RemoteEngine::new(format!("http://{addr}"), None);
            let source = Source::resolve(&path, None).unwrap();
            let spec = ScanSpec {
                limit,
                ..Default::default()
            };
            let got = remote.scan(&RequestContext::detached(), &source, &spec);
            if named.is_empty() {
                // The contract's own headers, as a control: read, every count as sent.
                let got = got.map_err(|e| e.to_string()).unwrap();
                assert_eq!(
                    (
                        got.offset,
                        got.batch.num_rows(),
                        got.matched_rows,
                        got.total_known,
                        got.scanned_rows,
                        got.bounded
                    ),
                    (0, 3, 40, true, 40, false)
                );
            } else {
                let err = got.err().expect(name).to_string();
                assert!(err.contains(named), "{name}: {err}");
            }
        })
        .await
        .unwrap();
    }
}

/// Zero-column batches, whose row counts no buffer bounds, that add up past `usize::MAX` to
/// `3` more than it: four of a quarter of the range each, the last three rows longer.
fn rows_that_wrap() -> Vec<RecordBatch> {
    let empty = Arc::new(Schema::empty());
    let quarter = 1usize << (usize::BITS - 2);
    [quarter, quarter, quarter, quarter + 3]
        .into_iter()
        .map(|rows| {
            let options = arrow_array::RecordBatchOptions::new().with_row_count(Some(rows));
            RecordBatch::try_new_with_options(empty.clone(), vec![], &options).unwrap()
        })
        .collect()
}

/// A window whose batches' row counts add up past the largest count is refused, not counted
/// round to a small number its header can then match.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_window_whose_rows_add_up_past_any_count_is_refused() {
    let body: Vec<u8> = stream_parts(&rows_that_wrap()).concat();
    let app = axum::Router::new().route(
        "/v1/rows",
        axum::routing::get(move || {
            let body = body.clone();
            async move {
                (
                    [
                        (
                            axum::http::header::CONTENT_TYPE,
                            "application/vnd.apache.arrow.stream",
                        ),
                        (
                            axum::http::HeaderName::from_static("x-lakeleto-offset"),
                            "0",
                        ),
                        (
                            axum::http::HeaderName::from_static("x-lakeleto-num-rows"),
                            "3",
                        ),
                        (
                            axum::http::HeaderName::from_static("x-lakeleto-matched-rows"),
                            "3",
                        ),
                        (
                            axum::http::HeaderName::from_static("x-lakeleto-total-known"),
                            "true",
                        ),
                        (
                            axum::http::HeaderName::from_static("x-lakeleto-scanned-rows"),
                            "3",
                        ),
                        (
                            axum::http::HeaderName::from_static("x-lakeleto-bounded"),
                            "false",
                        ),
                    ],
                    body,
                )
            }
        }),
    );
    let addr = serve_app(app).await;
    tokio::task::spawn_blocking(move || {
        let remote = RemoteEngine::new(format!("http://{addr}"), None);
        let source = Source::unresolved("sales.parquet", None).unwrap();
        let err = remote
            .scan(
                &RequestContext::detached(),
                &source,
                &ScanSpec {
                    limit: 10,
                    ..Default::default()
                },
            )
            .err()
            .expect("rows past any count");
        assert!(
            err.to_string().contains("more rows than can be counted"),
            "{err}"
        );
    })
    .await
    .unwrap();
}

/// A server reading through another serves the grid's windows, the far server's own, and
/// hands on its export, which the far server writes whole: no window carries one, since a window
/// holds at most ten thousand rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_server_reading_through_another_serves_its_windows_and_its_exports() {
    use axum::body::{to_bytes, Body};
    use axum::http::{Request, StatusCode};
    use tower::ServiceExt;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cities.parquet");
    write_window_fixture(&path);
    let far = serve(None).await;
    let remote = remote_to(far).await;
    let near = router(
        EngineRegistry::new(remote.clone()),
        10_000,
        None,
        None,
        true,
        store(),
    );
    let query = serde_urlencoded::to_string([
        ("path", path.to_str().unwrap()),
        ("offset", "1"),
        ("limit", "4"),
        ("sort", "n"),
        ("desc", "true"),
        ("filter", "city:ne:St. Louis, MO: east"),
        ("cols", "id,n,sold at"),
    ])
    .unwrap();

    let ask = |uri: String| {
        let near = near.clone();
        async move {
            let r = near
                .oneshot(Request::builder().uri(uri).body(Body::empty()).unwrap())
                .await
                .unwrap();
            let status = r.status();
            let body = to_bytes(r.into_body(), usize::MAX).await.unwrap();
            (
                status,
                serde_json::from_slice::<serde_json::Value>(&body).unwrap(),
            )
        }
    };
    let (status, got) = ask(format!("/v1/rows?{query}")).await;
    assert_eq!(status, StatusCode::OK, "{got}");
    let url = format!("http://{far}/v1/rows?{query}");
    let want: serde_json::Value =
        tokio::task::spawn_blocking(move || reqwest::blocking::get(url).unwrap().json().unwrap())
            .await
            .unwrap();
    assert_eq!(got, want);
    assert_eq!(got["rows"].as_array().map(Vec::len), Some(4), "{got}");

    // The view as an NDJSON export, the far server's own: the sort, filter and columns, every row
    // they keep and no window.
    let export = serde_urlencoded::to_string([
        ("path", path.to_str().unwrap()),
        ("fmt", "ndjson"),
        ("sort", "n"),
        ("desc", "true"),
        ("filter", "city:ne:St. Louis, MO: east"),
        ("cols", "id,n,sold at"),
    ])
    .unwrap();
    let r = near
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!("/v1/export?{export}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::OK);
    let got = to_bytes(r.into_body(), usize::MAX).await.unwrap();
    let url = format!("http://{far}/v1/export?{export}");
    let want = tokio::task::spawn_blocking(move || reqwest::blocking::get(url).unwrap().bytes())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(got, want);
    drop(near);
    drop_blocking(remote).await;
}

// ---- a table's files over `GET /v1/files` ------------------------------------------------

/// A table's files read through a server are the ones read here: counted, sized and dated.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_tables_files_read_through_a_server_are_the_files_read_here() {
    let dir = tempfile::tempdir().unwrap();
    let table = dir.path().join("sales");
    std::fs::create_dir(&table).unwrap();
    write_window_fixture(&table.join("a.parquet"));
    write_window_fixture(&table.join("b.parquet"));
    let addr = serve(None).await;

    tokio::task::spawn_blocking(move || {
        let remote = RemoteEngine::new(format!("http://{addr}"), None);
        let source = Source::resolve(&table, None).unwrap();
        let ctx = RequestContext::detached();
        let want = LocalReaderEngine::default().files(&ctx, &source).unwrap();
        let got = remote.files(&ctx, &source).unwrap();
        assert_eq!(got, want);
        assert_eq!(got.files, Some(2), "not vacuous: {got:?}");
        assert!(got.bytes.is_some() && got.updated_ms.is_some(), "{got:?}");
    })
    .await
    .unwrap();
}

/// A server from before `GET /v1/files` is not asked: its files are unknown, as every server's
/// were, and nothing is sent that it would answer with a 404.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_server_from_before_v1_files_is_not_asked_for_them() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let asked = Arc::new(AtomicUsize::new(0));
    let counted = asked.clone();
    let app = axum::Router::new()
        .route(
            "/v1/engines",
            axum::routing::get(|| async {
                axum::Json(serde_json::json!({
                    "protocol": "1.8",
                    "engine": {"engine": "local", "formats": ["parquet"], "sql": false,
                               "profile": true, "remote": false},
                }))
            }),
        )
        .fallback(move || {
            counted.fetch_add(1, Ordering::SeqCst);
            async { axum::http::StatusCode::NOT_FOUND }
        });
    let addr = serve_app(app).await;
    tokio::task::spawn_blocking(move || {
        let remote = RemoteEngine::new(format!("http://{addr}"), None);
        let source = Source::resolve(Path::new("t.parquet"), None).unwrap();
        let files = remote.files(&RequestContext::detached(), &source).unwrap();
        assert_eq!(files, lakeleto::engine::TableFiles::default());
        assert_eq!(asked.load(Ordering::SeqCst), 0);
    })
    .await
    .unwrap();
}

// ---- query_stream: a server's answer read as it arrives ----------------------------------------

/// Two columns, one of them dictionary-encoded, so a stream carries a dictionary message too.
fn stream_batch(ids: std::ops::Range<i64>) -> RecordBatch {
    use arrow_array::types::Int32Type;
    use arrow_array::DictionaryArray;
    let cities: DictionaryArray<Int32Type> = ids
        .clone()
        .map(|i| if i % 2 == 0 { "Berlin" } else { "Lagos" })
        .collect();
    RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new(
                "city",
                DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
                false,
            ),
        ])),
        vec![
            Arc::new(Int64Array::from(ids.collect::<Vec<_>>())) as ArrayRef,
            Arc::new(cities) as ArrayRef,
        ],
    )
    .unwrap()
}

/// An Arrow IPC stream of `batches`, cut at its messages: the schema, each batch (with its
/// dictionary), and the end-of-stream marker.
fn stream_parts(batches: &[RecordBatch]) -> Vec<Vec<u8>> {
    stream_parts_with(batches, arrow_ipc::writer::IpcWriteOptions::default())
}

fn stream_parts_with(
    batches: &[RecordBatch],
    options: arrow_ipc::writer::IpcWriteOptions,
) -> Vec<Vec<u8>> {
    let mut w = arrow_ipc::writer::StreamWriter::try_new_with_options(
        Vec::new(),
        batches[0].schema().as_ref(),
        options,
    )
    .unwrap();
    let mut ends = vec![w.get_ref().len()];
    for b in batches {
        w.write(b).unwrap();
        ends.push(w.get_ref().len());
    }
    w.finish().unwrap();
    ends.push(w.get_ref().len());
    let all = w.into_inner().unwrap();
    let mut start = 0;
    ends.into_iter()
        .map(|end| {
            let part = all[start..end].to_vec();
            start = end;
            part
        })
        .collect()
}

/// One write of a peer's answer, or the error that cuts it off.
type Chunk = std::io::Result<Vec<u8>>;
type Chunks = tokio::sync::mpsc::Sender<Chunk>;

/// A stand-in for a server's `POST /v1/query`: its answer is the chunks sent on the returned
/// channel, each written as it is sent. Closing the channel ends the response properly; sending
/// an error cuts it off. The request's body is kept.
async fn streaming_peer() -> (
    std::net::SocketAddr,
    Chunks,
    Arc<std::sync::Mutex<Option<serde_json::Value>>>,
) {
    let (tx, rx) = tokio::sync::mpsc::channel::<Chunk>(16);
    let rx = Arc::new(std::sync::Mutex::new(Some(rx)));
    let asked = Arc::new(std::sync::Mutex::new(None));
    let kept = asked.clone();
    let app = axum::Router::new().route(
        "/v1/query",
        axum::routing::post(move |axum::Json(body): axum::Json<serde_json::Value>| {
            let rx = rx.lock().unwrap().take();
            *kept.lock().unwrap() = Some(body);
            async move {
                let mut rx = rx.expect("one query per peer");
                let chunks = futures::stream::poll_fn(move |cx| rx.poll_recv(cx));
                axum::response::Response::builder()
                    .header("content-type", "application/vnd.apache.arrow.stream")
                    .body(axum::body::Body::from_stream(chunks))
                    .unwrap()
            }
        }),
    );
    (serve_app(app).await, tx, asked)
}

fn streamed(
    engine: &RemoteEngine,
    ctx: &RequestContext,
    cap: Option<usize>,
) -> lakeleto::Result<lakeleto::engine::RowStream> {
    let tables = vec![NamedSource {
        name: "t".to_string(),
        source: Source::unresolved("sales.parquet", None).unwrap(),
    }];
    engine.query_stream(ctx, "SELECT * FROM t", &tables, cap)
}

/// A context that ends a test that would otherwise wait forever: a client that read the whole
/// answer before handing over its first batch would wait for bytes the peer is holding back.
fn bounded() -> RequestContext {
    RequestContext::detached().with_timeout(std::time::Duration::from_secs(20))
}

/// Each batch is handed over as it arrives: the first while the peer still holds the second.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_streamed_query_hands_over_each_batch_as_it_arrives() {
    let (addr, tx, asked) = streaming_peer().await;
    tokio::task::spawn_blocking(move || {
        let first = stream_batch(0..3);
        let second = stream_batch(3..5);
        let parts = stream_parts(&[first.clone(), second.clone()]);
        tx.blocking_send(Ok(parts[0].clone())).unwrap();
        tx.blocking_send(Ok(parts[1].clone())).unwrap();

        let engine = RemoteEngine::new(format!("http://{addr}"), None);
        assert!(engine.streams_incrementally());
        let mut stream = streamed(&engine, &bounded(), None).unwrap();
        assert_eq!(stream.schema().as_ref(), first.schema().as_ref());
        assert_eq!(stream.next().unwrap().unwrap(), first);

        // Only now does the peer send the rest.
        tx.blocking_send(Ok(parts[2].clone())).unwrap();
        tx.blocking_send(Ok(parts[3].clone())).unwrap();
        drop(tx);
        assert_eq!(stream.next().unwrap().unwrap(), second);
        assert!(stream.next().is_none());

        let asked = asked.lock().unwrap().clone().unwrap();
        assert_eq!(asked["stream"], serde_json::json!(true), "{asked}");
        assert!(asked.get("limit").is_none(), "no cap, no limit: {asked}");
    })
    .await
    .unwrap();
}

/// A stream that has given the rows asked for hangs up then, not when it is dropped: the peer
/// sees the answer go while the caller still holds the stream.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_streamed_query_hangs_up_once_it_has_its_rows() {
    let (addr, tx, _) = streaming_peer().await;
    let runtime = tokio::runtime::Handle::current();
    tokio::task::spawn_blocking(move || {
        let five = stream_batch(0..5);
        let parts = stream_parts(std::slice::from_ref(&five));
        tx.blocking_send(Ok(parts[0].clone())).unwrap();
        tx.blocking_send(Ok(parts[1].clone())).unwrap();

        let engine = RemoteEngine::new(format!("http://{addr}"), None);
        let mut stream = streamed(&engine, &bounded(), Some(1)).unwrap();
        assert_eq!(stream.next().unwrap().unwrap().num_rows(), 1);
        // Before the stream is asked again: the batch that met the cap let the answer go.
        let hung_up = runtime.block_on(tokio::time::timeout(
            std::time::Duration::from_secs(5),
            tx.closed(),
        ));
        assert!(hung_up.is_ok(), "the peer still holds the answer open");
        assert!(stream.next().is_none());
        drop(stream);
    })
    .await
    .unwrap();
}

/// A result of no rows is its schema and nothing else, and ends at its marker.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_empty_streamed_result_still_carries_its_columns() {
    let (addr, tx, _) = streaming_peer().await;
    tokio::task::spawn_blocking(move || {
        let none = stream_batch(0..0);
        let parts = stream_parts(std::slice::from_ref(&none));
        // The schema, then the end-of-stream marker: no batch at all.
        tx.blocking_send(Ok(parts[0].clone())).unwrap();
        tx.blocking_send(Ok(parts[2].clone())).unwrap();
        drop(tx);
        let engine = RemoteEngine::new(format!("http://{addr}"), None);
        let mut stream = streamed(&engine, &bounded(), None).unwrap();
        assert_eq!(stream.schema().as_ref(), none.schema().as_ref());
        assert!(stream.next().is_none());
    })
    .await
    .unwrap();
}

/// What a peer's answer read to its end gave: the batches, then the error it ended in, if any.
fn drain(stream: lakeleto::engine::RowStream) -> (Vec<RecordBatch>, Option<lakeleto::EngineError>) {
    let mut batches = Vec::new();
    let mut stream = stream;
    while let Some(next) = stream.next() {
        match next {
            Ok(batch) => batches.push(batch),
            Err(e) => {
                assert!(stream.next().is_none(), "a stream ends at its first error");
                return (batches, Some(e));
            }
        }
    }
    (batches, None)
}

/// A result that stops before its end-of-stream marker is an error, never a shorter result:
/// whether the response ends properly between two messages, is cut off by the peer, or stops
/// inside a message.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_streamed_query_cut_short_is_an_error_not_a_shorter_result() {
    let first = stream_batch(0..3);
    let parts = stream_parts(&[first.clone(), stream_batch(3..5)]);
    // Inside the next message's metadata, and inside its last body (a body's declared length
    // counts its padding, so three bytes short is always short).
    let in_meta = parts[2][..12].to_vec();
    let in_body = parts[2][..parts[2].len() - 3].to_vec();
    // What the peer sends once the client holds the first batch: a peer that fails before its
    // answer starts is answered with an error status, not a cut stream.
    let cases: Vec<(&str, Vec<Chunk>, &str)> = vec![
        (
            "ended properly after a whole batch",
            vec![],
            "end-of-stream marker",
        ),
        (
            "cut off by the peer after a whole batch",
            vec![Err(std::io::Error::other("the query failed"))],
            "reading response",
        ),
        (
            "ended inside a message's metadata",
            vec![Ok(in_meta)],
            "inside a message",
        ),
        (
            "ended inside a message's body",
            vec![Ok(in_body)],
            "inside a message",
        ),
    ];
    for (case, rest, says) in cases {
        let (addr, tx, _) = streaming_peer().await;
        let (schema, batch) = (parts[0].clone(), parts[1].clone());
        let first = first.clone();
        tokio::task::spawn_blocking(move || {
            tx.blocking_send(Ok(schema)).unwrap();
            tx.blocking_send(Ok(batch)).unwrap();
            let engine = RemoteEngine::new(format!("http://{addr}"), None);
            let mut stream = streamed(&engine, &bounded(), None).unwrap();
            assert_eq!(stream.next().unwrap().unwrap(), first, "{case}");
            for chunk in rest {
                tx.blocking_send(chunk).unwrap();
            }
            drop(tx);
            let (batches, error) = drain(stream);
            assert!(batches.is_empty(), "{case}");
            let error = error.unwrap_or_else(|| panic!("{case}: read as a whole result"));
            assert!(error.to_string().contains(says), "{case}: {error}");
        })
        .await
        .unwrap();
    }
}

/// A message that declares more than the answer may still take is refused before any of it is
/// read: the peer here sends the declaration and holds the body back, so a client that read it
/// would wait for the deadline instead.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_streamed_message_past_the_byte_cap_is_refused_before_it_is_read() {
    let (addr, tx, _) = streaming_peer().await;
    tokio::task::spawn_blocking(move || {
        // No dictionary column: the message after the schema is the batch itself.
        let ids: ArrayRef = Arc::new(Int64Array::from_iter_values(0..10_000));
        let parts = stream_parts(&[RecordBatch::try_from_iter([("id", ids)]).unwrap()]);
        // The batch message's length prefix and metadata: no body.
        let batch = &parts[1];
        assert_eq!(batch[..4], [0xff; 4]);
        let meta_len = i32::from_le_bytes(batch[4..8].try_into().unwrap()) as usize;
        let declaration = batch[..8 + meta_len].to_vec();
        assert!(
            batch.len() > declaration.len() + 50_000,
            "a body worth refusing"
        );
        tx.blocking_send(Ok(parts[0].clone())).unwrap();
        tx.blocking_send(Ok(declaration)).unwrap();

        let cap = parts[0].len() + 2 * (8 + meta_len);
        let engine = RemoteEngine::new(format!("http://{addr}"), None).with_max_response_bytes(cap);
        let started = std::time::Instant::now();
        let (batches, error) = drain(streamed(&engine, &bounded(), None).unwrap());
        assert!(batches.is_empty());
        let error = error.expect("refused");
        assert!(
            matches!(error, lakeleto::EngineError::TooLarge(_)),
            "{error:?}"
        );
        assert!(started.elapsed() < std::time::Duration::from_secs(10));
        drop(tx);
    })
    .await
    .unwrap();
}

/// A compressed stream is refused, as it is when read whole: its declared sizes would size this
/// client's memory.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_compressed_streamed_result_is_refused() {
    let (addr, tx, _) = streaming_peer().await;
    tokio::task::spawn_blocking(move || {
        let options = arrow_ipc::writer::IpcWriteOptions::default()
            .try_with_compression(Some(arrow_ipc::CompressionType::LZ4_FRAME))
            .unwrap();
        for part in stream_parts_with(&[stream_batch(0..3)], options) {
            tx.blocking_send(Ok(part)).unwrap();
        }
        drop(tx);
        let engine = RemoteEngine::new(format!("http://{addr}"), None);
        let (batches, error) = drain(streamed(&engine, &bounded(), None).unwrap());
        assert!(batches.is_empty());
        let error = error.expect("refused").to_string();
        assert!(error.contains("compressed"), "{error}");
    })
    .await
    .unwrap();
}

/// The deadline bounds the whole answer: a peer that sends a batch and then stalls is given up
/// on when it passes, as cancelled rather than as a transport error.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_streamed_query_stops_at_its_deadline() {
    let (addr, tx, _) = streaming_peer().await;
    tokio::task::spawn_blocking(move || {
        let parts = stream_parts(&[stream_batch(0..3), stream_batch(3..5)]);
        tx.blocking_send(Ok(parts[0].clone())).unwrap();
        tx.blocking_send(Ok(parts[1].clone())).unwrap();
        let engine = RemoteEngine::new(format!("http://{addr}"), None);
        let ctx = RequestContext::detached().with_timeout(std::time::Duration::from_millis(800));
        let started = std::time::Instant::now();
        let (batches, error) = drain(streamed(&engine, &ctx, None).unwrap());
        assert_eq!(batches.len(), 1);
        let error = error.expect("the deadline ends it");
        assert!(
            matches!(
                error,
                lakeleto::EngineError::Cancelled(lakeleto::CancelReason::Deadline)
            ),
            "{error:?}"
        );
        assert!(
            started.elapsed() < std::time::Duration::from_secs(5),
            "{:?}",
            started.elapsed()
        );
        drop(tx);
    })
    .await
    .unwrap();
}

/// A result read whole is held to the deadline too, and says so: the deadline is the request's
/// timeout, which covers the body as well as the wait for its status.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_buffered_query_stops_at_its_deadline_inside_the_body() {
    let (addr, tx, _) = streaming_peer().await;
    tokio::task::spawn_blocking(move || {
        let parts = stream_parts(&[stream_batch(0..3), stream_batch(3..5)]);
        tx.blocking_send(Ok(parts[0].clone())).unwrap();
        tx.blocking_send(Ok(parts[1].clone())).unwrap();
        let engine = RemoteEngine::new(format!("http://{addr}"), None);
        let ctx = RequestContext::detached().with_timeout(std::time::Duration::from_millis(800));
        let tables = vec![NamedSource {
            name: "t".to_string(),
            source: Source::unresolved("sales.parquet", None).unwrap(),
        }];
        let started = std::time::Instant::now();
        let error = engine
            .query_capped(&ctx, "SELECT * FROM t", &tables, 10)
            .err()
            .expect("the deadline ends it");
        assert!(
            matches!(
                error,
                lakeleto::EngineError::Cancelled(lakeleto::CancelReason::Deadline)
            ),
            "{error:?}"
        );
        assert!(started.elapsed() < std::time::Duration::from_secs(5));
        drop(tx);
    })
    .await
    .unwrap();
}

/// A caller that cancels between two batches is answered at once, without waiting on the peer.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_streamed_query_stops_when_its_caller_cancels() {
    let (addr, tx, _) = streaming_peer().await;
    tokio::task::spawn_blocking(move || {
        let parts = stream_parts(&[stream_batch(0..3), stream_batch(3..5)]);
        tx.blocking_send(Ok(parts[0].clone())).unwrap();
        tx.blocking_send(Ok(parts[1].clone())).unwrap();
        let engine = RemoteEngine::new(format!("http://{addr}"), None);
        let token = lakeleto::CancelToken::new();
        let ctx = bounded().with_cancel(token.clone());
        let mut stream = streamed(&engine, &ctx, None).unwrap();
        assert!(stream.next().unwrap().is_ok());
        token.cancel();
        let error = stream.next().unwrap().unwrap_err();
        assert!(
            matches!(error, lakeleto::EngineError::Cancelled(_)),
            "{error:?}"
        );
        assert!(stream.next().is_none());
        drop(tx);
    })
    .await
    .unwrap();
}

/// The rows are trimmed to the cap asked for, and a cap of none still asks the peer for one row,
/// the fewest a server serves, so that the schema comes back.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_streamed_query_gives_no_more_rows_than_its_cap() {
    for (cap, rows, limit) in [(0usize, 0usize, 1usize), (4, 4, 4)] {
        let (addr, tx, asked) = streaming_peer().await;
        tokio::task::spawn_blocking(move || {
            for part in stream_parts(&[stream_batch(0..3), stream_batch(3..6)]) {
                tx.blocking_send(Ok(part)).unwrap();
            }
            drop(tx);
            let engine = RemoteEngine::new(format!("http://{addr}"), None);
            let stream = streamed(&engine, &bounded(), Some(cap)).unwrap();
            assert_eq!(stream.schema().fields().len(), 2);
            let (batches, error) = drain(stream);
            assert!(error.is_none(), "{error:?}");
            let got: usize = batches.iter().map(|b| b.num_rows()).sum();
            assert_eq!(got, rows, "cap {cap}");
            let asked = asked.lock().unwrap().clone().unwrap();
            assert_eq!(asked["limit"], serde_json::json!(limit), "{asked}");
        })
        .await
        .unwrap();
    }
}

/// Against a real `lakeleto serve`: a result of several batches streams to the rows a local
/// engine reads, the cap travels, and a query the server refuses is refused with its message.
#[cfg(feature = "sql")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_streamed_query_through_a_server_is_the_query_run_here() {
    use lakeleto::engine::sql::DataFusionEngine;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("many.parquet");
    write_many(&path);

    let sql: Arc<dyn Engine> = Arc::new(DataFusionEngine::new());
    let addr = serve(Some(sql)).await;
    tokio::task::spawn_blocking(move || {
        let remote = RemoteEngine::new(format!("http://{addr}"), None);
        let local = DataFusionEngine::new();
        let tables = vec![NamedSource {
            name: "t".to_string(),
            source: Source::resolve(&path, None).unwrap(),
        }];
        let ctx = bounded();
        let rows = |stream: lakeleto::engine::RowStream| {
            let schema = stream.schema().clone();
            let batches: Vec<RecordBatch> = stream.map(|b| b.unwrap()).collect();
            (schema, batches)
        };
        let sql = "SELECT id, name FROM t WHERE id % 3 <> 1 ORDER BY id DESC";

        let (schema, there) = rows(
            remote
                .query_stream(&ctx, sql, &tables, Some(20_000))
                .unwrap(),
        );
        let (_, here) = rows(
            local
                .query_stream(&ctx, sql, &tables, Some(20_000))
                .unwrap(),
        );
        assert!(there.len() > 1, "several batches: {}", there.len());
        let there = arrow_select::concat::concat_batches(&schema, &there).unwrap();
        let here = arrow_select::concat::concat_batches(&schema, &here).unwrap();
        assert_eq!(there.num_rows(), 13_333);
        assert_eq!(there, here);

        // The cap travels: five rows, or none and still the columns.
        let (_, five) = rows(remote.query_stream(&ctx, sql, &tables, Some(5)).unwrap());
        assert_eq!(five.iter().map(|b| b.num_rows()).sum::<usize>(), 5);
        let (columns, none) = rows(remote.query_stream(&ctx, sql, &tables, Some(0)).unwrap());
        assert_eq!(columns.fields().len(), 2);
        assert_eq!(none.iter().map(|b| b.num_rows()).sum::<usize>(), 0);
        // No cap leaves the server's own default, as `query` does.
        let (_, default) = rows(remote.query_stream(&ctx, sql, &tables, None).unwrap());
        assert_eq!(default.iter().map(|b| b.num_rows()).sum::<usize>(), 10_000);

        // The server opens the query before it answers, so a refusal is a status and a message.
        let error = remote
            .query_stream(&ctx, "SELECT no_such_column FROM t", &tables, Some(5))
            .expect_err("refused");
        assert!(error.to_string().contains("no_such_column"), "{error}");
    })
    .await
    .unwrap();
}

/// 20,000 rows in row groups of 4,096, so that a query over them answers in several batches.
#[cfg(feature = "sql")]
fn write_many(path: &Path) {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8, false),
    ]));
    let ids: Vec<i64> = (0..20_000).collect();
    let names: Vec<String> = ids.iter().map(|i| format!("n{i}")).collect();
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from(ids)) as ArrayRef,
            Arc::new(StringArray::from(names)) as ArrayRef,
        ],
    )
    .unwrap();
    let props = parquet::file::properties::WriterProperties::builder()
        .set_max_row_group_row_count(Some(4_096))
        .build();
    let mut w = parquet::arrow::ArrowWriter::try_new(
        std::fs::File::create(path).unwrap(),
        schema,
        Some(props),
    )
    .unwrap();
    w.write(&batch).unwrap();
    w.close().unwrap();
}

/// A server that reads through another streams what the far one streams: the near server's
/// engine is a [`RemoteEngine`], as `lakeleto serve --remote-url` builds it, so its streamed
/// answer is the far server's, read a message at a time on the near server's blocking threads.
/// A client that stops reading part-way gives the near server's places back, and the far
/// server's: more streams than either holds at once, each abandoned after its first batch, are
/// all answered.
#[cfg(feature = "sql")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_server_reading_through_another_streams_what_the_far_one_streams() {
    use lakeleto::engine::sql::DataFusionEngine;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("many.parquet");
    write_many(&path);
    let far = serve(Some(Arc::new(DataFusionEngine::new()))).await;
    let remote = remote_to(far).await;
    let near = serve_app(router(
        EngineRegistry::new(remote.clone()).with_sql(remote.clone()),
        10_000,
        None,
        None,
        true,
        store(),
    ))
    .await;

    tokio::task::spawn_blocking(move || {
        let client = RemoteEngine::new(format!("http://{near}"), None);
        let tables = vec![NamedSource {
            name: "t".to_string(),
            source: Source::resolve(&path, None).unwrap(),
        }];
        let ctx = bounded();
        let sql = "SELECT id, name FROM t WHERE id % 7 <> 2 ORDER BY id";
        let whole = |stream: lakeleto::engine::RowStream| {
            let schema = stream.schema().clone();
            let batches: Vec<RecordBatch> = stream.map(|b| b.unwrap()).collect();
            arrow_select::concat::concat_batches(&schema, &batches).unwrap()
        };
        let here = whole(
            DataFusionEngine::new()
                .query_stream(&ctx, sql, &tables, Some(20_000))
                .unwrap(),
        );
        let there = whole(
            client
                .query_stream(&ctx, sql, &tables, Some(20_000))
                .unwrap(),
        );
        assert_eq!(there.num_rows(), 17_143);
        assert_eq!(there, here);

        // Twenty streams, more than the 16 either server delivers at once, each dropped after
        // its first batch. A place given back late is waited for; one never given back is not.
        let admitted = |i: usize| {
            let started = std::time::Instant::now();
            loop {
                match client.query_stream(&ctx, sql, &tables, Some(20_000)) {
                    Ok(stream) => break stream,
                    Err(e)
                        if e.to_string().contains("already delivering")
                            && started.elapsed() < std::time::Duration::from_secs(10) =>
                    {
                        std::thread::sleep(std::time::Duration::from_millis(50));
                    }
                    Err(e) => panic!("stream {i}: {e}"),
                }
            }
        };
        for i in 0..20 {
            let mut stream = admitted(i);
            assert!(stream.next().unwrap().unwrap().num_rows() > 0, "stream {i}");
        }
        // The last stream's place too may be given back late.
        let again = whole(admitted(20));
        assert_eq!(again, here);
    })
    .await
    .unwrap();
    drop_blocking(remote).await;
}

/// A streamed answer whose batches add up past the largest count ends in an error at the batch
/// that would pass it, so a caller adding up what it was given never wraps round.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_streamed_answer_whose_rows_add_up_past_any_count_ends_in_an_error() {
    let (addr, tx, _) = streaming_peer().await;
    for part in stream_parts(&rows_that_wrap()) {
        tx.send(Ok(part)).await.unwrap();
    }
    drop(tx);
    tokio::task::spawn_blocking(move || {
        let remote = RemoteEngine::new(format!("http://{addr}"), None);
        let mut given = 0usize;
        let mut ended = None;
        for batch in streamed(&remote, &bounded(), None).unwrap() {
            match batch {
                Ok(batch) => {
                    given = given
                        .checked_add(batch.num_rows())
                        .expect("the rows handed over add up past any count");
                }
                Err(e) => {
                    ended = Some(e);
                    break;
                }
            }
        }
        let err = ended.expect("the answer ends in an error");
        assert!(
            err.to_string().contains("more rows than can be counted"),
            "{err}"
        );
        assert_eq!(
            given,
            3 << (usize::BITS - 2),
            "the first three were handed over"
        );
    })
    .await
    .unwrap();
}

/// `GET /v1/export` on a server that reads through a remote engine (`serve --remote-url`): the far
/// server renders the export, whole or refused, and the near server hands it on. It answered
/// `501` before: an export is no window a grid asks for.
mod export_through_a_remote_engine {
    use super::*;
    use axum::body::Body;
    use axum::http::{HeaderMap, Request, StatusCode};
    use lakeleto::api::encode_query;
    use tower::ServiceExt;

    /// A server whose engines are one remote engine asking `far`, as `serve --remote-url` makes
    /// one, with the client's byte cap `max_bytes` when given. Its blocking client may be neither
    /// made nor dropped on the runtime's threads: it is made off them, and one reference leaked.
    async fn near_to(far: std::net::SocketAddr, max_bytes: Option<usize>) -> axum::Router {
        let remote: Arc<dyn Engine> = tokio::task::spawn_blocking(move || {
            let engine = RemoteEngine::new(format!("http://{far}"), None);
            let engine = match max_bytes {
                Some(bytes) => engine.with_max_response_bytes(bytes),
                None => engine,
            };
            Arc::new(engine) as Arc<dyn Engine>
        })
        .await
        .unwrap();
        std::mem::forget(remote.clone());
        router(
            EngineRegistry::new(remote.clone()).with_sql(remote),
            10_000,
            None,
            None,
            true,
            store(),
        )
    }

    async fn ask(app: axum::Router, method: &str, uri: &str) -> (StatusCode, HeaderMap, Vec<u8>) {
        let resp = app
            .oneshot(
                Request::builder()
                    .method(method)
                    .uri(uri)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let status = resp.status();
        let headers = resp.headers().clone();
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap()
            .to_vec();
        (status, headers, body)
    }

    async fn ask_far(far: std::net::SocketAddr, uri: &str) -> (StatusCode, Vec<u8>) {
        let resp = reqwest::get(format!("http://{far}{uri}")).await.unwrap();
        (resp.status(), resp.bytes().await.unwrap().to_vec())
    }

    /// A query string's part, as a server reads it: `+` is a space, `%XX` a byte.
    fn decode(s: &str) -> String {
        let bytes = s.as_bytes();
        let mut out = Vec::new();
        let mut i = 0;
        while i < bytes.len() {
            match bytes[i] {
                b'+' => out.push(b' '),
                b'%' if i + 2 < bytes.len() => {
                    out.push(u8::from_str_radix(&s[i + 1..i + 3], 16).unwrap());
                    i += 2;
                }
                b => out.push(b),
            }
            i += 1;
        }
        String::from_utf8(out).unwrap()
    }

    fn header<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
        headers.get(name).and_then(|v| v.to_str().ok())
    }

    /// The near server's export is the far server's, byte for byte, in each format and for a
    /// sorted, filtered, narrowed view: the view travels, and no window does.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn is_the_far_servers_own_export() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("fixture.parquet");
        write_fixture(&path);
        let far = serve(None).await;
        let near = near_to(far, None).await;
        let at = encode_query(&path.display().to_string());
        let active = FilterSpec {
            column: "active".to_string(),
            op: FilterOp::Eq,
            value: "true".to_string(),
        };
        let mut views = vec![
            "fmt=csv".to_string(),
            "fmt=ndjson&sort=id&desc=true".to_string(),
            format!(
                "fmt=csv&filter={}&cols=id,name",
                encode_query(&active.to_wire())
            ),
        ];
        // Parquet is written only by a build with `parquet-out`, as the release binaries are.
        if cfg!(feature = "parquet-out") {
            views.push("fmt=parquet".to_string());
        }
        for view in views {
            let uri = format!("/v1/export?path={at}&{view}");
            let (far_status, far_body) = ask_far(far, &uri).await;
            assert_eq!(far_status, 200, "{view}: the far server exports it");
            let (status, headers, body) = ask(near.clone(), "GET", &uri).await;
            assert_eq!(
                status,
                StatusCode::OK,
                "{view}: {}",
                String::from_utf8_lossy(&body)
            );
            assert_eq!(
                body, far_body,
                "{view}: the far server's export, as it rendered it"
            );
            assert!(header(&headers, "content-type").is_some(), "{view}");
        }
        // The narrowed CSV is the far server's view of it: the header and the two active rows.
        let uri = format!("/v1/export?path={at}&fmt=csv&cols=id,name&sort=id");
        let (_, _, body) = ask(near.clone(), "GET", &uri).await;
        let text = String::from_utf8(body).unwrap();
        assert_eq!(text.lines().next(), Some("id,name"), "{text}");
        assert_eq!(text.lines().count(), 4, "a header and every row: {text}");
        // Its `HEAD` answers as its `GET` does, with no body.
        let (status, _, body) = ask(near, "HEAD", &uri).await;
        assert_eq!(status, StatusCode::OK);
        assert!(body.is_empty());
    }

    /// What the far server refuses, the near server refuses, saying what the far server said:
    /// never an empty file, never a guess.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_refusal_from_the_far_server_comes_through_with_its_message() {
        let dir = tempfile::tempdir().unwrap();
        let missing = dir.path().join("nowhere.parquet");
        let far = serve(None).await;
        let near = near_to(far, None).await;
        let uri = format!(
            "/v1/export?path={}&fmt=csv",
            encode_query(&missing.display().to_string())
        );
        let (far_status, far_body) = ask_far(far, &uri).await;
        assert!(!far_status.is_success(), "the far server has no such table");
        let far_said = serde_json::from_slice::<serde_json::Value>(&far_body).unwrap()["error"]
            .as_str()
            .unwrap()
            .to_string();
        for method in ["GET", "HEAD"] {
            let (status, _, body) = ask(near.clone(), method, &uri).await;
            assert!(!status.is_success(), "{method}: {status}");
            assert_ne!(
                status,
                StatusCode::NOT_IMPLEMENTED,
                "{method}: an export is served now"
            );
            if method == "GET" {
                let said = serde_json::from_slice::<serde_json::Value>(&body).unwrap()["error"]
                    .as_str()
                    .unwrap()
                    .to_string();
                assert!(said.contains(&far_said), "{said} / {far_said}");
            }
        }
    }

    /// An export larger than the client may read is refused whole: a `413`, never its first
    /// bytes, which would read as a shorter table.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn past_the_clients_byte_cap_is_refused_not_cut() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("fixture.parquet");
        write_fixture(&path);
        let far = serve(None).await;
        let near = near_to(far, Some(64)).await;
        let uri = format!(
            "/v1/export?path={}&fmt=csv",
            encode_query(&path.display().to_string())
        );
        let (_, far_body) = ask_far(far, &uri).await;
        assert!(far_body.len() > 64, "the far export is over the cap");
        let (status, _, body) = ask(near, "GET", &uri).await;
        assert_eq!(
            status,
            StatusCode::PAYLOAD_TOO_LARGE,
            "{}",
            String::from_utf8_lossy(&body)
        );
        assert!(!body.starts_with(b"id,"), "no part of the export is sent");
        // The export's answer is what was over the cap, not some other request the engine made.
        let said = serde_json::from_slice::<serde_json::Value>(&body).unwrap()["error"]
            .as_str()
            .unwrap()
            .to_string();
        assert!(said.contains("v1/export"), "{said}");
    }

    /// What the far server refuses comes through as its refusal however small the client's cap:
    /// the cap holds the export, not the far server's message. Read under it, a refusal longer
    /// than the cap was a `413`, as though the export had been too large.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_refusal_is_the_far_servers_under_any_cap() {
        let dir = tempfile::tempdir().unwrap();
        let missing = dir.path().join("nowhere.parquet");
        let far = serve(None).await;
        let near = near_to(far, Some(16)).await;
        let uri = format!(
            "/v1/export?path={}&fmt=csv",
            encode_query(&missing.display().to_string())
        );
        let (far_status, far_body) = ask_far(far, &uri).await;
        assert!(!far_status.is_success(), "the far server has no such table");
        assert!(
            far_body.len() > 16,
            "its refusal is over the cap: {}",
            String::from_utf8_lossy(&far_body)
        );
        let far_said = serde_json::from_slice::<serde_json::Value>(&far_body).unwrap()["error"]
            .as_str()
            .unwrap()
            .to_string();
        let (status, _, body) = ask(near.clone(), "GET", &uri).await;
        assert_eq!(
            status,
            StatusCode::BAD_GATEWAY,
            "{}",
            String::from_utf8_lossy(&body)
        );
        let said = serde_json::from_slice::<serde_json::Value>(&body).unwrap()["error"]
            .as_str()
            .unwrap()
            .to_string();
        assert!(said.contains(&far_said), "{said} / {far_said}");
    }

    /// A real server's `/v1/engines`, with `limits` as given (absent when `None`).
    async fn real_engines(limits: Option<serde_json::Value>) -> serde_json::Value {
        let real = serve(None).await;
        let mut engines: serde_json::Value = reqwest::get(format!("http://{real}/v1/engines"))
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        match limits {
            Some(limits) => engines["limits"] = limits,
            None => {
                engines.as_object_mut().unwrap().remove("limits");
            }
        }
        engines
    }

    /// A stand-in far server: its `/v1/engines` is a real server's with `limits` as given, and
    /// its export answers `body` with labels: [`stand_in_as`].
    async fn stand_in(
        limits: Option<serde_json::Value>,
        asked: Arc<std::sync::Mutex<Vec<String>>>,
    ) -> std::net::SocketAddr {
        stand_in_as(Some(real_engines(limits).await), None, asked).await
    }

    /// A stand-in far server answering `engines` at `/v1/engines` (no such route when `None`),
    /// whose export answers `a,b\n1,2\n` with labels, and whose `HEAD` of it answers as the `GET`
    /// does or, when `head` is given, that status alone. Each request for the export is kept in
    /// `asked`, as its method and query string: `GET path=…`.
    async fn stand_in_as(
        engines: Option<serde_json::Value>,
        head: Option<StatusCode>,
        asked: Arc<std::sync::Mutex<Vec<String>>>,
    ) -> std::net::SocketAddr {
        let mut app = axum::Router::new();
        if let Some(engines) = engines {
            app = app.route(
                "/v1/engines",
                axum::routing::get(move || {
                    let engines = engines.clone();
                    async move { axum::Json(engines) }
                }),
            );
        }
        let kept = asked.clone();
        let export = axum::routing::get(
            move |method: axum::http::Method,
                  axum::extract::RawQuery(q): axum::extract::RawQuery| {
                let asked = kept.clone();
                async move {
                    asked
                        .lock()
                        .unwrap()
                        .push(format!("{method} {}", q.unwrap_or_default()));
                    (
                        [
                            ("content-type", "text/csv"),
                            ("etag", "W/\"far-7\""),
                            (
                                lakeleto::protocol::MART_HEADER,
                                "version=\"v7\", state=\"promoted\"",
                            ),
                            (lakeleto::protocol::PROVENANCE_HEADER, "from=far"),
                        ],
                        "a,b\n1,2\n",
                    )
                }
            },
        );
        let export = match head {
            Some(status) => {
                export.head(move |axum::extract::RawQuery(q): axum::extract::RawQuery| {
                    let asked = asked.clone();
                    async move {
                        asked
                            .lock()
                            .unwrap()
                            .push(format!("HEAD {}", q.unwrap_or_default()));
                        status
                    }
                })
            }
            None => export,
        };
        serve_app(app.route("/v1/export", export)).await
    }

    /// The near server hands on what the far server says of its table (a mart's version and
    /// validator, where a table came from), for a dashboard's `HEAD` as for its `GET`; and asks
    /// it for the view only, never a window. The path is resolved here, as every route through a
    /// remote engine resolves it, and travels as resolved: a Parquet file, said so.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn hands_on_what_the_far_server_says_of_its_table() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("sales.parquet");
        write_fixture(&path);
        let asked = Arc::new(std::sync::Mutex::new(Vec::new()));
        let far = stand_in(None, asked.clone()).await;
        let near = near_to(far, None).await;
        let uri = format!(
            "/v1/export?path={}&fmt=csv&sort=b&desc=true&filter=a%3Agt%3A0",
            encode_query(&path.display().to_string())
        );
        for method in ["GET", "HEAD"] {
            let (status, headers, body) = ask(near.clone(), method, &uri).await;
            assert_eq!(
                status,
                StatusCode::OK,
                "{method}: {}",
                String::from_utf8_lossy(&body)
            );
            assert_eq!(header(&headers, "etag"), Some("W/\"far-7\""), "{method}");
            assert_eq!(
                header(&headers, lakeleto::protocol::MART_HEADER),
                Some("version=\"v7\", state=\"promoted\""),
                "{method}"
            );
            assert_eq!(
                header(&headers, lakeleto::protocol::PROVENANCE_HEADER),
                Some("from=far")
            );
            if method == "GET" {
                assert_eq!(body, b"a,b\n1,2\n");
            } else {
                assert!(body.is_empty());
            }
        }
        let asked = asked.lock().unwrap().clone();
        let methods: Vec<&str> = asked
            .iter()
            .filter_map(|a| a.split_once(' ').map(|(method, _)| method))
            .collect();
        assert_eq!(methods, ["GET", "HEAD"], "one request for each: {asked:?}");
        for q in asked
            .iter()
            .filter_map(|a| a.split_once(' ').map(|(_, q)| q))
        {
            let pairs: Vec<(String, String)> = q
                .split('&')
                .filter_map(|kv| kv.split_once('='))
                .map(|(k, v)| (decode(k), decode(v)))
                .collect();
            let get = |k: &str| {
                pairs
                    .iter()
                    .find(|(key, _)| key == k)
                    .map(|(_, v)| v.as_str())
            };
            assert_eq!(get("path"), Some(path.to_str().unwrap()), "{q}");
            assert_eq!(get("format"), Some("parquet"), "{q}");
            assert_eq!(get("fmt"), Some("csv"), "{q}");
            assert_eq!(get("sort"), Some("b"), "{q}");
            assert_eq!(get("desc"), Some("true"), "{q}");
            assert_eq!(get("filter"), Some("a:gt:0"), "{q}");
            assert_eq!(get("offset"), None, "no window: {q}");
            assert_eq!(get("limit"), None, "no window: {q}");
        }
    }

    /// The export limits the near server states are the ones its exports keep to: the far
    /// server's rows, since it writes the export and stops at its own without saying so; and the
    /// lowest of the byte caps on the way. No row limit at all when the far server states none, so
    /// that no client trusts one, as a far server that does not answer states none.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn states_the_limits_its_exports_keep_to() {
        let engines_of = |body: &[u8]| serde_json::from_slice::<serde_json::Value>(body).unwrap();
        let asked = Arc::new(std::sync::Mutex::new(Vec::new()));
        let far = stand_in(
            Some(serde_json::json!({ "max_export_rows": 5, "max_export_bytes": 1000 })),
            asked.clone(),
        )
        .await;
        let (status, _, body) = ask(near_to(far, None).await, "GET", "/v1/engines").await;
        assert_eq!(status, StatusCode::OK);
        let limits = engines_of(&body)["limits"].clone();
        assert_eq!(limits["max_export_rows"], 5, "{limits}");
        assert_eq!(limits["max_export_bytes"], 1000, "{limits}");

        // A far server that states no limits, read in full: its formats are the near server's.
        let cap = 1024 * 1024;
        let silent = stand_in(None, asked).await;
        let far_engines: serde_json::Value = reqwest::get(format!("http://{silent}/v1/engines"))
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let (_, _, body) = ask(near_to(silent, Some(cap)).await, "GET", "/v1/engines").await;
        let near_engines = engines_of(&body);
        assert_eq!(
            near_engines["engine"]["formats"], far_engines["engine"]["formats"],
            "the near server read the far server's answer"
        );
        let limits = near_engines["limits"].clone();
        assert!(limits.get("max_export_rows").is_none(), "{limits}");
        assert_eq!(
            limits["max_export_bytes"], cap,
            "the client's own cap: {limits}"
        );

        // One that does not answer at all: no rows known, and the route still answers.
        let gone = {
            let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            listener.local_addr().unwrap()
        };
        let (status, _, body) = ask(near_to(gone, Some(cap)).await, "GET", "/v1/engines").await;
        assert_eq!(status, StatusCode::OK);
        let limits = engines_of(&body)["limits"].clone();
        assert!(limits.get("max_export_rows").is_none(), "{limits}");
        assert_eq!(limits["max_export_bytes"], cap, "{limits}");
    }

    /// The export of `sales.parquet` in `dir`, as a dashboard asks for it.
    fn sales_export(dir: &Path) -> String {
        let path = dir.join("sales.parquet");
        write_fixture(&path);
        format!(
            "/v1/export?path={}&fmt=csv",
            encode_query(&path.display().to_string())
        )
    }

    /// A near `HEAD` answered with no validator: a `200` with the export's media type and no
    /// label, which a dashboard reads as "it may have moved" and reads the rows.
    fn assert_no_validator(what: &str, status: StatusCode, headers: &HeaderMap, body: &[u8]) {
        assert_eq!(
            status,
            StatusCode::OK,
            "{what}: {}",
            String::from_utf8_lossy(body)
        );
        assert!(body.is_empty(), "{what}");
        assert_eq!(header(headers, "content-type"), Some("text/csv"), "{what}");
        assert_eq!(header(headers, "etag"), None, "{what}");
        assert_eq!(
            header(headers, lakeleto::protocol::MART_HEADER),
            None,
            "{what}"
        );
        assert_eq!(
            header(headers, lakeleto::protocol::PROVENANCE_HEADER),
            None,
            "{what}"
        );
    }

    /// A far server from before `HEAD /v1/export` (protocol `1.7`) answered one by running the
    /// whole export and throwing the rows away; one that does not say its protocol, or has no
    /// `/v1/engines` to say it at, is taken for one. Its export is not asked for: the near
    /// server's `HEAD` answers with no validator, and its `GET` asks as it did.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn asks_no_head_of_a_far_server_from_before_it() {
        let dir = tempfile::tempdir().unwrap();
        let uri = sales_export(dir.path());
        let current = real_engines(None).await;
        let mut old = current.clone();
        old["protocol"] = serde_json::json!("1.6");
        let mut unsaid = current.clone();
        unsaid.as_object_mut().unwrap().remove("protocol");
        for (what, engines) in [
            ("protocol 1.6", Some(old)),
            ("no protocol", Some(unsaid)),
            ("no /v1/engines", None),
        ] {
            let asked = Arc::new(std::sync::Mutex::new(Vec::new()));
            let far = stand_in_as(engines, None, asked.clone()).await;
            let near = near_to(far, None).await;
            let (status, headers, body) = ask(near.clone(), "HEAD", &uri).await;
            assert_no_validator(what, status, &headers, &body);
            assert!(
                asked.lock().unwrap().is_empty(),
                "{what}: no export was run for a HEAD: {:?}",
                asked.lock().unwrap()
            );
            let (status, headers, body) = ask(near, "GET", &uri).await;
            assert_eq!(status, StatusCode::OK, "{what}");
            assert_eq!(body, b"a,b\n1,2\n", "{what}");
            assert_eq!(header(&headers, "etag"), Some("W/\"far-7\""), "{what}");
            let asked = asked.lock().unwrap().clone();
            assert_eq!(asked.len(), 1, "{what}: {asked:?}");
            assert!(asked[0].starts_with("GET "), "{what}: {asked:?}");
        }
    }

    /// A caller that has gone, or whose deadline passed, is told so, even when what the far server
    /// said of itself is already known and no request is sent: an older far server's `HEAD` is
    /// answered without asking it, and that answer is for a caller still waiting.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_head_for_a_caller_gone_is_an_error_though_nothing_is_asked() {
        let mut old = real_engines(None).await;
        old["protocol"] = serde_json::json!("1.6");
        let asked = Arc::new(std::sync::Mutex::new(Vec::new()));
        let far = stand_in_as(Some(old), None, asked.clone()).await;
        tokio::task::spawn_blocking(move || {
            use lakeleto::engine::Peer;
            let engine = RemoteEngine::new(format!("http://{far}"), None);
            let source = Source::resolve(Path::new("sales.parquet"), None).unwrap();
            let view = ScanSpec {
                limit: 1,
                ..Default::default()
            };
            let head = |ctx: &RequestContext| engine.export_head(ctx, &source, &view, "csv", 1024);
            // A live caller: no labels, and what the far server said of itself is now kept.
            let live = head(&RequestContext::detached()).expect("a live caller is answered");
            assert_eq!(live.etag, None);
            let token = lakeleto::CancelToken::new();
            token.cancel();
            let gone = RequestContext::detached().with_cancel(token);
            let a_second_ago = std::time::Instant::now()
                .checked_sub(std::time::Duration::from_secs(1))
                .unwrap_or_else(std::time::Instant::now);
            let passed = RequestContext::detached().with_deadline(a_second_ago);
            for (what, ctx, reason) in [
                ("cancelled", gone, lakeleto::CancelReason::Requested),
                (
                    "past its deadline",
                    passed,
                    lakeleto::CancelReason::Deadline,
                ),
            ] {
                match head(&ctx) {
                    Err(lakeleto::EngineError::Cancelled(why)) => assert_eq!(why, reason, "{what}"),
                    other => panic!("{what}: {other:?}"),
                }
            }
            assert!(asked.lock().unwrap().is_empty(), "no export was asked for");
            drop(engine);
        })
        .await
        .unwrap();
    }

    /// A far server that says it answers `HEAD` and then does not (`405` or `501`, as a proxy in
    /// front of it may) has said nothing of its table: the near server's `HEAD` answers with no
    /// validator, as a dashboard takes such a refusal from any server, rather than a `502` that
    /// stops its refresh. Any other refusal of the far `HEAD` is still that server's refusal.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_far_server_that_answers_no_head_leaves_no_validator() {
        let dir = tempfile::tempdir().unwrap();
        let uri = sales_export(dir.path());
        let engines = real_engines(None).await;
        for refused in [StatusCode::METHOD_NOT_ALLOWED, StatusCode::NOT_IMPLEMENTED] {
            let what = refused.to_string();
            let asked = Arc::new(std::sync::Mutex::new(Vec::new()));
            let far = stand_in_as(Some(engines.clone()), Some(refused), asked.clone()).await;
            let (status, headers, body) = ask(near_to(far, None).await, "HEAD", &uri).await;
            assert_no_validator(&what, status, &headers, &body);
            let asked = asked.lock().unwrap().clone();
            assert_eq!(asked.len(), 1, "{what}: {asked:?}");
            assert!(
                asked[0].starts_with("HEAD "),
                "{what}: its HEAD, and no export read in its place: {asked:?}"
            );
        }
        let asked = Arc::new(std::sync::Mutex::new(Vec::new()));
        let far = stand_in_as(Some(engines), Some(StatusCode::NOT_FOUND), asked).await;
        let (status, _, _) = ask(near_to(far, None).await, "HEAD", &uri).await;
        assert_eq!(status, StatusCode::BAD_GATEWAY);
    }
}

/// A far server that takes `GET /v1/engines` and never answers costs whoever asks a wait each
/// time, where one that refuses at once costs a round trip. After one ask has waited the whole
/// [`RemoteEngine::with_capabilities_timeout`], the engine leaves it alone for a while, answering
/// as for a server that did not answer; a caller that ran out of its own time says nothing of the
/// server, and an answer ends the wait.
mod a_far_server_that_does_not_answer {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::time::Duration;

    use axum::body::{to_bytes, Body};
    use axum::http::{Request, StatusCode};
    use tower::ServiceExt;

    use super::*;

    /// Short, so a test of a server that does not answer is not a test of patience.
    const WAIT: Duration = Duration::from_millis(150);

    /// A far server whose `/v1/engines` holds every ask until `answers` is set, then answers
    /// with a server at protocol 1.14 reading Parquet; each ask is counted in `asked`.
    async fn quiet_far(asked: Arc<AtomicUsize>, answers: Arc<AtomicBool>) -> std::net::SocketAddr {
        let app = axum::Router::new().route(
            "/v1/engines",
            axum::routing::get(move || {
                let asked = asked.clone();
                let answers = answers.clone();
                async move {
                    asked.fetch_add(1, Ordering::SeqCst);
                    while !answers.load(Ordering::SeqCst) {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                    axum::Json(serde_json::json!({
                        "version": "0.7.0",
                        "protocol": "1.14",
                        "engine": {
                            "engine": "reader",
                            "formats": ["parquet"],
                            "sql": false,
                            "profile": true,
                            "remote": false,
                        },
                        "sql_available": false,
                        "limits": { "max_export_rows": 1000000, "max_export_bytes": 536870912 },
                    }))
                }
            }),
        );
        serve_app(app).await
    }

    fn engine_for(far: std::net::SocketAddr) -> RemoteEngine {
        RemoteEngine::new(format!("http://{far}"), None).with_capabilities_timeout(WAIT)
    }

    /// One `/v1/engines` of a server reading through a far server that does not answer asks it
    /// once, and the next asks it nothing: the near server says capabilities unknown and states
    /// no export row limit, as it does after any ask that failed.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_near_engines_waits_for_it_once() {
        let asked = Arc::new(AtomicUsize::new(0));
        let far = quiet_far(asked.clone(), Arc::new(AtomicBool::new(false))).await;
        let remote: Arc<dyn Engine> =
            tokio::task::spawn_blocking(move || Arc::new(engine_for(far)) as Arc<dyn Engine>)
                .await
                .unwrap();
        std::mem::forget(remote.clone());
        let near = router(
            EngineRegistry::new(remote),
            10_000,
            None,
            None,
            true,
            store(),
        );
        let before = asked.load(Ordering::SeqCst);
        for round in 0..2 {
            let resp = near
                .clone()
                .oneshot(Request::get("/v1/engines").body(Body::empty()).unwrap())
                .await
                .unwrap();
            assert_eq!(resp.status(), StatusCode::OK);
            let body: serde_json::Value =
                serde_json::from_slice(&to_bytes(resp.into_body(), usize::MAX).await.unwrap())
                    .unwrap();
            let engine = body["engine"]["engine"].as_str().unwrap();
            assert!(engine.contains("capabilities unknown"), "{round}: {engine}");
            assert!(
                body["limits"]["max_export_rows"].is_null(),
                "{round}: {body}"
            );
            assert_eq!(
                asked.load(Ordering::SeqCst) - before,
                1,
                "after /v1/engines {round}: one wait for the far server in all"
            );
        }
    }

    /// Inside the window the far server is not asked, whichever answer is wanted; with no window
    /// it is asked each time, as before.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn inside_the_window_it_is_not_asked_and_with_none_it_is_asked_each_time() {
        let asked = Arc::new(AtomicUsize::new(0));
        let far = quiet_far(asked.clone(), Arc::new(AtomicBool::new(false))).await;
        tokio::task::spawn_blocking(move || {
            let engine = engine_for(far);
            for _ in 0..3 {
                assert!(engine.capabilities().formats.is_empty());
            }
            let limits =
                lakeleto::engine::Peer::export_limits(&engine, &RequestContext::detached());
            assert_eq!(limits.max_rows, None);
            assert_eq!(asked.load(Ordering::SeqCst), 1, "one wait, then none");

            let each_time = engine_for(far).with_unanswered_window(Duration::ZERO);
            for _ in 0..3 {
                assert!(each_time.capabilities().formats.is_empty());
            }
            assert_eq!(asked.load(Ordering::SeqCst), 4, "a wait for each ask");
        })
        .await
        .unwrap();
    }

    /// A caller whose own deadline came before the wait's end learned nothing of the server: the
    /// next caller asks again, and is answered.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_caller_out_of_its_own_time_leaves_it_to_be_asked_again() {
        let asked = Arc::new(AtomicUsize::new(0));
        let answers = Arc::new(AtomicBool::new(false));
        let far = quiet_far(asked.clone(), answers.clone()).await;
        tokio::task::spawn_blocking(move || {
            let engine = RemoteEngine::new(format!("http://{far}"), None)
                .with_capabilities_timeout(Duration::from_secs(5));
            let hurried = RequestContext::detached().with_timeout(Duration::from_millis(50));
            let limits = lakeleto::engine::Peer::export_limits(&engine, &hurried);
            assert_eq!(limits.max_rows, None);
            answers.store(true, Ordering::SeqCst);
            assert_eq!(engine.capabilities().formats, ["parquet"]);
            assert_eq!(asked.load(Ordering::SeqCst), 2);
        })
        .await
        .unwrap();
    }

    /// A wait too long to represent is no wait of the engine's own, not a panic: the ask runs
    /// under the caller's deadline, or none, and is answered.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_wait_too_long_to_represent_is_none_of_its_own() {
        let asked = Arc::new(AtomicUsize::new(0));
        let far = quiet_far(asked.clone(), Arc::new(AtomicBool::new(true))).await;
        tokio::task::spawn_blocking(move || {
            let engine = RemoteEngine::new(format!("http://{far}"), None)
                .with_capabilities_timeout(Duration::MAX);
            assert_eq!(engine.capabilities().formats, ["parquet"]);
            assert_eq!(asked.load(Ordering::SeqCst), 1);
        })
        .await
        .unwrap();
    }

    /// An answer ends the window: [`RemoteEngine::server`], asked directly, asks whatever the
    /// window, and what it is told is then every caller's answer.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_answer_ends_the_window() {
        let asked = Arc::new(AtomicUsize::new(0));
        let answers = Arc::new(AtomicBool::new(false));
        let far = quiet_far(asked.clone(), answers.clone()).await;
        tokio::task::spawn_blocking(move || {
            let engine = engine_for(far);
            assert!(engine.capabilities().formats.is_empty());
            answers.store(true, Ordering::SeqCst);
            assert!(
                engine.capabilities().formats.is_empty(),
                "inside the window, not asked"
            );
            assert_eq!(asked.load(Ordering::SeqCst), 1);
            let server = engine.server(&RequestContext::detached()).unwrap();
            assert_eq!(server.protocol.as_deref(), Some("1.14"));
            assert_eq!(engine.capabilities().formats, ["parquet"]);
            let limits =
                lakeleto::engine::Peer::export_limits(&engine, &RequestContext::detached());
            assert_eq!(limits.max_rows, Some(1_000_000));
            assert_eq!(asked.load(Ordering::SeqCst), 2);
        })
        .await
        .unwrap();
    }
}
