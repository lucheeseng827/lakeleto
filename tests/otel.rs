//! OpenTelemetry traces from `serve`: what a collector receives for a `/v1` request, read with the
//! OpenTelemetry project's own OTLP types rather than the code that wrote it, and that tracing
//! changes nothing a client sees. The collector is an HTTP endpoint on this machine that records
//! what it is sent.
//!
//! Run with: `cargo test --features otel --test otel`.
#![cfg(feature = "serve")]

#[cfg(feature = "otel")]
use std::path::Path;

/// A collector on this machine: an HTTP endpoint that records each request it is sent.
#[cfg(feature = "otel")]
#[path = "support/openlineage.rs"]
mod collector;

/// Without the feature a server asked for traces refuses to start, naming the feature, rather
/// than looking traced and sending nothing.
#[cfg(not(feature = "otel"))]
#[test]
fn without_the_feature_a_server_asked_for_traces_is_refused_naming_it() {
    let out = std::process::Command::new(env!("CARGO_BIN_EXE_lakeleto"))
        .args([
            "serve",
            "--addr",
            "127.0.0.1:0",
            "--otlp-endpoint",
            "http://localhost:4318",
        ])
        .output()
        .unwrap();
    assert!(!out.status.success());
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(err.contains("`otel`"), "{err}");
}

#[cfg(feature = "otel")]
fn write(dir: &Path, name: &str, text: &str) -> String {
    let path = dir.join(name);
    std::fs::write(&path, text).unwrap();
    path.to_str().unwrap().to_string()
}

#[cfg(feature = "otel")]
mod traced {
    use super::*;

    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use axum::body::{to_bytes, Body, HttpBody};
    use axum::http::{Request, StatusCode};
    use lakeleto::context::RequestContext;
    use lakeleto::engine::{
        Capabilities, Engine, FilterSpec, NamedSource, ProfileOptions, RowBatch, RowStream,
        ScanResult, ScanSpec, TableFiles, TableProfile, TableSchema,
    };
    use lakeleto::error::{EngineError, Result};
    use lakeleto::otel::{Endpoint, Tracer};
    use lakeleto::source::Source;
    use lakeleto::trace::SpanContext;
    use lakeleto::EngineRegistry;
    use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
    use opentelemetry_proto::tonic::common::v1::{any_value, KeyValue};
    use opentelemetry_proto::tonic::trace::v1::span::SpanKind;
    use opentelemetry_proto::tonic::trace::v1::{status::StatusCode as SpanStatus, Span};
    use tower::ServiceExt;

    use super::collector::{endpoint, nothing_sent, Received};

    const TRACE: &str = "4bf92f3577b34da6a3ce929d0e0e4736";
    const PARENT: &str = "00f067aa0ba902b7";

    /// A file whose name and contents a trace must never carry.
    fn customers(dir: &Path) -> String {
        write(
            dir,
            "customers_confidential.csv",
            "id,city\n1,London\n2,Paris\n3,Lisbon\n",
        )
    }

    /// A server tracing to `tracer`, or not traced at all.
    fn server(home: &Path, tracer: Option<&Tracer>) -> axum::Router {
        let engines = match tracer {
            Some(tracer) => lakeleto::otel::instrument(EngineRegistry::local(), tracer),
            None => EngineRegistry::local(),
        };
        let router = lakeleto::api::router(
            engines,
            1000,
            None,
            None,
            true,
            Arc::new(lakeleto::workspace::LocalStore::at(home).unwrap()),
        );
        match tracer {
            Some(tracer) => lakeleto::otel::traced(router, tracer.clone()),
            None => router,
        }
    }

    fn tracer_to(url: &str) -> Tracer {
        Tracer::start(Endpoint::parse(url).unwrap()).unwrap()
    }

    /// `uri` asked of `router` with `traceparent`, if any: the response's status, headers and
    /// body, read to its end.
    async fn ask(
        router: axum::Router,
        uri: &str,
        traceparent: Option<&str>,
    ) -> (StatusCode, axum::http::HeaderMap, Vec<u8>) {
        let mut request = Request::builder().uri(uri);
        if let Some(value) = traceparent {
            request = request.header("traceparent", value);
        }
        let response = router
            .oneshot(request.body(Body::empty()).unwrap())
            .await
            .unwrap();
        let status = response.status();
        let headers = response.headers().clone();
        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        (status, headers, body.to_vec())
    }

    /// Send what `tracer` holds, off the runtime's threads.
    async fn flush(tracer: &Tracer) {
        let tracer = tracer.clone();
        let sent = tokio::task::spawn_blocking(move || tracer.flush(Duration::from_secs(20)))
            .await
            .unwrap();
        assert!(sent, "the collector did not answer in time");
    }

    /// The one request the collector was sent.
    async fn received(rx: std::sync::mpsc::Receiver<Received>) -> Received {
        tokio::task::spawn_blocking(move || {
            let got = rx
                .recv_timeout(Duration::from_secs(20))
                .expect("no spans were sent");
            assert!(
                rx.recv_timeout(Duration::from_millis(300)).is_err(),
                "more than one request"
            );
            got
        })
        .await
        .unwrap()
    }

    /// `received` read as an OTLP/HTTP collector reads it.
    fn decode(received: &Received) -> ExportTraceServiceRequest {
        assert_eq!(received.request_line, "POST /v1/traces HTTP/1.1");
        assert_eq!(received.header("content-type"), Some("application/json"));
        serde_json::from_slice(&received.body).unwrap_or_else(|e| {
            panic!("{e}: {}", String::from_utf8_lossy(&received.body));
        })
    }

    fn spans(request: &ExportTraceServiceRequest) -> Vec<&Span> {
        request
            .resource_spans
            .iter()
            .flat_map(|r| &r.scope_spans)
            .flat_map(|s| &s.spans)
            .collect()
    }

    fn attr<'a>(attributes: &'a [KeyValue], key: &str) -> Option<&'a any_value::Value> {
        attributes
            .iter()
            .find(|kv| kv.key == key)
            .and_then(|kv| kv.value.as_ref())
            .and_then(|v| v.value.as_ref())
    }

    fn text(attributes: &[KeyValue], key: &str) -> String {
        match attr(attributes, key) {
            Some(any_value::Value::StringValue(s)) => s.clone(),
            other => panic!("{key}: {other:?}"),
        }
    }

    fn int(attributes: &[KeyValue], key: &str) -> i64 {
        match attr(attributes, key) {
            Some(any_value::Value::IntValue(i)) => *i,
            other => panic!("{key}: {other:?}"),
        }
    }

    fn unhex(text: &str) -> Vec<u8> {
        (0..text.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&text[i..i + 2], 16).unwrap())
            .collect()
    }

    /// The `/v1/rows` request is a server span in its caller's trace, and the engine's scan a span
    /// under it, as an OTLP collector reads them.
    #[tokio::test]
    async fn a_rows_request_is_a_server_span_with_the_engine_scan_under_it() {
        let dir = tempfile::tempdir().unwrap();
        let path = customers(dir.path());
        let (url, rx) = endpoint(200);
        let tracer = tracer_to(&url);
        let uri = format!(
            "/v1/rows?path={}&filter=city:contains:Lond",
            lakeleto::api::encode_query(&path)
        );
        let (status, _, _) = ask(
            server(dir.path(), Some(&tracer)),
            &uri,
            Some(&format!("00-{TRACE}-{PARENT}-01")),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        flush(&tracer).await;
        let got = received(rx).await;
        let request = decode(&got);

        let resource = request.resource_spans[0].resource.as_ref().unwrap();
        assert_eq!(text(&resource.attributes, "service.name"), "lakeleto");
        let scope = request.resource_spans[0].scope_spans[0]
            .scope
            .as_ref()
            .unwrap();
        assert_eq!(scope.name, "lakeleto");

        let spans = spans(&request);
        assert_eq!(spans.len(), 2, "{spans:#?}");
        let server = spans
            .iter()
            .find(|s| s.kind == SpanKind::Server as i32)
            .unwrap();
        assert_eq!(server.name, "GET /v1/rows");
        assert_eq!(server.trace_id, unhex(TRACE), "the caller's trace");
        assert_eq!(
            server.parent_span_id,
            unhex(PARENT),
            "under the caller's span"
        );
        assert_eq!(server.span_id.len(), 8);
        assert_ne!(server.span_id, unhex(PARENT));
        assert!(server.start_time_unix_nano > 1_600_000_000_000_000_000);
        assert!(server.end_time_unix_nano >= server.start_time_unix_nano);
        assert_eq!(text(&server.attributes, "http.request.method"), "GET");
        assert_eq!(text(&server.attributes, "http.route"), "/v1/rows");
        assert_eq!(int(&server.attributes, "http.response.status_code"), 200);
        assert_ne!(
            server.status.as_ref().map(|s| s.code),
            Some(SpanStatus::Error as i32)
        );

        let scan = spans
            .iter()
            .find(|s| s.kind == SpanKind::Internal as i32)
            .unwrap();
        assert_eq!(scan.name, "engine.scan");
        assert_eq!(scan.trace_id, server.trace_id);
        assert_eq!(scan.parent_span_id, server.span_id, "under the request");
        assert_eq!(text(&scan.attributes, "lakeleto.engine"), "local");
        assert!(scan.start_time_unix_nano >= server.start_time_unix_nano);
        assert!(scan.end_time_unix_nano <= server.end_time_unix_nano);

        // Nothing that names the data: not the file, not where it is, not what was filtered for.
        let body = String::from_utf8_lossy(&got.body);
        for secret in [
            "customers_confidential",
            dir.path().to_str().unwrap(),
            "Lond",
            "city",
            "filter",
            "path=",
        ] {
            assert!(!body.contains(secret), "{secret} in {body}");
        }
    }

    /// An engine's failure is an error span naming its kind, never its message, and a server
    /// error makes the request's span an error too.
    #[tokio::test]
    async fn a_failure_is_an_error_span_naming_its_kind_only() {
        let dir = tempfile::tempdir().unwrap();
        let (url, rx) = endpoint(200);
        let tracer = tracer_to(&url);
        let missing = dir.path().join("payroll_confidential.csv");
        let uri = format!(
            "/v1/rows?path={}",
            lakeleto::api::encode_query(missing.to_str().unwrap())
        );
        let (status, _, _) = ask(server(dir.path(), Some(&tracer)), &uri, None).await;
        assert!(!status.is_success(), "{status}");
        flush(&tracer).await;
        let got = received(rx).await;
        let request = decode(&got);
        let spans = spans(&request);
        let server = spans
            .iter()
            .find(|s| s.kind == SpanKind::Server as i32)
            .unwrap();
        assert!(server.parent_span_id.is_empty(), "a trace of its own");
        assert_eq!(
            int(&server.attributes, "http.response.status_code"),
            i64::from(status.as_u16())
        );
        if status.is_server_error() {
            assert_eq!(
                server.status.as_ref().unwrap().code,
                SpanStatus::Error as i32
            );
        }
        let body = String::from_utf8_lossy(&got.body);
        assert!(!body.contains("payroll_confidential"), "{body}");
    }

    /// A caller that is not recording its trace is not recorded here either.
    #[tokio::test]
    async fn a_caller_not_recording_its_trace_is_not_recorded() {
        let dir = tempfile::tempdir().unwrap();
        let path = customers(dir.path());
        let (url, rx) = endpoint(200);
        let tracer = tracer_to(&url);
        let uri = format!("/v1/rows?path={}", lakeleto::api::encode_query(&path));
        let (status, _, _) = ask(
            server(dir.path(), Some(&tracer)),
            &uri,
            Some(&format!("00-{TRACE}-{PARENT}-00")),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        flush(&tracer).await;
        tokio::task::spawn_blocking(move || nothing_sent(&rx))
            .await
            .unwrap();
    }

    /// A `traceparent` that does not read as W3C's starts a trace of its own rather than joining
    /// a broken one; so do two of them.
    #[tokio::test]
    async fn a_broken_traceparent_starts_a_trace_of_its_own() {
        let dir = tempfile::tempdir().unwrap();
        let (url, rx) = endpoint(200);
        let tracer = tracer_to(&url);
        let given = format!("00-{}-{PARENT}-01", TRACE.to_uppercase());
        ask(
            server(dir.path(), Some(&tracer)),
            "/v1/engines",
            Some(&given),
        )
        .await;
        let router = server(dir.path(), Some(&tracer));
        let twice = Request::builder()
            .uri("/v1/engines")
            .header("traceparent", format!("00-{TRACE}-{PARENT}-01"))
            .header("traceparent", format!("00-{TRACE}-{PARENT}-01"))
            .body(Body::empty())
            .unwrap();
        let response = router.oneshot(twice).await.unwrap();
        to_bytes(response.into_body(), usize::MAX).await.unwrap();
        flush(&tracer).await;
        let request = decode(&received(rx).await);
        let spans = spans(&request);
        assert_eq!(spans.len(), 2);
        for span in spans {
            assert_eq!(span.name, "GET /v1/engines");
            assert!(span.parent_span_id.is_empty(), "{span:?}");
            assert_ne!(span.trace_id, unhex(TRACE));
            assert_eq!(span.trace_id.len(), 16);
            assert_ne!(span.trace_id, vec![0; 16]);
        }
    }

    /// Only `/v1` is traced: the page and the health check are not requests for data.
    #[tokio::test]
    async fn only_the_api_is_traced() {
        let dir = tempfile::tempdir().unwrap();
        let (url, rx) = endpoint(200);
        let tracer = tracer_to(&url);
        for uri in ["/healthz", "/", "/index.html", "/some/page"] {
            ask(server(dir.path(), Some(&tracer)), uri, None).await;
        }
        flush(&tracer).await;
        tokio::task::spawn_blocking(move || nothing_sent(&rx))
            .await
            .unwrap();
    }

    /// A route the router does not have is named by its method alone: the path asked for is the
    /// caller's to choose, and never a span's name.
    #[tokio::test]
    async fn an_unknown_route_is_named_by_its_method_alone() {
        let dir = tempfile::tempdir().unwrap();
        let (url, rx) = endpoint(200);
        let tracer = tracer_to(&url);
        let (status, _, _) = ask(
            server(dir.path(), Some(&tracer)),
            "/v1/customer_secret_lookup",
            None,
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        flush(&tracer).await;
        let got = received(rx).await;
        let request = decode(&got);
        let spans = spans(&request);
        assert_eq!(spans.len(), 1);
        assert_eq!(spans[0].name, "GET");
        assert!(attr(&spans[0].attributes, "http.route").is_none());
        assert!(!String::from_utf8_lossy(&got.body).contains("customer_secret"));
    }

    /// Tracing changes nothing a client sees: the same status, headers, body and length, with a
    /// collector or with none that answers.
    #[tokio::test]
    async fn a_traced_server_answers_exactly_as_an_untraced_one() {
        let dir = tempfile::tempdir().unwrap();
        let path = customers(dir.path());
        let (url, _rx) = endpoint(200);
        let answering = tracer_to(&url);
        // Nothing listens on the discard port: every batch fails to send.
        let unreachable = tracer_to("http://127.0.0.1:9");
        let q = lakeleto::api::encode_query(&path);
        for uri in [
            "/v1/engines".to_string(),
            format!("/v1/schema?path={q}"),
            format!("/v1/rows?path={q}&filter=city:contains:Lond"),
            format!("/v1/preview?path={q}&limit=2"),
        ] {
            let plain = ask(server(dir.path(), None), &uri, None).await;
            for tracer in [&answering, &unreachable] {
                let traced = ask(server(dir.path(), Some(tracer)), &uri, None).await;
                assert_eq!(traced, plain, "{uri}");
            }
        }
        // The length a response is sent with is the untraced one's.
        let length = |router: axum::Router| async move {
            let response = router
                .oneshot(
                    Request::builder()
                        .uri("/v1/engines")
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            response.into_body().size_hint().exact()
        };
        let plain = length(server(dir.path(), None)).await;
        assert!(plain.is_some());
        assert_eq!(length(server(dir.path(), Some(&answering))).await, plain);
        // A collector that is down costs a warning, never a request.
        let unreachable = unreachable.clone();
        tokio::task::spawn_blocking(move || unreachable.flush(Duration::from_secs(20)))
            .await
            .unwrap();
    }

    /// What the sentinel engine was asked, and the context each call came with.
    #[derive(Default)]
    struct Asked {
        calls: Vec<(&'static str, Option<SpanContext>)>,
    }

    /// An engine whose every method answers in a way the trait's default would not, so a
    /// decorator that left one to the default is caught.
    struct Sentinel {
        asked: Arc<Mutex<Asked>>,
    }

    impl Sentinel {
        fn note<T>(&self, ctx: &RequestContext, method: &'static str) -> Result<T> {
            self.asked
                .lock()
                .unwrap()
                .calls
                .push((method, ctx.span().copied()));
            Err(EngineError::Other(format!("{method}: s3://bucket/secret")))
        }

        fn stream(&self, ctx: &RequestContext, method: &'static str) -> Result<RowStream> {
            let _ = self.note::<()>(ctx, method);
            let schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
                method,
                arrow_schema::DataType::Int64,
                false,
            )]));
            Ok(RowStream::new(schema, std::iter::empty()))
        }
    }

    impl Engine for Sentinel {
        fn name(&self) -> &str {
            "sentinel"
        }
        fn capabilities(&self) -> Capabilities {
            Capabilities {
                engine: "sentinel".to_string(),
                formats: vec!["sentinel-format".to_string()],
                sql: true,
                profile: true,
                remote: true,
                scan: true,
                filtered_stats: true,
            }
        }
        fn schema(&self, ctx: &RequestContext, _: &Source) -> Result<TableSchema> {
            self.note(ctx, "schema")
        }
        fn preview(&self, ctx: &RequestContext, _: &Source, _: usize) -> Result<RowBatch> {
            self.note(ctx, "preview")
        }
        fn profile(&self, ctx: &RequestContext, _: &Source, _: usize) -> Result<TableProfile> {
            self.note(ctx, "profile")
        }
        fn profile_with(
            &self,
            ctx: &RequestContext,
            _: &Source,
            _: usize,
            _: ProfileOptions,
        ) -> Result<TableProfile> {
            self.note(ctx, "profile_with")
        }
        fn query(&self, ctx: &RequestContext, _: &str, _: &[NamedSource]) -> Result<RowBatch> {
            self.note(ctx, "query")
        }
        fn query_capped(
            &self,
            ctx: &RequestContext,
            _: &str,
            _: &[NamedSource],
            _: usize,
        ) -> Result<RowBatch> {
            self.note(ctx, "query_capped")
        }
        fn scan(&self, ctx: &RequestContext, _: &Source, _: &ScanSpec) -> Result<ScanResult> {
            self.note(ctx, "scan")
        }
        fn query_stream(
            &self,
            ctx: &RequestContext,
            _: &str,
            _: &[NamedSource],
            _: Option<usize>,
        ) -> Result<RowStream> {
            self.stream(ctx, "query_stream")
        }
        fn query_stream_in_order(
            &self,
            ctx: &RequestContext,
            _: &str,
            _: &[NamedSource],
        ) -> Result<RowStream> {
            self.stream(ctx, "query_stream_in_order")
        }
        fn every_row(&self, ctx: &RequestContext, _: &Source, _: &[String]) -> Result<RowStream> {
            self.stream(ctx, "every_row")
        }
        fn streams_incrementally(&self) -> bool {
            true
        }
        fn files(&self, ctx: &RequestContext, _: &Source) -> Result<TableFiles> {
            self.note(ctx, "files")
        }
        fn metadata(
            &self,
            ctx: &RequestContext,
            _: &Source,
            _: Option<&lakeleto::snapshot::SnapshotRef>,
        ) -> Result<lakeleto::snapshot::TableMetadata> {
            self.note(ctx, "metadata")
        }
        fn file_sums(
            &self,
            ctx: &RequestContext,
            _: &Source,
            _: &[String],
            _: &lakeleto::engine::KnownSums,
        ) -> Result<lakeleto::engine::FileSums> {
            self.note(ctx, "file_sums")
        }
        fn stats(
            &self,
            ctx: &RequestContext,
            _: &Source,
            _: &[FilterSpec],
            _: usize,
        ) -> Result<TableProfile> {
            self.note(ctx, "stats")
        }
    }

    /// Call every method of `engine` under `ctx`; the message each answered with, or the stream's
    /// one column.
    fn call_every_method(engine: &dyn Engine, ctx: &RequestContext) -> Vec<String> {
        let source = Source::with_format("t.csv", lakeleto::source::Format::Csv);
        let said = |r: Result<()>| match r {
            Err(e) => e.to_string(),
            Ok(()) => "ok".to_string(),
        };
        let column = |r: Result<RowStream>| r.unwrap().schema().field(0).name().clone();
        vec![
            engine.name().to_string(),
            engine.capabilities().formats.join(","),
            engine.streams_incrementally().to_string(),
            said(engine.schema(ctx, &source).map(drop)),
            said(engine.preview(ctx, &source, 1).map(drop)),
            said(engine.profile(ctx, &source, 1).map(drop)),
            said(
                engine
                    .profile_with(ctx, &source, 1, ProfileOptions::default())
                    .map(drop),
            ),
            said(engine.query(ctx, "SELECT 1", &[]).map(drop)),
            said(engine.query_capped(ctx, "SELECT 1", &[], 1).map(drop)),
            said(engine.scan(ctx, &source, &ScanSpec::default()).map(drop)),
            column(engine.query_stream(ctx, "SELECT 1", &[], None)),
            column(engine.query_stream_in_order(ctx, "SELECT 1", &[])),
            column(engine.every_row(ctx, &source, &[])),
            said(engine.files(ctx, &source).map(drop)),
            said(engine.metadata(ctx, &source, None).map(drop)),
            said(
                engine
                    .file_sums(ctx, &source, &[], &Default::default())
                    .map(drop),
            ),
            said(engine.stats(ctx, &source, &[], 1).map(drop)),
        ]
    }

    /// The decorator passes every one of the engine's methods on, the defaulted ones too, with
    /// the context of a span of its own under the request's, and records that span; an error's
    /// span names its kind, not its message.
    #[tokio::test]
    async fn every_engine_method_is_passed_on_in_a_span_of_its_own() {
        let (url, rx) = endpoint(200);
        let tracer = tracer_to(&url);
        let asked = Arc::new(Mutex::new(Asked::default()));
        let plain: Arc<dyn Engine> = Arc::new(Sentinel {
            asked: asked.clone(),
        });
        let traced = lakeleto::otel::instrument(EngineRegistry::new(plain.clone()), &tracer)
            .read_engine()
            .clone();
        let request = SpanContext::parse_traceparent(&format!("00-{TRACE}-{PARENT}-01")).unwrap();
        let ctx = RequestContext::detached()
            .with_span(request)
            .with_trace_id("run_01");

        let direct = call_every_method(plain.as_ref(), &ctx);
        let calls = std::mem::take(&mut asked.lock().unwrap().calls);
        assert_eq!(calls.len(), 14);
        assert_eq!(call_every_method(traced.as_ref(), &ctx), direct);
        let through = std::mem::take(&mut asked.lock().unwrap().calls);
        let names = |calls: &[(&str, Option<SpanContext>)]| -> Vec<String> {
            calls.iter().map(|(m, _)| m.to_string()).collect()
        };
        assert_eq!(
            names(&through),
            names(&calls),
            "each method, once, as asked"
        );
        for (method, seen) in &through {
            let seen = seen.unwrap_or_else(|| panic!("{method}: no span"));
            assert_eq!(seen.trace_id, request.trace_id, "{method}");
            assert_ne!(seen.span_id, request.span_id, "{method}: a span of its own");
            assert!(seen.sampled);
        }

        flush(&tracer).await;
        let got = received(rx).await;
        let sent = decode(&got);
        let spans = spans(&sent);
        assert_eq!(spans.len(), 14, "{spans:#?}");
        for span in &spans {
            assert_eq!(span.kind, SpanKind::Internal as i32);
            assert_eq!(span.trace_id, unhex(TRACE));
            assert_eq!(span.parent_span_id, unhex(PARENT));
            assert_eq!(text(&span.attributes, "lakeleto.engine"), "sentinel");
            // The run a plane is answering, which it put in the context.
            assert_eq!(text(&span.attributes, "lakeleto.trace_id"), "run_01");
            assert!(through
                .iter()
                .any(|(_, seen)| seen.unwrap().span_id.to_vec() == span.span_id));
            if !["engine.every_row", "engine.query_stream"].contains(&span.name.as_str()) {
                assert_eq!(span.status.as_ref().unwrap().code, SpanStatus::Error as i32);
                assert_eq!(text(&span.attributes, "error.type"), "Other");
            }
        }
        let mut names: Vec<&str> = spans.iter().map(|s| s.name.as_str()).collect();
        names.sort();
        assert_eq!(
            names,
            [
                "engine.every_row",
                "engine.file_sums",
                "engine.files",
                "engine.metadata",
                "engine.preview",
                "engine.profile",
                "engine.profile",
                "engine.query",
                "engine.query",
                "engine.query_stream",
                "engine.query_stream",
                "engine.scan",
                "engine.schema",
                "engine.stats",
            ]
        );
        assert!(!String::from_utf8_lossy(&got.body).contains("secret"));
    }

    /// A streamed answer's span lasts until the stream is read to its end or dropped.
    #[tokio::test]
    async fn a_stream_span_ends_when_the_stream_does() {
        let (url, rx) = endpoint(200);
        let tracer = tracer_to(&url);
        let asked = Arc::new(Mutex::new(Asked::default()));
        let traced =
            lakeleto::otel::instrument(EngineRegistry::new(Arc::new(Sentinel { asked })), &tracer)
                .read_engine()
                .clone();
        let request = SpanContext::parse_traceparent(&format!("00-{TRACE}-{PARENT}-01")).unwrap();
        let ctx = RequestContext::detached().with_span(request);
        let mut stream = traced.query_stream(&ctx, "SELECT 1", &[], None).unwrap();
        flush(&tracer).await;
        let rx = tokio::task::spawn_blocking(move || {
            nothing_sent(&rx);
            rx
        })
        .await
        .unwrap();
        assert!(stream.next().is_none());
        flush(&tracer).await;
        let request = decode(&received(rx).await);
        assert_eq!(spans(&request)[0].name, "engine.query_stream");
    }

    /// A call outside a traced request, or under one its caller is not recording, records
    /// nothing and is passed on with its context as it was.
    #[tokio::test]
    async fn an_untraced_call_is_passed_on_as_it_was() {
        let (url, rx) = endpoint(200);
        let tracer = tracer_to(&url);
        let asked = Arc::new(Mutex::new(Asked::default()));
        let traced = lakeleto::otel::instrument(
            EngineRegistry::new(Arc::new(Sentinel {
                asked: asked.clone(),
            })),
            &tracer,
        )
        .read_engine()
        .clone();
        let unsampled = SpanContext::parse_traceparent(&format!("00-{TRACE}-{PARENT}-00")).unwrap();
        for ctx in [
            RequestContext::detached(),
            RequestContext::detached().with_span(unsampled),
        ] {
            call_every_method(traced.as_ref(), &ctx);
            for (method, seen) in std::mem::take(&mut asked.lock().unwrap().calls) {
                assert_eq!(seen.as_ref(), ctx.span(), "{method}");
            }
        }
        flush(&tracer).await;
        tokio::task::spawn_blocking(move || nothing_sent(&rx))
            .await
            .unwrap();
    }

    /// A server asked for traces it may not send refuses to start, without repeating the URL.
    #[test]
    fn a_server_with_a_collector_off_the_rule_refuses_to_start() {
        for (url, why) in [
            (
                "http://collector.example.com:4318",
                "plain http only to this machine",
            ),
            ("https://collector.example.com/?key=hunter2", "no query"),
            ("https://ops:hunter2@collector.example.com", "credentials"),
        ] {
            let out = std::process::Command::new(env!("CARGO_BIN_EXE_lakeleto"))
                .args(["serve", "--addr", "127.0.0.1:0", "--otlp-endpoint", url])
                .output()
                .unwrap();
            assert!(!out.status.success(), "{url}");
            let err = String::from_utf8_lossy(&out.stderr);
            assert!(err.contains(why), "{url}: {err}");
            assert!(!err.contains("hunter2"), "{err}");
        }
    }

    /// A server reading through a remote engine carries its trace to the server it asks: the far
    /// server's request is a span in the caller's trace, under the near server's engine call that
    /// asked it. A caller that is not recording is recorded at neither, so the far server was
    /// told so rather than starting a trace of its own.
    #[cfg(feature = "remote")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_remote_engine_carries_the_trace_to_the_server_it_asks() {
        use lakeleto::engine::remote::RemoteEngine;

        let dir = tempfile::tempdir().unwrap();
        let far_home = tempfile::tempdir().unwrap();
        let near_home = tempfile::tempdir().unwrap();
        let path = customers(dir.path());
        let uri = format!("/v1/rows?path={}", lakeleto::api::encode_query(&path));

        let (far_url, far_rx) = endpoint(200);
        let far_tracer = tracer_to(&far_url);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let far = server(far_home.path(), Some(&far_tracer));
        tokio::spawn(async move { axum::serve(listener, far).await.unwrap() });

        let (near_url, near_rx) = endpoint(200);
        let near_tracer = tracer_to(&near_url);
        // Its blocking client may be neither made nor dropped on the runtime's threads: it is
        // made off them, and one reference is leaked so the last is never dropped on them either.
        let remote: Arc<dyn Engine> = tokio::task::spawn_blocking(move || {
            Arc::new(RemoteEngine::new(format!("http://{addr}"), None)) as Arc<dyn Engine>
        })
        .await
        .unwrap();
        std::mem::forget(remote.clone());
        let near = || {
            let engines = lakeleto::otel::instrument(
                EngineRegistry::new(remote.clone()).with_sql(remote.clone()),
                &near_tracer,
            );
            let router = lakeleto::api::router(
                engines,
                1000,
                None,
                None,
                true,
                Arc::new(lakeleto::workspace::LocalStore::at(near_home.path()).unwrap()),
            );
            lakeleto::otel::traced(router, near_tracer.clone())
        };

        let unsampled = format!("00-{TRACE}-{PARENT}-00");
        let (status, _, _) = ask(near(), &uri, Some(&unsampled)).await;
        assert_eq!(status, StatusCode::OK);
        flush(&near_tracer).await;
        flush(&far_tracer).await;
        let (near_rx, far_rx) = tokio::task::spawn_blocking(move || {
            nothing_sent(&near_rx);
            nothing_sent(&far_rx);
            (near_rx, far_rx)
        })
        .await
        .unwrap();

        let (status, _, _) = ask(near(), &uri, Some(&format!("00-{TRACE}-{PARENT}-01"))).await;
        assert_eq!(status, StatusCode::OK);
        flush(&near_tracer).await;
        flush(&far_tracer).await;
        let near_got = received(near_rx).await;
        let far_got = received(far_rx).await;
        let near_request = decode(&near_got);
        let far_request = decode(&far_got);
        let near_spans = spans(&near_request);
        let far_spans = spans(&far_request);

        let near_server = near_spans
            .iter()
            .find(|s| s.kind == SpanKind::Server as i32)
            .unwrap();
        assert_eq!(near_server.trace_id, unhex(TRACE));
        assert_eq!(near_server.parent_span_id, unhex(PARENT));
        let near_scan = near_spans
            .iter()
            .find(|s| s.name == "engine.scan")
            .unwrap_or_else(|| panic!("{near_spans:#?}"));
        assert_eq!(text(&near_scan.attributes, "lakeleto.engine"), "remote");
        assert_eq!(near_scan.parent_span_id, near_server.span_id);

        let far_server = far_spans
            .iter()
            .find(|s| s.kind == SpanKind::Server as i32 && s.name == "GET /v1/rows")
            .unwrap_or_else(|| panic!("{far_spans:#?}"));
        assert_eq!(far_server.trace_id, unhex(TRACE), "one trace across both");
        assert_eq!(
            far_server.parent_span_id, near_scan.span_id,
            "under the engine call that asked it"
        );
        let far_scan = far_spans.iter().find(|s| s.name == "engine.scan").unwrap();
        assert_eq!(text(&far_scan.attributes, "lakeleto.engine"), "local");
        assert_eq!(far_scan.parent_span_id, far_server.span_id);
        // Every request the far server was sent for this one was in the caller's trace.
        for span in &far_spans {
            assert_eq!(span.trace_id, unhex(TRACE), "{span:#?}");
        }
    }
}
