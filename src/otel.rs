//! OpenTelemetry traces from `serve`, sent to a collector over OTLP/HTTP: the `otel` feature.
//!
//! Nothing is sent unless `serve --otlp-endpoint <url>` names a collector. Then each `/v1` request
//! is a server span, and each engine call made for it a child span, so a slow grid window shows
//! where its time went: in the request, in the engine, or in neither (the client).
//!
//! What a span carries is chosen so that a trace can be handed to anyone who runs the collector:
//! the route as the router declares it (`/v1/workspaces/{id}`, never the path asked for), the
//! method, the status, the engine's name, and an error's kind. Never a path, a query string, a
//! filter value, SQL or an error's message, any of which can name a customer's data.
//!
//! A request that carries a W3C `traceparent` continues its caller's trace, and one whose caller
//! is not recording (`sampled` off) is not recorded here either. Any other request starts a trace
//! of its own, and every one is recorded: there is no sampling of our own yet.
//!
//! Spans are sent the OTLP/HTTP way, as JSON, by one thread that batches them, so a collector that
//! is slow or down holds that thread, never a request. Spans that find its queue full are
//! dropped, and counted in a warning. The format is written here rather than by the OpenTelemetry
//! SDK, which would bring its own runtime into a server that has one, for the handful of fields a
//! span needs; the tests read what is sent with the OpenTelemetry project's own types.

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{Receiver, RecvTimeoutError, SyncSender, TrySendError};
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use axum::body::{Body, Bytes, HttpBody};
use axum::extract::{MatchedPath, Request, State};
use axum::middleware::{from_fn_with_state, Next};
use axum::response::Response;
use axum::Router;
use serde_json::{json, Value};

use crate::context::RequestContext;
use crate::engine::registry::EngineRegistry;
use crate::engine::{
    Capabilities, Engine, FilterSpec, NamedSource, Peer, PeerExport, PeerLimits, ProfileOptions,
    RowBatch, RowStream, ScanResult, ScanSpec, TableFiles, TableProfile, TableSchema,
};
use crate::error::{EngineError, Result};
use crate::source::Source;
use crate::trace::SpanContext;

/// The path OTLP/HTTP takes traces at, under a collector's base URL.
const TRACES_PATH: &str = "/v1/traces";

/// How many finished spans may wait to be sent. A server answering faster than its collector
/// takes spans drops the ones past this, rather than holding them in memory.
const SPANS_WAITING: usize = 2048;

/// The most spans one request to the collector carries.
const BATCH: usize = 512;

/// How long a span waits for others to fill a batch before it is sent anyway.
const BATCH_EVERY: Duration = Duration::from_secs(5);

/// How long a collector has to accept a connection, and to answer a batch.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const SEND_TIMEOUT: Duration = Duration::from_secs(10);

/// How often a collector that keeps failing is warned about.
const WARN_EVERY: Duration = Duration::from_secs(60);

/// The instrumentation scope, and the service, every span is reported under.
const SCOPE: &str = "lakeleto";

/// A collector traces may be sent to, from `--otlp-endpoint`: its base URL (`http://host:4318`),
/// to which [`TRACES_PATH`] is added, or that URL itself. `https` anywhere, plain `http` only to
/// this machine, as lineage events are held to; no credentials, query or fragment, since a URL is
/// argv and a collector takes none of them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Endpoint {
    url: String,
    /// Plain http to this machine: no proxy is ever in the way.
    loopback: bool,
}

impl Endpoint {
    /// `url`, held to the rule; `Err` says why not, without repeating the URL.
    pub fn parse(url: &str) -> std::result::Result<Endpoint, String> {
        let url = url.trim();
        let Some((scheme, rest)) = url.split_once("://") else {
            return Err("not an http(s) URL".to_string());
        };
        if rest.contains(['?', '#']) {
            return Err(
                "a collector's URL takes no query or fragment: name its base, as \
                 http://localhost:4318"
                    .to_string(),
            );
        }
        let (authority, path) = match rest.find('/') {
            Some(at) => rest.split_at(at),
            None => (rest, ""),
        };
        if authority.contains('@') {
            return Err("credentials do not go in a URL, which is argv".to_string());
        }
        let host = match authority.strip_prefix('[') {
            Some(v6) => v6.split(']').next().unwrap_or_default(),
            None => authority.split(':').next().unwrap_or_default(),
        };
        if host.is_empty() {
            return Err("it names no host".to_string());
        }
        let loopback = host.eq_ignore_ascii_case("localhost")
            || host
                .parse::<std::net::IpAddr>()
                .is_ok_and(|ip| ip.is_loopback());
        let scheme = scheme.to_ascii_lowercase();
        match scheme.as_str() {
            "https" => {}
            "http" if loopback => {}
            "http" => {
                return Err(
                    "plain http only to this machine (localhost, 127.0.0.1, ::1): use https"
                        .to_string(),
                )
            }
            _ => return Err("not an http(s) URL".to_string()),
        }
        let path = path.trim_end_matches('/');
        let path = if path.ends_with(TRACES_PATH) {
            path.to_string()
        } else {
            format!("{path}{TRACES_PATH}")
        };
        let url = format!("{scheme}://{authority}{path}");
        // A port past 65535, say, is refused here, not at the first batch sent.
        reqwest::Url::parse(&url).map_err(|_| "not a valid URL".to_string())?;
        Ok(Endpoint { url, loopback })
    }

    /// The URL spans are posted to.
    pub fn url(&self) -> &str {
        &self.url
    }
}

/// Where this server's spans go: a handle on the thread that sends them. Cheap to clone; the
/// thread ends, sending what it holds, once the last handle is gone.
#[derive(Clone)]
pub struct Tracer {
    shared: Arc<Shared>,
}

struct Shared {
    queue: SyncSender<Message>,
    /// Spans dropped because the queue was full, not yet warned about.
    dropped: AtomicU64,
}

enum Message {
    Span(Box<Finished>),
    /// Send what is held now, and say so on the channel.
    Flush(std::sync::mpsc::Sender<()>),
}

impl Tracer {
    /// Start the thread that sends spans to `to`.
    pub fn start(to: Endpoint) -> Result<Tracer> {
        let (queue, spans) = std::sync::mpsc::sync_channel(SPANS_WAITING);
        let shared = Arc::new(Shared {
            queue,
            dropped: AtomicU64::new(0),
        });
        let watched = Arc::downgrade(&shared);
        std::thread::Builder::new()
            .name("lakeleto-otlp".to_string())
            .spawn(move || Exporter::new(to, watched).run(spans))
            .map_err(|e| EngineError::Other(format!("start the trace sender: {e}")))?;
        Ok(Tracer { shared })
    }

    /// A span named `name` beginning now, under `parent` when there is one, else at the root of a
    /// new trace. `None` when ids could not be drawn, which records nothing rather than failing
    /// what it would have recorded.
    fn begin(&self, name: String, kind: Kind, parent: Option<&SpanContext>) -> Option<ActiveSpan> {
        let mut ids = [0u8; 24];
        getrandom::fill(&mut ids).ok()?;
        let mut trace_id: [u8; 16] = ids[..16].try_into().ok()?;
        let mut span_id: [u8; 8] = ids[16..].try_into().ok()?;
        // All zeros is the one id W3C forbids; one in 2^64 draws.
        span_id[7] |= u8::from(span_id == [0; 8]);
        let parent_span_id = match parent {
            Some(parent) => {
                trace_id = parent.trace_id;
                Some(parent.span_id)
            }
            None => {
                trace_id[15] |= u8::from(trace_id == [0; 16]);
                None
            }
        };
        Some(ActiveSpan {
            tracer: self.clone(),
            started: Instant::now(),
            span: Finished {
                context: SpanContext {
                    trace_id,
                    span_id,
                    sampled: true,
                },
                parent_span_id,
                name,
                kind,
                start_unix_nanos: unix_nanos(SystemTime::now()),
                end_unix_nanos: 0,
                attributes: Vec::new(),
                error: false,
            },
        })
    }

    /// Hand `span` to the sender, or count it dropped when the queue is full.
    fn send(&self, span: Finished) {
        match self.shared.queue.try_send(Message::Span(Box::new(span))) {
            Ok(()) => {}
            Err(TrySendError::Full(_)) => {
                self.shared.dropped.fetch_add(1, Ordering::Relaxed);
            }
            Err(TrySendError::Disconnected(_)) => {}
        }
    }

    /// Send every span finished so far, waiting at most `wait` for the collector to take them:
    /// for a server that is stopping, and for tests. `false` when the wait ran out first.
    pub fn flush(&self, wait: Duration) -> bool {
        let deadline = Instant::now() + wait;
        let (done, sent) = std::sync::mpsc::channel();
        let mut message = Message::Flush(done);
        loop {
            match self.shared.queue.try_send(message) {
                Ok(()) => break,
                Err(TrySendError::Full(back)) if Instant::now() < deadline => {
                    message = back;
                    std::thread::sleep(Duration::from_millis(10));
                }
                Err(_) => return false,
            }
        }
        sent.recv_timeout(deadline.saturating_duration_since(Instant::now()))
            .is_ok()
    }
}

/// A span's kind, as OTLP numbers it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    Internal = 1,
    Server = 2,
}

/// An attribute's value.
#[derive(Clone, Debug)]
enum AttrValue {
    Str(String),
    Int(i64),
}

/// A span as it is sent.
struct Finished {
    context: SpanContext,
    parent_span_id: Option<[u8; 8]>,
    name: String,
    kind: Kind,
    start_unix_nanos: u64,
    end_unix_nanos: u64,
    attributes: Vec<(&'static str, AttrValue)>,
    /// The span's status is ERROR.
    error: bool,
}

/// A span being recorded. It ends, and is handed to the sender, when it is dropped.
struct ActiveSpan {
    tracer: Tracer,
    started: Instant,
    span: Finished,
}

impl ActiveSpan {
    fn context(&self) -> SpanContext {
        self.span.context
    }

    /// Set attribute `key`, once: a key set again takes the later value, as OTLP holds each key
    /// once.
    fn set(&mut self, key: &'static str, value: AttrValue) {
        self.span.attributes.retain(|(k, _)| *k != key);
        self.span.attributes.push((key, value));
    }

    /// Mark the span failed, naming the kind of failure in `error.type`.
    fn fail(&mut self, kind: &str) {
        self.span.error = true;
        self.set("error.type", AttrValue::Str(kind.to_string()));
    }
}

impl Drop for ActiveSpan {
    fn drop(&mut self) {
        let elapsed = u64::try_from(self.started.elapsed().as_nanos()).unwrap_or(u64::MAX);
        let mut span = Finished {
            context: self.span.context,
            parent_span_id: self.span.parent_span_id,
            name: std::mem::take(&mut self.span.name),
            kind: self.span.kind,
            start_unix_nanos: self.span.start_unix_nanos,
            end_unix_nanos: 0,
            attributes: std::mem::take(&mut self.span.attributes),
            error: self.span.error,
        };
        span.end_unix_nanos = span.start_unix_nanos.saturating_add(elapsed);
        self.tracer.send(span);
    }
}

fn unix_nanos(at: SystemTime) -> u64 {
    at.duration_since(UNIX_EPOCH)
        .map(|d| u64::try_from(d.as_nanos()).unwrap_or(u64::MAX))
        .unwrap_or(0)
}

/// The thread's side: batches spans and posts them.
struct Exporter {
    to: Endpoint,
    shared: std::sync::Weak<Shared>,
    client: Option<reqwest::blocking::Client>,
    warner: Warner,
    batch: Vec<Finished>,
    dropped: u64,
}

impl Exporter {
    fn new(to: Endpoint, shared: std::sync::Weak<Shared>) -> Exporter {
        let mut warner = Warner::default();
        let client = match client(&to) {
            Ok(client) => Some(client),
            Err(e) => {
                warner.warn(&format!(
                    "no span can be sent: its client did not start: {e}"
                ));
                None
            }
        };
        Exporter {
            to,
            shared,
            client,
            warner,
            batch: Vec::with_capacity(BATCH),
            dropped: 0,
        }
    }

    fn run(mut self, spans: Receiver<Message>) {
        let mut due = Instant::now() + BATCH_EVERY;
        loop {
            match spans.recv_timeout(due.saturating_duration_since(Instant::now())) {
                Ok(Message::Span(span)) => {
                    self.batch.push(*span);
                    if self.batch.len() >= BATCH {
                        self.send();
                        due = Instant::now() + BATCH_EVERY;
                    }
                }
                Ok(Message::Flush(done)) => {
                    self.send();
                    let _ = done.send(());
                    due = Instant::now() + BATCH_EVERY;
                }
                Err(RecvTimeoutError::Timeout) => {
                    self.send();
                    due = Instant::now() + BATCH_EVERY;
                }
                Err(RecvTimeoutError::Disconnected) => {
                    self.send();
                    return;
                }
            }
        }
    }

    /// Post the batch, and warn about it or about dropped spans when a warning is due.
    fn send(&mut self) {
        if let Some(shared) = self.shared.upgrade() {
            self.dropped += shared.dropped.swap(0, Ordering::Relaxed);
        }
        if self.dropped > 0 && self.warner.due() {
            let dropped = std::mem::take(&mut self.dropped);
            self.warner.warn(&format!(
                "{dropped} span(s) dropped: more than {SPANS_WAITING} waited to be sent to {}",
                self.to.url()
            ));
        }
        if self.batch.is_empty() {
            return;
        }
        let batch = std::mem::take(&mut self.batch);
        let Some(client) = &self.client else {
            return;
        };
        let body = encode(&batch).to_string();
        let outcome = match client
            .post(self.to.url())
            .header(reqwest::header::CONTENT_TYPE, "application/json")
            .body(body)
            .send()
        {
            Ok(response) if response.status().is_success() => Ok(()),
            Ok(response) if response.status().is_redirection() => Err(format!(
                "HTTP {}: a redirect is not followed",
                response.status().as_u16()
            )),
            Ok(response) => Err(format!("HTTP {}", response.status().as_u16())),
            Err(e) => Err(e.without_url().to_string()),
        };
        if let Err(why) = outcome {
            self.warner.warn(&format!(
                "{} span(s) not sent to {}: {why}",
                batch.len(),
                self.to.url()
            ));
        }
        self.batch = batch;
        self.batch.clear();
    }
}

/// Where `localhost` is: this machine's loopback addresses, whatever a hosts file or resolver
/// says. Plain http is allowed to it because it is this machine.
const LOCALHOST: [SocketAddr; 2] = [
    SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
    SocketAddr::new(IpAddr::V6(Ipv6Addr::LOCALHOST), 0),
];

/// The client spans are posted with. No redirect is followed: it could take them where the URL
/// rule would not. A proxy the environment names applies to the network, never to this machine,
/// and `localhost` is only ever this machine ([`LOCALHOST`]).
fn client(to: &Endpoint) -> std::result::Result<reqwest::blocking::Client, String> {
    let mut builder = reqwest::blocking::Client::builder()
        .connect_timeout(CONNECT_TIMEOUT)
        .timeout(SEND_TIMEOUT)
        .redirect(reqwest::redirect::Policy::none())
        .resolve_to_addrs("localhost", &LOCALHOST)
        .user_agent(concat!("lakeleto/", env!("CARGO_PKG_VERSION")));
    if to.loopback {
        builder = builder.no_proxy();
    }
    builder.build().map_err(|e| e.to_string())
}

/// Warnings on stderr, at most one every [`WARN_EVERY`], so a collector that is down says so
/// without filling the log; the ones held back are counted in the next.
#[derive(Default)]
struct Warner {
    last: Option<Instant>,
    held: u64,
}

impl Warner {
    fn due(&self) -> bool {
        self.last.is_none_or(|at| at.elapsed() >= WARN_EVERY)
    }

    fn warn(&mut self, message: &str) {
        if !self.due() {
            self.held += 1;
            return;
        }
        let held = std::mem::take(&mut self.held);
        if held > 0 {
            eprintln!("lakeleto: otlp: {message} ({held} more warning(s) held back)");
        } else {
            eprintln!("lakeleto: otlp: {message}");
        }
        self.last = Some(Instant::now());
    }
}

/// `spans` as an OTLP/HTTP JSON request: ids in hex, 64-bit integers as strings, enums as numbers,
/// as the protocol's JSON encoding has them.
fn encode(spans: &[Finished]) -> Value {
    let version = env!("CARGO_PKG_VERSION");
    let spans: Vec<Value> = spans.iter().map(encode_span).collect();
    json!({
        "resourceSpans": [{
            "resource": {"attributes": [
                attribute("service.name", &AttrValue::Str(SCOPE.to_string())),
                attribute("service.version", &AttrValue::Str(version.to_string())),
            ]},
            "scopeSpans": [{
                "scope": {"name": SCOPE, "version": version},
                "spans": spans,
            }],
        }]
    })
}

fn encode_span(span: &Finished) -> Value {
    let mut out = json!({
        "traceId": span.context.trace_id_hex(),
        "spanId": span.context.span_id_hex(),
        "name": span.name,
        "kind": span.kind as i32,
        "startTimeUnixNano": span.start_unix_nanos.to_string(),
        "endTimeUnixNano": span.end_unix_nanos.to_string(),
        "attributes": span
            .attributes
            .iter()
            .map(|(key, value)| attribute(key, value))
            .collect::<Vec<_>>(),
    });
    if let Some(parent) = span.parent_span_id {
        out["parentSpanId"] = Value::String(crate::trace::hex(&parent));
    }
    if span.error {
        // STATUS_CODE_ERROR. The message is left out: it could name what was read.
        out["status"] = json!({"code": 2});
    }
    out
}

fn attribute(key: &str, value: &AttrValue) -> Value {
    let value = match value {
        AttrValue::Str(s) => json!({"stringValue": s}),
        AttrValue::Int(i) => json!({"intValue": i.to_string()}),
    };
    json!({"key": key, "value": value})
}

tokio::task_local! {
    /// The span the request this task answers is in, while the request is traced.
    static CURRENT: SpanContext;
}

/// The span of the request being answered on this task, if it is traced. A handler reads it
/// before it hands work to a blocking thread, which has no task to read it from, and carries it
/// in the [`RequestContext`] it hands over.
pub fn current() -> Option<SpanContext> {
    CURRENT.try_with(|span| *span).ok()
}

/// `router`, with a span for each `/v1` request it answers, sent by `tracer`. It goes on the
/// outside of every other layer, so a refusal is traced with the rest.
pub fn traced(router: Router, tracer: Tracer) -> Router {
    router.layer(from_fn_with_state(tracer, trace_request))
}

/// `engines`, each recording a span for every call made under a traced request.
pub fn instrument(engines: EngineRegistry, tracer: &Tracer) -> EngineRegistry {
    engines.map(|engine| {
        Arc::new(Traced {
            inner: engine,
            tracer: tracer.clone(),
        }) as Arc<dyn Engine>
    })
}

/// The middleware: a server span for a `/v1` request, ended when its response body has been
/// sent or dropped, so a streamed answer is timed to its end.
async fn trace_request(State(tracer): State<Tracer>, request: Request, next: Next) -> Response {
    let path = request.uri().path();
    if !(path == "/v1" || path.starts_with("/v1/")) {
        return next.run(request).await;
    }
    // More than one `traceparent` is a broken one, which W3C says to ignore.
    let mut given = request.headers().get_all("traceparent").iter();
    let parent = match (given.next(), given.next()) {
        (Some(value), None) => value.to_str().ok().and_then(SpanContext::parse_traceparent),
        _ => None,
    };
    if let Some(parent) = parent.filter(|p| !p.sampled) {
        // The caller is not recording this trace: neither is this server, nor the servers it
        // asks, which are passed the same decision.
        return CURRENT.scope(parent, next.run(request)).await;
    }
    let method = method_name(request.method());
    let route = request
        .extensions()
        .get::<MatchedPath>()
        .map(|matched| matched.as_str().to_string());
    let name = match &route {
        Some(route) => format!("{method} {route}"),
        None => method.to_string(),
    };
    let Some(mut span) = tracer.begin(name, Kind::Server, parent.as_ref()) else {
        return next.run(request).await;
    };
    span.set("http.request.method", AttrValue::Str(method.to_string()));
    if let Some(route) = route {
        span.set("http.route", AttrValue::Str(route));
    }
    let response = CURRENT.scope(span.context(), next.run(request)).await;
    let status = response.status();
    span.set(
        "http.response.status_code",
        AttrValue::Int(i64::from(status.as_u16())),
    );
    if status.is_server_error() {
        span.fail(status.as_str());
    }
    let (parts, body) = response.into_parts();
    Response::from_parts(
        parts,
        Body::new(Ending {
            body,
            span: Some(span),
        }),
    )
}

/// A method as OpenTelemetry names it: one of HTTP's own, or `_OTHER`, so a client cannot put
/// what it likes into a span's name.
fn method_name(method: &axum::http::Method) -> &'static str {
    use axum::http::Method;
    match *method {
        Method::GET => "GET",
        Method::HEAD => "HEAD",
        Method::POST => "POST",
        Method::PUT => "PUT",
        Method::DELETE => "DELETE",
        Method::PATCH => "PATCH",
        Method::OPTIONS => "OPTIONS",
        Method::CONNECT => "CONNECT",
        Method::TRACE => "TRACE",
        _ => "_OTHER",
    }
}

/// A response body that ends its request's span when it ends: when its last frame is read, when
/// it fails, or when it is dropped unread. Its size is the body's own, so a response keeps its
/// `Content-Length`.
struct Ending {
    body: Body,
    span: Option<ActiveSpan>,
}

impl HttpBody for Ending {
    type Data = Bytes;
    type Error = axum::Error;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<std::result::Result<http_body::Frame<Bytes>, axum::Error>>> {
        let this = self.get_mut();
        let polled = Pin::new(&mut this.body).poll_frame(cx);
        match &polled {
            Poll::Ready(None) => {
                this.span.take();
            }
            Poll::Ready(Some(Err(_))) => {
                if let Some(mut span) = this.span.take() {
                    span.fail("body");
                }
            }
            _ => {}
        }
        polled
    }

    fn is_end_stream(&self) -> bool {
        self.body.is_end_stream()
    }

    fn size_hint(&self) -> http_body::SizeHint {
        self.body.size_hint()
    }
}

/// An engine that records a span for each call made under a traced request, and hands the call,
/// with the span as its context's, to the engine it wraps.
struct Traced {
    inner: Arc<dyn Engine>,
    tracer: Tracer,
}

impl Traced {
    /// Run `call` on the wrapped engine in a span named `engine.<method>`, under the request's.
    /// A call outside a traced request, or under one not being recorded, is passed straight on.
    fn run<T>(
        &self,
        ctx: &RequestContext,
        method: &'static str,
        call: impl FnOnce(&RequestContext) -> Result<T>,
    ) -> Result<T> {
        let Some(mut span) = self.start(ctx, method) else {
            return call(ctx);
        };
        let ctx = ctx.clone().with_span(span.context());
        let result = call(&ctx);
        if let Err(e) = &result {
            span.fail(error_kind(e));
        }
        result
    }

    fn start(&self, ctx: &RequestContext, method: &'static str) -> Option<ActiveSpan> {
        let parent = ctx.span().filter(|p| p.sampled)?;
        let mut span =
            self.tracer
                .begin(format!("engine.{method}"), Kind::Internal, Some(parent))?;
        span.set(
            "lakeleto.engine",
            AttrValue::Str(self.inner.name().to_string()),
        );
        // The context's own trace id, which a hosted plane sets to the run it is answering, so a
        // span can be found from the run and the run from the span. A server sets none.
        if let Some(id) = ctx.trace_id() {
            span.set("lakeleto.trace_id", AttrValue::Str(id.to_string()));
        }
        Some(span)
    }

    /// [`Traced::run`] for a call that answers with a stream: its span lasts until the stream is
    /// read to its end or dropped, so it times the reading too.
    fn stream(
        &self,
        ctx: &RequestContext,
        method: &'static str,
        call: impl FnOnce(&RequestContext) -> Result<RowStream>,
    ) -> Result<RowStream> {
        let Some(mut span) = self.start(ctx, method) else {
            return call(ctx);
        };
        let ctx = ctx.clone().with_span(span.context());
        match call(&ctx) {
            Ok(stream) => {
                let schema = stream.schema().clone();
                Ok(RowStream::new(
                    schema,
                    SpanningStream {
                        stream,
                        span: Some(span),
                    },
                ))
            }
            Err(e) => {
                span.fail(error_kind(&e));
                Err(e)
            }
        }
    }
}

/// A stream that ends its span when it ends.
struct SpanningStream {
    stream: RowStream,
    span: Option<ActiveSpan>,
}

impl Iterator for SpanningStream {
    type Item = Result<arrow_array::RecordBatch>;

    fn next(&mut self) -> Option<Self::Item> {
        let next = self.stream.next();
        match &next {
            None => {
                self.span.take();
            }
            Some(Err(e)) => {
                if let Some(mut span) = self.span.take() {
                    span.fail(error_kind(e));
                }
            }
            Some(Ok(_)) => {}
        }
        next
    }
}

/// The kind of an engine's error, for `error.type`: its variant, never its message.
fn error_kind(e: &EngineError) -> &'static str {
    match e {
        EngineError::Io(_) => "Io",
        EngineError::UnsupportedFormat { .. } => "UnsupportedFormat",
        EngineError::UnsupportedOperation { .. } => "UnsupportedOperation",
        EngineError::Arrow(_) => "Arrow",
        EngineError::Parquet(_) => "Parquet",
        EngineError::Query(_) => "Query",
        EngineError::Remote(_) => "Remote",
        EngineError::Forbidden(_) => "Forbidden",
        EngineError::TooLarge(_) => "TooLarge",
        EngineError::Conflict(_) => "Conflict",
        EngineError::Cancelled(_) => "Cancelled",
        EngineError::Other(_) => "Other",
    }
}

// Every method is passed on by name, the defaulted ones too: a decorator that left one to the
// trait's default would answer it differently from the engine it wraps.
impl Engine for Traced {
    fn name(&self) -> &str {
        self.inner.name()
    }

    fn capabilities(&self) -> Capabilities {
        self.inner.capabilities()
    }

    fn schema(&self, ctx: &RequestContext, source: &Source) -> Result<TableSchema> {
        self.run(ctx, "schema", |ctx| self.inner.schema(ctx, source))
    }

    fn preview(&self, ctx: &RequestContext, source: &Source, limit: usize) -> Result<RowBatch> {
        self.run(ctx, "preview", |ctx| self.inner.preview(ctx, source, limit))
    }

    fn profile(
        &self,
        ctx: &RequestContext,
        source: &Source,
        scan_limit: usize,
    ) -> Result<TableProfile> {
        self.run(ctx, "profile", |ctx| {
            self.inner.profile(ctx, source, scan_limit)
        })
    }

    fn profile_with(
        &self,
        ctx: &RequestContext,
        source: &Source,
        scan_limit: usize,
        with: ProfileOptions,
    ) -> Result<TableProfile> {
        self.run(ctx, "profile", |ctx| {
            self.inner.profile_with(ctx, source, scan_limit, with)
        })
    }

    fn query(&self, ctx: &RequestContext, sql: &str, tables: &[NamedSource]) -> Result<RowBatch> {
        self.run(ctx, "query", |ctx| self.inner.query(ctx, sql, tables))
    }

    fn query_capped(
        &self,
        ctx: &RequestContext,
        sql: &str,
        tables: &[NamedSource],
        cap: usize,
    ) -> Result<RowBatch> {
        self.run(ctx, "query", |ctx| {
            self.inner.query_capped(ctx, sql, tables, cap)
        })
    }

    fn scan(&self, ctx: &RequestContext, source: &Source, spec: &ScanSpec) -> Result<ScanResult> {
        self.run(ctx, "scan", |ctx| self.inner.scan(ctx, source, spec))
    }

    fn query_stream(
        &self,
        ctx: &RequestContext,
        sql: &str,
        tables: &[NamedSource],
        cap: Option<usize>,
    ) -> Result<RowStream> {
        self.stream(ctx, "query_stream", |ctx| {
            self.inner.query_stream(ctx, sql, tables, cap)
        })
    }

    fn query_stream_in_order(
        &self,
        ctx: &RequestContext,
        sql: &str,
        tables: &[NamedSource],
    ) -> Result<RowStream> {
        self.stream(ctx, "query_stream", |ctx| {
            self.inner.query_stream_in_order(ctx, sql, tables)
        })
    }

    fn every_row(
        &self,
        ctx: &RequestContext,
        source: &Source,
        only: &[String],
    ) -> Result<RowStream> {
        self.stream(ctx, "every_row", |ctx| {
            self.inner.every_row(ctx, source, only)
        })
    }

    fn streams_incrementally(&self) -> bool {
        self.inner.streams_incrementally()
    }

    fn files(&self, ctx: &RequestContext, source: &Source) -> Result<TableFiles> {
        self.run(ctx, "files", |ctx| self.inner.files(ctx, source))
    }

    fn metadata(
        &self,
        ctx: &RequestContext,
        source: &Source,
        at: Option<&crate::snapshot::SnapshotRef>,
    ) -> Result<crate::snapshot::TableMetadata> {
        self.run(ctx, "metadata", |ctx| self.inner.metadata(ctx, source, at))
    }

    fn file_sums(
        &self,
        ctx: &RequestContext,
        source: &Source,
        only: &[String],
        known: &crate::engine::KnownSums,
    ) -> Result<crate::engine::FileSums> {
        self.run(ctx, "file_sums", |ctx| {
            self.inner.file_sums(ctx, source, only, known)
        })
    }

    fn stats(
        &self,
        ctx: &RequestContext,
        source: &Source,
        filters: &[FilterSpec],
        scan_limit: usize,
    ) -> Result<TableProfile> {
        self.run(ctx, "stats", |ctx| {
            self.inner.stats(ctx, source, filters, scan_limit)
        })
    }

    /// This wrapper, when the engine it wraps has a peer: a call to the peer is an engine call
    /// like the others, and recorded as one.
    fn peer(&self) -> Option<&dyn Peer> {
        self.inner.peer().map(|_| self as &dyn Peer)
    }
}

impl Traced {
    /// The peer of the engine this wraps. Reached only through [`Traced::peer`], which is `Some`
    /// only when the engine has one.
    fn inner_peer(&self) -> Result<&dyn Peer> {
        self.inner
            .peer()
            .ok_or_else(|| EngineError::UnsupportedOperation {
                engine: self.inner.name().to_string(),
                op: "read through a peer".to_string(),
                hint: "this engine reads here".to_string(),
            })
    }
}

impl Peer for Traced {
    fn export(
        &self,
        ctx: &RequestContext,
        source: &Source,
        view: &ScanSpec,
        fmt: &str,
        max_bytes: usize,
    ) -> Result<PeerExport> {
        self.run(ctx, "export", |ctx| {
            self.inner_peer()?.export(ctx, source, view, fmt, max_bytes)
        })
    }

    fn export_head(
        &self,
        ctx: &RequestContext,
        source: &Source,
        view: &ScanSpec,
        fmt: &str,
        max_bytes: usize,
    ) -> Result<PeerExport> {
        self.run(ctx, "export_head", |ctx| {
            self.inner_peer()?
                .export_head(ctx, source, view, fmt, max_bytes)
        })
    }

    fn export_limits(&self, ctx: &RequestContext) -> PeerLimits {
        // Infallible, as the engine's `capabilities` is, which is passed on untraced too.
        match self.inner.peer() {
            Some(peer) => peer.export_limits(ctx),
            None => PeerLimits {
                max_rows: None,
                max_bytes: 0,
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_endpoint_is_a_collector_base_or_its_traces_url() {
        for (given, url) in [
            ("http://localhost:4318", "http://localhost:4318/v1/traces"),
            ("http://127.0.0.1:4318/", "http://127.0.0.1:4318/v1/traces"),
            ("http://[::1]:4318", "http://[::1]:4318/v1/traces"),
            (
                "https://otel.example.com/v1/traces",
                "https://otel.example.com/v1/traces",
            ),
            (
                "https://otel.example.com/tenant/a/",
                "https://otel.example.com/tenant/a/v1/traces",
            ),
            (
                "HTTPS://otel.example.com",
                "https://otel.example.com/v1/traces",
            ),
        ] {
            assert_eq!(Endpoint::parse(given).unwrap().url(), url, "{given}");
        }
        assert!(Endpoint::parse("http://localhost:4318").unwrap().loopback);
        assert!(
            !Endpoint::parse("https://otel.example.com")
                .unwrap()
                .loopback
        );
    }

    #[test]
    fn an_endpoint_that_breaks_the_rule_is_refused_without_repeating_it() {
        for (given, why) in [
            ("otel.example.com:4318", "not an http(s) URL"),
            ("ftp://otel.example.com", "not an http(s) URL"),
            (
                "http://otel.example.com:4318",
                "plain http only to this machine",
            ),
            ("https://user:secret@otel.example.com", "credentials"),
            ("https://otel.example.com/?token=secret", "no query"),
            ("https://otel.example.com/#secret", "no query"),
            ("https:///v1/traces", "no host"),
            ("http://localhost:70000", "not a valid URL"),
        ] {
            let refused = Endpoint::parse(given).unwrap_err();
            assert!(refused.contains(why), "{given}: {refused}");
            assert!(!refused.contains("secret"), "{refused}");
        }
    }

    #[test]
    fn every_engine_error_has_a_kind_without_its_message() {
        let secret = "s3://bucket/customers.parquet".to_string();
        for e in [
            EngineError::Io(std::io::Error::other(secret.clone())),
            EngineError::Query(secret.clone()),
            EngineError::Remote(secret.clone()),
            EngineError::Other(secret.clone()),
        ] {
            assert!(!error_kind(&e).contains("bucket"));
        }
    }

    #[test]
    fn a_span_is_encoded_as_otlp_json_has_it() {
        let span = Finished {
            context: SpanContext {
                trace_id: [0xab; 16],
                span_id: [0xcd; 8],
                sampled: true,
            },
            parent_span_id: Some([0xef; 8]),
            name: "GET /v1/rows".to_string(),
            kind: Kind::Server,
            start_unix_nanos: 1_700_000_000_000_000_000,
            end_unix_nanos: 1_700_000_000_000_000_500,
            attributes: vec![
                ("http.route", AttrValue::Str("/v1/rows".to_string())),
                ("http.response.status_code", AttrValue::Int(500)),
            ],
            error: true,
        };
        let body = encode(&[span]);
        let span = &body["resourceSpans"][0]["scopeSpans"][0]["spans"][0];
        assert_eq!(span["traceId"], "ab".repeat(16));
        assert_eq!(span["spanId"], "cd".repeat(8));
        assert_eq!(span["parentSpanId"], "ef".repeat(8));
        assert_eq!(span["kind"], 2);
        assert_eq!(span["startTimeUnixNano"], "1700000000000000000");
        assert_eq!(span["attributes"][1]["value"]["intValue"], "500");
        assert_eq!(span["status"]["code"], 2);
    }
}
