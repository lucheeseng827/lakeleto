//! `POST /v1/mcp`: the MCP tools `lakeleto mcp` serves on stdio, on MCP's streamable HTTP
//! transport, under the server's token.
//!
//! Each POST carries one JSON-RPC message, read by [`crate::mcp::read`] as the stdio loop reads a
//! line, and a request is answered in the response's body as `application/json`. This server
//! opens no SSE stream: a `GET` is answered 405, which is how the transport says a server has
//! none. A notification or a response is accepted with 202 and no body.
//!
//! A session is only a name for cancelling calls. `initialize` is answered with an `Mcp-Session-Id`
//! no client can guess, and a `notifications/cancelled` sent with it stops the call its
//! `requestId` names among the calls sent with it: request ids repeat across clients, so one
//! sent without a session has no call to find, and does nothing. Only an id this server named is
//! taken: any other is answered `404`, as the transport answers a session the server does not
//! know, so its client begins a new one, and no client can pick a name another might also pick.
//! The server keeps the last [`SESSIONS_KEPT`] it named, for a day each since its last use, and
//! any with a call still open, so that call can be cancelled. A call is taken in a session only
//! while the session is kept, so every call taken in one can be cancelled: one whose session is
//! forgotten as it arrives is answered `404`, and not run.
//! Requests with no session are taken, as before. A cancelled call is answered at once with a
//! `cancelled` refusal, since the transport answers every request, and its engine is told to
//! stop. A call also stops at its deadline, or when its client hangs up.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use axum::body::Bytes;
use axum::extract::State;
use axum::http::{header, HeaderMap, HeaderValue, StatusCode, Uri};
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde_json::Value;
use tokio::sync::{oneshot, OwnedSemaphorePermit, Semaphore};

use super::{admit_within, AppState, QUERIES_AT_ONCE, QUERY_WAIT};
use crate::context::CancelToken;
use crate::mcp::{read, still_running, success, Message, Tools, GRACE, HTTP_PROTOCOL_VERSIONS};

/// MCP tool calls one server runs at once; one more is answered `busy`, for the agent to try
/// again. A place is held by the call's work, so a call answered at its deadline, or cancelled,
/// keeps its place until its engine returns.
pub(super) const CALLS_AT_ONCE: usize = 8;

/// The header a client names its protocol revision in, after `initialize`.
const PROTOCOL_VERSION_HEADER: &str = "mcp-protocol-version";

/// The header naming a client's session: sent with the answer to `initialize`, and by the client
/// on each request after it.
const SESSION_HEADER: &str = "mcp-session-id";

/// The longest `Mcp-Session-Id` read. This server names a session in 32 characters.
const SESSION_MAX: usize = 128;

/// The sessions a server keeps: past this many, naming a new one forgets the one longest unused.
const SESSIONS_KEPT: usize = 1024;

/// How long a session is kept unused.
const SESSION_IDLE: Duration = Duration::from_secs(24 * 60 * 60);

/// The MCP tool calls a server runs: their places, and the calls a client may cancel.
pub(super) struct Calls {
    /// At most [`CALLS_AT_ONCE`], held as queries are.
    places: Arc<Semaphore>,
    /// The calls sent in a session whose request is still open, by session and request `id` (as
    /// JSON text, as `lakeleto mcp` keys its calls). Each holds a place, so there are never more
    /// of them than places.
    open: Mutex<HashMap<(String, String), Open>>,
    /// The next call's number, so a call's entry is taken out by that call and no later one.
    next: AtomicU64,
    /// The sessions this server named, each with when it was last used.
    sessions: Mutex<HashMap<String, Instant>>,
}

/// A call a client may cancel.
struct Open {
    seq: u64,
    cancel: CancelToken,
    /// Wakes the call's request, which answers at once.
    cancelled: oneshot::Sender<()>,
}

impl Calls {
    /// `places` calls at once, none of them running.
    pub(super) fn new(places: usize) -> Self {
        Calls {
            places: Arc::new(Semaphore::new(places)),
            open: Mutex::new(HashMap::new()),
            next: AtomicU64::new(0),
            sessions: Mutex::new(HashMap::new()),
        }
    }

    /// A new session, named with 128 bits from the operating system's random source, in hex, and
    /// kept. `None` if the source fails, and the session goes unnamed: its calls can't be
    /// cancelled, as before.
    fn begin(&self) -> Option<HeaderValue> {
        let mut bytes = [0u8; 16];
        getrandom::fill(&mut bytes).ok()?;
        let id: String = bytes.iter().map(|b| format!("{b:02x}")).collect();
        let named = HeaderValue::from_str(&id).ok()?;
        let mut sessions = self.sessions.lock().unwrap_or_else(PoisonError::into_inner);
        // Read under the lock, so a session's last use is the latest of its requests.
        let now = Instant::now();
        if sessions.len() >= SESSIONS_KEPT {
            // A session with a call still open is kept, so that call can still be cancelled.
            // There are at most [`CALLS_AT_ONCE`] of them, far fewer than are kept.
            let busy = self.busy();
            sessions
                .retain(|id, used| busy.contains(id) || now.duration_since(*used) < SESSION_IDLE);
            if sessions.len() >= SESSIONS_KEPT {
                let unused = sessions
                    .iter()
                    .filter(|(id, _)| !busy.contains(*id))
                    .min_by_key(|(_, used)| **used)
                    .map(|(id, _)| id.clone());
                if let Some(unused) = unused {
                    sessions.remove(&unused);
                }
            }
        }
        sessions.insert(id, now);
        Some(named)
    }

    /// The sessions with a call still open. Taken while `sessions` is held: nothing takes
    /// `sessions` while it holds `open`.
    fn busy(&self) -> HashSet<String> {
        let open = self.open.lock().unwrap_or_else(PoisonError::into_inner);
        open.keys().map(|(session, _)| session.clone()).collect()
    }

    /// Whether `session` is one this server named and still keeps; it is used now, if so.
    fn known(&self, session: &str) -> bool {
        let mut sessions = self.sessions.lock().unwrap_or_else(PoisonError::into_inner);
        let now = Instant::now();
        match sessions.get_mut(session) {
            Some(used) if now.duration_since(*used) < SESSION_IDLE => {
                *used = now;
                true
            }
            Some(_) => {
                sessions.remove(session);
                false
            }
            None => false,
        }
    }

    /// Whether `session` is one this server still keeps, without using it.
    fn kept(&self, session: &str) -> bool {
        let sessions = self.sessions.lock().unwrap_or_else(PoisonError::into_inner);
        sessions.contains_key(session)
    }

    /// A place for a call, if one is free now.
    fn place(&self) -> Option<OwnedSemaphorePermit> {
        self.places.clone().try_acquire_owned().ok()
    }

    /// Take the call `key` in `session` as one its client may cancel, until the returned entry is
    /// dropped: `cancel` is set and the receiver woken when it is. Not taken while a call of that
    /// `id` is still open in the session, as `lakeleto mcp` refuses one, nor once the session is
    /// forgotten, which can happen after its request was let in.
    fn open(self: &Arc<Self>, session: String, key: String, cancel: CancelToken) -> Opened {
        // `sessions` is held until the call is taken, as `begin` holds it while it reads the calls
        // open: a session is never forgotten between being found here and its call being taken.
        let sessions = self.sessions.lock().unwrap_or_else(PoisonError::into_inner);
        if !sessions.contains_key(&session) {
            return Opened::Forgotten;
        }
        let mut open = self.open.lock().unwrap_or_else(PoisonError::into_inner);
        let key = (session, key);
        if open.contains_key(&key) {
            return Opened::Running;
        }
        let seq = self.next.fetch_add(1, Ordering::Relaxed);
        let (cancelled, woken) = oneshot::channel();
        open.insert(
            key.clone(),
            Open {
                seq,
                cancel,
                cancelled,
            },
        );
        let entry = Entry {
            calls: self.clone(),
            key,
            seq,
        };
        Opened::Taken(entry, woken)
    }

    /// `notifications/cancelled` for the call `key` names in `session`. Its entry goes now, so
    /// its `id` can name a new call at once; a call already answered, or never sent, is no call.
    fn cancel(&self, session: &str, key: &str) {
        let mut open = self.open.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(call) = open.remove(&(session.to_string(), key.to_string())) {
            call.cancel.cancel();
            let _ = call.cancelled.send(());
        }
    }
}

/// A call's place among those a client may cancel, given up when its request ends.
struct Entry {
    calls: Arc<Calls>,
    key: (String, String),
    seq: u64,
}

impl Drop for Entry {
    fn drop(&mut self) {
        let mut open = self
            .calls
            .open
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        // A cancelled call's entry went when it was cancelled, and its `id` may name a newer call.
        if open.get(&self.key).is_some_and(|call| call.seq == self.seq) {
            open.remove(&self.key);
        }
    }
}

/// What [`Calls::open`] made of a call.
enum Opened {
    /// Taken: its client may cancel it until the entry is dropped.
    Taken(Entry, oneshot::Receiver<()>),
    /// Not taken: a call of its `id` is still open in its session.
    Running,
    /// Not taken: its session was forgotten after its request was let in.
    Forgotten,
}

/// The tools `POST /v1/mcp` answers with: those of `lakeleto mcp` with its default limits,
/// reading through `engines` under `root`.
pub(super) fn tools(
    engines: crate::engine::registry::EngineRegistry,
    root: Option<std::path::PathBuf>,
    default_scan: usize,
) -> Arc<Tools> {
    Arc::new(Tools::new(
        engines,
        root,
        crate::mcp::Limits::defaults(default_scan),
    ))
}

/// `POST /v1/mcp`: one JSON-RPC message, answered.
pub(super) async fn answer(
    State(st): State<AppState>,
    uri: Uri,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    if !origin_allowed(&headers, &uri, st.loopback) {
        return refuse(
            StatusCode::FORBIDDEN,
            "a request from a web page is taken only from this server's own origin and, on a \
             loopback bind, by a loopback name (localhost, 127.0.0.1, [::1])",
        );
    }
    if let Some(asked) = headers.get(PROTOCOL_VERSION_HEADER) {
        let spoken = asked
            .to_str()
            .is_ok_and(|asked| HTTP_PROTOCOL_VERSIONS.contains(&asked));
        if !spoken {
            return refuse(
                StatusCode::BAD_REQUEST,
                &format!(
                    "this server speaks MCP-Protocol-Version {}",
                    HTTP_PROTOCOL_VERSIONS.join(", ")
                ),
            );
        }
    }
    if !is_json(&headers) {
        return refuse(
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            "send one JSON-RPC message as `Content-Type: application/json`",
        );
    }
    let Ok(text) = std::str::from_utf8(&body) else {
        return refuse(StatusCode::BAD_REQUEST, "the message is not UTF-8");
    };
    let Ok(session) = session(&headers) else {
        return refuse(
            StatusCode::BAD_REQUEST,
            &format!("an `Mcp-Session-Id` is 1 to {SESSION_MAX} visible ASCII characters"),
        );
    };
    if session.as_deref().is_some_and(|id| !st.mcp_calls.known(id)) {
        return forgotten();
    }
    match read(&st.mcp, text, HTTP_PROTOCOL_VERSIONS) {
        Message::Nothing => StatusCode::ACCEPTED.into_response(),
        Message::Cancel(request) => {
            // Without a session, a request id could name another client's call.
            if let Some(session) = session {
                st.mcp_calls.cancel(&session, &request.to_string());
            }
            StatusCode::ACCEPTED.into_response()
        }
        Message::Reply(reply) => reply_with(reply),
        Message::Initialized(reply) => {
            let begun = reply.get("result").is_some();
            let mut response = reply_with(reply);
            if let Some(id) = begun.then(|| st.mcp_calls.begin()).flatten() {
                response.headers_mut().insert(SESSION_HEADER, id);
            }
            response
        }
        Message::Call { id, name, args } => {
            match call(&st, session, id, name, args, QUERY_WAIT).await {
                Some(reply) => Json(reply).into_response(),
                None => forgotten(),
            }
        }
    }
}

/// `404` for a request sent in a session this server doesn't keep, which is how the transport
/// tells its client to begin another.
fn forgotten() -> Response {
    refuse(
        StatusCode::NOT_FOUND,
        "this server has no such session (it names its own, and forgets one a day unused or when \
         it restarts): send `initialize` again, with no `Mcp-Session-Id`",
    )
}

/// `reply` as the transport sends it: `200`, or `400` for a message that couldn't be read as a
/// request, which has no `id` to answer, its JSON-RPC error in the body.
fn reply_with(reply: Value) -> Response {
    let unanswerable = reply["id"].is_null() && reply.get("error").is_some();
    let status = if unanswerable {
        StatusCode::BAD_REQUEST
    } else {
        StatusCode::OK
    };
    (status, Json(reply)).into_response()
}

/// The session a request was sent in, if it names one; `Err` if it names one badly. The
/// transport's ids are visible ASCII; this server takes up to [`SESSION_MAX`] of them.
fn session(headers: &HeaderMap) -> Result<Option<String>, ()> {
    let Some(named) = headers.get(SESSION_HEADER) else {
        return Ok(None);
    };
    let bytes = named.as_bytes();
    if bytes.is_empty() || bytes.len() > SESSION_MAX || !bytes.iter().all(|b| b.is_ascii_graphic())
    {
        return Err(());
    }
    Ok(named.to_str().ok().map(str::to_string))
}

/// Run tool call `name` off the request threads, within the call's deadline, and return its
/// response. A `query` waits up to `query_wait` for one of the server's query places. A call
/// sent in `session` is answered `cancelled` as soon as its client cancels it, from the moment
/// it has a place. `None`, and the call not run, if `session` is forgotten before its call is
/// taken, whether or not a place is free: a call no cancel could reach is not taken, and one
/// that couldn't be taken anyway is answered so its client begins again, not `busy`.
async fn call(
    st: &AppState,
    session: Option<String>,
    id: Value,
    name: String,
    args: Value,
    query_wait: std::time::Duration,
) -> Option<Value> {
    let tools = st.mcp.clone();
    let Some(place) = st.mcp_calls.place() else {
        if session.as_deref().is_some_and(|s| !st.mcp_calls.kept(s)) {
            return None;
        }
        return Some(success(id, tools.busy(CALLS_AT_ONCE)));
    };
    let cancel = CancelToken::new();
    let (_entry, woken) = match session {
        Some(session) => match st.mcp_calls.open(session, id.to_string(), cancel.clone()) {
            Opened::Taken(entry, woken) => (Some(entry), Some(woken)),
            Opened::Running => return Some(still_running(id)),
            Opened::Forgotten => return None,
        },
        None => (None, None),
    };
    let cancelled = async move {
        if let Some(woken) = woken {
            if woken.await.is_ok() {
                return;
            }
        }
        std::future::pending::<()>().await
    };
    tokio::pin!(cancelled);
    // A query takes one of the server's query places too, as `POST /v1/query` does, so an agent
    // can't run more SQL at once than the web app may. A checksum reads whole tables by SQL.
    let query_place = if matches!(name.as_str(), "query" | "checksum") {
        tokio::select! {
            admitted = admit_within(&st.queries, query_wait) => match admitted {
                Some(place) => Some(place),
                None => return Some(success(id, tools.queries_busy(QUERIES_AT_ONCE, query_wait))),
            },
            () = &mut cancelled => return Some(success(id, tools.cancelled())),
        }
    } else {
        None
    };
    let timeout = tools.timeout();
    let ctx = st.ctx().with_timeout(timeout).with_cancel(cancel.clone());
    // When the client hangs up, this future is dropped, and the call is told to stop: there is
    // nowhere to send its result.
    let _stop = StopOnDrop(cancel.clone());
    let work = {
        let tools = tools.clone();
        tokio::task::spawn_blocking(move || {
            let _places = (place, query_place);
            tools.call(&name, &args, &ctx)
        })
    };
    let result = tokio::select! {
        done = tokio::time::timeout(timeout + GRACE, work) => match done {
            Ok(Ok(result)) => result,
            // The engine panicked; the panic's message went to stderr.
            Ok(Err(_)) => tools.crashed(),
            // An engine that doesn't check its context: answered now, its result dropped later.
            Err(_) => {
                cancel.cancel();
                tools.overdue()
            }
        },
        // Cancelled: its engine was told to stop, and keeps its place until it returns.
        () = &mut cancelled => tools.cancelled(),
    };
    Some(success(id, result))
}

/// Cancels its token when dropped.
struct StopOnDrop(CancelToken);

impl Drop for StopOnDrop {
    fn drop(&mut self) {
        self.0.cancel();
    }
}

/// Whether a request from a web page may be answered: the transport's guard against a page
/// reaching a server through DNS rebinding. A request not from a browser has no `Origin`, and is
/// answered. One with an `Origin` is answered only from this server's own origin, as its `Host`
/// names it, and on a loopback bind only by a loopback name: a page whose name was rebound to
/// 127.0.0.1 sends its own name as both, so `Origin` matching `Host` alone would not stop it. Off
/// loopback, the server's token is what stops it.
fn origin_allowed(headers: &HeaderMap, uri: &Uri, loopback: bool) -> bool {
    let Some(origin) = headers.get(header::ORIGIN) else {
        return true;
    };
    // HTTP/2 carries the host in the request's authority rather than a `Host` header.
    let host = headers
        .get(header::HOST)
        .and_then(|host| host.to_str().ok())
        .or_else(|| uri.authority().map(|authority| authority.as_str()));
    let named = origin.to_str().ok().and_then(|o| {
        o.strip_prefix("http://")
            .or_else(|| o.strip_prefix("https://"))
    });
    match (named, host) {
        (Some(named), Some(host)) if named.eq_ignore_ascii_case(host) => {
            !loopback || loopback_name(host)
        }
        _ => false,
    }
}

/// Whether `host`, a `Host` header's `name[:port]`, names this machine's loopback interface.
fn loopback_name(host: &str) -> bool {
    let name = super::hosts::name_of(host);
    name.eq_ignore_ascii_case("localhost")
        || name
            .parse::<std::net::IpAddr>()
            .is_ok_and(|ip| ip.is_loopback())
}

/// Whether the body is declared `application/json`, parameters aside.
fn is_json(headers: &HeaderMap) -> bool {
    headers
        .get(header::CONTENT_TYPE)
        .and_then(|kind| kind.to_str().ok())
        .and_then(|kind| kind.split(';').next())
        .is_some_and(|kind| kind.trim().eq_ignore_ascii_case("application/json"))
}

/// An HTTP refusal of a message this transport can't take, its body a JSON-RPC error with no
/// `id`, as the transport's errors are.
fn refuse(status: StatusCode, message: &str) -> Response {
    (status, Json(crate::mcp::unanswerable(message))).into_response()
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    use serde_json::json;

    use super::*;
    use crate::api::{StreamLimits, DIFFS_AT_ONCE, LINEAGES_AT_ONCE, STREAMS_AT_ONCE};
    use crate::engine::registry::EngineRegistry;
    use crate::mcp::Limits;

    /// A server with `calls` MCP places and `queries` query places, whose calls may run for
    /// `timeout`.
    fn state(home: &std::path::Path, calls: usize, queries: usize, timeout: Duration) -> AppState {
        let engines = EngineRegistry::local();
        let limits = Limits {
            timeout,
            ..Limits::defaults(10)
        };
        AppState {
            engines: engines.clone(),
            default_scan: 10,
            token: None,
            root: None,
            loopback: true,
            hosts: None,
            store: Arc::new(crate::workspace::LocalStore::at(home).unwrap()),
            write_dir: None,
            #[cfg(feature = "catalog")]
            catalogs: crate::catalog::Catalogs::configured(),
            lineage: None,
            lineage_from: None,
            lineages: Arc::new(tokio::sync::Semaphore::new(LINEAGES_AT_ONCE)),
            diffs: Arc::new(tokio::sync::Semaphore::new(DIFFS_AT_ONCE)),
            queries: Arc::new(tokio::sync::Semaphore::new(queries)),
            streams: Arc::new(tokio::sync::Semaphore::new(STREAMS_AT_ONCE)),
            mcp: Arc::new(Tools::new(engines, None, limits)),
            mcp_calls: Arc::new(Calls::new(calls)),
            streaming: StreamLimits::default(),
        }
    }

    /// A `tools/call` answer's refusal kind, when it is one.
    fn refusal(reply: &Value) -> Option<String> {
        let result = &reply["result"];
        if result["isError"] != json!(true) {
            return None;
        }
        let text: Value =
            serde_json::from_str(result["content"][0]["text"].as_str().unwrap()).unwrap();
        text["error"].as_str().map(str::to_string)
    }

    #[tokio::test]
    async fn a_call_with_no_place_is_busy() {
        let home = tempfile::tempdir().unwrap();
        let st = state(home.path(), 0, 1, Duration::from_secs(5));
        let reply = call(&st, None, json!(1), "list".into(), json!({}), QUERY_WAIT)
            .await
            .unwrap();
        assert_eq!(reply["id"], json!(1));
        assert_eq!(refusal(&reply).as_deref(), Some("busy"), "{reply}");
    }

    #[tokio::test]
    async fn a_query_with_no_query_place_is_busy_and_gives_its_call_place_back() {
        let home = tempfile::tempdir().unwrap();
        let st = state(home.path(), 1, 0, Duration::from_secs(5));
        let reply = call(
            &st,
            None,
            json!(2),
            "query".into(),
            json!({ "sql": "SELECT 1" }),
            Duration::from_millis(50),
        )
        .await
        .unwrap();
        assert_eq!(refusal(&reply).as_deref(), Some("busy"), "{reply}");
        assert!(reply.to_string().contains("queries"), "{reply}");
        assert_eq!(st.mcp_calls.places.available_permits(), 1);
    }

    #[tokio::test]
    async fn a_call_past_its_deadline_is_answered_then_and_keeps_its_place_until_it_ends() {
        let home = tempfile::tempdir().unwrap();
        let st = state(home.path(), 1, 1, Duration::from_secs(1));
        let start = Instant::now();
        // An engine that never looks at its deadline: sleeps 3 s on a 1 s deadline.
        let reply = call(
            &st,
            None,
            json!(3),
            "test_sleep".into(),
            json!({ "ms": 3_000 }),
            QUERY_WAIT,
        )
        .await
        .unwrap();
        let waited = start.elapsed();
        assert_eq!(refusal(&reply).as_deref(), Some("deadline"), "{reply}");
        // `serve` has no `--timeout` to point at.
        assert!(!reply.to_string().contains("--timeout"), "{reply}");
        assert!(
            waited >= Duration::from_secs(1) + GRACE && waited < Duration::from_millis(2_900),
            "answered after {waited:?}"
        );
        // Its thread still runs, and still holds the place.
        assert_eq!(st.mcp_calls.places.available_permits(), 0);
        let busy = call(&st, None, json!(4), "list".into(), json!({}), QUERY_WAIT)
            .await
            .unwrap();
        assert_eq!(refusal(&busy).as_deref(), Some("busy"));
        // It gives the place back when its thread ends, a second or so on: waited for, within
        // bounds, rather than looked for once.
        let since = std::time::Instant::now();
        while st.mcp_calls.places.available_permits() == 0
            && since.elapsed() < Duration::from_secs(5)
        {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert_eq!(st.mcp_calls.places.available_permits(), 1);
    }

    /// A client that hangs up drops its request's future: the call is told to stop, and its place
    /// comes back long before the call would have ended.
    #[tokio::test]
    async fn a_call_whose_client_hangs_up_is_stopped_and_gives_its_place_back() {
        let home = tempfile::tempdir().unwrap();
        let st = state(home.path(), 1, 1, Duration::from_secs(30));
        let request = {
            let st = st.clone();
            tokio::spawn(async move {
                let args = json!({ "ms": 20_000, "watch": true });
                call(&st, None, json!(5), "test_sleep".into(), args, QUERY_WAIT)
                    .await
                    .unwrap()
            })
        };
        let start = Instant::now();
        while st.mcp_calls.places.available_permits() != 0 {
            assert!(
                start.elapsed() < Duration::from_secs(5),
                "the call never started"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        request.abort();
        let hung_up = Instant::now();
        while st.mcp_calls.places.available_permits() != 1 {
            assert!(
                hung_up.elapsed() < Duration::from_secs(2),
                "the place is still held {:?} after the client hung up",
                hung_up.elapsed()
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    #[test]
    fn loopback_names() {
        for host in [
            "localhost",
            "LOCALHOST:8080",
            "127.0.0.1:1",
            "127.8.0.1",
            "[::1]:8080",
            "[::1]",
        ] {
            assert!(loopback_name(host), "{host}");
        }
        for host in [
            "evil.example",
            "evil.example:8080",
            "10.0.0.1:80",
            "[::2]:8080",
            "localhost.evil.example",
            "",
        ] {
            assert!(!loopback_name(host), "{host}");
        }
    }

    #[test]
    fn off_loopback_a_page_of_this_server_is_answered_by_its_own_name() {
        let uri: Uri = "/v1/mcp".parse().unwrap();
        let mut headers = HeaderMap::new();
        headers.insert(header::HOST, "lake.example:8080".parse().unwrap());
        headers.insert(header::ORIGIN, "https://lake.example:8080".parse().unwrap());
        assert!(origin_allowed(&headers, &uri, false));
        assert!(!origin_allowed(&headers, &uri, true));
        headers.insert(header::ORIGIN, "https://other.example".parse().unwrap());
        assert!(!origin_allowed(&headers, &uri, false));
        // HTTP/2: the host is the request's authority.
        let h2: Uri = "http://lake.example:8080/v1/mcp".parse().unwrap();
        let mut headers = HeaderMap::new();
        headers.insert(header::ORIGIN, "https://lake.example:8080".parse().unwrap());
        assert!(origin_allowed(&headers, &h2, false));
        assert!(!origin_allowed(&headers, &uri, false));
    }

    // ---- cancellation, by session ---------------------------------------------------------

    /// `msg` posted to `POST /v1/mcp`, in `session` when one is given: the answer's status,
    /// headers and JSON body (`null` when it has none).
    async fn post(
        st: &AppState,
        session: Option<&str>,
        msg: Value,
    ) -> (StatusCode, HeaderMap, Value) {
        let mut headers = HeaderMap::new();
        headers.insert(header::CONTENT_TYPE, "application/json".parse().unwrap());
        if let Some(session) = session {
            headers.insert("mcp-session-id", session.parse().unwrap());
        }
        let uri = Uri::from_static("/v1/mcp");
        let response = answer(
            State(st.clone()),
            uri,
            headers,
            Bytes::from(msg.to_string()),
        )
        .await;
        let (status, headers) = (response.status(), response.headers().clone());
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let json = serde_json::from_slice(&body).unwrap_or(Value::Null);
        (status, headers, json)
    }

    /// `msg` posted on a task of its own, so the test can cancel it meanwhile.
    fn spawn_post(
        st: &AppState,
        session: Option<&str>,
        msg: Value,
    ) -> tokio::task::JoinHandle<(StatusCode, HeaderMap, Value)> {
        let (st, session) = (st.clone(), session.map(str::to_string));
        tokio::spawn(async move { post(&st, session.as_deref(), msg).await })
    }

    /// A session the server names, as it names one for `initialize`.
    fn named(st: &AppState) -> String {
        let id = st.mcp_calls.begin().expect("a session");
        id.to_str().unwrap().to_string()
    }

    /// A `tools/call` of the test tool that sleeps `ms`, looking at its context as it does when
    /// `watch` is set.
    fn sleep(id: u64, ms: u64, watch: bool) -> Value {
        json!({
            "jsonrpc": "2.0", "id": id, "method": "tools/call",
            "params": { "name": "test_sleep", "arguments": { "ms": ms, "watch": watch } }
        })
    }

    /// `notifications/cancelled` for the request `id`.
    fn cancel(id: u64) -> Value {
        json!({
            "jsonrpc": "2.0", "method": "notifications/cancelled",
            "params": { "requestId": id, "reason": "the user pressed stop" }
        })
    }

    /// The call places free now.
    fn free(st: &AppState) -> usize {
        st.mcp_calls.places.available_permits()
    }

    /// Wait until `free` places are free, for at most `within`.
    async fn until_free(st: &AppState, free_now: usize, within: Duration) {
        let start = Instant::now();
        while free(st) != free_now {
            assert!(
                start.elapsed() < within,
                "{} places free, not {free_now}, after {within:?}",
                free(st)
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    /// The answer of a spawned request, which must come within `within`.
    async fn answered(
        request: tokio::task::JoinHandle<(StatusCode, HeaderMap, Value)>,
        within: Duration,
    ) -> (StatusCode, Value) {
        let (status, _, body) = tokio::time::timeout(within, request)
            .await
            .unwrap_or_else(|_| panic!("not answered within {within:?}"))
            .unwrap();
        (status, body)
    }

    #[tokio::test]
    async fn initialize_names_a_new_session_each_time() {
        let home = tempfile::tempdir().unwrap();
        let st = state(home.path(), 1, 1, Duration::from_secs(5));
        let init = json!({
            "jsonrpc": "2.0", "id": 1, "method": "initialize",
            "params": { "protocolVersion": "2025-06-18", "capabilities": {} }
        });
        let mut named = Vec::new();
        for _ in 0..2 {
            let (status, headers, body) = post(&st, None, init.clone()).await;
            assert_eq!(status, StatusCode::OK, "{body}");
            let session = headers
                .get("mcp-session-id")
                .expect("an Mcp-Session-Id")
                .to_str()
                .unwrap()
                .to_string();
            assert_eq!(session.len(), 32, "{session}");
            assert!(session.bytes().all(|b| b.is_ascii_hexdigit()), "{session}");
            named.push(session);
        }
        assert_ne!(named[0], named[1]);
        // Only `initialize` begins one.
        let (_, headers, _) = post(
            &st,
            Some(&named[0]),
            json!({ "jsonrpc": "2.0", "id": 2, "method": "ping" }),
        )
        .await;
        assert!(headers.get("mcp-session-id").is_none());
    }

    #[tokio::test]
    async fn a_cancelled_call_is_answered_cancelled_at_once_and_its_engine_stops() {
        let home = tempfile::tempdir().unwrap();
        let st = state(home.path(), 1, 1, Duration::from_secs(30));
        let s = named(&st);
        let request = spawn_post(&st, Some(&s), sleep(7, 8_000, true));
        until_free(&st, 0, Duration::from_secs(5)).await;
        let (status, _, body) = post(&st, Some(&s), cancel(7)).await;
        assert_eq!(status, StatusCode::ACCEPTED, "{body}");
        let (status, body) = answered(request, Duration::from_secs(2)).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["id"], json!(7), "{body}");
        assert_eq!(refusal(&body).as_deref(), Some("cancelled"), "{body}");
        until_free(&st, 1, Duration::from_secs(2)).await;
    }

    /// An engine that never looks at its context: the call is answered when it is cancelled, and
    /// its place stays held until its thread ends, as at a deadline.
    #[tokio::test]
    async fn a_cancel_answers_at_once_when_the_engine_does_not_look() {
        let home = tempfile::tempdir().unwrap();
        let st = state(home.path(), 1, 1, Duration::from_secs(30));
        let s = named(&st);
        let request = spawn_post(&st, Some(&s), sleep(2, 2_500, false));
        until_free(&st, 0, Duration::from_secs(5)).await;
        let start = Instant::now();
        post(&st, Some(&s), cancel(2)).await;
        let (_, body) = answered(request, Duration::from_secs(1)).await;
        assert_eq!(refusal(&body).as_deref(), Some("cancelled"), "{body}");
        assert_eq!(free(&st), 0, "the thread still runs");
        until_free(&st, 1, Duration::from_secs(4)).await;
        assert!(
            start.elapsed() >= Duration::from_millis(1_500),
            "{:?}",
            start.elapsed()
        );
    }

    /// Request ids repeat across clients: a cancellation finds only a call of its own session.
    #[tokio::test]
    async fn a_cancel_finds_a_call_of_its_own_session_only() {
        let home = tempfile::tempdir().unwrap();
        let st = state(home.path(), 1, 1, Duration::from_secs(30));
        let (a, b) = (named(&st), named(&st));
        let request = spawn_post(&st, Some(&a), sleep(1, 8_000, true));
        until_free(&st, 0, Duration::from_secs(5)).await;
        assert_eq!(post(&st, Some(&b), cancel(1)).await.0, StatusCode::ACCEPTED);
        assert_eq!(post(&st, None, cancel(1)).await.0, StatusCode::ACCEPTED);
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert!(
            !request.is_finished(),
            "another session's cancel stopped it"
        );
        assert_eq!(free(&st), 0);
        post(&st, Some(&a), cancel(1)).await;
        let (_, body) = answered(request, Duration::from_secs(2)).await;
        assert_eq!(refusal(&body).as_deref(), Some("cancelled"), "{body}");
    }

    /// A `query` or a `checksum` waiting for one of the server's query places is cancelled too.
    /// Called directly, as a build without `sql` has neither tool to post.
    #[tokio::test]
    async fn a_cancel_stops_a_query_waiting_for_its_place() {
        for name in ["query", "checksum"] {
            let home = tempfile::tempdir().unwrap();
            let st = state(home.path(), 1, 0, Duration::from_secs(30));
            let s = named(&st);
            let request = {
                let (st, s) = (st.clone(), s.clone());
                tokio::spawn(async move {
                    let args = json!({ "sql": "SELECT 1", "path": "none.csv" });
                    let wait = Duration::from_secs(20);
                    call(&st, Some(s), json!(3), name.into(), args, wait)
                        .await
                        .unwrap()
                })
            };
            until_free(&st, 0, Duration::from_secs(5)).await;
            post(&st, Some(&s), cancel(3)).await;
            let reply = tokio::time::timeout(Duration::from_secs(1), request)
                .await
                .expect("answered at once")
                .unwrap();
            assert_eq!(
                refusal(&reply).as_deref(),
                Some("cancelled"),
                "{name}: {reply}"
            );
            until_free(&st, 1, Duration::from_secs(1)).await;
        }
    }

    /// A cancelled call's entry goes when it is cancelled: its `id` names a new call at once, and
    /// the old call's end doesn't take the new one's entry with it.
    #[test]
    fn a_cancelled_calls_end_leaves_a_new_call_of_its_id() {
        let calls = Arc::new(Calls::new(2));
        let s = calls.begin().unwrap().to_str().unwrap().to_string();
        let Opened::Taken(old, mut old_woken) =
            calls.open(s.clone(), "4".into(), CancelToken::new())
        else {
            panic!("a call");
        };
        assert!(matches!(
            calls.open(s.clone(), "4".into(), CancelToken::new()),
            Opened::Running
        ));
        calls.cancel(&s, "4");
        assert!(old_woken.try_recv().is_ok());
        let new_cancel = CancelToken::new();
        let Opened::Taken(_new, mut new_woken) =
            calls.open(s.clone(), "4".into(), new_cancel.clone())
        else {
            panic!("a call");
        };
        drop(old);
        calls.cancel(&s, "4");
        assert!(
            new_woken.try_recv().is_ok(),
            "the new call's entry went with the old call"
        );
        assert!(new_cancel.is_cancelled());
    }

    /// In one session an `id` names one running call: a second is refused, and the `id` is free
    /// again once its call is cancelled.
    #[tokio::test]
    async fn an_id_running_in_a_session_is_refused_until_its_call_ends() {
        let home = tempfile::tempdir().unwrap();
        let st = state(home.path(), 3, 1, Duration::from_secs(30));
        let (s, t) = (named(&st), named(&st));
        let first = spawn_post(&st, Some(&s), sleep(4, 8_000, true));
        until_free(&st, 2, Duration::from_secs(5)).await;
        let (status, _, again) = post(&st, Some(&s), sleep(4, 10, true)).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(again["error"]["code"], json!(-32600), "{again}");
        assert_eq!(free(&st), 2, "the refused call gave its place back");
        // Another session's call by the same id is its own.
        let other = spawn_post(&st, Some(&t), sleep(4, 8_000, true));
        until_free(&st, 1, Duration::from_secs(5)).await;
        post(&st, Some(&s), cancel(4)).await;
        answered(first, Duration::from_secs(2)).await;
        let (_, _, reused) = post(&st, Some(&s), sleep(4, 10, true)).await;
        assert_eq!(reused["result"]["isError"], json!(false), "{reused}");
        assert!(
            !other.is_finished(),
            "session t's call ended with session s's"
        );
        post(&st, Some(&t), cancel(4)).await;
        let (_, body) = answered(other, Duration::from_secs(2)).await;
        assert_eq!(refusal(&body).as_deref(), Some("cancelled"), "{body}");
    }

    #[tokio::test]
    async fn a_session_id_is_visible_ascii_of_bounded_length() {
        let home = tempfile::tempdir().unwrap();
        let st = state(home.path(), 1, 1, Duration::from_secs(5));
        let ping = json!({ "jsonrpc": "2.0", "id": 1, "method": "ping" });
        for bad in ["two words", &"a".repeat(129)] {
            let (status, _, body) = post(&st, Some(bad), ping.clone()).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{bad:?}: {body}");
        }
        // Well formed, and read: no session this server named.
        let (status, _, _) = post(&st, Some(&"a".repeat(128)), ping).await;
        assert_eq!(status, StatusCode::NOT_FOUND);
    }

    /// Only a session this server named is taken. Any other, a cancellation in one included, is
    /// a `404` with a JSON-RPC error saying to begin again, as the transport answers a session the
    /// server does not know, so no client can pick a name another might also pick.
    #[tokio::test]
    async fn a_session_this_server_did_not_name_is_not_found() {
        let home = tempfile::tempdir().unwrap();
        let st = state(home.path(), 1, 1, Duration::from_secs(5));
        let ping = json!({ "jsonrpc": "2.0", "id": 1, "method": "ping" });
        for msg in [ping.clone(), cancel(1)] {
            let (status, headers, body) = post(&st, Some("s"), msg).await;
            assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
            assert!(headers.get("mcp-session-id").is_none());
            assert_eq!(body["id"], Value::Null, "{body}");
            let said = body["error"]["message"].as_str().unwrap_or_default();
            assert!(said.contains("`initialize`"), "{body}");
        }
        let init = json!({
            "jsonrpc": "2.0", "id": 1, "method": "initialize",
            "params": { "protocolVersion": "2025-06-18", "capabilities": {} }
        });
        let (_, headers, _) = post(&st, None, init).await;
        let s = headers["mcp-session-id"].to_str().unwrap().to_string();
        assert_eq!(post(&st, Some(&s), ping.clone()).await.0, StatusCode::OK);
        assert_eq!(post(&st, None, ping).await.0, StatusCode::OK);
    }

    /// The sessions kept are the last [`SESSIONS_KEPT`] used: naming one more forgets the one
    /// longest unused, not one in use.
    #[test]
    fn naming_a_session_past_the_limit_forgets_the_one_longest_unused() {
        let calls = Calls::new(1);
        let id = |named: HeaderValue| named.to_str().unwrap().to_string();
        let first = id(calls.begin().unwrap());
        let second = id(calls.begin().unwrap());
        // So the two are used before all the rest, and `second` alone is the one longest unused
        // once `first` is used again.
        std::thread::sleep(Duration::from_millis(2));
        for _ in 2..SESSIONS_KEPT {
            calls.begin().unwrap();
        }
        std::thread::sleep(Duration::from_millis(2));
        assert!(calls.known(&first), "used now");
        calls.begin().unwrap();
        assert!(calls.known(&first), "in use, so kept");
        assert!(!calls.known(&second), "the one longest unused is forgotten");
        assert_eq!(
            calls.sessions.lock().unwrap().len(),
            SESSIONS_KEPT,
            "no more than the limit"
        );
    }

    /// A session with a call still open is never the one forgotten, however long unused: its
    /// client can still cancel that call.
    #[test]
    fn a_session_with_a_call_open_is_kept_past_the_limit() {
        let calls = Arc::new(Calls::new(1));
        let id = |named: HeaderValue| named.to_str().unwrap().to_string();
        let busy = id(calls.begin().unwrap());
        let cancel = CancelToken::new();
        let Opened::Taken(entry, mut woken) = calls.open(busy.clone(), "7".into(), cancel.clone())
        else {
            panic!("a call");
        };
        std::thread::sleep(Duration::from_millis(2));
        for _ in 0..SESSIONS_KEPT {
            calls.begin().unwrap();
        }
        assert!(calls.known(&busy), "kept while its call is open");
        calls.cancel(&busy, "7");
        assert!(cancel.is_cancelled(), "and its call can be cancelled");
        assert!(woken.try_recv().is_ok());
        drop(entry);
        assert_eq!(
            calls.sessions.lock().unwrap().len(),
            SESSIONS_KEPT,
            "no more than the limit"
        );
    }

    #[test]
    fn a_call_is_not_taken_in_a_session_forgotten_after_its_request_was_let_in() {
        let calls = Arc::new(Calls::new(1));
        let id = |named: HeaderValue| named.to_str().unwrap().to_string();
        let session = id(calls.begin().unwrap());
        assert!(calls.known(&session), "its request is let in");
        std::thread::sleep(Duration::from_millis(2));
        // Before its call is taken, other clients begin enough sessions to forget it.
        for _ in 0..SESSIONS_KEPT {
            calls.begin().unwrap();
        }
        assert!(!calls.sessions.lock().unwrap().contains_key(&session));
        assert!(
            matches!(
                calls.open(session, "1".into(), CancelToken::new()),
                Opened::Forgotten
            ),
            "a call no cancel could reach is not taken"
        );
        assert!(calls.open.lock().unwrap().is_empty());
    }

    /// Such a call is not run, and gives its place back: its request is answered as one sent in
    /// a forgotten session is.
    #[tokio::test]
    async fn a_call_in_a_forgotten_session_is_not_run_and_gives_its_place_back() {
        let home = tempfile::tempdir().unwrap();
        let st = state(home.path(), 1, 1, Duration::from_secs(5));
        let gone = "0".repeat(32);
        let args = json!({ "ms": 5_000 });
        let reply = call(
            &st,
            Some(gone),
            json!(1),
            "test_sleep".into(),
            args,
            QUERY_WAIT,
        );
        let reply = tokio::time::timeout(Duration::from_secs(1), reply)
            .await
            .expect("answered at once");
        assert!(reply.is_none(), "{reply:?}");
        assert_eq!(free(&st), 1);
    }

    /// With no place free, a call in a forgotten session is still answered as one sent in a
    /// forgotten session is, not `busy`: trying again would only find the session gone. A call
    /// in a kept session, or in none, is `busy`.
    #[tokio::test]
    async fn a_call_in_a_forgotten_session_with_no_place_is_not_answered_busy() {
        let home = tempfile::tempdir().unwrap();
        let st = state(home.path(), 0, 1, Duration::from_secs(5));
        let list = |session: Option<String>| {
            let st = st.clone();
            async move { call(&st, session, json!(1), "list".into(), json!({}), QUERY_WAIT).await }
        };
        let gone = list(Some("0".repeat(32))).await;
        assert!(gone.is_none(), "{gone:?}");
        let kept = list(Some(named(&st))).await.expect("a reply");
        assert_eq!(refusal(&kept).as_deref(), Some("busy"), "{kept}");
        let none = list(None).await.expect("a reply");
        assert_eq!(refusal(&none).as_deref(), Some("busy"), "{none}");
    }
}
