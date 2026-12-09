//! `lakeleto lineage`, driven through the binary against a server on this machine that answers as
//! Marquez's lineage API and dagron's dataset API answer: which requests it makes, with which key,
//! and what it prints from the answers, bounded where a server sends too much.
//!
//! And `GET /v1/lineage`, the same lookup on a server (with `serve`).
//!
//! Run with: `cargo test --features openlineage,serve --test lineage_read`.
#![cfg(feature = "openlineage")]

use std::io::{BufRead, BufReader, Write};
use std::net::TcpListener;
use std::path::Path;
use std::process::Command;
use std::sync::mpsc;
use std::time::Duration;

use serde_json::{json, Value};

const KEY: &str = "lineage_key_6b1d";

/// One answer: a status, headers and a body.
#[derive(Clone)]
struct Reply {
    status: u16,
    headers: Vec<(&'static str, String)>,
    body: Vec<u8>,
}

impl Reply {
    fn json(status: u16, body: Value) -> Reply {
        Reply {
            status,
            headers: vec![("Content-Type", "application/json".to_string())],
            body: serde_json::to_vec(&body).unwrap(),
        }
    }
}

/// One request as the server read it.
struct Seen {
    request_line: String,
    headers: Vec<(String, String)>,
}

impl Seen {
    fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
    }

    fn path(&self) -> &str {
        let target = self.request_line.split(' ').nth(1).unwrap();
        target.split('?').next().unwrap()
    }

    /// The query parameter `name`, decoded.
    fn query(&self, name: &str) -> Option<String> {
        let target = self.request_line.split(' ').nth(1).unwrap();
        let (_, query) = target.split_once('?')?;
        query.split('&').find_map(|pair| {
            let (k, v) = pair.split_once('=')?;
            (k == name).then(|| decode(v))
        })
    }
}

fn decode(s: &str) -> String {
    let s = s.replace('+', " ");
    let bytes = s.as_bytes();
    let mut out = Vec::new();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            out.push(u8::from_str_radix(&s[i + 1..i + 3], 16).unwrap());
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out).unwrap()
}

/// A server on a loopback port that answers the requests it gets with `replies`, in turn (the
/// last again once they run out), and hands each request it read to the returned channel.
fn server(replies: Vec<Reply>) -> (String, mpsc::Receiver<Seen>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        for (i, stream) in listener.incoming().enumerate() {
            let Ok(mut stream) = stream else { continue };
            let mut reader = BufReader::new(stream.try_clone().unwrap());
            let mut request_line = String::new();
            if reader.read_line(&mut request_line).is_err() {
                continue;
            }
            let mut headers = Vec::new();
            loop {
                let mut line = String::new();
                reader.read_line(&mut line).unwrap();
                let line = line.trim_end();
                if line.is_empty() {
                    break;
                }
                let (k, v) = line.split_once(':').unwrap();
                headers.push((k.trim().to_string(), v.trim().to_string()));
            }
            let reply = replies[i.min(replies.len() - 1)].clone();
            let mut head = format!("HTTP/1.1 {} Status\r\nConnection: close\r\n", reply.status);
            // A `Content-Length` of `-` is none: the body ends where the connection does.
            for (k, v) in reply.headers.iter().filter(|(_, v)| v != "-") {
                head.push_str(&format!("{k}: {v}\r\n"));
            }
            if !reply.headers.iter().any(|(k, _)| *k == "Content-Length") {
                head.push_str(&format!("Content-Length: {}\r\n", reply.body.len()));
            }
            head.push_str("\r\n");
            let _ = stream.write_all(head.as_bytes());
            let _ = stream.write_all(&reply.body);
            let _ = tx.send(Seen {
                request_line: request_line.trim_end().to_string(),
                headers,
            });
        }
    });
    (url, rx)
}

fn seen(rx: &mpsc::Receiver<Seen>, n: usize) -> Vec<Seen> {
    let got: Vec<Seen> = (0..n)
        .map(|i| {
            rx.recv_timeout(Duration::from_secs(20))
                .unwrap_or_else(|_| panic!("request {} of {n} never came", i + 1))
        })
        .collect();
    assert!(
        rx.recv_timeout(Duration::from_millis(300)).is_err(),
        "more than {n} requests"
    );
    got
}

/// Run `lakeleto` with `env` and none of the shell's lineage settings: its exit code, stdout and
/// stderr. No key is ever printed.
fn run(args: &[&str], env: &[(&str, &str)]) -> (i32, String, String) {
    let mut command = Command::new(env!("CARGO_BIN_EXE_lakeleto"));
    command
        .env_remove("LAKELETO_REMOTE_URL")
        .env_remove("LAKELETO_LINEAGE_FROM")
        .env_remove("LAKELETO_LINEAGE_TOKEN")
        .env_remove("OPENLINEAGE_API_KEY")
        .env_remove("OPENLINEAGE_URL")
        .args(args);
    for (k, v) in env {
        command.env(k, v);
    }
    let out = command.output().expect("lakeleto runs");
    let (stdout, stderr) = (
        String::from_utf8_lossy(&out.stdout).into_owned(),
        String::from_utf8_lossy(&out.stderr).into_owned(),
    );
    for printed in [&stdout, &stderr] {
        assert!(!printed.contains(KEY), "the key was printed: {printed}");
    }
    (out.status.code().expect("an exit code"), stdout, stderr)
}

fn orders(dir: &Path) -> String {
    let path = dir.join("orders.csv");
    std::fs::write(&path, "id\n1\n").unwrap();
    path.display().to_string()
}

/// Marquez's graph one job out from the dataset `id`, as its LineageService builds one.
fn marquez_graph(id: &str) -> Value {
    let job = |ns: &str, name: &str, state: &str, ended: &str| {
        json!({
            "id": format!("job:{ns}:{name}"),
            "type": "JOB",
            "data": {
                "id": { "namespace": ns, "name": name },
                "type": "BATCH", "name": name, "simpleName": name, "namespace": ns,
                "inputs": [], "outputs": [],
                "latestRun": {
                    "id": "870492da-ecfb-4be0-91b9-9a89ddd3db90",
                    "state": state, "startedAt": "2026-12-01T09:59:01Z", "endedAt": ended
                }
            },
            "inEdges": [], "outEdges": []
        })
    };
    json!({ "graph": [
        job("etl", "load_orders", "COMPLETED", "2026-12-01T10:00:00Z"),
        job("bi", "daily_revenue", "FAILED", "2026-12-01T12:00:00Z"),
        {
            "id": id, "type": "DATASET", "data": {},
            "inEdges": [{ "origin": "job:etl:load_orders", "destination": id }],
            "outEdges": [{ "origin": id, "destination": "job:bi:daily_revenue" }]
        }
    ]})
}

#[test]
fn marquez_is_asked_for_the_dataset_the_events_name_and_its_writers_and_readers_printed() {
    let dir = tempfile::tempdir().unwrap();
    let table = orders(dir.path());
    let id = format!("dataset:file:{table}");
    let (url, rx) = server(vec![Reply::json(200, marquez_graph(&id))]);
    let from = format!("marquez:{url}/");
    let (code, stdout, stderr) = run(
        &["--lineage-from", &from, "lineage", &table, "-o", "json"],
        &[("OPENLINEAGE_API_KEY", KEY)],
    );
    assert_eq!(code, 0, "{stderr}");
    let request = &seen(&rx, 1)[0];
    assert!(request.request_line.starts_with("GET /api/v1/lineage?"));
    assert_eq!(request.path(), "/api/v1/lineage");
    assert_eq!(request.query("nodeId").as_deref(), Some(id.as_str()));
    assert_eq!(request.query("depth").as_deref(), Some("1"));
    assert_eq!(
        request.header("authorization"),
        Some(format!("Bearer {KEY}").as_str()),
        "Marquez takes the key the events were sent with"
    );
    let answer: Value = serde_json::from_str(&stdout).unwrap();
    assert_eq!(
        answer,
        json!({
            "dataset": { "namespace": "file", "name": table },
            "from": "marquez",
            "known": true,
            "producers": [{
                "name": "load_orders", "namespace": "etl", "task": null, "state": "COMPLETED",
                "at": "2026-12-01T10:00:00Z", "run_id": "870492da-ecfb-4be0-91b9-9a89ddd3db90"
            }],
            "consumers": [{
                "name": "daily_revenue", "namespace": "bi", "task": null, "state": "FAILED",
                "at": "2026-12-01T12:00:00Z", "run_id": "870492da-ecfb-4be0-91b9-9a89ddd3db90"
            }],
            "consumers_are": "readers",
            "notes": []
        })
    );

    // The text form, from the variable, with the lookup's own key ahead of the events' key.
    let (url, rx) = server(vec![Reply::json(200, marquez_graph(&id))]);
    let other = "other_key_never_sent";
    let (code, stdout, stderr) = run(
        &["lineage", &table],
        &[
            ("LAKELETO_LINEAGE_FROM", &format!("marquez:{url}")),
            ("LAKELETO_LINEAGE_TOKEN", KEY),
            ("OPENLINEAGE_API_KEY", other),
        ],
    );
    assert_eq!(code, 0, "{stderr}");
    assert_eq!(
        seen(&rx, 1)[0].header("authorization"),
        Some(format!("Bearer {KEY}").as_str())
    );
    assert_eq!(
        stdout,
        format!(
            "file:{table}\nwritten by:\n  load_orders (etl)  COMPLETED  2026-12-01T10:00:00Z\n\
             read by:\n  daily_revenue (bi)  FAILED  2026-12-01T12:00:00Z\n"
        )
    );
}

#[test]
fn a_dataset_marquez_does_not_know_is_said_and_is_no_failure() {
    let dir = tempfile::tempdir().unwrap();
    let table = orders(dir.path());
    // Marquez's NodeIdNotFoundException.
    let (url, rx) = server(vec![Reply::json(
        404,
        json!({ "code": 404, "message": "not found" }),
    )]);
    let from = format!("marquez:{url}");
    let (code, stdout, stderr) = run(&["--lineage-from", &from, "lineage", &table], &[]);
    assert_eq!(code, 0, "{stderr}");
    seen(&rx, 1);
    assert!(
        stdout.contains(&format!("Marquez (marquez:{url}) has no record of it")),
        "{stdout}"
    );
    assert!(
        stdout.contains("written by:\n  none recorded\n"),
        "{stdout}"
    );
}

#[test]
fn dagron_is_asked_by_uri_and_its_consumers_are_subscribers() {
    let dir = tempfile::tempdir().unwrap();
    let table = orders(dir.path());
    let uri = format!("file://{table}");
    let event = |workflow: &str, run: &str, at: &str| {
        json!({ "id": 7, "uri": uri, "workflow": workflow, "run_id": run, "task_id": "t",
                "task_name": "load", "source": "task", "at": at })
    };
    // The registry is read before the events, so a dataset first updated between the two reads
    // is one the registry does not know yet.
    let (url, rx) = server(vec![
        Reply::json(
            200,
            json!([{ "uri": uri, "updated_at": "2026-12-02T00:00:00Z", "last_run_id": "r2",
                     "last_task": "load", "updates": 2, "consumers": ["report"] }]),
        ),
        Reply::json(
            200,
            json!([
                event("etl", "r2", "2026-12-02T00:00:00Z"),
                event("etl", "r1", "2026-12-01T00:00:00Z")
            ]),
        ),
    ]);
    let from = format!("dagron:{url}");
    let (code, stdout, stderr) = run(
        &["--lineage-from", &from, "lineage", &table, "-o", "json"],
        &[
            ("LAKELETO_LINEAGE_TOKEN", KEY),
            ("OPENLINEAGE_API_KEY", "never"),
        ],
    );
    assert_eq!(code, 0, "{stderr}");
    let requests = seen(&rx, 2);
    assert_eq!(requests[0].path(), "/api/datasets");
    assert_eq!(requests[0].query("limit").as_deref(), Some("500"));
    assert_eq!(requests[1].path(), "/api/datasets/events");
    assert_eq!(requests[1].query("uri").as_deref(), Some(uri.as_str()));
    assert_eq!(requests[1].query("limit").as_deref(), Some("100"));
    for r in &requests {
        assert_eq!(
            r.header("authorization"),
            Some(format!("Bearer {KEY}").as_str())
        );
    }
    let answer: Value = serde_json::from_str(&stdout).unwrap();
    assert_eq!(answer["from"], "dagron");
    assert_eq!(answer["known"], true);
    assert_eq!(answer["consumers_are"], "subscribers");
    assert_eq!(
        answer["producers"],
        json!([{ "name": "etl", "namespace": null, "task": "load", "state": null,
                 "at": "2026-12-02T00:00:00Z", "run_id": "r2" }])
    );
    assert_eq!(answer["consumers"][0]["name"], "report");

    // Without OPENLINEAGE_API_KEY's fallback, which is Marquez's: dagron gets no key.
    let (url, rx) = server(vec![Reply::json(200, json!([]))]);
    let from = format!("dagron:{url}");
    let (code, stdout, stderr) = run(
        &["--lineage-from", &from, "lineage", &table],
        &[("OPENLINEAGE_API_KEY", KEY)],
    );
    assert_eq!(code, 0, "{stderr}");
    assert!(seen(&rx, 2)
        .iter()
        .all(|r| r.header("authorization").is_none()));
    assert!(
        stdout.contains("subscribed to by (on_datasets:):\n  not known\n"),
        "{stdout}"
    );
    assert!(
        stdout.contains("note: dagron has recorded no update of it"),
        "{stdout}"
    );
}

/// The dagron recipe (`examples/dagron/orders_mart.yaml`) names its mart three times: the table
/// its `refresh` task writes, the reference its `observe` task reads, and the dataset its
/// `produces:` records. dagron matches a dataset by its exact URI, so `produces:` must be the URI
/// `lineage` asks dagron about for that reference, or the recipe's runs are never the mart's
/// producers. Read as lines, not YAML: a recipe that stops saying it the way this expects fails
/// here, and is looked at. (A `/srv` path is only absolute where `/` is a root.)
#[cfg(unix)]
#[test]
fn the_dagron_recipe_produces_the_dataset_lineage_asks_dagron_about() {
    let recipe = Path::new(env!("CARGO_MANIFEST_DIR")).join("examples/dagron/orders_mart.yaml");
    let recipe = std::fs::read_to_string(recipe).unwrap();
    let lines: Vec<&str> = recipe
        .lines()
        .map(str::trim)
        .filter(|l| !l.starts_with('#'))
        .collect();
    let produced: Vec<&str> = lines
        .iter()
        .filter_map(|l| l.strip_prefix("produces: [\"")?.strip_suffix("\"]"))
        .collect();
    assert_eq!(produced.len(), 1, "one `produces: [\"<uri>\"]`");
    // The commands' arguments, one `- ` item a line: each flag here is in one command only.
    let items: Vec<&str> = lines.iter().filter_map(|l| l.strip_prefix("- ")).collect();
    let after = |word: &str| {
        let at = items.iter().position(|i| *i == word);
        items[at.unwrap_or_else(|| panic!("no `- {word}` in the recipe")) + 1]
    };
    let observed = after("observe");
    // `observe` reads the version `refresh` promoted.
    assert_eq!(
        observed,
        format!("{}/{}@latest", after("--write-dir"), after("create-table"))
    );

    let (url, rx) = server(vec![Reply::json(200, json!([]))]);
    let from = format!("dagron:{url}");
    let (code, _, stderr) = run(&["--lineage-from", &from, "lineage", observed], &[]);
    assert_eq!(code, 0, "{stderr}");
    let asked = seen(&rx, 2);
    assert_eq!(asked[1].path(), "/api/datasets/events");
    assert_eq!(asked[1].query("uri").as_deref(), Some(produced[0]));
}

#[test]
fn what_a_server_refuses_or_sends_too_much_of_is_an_error() {
    let dir = tempfile::tempdir().unwrap();
    let table = orders(dir.path());
    let ask = |reply: Reply, env: &[(&str, &str)]| {
        let (url, rx) = server(vec![reply]);
        let from = format!("marquez:{url}");
        let out = run(&["--lineage-from", &from, "lineage", &table], env);
        seen(&rx, 1);
        out
    };

    let (code, _, stderr) = ask(Reply::json(401, json!({})), &[]);
    assert_ne!(code, 0);
    assert!(
        stderr
            .contains("HTTP 401: the server wants a key, and none is set (LAKELETO_LINEAGE_TOKEN)"),
        "{stderr}"
    );
    let (code, _, stderr) = ask(
        Reply::json(403, json!({})),
        &[("LAKELETO_LINEAGE_TOKEN", KEY)],
    );
    assert_ne!(code, 0);
    assert!(
        stderr.contains("HTTP 403: the server refused the key"),
        "{stderr}"
    );

    let mut redirect = Reply::json(302, json!({}));
    redirect
        .headers
        .push(("Location", "http://lineage.example.com/".to_string()));
    let (code, _, stderr) = ask(redirect, &[]);
    assert_ne!(code, 0);
    assert!(
        stderr.contains("HTTP 302: a redirect is not followed"),
        "{stderr}"
    );

    let (code, _, stderr) = ask(Reply::json(500, json!({})), &[]);
    assert_ne!(code, 0);
    assert!(stderr.contains("HTTP 500"), "{stderr}");

    // Too large, said up front, and found by reading.
    let mut said = Reply::json(200, json!({ "graph": [] }));
    said.headers
        .push(("Content-Length", (9u64 << 20).to_string()));
    let (code, _, stderr) = ask(said, &[]);
    assert_ne!(code, 0);
    assert!(
        stderr.contains("the answer is larger than 8 MiB"),
        "{stderr}"
    );
    let padded = format!("{{\"graph\": [], \"pad\": \"{}\"}}", "x".repeat(8 << 20));
    let sent = Reply {
        status: 200,
        headers: vec![
            ("Content-Type", "application/json".to_string()),
            ("Content-Length", "-".to_string()),
        ],
        body: padded.into_bytes(),
    };
    let (code, _, stderr) = ask(sent, &[]);
    assert_ne!(code, 0);
    assert!(
        stderr.contains("the answer is larger than 8 MiB"),
        "{stderr}"
    );

    let (code, _, stderr) = ask(
        Reply {
            status: 200,
            headers: vec![],
            body: b"<html>".to_vec(),
        },
        &[],
    );
    assert_ne!(code, 0);
    assert!(stderr.contains("the answer is not JSON"), "{stderr}");
}

#[test]
fn a_server_is_named_by_kind_and_held_to_the_rule_before_anything_is_sent() {
    let dir = tempfile::tempdir().unwrap();
    let table = orders(dir.path());
    let (code, _, stderr) = run(&["lineage", &table], &[]);
    assert_ne!(code, 0);
    assert!(
        stderr.contains("--lineage-from marquez:<url> or dagron:<url>"),
        "{stderr}"
    );

    for (from, why) in [
        ("http://127.0.0.1:9", "no kind of server"),
        (
            "marquez:http://lineage.example.com",
            "plain http only to this machine",
        ),
        (
            &format!("marquez:https://lineage.example.com/?token={KEY}"),
            "no query",
        ),
        (
            &format!("dagron:https://ana:{KEY}@lineage.example.com"),
            "credentials",
        ),
    ] {
        let (code, _, stderr) = run(&["--lineage-from", from, "lineage", &table], &[]);
        assert_ne!(code, 0, "{from}");
        assert!(stderr.contains(why), "{from}: {stderr}");
    }

    let (code, _, stderr) = run(
        &[
            "--lineage-from",
            "marquez:https://lineage.example.com",
            "lineage",
            &table,
            "-o",
            "csv",
        ],
        &[],
    );
    assert_ne!(code, 0);
    assert!(stderr.contains("`-o table` or `json`"), "{stderr}");
}

#[test]
fn a_table_with_no_lineage_name_is_refused_without_its_password() {
    // A database URI with no `?table=` has no name; the refusal names the URI without its
    // password (`run` fails on any output holding KEY), and nothing is asked.
    let (url, rx) = server(vec![Reply::json(500, json!({}))]);
    let reference = format!("postgres://ana:{KEY}@db.example:5432/shop");
    let (code, _, stderr) = run(
        &[
            "--lineage-from",
            &format!("marquez:{url}"),
            "lineage",
            &reference,
        ],
        &[],
    );
    assert_ne!(code, 0);
    assert!(stderr.contains("names no table"), "{stderr}");
    assert!(stderr.contains("db.example"), "{stderr}");
    assert!(
        rx.recv_timeout(Duration::from_millis(300)).is_err(),
        "nothing is asked for a table with no name"
    );
}

/// `GET /v1/lineage` on a server, through the router with no socket: the same lookup, answered as
/// JSON, listed only by a server that has a lineage server to ask.
#[cfg(feature = "serve")]
mod serve {
    use super::*;
    use std::sync::Arc;
    use tower::ServiceExt;

    const ROUTE: &str = "GET /v1/lineage?path=";

    /// A server asking `from`, when it is given, confined to `root` when that is.
    fn router(home: &Path, root: Option<&Path>, from: Option<&str>) -> axum::Router {
        lakeleto::api::router_with_lineage_from(
            lakeleto::EngineRegistry::local(),
            1000,
            None,
            root.map(|r| r.canonicalize().unwrap()),
            true,
            Arc::new(lakeleto::workspace::LocalStore::at(home).unwrap()),
            from.map(|from| lakeleto::lineage::read::Server::parse(from).unwrap()),
        )
    }

    async fn get(router: axum::Router, uri: &str) -> (u16, Value) {
        let response = router
            .oneshot(
                axum::http::Request::builder()
                    .uri(uri)
                    .body(axum::body::Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let status = response.status().as_u16();
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        (status, serde_json::from_slice(&bytes).unwrap())
    }

    fn lineage_of(path: &str) -> String {
        format!("/v1/lineage?path={}", lakeleto::api::encode_query(path))
    }

    fn listed(engines: &Value) -> bool {
        engines["endpoints"]
            .as_array()
            .unwrap()
            .iter()
            .any(|e| e == ROUTE)
    }

    #[tokio::test]
    async fn a_server_with_a_lineage_server_lists_the_route_and_answers_as_the_command_prints() {
        let home = tempfile::tempdir().unwrap();
        let dir = tempfile::tempdir().unwrap();
        let table = orders(dir.path());
        let id = format!("dataset:file:{table}");
        let (url, rx) = server(vec![Reply::json(200, marquez_graph(&id))]);
        let from = format!("marquez:{url}");
        let app = router(home.path(), None, Some(&from));

        let (status, engines) = get(app.clone(), "/v1/engines").await;
        assert_eq!(status, 200);
        assert!(listed(&engines), "{engines}");
        assert_eq!(engines["protocol"], "1.13");

        let (status, answer) = get(app, &lineage_of(&table)).await;
        assert_eq!(status, 200, "{answer}");
        let request = &seen(&rx, 1)[0];
        assert_eq!(request.path(), "/api/v1/lineage");
        assert_eq!(request.query("nodeId").as_deref(), Some(id.as_str()));
        // What `lakeleto lineage -o json` prints for the same answer.
        let (code, stdout, stderr) = {
            let (url, _rx) = server(vec![Reply::json(200, marquez_graph(&id))]);
            run(
                &[
                    "--lineage-from",
                    &format!("marquez:{url}"),
                    "lineage",
                    &table,
                    "-o",
                    "json",
                ],
                &[],
            )
        };
        assert_eq!(code, 0, "{stderr}");
        assert_eq!(answer, serde_json::from_str::<Value>(&stdout).unwrap());
        assert_eq!(answer["producers"][0]["name"], "load_orders");
        assert_eq!(answer["consumers"][0]["name"], "daily_revenue");
    }

    #[tokio::test]
    async fn a_dataset_the_lineage_server_does_not_know_is_an_answer_not_an_error() {
        let home = tempfile::tempdir().unwrap();
        let dir = tempfile::tempdir().unwrap();
        let table = orders(dir.path());
        let (url, rx) = server(vec![Reply::json(404, json!({ "code": 404 }))]);
        let from = format!("marquez:{url}");
        let (status, answer) =
            get(router(home.path(), None, Some(&from)), &lineage_of(&table)).await;
        assert_eq!(status, 200, "{answer}");
        seen(&rx, 1);
        assert_eq!(answer["known"], false);
        assert_eq!(answer["producers"], json!([]));
    }

    #[tokio::test]
    async fn a_mart_read_by_latest_is_asked_about_by_the_mart() {
        let home = tempfile::tempdir().unwrap();
        let dir = tempfile::tempdir().unwrap();
        let mart = dir.path().canonicalize().unwrap().join("sales");
        let mart = mart.to_str().unwrap();
        let (url, rx) = server(vec![Reply::json(404, json!({ "code": 404 }))]);
        let app = router(home.path(), None, Some(&format!("marquez:{url}")));
        for reference in [format!("{mart}@latest"), format!("{mart}@42")] {
            let (status, answer) = get(app.clone(), &lineage_of(&reference)).await;
            assert_eq!(status, 200, "{reference}: {answer}");
            assert_eq!(answer["dataset"]["name"], mart, "{reference}");
            let request = &seen(&rx, 1)[0];
            assert_eq!(
                request.query("nodeId"),
                Some(format!("dataset:file:{mart}")),
                "{reference}"
            );
        }
    }

    #[tokio::test]
    async fn without_a_lineage_server_the_route_is_not_listed_and_answers_501() {
        let home = tempfile::tempdir().unwrap();
        let app = router(home.path(), None, None);
        let (_, engines) = get(app.clone(), "/v1/engines").await;
        assert!(!listed(&engines), "{engines}");
        let (status, answer) = get(app, &lineage_of("/data/orders.csv")).await;
        assert_eq!(status, 501, "{answer}");
        let error = answer["error"].as_str().unwrap();
        assert!(error.contains("--lineage-from"), "{error}");
    }

    #[tokio::test]
    async fn a_lineage_server_that_fails_is_a_502_naming_it_and_why() {
        let home = tempfile::tempdir().unwrap();
        let dir = tempfile::tempdir().unwrap();
        let table = orders(dir.path());
        let (url, rx) = server(vec![Reply::json(500, json!({}))]);
        let from = format!("marquez:{url}");
        let (status, answer) =
            get(router(home.path(), None, Some(&from)), &lineage_of(&table)).await;
        assert_eq!(status, 502, "{answer}");
        seen(&rx, 1);
        assert_eq!(
            answer["error"],
            format!("lineage from marquez:{url}: HTTP 500")
        );
    }

    /// A lineage server that takes each connection and never answers until it is let go.
    fn silent_server() -> (String, mpsc::Receiver<std::net::TcpStream>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let (tx, rx) = mpsc::channel();
        std::thread::spawn(move || {
            for stream in listener.incoming().flatten() {
                if tx.send(stream).is_err() {
                    return;
                }
            }
        });
        (url, rx)
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn lookups_past_the_limit_are_refused_until_one_answers() {
        let home = tempfile::tempdir().unwrap();
        let dir = tempfile::tempdir().unwrap();
        let uri = lineage_of(&orders(dir.path()));
        let (url, rx) = silent_server();
        let app = router(home.path(), None, Some(&format!("marquez:{url}")));
        let ask =
            |app: axum::Router, uri: String| tokio::spawn(async move { get(app, &uri).await });

        let waiting: Vec<_> = (0..4).map(|_| ask(app.clone(), uri.clone())).collect();
        let held: Vec<_> = (0..4)
            .map(|_| {
                rx.recv_timeout(Duration::from_secs(10))
                    .expect("each is asked")
            })
            .collect();
        // Every place taken: one more is refused at once, and asks nothing.
        let (status, answer) = get(app.clone(), &uri).await;
        assert_eq!(status, 429, "{answer}");
        assert!(
            answer["error"].as_str().unwrap().contains("4 tables"),
            "{answer}"
        );
        assert!(rx.recv_timeout(Duration::from_millis(300)).is_err());

        // Let go, each lookup fails (502) and frees its place.
        drop(held);
        for waiting in waiting {
            assert_eq!(waiting.await.unwrap().0, 502);
        }
        let again = ask(app, uri);
        drop(
            rx.recv_timeout(Duration::from_secs(10))
                .expect("asked again"),
        );
        assert_eq!(again.await.unwrap().0, 502);
    }

    #[tokio::test]
    async fn a_table_with_no_lineage_name_is_a_400_without_its_password() {
        let home = tempfile::tempdir().unwrap();
        let (url, rx) = server(vec![Reply::json(500, json!({}))]);
        let from = format!("marquez:{url}");
        let reference = format!("postgres://ana:{KEY}@db.example:5432/shop");
        let (status, answer) = get(
            router(home.path(), None, Some(&from)),
            &lineage_of(&reference),
        )
        .await;
        assert_eq!(status, 400, "{answer}");
        let error = answer["error"].as_str().unwrap();
        assert!(error.contains("names no table"), "{error}");
        assert!(
            !answer.to_string().contains(KEY),
            "the password was sent: {answer}"
        );
        assert!(
            rx.recv_timeout(Duration::from_millis(300)).is_err(),
            "nothing is asked for a table with no name"
        );
    }

    #[tokio::test]
    async fn a_lineage_needs_a_path_and_one_out_of_root_is_refused_before_anything_is_asked() {
        let home = tempfile::tempdir().unwrap();
        let root = tempfile::tempdir().unwrap();
        let elsewhere = tempfile::tempdir().unwrap();
        let outside = orders(elsewhere.path());
        let inside = orders(root.path());
        let (url, rx) = server(vec![
            Reply::json(404, json!({})),
            Reply::json(404, json!({})),
        ]);
        let from = format!("marquez:{url}");
        let app = router(home.path(), Some(root.path()), Some(&from));

        let (status, answer) = get(app.clone(), "/v1/lineage").await;
        assert_eq!(status, 400, "{answer}");
        let (status, answer) = get(app.clone(), &lineage_of(&outside)).await;
        assert_eq!(status, 403, "{answer}");
        for reference in ["s3://bucket/orders.parquet", "postgres://db/orders"] {
            let (status, answer) = get(app.clone(), &lineage_of(reference)).await;
            assert_eq!(status, 403, "{reference}: {answer}");
        }
        assert!(
            rx.recv_timeout(Duration::from_millis(300)).is_err(),
            "nothing is asked of the lineage server for a path refused"
        );
        // One under the root is asked about, and a relative path is the root's: the same table.
        let (status, answer) = get(app.clone(), &lineage_of(&inside)).await;
        assert_eq!(status, 200, "{answer}");
        let (status, answer) = get(app, &lineage_of("orders.csv")).await;
        assert_eq!(status, 200, "{answer}");
        let asked = seen(&rx, 2);
        assert_eq!(asked[0].request_line, asked[1].request_line);
        let (status, answer) = get(
            router(home.path(), Some(root.path()), Some(&from)),
            &lineage_of("../orders.csv"),
        )
        .await;
        assert_eq!(status, 403, "{answer}");
    }
}
