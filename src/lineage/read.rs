//! Lineage beside a table: the jobs that wrote it and the jobs that read it, as a lineage server
//! knows them, by the name the events Lakeleto sends give it ([`super::dataset`]).
//!
//! The server is named `marquez:<url>` (an OpenLineage backend, through Marquez's lineage API) or
//! `dagron:<url>` (dagron's dataset registry, through its gateway's API), by its root, and held to
//! the rule an endpoint events go to is held to ([`Destination`]): `https` anywhere, plain `http`
//! only to this machine, no credentials in it. Nor a query: it names a server, not a request.
//! [`TOKEN_ENV`] authenticates, as `Authorization: Bearer`; for Marquez, [`API_KEY_ENV`] when it is
//! not set, the key the events were sent with. A lookup reads; it never writes.
//!
//! What a server answers is held to bounds: [`MAX_ANSWER`] bytes, [`MAX_NEIGHBOURS`] jobs a side,
//! and so many characters in a name. Its names are kept as it sent them; text output escapes what
//! could move a terminal's cursor.
//!
//! The two servers do not know the same things:
//!
//! - Marquez knows the jobs that wrote a dataset and the jobs that read it, each with its latest
//!   run, from the events every job sent.
//! - dagron knows the workflows whose tasks updated a dataset (`produces:`), from its own ledger,
//!   and the workflows that a new version wakes (`on_datasets:`): its subscribers, not its readers.
//!   It names those only beside the datasets it lists, the [`DAGRON_REGISTRY`] most recently
//!   updated; beyond them, who subscribes is not known, which is not the same as no one.

use std::collections::HashSet;
use std::io::Read;

use serde::Serialize;
use serde_json::Value;

use super::{client, Dataset, Destination, API_KEY_ENV};

/// The server lookups go to, when `--lineage-from` names none.
pub const FROM_ENV: &str = "LAKELETO_LINEAGE_FROM";
/// The key lookups are made with, as `Authorization: Bearer`.
pub const TOKEN_ENV: &str = "LAKELETO_LINEAGE_TOKEN";
/// The most bytes of one answer read. Marquez answers with the graph one job out from the
/// dataset, which for a busy one holds every dataset its jobs touch: large, but not this large.
pub const MAX_ANSWER: u64 = 8 << 20;
/// The most jobs listed a side; the rest are counted in a note.
pub const MAX_NEIGHBOURS: usize = 200;
/// The most characters kept of a name, a state or a time.
const MAX_TEXT: usize = 512;
/// The updates of a dataset dagron is asked for: its latest.
const DAGRON_EVENTS: usize = 100;
/// The datasets dagron lists (its own most), most recently updated first, with their subscribers.
pub const DAGRON_REGISTRY: usize = 500;

/// Which kind of server a lookup asks.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Backend {
    Marquez,
    Dagron,
}

impl Backend {
    pub fn as_str(self) -> &'static str {
        match self {
            Backend::Marquez => "marquez",
            Backend::Dagron => "dagron",
        }
    }

    fn title(self) -> &'static str {
        match self {
            Backend::Marquez => "Marquez",
            Backend::Dagron => "dagron",
        }
    }
}

/// A lineage server: its kind and its root.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Server {
    backend: Backend,
    root: Destination,
}

impl Server {
    /// `marquez:<url>` or `dagron:<url>`, held to the rule; `Err` says why not, without repeating
    /// the URL.
    pub fn parse(spec: &str) -> std::result::Result<Server, String> {
        let shape = "name it marquez:<url> or dagron:<url>, the server's root";
        let (kind, url) = spec.split_once(':').ok_or_else(|| shape.to_string())?;
        let backend = match kind.to_ascii_lowercase().as_str() {
            "marquez" => Backend::Marquez,
            "dagron" => Backend::Dagron,
            _ => return Err(format!("no kind of server is named: {shape}")),
        };
        if url.contains(['?', '#']) {
            return Err(
                "a server's root has no query or fragment: a key goes in LAKELETO_LINEAGE_TOKEN"
                    .to_string(),
            );
        }
        // A lookup's key is LAKELETO_LINEAGE_TOKEN's, so a key put in the URL is pointed there.
        let root = Destination::parse_with(url.trim_end_matches('/'), TOKEN_ENV)?;
        Ok(Server { backend, root })
    }

    pub fn backend(&self) -> Backend {
        self.backend
    }

    /// The server as messages name it.
    pub fn shown(&self) -> String {
        format!("{}:{}", self.backend.as_str(), self.root.shown())
    }
}

/// What a server knows of the jobs beside one dataset. Also the body `GET /v1/lineage` answers.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Neighbours {
    /// The dataset, as the events Lakeleto sends name it.
    pub dataset: Named,
    /// The kind of server that answered.
    pub from: Backend,
    /// Whether the server has any record of the dataset. When not, no producer is listed, and
    /// consumers are none (Marquez) or not known (dagron, which lists them only by its row).
    pub known: bool,
    /// The jobs that wrote it, by name.
    pub producers: Vec<Job>,
    /// The jobs that read it ([`Consumers::Readers`]) or that a new version of it wakes
    /// ([`Consumers::Subscribers`]); `None` where the server cannot say, which is not none.
    pub consumers: Option<Vec<Job>>,
    pub consumers_are: Consumers,
    /// What the lists leave out, and why.
    pub notes: Vec<String>,
}

/// A dataset's OpenLineage name.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Named {
    pub namespace: String,
    pub name: String,
}

/// What a server's consumers are.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Consumers {
    /// Jobs that read the dataset (Marquez).
    Readers,
    /// Workflows a new version of the dataset starts (dagron's `on_datasets:`).
    Subscribers,
}

/// A job beside the dataset. Every key is always there; what the server did not say is `null`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Job {
    /// Its name: a Marquez job's, or a dagron workflow's.
    pub name: String,
    /// Its namespace (Marquez).
    pub namespace: Option<String>,
    /// The task that updated the dataset (dagron).
    pub task: Option<String>,
    /// How its latest run ended, or that it is still running: `COMPLETED`, `FAILED`, `RUNNING`…
    /// (Marquez).
    pub state: Option<String>,
    /// When its latest run ended (Marquez), or when it last updated the dataset (dagron).
    pub at: Option<String>,
    /// That run's id.
    pub run_id: Option<String>,
}

impl Job {
    fn named(name: String) -> Job {
        Job {
            name,
            namespace: None,
            task: None,
            state: None,
            at: None,
            run_id: None,
        }
    }
}

impl Neighbours {
    fn new(dataset: &Dataset, from: Backend, consumers_are: Consumers) -> Neighbours {
        Neighbours {
            dataset: Named {
                namespace: dataset.namespace.clone(),
                name: dataset.name.clone(),
            },
            from,
            known: false,
            producers: Vec::new(),
            consumers: Some(Vec::new()),
            consumers_are,
            notes: Vec::new(),
        }
    }
}

/// Ask `server` what it knows of the jobs beside `dataset`. `Err` says why there is no answer:
/// the server could not be reached, refused, or answered with something that is no answer.
pub fn lookup(server: &Server, dataset: &Dataset) -> std::result::Result<Neighbours, String> {
    let http = client(&server.root)?;
    let token = token(server.backend);
    let ask = Ask {
        http: &http,
        root: server.root.url.as_str(),
        token: token.as_deref(),
    };
    match server.backend {
        Backend::Marquez => marquez(&ask, dataset),
        Backend::Dagron => dagron(&ask, dataset),
    }
}

/// The key lookups are made with: [`TOKEN_ENV`], else, for Marquez, [`API_KEY_ENV`].
fn token(backend: Backend) -> Option<String> {
    let read = |name: &str| std::env::var(name).ok().filter(|v| !v.trim().is_empty());
    read(TOKEN_ENV).or_else(|| match backend {
        Backend::Marquez => read(API_KEY_ENV),
        Backend::Dagron => None,
    })
}

/// One server's client, root and key.
struct Ask<'a> {
    http: &'a reqwest::blocking::Client,
    root: &'a str,
    token: Option<&'a str>,
}

impl Ask<'_> {
    /// GET `path` below the root with `query`, and the answer as JSON; `None` for a 404, which is
    /// the caller's to read.
    fn get(
        &self,
        path: &str,
        query: &[(&str, &str)],
    ) -> std::result::Result<Option<Value>, String> {
        let mut request = self
            .http
            .get(format!("{}{path}", self.root))
            .query(query)
            .header(reqwest::header::ACCEPT, "application/json");
        if let Some(token) = self.token {
            request = request.bearer_auth(token);
        }
        let response = request.send().map_err(|e| e.without_url().to_string())?;
        let status = response.status();
        let code = status.as_u16();
        if code == 404 {
            return Ok(None);
        }
        if status.is_redirection() {
            return Err(format!("HTTP {code}: a redirect is not followed"));
        }
        if code == 401 || code == 403 {
            return Err(match self.token {
                Some(_) => format!("HTTP {code}: the server refused the key"),
                None => {
                    format!("HTTP {code}: the server wants a key, and none is set ({TOKEN_ENV})")
                }
            });
        }
        if !status.is_success() {
            return Err(format!("HTTP {code}"));
        }
        let too_large = || format!("the answer is larger than {} MiB", MAX_ANSWER >> 20);
        if response.content_length().is_some_and(|n| n > MAX_ANSWER) {
            return Err(too_large());
        }
        let mut body = Vec::new();
        response
            .take(MAX_ANSWER + 1)
            .read_to_end(&mut body)
            .map_err(|e| format!("reading the answer: {e}"))?;
        if body.len() as u64 > MAX_ANSWER {
            return Err(too_large());
        }
        serde_json::from_slice(&body)
            .map(Some)
            .map_err(|e| format!("the answer is not JSON: {e}"))
    }
}

/// Marquez: the dataset's node in the lineage graph one job out from it. Its in-edges come from
/// the jobs that wrote it, and its out-edges go to the jobs that read it.
fn marquez(ask: &Ask<'_>, dataset: &Dataset) -> std::result::Result<Neighbours, String> {
    let id = marquez_id(dataset);
    let mut out = Neighbours::new(dataset, Backend::Marquez, Consumers::Readers);
    // An unknown dataset is a 404 (Marquez's NodeIdNotFoundException): no record, not an error.
    if let Some(answer) = ask.get("/api/v1/lineage", &[("nodeId", &id), ("depth", "1")])? {
        marquez_graph(&answer, &id, &mut out)?;
    }
    Ok(out)
}

/// A dataset's node id in Marquez: `dataset:<namespace>:<name>`, as Marquez builds one.
fn marquez_id(dataset: &Dataset) -> String {
    format!("dataset:{}:{}", dataset.namespace, dataset.name)
}

/// Read the dataset `id`'s producers and readers from Marquez's `{"graph": [node…]}` into `out`.
/// A graph without the node (or with it alone: no job has touched it) leaves the lists empty.
fn marquez_graph(
    answer: &Value,
    id: &str,
    out: &mut Neighbours,
) -> std::result::Result<(), String> {
    let nodes = answer
        .get("graph")
        .and_then(Value::as_array)
        .ok_or("Marquez's answer holds no lineage graph")?;
    let Some(node) = nodes
        .iter()
        .find(|n| n.get("id").and_then(Value::as_str) == Some(id))
    else {
        return Ok(());
    };
    out.known = true;
    let job = |job_id: &str| {
        let data = nodes
            .iter()
            .find(|n| n.get("id").and_then(Value::as_str) == Some(job_id))
            .and_then(|n| n.get("data"));
        marquez_job(job_id, data)
    };
    let ends = |edges: &str, end: &str| -> Vec<Job> {
        let mut seen = HashSet::new();
        node.get(edges)
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .filter_map(|edge| edge.get(end).and_then(Value::as_str))
            .filter(|job_id| job_id.starts_with("job:") && seen.insert(*job_id))
            .map(job)
            .collect()
    };
    let (producers, readers) = (ends("inEdges", "origin"), ends("outEdges", "destination"));
    out.producers = capped(producers, "writer", &mut out.notes);
    out.consumers = Some(capped(readers, "reader", &mut out.notes));
    Ok(())
}

/// A job from its node's `data` (a Marquez `Job`), else from its id.
fn marquez_job(id: &str, data: Option<&Value>) -> Job {
    let from_id = marquez_parts(id, 3);
    let field = |key: &str| {
        data.and_then(|d| d.get(key).and_then(Value::as_str))
            .or_else(|| data.and_then(|d| d.pointer(&format!("/id/{key}")).and_then(Value::as_str)))
    };
    let name = field("name")
        .or_else(|| from_id.as_ref().map(|p| p[2]))
        .unwrap_or(id);
    let namespace = field("namespace").or_else(|| from_id.as_ref().map(|p| p[1]));
    let run = data
        .and_then(|d| d.get("latestRun"))
        .filter(|r| r.is_object());
    let run_text = |key: &str| run.and_then(|r| r.get(key)).and_then(Value::as_str);
    Job {
        name: text(name),
        namespace: namespace.map(text),
        task: None,
        state: run_text("state").map(text),
        at: run_text("endedAt")
            .or_else(|| run_text("updatedAt"))
            .or_else(|| run_text("startedAt"))
            .map(text),
        run_id: run_text("id").map(text),
    }
}

/// A Marquez node id's `expected` parts, split as Marquez splits one (`NodeId.parts`): on every
/// `:` when that gives exactly so many, else on the first that are not followed by `//` (a
/// scheme's) or a digit (a port's), with the rest the last part.
fn marquez_parts(id: &str, expected: usize) -> Option<Vec<&str>> {
    let simple: Vec<&str> = id.split(':').collect();
    if simple.len() == expected {
        return Some(simple);
    }
    if simple.len() < expected {
        return None;
    }
    let bytes = id.as_bytes();
    let mut parts = Vec::with_capacity(expected);
    let mut start = 0;
    for (i, &b) in bytes.iter().enumerate() {
        if parts.len() == expected - 1 {
            break;
        }
        let after = &bytes[i + 1..];
        if b == b':' && !after.starts_with(b"//") && !after.first().is_some_and(u8::is_ascii_digit)
        {
            parts.push(&id[start..i]);
            start = i + 1;
        }
    }
    (parts.len() == expected - 1).then(|| {
        parts.push(&id[start..]);
        parts
    })
}

/// dagron: the dataset's latest updates, and its subscribers from the registry.
fn dagron(ask: &Ask<'_>, dataset: &Dataset) -> std::result::Result<Neighbours, String> {
    let uri = dagron_uri(dataset)?;
    let no_api = || "HTTP 404: no dataset API there (name dagron's gateway)".to_string();
    // The registry first: a dataset first updated between the two reads is then one the
    // registry does not know yet, not one known with no update recorded.
    let limit = DAGRON_REGISTRY.to_string();
    let registry = ask
        .get("/api/datasets", &[("limit", &limit)])?
        .ok_or_else(no_api)?;
    let limit = DAGRON_EVENTS.to_string();
    let events = ask
        .get("/api/datasets/events", &[("uri", &uri), ("limit", &limit)])?
        .ok_or_else(no_api)?;
    dagron_answer(dataset, &uri, &events, &registry)
}

/// The URI dagron keys `dataset` by: the one a task's `produces:` names it with. dagron's own
/// OpenLineage names split it back into this namespace and name, but for a local file, which
/// dagron names `file://` and Lakeleto `file` (ADR-0002).
pub fn dagron_uri(dataset: &Dataset) -> std::result::Result<String, String> {
    let (namespace, name) = (&dataset.namespace, &dataset.name);
    if namespace == "file" {
        return Ok(format!("file://{name}"));
    }
    if namespace.ends_with("://") {
        return Ok(format!("{namespace}{name}"));
    }
    if namespace.contains("://") {
        return Ok(format!("{namespace}/{name}"));
    }
    Err(format!(
        "{namespace}:{name} has no URI, which dagron names a dataset by"
    ))
}

/// Read dagron's answers about `uri`: its update ledger (`[{workflow, task_name, run_id, at…}]`,
/// newest first) and its registry (`[{uri, consumers…}]`).
fn dagron_answer(
    dataset: &Dataset,
    uri: &str,
    events: &Value,
    registry: &Value,
) -> std::result::Result<Neighbours, String> {
    let events = events
        .as_array()
        .ok_or("dagron's dataset updates are not a list")?;
    let rows = registry
        .as_array()
        .ok_or("dagron's dataset registry is not a list")?;
    let mut out = Neighbours::new(dataset, Backend::Dagron, Consumers::Subscribers);
    let field = |v: &Value, key: &str| v.get(key).and_then(Value::as_str).map(text);
    // Each workflow's task once, at its latest update.
    let mut seen = HashSet::new();
    let mut producers = Vec::new();
    let mut updates = 0;
    for event in events
        .iter()
        .filter(|e| e.get("uri").and_then(Value::as_str) == Some(uri))
    {
        updates += 1;
        let name = field(event, "workflow")
            .or_else(|| field(event, "source"))
            .unwrap_or_else(|| "(unnamed)".to_string());
        let task = field(event, "task_name");
        if !seen.insert((name.clone(), task.clone())) {
            continue;
        }
        producers.push(Job {
            task,
            at: field(event, "at"),
            run_id: field(event, "run_id"),
            ..Job::named(name)
        });
    }
    if updates >= DAGRON_EVENTS {
        out.notes.push(format!(
            "from its latest {DAGRON_EVENTS} updates: a workflow that last updated it before them \
             is not listed"
        ));
    }
    out.producers = capped(producers, "writer", &mut out.notes);
    let row = rows
        .iter()
        .find(|r| r.get("uri").and_then(Value::as_str) == Some(uri));
    out.known = updates > 0 || row.is_some();
    out.consumers = match row {
        Some(row) => {
            let subscribers = row
                .get("consumers")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
                .filter_map(Value::as_str)
                .map(|wf| Job::named(text(wf)))
                .collect();
            Some(capped(subscribers, "subscriber", &mut out.notes))
        }
        None => {
            out.notes.push(if rows.len() >= DAGRON_REGISTRY {
                format!(
                    "not among the {DAGRON_REGISTRY} datasets dagron updated most recently, which \
                     are the ones it names subscribers for: who subscribes is not known"
                )
            } else if updates == 0 {
                "dagron has recorded no update of it, and names subscribers only beside one: who \
                 subscribes is not known"
                    .to_string()
            } else {
                "dagron lists no dataset by this URI beside its updates of it: who subscribes is \
                 not known"
                    .to_string()
            });
            None
        }
    };
    Ok(out)
}

/// `jobs`, at most [`MAX_NEIGHBOURS`] of them, with a note of how many more there were.
fn capped(mut jobs: Vec<Job>, kind: &str, notes: &mut Vec<String>) -> Vec<Job> {
    if jobs.len() > MAX_NEIGHBOURS {
        notes.push(format!(
            "{} more {kind}s not listed: only the first {MAX_NEIGHBOURS} are",
            jobs.len() - MAX_NEIGHBOURS
        ));
        jobs.truncate(MAX_NEIGHBOURS);
    }
    jobs
}

/// `s`, at most [`MAX_TEXT`] characters of it.
fn text(s: &str) -> String {
    match s.char_indices().nth(MAX_TEXT) {
        Some((end, _)) => format!("{}…", &s[..end]),
        None => s.to_string(),
    }
}

/// `neighbours` for a terminal, the dataset as `shown`: every name from the server escaped where
/// it could move the cursor.
pub fn render_text(neighbours: &Neighbours, server: &str) -> String {
    use crate::diff::visible;
    use std::fmt::Write as _;
    let mut out = String::new();
    let Named { namespace, name } = &neighbours.dataset;
    let shown = Dataset {
        namespace: namespace.clone(),
        name: name.clone(),
        facets: Default::default(),
    }
    .shown();
    let _ = writeln!(out, "{}", visible(&shown));
    let title = neighbours.from.title();
    if !neighbours.known {
        let _ = writeln!(out, "  {title} ({}) has no record of it", visible(server));
    }
    let job_line = |job: &Job| {
        let mut line = format!("  {}", visible(&job.name));
        if let Some(ns) = &job.namespace {
            let _ = write!(line, " ({})", visible(ns));
        }
        if let Some(task) = &job.task {
            let _ = write!(line, " task {}", visible(task));
        }
        for part in [&job.state, &job.at].into_iter().flatten() {
            let _ = write!(line, "  {}", visible(part));
        }
        line
    };
    let _ = writeln!(out, "written by:");
    match neighbours.producers.is_empty() {
        true => out.push_str("  none recorded\n"),
        false => neighbours
            .producers
            .iter()
            .for_each(|j| out.push_str(&(job_line(j) + "\n"))),
    }
    let _ = writeln!(
        out,
        "{}",
        match neighbours.consumers_are {
            Consumers::Readers => "read by:",
            Consumers::Subscribers => "subscribed to by (on_datasets:):",
        }
    );
    match &neighbours.consumers {
        None => out.push_str("  not known\n"),
        Some(jobs) if jobs.is_empty() => out.push_str("  none recorded\n"),
        Some(jobs) => jobs
            .iter()
            .for_each(|j| out.push_str(&(job_line(j) + "\n"))),
    }
    for note in &neighbours.notes {
        let _ = writeln!(out, "note: {note}");
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn dataset(namespace: &str, name: &str) -> Dataset {
        Dataset {
            namespace: namespace.to_string(),
            name: name.to_string(),
            facets: Default::default(),
        }
    }

    #[test]
    fn a_server_is_a_kind_and_a_root_held_to_the_endpoint_rule() {
        let s = Server::parse("marquez:https://marquez.example.com/").unwrap();
        assert_eq!(s.backend(), Backend::Marquez);
        assert_eq!(
            s.root.url, "https://marquez.example.com",
            "no trailing slash"
        );
        assert_eq!(s.shown(), "marquez:https://marquez.example.com");
        let s = Server::parse("DAGRON:http://127.0.0.1:8080").unwrap();
        assert_eq!(s.backend(), Backend::Dagron);
        for (spec, why) in [
            ("https://marquez.example.com", "no kind of server"),
            ("marquez", "marquez:<url>"),
            ("airflow:https://x.example.com", "no kind of server"),
            (
                "marquez:http://marquez.example.com",
                "plain http only to this machine",
            ),
            ("marquez:https://ana:pw@marquez.example.com", "credentials"),
            ("marquez:https://marquez.example.com?token=t0k", "no query"),
            ("dagron:https://dagron.example.com/#x", "no query"),
        ] {
            let err = Server::parse(spec).unwrap_err();
            assert!(err.contains(why), "{spec}: {err}");
            assert!(!err.contains("t0k") && !err.contains("pw@"), "{err}");
        }
    }

    /// Marquez's own rule (NodeId.parts), on the ids its graphs hold.
    #[test]
    fn a_marquez_id_splits_as_marquez_splits_it() {
        let cases = [
            ("job:etl:load_orders", ["job", "etl", "load_orders"]),
            (
                "dataset:file:/data/orders.csv",
                ["dataset", "file", "/data/orders.csv"],
            ),
            (
                "dataset:s3://lake:orders/2026",
                ["dataset", "s3://lake", "orders/2026"],
            ),
            (
                "dataset:postgres://db.example.com:5432:shop.public.orders",
                [
                    "dataset",
                    "postgres://db.example.com:5432",
                    "shop.public.orders",
                ],
            ),
            (
                "dataset:file:/data/2026:01/x",
                ["dataset", "file", "/data/2026:01/x"],
            ),
            ("job:etl:1st", ["job", "etl", "1st"]),
        ];
        for (id, parts) in cases {
            assert_eq!(marquez_parts(id, 3).as_deref(), Some(&parts[..]), "{id}");
        }
        assert_eq!(marquez_parts("job:etl", 3), None);
    }

    /// A graph shaped as Marquez's LineageService builds one: the dataset's in-edges from the jobs
    /// that write it, its out-edges to the jobs that read it, every job one hop out a node with
    /// its latest run, and the other datasets those jobs touch.
    fn marquez_fixture(id: &str) -> Value {
        let job = |ns: &str, name: &str, state: &str, ended: &str| {
            json!({
                "id": format!("job:{ns}:{name}"),
                "type": "JOB",
                "data": {
                    "id": { "namespace": ns, "name": name },
                    "type": "BATCH",
                    "name": name,
                    "simpleName": name,
                    "namespace": ns,
                    "createdAt": "2026-11-30T08:00:00Z",
                    "updatedAt": "2026-12-01T10:00:00Z",
                    "latestRun": {
                        "id": "870492da-ecfb-4be0-91b9-9a89ddd3db90",
                        "createdAt": "2026-12-01T09:59:00Z",
                        "updatedAt": "2026-12-01T10:00:00Z",
                        "state": state,
                        "startedAt": "2026-12-01T09:59:01Z",
                        "endedAt": ended,
                        "durationMs": 59000,
                        "args": {},
                        "facets": {}
                    }
                },
                "inEdges": [],
                "outEdges": []
            })
        };
        json!({ "graph": [
            job("etl", "load_orders", "COMPLETED", "2026-12-01T10:00:00Z"),
            job("lakeleto", "check file:/data/orders.csv", "FAILED", "2026-12-01T11:00:00Z"),
            job("bi", "daily_revenue", "COMPLETED", "2026-12-01T12:00:00Z"),
            {
                "id": id,
                "type": "DATASET",
                "data": { "id": { "namespace": "file", "name": "/data/orders.csv" }, "type": "DB_TABLE" },
                "inEdges": [{ "origin": "job:etl:load_orders", "destination": id }],
                "outEdges": [
                    { "origin": id, "destination": "job:lakeleto:check file:/data/orders.csv" },
                    { "origin": id, "destination": "job:bi:daily_revenue" }
                ]
            },
            {
                "id": "dataset:file:/data/raw.csv",
                "type": "DATASET",
                "data": {},
                "inEdges": [],
                "outEdges": [{ "origin": "dataset:file:/data/raw.csv", "destination": "job:etl:load_orders" }]
            }
        ]})
    }

    #[test]
    fn marquezs_graph_gives_the_writers_and_the_readers() {
        let orders = dataset("file", "/data/orders.csv");
        let id = marquez_id(&orders);
        assert_eq!(id, "dataset:file:/data/orders.csv");
        let mut out = Neighbours::new(&orders, Backend::Marquez, Consumers::Readers);
        marquez_graph(&marquez_fixture(&id), &id, &mut out).unwrap();
        assert!(out.known);
        assert_eq!(
            out.producers,
            [Job {
                name: "load_orders".into(),
                namespace: Some("etl".into()),
                task: None,
                state: Some("COMPLETED".into()),
                at: Some("2026-12-01T10:00:00Z".into()),
                run_id: Some("870492da-ecfb-4be0-91b9-9a89ddd3db90".into()),
            }]
        );
        let readers = out.consumers.unwrap();
        let names: Vec<_> = readers
            .iter()
            .map(|j| (j.namespace.as_deref(), j.name.as_str()))
            .collect();
        assert_eq!(
            names,
            [
                (Some("lakeleto"), "check file:/data/orders.csv"),
                (Some("bi"), "daily_revenue")
            ]
        );
        assert_eq!(readers[0].state.as_deref(), Some("FAILED"));
        assert!(out.notes.is_empty());
    }

    #[test]
    fn an_orphan_or_a_missing_node_is_no_job_and_a_job_without_its_node_is_named_by_id() {
        let orders = dataset("file", "/data/orders.csv");
        let id = marquez_id(&orders);
        // The orphan graph: the dataset alone, which no job has touched.
        let orphan = json!({ "graph": [{ "id": id, "type": "DATASET", "data": {}, "inEdges": [], "outEdges": [] }] });
        let mut out = Neighbours::new(&orders, Backend::Marquez, Consumers::Readers);
        marquez_graph(&orphan, &id, &mut out).unwrap();
        assert!(out.known);
        assert!(out.producers.is_empty());
        assert_eq!(out.consumers, Some(vec![]));

        let mut out = Neighbours::new(&orders, Backend::Marquez, Consumers::Readers);
        marquez_graph(&json!({ "graph": [] }), &id, &mut out).unwrap();
        assert!(!out.known);

        let edges_only = json!({ "graph": [{
            "id": id, "type": "DATASET",
            "inEdges": [{ "origin": "job:s3://jobs:5:load", "destination": id }],
            "outEdges": []
        }]});
        let mut out = Neighbours::new(&orders, Backend::Marquez, Consumers::Readers);
        marquez_graph(&edges_only, &id, &mut out).unwrap();
        assert_eq!(out.producers[0].namespace.as_deref(), Some("s3://jobs:5"));
        assert_eq!(out.producers[0].name, "load");
        assert_eq!(out.producers[0].state, None);

        assert!(marquez_graph(&json!({ "nodes": [] }), &id, &mut out).is_err());
    }

    #[test]
    fn neighbours_and_names_are_bounded() {
        let orders = dataset("file", "/data/orders.csv");
        let id = marquez_id(&orders);
        let long = "x".repeat(MAX_TEXT + 50);
        let readers: Vec<Value> = (0..MAX_NEIGHBOURS + 7)
            .map(|i| json!({ "origin": id, "destination": format!("job:bi:{long}{i}") }))
            .collect();
        let graph = json!({ "graph": [{ "id": id, "type": "DATASET", "inEdges": [], "outEdges": readers }] });
        let mut out = Neighbours::new(&orders, Backend::Marquez, Consumers::Readers);
        marquez_graph(&graph, &id, &mut out).unwrap();
        let readers = out.consumers.unwrap();
        assert_eq!(readers.len(), MAX_NEIGHBOURS);
        assert_eq!(
            readers[0].name.chars().count(),
            MAX_TEXT + 1,
            "cut, with an ellipsis"
        );
        assert_eq!(
            out.notes,
            ["7 more readers not listed: only the first 200 are"]
        );
    }

    /// dagron's own rule (dagron-lineage `dataset_name`), copied: the URI a lookup asks dagron
    /// for names, in dagron's OpenLineage events, the dataset Lakeleto names.
    fn dagron_dataset_name(namespace: &str, uri: &str) -> (String, String) {
        if let Some((scheme, rest)) = uri.split_once("://") {
            if let Some((authority, path)) = rest.split_once('/') {
                if !scheme.is_empty() && !authority.is_empty() && !path.is_empty() {
                    return (format!("{scheme}://{authority}"), path.to_string());
                }
            }
            return (format!("{scheme}://"), rest.to_string());
        }
        (namespace.to_string(), uri.to_string())
    }

    #[test]
    fn the_uri_dagron_is_asked_for_is_the_one_its_events_name_the_dataset_by() {
        for (namespace, name) in [
            ("s3://lake", "orders/2026"),
            ("gs://lake", "orders"),
            ("abfss://raw@acct.dfs.core.windows.net", "orders/part"),
            ("postgres://db.example.com:5432", "shop.public.orders"),
            ("mysql://db.example.com:3306", "shop.orders"),
        ] {
            let uri = dagron_uri(&dataset(namespace, name)).unwrap();
            assert_eq!(
                dagron_dataset_name("dagron", &uri),
                (namespace.to_string(), name.to_string()),
                "{uri}"
            );
        }
        // A local file is the URI a `produces:` names it by; dagron's events name that
        // `file://` and the path without its first slash, which ADR-0002 leaves to dagron.
        let uri = dagron_uri(&dataset("file", "/data/orders.csv")).unwrap();
        assert_eq!(uri, "file:///data/orders.csv");
        assert_eq!(
            dagron_dataset_name("dagron", &uri),
            ("file://".to_string(), "/data/orders.csv".to_string())
        );
        assert!(dagron_uri(&dataset("lakeleto", "x")).is_err());
    }

    fn dagron_event(uri: &str, workflow: Option<&str>, task: &str, run: &str, at: &str) -> Value {
        json!({ "id": 1, "uri": uri, "workflow": workflow, "run_id": run, "task_id": "t1",
                "task_name": task, "source": "task", "at": at })
    }

    #[test]
    fn dagrons_ledger_gives_each_task_once_at_its_latest_and_subscribers_beside_the_row() {
        let orders = dataset("s3://lake", "orders");
        let uri = dagron_uri(&orders).unwrap();
        let events = json!([
            dagron_event(&uri, Some("etl"), "load", "r3", "2026-12-03T00:00:00Z"),
            dagron_event(&uri, Some("etl"), "load", "r2", "2026-12-02T00:00:00Z"),
            dagron_event(&uri, Some("backfill"), "load", "r1", "2026-12-01T00:00:00Z"),
            dagron_event(&uri, None, "", "", "2026-11-30T00:00:00Z"),
            dagron_event(
                "s3://lake/other",
                Some("x"),
                "y",
                "r0",
                "2026-11-29T00:00:00Z"
            ),
        ]);
        let registry = json!([
            { "uri": "s3://lake/other", "updated_at": "…", "updates": 1, "consumers": ["nope"] },
            { "uri": uri, "updated_at": "2026-12-03T00:00:00Z", "last_run_id": "r3",
              "last_task": "load", "updates": 4, "consumers": ["report", "sync"] }
        ]);
        let out = dagron_answer(&orders, &uri, &events, &registry).unwrap();
        assert!(out.known);
        assert_eq!(out.consumers_are, Consumers::Subscribers);
        let producers: Vec<_> = out
            .producers
            .iter()
            .map(|j| (j.name.as_str(), j.task.as_deref(), j.run_id.as_deref()))
            .collect();
        assert_eq!(
            producers,
            [
                ("etl", Some("load"), Some("r3")),
                ("backfill", Some("load"), Some("r1")),
                ("task", Some(""), Some(""))
            ],
            "an update no workflow made is named by its source"
        );
        let subscribers: Vec<_> = out.consumers.unwrap().into_iter().map(|j| j.name).collect();
        assert_eq!(subscribers, ["report", "sync"]);
        assert!(out.notes.is_empty());
    }

    #[test]
    fn subscribers_beyond_dagrons_registry_are_not_known_not_none() {
        let orders = dataset("s3://lake", "orders");
        let uri = dagron_uri(&orders).unwrap();
        let full: Vec<Value> = (0..DAGRON_REGISTRY)
            .map(|i| json!({ "uri": format!("s3://lake/t{i}"), "consumers": [] }))
            .collect();
        let events = json!([dagron_event(
            &uri,
            Some("etl"),
            "load",
            "r1",
            "2026-12-01T00:00:00Z"
        )]);
        let out = dagron_answer(&orders, &uri, &events, &Value::Array(full)).unwrap();
        assert!(out.known, "it has an update");
        assert_eq!(out.consumers, None);
        assert!(
            out.notes[0].contains("not among the 500"),
            "{:?}",
            out.notes
        );

        // Updated, yet not listed by a registry with room: said as it is, not as no update.
        let out = dagron_answer(&orders, &uri, &events, &json!([])).unwrap();
        assert!(out.known);
        assert_eq!(out.consumers, None);
        assert!(
            out.notes[0].contains("beside its updates"),
            "{:?}",
            out.notes
        );

        let out = dagron_answer(&orders, &uri, &json!([]), &json!([])).unwrap();
        assert!(!out.known);
        assert_eq!(out.consumers, None);
        assert!(out.notes[0].contains("no update of it"), "{:?}", out.notes);

        let many: Vec<Value> = (0..DAGRON_EVENTS)
            .map(|i| dagron_event(&uri, Some("etl"), "load", &format!("r{i}"), "…"))
            .collect();
        let out = dagron_answer(&orders, &uri, &Value::Array(many), &json!([])).unwrap();
        assert_eq!(out.producers.len(), 1);
        assert!(
            out.notes[0].contains("latest 100 updates"),
            "{:?}",
            out.notes
        );

        assert!(dagron_answer(&orders, &uri, &json!({}), &json!([])).is_err());
    }

    #[test]
    fn text_output_escapes_what_a_server_named() {
        let orders = dataset("file", "/data/orders.csv");
        let id = marquez_id(&orders);
        let graph = json!({ "graph": [{ "id": id, "type": "DATASET", "inEdges": [
            { "origin": "job:etl:load\u{1b}[2Jgone", "destination": id }
        ], "outEdges": [] }] });
        let mut out = Neighbours::new(&orders, Backend::Marquez, Consumers::Readers);
        marquez_graph(&graph, &id, &mut out).unwrap();
        let shown = render_text(&out, "marquez:https://m.example.com");
        assert!(!shown.contains('\u{1b}'), "{shown}");
        assert!(shown.contains("load\\x1b[2Jgone (etl)"), "{shown}");
        assert!(
            shown.starts_with("file:/data/orders.csv\nwritten by:\n"),
            "{shown}"
        );
        assert!(shown.contains("read by:\n  none recorded\n"), "{shown}");
    }
}
