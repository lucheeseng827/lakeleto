//! Workspaces — Lakeleto's "Postman for lakehouse tables" data plane.
//!
//! A **workspace** groups the sources/tables a user works across (Connections), their saved
//! queries, their open tabs, and an append-only **history** of runs — each run's result is cached
//! as Parquet so a history entry re-opens instantly without re-executing. Everything is a plain
//! serde document plus a Parquet result cache under a local home dir, so it is human-readable,
//! portable (export == the JSON), and trivially syncable later.
//!
//! The [`WorkspaceStore`] trait is the load-bearing seam — exactly like [`Engine`](crate::engine::Engine):
//! [`LocalStore`] is the on-disk implementation shipped here (Apache-2.0), and a synced cloud store
//! (Lakeleto Cloud) later drops in behind the same trait and the same `/v1/workspaces/*`
//! HTTP contract, so "sync my workspace to the cloud" becomes a store swap, not a rewrite.

use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use serde::{Deserialize, Serialize};

use crate::engine::RowBatch;
use crate::error::{EngineError, Result};

/// The newest workspace bundle this build reads. Version 2 is a bundle with notes.
pub const BUNDLE_VERSION: u32 = 2;

/// The version a bundle of this workspace is written as: the oldest that holds all of it. A
/// workspace with notes is version 2, which a Lakeleto from before notes refuses to import,
/// where it would otherwise import it and drop them without a word. One without is version 1,
/// which every Lakeleto imports.
pub fn bundle_version_for(ws: &Workspace) -> u32 {
    match &ws.notes {
        Some(notes) if !notes.is_empty() => 2,
        _ => 1,
    }
}

// ---- model ----------------------------------------------------------------------------

/// A workspace: a named grouping of connections, saved queries, and open tabs. History and cached
/// results are stored alongside it but are not part of this document (see [`WorkspaceStore`]).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Workspace {
    pub id: String,
    pub name: String,
    pub created_at_ms: u64,
    pub updated_at_ms: u64,
    #[serde(default)]
    pub connections: Vec<Connection>,
    #[serde(default)]
    pub saved_queries: Vec<SavedQuery>,
    #[serde(default)]
    pub tabs: Vec<Tab>,
    /// Environment variables (`{{key}}`) substituted into SQL and source paths. The SPA resolves
    /// them before a request it sends (like Postman variables); the server resolves them, with
    /// [`resolve_vars`], only where it runs a saved query itself, for a saved query's export.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub variables: Vec<Variable>,
    /// Notes: Markdown a person writes beside the queries, with links into the workspace
    /// (protocol `1.17`). The server keeps each as it is given and never reads or renders one.
    ///
    /// `None` is not `Some(vec![])`. A document that says nothing of notes comes from a client
    /// from before them, which read the workspace, dropped the field it did not know and is
    /// writing the rest back: a save of it **keeps the notes there are**. A client that knows
    /// notes always sends the list, and an empty one removes them.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub notes: Option<Vec<Note>>,
}

/// A note in a workspace. `body_md` is Markdown, and it is untrusted text wherever it is
/// shown: a bundle is a file someone sends, and on a shared server a note is read by everyone
/// the workspace is shared with.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Note {
    pub id: String,
    pub title: String,
    #[serde(default)]
    pub body_md: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub folder: Option<String>,
    #[serde(default, skip_serializing_if = "is_false")]
    pub pinned: bool,
    #[serde(default)]
    pub created_at_ms: u64,
    #[serde(default)]
    pub updated_at_ms: u64,
    /// Every field of the note this build does not name, kept as it came. A note gains fields
    /// (what it is attached to, for one), and a server from before one must not drop it for
    /// the client that wrote it.
    #[serde(flatten)]
    pub more: serde_json::Map<String, serde_json::Value>,
}

/// A workspace variable — `{{key}}` in SQL/paths resolves to `value` (see [`resolve_vars`]).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Variable {
    pub key: String,
    pub value: String,
}

/// A saved source reference — the "different source/table/database" a user deals with. `path` is
/// whatever a [`Source`](crate::source::Source) resolves (a file/dir path or an object-store URI).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Connection {
    pub id: String,
    pub label: String,
    pub path: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub format: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(default, skip_serializing_if = "is_false")]
    pub pinned: bool,
}

/// A saved query — SQL bound (optionally) to a connection.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SavedQuery {
    pub id: String,
    pub name: String,
    pub sql: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub connection_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// Optional folder/collection label; the SPA groups queries by it (Postman-style collections).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub folder: Option<String>,
    #[serde(default, skip_serializing_if = "is_false")]
    pub pinned: bool,
    /// Struct flattening the query reads its source with (`all`, or a number of levels) — see
    /// [`Source::flatten`](crate::source::Source::flatten). Kept with the query because its SQL
    /// names flattened columns (`"user.name"`) that do not exist without it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub flatten: Option<String>,
    /// The JSON records path the query reads its source at (`/data`, or `""` for the whole
    /// document) — see [`Source::json_path`](crate::source::Source::json_path). Kept with the query
    /// for the same reason as `flatten`: it decides the rows and columns the SQL is written against.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub json_path: Option<String>,
    /// How the query's result is shown (the web app's chart settings: which view, and the chart's
    /// kind and columns). Opaque to the server, like a tab's `view`: kept and round-tripped
    /// verbatim, so a saved query reopens with its chart and the app can change the shape without
    /// a server release.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub viz: Option<serde_json::Value>,
}

/// serde `skip_serializing_if` helper: keep the JSON clean by omitting `false` bools.
fn is_false(b: &bool) -> bool {
    !*b
}

/// An open tab. `kind` is `"connection"` or `"query"`; `ref_id` points at the corresponding
/// [`Connection`] or [`SavedQuery`]. `view` is opaque grid state (sort/filter/columns) the SPA
/// owns — the backend persists it verbatim so the UI can round-trip without a backend change.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Tab {
    pub id: String,
    pub kind: String,
    pub ref_id: String,
    #[serde(default)]
    pub view: serde_json::Value,
}

/// Compact per-workspace summary for the list endpoint (no connections/queries payload).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkspaceMeta {
    pub id: String,
    pub name: String,
    pub created_at_ms: u64,
    pub updated_at_ms: u64,
    pub connection_count: usize,
    pub query_count: usize,
}

/// One entry in a workspace's run history. A failed run is recorded too (with `status = Error`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RunRecord {
    pub id: String,
    pub at_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sql: Option<String>,
    pub source_path: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub format: Option<String>,
    pub status: RunStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub row_count: Option<u64>,
    pub duration_ms: u64,
    /// Whether a result Parquet was cached for this run (re-openable via `run_result`).
    pub cached: bool,
    /// Struct flattening the run read its source with (`all`, or a number of levels), when it
    /// flattened — needed to run its SQL again.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub flatten: Option<String>,
    /// The JSON records path the run read its source at, when it was given one — see
    /// [`Source::json_path`](crate::source::Source::json_path). Like `flatten`, it decides which
    /// rows and columns the SQL sees, so the run cannot be repeated without it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub json_path: Option<String>,
    /// Whether the run stopped at its row cap with more rows to give: `Some(false)` means the
    /// result is the whole answer, `Some(true)` that it is its first `row_count` rows, `None` that
    /// the run did not say (a record from before this field, or from a writer that does not track
    /// it). Only a run known to be whole is saved as a table — see
    /// [`table_out`](crate::table_out).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub truncated: Option<bool>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum RunStatus {
    Ok,
    Error,
}

/// A portable workspace export: the definition + history metadata (Postman-collection style —
/// re-runnable, not the cached result bytes). `import` mints a fresh id, so bundles never collide.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkspaceBundle {
    pub bundle_version: u32,
    pub workspace: Workspace,
    #[serde(default)]
    pub history: Vec<RunRecord>,
}

// ---- the store seam -------------------------------------------------------------------

/// Persistence + history for workspaces. `LocalStore` is the on-disk impl; a synced cloud store
/// implements the same trait behind the same `/v1/workspaces/*` contract (the hosted extension).
pub trait WorkspaceStore: Send + Sync {
    fn list(&self) -> Result<Vec<WorkspaceMeta>>;
    fn create(&self, name: &str) -> Result<Workspace>;
    fn get(&self, id: &str) -> Result<Workspace>;
    /// Update an existing workspace's definition, whatever it holds now. 404 if it doesn't
    /// exist. This is [`save_if`](WorkspaceStore::save_if) with no version named: the last
    /// writer wins, which is right for one writer and for an import.
    fn save(&self, id: &str, ws: &Workspace) -> Result<Workspace> {
        self.save_if(id, ws, None)
    }
    /// Update an existing workspace's definition, **only if it is still at `expected`**: the
    /// `updated_at_ms` the caller loaded it at. The compare and the write are one step, so of
    /// several saves holding one version exactly one is taken. The rest get
    /// [`EngineError::Conflict`] and nothing is written; `None` compares nothing. 404 if the
    /// workspace doesn't exist.
    ///
    /// A save moves `updated_at_ms` strictly forward, also within one millisecond and across a
    /// clock that steps back, so it names one state of the document and no other.
    ///
    /// Required, where [`save`](WorkspaceStore::save) is provided from it: a store that could
    /// leave it out would take every save and lose a writer's work without saying so.
    fn save_if(&self, id: &str, ws: &Workspace, expected: Option<u64>) -> Result<Workspace>;
    fn delete(&self, id: &str) -> Result<()>;
    fn history(&self, id: &str) -> Result<Vec<RunRecord>>;
    /// Append a run to the history; when `result` is set, cache it as the run's Parquet result.
    fn append_run(&self, id: &str, rec: &RunRecord, result: Option<&RowBatch>) -> Result<()>;
    /// A window of a cached run result. 404 if the run has no cached result (expired/never cached).
    fn run_result(&self, id: &str, run_id: &str, offset: usize, limit: usize) -> Result<RowBatch>;
    /// Attach (or replace) a run's cached result from raw Parquet bytes — the **sync upload**
    /// path: a client that executed a run locally pushes the result it already has. The bytes
    /// are parse-validated as Parquet before they are stored.
    fn put_result_bytes(&self, id: &str, run_id: &str, parquet: &[u8]) -> Result<()>;
    /// The raw Parquet bytes of a cached run result — the **sync download** path (a windowed
    /// JSON view of the same result is [`run_result`](WorkspaceStore::run_result)). 404 if absent.
    fn run_result_bytes(&self, id: &str, run_id: &str) -> Result<Vec<u8>>;
    /// Whether a run has a cached result, told without reading it: nothing is decoded or
    /// fetched, so a server can ask before it admits the request. `false` only when there is
    /// none; anything else it cannot tell is an error. No default: one that read the result to
    /// answer would defeat it.
    fn has_result(&self, id: &str, run_id: &str) -> Result<bool>;
    fn export(&self, id: &str) -> Result<WorkspaceBundle>;
    fn import(&self, bundle: &WorkspaceBundle) -> Result<Workspace>;

    /// The open tabs `who` keeps for this workspace: theirs alone, beside the shared document
    /// and under a version of their own, so a tab one person opens neither shows on another's
    /// screen nor moves the version everyone's save of the document names.
    ///
    /// `who` is whatever the server knows its caller by. A server with no notion of one passes
    /// the same name for everybody ([`ONE_CALLER`]) and so keeps one set per workspace. 404 if
    /// the workspace doesn't exist.
    ///
    /// Provided as "not kept here", which a server answers with `501`: a client then keeps its
    /// tabs in the document's `tabs`, as every client did before protocol `1.16`. That is an
    /// honest default where [`save_if`](WorkspaceStore::save_if) has none, since nothing is
    /// lost by it.
    fn tabs(&self, id: &str, who: &str) -> Result<TabSet> {
        let _ = (id, who);
        Err(no_tabs_kept())
    }
    /// Replace `who`'s open tabs, only if they are still at `expected` (the `updated_at_ms`
    /// they were loaded at; 0 for "never saved"), as [`save_if`](WorkspaceStore::save_if)
    /// does for the document. `None` compares nothing.
    fn save_tabs(
        &self,
        id: &str,
        who: &str,
        tabs: &[Tab],
        expected: Option<u64>,
    ) -> Result<TabSet> {
        let _ = (id, who, tabs, expected);
        Err(no_tabs_kept())
    }
}

/// A bundle with the caller's own tabs as its `tabs`, where the store keeps them: an import of
/// it then reopens on what the person exporting had open. A store that keeps none leaves the
/// document's.
pub fn export_with_tabs(
    store: &dyn WorkspaceStore,
    id: &str,
    who: &str,
) -> Result<WorkspaceBundle> {
    let mut bundle = store.export(id)?;
    match store.tabs(id, who) {
        Ok(set) => {
            if let Some(tabs) = set.tabs {
                bundle.workspace.tabs = tabs;
            }
        }
        Err(EngineError::UnsupportedOperation { .. }) => {}
        Err(e) => return Err(e),
    }
    Ok(bundle)
}

/// Import a bundle for `who`: its `tabs` become that caller's own tab set for the new
/// workspace, and the new document's `tabs` is left empty. The other half of
/// [`export_with_tabs`]: an export carries one person's open tabs, with the SQL they were
/// drafting, and a document's `tabs` is read by everyone the workspace is shared with.
///
/// For [`ONE_CALLER`], a store that keeps no tabs has only the document to put them in, as it
/// always did. The new workspace can already be seen and edited by then, so that save names its
/// version. For a caller the server knows by name the import fails instead: the document is
/// everyone's, and their drafts are not.
///
/// An import that fails at its tabs takes the new workspace away again: the caller is told it
/// failed, never learns its id, and a retry would make another.
pub fn import_with_tabs(
    store: &dyn WorkspaceStore,
    bundle: &WorkspaceBundle,
    who: &str,
) -> Result<Workspace> {
    if bundle.workspace.tabs.is_empty() {
        return store.import(bundle);
    }
    let mut shared = bundle.clone();
    let tabs = std::mem::take(&mut shared.workspace.tabs);
    let ws = store.import(&shared)?;
    let id = ws.id.clone();
    match store.save_tabs(&id, who, &tabs, None) {
        Ok(_) => Ok(ws),
        Err(EngineError::UnsupportedOperation { .. }) if who == ONE_CALLER => {
            tabs_into_document(store, ws, tabs)
        }
        Err(e) => Err(e),
    }
    .map_err(|e| match e {
        // Someone has it open and keeps changing it: it is theirs too now, so it stays.
        EngineError::Conflict(_) => e,
        e => match store.delete(&id) {
            Ok(()) => e,
            Err(left) => EngineError::Other(format!(
                "{e}; and the workspace {id} it had created could not be removed: {left}"
            )),
        },
    })
}

/// Put `tabs` in a workspace's own document, over whatever anyone else has made of the rest.
fn tabs_into_document(
    store: &dyn WorkspaceStore,
    mut doc: Workspace,
    tabs: Vec<Tab>,
) -> Result<Workspace> {
    let id = doc.id.clone();
    let mut tries = 0;
    loop {
        let version = doc.updated_at_ms;
        doc.tabs = tabs.clone();
        match store.save_if(&id, &doc, Some(version)) {
            Err(EngineError::Conflict(_)) if tries < 4 => {
                tries += 1;
                doc = store.get(&id)?;
            }
            other => return other,
        }
    }
}

/// The caller's name on a server that tells no caller from another.
pub const ONE_CALLER: &str = "";

/// One caller's open tabs for a workspace, and the version a save of them names.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TabSet {
    /// `None` until this caller first saves: told apart from `Some(vec![])`, which is a caller
    /// who closed every tab. A client seeds the first from the document's `tabs`, and must
    /// leave the second empty.
    pub tabs: Option<Vec<Tab>>,
    /// 0 for never saved. Each save moves it strictly forward.
    pub updated_at_ms: u64,
}

impl TabSet {
    /// What a caller who has saved nothing holds.
    pub fn never_saved() -> Self {
        Self {
            tabs: None,
            updated_at_ms: 0,
        }
    }
    /// The set's `ETag`: its version, quoted, as a workspace's is ([`etag`]).
    pub fn etag(&self) -> String {
        format!("\"{}\"", self.updated_at_ms)
    }
}

fn no_tabs_kept() -> EngineError {
    EngineError::UnsupportedOperation {
        engine: "workspace store".into(),
        op: "keep open tabs for each caller".into(),
        hint: "keep them in the workspace document's `tabs`, as before protocol 1.16".into(),
    }
}

/// What a refused save of tabs answers with, as [`SaveConflict`] does for the document.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TabsConflict {
    pub error: String,
    pub current: TabSet,
}

/// Save `who`'s tabs under the versions an `If-Match` named ([`if_match_versions`]), with a
/// refusal turned into the answer a client gets for it: [`save_or_current`], for tabs.
pub fn save_tabs_or_current(
    store: &dyn WorkspaceStore,
    id: &str,
    who: &str,
    tabs: &[Tab],
    versions: Option<&[u64]>,
) -> Result<std::result::Result<TabSet, TabsConflict>> {
    let expected = match versions {
        None | Some([]) => None,
        Some([one]) => Some(*one),
        Some(many) => {
            let now = store.tabs(id, who)?.updated_at_ms;
            Some(if many.contains(&now) { now } else { many[0] })
        }
    };
    match store.save_tabs(id, who, tabs, expected) {
        Ok(saved) => Ok(Ok(saved)),
        Err(EngineError::Conflict(error)) => Ok(Err(TabsConflict {
            error,
            current: store.tabs(id, who)?,
        })),
        Err(e) => Err(e),
    }
}

// ---- a save that names the version it replaces -----------------------------------------

/// The refusal a save gets when the workspace is no longer at the version it named.
pub fn stale_save(id: &str, named: u64, current: u64) -> EngineError {
    EngineError::Conflict(format!(
        "workspace {id} has changed since it was loaded: the save names version {named} and it \
         is at {current}. Nothing was written; load it again and save over what is there now"
    ))
}

/// The `ETag` of a workspace document: its `updated_at_ms`, quoted. A save moves that strictly
/// forward ([`WorkspaceStore::save_if`]), so the tag names one state of the document.
pub fn etag(ws: &Workspace) -> String {
    format!("\"{}\"", ws.updated_at_ms)
}

/// The versions an `If-Match` header names, for a save.
///
/// - No header, or `*`, is `None`: nothing to compare. `*` asks only that the workspace exists,
///   and a save of one that doesn't is a 404 either way.
/// - Otherwise each entity tag's version, from one tag or a comma-separated list. A weak tag
///   (`W/"12"`) is read like a strong one: a proxy that compresses a response weakens its tag
///   on the way out, and a client can only send back what it was given.
/// - Anything else is an error, never `None`: a precondition that cannot be read, taken for no
///   precondition, would overwrite what it was sent to protect.
pub fn if_match_versions(header: Option<&str>) -> Result<Option<Vec<u64>>> {
    let Some(raw) = header else {
        return Ok(None);
    };
    let unreadable = || {
        EngineError::Other(format!(
            "If-Match {raw:?} is not a workspace version: send the ETag a GET of the workspace \
             returned (its updated_at_ms in double quotes), or `*`, or leave the header out"
        ))
    };
    if raw.trim() == "*" {
        return Ok(None);
    }
    let mut versions = Vec::new();
    for tag in raw.split(',') {
        let tag = tag.trim();
        let tag = tag.strip_prefix("W/").unwrap_or(tag);
        let digits = tag
            .strip_prefix('"')
            .and_then(|t| t.strip_suffix('"'))
            .filter(|t| !t.is_empty() && t.bytes().all(|b| b.is_ascii_digit()))
            .ok_or_else(unreadable)?;
        versions.push(digits.parse::<u64>().map_err(|_| unreadable())?);
    }
    Ok(Some(versions))
}

/// Save under the versions an `If-Match` named ([`if_match_versions`]).
///
/// A store compares one version. A list means "any of these", so the one the workspace is at
/// now is the one handed over, and the store's own compare still decides: a save that lands
/// between this read and that compare is refused like any other.
pub fn save_matching(
    store: &dyn WorkspaceStore,
    id: &str,
    ws: &Workspace,
    versions: Option<&[u64]>,
) -> Result<Workspace> {
    let expected = match versions {
        None | Some([]) => None,
        Some([one]) => Some(*one),
        Some(many) => {
            let now = store.get(id)?.updated_at_ms;
            Some(if many.contains(&now) { now } else { many[0] })
        }
    };
    store.save_if(id, ws, expected)
}

/// What a refused save answers with: why, and the document as it is now, so the client can
/// carry its own changes onto it and save again without asking a second time. This is the
/// body of the `409`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SaveConflict {
    pub error: String,
    pub current: Workspace,
}

/// [`save_matching`], with a refusal turned into the answer a client gets for it. The current
/// document is read after the refusal, so it is at least as new as what the save lost to.
/// Every other error is passed on.
pub fn save_or_current(
    store: &dyn WorkspaceStore,
    id: &str,
    ws: &Workspace,
    versions: Option<&[u64]>,
) -> Result<std::result::Result<Workspace, SaveConflict>> {
    match save_matching(store, id, ws, versions) {
        Ok(saved) => Ok(Ok(saved)),
        Err(EngineError::Conflict(error)) => Ok(Err(SaveConflict {
            error,
            current: store.get(id)?,
        })),
        Err(e) => Err(e),
    }
}

// ---- local (on-disk) store ------------------------------------------------------------

/// The longest name one file or folder of a caller's tabs is given, before a file's extension
/// and the suffix a write in progress adds. File systems stop at 255 bytes.
const MAX_TABS_FILE_STEM: usize = 200;
/// The longest caller name a store keeps tabs for, in bytes. An OpenID Connect subject is at
/// most 255 ASCII characters; this leaves room for a longer one and bounds the path.
pub const MAX_CALLER_NAME: usize = 1024;

/// On-disk store rooted at a home dir:
/// `<home>/workspaces/<id>/{workspace.json, history.jsonl, results/<run-id>.parquet}`.
pub struct LocalStore {
    home: PathBuf,
    /// Per-workspace write locks: `save` is a read-modify-write on `workspace.json` and
    /// `append_run` appends to `history.jsonl`, and the store is shared as `Arc<dyn
    /// WorkspaceStore>` across concurrent requests (e.g. two autosaves, or an autosave racing a
    /// run). Serializing writers per id keeps last-writer-wins updates whole and history lines
    /// unfragmented.
    locks: Mutex<HashMap<String, Arc<Mutex<()>>>>,
}

impl LocalStore {
    /// Open the store at `$LAKELETO_HOME` (else `$HOME/.lakeleto`, `%USERPROFILE%\.lakeleto`, or a
    /// temp fallback), creating the `workspaces/` root.
    pub fn open() -> Result<Self> {
        Self::at(default_home())
    }

    /// Open a store rooted at an explicit dir (used by tests and `--workspace-home`).
    pub fn at(home: impl Into<PathBuf>) -> Result<Self> {
        let home = home.into();
        fs::create_dir_all(home.join("workspaces"))?;
        Ok(Self {
            home,
            locks: Mutex::new(HashMap::new()),
        })
    }

    /// The write lock for one workspace id (created on first use). Callers hold the returned
    /// guard for the whole read-modify-write / append. Lock poisoning is ignored — the state
    /// behind the lock is on-disk and every write is atomic (tmp + rename) or a single append.
    fn ws_lock(&self, id: &str) -> Arc<Mutex<()>> {
        let mut map = self.locks.lock().unwrap_or_else(|e| e.into_inner());
        map.entry(id.to_string()).or_default().clone()
    }

    fn workspaces_dir(&self) -> PathBuf {
        self.home.join("workspaces")
    }

    fn ws_dir(&self, id: &str) -> Result<PathBuf> {
        Ok(self.workspaces_dir().join(safe_id(id)?))
    }

    fn ws_json(&self, id: &str) -> Result<PathBuf> {
        Ok(self.ws_dir(id)?.join("workspace.json"))
    }

    fn load(&self, id: &str) -> Result<Workspace> {
        let path = self.ws_json(id)?;
        let bytes = fs::read(&path)?; // NotFound → 404 at the API layer
        serde_json::from_slice(&bytes)
            .map_err(|e| EngineError::Other(format!("workspace {id}: bad json: {e}")))
    }

    /// Where `who`'s tabs for a workspace are kept: one file under the workspace's `tabs`
    /// folder. The name is `who` with every byte but a lowercase ASCII letter or a digit
    /// written as `~XX`, after a fixed prefix. So it is never `.` or `..`, holds no separator,
    /// differs for names that differ (also by case, on a file system that folds it: a capital
    /// is written out), and is nothing a caller can aim elsewhere.
    ///
    /// A name too long for one file name continues into folders, a piece at a time, so a long
    /// subject from an identity provider still has its own tabs. Past [`MAX_CALLER_NAME`] this
    /// store keeps none for it.
    fn tabs_json(&self, id: &str, who: &str) -> Result<PathBuf> {
        if who.len() > MAX_CALLER_NAME {
            return Err(no_tabs_kept());
        }
        let mut name = String::with_capacity(who.len() + 8);
        name.push_str("u-");
        for b in who.bytes() {
            if b.is_ascii_lowercase() || b.is_ascii_digit() {
                name.push(b as char);
            } else {
                name.push_str(&format!("~{b:02X}"));
            }
        }
        let mut path = self.ws_dir(id)?.join("tabs");
        // The name is ASCII, so any cut is on a character. A folder's name has no `.` in it
        // and a file's ends in `.json`, so no name's folder is another name's file.
        let mut pieces = name.as_bytes().chunks(MAX_TABS_FILE_STEM).peekable();
        while let Some(piece) = pieces.next() {
            let piece = String::from_utf8_lossy(piece);
            if pieces.peek().is_some() {
                path.push(piece.as_ref());
            } else {
                path.push(format!("{piece}.json"));
            }
        }
        Ok(path)
    }

    fn load_tabs(&self, id: &str, who: &str) -> Result<TabSet> {
        let path = self.tabs_json(id, who)?;
        match fs::read(&path) {
            Ok(bytes) => serde_json::from_slice(&bytes)
                .map_err(|e| EngineError::Other(format!("workspace {id}: bad tabs json: {e}"))),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                self.load(id)?; // no tabs yet, but the workspace must exist
                Ok(TabSet::never_saved())
            }
            Err(e) => Err(e.into()),
        }
    }

    fn store_def(&self, ws: &Workspace) -> Result<()> {
        let dir = self.ws_dir(&ws.id)?;
        fs::create_dir_all(&dir)?;
        let bytes = serde_json::to_vec_pretty(ws).map_err(|e| EngineError::Other(e.to_string()))?;
        write_atomic(&dir.join("workspace.json"), &bytes)
    }
}

impl WorkspaceStore for LocalStore {
    fn list(&self) -> Result<Vec<WorkspaceMeta>> {
        let mut out = Vec::new();
        let Ok(entries) = fs::read_dir(self.workspaces_dir()) else {
            return Ok(out);
        };
        for e in entries.flatten() {
            if !e.path().is_dir() {
                continue;
            }
            let id = e.file_name().to_string_lossy().to_string();
            if let Ok(ws) = self.load(&id) {
                out.push(WorkspaceMeta {
                    id: ws.id,
                    name: ws.name,
                    created_at_ms: ws.created_at_ms,
                    updated_at_ms: ws.updated_at_ms,
                    connection_count: ws.connections.len(),
                    query_count: ws.saved_queries.len(),
                });
            }
        }
        out.sort_by_key(|a| std::cmp::Reverse(a.updated_at_ms));
        Ok(out)
    }

    fn create(&self, name: &str) -> Result<Workspace> {
        let now = now_ms();
        let ws = Workspace {
            id: new_id("ws"),
            name: name.trim().to_string(),
            created_at_ms: now,
            updated_at_ms: now,
            connections: Vec::new(),
            saved_queries: Vec::new(),
            tabs: Vec::new(),
            variables: Vec::new(),
            notes: None,
        };
        self.store_def(&ws)?;
        Ok(ws)
    }

    fn get(&self, id: &str) -> Result<Workspace> {
        self.load(id)
    }

    fn save_if(&self, id: &str, incoming: &Workspace, expected: Option<u64>) -> Result<Workspace> {
        // The compare and the write sit under the workspace's one lock, which is what makes
        // them a single step for every writer in this process.
        let lock = self.ws_lock(id);
        let _g = lock.lock().unwrap_or_else(|e| e.into_inner());
        let existing = self.load(id)?; // 404 if missing
        if let Some(version) = expected {
            if version != existing.updated_at_ms {
                return Err(stale_save(id, version, existing.updated_at_ms));
            }
        }
        let ws = Workspace {
            id: existing.id, // the path id is authoritative; the body can't rename the dir
            name: incoming.name.trim().to_string(),
            created_at_ms: existing.created_at_ms,
            // Strictly after the version it replaces: the clock alone repeats within a
            // millisecond and can step back, and a version that repeats would let a stale
            // save through.
            updated_at_ms: now_ms().max(existing.updated_at_ms.saturating_add(1)),
            connections: incoming.connections.clone(),
            saved_queries: incoming.saved_queries.clone(),
            tabs: incoming.tabs.clone(),
            variables: incoming.variables.clone(),
            // A document that says nothing of notes is from a client that does not know
            // them: what is stored stays. See [`Workspace::notes`].
            notes: incoming.notes.clone().or(existing.notes),
        };
        self.store_def(&ws)?;
        Ok(ws)
    }

    fn delete(&self, id: &str) -> Result<()> {
        let lock = self.ws_lock(id);
        let _g = lock.lock().unwrap_or_else(|e| e.into_inner());
        let dir = self.ws_dir(id)?;
        if dir.is_dir() {
            fs::remove_dir_all(&dir)?;
        }
        Ok(())
    }

    fn history(&self, id: &str) -> Result<Vec<RunRecord>> {
        let path = self.ws_dir(id)?.join("history.jsonl");
        let Ok(text) = fs::read_to_string(&path) else {
            // No history file yet, but the workspace must exist.
            self.load(id)?;
            return Ok(Vec::new());
        };
        let mut out = Vec::new();
        for line in text.lines().filter(|l| !l.trim().is_empty()) {
            if let Ok(rec) = serde_json::from_str::<RunRecord>(line) {
                out.push(rec);
            }
        }
        out.reverse(); // newest first
        Ok(out)
    }

    fn append_run(&self, id: &str, rec: &RunRecord, result: Option<&RowBatch>) -> Result<()> {
        let lock = self.ws_lock(id);
        let _g = lock.lock().unwrap_or_else(|e| e.into_inner());
        let dir = self.ws_dir(id)?;
        if !dir.is_dir() {
            self.load(id)?; // 404 if the workspace doesn't exist
        }
        if let Some(rb) = result {
            let results = dir.join("results");
            fs::create_dir_all(&results)?;
            let bytes = crate::render::to_parquet(rb)?;
            write_atomic(
                &results.join(format!("{}.parquet", safe_id(&rec.id)?)),
                &bytes,
            )?;
        }
        let mut line = serde_json::to_string(rec).map_err(|e| EngineError::Other(e.to_string()))?;
        line.push('\n');
        use std::io::Write;
        let mut f = fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(dir.join("history.jsonl"))?;
        f.write_all(line.as_bytes())?;
        Ok(())
    }

    fn run_result(&self, id: &str, run_id: &str, offset: usize, limit: usize) -> Result<RowBatch> {
        let path = self
            .ws_dir(id)?
            .join("results")
            .join(format!("{}.parquet", safe_id(run_id)?));
        read_parquet_window(&path, offset, limit)
    }

    fn put_result_bytes(&self, id: &str, run_id: &str, parquet: &[u8]) -> Result<()> {
        // Parse-validate BEFORE storing: a bad upload must never poison the cache. (This also
        // rejects non-Parquet bytes outright — cheap for the bounded result sizes we cache.)
        parquet_window_from_bytes(parquet, 0, 1)
            .map_err(|e| EngineError::Other(format!("not a valid Parquet result: {e}")))?;
        let lock = self.ws_lock(id);
        let _g = lock.lock().unwrap_or_else(|e| e.into_inner());
        self.load(id)?; // 404 if the workspace doesn't exist
        let results = self.ws_dir(id)?.join("results");
        fs::create_dir_all(&results)?;
        write_atomic(
            &results.join(format!("{}.parquet", safe_id(run_id)?)),
            parquet,
        )
    }

    fn run_result_bytes(&self, id: &str, run_id: &str) -> Result<Vec<u8>> {
        let path = self
            .ws_dir(id)?
            .join("results")
            .join(format!("{}.parquet", safe_id(run_id)?));
        Ok(fs::read(&path)?) // NotFound → 404 at the API layer
    }

    fn has_result(&self, id: &str, run_id: &str) -> Result<bool> {
        let path = self
            .ws_dir(id)?
            .join("results")
            .join(format!("{}.parquet", safe_id(run_id)?));
        // Anything at the name is a result, one that would not read as Parquet included.
        match fs::symlink_metadata(&path) {
            Ok(_) => Ok(true),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(false),
            Err(e) => Err(e.into()),
        }
    }

    fn export(&self, id: &str) -> Result<WorkspaceBundle> {
        let workspace = self.load(id)?;
        Ok(WorkspaceBundle {
            bundle_version: bundle_version_for(&workspace),
            workspace,
            history: self.history(id)?,
        })
    }

    fn tabs(&self, id: &str, who: &str) -> Result<TabSet> {
        self.load_tabs(id, who)
    }

    fn save_tabs(
        &self,
        id: &str,
        who: &str,
        tabs: &[Tab],
        expected: Option<u64>,
    ) -> Result<TabSet> {
        // Under the workspace's lock, as a save of the document is: the compare and the write
        // are one step, and a delete cannot land between them.
        let lock = self.ws_lock(id);
        let _g = lock.lock().unwrap_or_else(|e| e.into_inner());
        let existing = self.load_tabs(id, who)?; // 404 if the workspace is missing
        if let Some(version) = expected {
            if version != existing.updated_at_ms {
                return Err(EngineError::Conflict(format!(
                    "the open tabs of workspace {id} have changed since they were loaded: the \
                     save names version {version} and they are at {}. Nothing was written",
                    existing.updated_at_ms
                )));
            }
        }
        let set = TabSet {
            tabs: Some(tabs.to_vec()),
            updated_at_ms: now_ms().max(existing.updated_at_ms.saturating_add(1)),
        };
        let path = self.tabs_json(id, who)?;
        if let Some(dir) = path.parent() {
            fs::create_dir_all(dir)?;
        }
        let bytes = serde_json::to_vec(&set).map_err(|e| EngineError::Other(e.to_string()))?;
        write_atomic(&path, &bytes)?;
        Ok(set)
    }

    fn import(&self, bundle: &WorkspaceBundle) -> Result<Workspace> {
        if bundle.bundle_version > BUNDLE_VERSION {
            return Err(EngineError::Other(format!(
                "workspace bundle version {} is newer than supported ({BUNDLE_VERSION}) — upgrade Lakeleto",
                bundle.bundle_version
            )));
        }
        let now = now_ms();
        // A fresh id (never trust the bundle's id as a path) and fresh timestamps.
        let ws = Workspace {
            id: new_id("ws"),
            name: bundle.workspace.name.trim().to_string(),
            created_at_ms: now,
            updated_at_ms: now,
            connections: bundle.workspace.connections.clone(),
            saved_queries: bundle.workspace.saved_queries.clone(),
            tabs: bundle.workspace.tabs.clone(),
            variables: bundle.workspace.variables.clone(),
            notes: bundle.workspace.notes.clone(),
        };
        self.store_def(&ws)?;
        // Re-attach history, but the cached result files did not travel in the bundle, so mark the
        // records uncached (they remain a re-runnable record, just not re-openable).
        if !bundle.history.is_empty() {
            let dir = self.ws_dir(&ws.id)?;
            let mut buf = String::new();
            for rec in bundle.history.iter().rev() {
                let mut r = rec.clone();
                r.cached = false;
                let line =
                    serde_json::to_string(&r).map_err(|e| EngineError::Other(e.to_string()))?;
                buf.push_str(&line);
                buf.push('\n');
            }
            write_atomic(&dir.join("history.jsonl"), buf.as_bytes())?;
        }
        Ok(ws)
    }
}

// ---- helpers --------------------------------------------------------------------------

/// `text` with each `{{key}}` replaced by its variable's value, as the web app replaces them: the
/// key is letters, digits, `_`, `.` and `-`, with spaces allowed inside the braces (`{{ city }}`),
/// and a value is put in as it is, never resolved again. A `{{` that does not open such a key is
/// text. `Err` names every key no variable sets, once each, in order: the server runs a saved
/// query only as its author would have, never with a `{{key}}` left in it.
pub fn resolve_vars(text: &str, vars: &[Variable]) -> std::result::Result<String, Vec<String>> {
    let mut out = String::with_capacity(text.len());
    let mut unknown: Vec<String> = Vec::new();
    let mut rest = text;
    while let Some(at) = rest.find("{{") {
        out.push_str(&rest[..at]);
        let after = &rest[at + 2..];
        // Space as the web app's `\s` reads it: any Unicode white space, a no-break space too.
        let inner = after.trim_start();
        let key_len = inner
            .find(|c: char| !(c.is_ascii_alphanumeric() || c == '_' || c == '.' || c == '-'))
            .unwrap_or(inner.len());
        let tail = inner[key_len..].trim_start();
        if key_len > 0 && tail.starts_with("}}") {
            let key = &inner[..key_len];
            // The last variable of a key wins, as it does in the web app's map.
            match vars.iter().rev().find(|v| v.key == key) {
                Some(v) => out.push_str(&v.value),
                None => {
                    if !unknown.iter().any(|k| k == key) {
                        unknown.push(key.to_string());
                    }
                }
            }
            rest = &tail[2..];
        } else {
            // Not a variable: keep the first brace and look again from the next character, so
            // `{{{x}}` is a brace and then `{{x}}`, as the web app's pattern reads it.
            out.push('{');
            rest = &rest[at + 1..];
        }
    }
    out.push_str(rest);
    if unknown.is_empty() {
        Ok(out)
    } else {
        Err(unknown)
    }
}

/// Reject ids that aren't safe to use as a path component (defends the store against traversal via
/// caller-supplied workspace/run ids).
fn safe_id(id: &str) -> Result<&str> {
    let ok = !id.is_empty()
        && id.len() <= 128
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_');
    if ok {
        Ok(id)
    } else {
        Err(EngineError::Other(format!("invalid id: {id:?}")))
    }
}

fn new_id(prefix: &str) -> String {
    static CTR: AtomicU64 = AtomicU64::new(0);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let c = CTR.fetch_add(1, Ordering::Relaxed);
    format!("{prefix}-{nanos:x}-{c:x}")
}

/// A fresh, unique run id (for a [`RunRecord`] before [`WorkspaceStore::append_run`]).
pub fn new_run_id() -> String {
    new_id("run")
}

/// Milliseconds since the Unix epoch — the timestamp unit used throughout the workspace model.
pub fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// The default home dir: `$LAKELETO_HOME`, else `$HOME/.lakeleto` (unix) / `%USERPROFILE%\.lakeleto`
/// (windows), else a temp fallback so the store always has somewhere to live.
pub(crate) fn default_home() -> PathBuf {
    if let Some(h) = std::env::var_os("LAKELETO_HOME") {
        return PathBuf::from(h);
    }
    let base = std::env::var_os("HOME")
        .or_else(|| std::env::var_os("USERPROFILE"))
        .map(PathBuf::from)
        .unwrap_or_else(std::env::temp_dir);
    base.join(".lakeleto")
}

/// Atomic write via a unique temp file + rename, so a crash mid-write can't corrupt the target.
fn write_atomic(path: &Path, bytes: &[u8]) -> Result<()> {
    let tmp = path.with_extension(format!("tmp-{}", new_id("t")));
    fs::write(&tmp, bytes)?;
    fs::rename(&tmp, path)?;
    Ok(())
}

/// Read an `offset..offset+limit` window from a cached-result Parquet file into a [`RowBatch`].
fn read_parquet_window(path: &Path, offset: usize, limit: usize) -> Result<RowBatch> {
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    let file = fs::File::open(path)?; // NotFound → 404
    let builder = ParquetRecordBatchReaderBuilder::try_new(file).map_err(EngineError::parquet)?;
    collect_parquet_window(builder, offset, limit)
}

/// A row window over an in-memory Parquet file — the sync path's counterpart to
/// [`read_parquet_window`]: a `RemoteStore` downloads a cached result's raw bytes and windows
/// them locally, and `put_result_bytes` uses it to parse-validate an upload.
pub fn parquet_window_from_bytes(parquet: &[u8], offset: usize, limit: usize) -> Result<RowBatch> {
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    let bytes = bytes::Bytes::copy_from_slice(parquet);
    let builder = ParquetRecordBatchReaderBuilder::try_new(bytes).map_err(EngineError::parquet)?;
    collect_parquet_window(builder, offset, limit)
}

fn collect_parquet_window<T: parquet::file::reader::ChunkReader + 'static>(
    mut builder: parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder<T>,
    offset: usize,
    limit: usize,
) -> Result<RowBatch> {
    let schema = builder.schema().clone();
    let bs = limit.clamp(1, 8192);
    builder = builder.with_batch_size(bs);
    if offset > 0 {
        builder = builder.with_offset(offset);
    }
    builder = builder.with_limit(limit);
    let reader = builder.build().map_err(EngineError::parquet)?;
    let mut batches = Vec::new();
    let mut rows = 0usize;
    for b in reader {
        let b = b.map_err(EngineError::arrow)?;
        rows += b.num_rows();
        batches.push(b);
        if rows >= limit {
            break;
        }
    }
    Ok(RowBatch { schema, batches })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn vars(pairs: &[(&str, &str)]) -> Vec<Variable> {
        pairs
            .iter()
            .map(|(k, v)| Variable {
                key: k.to_string(),
                value: v.to_string(),
            })
            .collect()
    }

    #[test]
    fn resolve_vars_replaces_keys_as_the_web_app_does() {
        let v = vars(&[("city", "Oslo"), ("db.host", "h-1"), ("n", "{{city}}")]);
        assert_eq!(
            resolve_vars("WHERE city = '{{city}}' AND x = '{{ city }}'", &v).unwrap(),
            "WHERE city = 'Oslo' AND x = 'Oslo'"
        );
        assert_eq!(
            resolve_vars("pg://{{db.host}}/t", &v).unwrap(),
            "pg://h-1/t"
        );
        // A value goes in as it is: never resolved a second time.
        assert_eq!(resolve_vars("{{n}}", &v).unwrap(), "{{city}}");
        // Not a key: text, kept.
        assert_eq!(
            resolve_vars("{ {city}} {{}} {{a b}} {{city", &v).unwrap(),
            "{ {city}} {{}} {{a b}} {{city"
        );
        assert_eq!(resolve_vars("{{{city}}}", &v).unwrap(), "{Oslo}");
        assert_eq!(resolve_vars("no braces", &[]).unwrap(), "no braces");
        // Two variables of one key: the last, as the web app's map keeps the last it is given.
        let twice = vars(&[("city", "Oslo"), ("city", "Lima")]);
        assert_eq!(resolve_vars("{{city}}", &twice).unwrap(), "Lima");
        // Any white space inside the braces, as `\s` matches it: a no-break space, a form feed.
        assert_eq!(resolve_vars("{{\u{a0}city\u{c} }}", &v).unwrap(), "Oslo");
    }

    #[test]
    fn resolve_vars_names_every_key_no_variable_sets_once() {
        let v = vars(&[("city", "Oslo")]);
        assert_eq!(
            resolve_vars("{{from}} {{city}} {{to}} {{from}}", &v).unwrap_err(),
            vec!["from".to_string(), "to".to_string()]
        );
    }
    use arrow_array::{Int64Array, RecordBatch};
    use arrow_schema::{DataType, Field, Schema};
    use std::sync::Arc;

    fn store() -> (tempfile::TempDir, LocalStore) {
        let dir = tempfile::tempdir().unwrap();
        let store = LocalStore::at(dir.path()).unwrap();
        (dir, store)
    }

    /// Whether a run has a result is told by its name alone: a file that would not read as
    /// Parquet is a result, and nothing is decoded to say so.
    #[test]
    fn has_result_is_told_without_reading_the_result() {
        let (dir, s) = store();
        let ws = s.create("w").unwrap();
        assert!(!s.has_result(&ws.id, "run-1").unwrap());
        let results = dir.path().join("workspaces").join(&ws.id).join("results");
        fs::create_dir_all(&results).unwrap();
        fs::write(results.join("run-1.parquet"), b"not parquet").unwrap();
        assert!(s.has_result(&ws.id, "run-1").unwrap());
        assert!(
            s.run_result(&ws.id, "run-1", 0, 1).is_err(),
            "it would not decode"
        );
        assert!(!s.has_result(&ws.id, "run-2").unwrap());
        assert!(
            s.has_result(&ws.id, "../x").is_err(),
            "an id that names no file"
        );
    }

    fn sample_batch() -> RowBatch {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int64Array::from(vec![1_i64, 2, 3])) as _],
        )
        .unwrap();
        RowBatch {
            schema,
            batches: vec![batch],
        }
    }

    #[test]
    fn create_get_save_delete_round_trip() {
        let (_d, s) = store();
        let mut ws = s.create("My Lakehouse").unwrap();
        assert_eq!(ws.name, "My Lakehouse");
        assert_eq!(s.get(&ws.id).unwrap().name, "My Lakehouse");

        ws.connections.push(Connection {
            id: "c1".into(),
            label: "events".into(),
            path: "/data/events.parquet".into(),
            format: None,
            description: Some("event stream".into()),
            pinned: true,
        });
        ws.saved_queries.push(SavedQuery {
            id: "q1".into(),
            name: "recent".into(),
            sql: "SELECT * FROM t WHERE city = '{{city}}'".into(),
            connection_id: Some("c1".into()),
            description: None,
            folder: Some("dashboards".into()),
            pinned: false,
            flatten: None,
            json_path: None,
            viz: Some(serde_json::json!({ "view": "chart", "chart": { "kind": "bar", "x": "city", "y": "n" } })),
        });
        ws.variables.push(Variable {
            key: "city".into(),
            value: "London".into(),
        });
        let saved = s.save(&ws.id, &ws).unwrap();
        assert_eq!(saved.connections.len(), 1);
        assert!(saved.updated_at_ms >= saved.created_at_ms);
        // The new organizational fields round-trip through a reload.
        let reloaded = s.get(&ws.id).unwrap();
        // A saved query's chart settings come back as they went in.
        assert_eq!(
            reloaded.saved_queries[0].viz.as_ref().unwrap()["chart"]["kind"],
            "bar"
        );
        assert_eq!(reloaded.connections[0].label, "events");
        assert!(reloaded.connections[0].pinned);
        assert_eq!(
            reloaded.connections[0].description.as_deref(),
            Some("event stream")
        );
        assert_eq!(
            reloaded.saved_queries[0].folder.as_deref(),
            Some("dashboards")
        );
        assert_eq!(reloaded.variables[0].key, "city");
        assert_eq!(reloaded.variables[0].value, "London");

        assert_eq!(s.list().unwrap().len(), 1);
        s.delete(&ws.id).unwrap();
        assert!(s.get(&ws.id).is_err());
        assert_eq!(s.list().unwrap().len(), 0);
    }

    #[test]
    fn history_and_cached_result_round_trip() {
        let (_d, s) = store();
        let ws = s.create("hist").unwrap();
        let run = RunRecord {
            id: new_id("run"),
            at_ms: now_ms(),
            sql: Some("SELECT * FROM t".into()),
            source_path: "/data/t.parquet".into(),
            format: None,
            status: RunStatus::Ok,
            error: None,
            row_count: Some(3),
            duration_ms: 5,
            cached: true,
            flatten: None,
            json_path: None,
            truncated: Some(false),
        };
        s.append_run(&ws.id, &run, Some(&sample_batch())).unwrap();

        let hist = s.history(&ws.id).unwrap();
        assert_eq!(hist.len(), 1);
        assert_eq!(hist[0].id, run.id);
        assert_eq!(hist[0].row_count, Some(3));

        let rb = s.run_result(&ws.id, &run.id, 0, 10).unwrap();
        assert_eq!(rb.num_rows(), 3);
        // A missing run result is a NotFound (→ 404), not a panic.
        assert!(s.run_result(&ws.id, "run-nope", 0, 10).is_err());
    }

    #[test]
    fn export_import_mints_fresh_id() {
        let (_d, s) = store();
        let ws = s.create("exp").unwrap();
        s.append_run(
            &ws.id,
            &RunRecord {
                id: new_id("run"),
                at_ms: now_ms(),
                sql: None,
                source_path: "/data/t.parquet".into(),
                format: Some("parquet".into()),
                status: RunStatus::Ok,
                error: None,
                row_count: Some(3),
                duration_ms: 1,
                cached: true,
                flatten: None,
                json_path: None,
                truncated: Some(false),
            },
            Some(&sample_batch()),
        )
        .unwrap();

        let bundle = s.export(&ws.id).unwrap();
        // No notes, so the oldest version that holds it: one every Lakeleto imports.
        assert_eq!(bundle.bundle_version, 1);
        assert_eq!(bundle.history.len(), 1);

        let imported = s.import(&bundle).unwrap();
        assert_ne!(imported.id, ws.id, "import mints a fresh id");
        assert_eq!(imported.name, "exp");
        // History travels; cached results do not (marked uncached, re-runnable).
        let ih = s.history(&imported.id).unwrap();
        assert_eq!(ih.len(), 1);
        assert!(!ih[0].cached);
    }

    #[test]
    fn ids_are_path_safe() {
        let (_d, s) = store();
        assert!(s.get("../../etc/passwd").is_err());
        assert!(s.run_result("ws", "../evil", 0, 1).is_err());
    }
    // ---- a save that cannot silently lose work (N0) ----

    fn tab(id: &str) -> Tab {
        Tab {
            id: id.into(),
            kind: "data".into(),
            ref_id: id.into(),
            view: serde_json::Value::Null,
        }
    }

    #[test]
    fn a_save_holding_a_stale_version_is_refused_and_the_first_writer_s_tabs_remain() {
        let (_d, s) = store();
        let ws = s.create("shared").unwrap();
        // Two clients load the same version.
        let (mut a, mut b) = (s.get(&ws.id).unwrap(), s.get(&ws.id).unwrap());
        a.tabs = vec![tab("a1"), tab("a2")];
        let saved = s.save_if(&ws.id, &a, Some(a.updated_at_ms)).unwrap();
        assert!(saved.updated_at_ms > ws.updated_at_ms);

        b.tabs = vec![tab("b1")];
        let err = s.save_if(&ws.id, &b, Some(b.updated_at_ms)).unwrap_err();
        assert!(matches!(err, EngineError::Conflict(_)), "{err:?}");
        assert!(err.to_string().contains("changed since"), "{err}");
        let now = s.get(&ws.id).unwrap();
        let ids: Vec<&str> = now.tabs.iter().map(|t| t.id.as_str()).collect();
        assert_eq!(ids, ["a1", "a2"], "the first writer's tabs are still there");
        assert_eq!(
            now.updated_at_ms, saved.updated_at_ms,
            "a refused save writes nothing"
        );

        // Holding the current version, the second client saves.
        let ok = s.save_if(&ws.id, &b, Some(now.updated_at_ms)).unwrap();
        assert_eq!(ok.tabs.len(), 1);
    }

    #[test]
    fn a_save_naming_no_version_is_taken_as_it_always_was() {
        let (_d, s) = store();
        let ws = s.create("solo").unwrap();
        let mut a = s.get(&ws.id).unwrap();
        a.name = "first".into();
        s.save(&ws.id, &a).unwrap();
        // The document still says the version it was loaded at: with no precondition that is
        // not compared, as an older client's save is not.
        a.name = "second".into();
        assert_eq!(s.save(&ws.id, &a).unwrap().name, "second");
        assert_eq!(s.save_if(&ws.id, &a, None).unwrap().name, "second");
    }

    #[test]
    fn every_save_moves_the_version_forward_even_within_a_millisecond() {
        let (_d, s) = store();
        let ws = s.create("fast").unwrap();
        let mut last = ws.updated_at_ms;
        // Far more saves than milliseconds pass: a version taken from the clock alone repeats.
        for _ in 0..200 {
            let doc = s.get(&ws.id).unwrap();
            let saved = s.save(&ws.id, &doc).unwrap();
            assert!(
                saved.updated_at_ms > last,
                "{} then {}",
                last,
                saved.updated_at_ms
            );
            last = saved.updated_at_ms;
        }
    }

    #[test]
    fn of_many_saves_holding_one_version_exactly_one_wins() {
        let (_d, s) = store();
        let s = std::sync::Arc::new(s);
        let ws = s.create("raced").unwrap();
        let version = ws.updated_at_ms;
        let wins: usize = std::thread::scope(|scope| {
            let handles: Vec<_> = (0..16)
                .map(|i| {
                    let (s, mut doc) = (s.clone(), ws.clone());
                    scope.spawn(move || {
                        doc.name = format!("writer {i}");
                        match s.save_if(&doc.id, &doc, Some(version)) {
                            Ok(_) => 1,
                            Err(EngineError::Conflict(_)) => 0,
                            Err(e) => panic!("{e}"),
                        }
                    })
                })
                .collect();
            handles.into_iter().map(|h| h.join().unwrap()).sum()
        });
        assert_eq!(wins, 1);
    }
    // ---- open tabs are each caller's own (protocol 1.16) ----

    #[test]
    fn a_callers_tabs_are_theirs_and_leave_the_shared_document_alone() {
        let (_d, s) = store();
        let ws = s.create("shared").unwrap();
        // Never saved is told apart from saved empty: `None`, at version 0.
        let none = s.tabs(&ws.id, "alice").unwrap();
        assert_eq!((none.tabs, none.updated_at_ms), (None, 0));

        let mine = s
            .save_tabs(&ws.id, "alice", &[tab("a1"), tab("a2")], Some(0))
            .unwrap();
        assert!(mine.updated_at_ms > 0);
        assert_eq!(mine.tabs.as_ref().unwrap().len(), 2);
        // Bob sees none of them, and saves his own beside them.
        assert_eq!(s.tabs(&ws.id, "bob").unwrap().tabs, None);
        s.save_tabs(&ws.id, "bob", &[tab("b1")], Some(0)).unwrap();
        let alice = s.tabs(&ws.id, "alice").unwrap();
        let ids: Vec<&str> = alice
            .tabs
            .as_ref()
            .unwrap()
            .iter()
            .map(|t| t.id.as_str())
            .collect();
        assert_eq!(ids, ["a1", "a2"]);

        // The shared document did not move: not its tabs, and not its version, so nobody's
        // guarded save of it is refused because somebody clicked a tab.
        let doc = s.get(&ws.id).unwrap();
        assert!(doc.tabs.is_empty());
        assert_eq!(doc.updated_at_ms, ws.updated_at_ms);
        s.save_if(&ws.id, &doc, Some(ws.updated_at_ms)).unwrap();
        // And a save of the document leaves everyone's tabs where they were.
        assert_eq!(
            s.tabs(&ws.id, "alice").unwrap().updated_at_ms,
            mine.updated_at_ms
        );
    }

    #[test]
    fn a_stale_tab_save_is_refused_and_closing_every_tab_sticks() {
        let (_d, s) = store();
        let ws = s.create("two windows").unwrap();
        let first = s.save_tabs(&ws.id, "alice", &[tab("a1")], Some(0)).unwrap();
        // A second window of the same person, still at "never saved".
        let err = s
            .save_tabs(&ws.id, "alice", &[tab("x")], Some(0))
            .unwrap_err();
        assert!(matches!(err, EngineError::Conflict(_)), "{err:?}");
        assert!(err.to_string().contains("changed since"), "{err}");
        assert_eq!(
            s.tabs(&ws.id, "alice").unwrap(),
            first,
            "a refused save writes nothing"
        );

        // Saved empty is a state of its own, at a later version: it is not "never saved".
        let closed = s
            .save_tabs(&ws.id, "alice", &[], Some(first.updated_at_ms))
            .unwrap();
        assert_eq!(closed.tabs, Some(Vec::new()));
        assert!(closed.updated_at_ms > first.updated_at_ms);
        assert_eq!(s.tabs(&ws.id, "alice").unwrap().tabs, Some(Vec::new()));
        // No version named: taken, as a document save is.
        let mut last = closed.updated_at_ms;
        for _ in 0..50 {
            let saved = s.save_tabs(&ws.id, "alice", &[tab("t")], None).unwrap();
            assert!(
                saved.updated_at_ms > last,
                "every save moves the version forward"
            );
            last = saved.updated_at_ms;
        }
    }

    #[test]
    fn a_callers_name_is_only_ever_a_file_name_inside_the_workspace() {
        let (d, s) = store();
        let ws = s.create("names").unwrap();
        let outside = d.path().join("outside-marker");
        fs::write(&outside, "untouched").unwrap();
        // Names a path would read as something else, and names that differ only by what an
        // encoding might fold together. Each is its own tab set.
        let names = [
            "",
            ".",
            "..",
            "../x",
            "../../outside-marker",
            "a/b",
            "a\\b",
            "a@b.c",
            "A@B.C",
            "a~40b",
            "u-",
            "auth0|5f7c",
            "naïve",
            "with space",
            "a\0b",
        ];
        for (i, who) in names.iter().enumerate() {
            let t = [tab(&format!("t{i}"))];
            s.save_tabs(&ws.id, who, &t, Some(0))
                .unwrap_or_else(|e| panic!("{who:?}: {e}"));
        }
        for (i, who) in names.iter().enumerate() {
            let got = s.tabs(&ws.id, who).unwrap().tabs.unwrap();
            assert_eq!(got[0].id, format!("t{i}"), "{who:?} reads its own");
        }
        assert_eq!(fs::read_to_string(&outside).unwrap(), "untouched");
        // Everything written is a plain file directly under the workspace's `tabs` folder.
        let dir = d.path().join("workspaces").join(&ws.id).join("tabs");
        let files: Vec<_> = fs::read_dir(&dir).unwrap().map(|e| e.unwrap()).collect();
        assert_eq!(files.len(), names.len());
        assert!(files.iter().all(|f| f.file_type().unwrap().is_file()));
        assert_eq!(
            fs::read_dir(d.path().join("workspaces")).unwrap().count(),
            1
        );

        // A long name, as an identity provider's subject can be, has its own tabs too, apart
        // from a name one byte longer and from its own first 200 bytes.
        let long = "S".repeat(255);
        for (i, who) in [long.clone(), format!("{long}x"), long[..66].to_string()]
            .iter()
            .enumerate()
        {
            s.save_tabs(&ws.id, who, &[tab(&format!("long{i}"))], Some(0))
                .unwrap();
        }
        assert_eq!(s.tabs(&ws.id, &long).unwrap().tabs.unwrap()[0].id, "long0");
        assert_eq!(
            s.tabs(&ws.id, &format!("{long}x")).unwrap().tabs.unwrap()[0].id,
            "long1"
        );
        assert_eq!(
            s.tabs(&ws.id, &long[..66]).unwrap().tabs.unwrap()[0].id,
            "long2"
        );
        assert_eq!(
            s.tabs(&ws.id, names[1]).unwrap().tabs.unwrap()[0].id,
            "t1",
            "the short ones still read"
        );
        // Past the cap, this store keeps no tabs for the name, and says so.
        let huge = "x".repeat(MAX_CALLER_NAME + 1);
        for r in [
            s.tabs(&ws.id, &huge).map(|_| ()),
            s.save_tabs(&ws.id, &huge, &[], None).map(|_| ()),
        ] {
            assert!(
                matches!(r, Err(EngineError::UnsupportedOperation { .. })),
                "{r:?}"
            );
        }
        // No workspace, no tabs; and deleting the workspace deletes everyone's.
        for r in [
            s.tabs("ws-nope", "alice").map(|_| ()),
            s.save_tabs("ws-nope", "alice", &[], None).map(|_| ()),
        ] {
            assert!(
                matches!(r, Err(EngineError::Io(ref e)) if e.kind() == std::io::ErrorKind::NotFound),
                "{r:?}"
            );
        }
        s.delete(&ws.id).unwrap();
        assert!(!dir.exists());
        assert!(s.tabs(&ws.id, "alice").is_err());
    }
    // ---- notes (protocol 1.17) ----

    fn note(id: &str, body: &str) -> Note {
        serde_json::from_value(serde_json::json!({
            "id": id, "title": format!("about {id}"), "body_md": body,
            "created_at_ms": 5, "updated_at_ms": 6,
        }))
        .unwrap()
    }

    #[test]
    fn notes_are_kept_with_the_workspace_and_a_field_this_build_does_not_know_survives() {
        let (_d, s) = store();
        let ws = s.create("documented").unwrap();
        assert_eq!(ws.notes, None, "a workspace starts with no notes");
        let mut doc = s.get(&ws.id).unwrap();
        let mut n = note("n1", "See [the query](lakeleto:query/q1) and `city`.");
        n.folder = Some("runbook".into());
        n.pinned = true;
        // A field a later build adds (the plan's `anchors`) is carried, not dropped.
        n.more.insert(
            "anchors".into(),
            serde_json::json!([{ "conn": "c1", "column": "city" }]),
        );
        doc.notes = Some(vec![n.clone(), note("n2", "")]);
        let saved = s.save(&ws.id, &doc).unwrap();
        assert_eq!(saved.notes.as_ref().unwrap().len(), 2);
        let back = s.get(&ws.id).unwrap().notes.unwrap();
        assert_eq!(back[0], n);
        assert_eq!(back[0].more["anchors"][0]["column"], "city");
        assert_eq!(back[1].body_md, "");
        let text = fs::read_to_string(s.ws_json(&ws.id).unwrap()).unwrap();
        assert!(text.contains("\"anchors\""), "{text}");
    }

    #[test]
    fn a_save_that_says_nothing_of_notes_keeps_them_and_an_empty_list_removes_them() {
        let (_d, s) = store();
        let ws = s.create("shared with an older client").unwrap();
        let mut doc = s.get(&ws.id).unwrap();
        doc.notes = Some(vec![note("n1", "kept")]);
        s.save(&ws.id, &doc).unwrap();

        // An older client reads the document, drops the field it does not know, and saves.
        let mut older: serde_json::Value = serde_json::to_value(s.get(&ws.id).unwrap()).unwrap();
        older.as_object_mut().unwrap().remove("notes");
        older["name"] = "renamed by the older client".into();
        let older: Workspace = serde_json::from_value(older).unwrap();
        assert_eq!(older.notes, None);
        let saved = s.save(&ws.id, &older).unwrap();
        assert_eq!(saved.name, "renamed by the older client");
        assert_eq!(
            saved.notes.as_ref().unwrap()[0].body_md,
            "kept",
            "its save did not delete them"
        );
        assert_eq!(s.get(&ws.id).unwrap().notes.unwrap().len(), 1);

        // A client that knows notes and sends none has deleted them.
        let mut doc = s.get(&ws.id).unwrap();
        doc.notes = Some(Vec::new());
        assert_eq!(s.save(&ws.id, &doc).unwrap().notes, Some(Vec::new()));
        assert_eq!(s.get(&ws.id).unwrap().notes, Some(Vec::new()));
    }

    #[test]
    fn notes_cross_an_export_and_an_import_with_what_they_link_to() {
        let (_d, s) = store();
        let ws = s.create("to export").unwrap();
        // Without notes a bundle is version 1, which every Lakeleto imports.
        assert_eq!(s.export(&ws.id).unwrap().bundle_version, 1);

        let mut doc = s.get(&ws.id).unwrap();
        doc.connections.push(
            serde_json::from_value(serde_json::json!({
                "id": "c1", "label": "people", "path": "/data/people.csv"
            }))
            .unwrap(),
        );
        doc.saved_queries.push(
            serde_json::from_value(serde_json::json!({
                "id": "q1", "name": "by city", "sql": "SELECT 1", "connection_id": "c1"
            }))
            .unwrap(),
        );
        let body =
            "[query](lakeleto:query/q1), [source](lakeleto:conn/c1#city), [note](lakeleto:note/n2)";
        doc.notes = Some(vec![note("n1", body), note("n2", "the other")]);
        s.save(&ws.id, &doc).unwrap();

        // With notes it is version 2: a Lakeleto that would drop them refuses it instead.
        let bundle = s.export(&ws.id).unwrap();
        assert_eq!(bundle.bundle_version, 2);
        let imported = s.import(&bundle).unwrap();
        assert_ne!(imported.id, ws.id);
        let notes = imported.notes.unwrap();
        assert_eq!(notes[0].body_md, body);
        // What the links name is there under the same ids.
        assert_eq!(imported.saved_queries[0].id, "q1");
        assert_eq!(imported.connections[0].id, "c1");
        assert_eq!(notes[1].id, "n2");

        let mut newer = bundle.clone();
        newer.bundle_version = 3;
        let err = s.import(&newer).unwrap_err().to_string();
        assert!(err.contains("newer than supported"), "{err}");
    }
    /// What [`Second`] does when an import's second step, the tabs, is written.
    enum TabsWrite {
        Fails,
        /// Keeps none, and a teammate edits the workspace just before the document is saved.
        NoneKeptAndRaced,
    }
    /// A local store whose tabs step goes wrong.
    struct Second(LocalStore, TabsWrite, std::sync::atomic::AtomicBool);
    impl WorkspaceStore for Second {
        fn list(&self) -> Result<Vec<WorkspaceMeta>> {
            self.0.list()
        }
        fn create(&self, name: &str) -> Result<Workspace> {
            self.0.create(name)
        }
        fn get(&self, id: &str) -> Result<Workspace> {
            self.0.get(id)
        }
        fn save_if(&self, id: &str, ws: &Workspace, expected: Option<u64>) -> Result<Workspace> {
            if !self.2.swap(true, Ordering::SeqCst) {
                let mut theirs = self.0.get(id)?;
                theirs.name = "edited by a teammate".into();
                self.0.save(id, &theirs)?;
            }
            self.0.save_if(id, ws, expected)
        }
        fn delete(&self, id: &str) -> Result<()> {
            self.0.delete(id)
        }
        fn history(&self, id: &str) -> Result<Vec<RunRecord>> {
            self.0.history(id)
        }
        fn append_run(&self, id: &str, rec: &RunRecord, result: Option<&RowBatch>) -> Result<()> {
            self.0.append_run(id, rec, result)
        }
        fn run_result(&self, id: &str, run: &str, offset: usize, limit: usize) -> Result<RowBatch> {
            self.0.run_result(id, run, offset, limit)
        }
        fn put_result_bytes(&self, id: &str, run: &str, parquet: &[u8]) -> Result<()> {
            self.0.put_result_bytes(id, run, parquet)
        }
        fn run_result_bytes(&self, id: &str, run: &str) -> Result<Vec<u8>> {
            self.0.run_result_bytes(id, run)
        }
        fn has_result(&self, id: &str, run: &str) -> Result<bool> {
            self.0.has_result(id, run)
        }
        fn export(&self, id: &str) -> Result<WorkspaceBundle> {
            self.0.export(id)
        }
        fn import(&self, bundle: &WorkspaceBundle) -> Result<Workspace> {
            self.0.import(bundle)
        }
        fn save_tabs(&self, _: &str, _: &str, _: &[Tab], _: Option<u64>) -> Result<TabSet> {
            Err(match self.1 {
                TabsWrite::Fails => EngineError::Other("disk full".into()),
                TabsWrite::NoneKeptAndRaced => no_tabs_kept(),
            })
        }
    }

    #[test]
    fn an_import_whose_tabs_cannot_be_written_leaves_no_workspace_behind() {
        let (_d, s) = store();
        let mut bundle = s.export(&s.create("from").unwrap().id).unwrap();
        bundle.workspace.tabs = vec![tab("t1")];
        let (_d2, inner) = store();
        let s = Second(inner, TabsWrite::Fails, false.into());
        let err = import_with_tabs(&s, &bundle, "alice").unwrap_err();
        assert!(err.to_string().contains("disk full"), "{err}");
        assert!(
            s.list().unwrap().is_empty(),
            "a retry must not make a second copy"
        );
    }

    #[test]
    fn an_import_into_a_store_without_tabs_does_not_replace_a_teammates_edit() {
        let (_d, s) = store();
        let mut bundle = s.export(&s.create("from").unwrap().id).unwrap();
        bundle.workspace.tabs = vec![tab("t1")];
        let (_d2, inner) = store();
        let s = Second(inner, TabsWrite::NoneKeptAndRaced, false.into());
        let ws = import_with_tabs(&s, &bundle, ONE_CALLER).unwrap();
        assert_eq!(ws.name, "edited by a teammate");
        assert_eq!(ws.tabs, vec![tab("t1")]);
        assert_eq!(s.get(&ws.id).unwrap().name, "edited by a teammate");
    }
    /// A server that knows its callers must not hand one's drafts to the rest: where their
    /// tabs cannot be kept as their own, the import fails and leaves nothing.
    #[test]
    fn a_named_callers_imported_tabs_are_never_put_in_the_shared_document() {
        let (_d, s) = store();
        let mut bundle = s.export(&s.create("from").unwrap().id).unwrap();
        bundle.workspace.tabs = vec![tab("draft")];
        let huge = "x".repeat(MAX_CALLER_NAME + 1);
        let before = s.list().unwrap().len();
        let err = import_with_tabs(&s, &bundle, &huge).unwrap_err();
        assert!(
            matches!(err, EngineError::UnsupportedOperation { .. }),
            "{err:?}"
        );
        assert_eq!(s.list().unwrap().len(), before, "nothing left behind");
        // With no tabs in it there is nothing to give away, and it is imported.
        bundle.workspace.tabs.clear();
        import_with_tabs(&s, &bundle, &huge).unwrap();
    }
}
