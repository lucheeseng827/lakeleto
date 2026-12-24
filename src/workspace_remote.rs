//! `RemoteStore` — the [`WorkspaceStore`] over HTTP (`--features remote`).
//!
//! Point it at **any** server speaking the `/v1/workspaces/*` contract — another
//! `lakeleto serve`, or the hosted Lakeleto Cloud plane — and the workbench
//! persists there instead of the local `$LAKELETO_HOME`: saved connections, queries, tabs,
//! history, and cached results become shared/synced state. This is the second load-bearing
//! seam doing exactly what the first ([`RemoteEngine`](crate::engine::remote)) does for reads:
//! **a store swap, not a rewrite** — `lakeleto serve --workspace-remote <url>` wires it in and
//! nothing above the trait changes.
//!
//! Wire mapping (trait ⇄ HTTP):
//! - `list/create/get/save/delete/history/export/import` — the CRUD verbs 1:1.
//! - `append_run(rec, result)` — `POST …/history` (the record), then, when a result batch is
//!   attached, `PUT …/runs/{run_id}/result` with the Snappy-Parquet bytes.
//! - `run_result(…)` / `run_result_bytes(…)` — `GET …/runs/{run_id}/result` (raw Parquet),
//!   windowed locally via [`parquet_window_from_bytes`].
//! - `has_result(…)` — `HEAD …/runs/{run_id}/result`: its status, with no bytes sent.
//!
//! Remote error statuses map back onto the same [`EngineError`] classes the local store uses,
//! so the serving API re-derives the right HTTP status (a remote 404 stays a 404 here).

use std::io;

use serde::de::DeserializeOwned;

use crate::engine::RowBatch;
use crate::error::{EngineError, Result};
use crate::workspace::{
    parquet_window_from_bytes, RunRecord, Tab, TabSet, Workspace, WorkspaceBundle, WorkspaceMeta,
    WorkspaceStore,
};

/// A client for a remote `/v1/workspaces/*` endpoint (another `lakeleto serve` or Lakeleto Cloud).
pub struct RemoteStore {
    endpoint: String,
    token: Option<String>,
    client: reqwest::blocking::Client,
    /// Whether the far server has said it keeps notes (protocol `1.17`).
    notes_kept: std::sync::atomic::AtomicBool,
}

impl RemoteStore {
    pub fn new(endpoint: impl Into<String>, token: Option<String>) -> Self {
        Self {
            endpoint: endpoint.into(),
            token,
            client: reqwest::blocking::Client::new(),
            notes_kept: false.into(),
        }
    }

    fn url(&self, path: &str) -> String {
        format!("{}{path}", self.endpoint.trim_end_matches('/'))
    }

    /// Send with bearer auth; map non-2xx onto the same error classes the local store yields,
    /// so `ApiError` re-derives the right status when this store backs a `lakeleto serve`.
    fn send(&self, req: reqwest::blocking::RequestBuilder) -> Result<reqwest::blocking::Response> {
        let req = match &self.token {
            Some(t) => req.bearer_auth(t),
            None => req,
        };
        let resp = req
            .send()
            .map_err(|e| EngineError::Remote(format!("workspace sync: {e}")))?;
        let status = resp.status();
        if status.is_success() {
            return Ok(resp);
        }
        let msg = resp
            .json::<serde_json::Value>()
            .ok()
            .and_then(|v| v.get("error").and_then(|e| e.as_str()).map(String::from))
            .unwrap_or_else(|| format!("HTTP {status}"));
        Err(match status.as_u16() {
            404 => EngineError::Io(io::Error::new(io::ErrorKind::NotFound, msg)),
            401..=403 => EngineError::Forbidden(format!("workspace sync: {msg}")),
            // The far server's own words: this server's client is told the same thing a
            // client of that one would be.
            409 => EngineError::Conflict(msg),
            // "Not kept here", from a far server whose store has none of what was asked for: a
            // `501` to this server's client too, not a gateway failure.
            501 => EngineError::UnsupportedOperation {
                engine: "the far workspace server".into(),
                op: "do this".into(),
                hint: msg,
            },
            _ => EngineError::Remote(format!("workspace sync: {msg}")),
        })
    }

    fn get_json<T: DeserializeOwned>(&self, path: &str) -> Result<T> {
        self.send(self.client.get(self.url(path)))?
            .json()
            .map_err(|e| EngineError::Remote(format!("workspace sync: bad response: {e}")))
    }

    fn send_json<T: DeserializeOwned>(
        &self,
        method: reqwest::Method,
        path: &str,
        body: &impl serde::Serialize,
    ) -> Result<T> {
        self.send(self.client.request(method, self.url(path)).json(body))?
            .json()
            .map_err(|e| EngineError::Remote(format!("workspace sync: bad response: {e}")))
    }

    fn get_bytes(&self, path: &str) -> Result<Vec<u8>> {
        Ok(self
            .send(self.client.get(self.url(path)))?
            .bytes()
            .map_err(|e| EngineError::Remote(format!("workspace sync: bad response: {e}")))?
            .to_vec())
    }
}

#[derive(serde::Deserialize)]
struct WorkspacesEnvelope {
    workspaces: Vec<WorkspaceMeta>,
}

#[derive(serde::Deserialize)]
struct HistoryEnvelope {
    history: Vec<RunRecord>,
}

impl WorkspaceStore for RemoteStore {
    fn list(&self) -> Result<Vec<WorkspaceMeta>> {
        Ok(self
            .get_json::<WorkspacesEnvelope>("/v1/workspaces")?
            .workspaces)
    }

    fn create(&self, name: &str) -> Result<Workspace> {
        self.send_json(
            reqwest::Method::POST,
            "/v1/workspaces",
            &serde_json::json!({ "name": name }),
        )
    }

    fn get(&self, id: &str) -> Result<Workspace> {
        self.get_json(&format!("/v1/workspaces/{id}"))
    }

    /// The precondition goes to the far server as `If-Match`, and its refusal comes back as
    /// the same conflict a local store gives. A far server before protocol `1.15` does not
    /// read the header and takes the save, and nothing here can tell: the guard is as good as
    /// the far server.
    fn save_if(&self, id: &str, ws: &Workspace, expected: Option<u64>) -> Result<Workspace> {
        let sent = ws.notes.as_ref().is_some_and(|n| !n.is_empty());
        if sent {
            self.far_keeps_notes()?;
        }
        let mut req = self
            .client
            .put(self.url(&format!("/v1/workspaces/{id}")))
            .json(ws);
        if let Some(version) = expected {
            req = req.header(reqwest::header::IF_MATCH, format!("\"{version}\""));
        }
        let saved: Workspace = self
            .send(req)?
            .json()
            .map_err(|e| EngineError::Remote(format!("workspace sync: bad response: {e}")))?;
        // A far server that did not say which protocol it speaks can still be from before notes:
        // it drops the field and answers 200 with the rest. That is not a save of what was
        // sent: say so, where the next reload would have said it by showing no notes.
        if sent && saved.notes.is_none() {
            return Err(EngineError::UnsupportedOperation {
                engine: "the far workspace server".into(),
                op: "keep notes".into(),
                hint: "it is from before protocol 1.17 and dropped them; the rest of the \
                       workspace was saved, the notes were not"
                    .into(),
            });
        }
        Ok(saved)
    }

    fn delete(&self, id: &str) -> Result<()> {
        self.send(
            self.client
                .delete(self.url(&format!("/v1/workspaces/{id}"))),
        )?;
        Ok(())
    }

    fn history(&self, id: &str) -> Result<Vec<RunRecord>> {
        Ok(self
            .get_json::<HistoryEnvelope>(&format!("/v1/workspaces/{id}/history"))?
            .history)
    }

    fn append_run(&self, id: &str, rec: &RunRecord, result: Option<&RowBatch>) -> Result<()> {
        // Upload the result bytes FIRST, record second — the same ordering LocalStore uses
        // (cache file before history line). If the upload fails, no history entry ever claims
        // `cached: true`; the worst failure mode is an orphaned blob nothing points at.
        if let Some(rb) = result {
            let bytes = crate::render::to_parquet(rb)?;
            self.put_result_bytes(id, &rec.id, &bytes)?;
        }
        let _: RunRecord = self.send_json(
            reqwest::Method::POST,
            &format!("/v1/workspaces/{id}/history"),
            rec,
        )?;
        Ok(())
    }

    fn run_result(&self, id: &str, run_id: &str, offset: usize, limit: usize) -> Result<RowBatch> {
        let bytes = self.run_result_bytes(id, run_id)?;
        parquet_window_from_bytes(&bytes, offset, limit)
    }

    fn put_result_bytes(&self, id: &str, run_id: &str, parquet: &[u8]) -> Result<()> {
        self.send(
            self.client
                .put(self.url(&format!("/v1/workspaces/{id}/runs/{run_id}/result")))
                .header("content-type", "application/vnd.apache.parquet")
                .body(parquet.to_vec()),
        )?;
        Ok(())
    }

    fn run_result_bytes(&self, id: &str, run_id: &str) -> Result<Vec<u8>> {
        self.get_bytes(&format!("/v1/workspaces/{id}/runs/{run_id}/result"))
    }

    fn has_result(&self, id: &str, run_id: &str) -> Result<bool> {
        let url = self.url(&format!("/v1/workspaces/{id}/runs/{run_id}/result"));
        match self.send(self.client.head(url)) {
            Ok(_) => Ok(true),
            Err(EngineError::Io(e)) if e.kind() == io::ErrorKind::NotFound => Ok(false),
            Err(e) => Err(e),
        }
    }

    fn export(&self, id: &str) -> Result<WorkspaceBundle> {
        self.get_json(&format!("/v1/workspaces/{id}/export"))
    }

    fn import(&self, bundle: &WorkspaceBundle) -> Result<Workspace> {
        self.send_json(reqwest::Method::POST, "/v1/workspaces/import", bundle)
    }

    /// The far server's tabs for whoever this store's token is there: `who` is not sent, as
    /// that server knows its own callers.
    fn tabs(&self, id: &str, _who: &str) -> Result<TabSet> {
        let got = self.get_json(&format!("/v1/workspaces/{id}/tabs"));
        self.or_no_tabs_route(id, got)
    }

    fn save_tabs(
        &self,
        id: &str,
        _who: &str,
        tabs: &[Tab],
        expected: Option<u64>,
    ) -> Result<TabSet> {
        let mut req = self
            .client
            .put(self.url(&format!("/v1/workspaces/{id}/tabs")))
            .json(&serde_json::json!({ "tabs": tabs }));
        if let Some(version) = expected {
            req = req.header(reqwest::header::IF_MATCH, format!("\"{version}\""));
        }
        let saved = self.send(req).and_then(|resp| {
            resp.json()
                .map_err(|e| EngineError::Remote(format!("workspace sync: bad response: {e}")))
        });
        self.or_no_tabs_route(id, saved)
    }
}

impl RemoteStore {
    /// Refuse a save with notes before it is sent, when the far server says it is from before
    /// them: sent, the rest of the document would be saved and seen by everyone while the notes
    /// were dropped. One request, until the far server has once said it keeps them. A far
    /// server that states no protocol, or cannot be asked, is left to the check after the save.
    fn far_keeps_notes(&self) -> Result<()> {
        use std::sync::atomic::Ordering;
        if self.notes_kept.load(Ordering::Relaxed) {
            return Ok(());
        }
        let said = self
            .get_json::<serde_json::Value>("/v1/engines")
            .ok()
            .and_then(|v| crate::protocol::parse(v.get("protocol")?.as_str()?));
        match said {
            Some(p) if p < (1, 17) => Err(EngineError::UnsupportedOperation {
                engine: "the far workspace server".into(),
                op: "keep notes".into(),
                hint: format!(
                    "it speaks protocol {}.{} and notes need 1.17, so nothing was saved: upgrade \
                     it, or remove the notes",
                    p.0, p.1
                ),
            }),
            Some(_) => {
                self.notes_kept.store(true, Ordering::Relaxed);
                Ok(())
            }
            None => Ok(()),
        }
    }

    /// A `404` for a workspace's tabs is one of two things: no such workspace, or a far server
    /// from before protocol `1.16`, which has no such route. The second is "not kept here"
    /// (a `501` to this server's client, which then keeps its tabs in the document), and one
    /// more request, for the workspace itself, tells them apart. So does a `405`, which is
    /// what a server answers that routes the path for another method.
    fn or_no_tabs_route<T>(&self, id: &str, got: Result<T>) -> Result<T> {
        let unsupported = || EngineError::UnsupportedOperation {
            engine: "the far workspace server".into(),
            op: "keep open tabs for each caller".into(),
            hint: "it is from before protocol 1.16; keep them in the workspace document's `tabs`"
                .into(),
        };
        match got {
            Err(EngineError::Io(e)) if e.kind() == io::ErrorKind::NotFound => {
                self.get_json::<Workspace>(&format!("/v1/workspaces/{id}"))?;
                Err(unsupported())
            }
            Err(EngineError::Remote(msg)) if msg.contains("HTTP 405") => Err(unsupported()),
            other => other,
        }
    }
}
