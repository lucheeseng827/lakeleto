//! The version of the HTTP contract `lakeleto serve` speaks, and how a client reads it.
//!
//! The contract is versioned in two parts, `major.minor`:
//!
//! - **The major is the path.** Every route is under `/v1`; a change that breaks a client would
//!   be served under `/v2`, beside `/v1`, rather than change what `/v1` means.
//! - **The minor counts additions.** It goes up when `/v1` gains an endpoint, a field or a
//!   parameter. Existing ones keep their meaning, so a client written against `1.0` works against
//!   any `1.x`, and a client ignores fields it doesn't know.
//!
//! A server says which version it speaks in two places: the `protocol` field of
//! `GET /v1/engines`, and the [`PROTOCOL_HEADER`] on every response, so a client learns it from
//! whatever request it made first. A server that sends neither predates versioning, and speaks a
//! subset of `1.0`.
//!
//! What each minor added:
//!
//! - `1.1` — new tables: `POST /v1/tables` and `POST /v1/workspaces/{id}/runs/{run_id}/table`
//!   (served only with `--write-dir`), the `writes` object on `GET /v1/engines`, and `truncated`
//!   on a run record.
//! - `1.2` — the [`PROVENANCE_HEADER`] on `GET /v1/export` of a table Lakeleto wrote, so a
//!   dashboard or a report reading the export learns which table, made when, without parsing
//!   Parquet. Sent only when the table carries provenance; a client must not require it.
//! - `1.3` — `GET /v1/diff`: what changed between two tables, as `lakeleto diff -o json` prints
//!   it. A client shows it only when `GET /v1/engines` lists it in `endpoints`.
//! - `1.4` — a column's distribution on `GET /v1/profile` and `GET /v1/stats`: `histogram` for a
//!   numeric or temporal column, `top_values` for a text or boolean one
//!   ([`crate::engine::distribution`]), and `values`, the count of non-null values a share of the
//!   column is over. All three are absent when a profile has none to give, so a client must not
//!   require them. And `viz` on a saved query: the web app's chart settings, kept verbatim and
//!   absent from a query saved without a chart. And `GET /v1/workspaces/{id}/queries/{query_id}/
//!   export`: a saved query's result, run on each request; listed in `endpoints` only where SQL
//!   runs. And `distributions=false` on `GET /v1/profile`, which leaves them out (a remote
//!   `diff` asks for it); a server from before ignores it and sends them. And `distributions=`
//!   and `shift_threshold=` on `GET /v1/diff`: the report's `distributions`, absent without them,
//!   and `distribution` among the kinds `found` lists.
//! - `1.5` — marts ([`crate::mart`]): a path ending in `@latest` names a mart's latest promoted
//!   version, on every route that takes a path, and a mart's unpromoted version is refused with
//!   `403`. And the [`MART_HEADER`] on `GET /v1/export` of a mart's version. A name ending in
//!   `@latest` that is not a mart's is refused, where a server before read a file by that name.
//! - `1.6` — `GET /v1/mart?path=&limit=`: a mart's versions, newest first, each with its state
//!   (`promoted`, `withdrawn`, `unpromoted`) and the record that promoted it, the checks it passed
//!   among them, and what `@latest` resolves to. And `format: "mart"` on a mart's directory in
//!   `GET /v1/list`, which is read as no table: a client opens `<mart>@latest`, or a version by
//!   its path, and lists the versions with `GET /v1/mart`. A client shows versions only when
//!   `GET /v1/engines` lists the endpoint in `endpoints`.
//! - `1.7` — `HEAD /v1/export`: the headers and refusals of the `GET` with the same query, without
//!   reading a row or taking a query place (before, a `HEAD` ran the whole export). And a weak
//!   `ETag` on the export of a mart's version, `GET` and `HEAD` alike, that changes when what the
//!   URL reads does and never comes back to a value it had: a dashboard reading `<mart>@latest`
//!   asks a `HEAD` before each refresh and reads the rows only when it moved. Sent for a mart's
//!   version only, and only when it can be made; a client must not require it.
//! - `1.8` — `GET /v1/drift?path=&ref=`: the schema variants across a directory of Parquet files,
//!   read from their footers, as `lakeleto drift -o json` prints them ([`crate::drift`]). A client
//!   shows it only when `GET /v1/engines` lists it in `endpoints`.
//! - `1.9` — `GET /v1/files?path=`: the data files a server reads for a table, how many, their
//!   bytes and when the table last changed, as far as it can tell without reading a row
//!   ([`crate::engine::TableFiles`]), so `lakeleto check --remote-url` gates on them as a check
//!   run here does. A client asks it only of a server that says `1.9` or later, and takes an
//!   older one's files as unknown, as it did before.
//! - `1.10` — `GET /v1/lineage?path=`: which jobs wrote a table and which read it, as the lineage
//!   server `serve --lineage-from` names (Marquez or dagron) knows them, as `lakeleto lineage -o
//!   json` prints them. Listed in `endpoints` only by a server that has a lineage server to ask;
//!   a client shows it only then.
//! - `1.11` — `POST /v1/mcp`: the MCP tools of `lakeleto mcp`, on MCP's streamable HTTP
//!   transport, under the server's token: one JSON-RPC message per request, answered as JSON.
//!   Listed in `endpoints` by a build with the `mcp` feature.
//! - `1.12` — under `--root`, a relative path is the root's on every route that takes one (a
//!   table's `path`, `/v1/list`'s `dir`, `/v1/diff`'s sides, a query's `file` and `tables`, a
//!   workspace run's `path`), as it already was over `/v1/mcp`; before, it was the server's
//!   working directory's. And `GET /v1/mart` names the mart and its versions relative to the root
//!   however the mart was asked for (`.` when the root is the mart), so the names a client keeps,
//!   a dagpane file's export URL among them, read the same table wherever the server is started.
//!   With no root, nothing changes. A client sending a relative path to an older server reads
//!   what that server's working directory holds.
//! - `1.13` — under `--root`, the paths a server sends back are named from the root, as a client
//!   names them on the way in: `GET /v1/list`'s `dir`, `parent` and each entry's `path` (`dir` is
//!   `.` for the root itself, which has no `parent`), `GET /v1/info`'s `path` and
//!   `GET /v1/drift`'s `dataset`, and MCP's `list` likewise. Before, they were absolute, which
//!   showed where the root sits on the server's machine. A client that joins an entry's name to
//!   the folder it typed must accept a `dir` named this way for what it asked (`sub` for
//!   `/srv/data/sub/`). With no root, nothing changes.
//! - `1.14` — `GET /v1/export` is the whole view or refused: one of more than
//!   `limits.max_export_rows` rows, or one sorted or filtered over part of its table (a table no
//!   SQL engine of the server's reads, larger than it sorts and filters in memory), is a `413`.
//!   Before, the export was the view's first `max_export_rows` rows, or the view of the table's
//!   first rows, and said nothing. This holds for the server's own tables: through
//!   `--remote-url` the export is the far server's, whole or refused as that server's protocol
//!   says.
//! - `1.15` — a workspace save can name the version it replaces. `GET /v1/workspaces/{id}`
//!   and a `PUT` of it answer with an `ETag`, the document's `updated_at_ms` in double quotes,
//!   and a save now moves `updated_at_ms` strictly forward. A `PUT` carrying that tag in
//!   `If-Match` is taken only while the workspace is still at it. Otherwise it is a `409` that
//!   writes nothing, with `{ "error", "current" }`: the document as it now is, and its `ETag`.
//!   An `If-Match` that is not an entity tag of that form (or `*`) is a `400`. A `PUT` with no
//!   `If-Match` is taken as before, so the last writer wins; a server before `1.15` ignores
//!   the header and does the same. A server that keeps its workspaces on another
//!   (`--workspace-remote`) passes the precondition on, and it holds only if that one is at
//!   `1.15` too.
//! - `1.16` — open tabs are each caller's own. `GET /v1/workspaces/{id}/tabs` answers
//!   `{ "tabs", "updated_at_ms" }` with an `ETag`: the caller's tabs for that workspace, or
//!   `"tabs": null` at version `0` for a caller who has saved none. `PUT` of `{ "tabs": [...] }`
//!   replaces them, under `If-Match` as a workspace save is (`409` with `{ "error", "current" }`).
//!   Neither touches the workspace document or its version, and the document's own `tabs` is
//!   kept as it is given, for clients from before. A server that tells no caller from another
//!   keeps one set per workspace. A store that keeps none answers `501`, and a server before
//!   `1.16` a `404`: either way a client keeps its tabs in the document. An export's
//!   `workspace.tabs` is the caller's own, where they are kept, and an import makes a bundle's
//!   the importer's own, leaving the new document's empty.
//! - `1.17` — a workspace has notes: `notes`, a list of
//!   `{ id, title, body_md, folder?, pinned?, created_at_ms, updated_at_ms }`, where `body_md`
//!   is Markdown the server keeps as given and never reads. A `PUT` whose document has no
//!   `notes` key keeps the notes there are (it is from a client that does not know them); one
//!   with `"notes": []` removes them. A note's other fields are kept as they come. A bundle
//!   of a workspace with notes is `bundle_version` 2, which an older Lakeleto refuses to
//!   import; one without is still 1. A server that knows its callers states the one asking as
//!   `caller` in `GET /v1/engines`, opaque and told to them alone.

/// The `/v1` contract this build speaks.
pub const PROTOCOL_VERSION: &str = "1.17";

/// The response header `GET /v1/export` adds when the exported view is a version of a mart
/// (`Lakeleto-Mart`): which version, and where it stands, as an
/// [RFC 8941](https://www.rfc-editor.org/rfc/rfc8941) dictionary —
///
/// ```text
/// lakeleto-mart: version="v20261130T040000Z", state="promoted"
/// ```
///
/// `state` is `promoted`, or `withdrawn` for a version read by its name after it was withdrawn
/// (`@latest` never resolves to one). It names what was read, so a dashboard reading
/// `marts/revenue@latest` can say which version it shows. Members may be added; a client ignores
/// members it does not know, and must not require the header.
pub const MART_HEADER: &str = "lakeleto-mart";

/// The response header `GET /v1/export` adds when the exported view is one table Lakeleto wrote
/// (`Lakeleto-Provenance`): a summary of the provenance in the table's footer, as an
/// [RFC 8941](https://www.rfc-editor.org/rfc/rfc8941) dictionary —
///
/// ```text
/// lakeleto-provenance: name="marts/revenue_by_city", created_at_ms=1762700000000, rows=24,
///                      provenance_version=1, lakeleto_version="0.4.1"
/// ```
///
/// It describes the **table** the rows came from, whatever `sort`, `filter` or `cols` the
/// export applied. A file another program wrote with the same footer record names that program
/// in `writer="…"` in place of `lakeleto_version`. Members may be added; a client ignores
/// members it does not know. The full
/// record (the SQL and the tables it read) stays in the Parquet footer under
/// [`crate::table_out::PROVENANCE_KEY`].
pub const PROVENANCE_HEADER: &str = "lakeleto-provenance";

/// The response header that carries [`PROTOCOL_VERSION`] (`X-Lakeleto-Protocol`). Lowercase,
/// because HTTP field names are case-insensitive and `HeaderName::from_static` takes them so.
pub const PROTOCOL_HEADER: &str = "x-lakeleto-protocol";

/// The major and minor parts of a protocol version, or `None` for one that isn't `major.minor`.
pub fn parse(version: &str) -> Option<(u32, u32)> {
    let (major, minor) = version.trim().split_once('.')?;
    Some((major.parse().ok()?, minor.parse().ok()?))
}

/// Does a server speaking `server` serve this build's major version, so the `/v1` routes mean
/// what this build expects?
pub fn compatible(server: &str) -> bool {
    match (parse(server), parse(PROTOCOL_VERSION)) {
        (Some((theirs, _)), Some((ours, _))) => theirs == ours,
        _ => false,
    }
}

/// Rows `GET /v1/rows` returns when the request names no `limit`.
pub const ROWS_DEFAULT_LIMIT: usize = 100;

/// The most rows one `GET /v1/rows` window may hold; a larger `limit` is clamped to it.
pub const ROWS_MAX_LIMIT: usize = 10_000;

/// The query string `GET /v1/rows` (and `/v1/stats` and `/v1/export`) takes, decoded.
///
/// Lives here, outside the `serve` feature, because more than one server speaks `/v1/rows`: a
/// server that parsed the grid's parameters with a copy of this grammar would read the same URL as
/// a different window the day the two copies drifted.
#[derive(Debug, Clone)]
pub struct ScanQuery {
    /// The `path` parameter, verbatim. Interpreting it is the server's business.
    pub path: String,
    /// An explicit `format`; an empty value is the same as none.
    pub format: Option<String>,
    /// `json_path`. An empty value is kept: it names the whole document.
    pub json_path: Option<String>,
    /// `flatten`. An empty value is kept: it means `all`.
    pub flatten: Option<String>,
    /// The window, the sort, the filters and the projection.
    pub spec: crate::engine::ScanSpec,
    /// `fmt`, which only `/v1/export` reads.
    pub fmt: Option<String>,
}

/// Parse the shared `path/format/json_path/flatten/offset/limit/sort/desc/filter/cols/fmt` query
/// params (already URL-decoded into pairs, in order) into a [`ScanQuery`].
///
/// `filter` may repeat; each is `column:op:value`, with an op
/// [`FilterOp::parse`](crate::engine::FilterOp::parse) reads (`eq ne lt le gt ge contains
/// notcontains startswith endswith in isnull notnull`, or an alias of one, such as `>=` or
/// `not_contains`), and `isnull`/`notnull` take no value. `limit` is clamped to
/// `1..=`[`ROWS_MAX_LIMIT`] and defaults to [`ROWS_DEFAULT_LIMIT`]. A missing `path` is the only
/// error.
pub fn parse_scan_query(pairs: &[(String, String)]) -> crate::error::Result<ScanQuery> {
    use crate::engine::{FilterOp, FilterSpec, ScanSpec, SortSpec};

    let mut path = None;
    let mut format = None;
    let mut json_path = None;
    let mut flatten = None;
    let mut offset = 0usize;
    let mut limit = ROWS_DEFAULT_LIMIT;
    let mut sort = None;
    let mut desc = false;
    let mut fmt = None;
    let mut projection = None;
    let mut filters = Vec::new();

    for (k, v) in pairs {
        match k.as_str() {
            "path" => path = Some(v.clone()),
            "format" if !v.is_empty() => format = Some(v.clone()),
            // Empty is meaningful here — the whole document — so it is kept, unlike `format`.
            "json_path" => json_path = Some(v.clone()),
            // Empty is `all`, as for a bare `?flatten`.
            "flatten" => flatten = Some(v.clone()),
            "offset" => offset = v.parse().unwrap_or(0),
            "limit" => limit = v.parse().unwrap_or(ROWS_DEFAULT_LIMIT),
            "sort" if !v.is_empty() => sort = Some(v.clone()),
            "desc" => desc = v == "1" || v.eq_ignore_ascii_case("true"),
            "fmt" if !v.is_empty() => fmt = Some(v.clone()),
            "cols" if !v.is_empty() => {
                projection = Some(
                    v.split(',')
                        .filter(|s| !s.is_empty())
                        .map(|s| s.to_string())
                        .collect::<Vec<_>>(),
                )
            }
            "filter" => {
                let mut it = v.splitn(3, ':');
                if let (Some(c), Some(o)) = (it.next(), it.next()) {
                    if let Some(op) = FilterOp::parse(o) {
                        // `is_null` / `not_null` take no operand, so `col:isnull` is accepted
                        // without the trailing colon that would otherwise be required to make the
                        // filter parse at all — this parser drops what it cannot read, and a
                        // silently missing filter shows wrong rows rather than an error.
                        let val = it.next();
                        if !c.is_empty() && (val.is_some() || op.is_unary()) {
                            filters.push(FilterSpec {
                                column: c.to_string(),
                                op,
                                value: val.unwrap_or_default().to_string(),
                            });
                        }
                    }
                }
            }
            _ => {}
        }
    }

    let path =
        path.ok_or_else(|| crate::error::EngineError::Other("missing `path`".to_string()))?;
    let sort = sort.map(|column| SortSpec {
        column,
        descending: desc,
    });
    Ok(ScanQuery {
        path,
        format,
        json_path,
        flatten,
        spec: ScanSpec {
            offset,
            limit: limit.clamp(1, ROWS_MAX_LIMIT),
            sort,
            filters,
            projection,
        },
        fmt,
    })
}

/// The query pairs [`parse_scan_query`] reads back as `spec`: `offset`, `limit`, `sort` and
/// `desc`, a `filter` per filter ([`FilterSpec::to_wire`](crate::engine::FilterSpec::to_wire)),
/// and `cols`. For a client asking a server for a grid window (`GET /v1/rows`), or for the
/// filters alone (`GET /v1/stats`).
///
/// **Refused, before anything is sent, when the grammar cannot carry `spec`.** The parser drops
/// what it cannot read, so a request it read differently would show other rows than were asked
/// for, with nothing to say so:
/// - a filter on a column whose name holds `:` (the parser takes the column up to the first one),
///   or that has no name;
/// - a column to show whose name holds `,` (`cols` is a comma-separated list), or that has none;
/// - a sort on a column with no name;
/// - a window of no rows, or of more than [`ROWS_MAX_LIMIT`]: a server holds `limit` to
///   `1..=`[`ROWS_MAX_LIMIT`], so it would read one row for none, and a short window for a long
///   one. A caller reading a whole table through a window (an export asks for one row past its
///   cap, and takes fewer as the whole table) would take a short one as complete.
///
/// So the pairs are read back through [`parse_scan_query`] itself, the parser every server uses,
/// and refused unless they say exactly what `spec` does.
pub fn encode_scan_query(
    spec: &crate::engine::ScanSpec,
) -> crate::error::Result<Vec<(&'static str, String)>> {
    use crate::error::EngineError;
    // Not the caller's mistake, and not the server's: a window this engine cannot ask for. A
    // server reading through it answers 501, as it did before the engine asked for windows.
    let refuse = |op: String| {
        Err(EngineError::UnsupportedOperation {
            engine: "remote".to_string(),
            op,
            hint: "a server's grid grammar (`GET /v1/rows`) cannot carry it, and would read \
                   another window than the one asked for"
                .to_string(),
        })
    };
    for filter in &spec.filters {
        if filter.column.is_empty() {
            return refuse("filter on a column with no name".to_string());
        }
        if filter.column.contains(':') {
            return refuse(format!(
                "filter on the column `{}`, whose name holds `:`",
                filter.column
            ));
        }
    }
    for column in spec.projection.iter().flatten() {
        if column.is_empty() {
            return refuse("show a column with no name".to_string());
        }
        if column.contains(',') {
            return refuse(format!("show the column `{column}`, whose name holds `,`"));
        }
    }
    if spec.sort.as_ref().is_some_and(|s| s.column.is_empty()) {
        return refuse("sort on a column with no name".to_string());
    }
    if !(1..=ROWS_MAX_LIMIT).contains(&spec.limit) {
        return refuse(format!(
            "read a window of {} rows, where a server serves 1 to {ROWS_MAX_LIMIT} at a time",
            spec.limit
        ));
    }

    let mut pairs = vec![
        ("offset", spec.offset.to_string()),
        ("limit", spec.limit.to_string()),
    ];
    if let Some(sort) = &spec.sort {
        pairs.push(("sort", sort.column.clone()));
        pairs.push(("desc", sort.descending.to_string()));
    }
    for filter in &spec.filters {
        pairs.push(("filter", filter.to_wire()));
    }
    if let Some(columns) = spec.projection.as_ref().filter(|c| !c.is_empty()) {
        pairs.push(("cols", columns.join(",")));
    }

    // Read back as a server reads it. The checks above name the cases known; this catches any
    // the grammar grows that they do not.
    let mut sent: Vec<(String, String)> = vec![("path".to_string(), String::new())];
    sent.extend(pairs.iter().map(|(k, v)| (k.to_string(), v.clone())));
    let read = parse_scan_query(&sent)?.spec;
    let asked = crate::engine::ScanSpec {
        // No columns named is every column, as `cols` left out is.
        projection: spec.projection.clone().filter(|c| !c.is_empty()),
        ..spec.clone()
    };
    let json = |s: &crate::engine::ScanSpec| serde_json::to_value(s).ok();
    if json(&read) != json(&asked) {
        return refuse(format!(
            "read the window {}",
            serde_json::to_string(spec).unwrap_or_default()
        ));
    }
    Ok(pairs)
}

/// The query pairs of an export of `view` (`GET /v1/export`): its sort, filters and columns, as
/// [`encode_scan_query`] writes them and refuses what the grammar cannot carry, and no window:
/// an export is the whole view, its rows bounded by the server that writes it. `view`'s `offset`
/// and `limit` are not read.
pub fn encode_export_query(
    view: &crate::engine::ScanSpec,
) -> crate::error::Result<Vec<(&'static str, String)>> {
    // A window of one row, which every server serves, so that only the view is checked.
    let one = crate::engine::ScanSpec {
        offset: 0,
        limit: 1,
        ..view.clone()
    };
    let mut pairs = encode_scan_query(&one)?;
    pairs.retain(|(key, _)| *key != "offset" && *key != "limit");
    Ok(pairs)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pairs(list: &[(&str, &str)]) -> Vec<(String, String)> {
        list.iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect()
    }

    #[test]
    fn scan_query_reads_the_grid_grammar_and_clamps_the_window() {
        let q = parse_scan_query(&pairs(&[
            ("path", "cat://acme/geo/cities"),
            ("offset", "20"),
            ("limit", "999999"),
            ("sort", "n"),
            ("desc", "1"),
            ("filter", "city:startswith:Lo"),
            ("filter", "n:isnull"),
            ("filter", "n:bogus:1"),
            ("cols", "city,,n"),
            ("format", ""),
        ]))
        .unwrap();
        assert_eq!(q.path, "cat://acme/geo/cities");
        assert_eq!(q.format, None, "an empty format is no format");
        assert_eq!(q.spec.offset, 20);
        assert_eq!(q.spec.limit, ROWS_MAX_LIMIT);
        let sort = q.spec.sort.unwrap();
        assert_eq!((sort.column.as_str(), sort.descending), ("n", true));
        let filters: Vec<String> = q.spec.filters.iter().map(|f| f.to_wire()).collect();
        assert_eq!(filters, vec!["city:startswith:Lo", "n:isnull:"]);
        assert_eq!(q.spec.projection.unwrap(), vec!["city", "n"]);

        let q = parse_scan_query(&pairs(&[("path", "x"), ("limit", "0")])).unwrap();
        assert_eq!(q.spec.limit, 1, "a window holds at least one row");
        let q = parse_scan_query(&pairs(&[("path", "x")])).unwrap();
        assert_eq!(q.spec.limit, ROWS_DEFAULT_LIMIT);
        assert!(parse_scan_query(&pairs(&[("limit", "5")])).is_err());
    }

    fn filter(column: &str, op: crate::engine::FilterOp, value: &str) -> crate::engine::FilterSpec {
        crate::engine::FilterSpec {
            column: column.to_string(),
            op,
            value: value.to_string(),
        }
    }

    /// Every operator, values the grammar must carry verbatim (`:`, `,`, `=`, `&`, `%`, `+`,
    /// spaces, an empty one, non-ASCII), a sort each way and a projection: encoded, sent through
    /// the URL encoding a client and both servers use (`serde_urlencoded`), and read back by
    /// [`parse_scan_query`] itself as the same window.
    #[cfg(feature = "serve")]
    #[test]
    fn a_window_encoded_is_read_back_as_the_same_window() {
        use crate::engine::{FilterOp, ScanSpec, SortSpec};
        let ops = [
            FilterOp::Eq,
            FilterOp::Ne,
            FilterOp::Lt,
            FilterOp::Le,
            FilterOp::Gt,
            FilterOp::Ge,
            FilterOp::Contains,
            FilterOp::NotContains,
            FilterOp::StartsWith,
            FilterOp::EndsWith,
            FilterOp::In,
            FilterOp::IsNull,
            FilterOp::NotNull,
        ];
        let values = [
            "plain",
            "a:b:c",
            "x,y,z",
            "k=v&w",
            "100%",
            "a+b c",
            "",
            "naïve ✓",
        ];
        for (i, op) in ops.into_iter().enumerate() {
            for (j, value) in values.into_iter().enumerate() {
                let spec = ScanSpec {
                    offset: i * 7 + j,
                    limit: 25,
                    sort: Some(SortSpec {
                        column: "sold at".to_string(),
                        descending: j % 2 == 0,
                    }),
                    filters: vec![filter("city", op, value), filter("n", FilterOp::Ge, "2")],
                    projection: Some(vec!["city".to_string(), "sold at".to_string()]),
                };
                let pairs = encode_scan_query(&spec).unwrap();
                let mut url = vec![("path".to_string(), "cat://a/b/c".to_string())];
                url.extend(pairs.into_iter().map(|(k, v)| (k.to_string(), v)));
                let query = serde_urlencoded::to_string(&url).unwrap();
                let decoded: Vec<(String, String)> = serde_urlencoded::from_str(&query).unwrap();
                let read = parse_scan_query(&decoded).unwrap();
                assert_eq!(read.path, "cat://a/b/c");
                assert_eq!(
                    serde_json::to_value(&read.spec).unwrap(),
                    serde_json::to_value(&spec).unwrap(),
                    "{query}"
                );
            }
        }
    }

    /// What the grammar cannot carry is refused, by name, before a request is built, rather than
    /// read by the server as another window.
    #[test]
    fn a_window_the_grammar_cannot_carry_is_refused() {
        use crate::engine::{FilterOp, ScanSpec, SortSpec};
        let window = |f: &dyn Fn(&mut ScanSpec)| {
            let mut spec = ScanSpec {
                limit: 10,
                ..Default::default()
            };
            f(&mut spec);
            encode_scan_query(&spec)
                .map(|_| ())
                .unwrap_err()
                .to_string()
        };
        let err = window(&|s| s.filters.push(filter("a:b", FilterOp::Eq, "1")));
        assert!(err.contains("`a:b`") && err.contains("`:`"), "{err}");
        let err = window(&|s| s.filters.push(filter("", FilterOp::IsNull, "")));
        assert!(err.contains("no name"), "{err}");
        let err = window(&|s| s.projection = Some(vec!["a,b".to_string()]));
        assert!(err.contains("`a,b`") && err.contains("`,`"), "{err}");
        let err = window(&|s| s.projection = Some(vec![String::new()]));
        assert!(err.contains("no name"), "{err}");
        let err = window(&|s| {
            s.sort = Some(SortSpec {
                column: String::new(),
                descending: false,
            })
        });
        assert!(err.contains("sort"), "{err}");

        // A window the server would clamp: none read as one, a long one read short.
        for limit in [0, ROWS_MAX_LIMIT + 1] {
            let err = window(&|s| s.limit = limit);
            assert!(err.contains(&format!("a window of {limit} rows")), "{err}");
        }

        // What it can: a sort column holding `:` or `,` (sent whole), no columns named (every
        // column), and the largest window a server serves.
        let spec = ScanSpec {
            offset: 3,
            limit: ROWS_MAX_LIMIT,
            sort: Some(SortSpec {
                column: "a:b,c".to_string(),
                descending: true,
            }),
            filters: vec![],
            projection: Some(vec![]),
        };
        let pairs = encode_scan_query(&spec).unwrap();
        assert!(pairs.contains(&("sort", "a:b,c".to_string())));
        assert!(!pairs.iter().any(|(k, _)| *k == "cols"));
    }

    /// An export carries the view and no window, whatever window it was read through: an export
    /// is a whole view, which a window past the most a server serves cannot ask for. What the
    /// grammar cannot carry is refused as a window's is.
    #[test]
    fn an_export_carries_the_view_and_no_window() {
        use crate::engine::{FilterOp, ScanSpec, SortSpec};
        let view = ScanSpec {
            offset: 7,
            limit: 1_000_000,
            sort: Some(SortSpec {
                column: "n".to_string(),
                descending: true,
            }),
            filters: vec![filter("city", FilterOp::Ne, "St. Louis, MO: east")],
            projection: Some(vec!["id".to_string(), "sold at".to_string()]),
        };
        let pairs = encode_export_query(&view).unwrap();
        assert_eq!(
            pairs,
            vec![
                ("sort", "n".to_string()),
                ("desc", "true".to_string()),
                ("filter", "city:ne:St. Louis, MO: east".to_string()),
                ("cols", "id,sold at".to_string()),
            ]
        );
        // No limit at all is no window either.
        let whole = ScanSpec::default();
        assert_eq!(encode_export_query(&whole).unwrap(), vec![]);
        let refused = ScanSpec {
            filters: vec![filter("a:b", FilterOp::Eq, "1")],
            ..ScanSpec::default()
        };
        let err = encode_export_query(&refused).unwrap_err().to_string();
        assert!(err.contains("`a:b`"), "{err}");
    }

    #[test]
    fn versions_are_major_dot_minor_and_compatible_within_a_major() {
        assert_eq!(parse(PROTOCOL_VERSION), Some((1, 17)));
        assert_eq!(parse(" 1.7 "), Some((1, 7)));
        for bad in ["1", "1.x", "v1.0", "", "1.0.0"] {
            assert_eq!(parse(bad), None, "{bad}");
        }
        assert!(compatible("1.0"));
        assert!(compatible("1.9"), "a later minor only adds");
        assert!(compatible("1.10"), "minors compare as numbers, not text");
        assert!(parse("1.10") > parse("1.9"));
        assert!(!compatible("2.0"));
        assert!(!compatible("garbage"));
    }
}
