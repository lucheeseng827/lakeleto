// Lakeleto API client — speaks the exact `/v1/*` contract from `src/api.rs`.
// Ported from the design system's `lakeleto-api.js` (production-liftable).
//
// Two interchangeable backends behind one async interface:
//   • LakeletoHttpClient — real fetch() against a running `lakeleto serve` (or Lakeleto Cloud;
//     same contract). Bearer token via Authorization header.
//   • LakeletoMockBackend — in-memory sample tables implementing the identical wire shapes,
//     so the UI is fully functional offline.
//
// connectLakeleto({base, token}) probes GET /v1/engines and returns whichever is live.
// Point the UI at a real server by opening it with ?api=http://127.0.0.1:8080&token=<TOKEN>.
import { roundBins } from "./chartmath.ts";

// Thrown by LakeletoHttpClient when the server actually answered (with a non-2xx
// status) — as opposed to a network-level failure (no `status`), which is the
// only case connectLakeleto should treat as "no server, fall back to sample".
export class ApiError extends Error {
  status?: number;
  constructor(message: string, status?: number) {
    super(message);
    this.name = "ApiError";
    this.status = status;
  }
}

/** A workspace save the server refused because the workspace has changed since this client
 *  loaded it: protocol 1.15's `409`. It carries the document as it is now, so what was being
 *  saved can be carried onto it (`wsmerge.ts`) and nothing is asked for twice. */
/** A save of a person's open tabs the server refused as stale: {@link SaveConflict}, for tabs. */
export class TabsConflict extends ApiError {
  current: TabSet;
  constructor(message: string, current: TabSet) {
    super(message, 409);
    this.name = "TabsConflict";
    this.current = current;
  }
}

export class SaveConflict extends ApiError {
  current: Workspace;
  constructor(message: string, current: Workspace) {
    super(message, 409);
    this.name = "SaveConflict";
    this.current = current;
  }
}

export interface Column { name: string; data_type: string; nullable: boolean; }
export interface Sort { col: string; desc: boolean; }
export type Filters = Record<string, string>;
export interface Row { [k: string]: unknown; }

export interface Engines {
  version?: string;   // the running server's version (CARGO_PKG_VERSION); absent in sample mode
  /** The `/v1` contract the server speaks, as `major.minor` (`1.14`). Its own, also when its read
   *  engine is another server's. Absent in sample mode. */
  protocol?: string;
  ee?: boolean;       // a Lakeleto Cloud plane (EE): it takes the token only in a header, so exports are fetched
  /** Who this caller is, as the server knows them (`tenant/subject`), told to them alone. Absent
   *  from a server that tells no caller from another. */
  caller?: string;
  /** Bounds this server enforces. Absent when talking to a Lakeleto older than these fields. */
  limits?: {
    max_export_rows?: number; max_export_bytes?: number;
    max_query_rows?: number; default_query_rows?: number; max_run_rows?: number;
    /** null = unlimited, which every server now reports. 0.6 builds reported 2 and the web app
     *  enforced it; nothing reads it now. */
    max_db_connections?: number | null;
  };
  engine: { engine: string; formats: string[]; sql: boolean; profile: boolean; remote: boolean };
  sql_available: boolean;
  endpoints: string[];
  /** Present only when the server writes new tables (`serve --write-dir`): where, and how big. */
  writes?: { dir: string; max_rows: number; max_bytes: number };
}
/** One side of a diff, as it was read. `snapshot` is the one compared at, for a side compared by
 *  its table metadata; `committed_ms` when that snapshot was committed. */
export interface DiffSide { source: string; format: string; engine: string; snapshot?: string; committed_ms?: number; }
/** One column's statistics on one side; `null` is not computed, never zero. */
export interface DiffStats { nulls: number | null; min: string | null; max: string | null; }
/** A row only one side has, or one both have that differs: its key, and its compared columns. */
export interface DiffRow { key: (string | null)[]; values: (string | null)[]; }
export interface DiffChangedRow { key: (string | null)[]; changes: { column: string; left: string | null; right: string | null }[]; }
/** `GET /v1/diff`'s answer: what `lakeleto diff -o json` prints (`version: 1`). `left` is the side
 *  compared from (the old one), `right` the one compared with (the new one). */
export interface DiffReport {
  version: number;
  left: DiffSide; right: DiffSide;
  schema: {
    added: Column[]; removed: Column[];
    changed: { name: string; left_type: string; right_type: string; left_nullable: boolean; right_nullable: boolean }[];
    reordered: boolean;
  };
  rows: { left: number | null; right: number | null };
  stats: {
    method: "exact" | "footer" | "sample" | "metadata"; engine: string;
    left_rows_read: number; right_rows_read: number;
    columns: { name: string; left: DiffStats; right: DiffStats; changed: boolean; not_compared?: string }[];
  };
  keyed?: {
    key: string[]; compared: string[]; not_compared: { name: string; reason: string }[];
    added: number; removed: number; changed: number; unchanged: number;
    changed_by_column: { name: string; changed: number }[];
    samples: { added: DiffRow[]; removed: DiffRow[]; changed: DiffChangedRow[] };
  };
  /** Every kind of difference found, as `--fail-on` names them (`added-column`, `row-count`, …). */
  found: string[];
  notes?: string[];
}
/** What `GET /v1/diff` is asked: the two sides, and the command's options. `flatten` and
 *  `jsonPath` read both sides, as `--flatten` and `--json-path` do. */
export interface DiffQuery {
  left: string; right: string; key?: string[]; fast?: boolean; scan?: number; sample?: number;
  flatten?: boolean; jsonPath?: string | null;
}
/** A diff reads two tables whole for exact statistics, so it is given far longer than a read. */
export const DIFF_TIMEOUT_MS = 10 * 60_000;
/** A column as a drift variant holds it: its name and its Arrow type, as Lakeleto prints types. */
export interface DriftColumn { name: string; data_type: string; }
/** One `key=value` directory on a file's path below the dataset. */
export interface DriftPartition { key: string; value: string; }
/** The values one partition key takes among a variant's files: the least and greatest (numbers
 *  compared as numbers), how many distinct values, and how many of its files sit under the key. */
export interface DriftPartitionRange { key: string; min: string; max: string; values: number; files: number; }
/** How a variant's columns differ from the reference's, matched by name: empty for the reference. */
export interface DriftVariantDiff {
  added: DriftColumn[]; dropped: DriftColumn[];
  retyped: { name: string; reference_type: string; data_type: string }[];
  reordered: boolean;
}
/** One schema the files hold: how many files, rows and bytes, its first file in the order the
 *  files sort in, its partitions, and how it differs from the reference. */
export interface DriftVariant {
  columns: DriftColumn[]; files: number; rows: number; bytes: number; first_file: string;
  partitions: DriftPartitionRange[]; diff: DriftVariantDiff;
}
/** The variant every other is compared with: by `variants` index, the file named (or the variant's
 *  first), and how it was chosen. `chosen` is text: a later Lakeleto may choose another way. */
export interface DriftReference { variant: number; file: string; chosen: "most-files" | "named" | string; }
/** A column the files give more than one type, which a read of the directory fails on: each type
 *  in the order the files first give it, with how many files give it and the first that does. */
export interface DriftConflict { column: string; types: { data_type: string; files: number; first_file: string }[]; }
/** One file whose footer was read: its path below the dataset (`/`-separated) and its variant. */
export interface DriftFile {
  path: string; variant: number; rows: number; bytes: number; row_groups: number;
  partitions: DriftPartition[];
  /** The columns it declares required. Absent when none. */
  not_null?: string[];
}
/** A file whose footer could not be read, and why. */
export interface DriftUnreadable { path: string; partitions: DriftPartition[]; error: string; }
/** `GET /v1/drift`'s answer: what `lakeleto drift -o json` prints (`format_version: 1`), read from
 *  the files' footers with no row read (`scanned_rows` is 0). `files` and `unreadable` are in the
 *  order the files sort in; `found` names each kind of difference as `--fail-on` does. */
export interface DriftReport {
  format_version: number; dataset: string; scanned_rows: number;
  variants: DriftVariant[]; reference: DriftReference | null; conflicts: DriftConflict[];
  found: string[]; files: DriftFile[]; unreadable: DriftUnreadable[];
}
/** A job beside a table, as a lineage server knows it. What the server did not say is `null`. */
export interface LineageJob {
  name: string; namespace: string | null; task: string | null;
  state: string | null; at: string | null; run_id: string | null;
}
/** `GET /v1/lineage`'s answer (protocol 1.10): what `lakeleto lineage -o json` prints. The table is
 *  named as the OpenLineage events Lakeleto sends name it. `consumers` is `null` where the server
 *  cannot say (dagron names subscribers only beside the datasets it lists), which is not none;
 *  `consumers_are` says whether they read it (Marquez) or are woken by it (dagron's
 *  `on_datasets:`). Every name came from another server: shown as text, never as markup. */
export interface LineageNeighbours {
  dataset: { namespace: string; name: string };
  from: "marquez" | "dagron";
  known: boolean;
  producers: LineageJob[];
  consumers: LineageJob[] | null;
  consumers_are: "readers" | "subscribers";
  notes: string[];
}
/** What `POST /v1/tables` is asked: the new table's name, and SQL over `tables` (each read as
 *  `GET /v1/rows` would read it: `flatten` and `json_path` as the tab reads its source). */
export interface CreateTableReq { name: string; sql: string; tables: { name: string; path: string; flatten?: string; json_path?: string }[]; }
/** A table just written by `POST /v1/tables` or by saving a run as a table. */
export interface NewTable { name: string; path: string; rows: number; bytes: number; columns: string[]; }
/** `format` is a file's format, a table directory's (`iceberg`, `delta`), or `mart` for a mart's
 *  directory (protocol 1.6), which is read as no table: its versions are listed by `mart()`. */
export interface Entry { name: string; path: string; kind: "dir" | "file"; size?: number | null; format?: string | null; }
/** A check a promoted version passed, as its promotion record keeps it. `gate` and `status` are
 *  text: a later Lakeleto may add gates, and a client shows what it does not know as it is. */
export interface MartCheck {
  gate: string; status: string; reason: string; details?: string[];
  /** Part of what the gate was asked went unchecked, accepted with `--allow-unenforced`. */
  partial?: boolean;
  /** The contract a `contract` gate held the version to. */
  contract?: { id: string; version: string; model: string };
}
/** The record that promoted a version: against which (`baseline`, none for a mart's first), when,
 *  by which Lakeleto, and the checks it passed. */
export interface MartPromotion {
  record: number; version: string; baseline: string | null; promoted_at_ms: number;
  lakeleto_version: string; checks?: MartCheck[];
}
/** One of a mart's versions. `state` is `promoted`, `withdrawn` or `unpromoted` (it failed its
 *  checks, or is still being checked; a refused refresh leaves no record saying why). */
export interface MartVersion {
  version: string; path: string; state: string; bytes?: number;
  promotion?: MartPromotion; withdrawn_at_ms?: number;
}
/** `GET /v1/mart`'s answer: the newest of a mart's `total` versions, newest first, and what
 *  `@latest` resolves to (`null` before the first promotion, or with every one withdrawn). */
export interface MartListing { mart: string; latest: string | null; total: number; versions: MartVersion[]; }
export interface Listing { dir: string; parent?: string | null; entries: Entry[]; }
export interface SchemaResp { source: string; format: string; engine: string; row_count?: number | null; columns: Column[];
  /** Where in a JSON document the rows come from (`/data`): the member the reader detected, or the
   *  path it was given. Absent when the rows are the file as it is. */
  records_path?: string | null;
  /** How the file was read, when Lakeleto chose: a sniffed text dialect (`;`-separated, with no
   *  header), or the sheet a workbook was read from. Absent otherwise. */
  read_as?: string | null; }
export interface InfoResp { path: string; format: string; engine: string; size_bytes?: number | null; row_count?: number | null; columns: number; }
export interface RowsResp {
  columns: Column[]; offset: number; num_rows: number; matched_rows: number;
  total_known: boolean; scanned_rows: number; bounded: boolean; rows: Row[];
}
/** One bin of a column's histogram: values from `lo` up to but not including `hi` (the last bin
 *  includes its `hi`), printed as the column's `min` and `max` are. */
export interface Bin { lo: string; hi: string; count: number; }
/** One of a column's most frequent values and how many scanned rows hold it. */
export interface ValueCount { value: string; count: number; }
export interface ProfileColumn {
  name: string; data_type: string; null_count: number; null_fraction: number;
  distinct: number; distinct_capped: boolean; min: string | null; max: string | null; sample: string[];
  /** How many non-null values the column's statistics are over: the denominator of a share of
   *  it, since a filtered profile's `scanned_rows` counts rows before the filter (protocol 1.4). */
  values?: number;
  /** A numeric or temporal column's bins, in order (protocol 1.4; absent from an older server, from
   *  footer statistics, and for a column with no value). */
  histogram?: Bin[];
  /** A text or boolean column's most frequent values, most frequent first (protocol 1.4). */
  top_values?: ValueCount[];
}
export interface Profile { source?: string; engine: string; row_count?: number | null; scanned_rows: number; columns: ProfileColumn[]; }
export interface QueryResp { columns: Column[]; num_rows: number; rows: Row[]; }
/** A table `POST /v1/query` registers under `name`, read as a tab reads its source. */
export interface QueryTable { name: string; path: string; format?: string | null; flatten?: string | null; json_path?: string | null; }

// ---- workspace data plane (mirrors src/workspace.rs over /v1/workspaces/*) ----
export interface WsMeta { id: string; name: string; created_at_ms: number; updated_at_ms: number; connection_count: number; query_count: number; }
export interface WsConnection { id: string; label: string; path: string; format?: string | null; description?: string | null; pinned?: boolean; }
export interface WsSavedQuery { id: string; name: string; sql: string; connection_id?: string | null; description?: string | null; folder?: string | null; pinned?: boolean;
  /** The flattening its SQL was written against (`all`) — reopened with it, or its columns are missing. */
  flatten?: string | null;
  /** The JSON records path its SQL was written against (`/data`; `""` = the whole document). */
  json_path?: string | null;
  /** How its result shows, and its chart (`SavedViz`); opaque to the server, kept verbatim. */
  viz?: unknown; }
export interface WsTab { id: string; kind: string; ref_id: string; view: unknown; }
export interface WsVariable { key: string; value: string; }
/** A note in a workspace (protocol 1.17): Markdown a person writes beside the queries, with links
 *  into the workspace. `body_md` is untrusted text wherever it is shown (`markdown.ts`). A field
 *  this app does not name is kept as it came. */
export interface WsNote {
  id: string; title: string; body_md: string; folder?: string | null; pinned?: boolean;
  created_at_ms: number; updated_at_ms: number;
  [more: string]: unknown;
}
/** One person's open tabs for a workspace (protocol 1.16). `tabs` is null until they first save
 *  some, which is not the same as `[]`: a person who closed every tab. */
export interface TabSet { tabs: WsTab[] | null; updated_at_ms: number; }
export interface Workspace {
  id: string; name: string; created_at_ms: number; updated_at_ms: number;
  connections: WsConnection[]; saved_queries: WsSavedQuery[]; tabs: WsTab[]; variables?: WsVariable[];
  /** Absent from a server before protocol 1.17, and from a workspace that never had one. A save
   *  that leaves the key out keeps the notes the server has; `[]` removes them. */
  notes?: WsNote[];
}
export type RunStatus = "ok" | "error";
export interface RunRecord {
  id: string; at_ms: number; sql?: string | null; source_path: string; format?: string | null;
  status: RunStatus; error?: string | null; row_count?: number | null; duration_ms: number; cached: boolean;
  /** How the run flattened its source (`all`, or a number of levels), when it did. */
  flatten?: string | null;
  /** The JSON records path the run read its source at (`/data`), when it was given one. */
  json_path?: string | null;
  /** Whether the run stopped at its row cap with more rows to give. Only a run known to be whole
   *  (`false`) can be saved as a table; absent means the run did not say. */
  truncated?: boolean | null;
}
export interface WorkspaceBundle { bundle_version: number; workspace: Workspace; history: RunRecord[]; }
export interface RunResponse { run: RunRecord; columns: Column[]; num_rows: number; rows: Row[]; }
export interface RunReq { sql?: string | null; path: string; format?: string | null; limit?: number; preview?: number;
  /** `all` (or a number of levels) to read struct columns as one column per field — see `flatten` below. */
  flatten?: string | null;
  /** The JSON records path to read the source at (`/data`; `""` = the whole document). Absent: detected. */
  json_path?: string | null;
  /** Write the full result to the workspace store so the run can be re-opened. Opt-in: a result is
   *  dataset content, and with a remote store configured, caching it sends those rows off the machine. */
  cache?: boolean; }
/** The newest bundle this app reads. A bundle of a workspace with notes is version 2. */
export const BUNDLE_VERSION = 2;

// `flatten` reads struct columns as one column per field, named by its path (`user.geo.lat`), so
// nested data sorts and filters like any other column (`?flatten=all` on the wire). `jsonPath` reads a
// JSON source's records at a path (`/data`; `""` = the whole document); absent, they are detected.
export interface Backend {
  engines(): Promise<Engines>;
  list(dir: string): Promise<Listing>;
  schema(path: string, flatten?: boolean, jsonPath?: string | null): Promise<SchemaResp>;
  info(path: string): Promise<InfoResp>;
  profile(path: string, scan?: number): Promise<Profile>;
  rows(o: { path: string; offset?: number; limit?: number; sort?: Sort | null; filters?: Filters; cols?: string[] | null; flatten?: boolean; jsonPath?: string | null }): Promise<RowsResp>;
  stats(o: { path: string; filters?: Filters; flatten?: boolean; jsonPath?: string | null }): Promise<Profile>;
  query(o: { sql: string; file?: string | null; tables?: QueryTable[]; limit?: number }): Promise<QueryResp>;
  /** The export's address, which carries no token: navigated to only when the server needs none
   *  (`exportVia` in endpoint.ts). `null` where there is no server to ask. */
  exportUrl(o: { path: string; fmt?: string; sort?: Sort | null; filters?: Filters; cols?: string[] | null; flatten?: boolean; jsonPath?: string | null }): string | null;
  /** Download an export with the bearer token in a header, never in the URL: how the app exports
   *  from a server that needs a token, and from a plane, which honours none in an address. */
  download?(o: Parameters<Backend["exportUrl"]>[0]): Promise<void>;
  /** The bearer token this backend sends, if any. */
  readonly token?: string;
  // workspace data plane
  wsList(): Promise<WsMeta[]>;
  wsCreate(name: string): Promise<Workspace>;
  wsGet(id: string): Promise<Workspace>;
  /** Save the workspace. With `ifVersion` (the `updated_at_ms` this client last synced) the save
   *  is taken only while the workspace is still at it; otherwise it throws {@link SaveConflict}
   *  and writes nothing. Without one, the last writer wins. A server before protocol 1.15 does
   *  not look at the version and takes the save. */
  wsSave(id: string, ws: Workspace, ifVersion?: number): Promise<Workspace>;
  /** The caller's own open tabs for the workspace, kept beside the document (protocol 1.16).
   *  A server that keeps none answers 404 or 501 (an {@link ApiError}), and the app then keeps
   *  its tabs in the document as before. */
  wsTabs?(id: string): Promise<TabSet>;
  /** Replace the caller's open tabs. With `ifVersion` (the set's `updated_at_ms`, 0 for never
   *  saved) it throws {@link TabsConflict} if they have changed since. */
  wsSaveTabs?(id: string, tabs: WsTab[], ifVersion?: number): Promise<TabSet>;
  wsDelete(id: string): Promise<void>;
  wsHistory(id: string): Promise<RunRecord[]>;
  wsRun(id: string, req: RunReq): Promise<RunResponse>;
  wsRunResult(id: string, runId: string, offset?: number, limit?: number): Promise<QueryResp>;
  wsExport(id: string): Promise<WorkspaceBundle>;
  wsImport(bundle: WorkspaceBundle): Promise<Workspace>;
  /** Save a cached, whole run as a NEW table under the server's `--write-dir`. Absent offline. */
  wsSaveRunAsTable?(id: string, runId: string, name: string): Promise<NewTable>;
  /** `POST /v1/tables`: run SQL over the named tables and write the whole result as a new table.
   *  Absent from sample mode, which writes nothing. */
  createTable?(body: CreateTableReq): Promise<NewTable>;
  /** What changed between two tables (`GET /v1/diff`). Absent offline; a server lists the
   *  endpoint in `GET /v1/engines` when it answers it. `signal` aborts the request. */
  diff?(q: DiffQuery, signal?: AbortSignal): Promise<DiffReport>;
  /** A mart's versions (`GET /v1/mart`, protocol 1.6). Absent offline; a server lists the endpoint
   *  in `GET /v1/engines` when it answers it. */
  mart?(path: string, limit?: number): Promise<MartListing>;
  /** The schema variants across a directory of Parquet files (`GET /v1/drift`, protocol 1.8), from
   *  their footers, compared with the file `ref` names (its path below the directory) or, without
   *  it, with the variant the most files hold. Absent offline; a server lists the endpoint in
   *  `GET /v1/engines` when it answers it. `signal` aborts the request. */
  drift?(path: string, ref?: string | null, signal?: AbortSignal): Promise<DriftReport>;
  /** The jobs that wrote a table and the jobs that read it, from the lineage server
   *  `serve --lineage-from` names (`GET /v1/lineage`, protocol 1.10). Absent offline; a server lists
   *  the endpoint in `GET /v1/engines` only when it has a lineage server to ask. */
  lineage?(path: string, signal?: AbortSignal): Promise<LineageNeighbours>;
}

export interface Conn { mode: "live" | "sample"; base: string | null; caps: Engines; backend: Backend; }

/** Does this path reach a live database rather than a file? Mirrors the server's
 *  DATABASE_SCHEMES (src/source.rs) so the client and server classify a URI the same way —
 *  a cap that only counts connections the form labelled "database" is a cap in name only. */
export const isDatabaseUri = (p: string): boolean =>
  /^(sqlite|postgres|postgresql|mysql):\/\//i.test((p || "").trim());

/** A path as a person reads it. The server canonicalizes a Windows path to its extended-length
 *  form (`\\?\C:\…`, `\\?\UNC\host\share\…`), which is the path, but not the one anybody typed or
 *  would paste into Explorer. Every place the UI SHOWS a path goes through this; requests keep the
 *  canonical form, so a tab, a listing and a deep link still name the same file. */
export const displayPath = (p: string): string =>
  (p || "").replace(/^\\\\\?\\UNC\\/, "\\\\").replace(/^\\\\\?\\/, "");

export { isJsonSource, readsAsJson } from "./formats.ts";

/** A records path as the server reads one: a JSON Pointer as it is, a member name as its pointer
 *  (`groups` → `/groups`, `~` and `/` escaped per RFC 6901), and `""` — the whole document — as it
 *  is. Mirrors `normalize_json_path` (src/source.rs), so what a tab shows and saves is what the
 *  server reports back as `records_path`. */
export const normalizeJsonPath = (p: string): string =>
  p === "" || p.startsWith("/") ? p : "/" + p.replace(/~/g, "~0").replace(/\//g, "~1");

/** How a read asks for its source: flattened, and/or at a JSON records path. An empty path is sent
 *  (`json_path=`) — it is the whole document, not the absence of a path. */
function readAs(p: URLSearchParams, flatten: boolean, jsonPath?: string | null) {
  if (flatten) p.set("flatten", "all");
  if (jsonPath != null) p.set("json_path", jsonPath);
}

export const OP_SYMBOL: Record<string, string> = {
  ge: ">=", le: "<=", ne: "!=", eq: "=", gt: ">", lt: "<",
  contains: "~", notcontains: "!~", startswith: "^", endswith: "$",
  in: "in:", isnull: "null", notnull: "!null",
};

/** Ops that take no operand, so an empty value is the filter rather than an unfinished one. */
const UNARY_OPS = new Set(["isnull", "notnull"]);

// ---- shared: filter-text → {op,value} (matches the SPA's parseFilter) ----
export function parseFilter(raw: string): { op: string; value: string } | null {
  raw = (raw || "").trim();
  if (raw === "") return null;
  // Keywords first: `!null` would otherwise be read as a `!`-prefixed comparison, and `in:` ends
  // in a character no symbol uses.
  const lower = raw.toLowerCase();
  if (lower === "null") return { op: "isnull", value: "" };
  if (lower === "!null") return { op: "notnull", value: "" };
  if (lower.startsWith("in:")) return { op: "in", value: raw.slice(3).trim() };
  // Two-character symbols must precede their one-character prefixes.
  const m = raw.match(/^(>=|<=|!=|!~|=|>|<|~|\^|\$)?\s*([\s\S]*)$/)!;
  const map: Record<string, string> = {
    ">=": "ge", "<=": "le", "!=": "ne", "!~": "notcontains", "=": "eq",
    ">": "gt", "<": "lt", "~": "contains", "^": "startswith", "$": "endswith",
  };
  return { op: map[m[1]] || "contains", value: m[2] };
}
function filterSpecs(filters: Filters): string[] {
  const out: string[] = [];
  for (const [col, raw] of Object.entries(filters || {})) {
    const f = parseFilter(raw);
    if (f && (f.value !== "" || UNARY_OPS.has(f.op))) out.push(`${col}:${f.op}:${f.value}`);
  }
  return out;
}

// ======================================================================
// HTTP client — the real backend
// ======================================================================
export class LakeletoHttpClient implements Backend {
  base: string;
  token: string;
  constructor({ base = "", token = "" }: { base?: string; token?: string } = {}) {
    this.base = base.replace(/\/$/, "");
    this.token = token;
  }
  private headers(extra?: Record<string, string>): Record<string, string> {
    const h = Object.assign({}, extra || {});
    if (this.token) h["Authorization"] = "Bearer " + this.token;
    return h;
  }
  private async get<T>(path: string, o: { timeoutMs?: number; signal?: AbortSignal } = {}): Promise<T> {
    const timeout = AbortSignal.timeout(o.timeoutMs ?? 30_000);
    // Either ends the request: the caller's abort, or the timeout. The listeners go when it ends.
    const both = new AbortController();
    const signals = o.signal ? [o.signal, timeout] : [timeout];
    const stop = (e: Event) => both.abort((e.target as AbortSignal).reason);
    for (const s of signals) {
      if (s.aborted) both.abort(s.reason);
      else s.addEventListener("abort", stop);
    }
    try {
      // The body is read under the same signal, as the headers are.
      const r = await fetch(this.base + path, { headers: this.headers(), signal: both.signal });
      if (!r.ok) {
        const b = await r.json().catch(() => ({ error: `HTTP ${r.status}` }));
        throw new ApiError((b as { error?: string }).error || `HTTP ${r.status}`, r.status);
      }
      // An answer whose body cannot be read (stopped, timed out, or not JSON) is an error, never
      // an object standing in for one.
      return (await r.json()) as T;
    } finally {
      for (const s of signals) s.removeEventListener("abort", stop);
    }
  }
  private async post<T>(path: string, payload: unknown): Promise<T> {
    return this.body<T>("POST", path, payload);
  }
  private async body<T>(method: string, path: string, payload: unknown): Promise<T> {
    const r = await fetch(this.base + path, {
      method, headers: this.headers({ "content-type": "application/json" }),
      body: JSON.stringify(payload), signal: AbortSignal.timeout(30_000),
    });
    const b = await r.json().catch(() => ({ error: `HTTP ${r.status}` }));
    if (!r.ok) throw new ApiError((b as { error?: string }).error || `HTTP ${r.status}`, r.status);
    return b as T;
  }
  engines(o: { timeoutMs?: number; signal?: AbortSignal } = {}) { return this.get<Engines>("/v1/engines", o); }
  // Omit `dir` entirely when empty so the server browses its default root — sending `?dir=`
  // (empty value) makes the server confine against an empty path and 403 under `--root`.
  list(dir: string) { return this.get<Listing>("/v1/list" + (dir ? "?dir=" + encodeURIComponent(dir) : "")); }
  mart(path: string, limit?: number) {
    const p = new URLSearchParams({ path });
    if (limit != null) p.set("limit", String(limit));
    return this.get<MartListing>("/v1/mart?" + p);
  }
  schema(path: string, flatten = false, jsonPath: string | null = null) {
    const p = new URLSearchParams({ path });
    readAs(p, flatten, jsonPath);
    return this.get<SchemaResp>("/v1/schema?" + p);
  }
  info(path: string) { return this.get<InfoResp>("/v1/info?path=" + encodeURIComponent(path)); }
  profile(path: string, scan?: number) {
    const p = new URLSearchParams({ path });
    if (scan != null) p.set("scan", String(scan));
    return this.get<Profile>("/v1/profile?" + p);
  }
  rows({ path, offset = 0, limit = 100, sort = null, filters = {}, cols = null, flatten = false, jsonPath = null }: Parameters<Backend["rows"]>[0]) {
    const p = new URLSearchParams({ path, offset: String(offset), limit: String(limit) });
    if (sort) { p.set("sort", sort.col); p.set("desc", sort.desc ? "1" : "0"); }
    for (const f of filterSpecs(filters)) p.append("filter", f);
    if (cols && cols.length) p.set("cols", cols.join(","));
    readAs(p, flatten, jsonPath);
    return this.get<RowsResp>("/v1/rows?" + p);
  }
  stats({ path, filters = {}, flatten = false, jsonPath = null }: Parameters<Backend["stats"]>[0]) {
    const p = new URLSearchParams({ path });
    for (const f of filterSpecs(filters)) p.append("filter", f);
    readAs(p, flatten, jsonPath);
    return this.get<Profile>("/v1/stats?" + p);
  }
  query({ sql, file = null, tables = [], limit }: Parameters<Backend["query"]>[0]) {
    return this.post<QueryResp>("/v1/query", { sql, file, tables, ...(limit != null ? { limit } : {}) });
  }
  diff({ left, right, key = [], fast = false, scan, sample, flatten = false, jsonPath = null }: DiffQuery, signal?: AbortSignal) {
    const p = new URLSearchParams({ left, right });
    for (const k of key) p.append("key", k);
    if (fast) p.set("fast", "true");
    if (scan != null) p.set("scan", String(scan));
    if (sample != null && key.length) p.set("sample", String(sample));
    readAs(p, flatten, jsonPath);
    return this.get<DiffReport>("/v1/diff?" + p, { timeoutMs: DIFF_TIMEOUT_MS, signal });
  }
  drift(path: string, ref: string | null = null, signal?: AbortSignal) {
    const p = new URLSearchParams({ path });
    if (ref) p.set("ref", ref);
    // Every footer of a directory is read, so it is given a diff's time, not a read's.
    return this.get<DriftReport>("/v1/drift?" + p, { timeoutMs: DIFF_TIMEOUT_MS, signal });
  }
  lineage(path: string, signal?: AbortSignal) {
    // The server asks another, which may take its 30 seconds: a diff's time, not a read's.
    return this.get<LineageNeighbours>("/v1/lineage?" + new URLSearchParams({ path }), { timeoutMs: DIFF_TIMEOUT_MS, signal });
  }
  private exportParams({ path, fmt = "csv", sort = null, filters = {}, cols = null, flatten = false, jsonPath = null }: Parameters<Backend["exportUrl"]>[0]) {
    const p = new URLSearchParams({ path, fmt });
    if (sort) { p.set("sort", sort.col); p.set("desc", sort.desc ? "1" : "0"); }
    for (const f of filterSpecs(filters)) p.append("filter", f);
    if (cols && cols.length) p.set("cols", cols.join(","));
    readAs(p, flatten, jsonPath);
    return p;
  }
  exportUrl(o: Parameters<Backend["exportUrl"]>[0]) {
    return this.base + "/v1/export?" + this.exportParams(o);
  }
  async download(o: Parameters<Backend["exportUrl"]>[0]) {
    const r = await fetch(this.base + "/v1/export?" + this.exportParams(o), { headers: this.headers() });
    if (!r.ok) {
      const b = await r.json().catch(() => ({ error: `HTTP ${r.status}` }));
      throw new ApiError((b as { error?: string }).error || `HTTP ${r.status}`, r.status);
    }
    const name = /filename="([^"]+)"/.exec(r.headers.get("content-disposition") || "")?.[1] || "lakeleto-export";
    const url = URL.createObjectURL(await r.blob());
    const a = document.createElement("a");
    a.href = url; a.download = name;
    document.body.appendChild(a); a.click(); a.remove();
    setTimeout(() => URL.revokeObjectURL(url), 10_000);
  }
  // ---- workspace data plane ----
  async wsList() { return (await this.get<{ workspaces: WsMeta[] }>("/v1/workspaces")).workspaces; }
  wsCreate(name: string) { return this.post<Workspace>("/v1/workspaces", { name }); }
  wsGet(id: string) { return this.get<Workspace>("/v1/workspaces/" + encodeURIComponent(id)); }
  /** A `PUT` that names the version it replaces in `If-Match` (an ETag: the version, quoted).
   *  A `409` carrying what the server holds is thrown as `conflict` makes it. */
  private async guardedPut<T, C>(path: string, payload: unknown, ifVersion: number | undefined, conflict: (message: string, current: C) => Error): Promise<T> {
    const headers = this.headers({ "content-type": "application/json" });
    if (ifVersion != null) headers["if-match"] = `"${ifVersion}"`;
    const r = await fetch(this.base + path, { method: "PUT", headers, body: JSON.stringify(payload), signal: AbortSignal.timeout(30_000) });
    const b = await r.json().catch(() => ({ error: `HTTP ${r.status}` })) as { error?: string; current?: C };
    if (r.status === 409 && b.current) throw conflict(b.error || "it has changed since it was loaded", b.current);
    if (!r.ok) throw new ApiError(b.error || `HTTP ${r.status}`, r.status);
    return b as unknown as T;
  }
  wsSave(id: string, ws: Workspace, ifVersion?: number) {
    return this.guardedPut<Workspace, Workspace>("/v1/workspaces/" + encodeURIComponent(id), ws, ifVersion, (m, c) => new SaveConflict(m, c));
  }
  wsTabs(id: string) { return this.get<TabSet>("/v1/workspaces/" + encodeURIComponent(id) + "/tabs"); }
  wsSaveTabs(id: string, tabs: WsTab[], ifVersion?: number) {
    return this.guardedPut<TabSet, TabSet>("/v1/workspaces/" + encodeURIComponent(id) + "/tabs", { tabs }, ifVersion, (m, c) => new TabsConflict(m, c));
  }
  async wsDelete(id: string) { await this.body<unknown>("DELETE", "/v1/workspaces/" + encodeURIComponent(id), {}); }
  async wsHistory(id: string) { return (await this.get<{ history: RunRecord[] }>("/v1/workspaces/" + encodeURIComponent(id) + "/history")).history; }
  wsRun(id: string, req: RunReq) { return this.post<RunResponse>("/v1/workspaces/" + encodeURIComponent(id) + "/runs", req); }
  wsRunResult(id: string, runId: string, offset = 0, limit = 200) {
    const p = new URLSearchParams({ offset: String(offset), limit: String(limit) });
    return this.get<QueryResp>("/v1/workspaces/" + encodeURIComponent(id) + "/runs/" + encodeURIComponent(runId) + "?" + p);
  }
  wsExport(id: string) { return this.get<WorkspaceBundle>("/v1/workspaces/" + encodeURIComponent(id) + "/export"); }
  wsImport(bundle: WorkspaceBundle) { return this.post<Workspace>("/v1/workspaces/import", bundle); }
  wsSaveRunAsTable(id: string, runId: string, name: string) {
    return this.post<NewTable>("/v1/workspaces/" + encodeURIComponent(id) + "/runs/" + encodeURIComponent(runId) + "/table", { name });
  }
  createTable(body: CreateTableReq) { return this.post<NewTable>("/v1/tables", body); }
}

// ======================================================================
// In-memory backend — same contract, sample tables, no server
// ======================================================================
const NUMERIC = (v: unknown): v is number => typeof v === "number";
const CAP = 50000;

interface SampleTable { format: string; engine: string; size: number; rowCount?: number; cols: [string, string][]; rows: Row[]; }

const TABLES: Record<string, SampleTable> = {
  "/data/warehouse/people.csv": {
    format: "csv", engine: "local", size: 236,
    cols: [["id", "Int64"], ["name", "Utf8"], ["city", "Utf8"], ["score", "Float64"], ["active", "Boolean"]],
    rows: [
      { id: 1, name: "Ada", city: "London", score: 91.5, active: true },
      { id: 2, name: "Grace", city: "New York", score: 88.0, active: false },
      { id: 3, name: "Linus", city: "Helsinki", score: null, active: true },
      { id: 4, name: "Alan", city: "London", score: 79.25, active: true },
      { id: 5, name: "Katherine", city: "Hampton", score: 95.0, active: null },
      { id: 6, name: "Edsger", city: "Rotterdam", score: 84.0, active: false },
      { id: 7, name: "Barbara", city: "New York", score: null, active: true },
      { id: 8, name: "Donald", city: "Pittsburgh", score: 90.5, active: true },
    ],
  },
  "/data/warehouse/events.parquet": {
    format: "parquet", engine: "local", size: 184320000, rowCount: 4200000,
    cols: [["event_id", "Int64"], ["ts", "Timestamp(us)"], ["user", "Utf8"], ["event", "Utf8"], ["latency_ms", "Int32"], ["ok", "Boolean"]],
    rows: [
      { event_id: 90001, ts: "2026-07-13 09:12:04", user: "ada", event: "open", latency_ms: 12, ok: true },
      { event_id: 90002, ts: "2026-07-13 09:12:07", user: "grace", event: "query", latency_ms: 143, ok: true },
      { event_id: 90003, ts: "2026-07-13 09:12:09", user: "linus", event: "export", latency_ms: null, ok: false },
      { event_id: 90004, ts: "2026-07-13 09:12:15", user: "ada", event: "sort", latency_ms: 8, ok: true },
      { event_id: 90005, ts: "2026-07-13 09:12:22", user: "alan", event: "query", latency_ms: 311, ok: true },
      { event_id: 90006, ts: "2026-07-13 09:12:31", user: "barbara", event: "filter", latency_ms: 19, ok: true },
      { event_id: 90007, ts: "2026-07-13 09:12:44", user: "donald", event: "open", latency_ms: 10, ok: true },
      { event_id: 90008, ts: "2026-07-13 09:12:59", user: "edsger", event: "export", latency_ms: 520, ok: false },
    ],
  },
  "/data/warehouse/year=2024/sales.parquet": {
    format: "parquet", engine: "local", size: 52428800, rowCount: 1200000,
    cols: [["region", "Utf8"], ["product", "Utf8"], ["qty", "Int64"], ["revenue", "Float64"]],
    rows: [
      { region: "EMEA", product: "Pro", qty: 120, revenue: 35880.0 },
      { region: "AMER", product: "Team", qty: 340, revenue: 20400.0 },
      { region: "APAC", product: "Pro", qty: 92, revenue: 27508.0 },
      { region: "EMEA", product: "Team", qty: 210, revenue: 12600.0 },
      { region: "AMER", product: "Enterprise", qty: 18, revenue: 90000.0 },
      { region: "APAC", product: "Team", qty: 265, revenue: 15900.0 },
    ],
  },
};
TABLES["/data/warehouse/year=2025/sales.parquet"] = Object.assign({}, TABLES["/data/warehouse/year=2024/sales.parquet"], { size: 61341184 });

const FS: Record<string, Listing> = {
  "/data": { dir: "/data", parent: "/", entries: [{ name: "warehouse", path: "/data/warehouse", kind: "dir" }] },
  "/data/warehouse": {
    dir: "/data/warehouse", parent: "/data", entries: [
      { name: "year=2024", path: "/data/warehouse/year=2024", kind: "dir" },
      { name: "year=2025", path: "/data/warehouse/year=2025", kind: "dir" },
      { name: "events.parquet", path: "/data/warehouse/events.parquet", kind: "file", size: 184320000 },
      { name: "people.csv", path: "/data/warehouse/people.csv", kind: "file", size: 236 },
    ],
  },
  "/data/warehouse/year=2024": { dir: "/data/warehouse/year=2024", parent: "/data/warehouse", entries: [{ name: "sales.parquet", path: "/data/warehouse/year=2024/sales.parquet", kind: "file", size: 52428800 }] },
  "/data/warehouse/year=2025": { dir: "/data/warehouse/year=2025", parent: "/data/warehouse", entries: [{ name: "sales.parquet", path: "/data/warehouse/year=2025/sales.parquet", kind: "file", size: 61341184 }] },
};

const columnsOf = (t: SampleTable): Column[] => t.cols.map(([name, data_type]) => ({ name, data_type, nullable: t.rows.some((r) => r[name] == null) }));
const cmp = (a: unknown, b: unknown): number => { if (a == null) return 1; if (b == null) return -1; return (a as number) < (b as number) ? -1 : (a as number) > (b as number) ? 1 : 0; };

/** Ops with no numeric meaning — mirrors `FilterOp::is_textual` on the server. */
const TEXTUAL_OPS = new Set(["contains", "notcontains", "startswith", "endswith", "in"]);

function applyFilters(rows: Row[], filters: Filters): Row[] {
  for (const spec of filterSpecs(filters)) {
    const i = spec.indexOf(":"), j = spec.indexOf(":", i + 1);
    const col = spec.slice(0, i), op = spec.slice(i + 1, j), val = spec.slice(j + 1);
    // Split an `in:` list once rather than per row, and drop empty members so a trailing comma
    // is a typo rather than a filter matching the empty string.
    const members = op === "in" ? val.split(",").map((m) => m.trim()).filter((m) => m !== "") : [];
    rows = rows.filter((r) => {
      const cell = r[col];
      // The null tests are the only ops a null cell can satisfy — checked before the guard below,
      // which would otherwise reject exactly the rows `null` is asking for.
      if (op === "isnull") return cell == null;
      if (op === "notnull") return cell != null;
      // Every other op is false on a null, so a negative filter never turns "unknown" into a
      // match. Same rule as the server's kernels.
      if (cell == null) return false;
      const numeric = !TEXTUAL_OPS.has(op) && NUMERIC(cell) && !isNaN(parseFloat(val));
      if (numeric) {
        const c = cell as number, n = parseFloat(val);
        switch (op) { case "gt": return c > n; case "lt": return c < n; case "ge": return c >= n; case "le": return c <= n; case "eq": return c === n; case "ne": return c !== n; default: return String(c).includes(val); }
      }
      const s = String(cell);
      switch (op) {
        case "eq": return s === val;
        case "ne": return s !== val;
        case "gt": return s > val;
        case "lt": return s < val;
        case "ge": return s >= val;
        case "le": return s <= val;
        case "notcontains": return !s.includes(val);
        case "startswith": return s.startsWith(val);
        case "endswith": return s.endsWith(val);
        case "in": return members.includes(s);
        default: return s.includes(val);
      }
    });
  }
  return rows;
}

function profileColumns(t: SampleTable, rows: Row[]): ProfileColumn[] {
  return t.cols.map(([name, data_type]) => {
    const vals = rows.map((r) => r[name]);
    const present = vals.filter((v) => v != null);
    const nulls = vals.length - present.length;
    const numeric = present.length > 0 && present.every(NUMERIC);
    const distinct = new Set(present.map(String));
    let min: string | null = null, max: string | null = null;
    if (present.length) {
      if (numeric) { min = String(Math.min(...(present as number[]))); max = String(Math.max(...(present as number[]))); }
      else { const s = present.map(String).sort(); min = s[0]; max = s[s.length - 1]; }
    }
    return {
      name, data_type, null_count: nulls, null_fraction: vals.length ? nulls / vals.length : 0,
      distinct: Math.min(distinct.size, CAP), distinct_capped: distinct.size > CAP,
      min, max, sample: present.slice(0, 5).map(String), values: present.length,
      ...(numeric ? { histogram: roundBins(present as number[]) } : present.length ? { top_values: sampleTop(present) } : {}),
    };
  });
}

/** Sample mode's top values: the ten most frequent, ties in value order, as the server counts. */
function sampleTop(values: unknown[]): ValueCount[] {
  const counts = new Map<string, number>();
  values.forEach((v) => { const k = String(v); counts.set(k, (counts.get(k) || 0) + 1); });
  return [...counts.entries()].sort((a, b) => b[1] - a[1] || (a[0] < b[0] ? -1 : a[0] > b[0] ? 1 : 0))
    .slice(0, 10).map(([value, count]) => ({ value, count }));
}

const delay = <T>(v: T, ms = 120): Promise<T> => new Promise((res) => setTimeout(() => res(v), ms));

// ---- mock workspace store (same contract as LocalStore; persists to localStorage) ----
// The offline demo keeps its own workspaces/history so the multi-tab UI is fully usable with no
// server. Result bytes are cached in-memory (ephemeral) like the on-disk store's Parquet cache.
const LS_KEY = "lakeleto.workspaces";
let mockSeq = 0;
const mockId = (prefix: string) => `${prefix}-${Date.now().toString(36)}-${(mockSeq++).toString(36)}`;
interface MockEntry { ws: Workspace; history: RunRecord[]; tabs?: TabSet; }
type MockDb = Record<string, MockEntry>;
const MOCK_RESULTS = new Map<string, QueryResp>();
function loadDb(): MockDb {
  try { const s = localStorage.getItem(LS_KEY); if (s) return JSON.parse(s) as MockDb; } catch { /* no storage */ }
  return {};
}
function saveDb(db: MockDb) { try { localStorage.setItem(LS_KEY, JSON.stringify(db)); } catch { /* no storage */ } }
function seedDb(): MockDb {
  const db = loadDb();
  if (Object.keys(db).length) return db;
  const now = Date.now();
  const ws: Workspace = {
    id: "ws-demo", name: "Demo workspace", created_at_ms: now, updated_at_ms: now,
    connections: [
      { id: "conn-people", label: "people.csv", path: "/data/warehouse/people.csv", description: "sample people table", pinned: true },
      { id: "conn-events", label: "events.parquet", path: "/data/warehouse/events.parquet" },
    ],
    saved_queries: [
      { id: "q-bycity", name: "count by city", sql: "SELECT city, count(*) n\nFROM t GROUP BY city ORDER BY n DESC", connection_id: "conn-people", folder: "dashboards", pinned: true },
      { id: "q-active", name: "active only", sql: "SELECT * FROM t WHERE active = {{active}}", connection_id: "conn-people", folder: "dashboards" },
    ],
    tabs: [],
    variables: [{ key: "active", value: "true" }],
  };
  db[ws.id] = { ws, history: [] };
  saveDb(db);
  return db;
}
const metaOf = (ws: Workspace): WsMeta => ({
  id: ws.id, name: ws.name, created_at_ms: ws.created_at_ms, updated_at_ms: ws.updated_at_ms,
  connection_count: ws.connections.length, query_count: ws.saved_queries.length,
});

// The sample tables have no struct columns and no JSON, so `flatten` and `jsonPath` change nothing
// here — which is also what the server answers for a flat source. Runs still record them.
export class LakeletoMockBackend implements Backend {
  engines() {
    return delay<Engines>({
      engine: { engine: "local", formats: ["parquet", "csv"], sql: true, profile: true, remote: false },
      sql_available: true,
      endpoints: ["GET /v1/engines", "GET /v1/schema", "GET /v1/rows", "GET /v1/stats", "POST /v1/query"],
    });
  }
  list(dir: string) {
    const d = FS[dir] || FS["/data/warehouse"];
    const key = FS[dir] ? dir : "/data/warehouse";
    return delay<Listing>({ dir: key, parent: d.parent, entries: d.entries });
  }
  private table(path: string): SampleTable { const t = TABLES[path]; if (!t) throw new Error("no such file: " + path); return t; }
  async schema(path: string) {
    const t = this.table(path);
    return delay<SchemaResp>({ source: path, format: t.format, engine: t.engine, row_count: t.rowCount ?? t.rows.length, columns: columnsOf(t) });
  }
  async info(path: string) {
    const t = this.table(path);
    return delay<InfoResp>({ path, format: t.format, engine: t.engine, size_bytes: t.size, row_count: t.rowCount ?? t.rows.length, columns: t.cols.length });
  }
  profile(path: string) { return this.stats({ path }); }
  async rows({ path, offset = 0, limit = 100, sort = null, filters = {}, cols = null }: Parameters<Backend["rows"]>[0]) {
    const t = this.table(path);
    let rows = applyFilters(t.rows.slice(), filters);
    const matched = rows.length;
    if (sort) rows = rows.sort((a, b) => cmp(a[sort.col], b[sort.col]) * (sort.desc ? -1 : 1));
    const window = rows.slice(offset, offset + limit);
    let columns = columnsOf(t);
    if (cols && cols.length) columns = cols.map((n) => columns.find((c) => c.name === n)).filter(Boolean) as Column[];
    return delay<RowsResp>({
      columns, offset, num_rows: window.length, matched_rows: matched, total_known: true,
      scanned_rows: t.rows.length, bounded: false, rows: window,
    });
  }
  async stats({ path, filters = {} }: Parameters<Backend["stats"]>[0]) {
    const t = this.table(path);
    const rows = applyFilters(t.rows.slice(), filters);
    return delay<Profile>({ source: path, engine: t.engine, row_count: t.rowCount ?? t.rows.length, scanned_rows: t.rows.length, columns: profileColumns(t, rows) });
  }
  async query({ sql, file, tables }: Parameters<Backend["query"]>[0]) {
    const t = this.table(file || tables?.[0]?.path || "");
    const s = (sql || "").trim();
    const gb = s.match(/group\s+by\s+([a-z_][a-z0-9_]*)/i);
    if (gb && /count\s*\(\s*\*\s*\)/i.test(s)) {
      const col = gb[1], counts: Record<string, number> = {};
      t.rows.forEach((r) => { const k = String(r[col]); counts[k] = (counts[k] || 0) + 1; });
      const rows: Row[] = Object.entries(counts).map(([k, n]) => ({ [col]: k, n }));
      if (/order\s+by/i.test(s)) rows.sort((a, b) => (b.n as number) - (a.n as number));
      return delay<QueryResp>({ columns: [{ name: col, data_type: "Utf8", nullable: false }, { name: "n", data_type: "Int64", nullable: false }], num_rows: rows.length, rows });
    }
    const lim = (s.match(/limit\s+(\d+)/i) || [])[1];
    const rows = t.rows.slice(0, lim ? +lim : 20);
    return delay<QueryResp>({ columns: columnsOf(t), num_rows: rows.length, rows });
  }
  exportUrl() { return null; } // sample mode downloads client-side instead

  // ---- workspace data plane (in-memory, same shapes as LocalStore) ----
  private entry(db: MockDb, id: string): MockEntry {
    const e = db[id];
    if (!e) throw new ApiError("no such workspace: " + id, 404);
    return e;
  }
  async wsList() { const db = seedDb(); return delay(Object.values(db).map((e) => metaOf(e.ws))); }
  async wsCreate(name: string) {
    const db = seedDb(); const now = Date.now();
    const ws: Workspace = { id: mockId("ws"), name: name || "untitled", created_at_ms: now, updated_at_ms: now, connections: [], saved_queries: [], tabs: [] };
    db[ws.id] = { ws, history: [] }; saveDb(db);
    return delay(ws);
  }
  async wsGet(id: string) { const db = seedDb(); return delay(this.entry(db, id).ws); }
  async wsSave(id: string, ws: Workspace, ifVersion?: number) {
    const db = seedDb(); const cur = this.entry(db, id).ws;
    // As the server does: a save that names a version the workspace has left is refused with
    // the document as it is, and a save moves the version strictly forward. Two tabs of this
    // browser share the sample store, so they meet this the way two people on a server do.
    if (ifVersion != null && ifVersion !== cur.updated_at_ms) {
      await delay(null);
      throw new SaveConflict(`workspace ${id} has changed since it was loaded`, cur);
    }
    const merged: Workspace = { ...ws, id, created_at_ms: cur.created_at_ms, updated_at_ms: Math.max(Date.now(), cur.updated_at_ms + 1) };
    db[id].ws = merged; saveDb(db);
    return delay(merged);
  }
  // One person uses the sample store, so it keeps one tab set per workspace, as a server that
  // tells no caller from another does. Two tabs of this browser are two windows of that person.
  async wsTabs(id: string) { const db = seedDb(); return delay<TabSet>(this.entry(db, id).tabs ?? { tabs: null, updated_at_ms: 0 }); }
  async wsSaveTabs(id: string, tabs: WsTab[], ifVersion?: number) {
    const db = seedDb(); const cur = this.entry(db, id).tabs ?? { tabs: null, updated_at_ms: 0 };
    if (ifVersion != null && ifVersion !== cur.updated_at_ms) {
      await delay(null);
      throw new TabsConflict(`the open tabs of workspace ${id} have changed since they were loaded`, cur);
    }
    const set: TabSet = { tabs, updated_at_ms: Math.max(Date.now(), cur.updated_at_ms + 1) };
    db[id].tabs = set; saveDb(db);
    return delay(set);
  }
  async wsDelete(id: string) { const db = seedDb(); this.entry(db, id); delete db[id]; saveDb(db); await delay(null); }
  async wsHistory(id: string) { const db = seedDb(); return delay(this.entry(db, id).history.slice()); }
  async wsRun(id: string, req: RunReq) {
    const db = seedDb(); const entry = this.entry(db, id);
    const cap = Math.min(Math.max(req.limit ?? 10000, 1), 100000);
    const previewN = Math.min(Math.max(req.preview ?? 200, 1), cap);
    const sql = (req.sql || "").trim();
    const started = Date.now();
    const format = req.format ?? (/\.parquet$/i.test(req.path) ? "parquet" : "csv");
    let full: QueryResp | null = null, error: string | null = null;
    try {
      if (sql) {
        // Cap the SQL result BEFORE recording/caching — same bounded-execution contract as the
        // server's plan-level limit (`Engine::query_capped`).
        const q = await this.query({ sql, file: req.path });
        full = { columns: q.columns, num_rows: Math.min(q.num_rows, cap), rows: q.rows.slice(0, cap) };
      } else { const g = await this.rows({ path: req.path, offset: 0, limit: cap }); full = { columns: g.columns, num_rows: g.num_rows, rows: g.rows }; }
    } catch (e) { error = (e as Error).message; }
    const rec: RunRecord = {
      id: mockId("run"), at_ms: Date.now(), sql: sql || null, source_path: req.path, format, flatten: req.flatten || null, json_path: req.json_path ?? null,
      status: error ? "error" : "ok", error, row_count: error ? null : full!.num_rows,
      // Mirror the server: `cached` reports what was actually stored, not what was asked for.
      duration_ms: Date.now() - started, cached: !error && req.cache === true,
    };
    entry.history.unshift(rec); saveDb(db);
    if (error || !full) throw new ApiError(error || "run failed", 400);
    if (rec.cached) MOCK_RESULTS.set(id + ":" + rec.id, full);
    return delay<RunResponse>({ run: rec, columns: full.columns, num_rows: Math.min(previewN, full.num_rows), rows: full.rows.slice(0, previewN) });
  }
  async wsRunResult(id: string, runId: string, offset = 0, limit = 200) {
    const full = MOCK_RESULTS.get(id + ":" + runId);
    if (!full) throw new ApiError("no cached result for run " + runId, 404);
    return delay<QueryResp>({ columns: full.columns, num_rows: Math.min(limit, Math.max(full.rows.length - offset, 0)), rows: full.rows.slice(offset, offset + limit) });
  }
  async wsExport(id: string) { const db = seedDb(); const e = this.entry(db, id); return delay<WorkspaceBundle>({ bundle_version: e.ws.notes?.length ? 2 : 1, workspace: { ...e.ws, tabs: e.tabs?.tabs ?? e.ws.tabs }, history: e.history.slice() }); }
  async wsImport(bundle: WorkspaceBundle) {
    const db = seedDb(); const now = Date.now(); const id = mockId("ws");
    const src = bundle.workspace || ({} as Workspace);
    const ws: Workspace = {
      id, name: (src.name || "imported") + " (imported)", created_at_ms: now, updated_at_ms: now,
      connections: src.connections || [], saved_queries: src.saved_queries || [], tabs: src.tabs || [],
      variables: src.variables || [], // parity with LocalStore::import — offline imports keep {{vars}}
      ...(src.notes ? { notes: src.notes } : {}),
    };
    const history = (bundle.history || []).map((h) => ({ ...h, cached: false }));
    db[id] = { ws, history }; saveDb(db);
    return delay(ws);
  }
}

// ======================================================================
// connect: probe a live server, else fall back to the in-memory backend
// ======================================================================
/** A connection to a server that answered `/v1/engines` with `caps`, through the client that
 *  asked: the connect dialog hands over the client it checked, never a new one. */
export function liveConn(client: LakeletoHttpClient, base: string, caps: Engines): Conn {
  return { mode: "live", base, caps, backend: client };
}
export async function connectLakeleto({ base = "", token = "" }: { base?: string; token?: string } = {}): Promise<Conn> {
  // Always probe live first: `base` empty means same-origin, which is exactly the case when
  // the `lakeleto` binary serves this bundle at `/` (embedded). A `?api=` override points at a
  // remote server / Lakeleto Cloud. Only fall back to the in-memory sample tables when no
  // `/v1/engines` answers (e.g. the design-system preview opened as a file:// page).
  try {
    const client = new LakeletoHttpClient({ base, token });
    return liveConn(client, base, await client.engines());
  } catch (e) {
    // A `status` means the server answered (401/403/5xx/etc.) — a real problem the
    // caller should see, not something to mask behind sample data. Only a genuine
    // network failure (no response at all, e.g. no server / file:// preview) falls
    // through to the in-memory backend.
    if (e instanceof ApiError && e.status != null) throw e;
  }
  const mock = new LakeletoMockBackend();
  const caps = await mock.engines();
  return { mode: "sample", base: null, caps, backend: mock };
}
