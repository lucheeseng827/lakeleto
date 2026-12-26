# Lakeleto configuration reference

Every knob `lakeleto` reads, in one place. Lakeleto is configured by **CLI flags** (a
handful also read an env var). Its one config file is `$LAKELETO_HOME/catalogs.toml`, which
names the catalogs the `catalog` feature reads ([Catalogs](#catalogs-catalogstoml)). Source
of truth: the clap derive in [`src/cli.rs`](../src/cli.rs), the `serve` router in
[`src/api.rs`](../src/api.rs), format detection in [`src/source.rs`](../src/source.rs),
catalog configuration in [`src/catalog/config.rs`](../src/catalog/config.rs), and the
`[features]` in [`Cargo.toml`](../Cargo.toml). Regenerate this file when they change.

The binary is `lakeleto`. The default build is the lean, pure-Rust local reader; every
heavier engine is an off-by-default cargo feature (see [Feature flags](#feature-flags)).
`lakeleto engines` prints which backends are compiled into *your* binary.

## Global flags

Available on every subcommand (clap `global = true`).

| Flag | Env | Default | What it does |
|---|---|---|---|
| `-o`, `--output <fmt>` | — | `table`, or what `--out`'s extension names | Output format: `table` \| `json` \| `ndjson` \| `csv` \| `tsv`, and for rows (`head`, `query`, `catalog ls`) also `arrow` (Arrow IPC file, Feather v2), `arrows` (Arrow IPC stream) or `parquet` (Snappy; needs `--features parquet-out`, which the release binaries have). In `csv` and `tsv` a nested value (a list, struct or map) is written into its cell as compact JSON; the binary formats keep it nested. A binary format is refused when stdout is a terminal. See [Output for other tools](GUIDE.md#output-for-other-tools). |
| `--out <file>` | — | stdout | Write the output to this file (`-` is stdout). It appears only when the command succeeds, renamed into place from a hidden temporary file beside it, so a failed run leaves no half-written file and keeps the one that was there. A run killed outright can leave that file, `.lakeleto.<pid>-<hex>.tmp`, behind. On Unix the temporary file is readable only by you, and the result keeps the permission bits of the file it replaces (a new file gets what any new file gets); ownership and ACLs are not carried over. A symbolic link is followed (another user's in a folder like `/tmp` is refused), and a device, a named pipe or `/dev/stdout` is written to as it is. With no `-o`, the extension picks the format: `.parquet`; `.arrow`, `.feather` or `.ipc`; `.arrows`; `.csv`, `.tsv`, `.json`, `.ndjson` or `.jsonl`. |
| `--engine <choice>` | — | `auto` | Which engine reads: `auto` \| `local` \| `sql` \| `remote`. `auto` = local, unless `--remote-url` is set (then remote). |
| `--remote-url <url>` | `LAKELETO_REMOTE_URL` | unset | A Lakeleto server speaking the `/v1/*` contract — in practice a `lakeleto serve` you run. Setting it implies `--engine remote`. Needs `--features remote`, which the release binaries have. |
| `--remote-token <tok>` | `LAKELETO_REMOTE_TOKEN` | unset | Bearer token for the Lakeleto Cloud endpoint. |
| `--openlineage <url>` | `OPENLINEAGE_URL` (the server: `/api/v1/lineage` is added) | unset (**nothing is sent**) | Send the run of a `check`, a `diff` or an export (`head` or `query` writing `--out` to a file, and `serve`'s `/v1/export`) to this endpoint as OpenLineage events. The flag is the endpoint itself; on any other command it is refused. `OPENLINEAGE_API_KEY` authenticates. Needs the `openlineage` feature, which the release binaries have from 0.7.0. See [OpenLineage events](#openlineage-events). |
| `--lineage-from <kind:url>` | `LAKELETO_LINEAGE_FROM` | unset | The lineage server `lineage` asks, and `serve` answers [`GET /v1/lineage`](#lineage-beside-a-table) from: `marquez:<url>` (Marquez) or `dagron:<url>` (dagron's gateway), by its root. `LAKELETO_LINEAGE_TOKEN` authenticates. Needs the `openlineage` feature (in the release binaries from 0.7.0). See [Lineage beside a table](#lineage-beside-a-table). |
| `--format <name>` | — | inferred | Read the source as this format instead of inferring it (see [Supported inputs](#supported-inputs)); `?format=` on the API. |
| `--json-path <pointer>` | — | detected | Read a JSON document's rows (or a YAML, MessagePack or CBOR one's) from this place: a JSON Pointer (`/response/items`) or a top-level member name (`data`); `""` unwraps nothing. `?json_path=` on the API. See [JSON layouts](#json-layouts). |
| `--flatten[=<levels>]` | — | off | Read struct columns as one column per field, named by its path (`user.geo.lat`); `--flatten` is every level, `--flatten=1` the first only. Any format. `?flatten=` on the API. See [Flattening nested columns](#flattening-nested-columns). |
| `--sql-memory <bytes>` | `LAKELETO_SQL_MEMORY` | half the machine's memory (a quarter of that for `serve`, `open` and the desktop app) | The most memory one SQL query's sorts, aggregates and joins hold. Past it a sort or an aggregate spills to disk (`--spill-dir`) and goes on, slower; a join, which cannot spill, stops the query with a `too large` error (HTTP 413 from `serve`) naming this flag. A size as for `--max-decompressed`, or `unlimited` (nothing spills, as before 0.7). The default is half the machine's memory, or of the process's cgroup limit where that is smaller (Linux): a container's, or that of a cgroup below the root, such as a systemd service's `MemoryMax=` or a container sharing the host's cgroup namespace, the tightest from the process's own cgroup up; 4 GiB where it cannot be read (Windows, and any system other than Linux and macOS). Each query has its own pool. `serve`, `open` and the desktop app run up to four queries at once, so by default each is given a quarter of that half (at least 16 MiB), and the four running hold half the machine's memory together; a `--sql-memory` given is each query's. A streamed answer (`stream: true`) from the SQL engine gives back its place among the four once it opens but keeps its query's pool until it is delivered, and up to 16 are delivered at once: a server that streams can hold 20 pools, four running and 16 being delivered, so size it, or `--sql-memory`, for those. What it does not count: the rows a scan decodes on their way to an operator, and an Iceberg table's deletes (held for the query as the grid holds them). Builds with `sql`. |
| `--spill-dir <dir>` | `LAKELETO_SPILL_DIR` | the system's temporary directory | Where SQL queries spill past `--sql-memory`: an existing directory, on a disk with room for what a query sorts. A query's files are removed when it ends. Refused at start if it is not a directory. Builds with `sql`. |
| `--max-decompressed <bytes>` | `LAKELETO_MAX_DECOMPRESSED` | `4GiB` | The most bytes one read decompresses a compressed file (`t.csv.gz`) to; a read that needs more stops with a `too large` error (HTTP 413 from `serve`). A guard against a small file that inflates without end: the grid's first rows stop long before it. A number of bytes, or one with a suffix in powers of 1024 (`512M`, `8GiB`). Applies to SQL, `serve` and `mcp` too. |

## Subcommands

| Command | Positional | Flags | What it does |
|---|---|---|---|
| `schema <path>` | `path` | — | Columns, types, nullability, row count (exact for Parquet and Arrow files, from the footer). |
| `head <path>` | `path` | `-n`, `--rows <N>` (default `10`) | Preview the first N rows. |
| `profile <path>` | `path` | `--scan <N>` (default `10000`), `--fast` | Per-column null %, distinct, min/max, samples from a bounded scan of `--scan` rows. `--fast` uses the Parquet footer statistics (no row scan; exact nulls/min/max over the whole file, distinct/samples not computed). |
| `info <path>` | `path` | — | Quick source info: path, format, engine, size (a table directory: the files under it), row count, column count. |
| `engines` | — | — | List the engine backends compiled into this binary and their capabilities. |
| `drift <dir>` | `dir` | `--ref <file>`, `--fail-on <kinds>`, `-o table\|json` | The schema variants across a directory of Parquet files, read from their footers with no row read: which files and partitions hold each, how each differs from a reference, and every column the files give more than one type. Exits 3 on a kind `--fail-on` names. See [Schema drift across a directory](#schema-drift-across-a-directory). |
| `lineage <table>` | `table` | `--lineage-from` (global), `-o table\|json` | The jobs that wrote the table and the jobs that read it, as the lineage server `--lineage-from` names knows them, by the name Lakeleto's own events give the table. A table the server has no record of is said so, with exit 0. See [Lineage beside a table](#lineage-beside-a-table). **Needs the `openlineage` feature** (in the release binaries from 0.7.0). |
| `observe <table>` | `table` | `--monitor <slug>` (required), `--pulse <url>` (or `DONEYET_API_URL`), `--at-now`, `-o table\|json` | Send the table's row count, size and last change to a Pulse monitor, from its metadata only. The token is `DONEYET_ADMIN_TOKEN`'s. See [Pulse observations](#pulse-observations). **Needs the `observe` feature** (in the release binaries from 0.7.0). |
| `query <sql>` | `sql` | `--file <path>`, `--table <NAME=PATH>` (repeatable) | Run read-only SQL over one or more tables. Needs `--engine sql` (`--features sql`) or `--engine remote`. `--file` registers the source as table `t`; `--table name=path` registers a named table. Rejects non-`SELECT`/`WITH`/`EXPLAIN`. |
| `create-table <name>` | `name` | `--write-dir <dir>` (env `LAKELETO_WRITE_DIR`), `--sql <sql>` or `--sql-file <file>`, `--file <path>`, `--table <NAME=PATH>` (repeatable), or `--check-report <file>…` | Write a query's result, a copy of one table, or `check -o json` reports as rows ([Check reports as a table](#check-reports-as-a-table)), as a **new** Parquet table at `<write-dir>/<name>.parquet`. Never replaces anything: a name that exists is refused (exit 1). Streams to disk, with no row cap. See [New tables](#new-tables). **Needs `--features parquet-out`**, as the release binaries have. |
| `serve` | — | see [`serve` flags](#serve-flags) | Serve the HTTP/JSON API + embedded SPA. **Needs `--features serve`.** |
| `open <path>` | `path` | `--addr`, `--default-scan`, `--token`, `--root` | Start the server and launch a browser tab deep-linked to `path` (`?path=`). **Needs `--features serve`.** |
| `mcp` | — | see [`mcp` flags](#mcp-flags) | Serve the tables to an AI agent over the Model Context Protocol, on stdin and stdout: the read-only tools in [`mcp` tools](#mcp-tools). An MCP client starts it. `serve` answers the same tools at `POST /v1/mcp`: see [MCP over HTTP](#mcp-over-http). **Needs `--features mcp`.** |
| `flight` | — | see [`flight` flags](#flight-flags) | Serve the tables named with `--table` to Flight SQL clients (ADBC in Python, R, Go and Java; JDBC tools; notebooks), read-only, over gRPC. See [Flight SQL server](#flight-sql-server). **Needs `--features flight`.** |

`query` on `--engine local` is an error (the local reader has no SQL planner). Without
the `sql`/`remote` feature, `query` returns a "rebuild with `--features sql`" message.

### `serve` flags

The `serve` subcommand exists only when built with `--features serve`.

| Flag | Env | Default | What it does |
|---|---|---|---|
| `--addr <host:port>` | `LAKELETO_ADDR` | `127.0.0.1:8080` | Bind address for the HTTP listener. Loopback by default. |
| `--default-scan <N>` | — | `10000` | Row cap for `/v1/profile` when the request omits `scan`. |
| `--token <TOKEN>` | `LAKELETO_TOKEN` | unset (**API open**) | Require this bearer token on every `/v1/*` route (`Authorization: Bearer <TOKEN>`, or `?token=` on a loopback bind). `/healthz` + the SPA stay open. Constant-time compared. An empty or blank one is refused at start, not taken for no token. |
| `--allowed-host <NAME>` | `LAKELETO_ALLOWED_HOSTS` (comma-separated) | none | With no `--token`, also answer requests addressed to this host name. Repeatable. A name alone (`lakeleto.internal`): no scheme, port or wildcard. Ignored with a `--token`. See [Which names a server with no token answers](#which-names-a-server-with-no-token-answers). |
| `--root <dir>` | — | unset (any path) | Confine `/v1/*` file access to this directory; reads/browse outside it (and all object-store URIs) are refused with a uniform 403. A relative path is taken from it, not from where the server was started. Canonicalized at startup — a missing/non-dir path fails fast. Each file of a Parquet directory is checked again as it is opened, by the kernel or by the opened file's own path on Linux and macOS: see [What `--root` confines](#what---root-confines). |
| `--workspace-remote <url>` | `LAKELETO_WORKSPACE_REMOTE` | unset (local store) | Sync the workspace data plane (`/v1/workspaces/*`) to another server instead of the on-disk store. Needs `--features remote`, which the release binaries have. |
| `--workspace-remote-token <tok>` | `LAKELETO_WORKSPACE_REMOTE_TOKEN` | unset | Bearer token for `--workspace-remote`. |
| `--write-dir <dir>` | — (deliberately no env var) | unset (**creates no tables**) | Let the API write **new** tables under `<dir>`: `POST /v1/tables` and saving a run as a table. With `--root`, `<dir>` must be inside it. A table is never replaced. See [New tables](#new-tables). |
| `--stream-max-time <SECONDS>` | `LAKELETO_STREAM_MAX_TIME` | unset (**no limit**) | How long a streamed query may take to deliver in all, its client reading or not, before it is cut as a stalled one is: 1 to 86400. Unset, a client that keeps reading, however slowly, keeps its stream's place for as long as its answer takes. See [the query limits](#serve-httpjson-endpoints). |
| `--stream-stall <SECONDS>` | `LAKELETO_STREAM_STALL` | `60` | How long a streamed query waits for a client that stays connected and reads none of it, before the stream is cut and its place given back: 1 to 3600. There is no "never": a stalled reader holds one of the 16 stream places until it is up. See [the query limits](#serve-httpjson-endpoints). |
| `--otlp-endpoint <url>` | — | unset (**nothing is sent**) | Send a trace of each `/v1` request, and of the engine calls made for it, to this OpenTelemetry collector over OTLP/HTTP: its base URL (`http://localhost:4318`, to which `/v1/traces` is added) or its `/v1/traces` URL. `https`, or plain `http` to this machine only. Refused, before the server starts, by a build without `--features otel`, which the release binaries do not have yet. See [OpenTelemetry traces](#opentelemetry-traces). |

`open` takes the same `--addr`/`--default-scan`/`--token`/`--root` flags as `serve`
(no workspace-remote flags, and no `--allowed-host`).

#### Which names a server with no token answers

A server with no `--token` answers a request only when it is addressed to an IP address
(`127.0.0.1`, `[::1]`, `192.168.1.20`, any other), to `localhost` or a name under `.localhost`,
to the name in `--addr` if it has one, or to a name listed with `--allowed-host`. Anything else
is a `403` naming the flag, on every route: the UI and `/healthz` too.

This is the server's guard against DNS rebinding. A web page on a name its author controls can
point that name at `127.0.0.1` after the page loads; the browser then treats the server as the
page's own origin, and would hand the page whatever `/v1/*` answers, every file under `--root`
included. The browser still sends the page's name as `Host`, and that is what is refused. An IP
address cannot be rebound, and browsers keep `localhost` and its subdomains on the machine.

A server with a `--token` answers any name: a page that rebound a name has no token.

What needs a name listed, on a server with no token:

- a container or pod reached by its service name (`http://lakeleto:8080` from another container
  in the same compose project or cluster): `--allowed-host lakeleto`;
- a name in `/etc/hosts` or on the LAN (`http://nas.local:8080`): `--allowed-host nas.local`;
- a reverse proxy that passes the client's `Host` through: the name clients use. A proxy that
  sends its own upstream address as `Host` (an IP, or `localhost`) needs nothing.

A tokenless server reached by a name beyond your own machine is open to whoever reaches it;
`--token` is what closes it. The name a request was addressed to is checked whether it came as
`Host` or as the authority of an HTTP/2 or absolute-form request.

### `mcp` flags

The `mcp` subcommand exists only when built with `--features mcp`. It reads with the engines the
build has, as `serve` does; the global `--engine`, `--remote-url` and `-o` flags don't apply.

| Flag | Default | What it does |
|---|---|---|
| `--root <dir>` | unset (any path) | Read only under this directory: anything outside it, and every object-store, database and catalog reference, is refused with a `forbidden` error; relative paths are taken from it. Canonicalized at startup — a missing/non-dir path fails fast. The same check as `serve --root`: see [What `--root` confines](#what---root-confines). |
| `--default-scan <N>` | `10000` | Rows `profile` scans when the call doesn't say. |
| `--max-rows <N>` | `1000` | The most rows `preview` and `query` return in one call (at least 1). |
| `--max-bytes <N>` | `32768` | The most bytes of JSON one call returns (at least 1024); rows, entries or columns past it are left out, and the result says `truncated`, even if none are left (a single row bigger than the room). Any tool's result whose other fields alone come within 256 bytes of the cap, such as a `preview`'s `columns` for thousands of columns, is refused as `too_large` rather than sent over it. |
| `--timeout <secs>` | `30` | How long a call may run. The engines stop at the deadline; a call one doesn't stop is answered with a `deadline` error a second after it, and its late result is dropped. A number too large for the clock to keep is no limit. |

### What `--root` confines

`serve`, `open` and `mcp` take `--root <dir>`. Every read is then confined to `<dir>`:

- **A relative path is the root's.** `sales/orders.parquet` names `<dir>/sales/orders.parquet`
  on every route and tool that takes a path, wherever the server was started, and one that climbs
  out (`../orders.parquet`) is refused as any path outside is. An absolute path is read as given,
  and confined. Without `--root`, a relative path is the working directory's. Over HTTP since
  protocol `1.12`: before it, `serve` read a relative path from its working directory.
- **A path sent back is named from the root too,** so an answer doesn't say where the root sits
  on the server's machine. A listing's folder, its parent and each entry (`/v1/list`, MCP's
  `list`) are `sub`, `.` and `sub/a.csv` however the folder was asked for, relatively, absolutely
  or through a link, with `/` between folders on a server on Windows too; the root itself is `.`
  and has no parent. `/v1/info`'s `path` and
  `/v1/drift`'s `dataset` are named the same way. Since protocol `1.13`; before, they were
  absolute. What the server keeps for later names a table absolutely still: a workspace run's
  source, a new table's origin and a table's name in the lineage events it sends.
- **When a read is planned,** its path is resolved, links and all, and must lie under the root.
  Anything else, and every object-store, database and catalog reference, is refused uniformly
  (`403`, or a `forbidden` error over MCP), whether or not it exists. A single file, and the data
  files an Iceberg or Delta table's metadata names, are checked this way. A directory's file sizes
  and times are read through its listing.
- **The SQL engine opens the path that was checked,** not the one asked for, and is not asked to look
  for a file that is not there: under a root a path is no pattern, and `sales/*.csv` is not found
  unless a file has that name. A directory read as CSV, TSV or Arrow (`format=csv`) is refused when
  anything in it, at any depth, leads outside, and one of Parquet files when a link to a directory or
  to a `.parquet` file does. So is a mart whose promotion records or withdrawals do.
- **Links in a directory of data files,** with a root or without: one that leads back to a directory
  it is in is passed over among Parquet files, and refused where the directory is read as CSV, TSV or
  Arrow. Any other is followed, so that what two links lead to is read twice. When more than 100,000
  entries have been listed again that way, and ten times as many as were listed the first time, the
  directory is refused.
- **What an answer can still tell** of a link in the root that leads outside is whether it leads to a
  directory, to a file or to nothing. Nothing in it is read out or listed.
- **Each file of a Parquet directory is checked again as it is opened** (its schema, its rows, SQL
  over it and its drift), not only when the directory was listed. The path it resolves to must be
  under the root and is the one opened, so a link put in the directory after it was listed leads
  nowhere outside the root. What else holds depends on the platform:
  - **Linux 5.6 and later:** the kernel resolves the path again beneath the root (`openat2`),
    refusing a link anywhere on the way. A folder above the file swapped for a link since it
    resolved is refused too, and nothing outside the root is opened or has its type told. The
    located file's own path is read back (`/proc/self/fd`) and checked before its type is, so the
    root itself swapped for a link since the start is refused the same way.
  - **macOS:** the file is opened refusing a link anywhere on the way (`O_NOFOLLOW_ANY`, macOS 11
    and later; before 11, a link in its last place only), and the opened file's own path is read
    back (`F_GETPATH`) and checked under the root. A regular file reached through a folder swapped
    for a link is refused: on macOS 11 and later it is not opened, and before 11 it is opened, then
    refused, unread. A file that also has a name outside the root (a hard link) may be read back by
    that name, as `F_GETPATH` gives a name the file was opened by, and is then refused: the check
    fails closed.
  - **Linux, where `openat2` is not offered** (an older kernel, or a sandbox that refuses it): the
    file is opened without following a link in its last place, and its own path is read back and
    checked. A regular file reached through a folder swapped for a link at that instant is opened,
    then refused, unread.
  - **Windows:** any part of the path is followed.

  On macOS and where `openat2` is not offered, the check of the file's type made before it is
  opened still follows a folder swapped for a link at that instant, and so shows one thing about
  what the link reaches outside the root: a pipe or a device there is reported as not a regular
  file. Such a swap takes write access inside the root.
- **Where the opened file's path cannot be read back** (on Linux, `/proc/self/fd` cannot be read;
  on macOS, `F_GETPATH` fails), each file of a directory is refused (`403`, naming why), and the
  server says so once as it starts (`lakeleto: WARNING --root …`) and still starts. A single file is
  still read. No flag turns the read-back off: without it, what is left is the open by path, whose
  check a folder swapped for a link at that instant gets past. On such a host, make `/proc`
  readable; running without `--root` instead lifts the confinement from every read, not only these.
  On Linux that start check holds the root without reading it (`O_PATH`), so a root that can be
  passed through but not listed is checked; macOS has no `O_PATH`, so there such a root is not
  checked at the start, and its files still are as they are opened.
- **A file of a directory that is not a regular file** (a pipe or a device named `*.parquet`) is an
  error, with `--root` or without, found before it is opened: opening a device can have effects.
  With `openat2` it is checked on the file the kernel located beneath the root, which is the one
  then opened. Where a file is opened by its path, one swapped in at the instant between that check
  and the open is opened, then refused: on Linux and macOS that open does not wait (`O_NONBLOCK`)
  and takes no terminal (`O_NOCTTY`).

### `flight` flags

The `flight` subcommand exists only when built with `--features flight`, as the release binaries
are from 0.7.0. It reads with the build's
engines, its statements run by the SQL engine; `--remote-url` is refused, and `-o` and `--out` don't
apply.

| Flag | Env | Default | What it does |
|---|---|---|---|
| `--addr <host:port>` | `LAKELETO_FLIGHT_ADDR` | `127.0.0.1:50051` | Bind address for the gRPC listener. Loopback by default. Any other address needs `--tls-cert` and `--tls-key`, or `--plaintext`; one with no `--token` is warned about on start. |
| `--tls-cert <PEM>` | `LAKELETO_FLIGHT_TLS_CERT` | unset | Speak TLS (`grpc+tls://`) with this certificate chain, leaf first. Needs `--tls-key`. A certificate or key that cannot be read or used stops the start. |
| `--tls-key <PEM>` | `LAKELETO_FLIGHT_TLS_KEY` | unset | The private key of `--tls-cert`. |
| `--plaintext` | — | off | Serve plaintext gRPC on an address other than loopback, for a TLS proxy or tunnel in front of the server. Refused with `--tls-cert`. |
| `--token <TOKEN>` | `LAKELETO_TOKEN` | unset (**open**) | Require this token on every call: `authorization: Bearer <TOKEN>`, or a log-in with it as the password. Constant-time compared. An empty or blank one is refused at start, not taken for no token. |
| `--table <NAME=REF>` | — | required, repeatable | A table to serve: a path, an object-store URI or a catalog reference, reached in SQL as `NAME`. A database URI is refused at start: its tables are queried in the database, past the SQL engine's names, read-only check and cap, so query the database with its own ADBC driver. A name is letters, digits and `_`, not starting with a digit, and is lowercased as SQL folds it (`Items` is `items`); two that come out the same are refused. |
| `--max-rows <N>` | — | `1000000` | The most rows one statement returns (at least 1). A result with more ends in a `RESOURCE_EXHAUSTED` error, never a short result. |
| `--timeout <secs>` | — | `300` | How long a statement may take, from the request that runs it to the end of reading its result, a client that stops reading included (at most `604800`, a week). |

### `mcp` tools

JSON-RPC 2.0 over stdio, one message per line; nothing else is written to stdout. Protocol
revisions `2024-11-05` to `2025-11-25`, through the `initialize` handshake; a client of a later
revision falls back to it when its `server/discover` probe gets "method not found". Calls run
concurrently, up to 16 at once (one more is refused as `busy`); `notifications/cancelled` stops
one, and `ping` is answered during a long call.

`tools/list` offers only what the build and flags can run: `query` needs `sql` (or a database
driver, for a database's own SQL), `checksum` needs `sql`, on the machine that has the tables, and `catalog_ls`
needs `catalog` and no `--root`. A result is one text item holding compact JSON. Rows are arrays in
the order of `columns`, with `null` for a null cell. A result that was cut has `"truncated": true`
and a `note`.

| Tool | Arguments | Result |
|---|---|---|
| `list` | `path` (default: the root, else the working directory) | `dir`, `parent`, `entries` (`name`, `path`, `kind`: `dir`\|`file`, `format`, `size`). A database URI lists its tables; a `catalog://` reference, a namespace. |
| `describe` | `path`; `format`, `json_path` | `source`, `format`, `engine`, `row_count` (`null` when the table doesn't record one), `size_bytes`, `statistics`, `columns` (`name`, `data_type`, `nullable`, and from a local Parquet file's footer `null_count`, `min`, `max`). Reads no rows. |
| `preview` | `path`; `rows` (default 20), `offset`, `columns`; `format`, `json_path` | `offset`, `row_count` (when known), `columns`, `rows`. |
| `profile` | `path`; `scan` (default `--default-scan`, at most 100,000 unless that is larger; `0` reads a Parquet footer only); `format`, `json_path` | The `/v1/profile` body: `row_count`, `scanned_rows`, `columns` (`null_count`, `null_fraction`, `distinct`, `min`, `max`, `sample`, …), without a column's distribution, so the reply's byte cap is spent on columns. |
| `query` | `sql`; `path` (the table `t`) and/or `tables` (`[{name, path, format?, json_path?}]`); `rows` (default 100) | `columns`, `rows`. One `SELECT`, `WITH` or `EXPLAIN` statement; a database URI's SQL runs on the database. |
| `checksum` | `path`; `against`; `columns`; `format`, `json_path`, and `against_format`, `against_json_path` | `source`, `row_count`, `sum`, `spec`, `digest`, `columns` (`name`, `form`), as [`checksum`](GUIDE.md#do-two-stores-hold-the-same-rows-checksum) gives them. With `against`: `same`, and `against` (`source`, `row_count`, `sum`), each column written in one form for both. Where one of them has a column alone, `same` is `false`, and `same_in_shared_columns`, `only_in_path` and `only_in_against` say the rest. Reads every row of both, and a text file (CSV, JSON and the like) twice: for the types of its columns, then for its rows. |
| `catalog_ls` | `reference` (default `catalog://`) | At `catalog://`, `catalogs` (`name`, `type`, `uri`, `reference`), from configuration with no network call; below it, `entries` (`name`, `kind`: `namespace`\|`table`, `reference`). |

A refused or failed call is a result with `"isError": true` and the text
`{"error": <kind>, "message": …}`. The kinds are `forbidden` (outside `--root`, or refused by a
catalog), `not_found`, `query` (the SQL failed, or wrote and was refused), `deadline`,
`cancelled`, `busy` (16 calls are running), `unsupported_format`, `unsupported` (the build lacks
a feature), `too_large`, `remote`, `invalid_arguments` and `failed`. A malformed request, an unknown tool or an unknown
method is a JSON-RPC error instead (`-32602`, `-32601`).

### MCP over HTTP

A `serve` built with the `mcp` feature answers the same tools at `POST /v1/mcp`, on MCP's
streamable HTTP transport (protocol `1.11`), so an agent can reach a running server rather than
start a process of its own. Every message is read as `lakeleto mcp` reads a line: the same tools,
the same results and refusals. One answer differs: a call its client cancels is answered at once
with a `cancelled` refusal, which the client sets aside, where `lakeleto mcp` sends nothing,
since the transport answers every request.

- **Access.** It is a `/v1` route: under the server's `--token` (as `Authorization: Bearer`; the
  `?token=` form only on a loopback bind) and confined to its `--root`. A relative `path` is
  taken from the root, as over stdio and on every route.
- **Limits.** Those of `lakeleto mcp` when no flag is given: 1,000 rows and 32 KiB of JSON a call,
  and a 30-second deadline. `profile` scans the server's `--default-scan`. Eight calls run at
  once, and a ninth is answered `busy`. A `query` and a `checksum` also take one of the server's
  places for queries, waiting up to 10 seconds, so an agent runs no more calls of
  SQL at once than the web app may. A `checksum` with `against` reads its two tables at the same time
  in its one place.
- **One message per request.** The body is one JSON-RPC message, as `Content-Type:
  application/json` (`415` otherwise). A request is answered `200` with its JSON-RPC response as
  `application/json`. A notification or a response is accepted `202` with no body. A message
  that can't be read as a request (not JSON, a batch, an `id` that isn't a string or number) is a
  `400` carrying a JSON-RPC error with a `null` id.
- **Revisions.** `2025-03-26` to `2025-11-25`, the ones with this transport. A client asking
  `initialize` for `2024-11-05` is offered `2025-11-25`. A request naming any other revision in
  `MCP-Protocol-Version` is a `400`; one naming none is taken as `2025-03-26`, as the transport
  says.
- **No stream, and a session only for cancelling.** A `GET` (the transport's server-to-client
  stream) and a `DELETE` (ending a session) are `405`. `initialize` is answered with an
  `Mcp-Session-Id` no one can guess (128 random bits), and a client sends it back on each request,
  as the transport says. A `notifications/cancelled` sent with it stops the call its `requestId`
  names among that session's calls, a `query` waiting for a place included: the call is answered
  `cancelled` at once, and its engine stops at its next check, keeping its place until then. Request
  ids repeat across clients, so a cancellation sent without a session does nothing. In a session,
  an `id` names one running call at a time; a second is refused, as over stdio. Only a session the
  server named is taken: any other `Mcp-Session-Id` is a `404` with a JSON-RPC error, as the
  transport answers a session the server does not know, and the client sends `initialize` again.
  The server keeps the last 1,024 sessions it named, each for a day since its last use, and
  any with a call still open, so that call can be cancelled; none across a restart. A call is
  taken in a session only while the server keeps it: one whose session is forgotten as it
  arrives is a `404` too, and is not run, so every call taken in a session can be cancelled. An
  id that is not 1 to 128 visible ASCII characters is a `400`, and requests with no session are
  taken. A call also stops at its deadline, or when its client closes the connection.
- **From a web page.** A request with an `Origin` header is answered only when the origin is the
  server's own, as `Host` names it, and, on a loopback bind, only by a loopback name
  (`localhost`, `127.0.0.1`, `[::1]`). Otherwise it is a `403`. This is the transport's guard
  against a page that rebinds its own name to `127.0.0.1`. Agents and proxies send no `Origin`.
  Off loopback, a page is stopped by the server's token, or, on a server with none, by the
  [names it answers](#which-names-a-server-with-no-token-answers).

`examples/mcpdef/lakeleto.toml` puts [MCPdef](https://github.com/lucheeseng827/mcpdef) in front
of the route. MCPdef holds the server's token, takes a key from each agent instead, allows only the
read tools, and keeps its own audit log of each call, under the agent's name. All the agents share
one session, so that the ninth call at once waits in MCPdef and is not answered `busy`.
`examples/mcpdef/check.sh` runs the two together, and CI runs it.

## Supported inputs

Format detection order (`src/source.rs`): **object-store URI → directory shape →
extension → magic bytes**. Override with `--format` / `?format=` (accepts
`parquet`/`pq`, `csv`, `tsv`, `json`/`ndjson`/`jsonl`/`geojson`, `arrow`/`arrows`/`feather`/`ipc`,
`text`/`txt`/`data`/`dat`, `arff`, `excel`/`xlsx`/`xls`/`ods`, `xml`, `avro`,
`msgpack`/`messagepack`/`mpk`, `cbor`, `yaml`/`yml`, `iceberg`).

When Lakeleto chooses how to read a file — a separator it sniffed, a header it found or did not,
lines it skipped, the sheet it read — `schema` says so on a `read as:` line, and `/v1/schema`
(and MCP's `describe`) carries it as `read_as`. A file read in its format's own dialect (a comma CSV with a
header) has none.

| Input | How it's recognized | Read by |
|---|---|---|
| `.parquet` / `.pq` file | extension, or `PAR1` magic bytes when the extension is unknown | local (default): pages compressed with Snappy, gzip or LZ4 in every build, zstd (Polars' default) and Brotli with `--features compression`, and zstd with `iceberg` too; a codec the build lacks is refused, naming the feature. `schema`, `info` and `profile --fast` read only the footer, so they read any codec. |
| `.csv` file | extension. Comma-separated under a header; when commas do not split its lines and `;`, a tab or `|` does, that is the separator (Europe's CSV, `winequality-red.csv`), and a row whose every field is empty is skipped (a comma CSV keeps it, as nulls). Text whose first 64 KiB is not UTF-8 is read as Windows-1252; a byte past them that is not UTF-8, in a file whose first 64 KiB are, fails the read. | local (default); `sql` natively for a comma CSV, through the local reader otherwise |
| `.tsv` file | extension (read tab-delimited); `--format tsv` forces tab for any name | local (default) |
| Plain-text table: `.data`, `.test`, `.txt`, `.dat` | extension; the separator (`,` `;` tab `\|`, or runs of spaces and tabs), the header (text over columns of numbers; `column_1`… when there is none), lines before the table, spaces after each separator and `?` as missing are sniffed from the first 64 KiB, as the UCI repository writes its files. Text that splits into no table is refused. A row whose every field is empty or `?` is skipped, as the UCI files' trailing `;;;;` rows are. A listing (the browser, `/v1/list`, MCP's `list`) shows a `.txt` or `.dat` only in a folder that holds no other table, as it does a YAML file. | local (default); `sql` through the local reader |
| Weka ARFF: `.arff` | extension; the header declares each column: `numeric`/`real` → Float64, `integer` → Int64, nominal (`{a,b}`) and `string` → text, `date` in ARFF's default form → Timestamp. Dense and sparse rows, `?` missing. | local (default); `sql` through the local reader |
| Spreadsheet: `.xlsx`, `.xlsm`, `.xlsb`, `.xls`, `.ods` | extension; the first sheet with cells, its header the widest row of text above the typed rows (a title above it is skipped; a row of text below it is data; of two as wide, the first), or the first row when text runs past ten rows or makes up the sheet, each column typed by its cells (whole numbers Int64, numbers Float64, dates Timestamp, booleans, mixed → text). Read whole: a file over 512 MiB is refused, and so is a `.xlsx`, `.xlsm`, `.xlsb` or `.ods` whose ZIP directory declares more than 512 MiB inflated. A member that inflates past the size it declares is refused as it is read, so a file cannot understate its way past the limit. A sheet is held as a grid of every cell from its first value to its last (and an `.xls` or `.ods` as all its sheets at once, with a grid of formulas each): grids over 256 MiB are built only when at least one cell in four holds a value, so a sheet of a few values far apart is refused before its grid is built, naming its cells and values. In an `.xls`, `.xlsx`, `.xlsm` or `.xlsb`, a cell is counted once however often the file writes it (a formula's string value, or a record or `<c>` written again to the same cell), as calamine builds it once, and a sheet spanning more cells than calamine builds (100,000,000 cells in calamine 0.39) is refused as too large; an `.ods` writes each cell once, in order. The text the cells hold counts toward the 256 MiB, and past it they may hold at most four times the sum of the text the file writes and 32 bytes (a cell, on 64-bit) for each cell it writes a string into: a long shared string copied into many cells, or a run of spaces an `.ods` makes from a count, is refused before it is copied. The text of an `.xls`'s formulas, which calamine renders from their tokens when it opens one, is not counted yet. A file is read as the format its bytes are, whatever its extension. A workbook file is parsed once a version: its schema, the grid's windows and SQL's passes read the sheet parsed the first time, and requests that arrive together wait for the one parse. Up to 256 MiB of parsed sheets are kept, the least recently used dropped first; a sheet heavier than that is parsed for each read. A workbook on an object store is fetched whole, by its version, and kept as a file is; one the store reports larger than 512 MiB is refused before it is fetched. A read of a kept workbook asks the store for its version and fetches its first byte, so a credential that can no longer fetch the object (an S3 `GET` refused, say, while its `HEAD` is not, as for an SSE-KMS object once `kms:Decrypt` is withdrawn) is refused rather than read from what was kept. | `--features excel` (the release binaries have it); `sql` through the local reader |
| XML: `.xml` | extension, or `--format xml` / `?format=xml` for a feed (`.rss`, `.atom`); the rows are an element that repeats: from the root down, through elements wrapping a single child, to the first element whose children include a name that repeats, its most frequent child (an Atom feed's `<entry>`, a Socrata export's inner `<row>`), or where none repeats the child holding the most, and an element holding no elements below its children is one row. The columns are a row's attributes, and each element inside it by its path from the row (`address.city`), an attribute of one by the element's path and its name (`country.id`); names are local (a namespace prefix dropped, namespace declarations left out), and a name a row holds twice gets `_2`, `_3`…. A value is an element's own text, trimmed, with CDATA and character references; an element with none is null. Both are surveyed over the whole document, kept per version, so a field first seen in the last row is a column; then the rows are typed and read as CSV is (`read as:` names the rows' element and path). No entity a document declares is read, so an external one (XXE) or an expanding one fails the read; a document nested deeper than 256 elements, with more than 100,000 element paths or 16,384 columns, or whose element names or columns' paths take more than 64 MiB in all, is refused, and so is a row holding more than 16,384 values or more than 64 MiB by an estimate of what is held of it, counted as it is read (its text and attribute values, and each element's and attribute's path and 64 bytes besides). UTF-8, or Windows-1252 where the declaration names ISO-8859-1 or Windows-1252; UTF-16 and other encodings are refused by name. | `--features xml` (the release binaries have it); `sql` through the local reader |
| A table in a ZIP: `data.zip/iris.data`, or `data.zip` alone | a path whose nearest existing ancestor is a `.zip` file names a member, through ZIPs inside it too (`outer.zip/inner.zip/t.csv`). The archive alone opens its one table — a `.txt`, `.dat`, `.test`, `.yaml` or `.yml` only when it holds no other — and otherwise lists them with the paths to open. Hidden files and `__MACOSX` are skipped. The browser lists an archive as a folder. | `--features zip` (the release binaries have it). A member is inflated as it is read, each read stopping at `--max-decompressed`, and checked against its checksum; a ZIP inside one is opened in memory, under 512 MiB, once a version of the file (requests that arrive together wait for the one inflation) and kept inflated for the next read when it fits in 256 MiB of them, the least recently used dropped first — a heavier one is inflated for each read; and ZIPs inside ZIPs four deep at most: a deeper one is refused before it is inflated. Stored and deflated members are read; an encrypted one, another method, and Parquet or Arrow inside an archive (read by seeking) are refused, naming why. `--root` confines the archive. |
| `.json` / `.ndjson` / `.jsonl` / `.geojson` | extension; the layout comes from the bytes — see [JSON layouts](#json-layouts) | local (default); `sql` through the local reader, streamed — from an object store too |
| YAML, MessagePack, CBOR: `.yaml` / `.yml`, `.msgpack` / `.mpk`, `.cbor` | extension, or for CBOR its self-describe tag (`d9 d9 f7`) when the extension is unknown. Each is turned into JSON text as it is read and read as JSON is, so every [JSON layout](#json-layouts), `--json-path` and `--flatten` apply; one value, or YAML documents, MessagePack values or a CBOR sequence one after another, a row each. Bytes (MessagePack's and CBOR's, YAML's `!!binary`) are lower-case hex; MessagePack's timestamps and CBOR's epoch times (tag 1) RFC 3339 text in UTC, or seconds since the epoch outside the years 0000 to 9999; another MessagePack extension `{"type": n, "data": "<hex>"}`; a CBOR bignum its number, exact to 128 bits; any other CBOR tag the item it tags; `undefined` and a float that is not finite null; a CBOR simple value without a meaning `{"simple": n}`. A map key that is a number, a boolean or null is its JSON text; one that is a list or a map is refused, and so are two keys of one map that are the same column name (a key written twice, `1` and `"1"`, `~` and `"null"`), which a JSON file would read as one. YAML is YAML 1.2's core schema: only `true`/`false` (any case) are booleans; a number written with a leading zero (`017`) or an underscore (`1_000`) is text; `0o17` and `0x1F` are numbers; `.nan` and `.inf` are null; dates are text; `!!binary` is hex, `!!timestamp` is refused, and other tags (`!Ref`) are dropped; anchors, aliases and merge keys (`<<`) are expanded, a map's own keys before what it merges and over a merged key that is the same column, the first map merged over a later one; a merge key holds a map, a list of maps or `null` (anything else is refused), and a quoted `"<<"` is a key like any other; a key written twice in one map is refused; an empty document is no row. Limits: values nested deeper than 120 levels are refused; the maps open at once hold at most 100,000 keys between them, and a file past that is refused as too large; a YAML file's text may be at most 16 times its size, or 64 MiB for a smaller file, and within `--max-decompressed`, so aliases that expand past it are refused; an anchored value is kept to 100,000 parser events and 16 MiB; what a YAML map merges is held until its own keys are in, at most 100,000 keys and 16 MiB across the maps open, past which a file is refused as too large; the YAML parser runs on a thread of its own, a chunk of input and of text at a time. | `--features yaml`, `msgpack`, `cbor` (not in the release binaries yet; a build without one says so, and a build without `yaml` does not claim `.yaml` or `.yml`, which are mostly configuration: one with it lists a YAML file only in a folder that holds no other table, and opens one as a ZIP's table only when the ZIP holds no other, as it does a `.txt`); `sql` through the local reader, streamed |
| Arrow IPC: `.arrow` / `.feather` / `.ipc` file, `.arrows` stream | extension, or `ARROW1` magic bytes when the extension is unknown; which framing a file has, its first bytes say, whatever it is called | local (default): a file by its footer, so its row count is exact and a window reads only the record batches it covers, from an object store by ranged requests; a stream front to back. Buffers compressed with LZ4 (pyarrow's Feather default) read in every build, zstd with `--features compression`. Feather v1 is not read. `sql` natively. |
| Avro: `.avro` Object Container File | extension, or `Obj` and the byte 1 when the extension is unknown. The file is read from its blocks. Its row count is exact, from each block's head, and a window decodes only the blocks it covers, from an object store by one ranged request; an object over 4 MiB is read front to back, and its count is not known. Blocks compressed with deflate or snappy read with `avro`, and zstandard, bzip2 and xz with `compression` too. Logical types arrive as Arrow's: decimals, dates, times, timestamps with and without a zone, and UUIDs as 16 bytes. An enum is a dictionary, and a union of a type and null is that type, nullable. A union of more types is a struct with a field for each type but null, null where the row holds null. Limits: a block is inflated to at most 64 MiB and within `--max-decompressed`; a header is read to at most 16 MiB; a schema that nests deeper than 64 levels, or whose rows or arrays' items are written in no bytes, is refused. | `--features avro` (not in the release binaries yet; a build without it says so); `sql` through the local reader, a block at a time (not DataFusion's Avro source, which inflates a block with no limit) |
| Directory of `.parquet` files | a dir with `.parquet` files (recursive; `foo.parquet/part-*` splits and Hive `key=value` partition subdirs); `_`/`.` sidecars skipped, columns unioned, partition keys become columns. Its footers are read once while its files stand as they are: the layout (columns, partition keys, each file's rows) is kept for the 16 directories read last, and a file added, removed, renamed, resized or changed since walks it again (on Unix any write or permission change does, since it moves the file's status change time; elsewhere a file rewritten to the same size within the clock's resolution is not seen until something else changes) | local (default) |
| Iceberg table | a directory containing a `metadata/` subdir | `--features iceberg` |
| `s3://` / `gs://` / `az://` URI | scheme (see below); classified by the key's extension (needs explicit `--format` if the name has no known extension) | `--features object-store` |
| `catalog://<catalog>/<namespace>/<table>` | scheme; a table an Iceberg REST catalog or a DuckLake serves (see [Catalogs](#catalogs-catalogstoml)) | `--features catalog` (a DuckLake also `sqlite` or `postgres`) |
| Compressed text: `.csv.gz`, `.ndjson.zst`, `.tsv.bz2`, `.json.xz` | the last extension is the codec (`gz`, `zst`, `bz2`, `xz`), the one before it the format | local (default), as the format it holds: gzip in every build, zstd, bzip2 and xz with `--features compression`; a codec the build lacks is refused, naming the feature. Decompressed as it is read, from an object store as it streams; a JSON records member is read from the start each time. Each read stops at `--max-decompressed`. `sql` too, a pass at a time through the same reader and under the same limit. |

### JSON layouts

A JSON file is read the same way whatever its extension says; the layout is detected from the
bytes:

| Layout | Example | Rows |
|---|---|---|
| Values separated by whitespace | NDJSON / JSON Lines, `jq` output (pretty objects back to back), one object | one per value |
| Top-level array | `[{…}, {…}]` | one per element — streamed, so no size limit |
| One document with a records member | `{"meta": {…}, "data": [{…}, …]}`, a GeoJSON `FeatureCollection` | one per element of that member |

The records member is used when a single top-level object has **exactly one** member holding a
non-empty array of objects; `lakeleto schema` then prints it (`records: /data`) and `/v1/schema`
returns it as `records_path`. With no such member, or several, the object is one row. The member
is found once per file version by reading the document's bytes into memory, without parsing them
into values — so a document is only unwrapped up to 256 MiB — and its records then stream like a
top-level array's: a grid window costs the rows up to it, not the document.

`--json-path` / `?json_path=` overrides the detection: `--json-path groups` picks between two
candidates, `--json-path /response/items` reaches below the top level, and `--json-path ''` reads
the document as one row. An explicit path applies to a single document only; NDJSON and a missing
member are errors that say so, and a path on a source that is not JSON is refused rather than
ignored.

In the web app, a JSON tab's **Records** button shows the same choice — `Records: /data · auto`
when the reader found the member, the path when one is set, `whole document` for `''` — and sets
it: type a pointer or a member name, or pick **Whole document** or **Auto**. The path belongs to
the tab and its SQL, is saved with a saved query, and comes back when the query or a run from
history is reopened.

Columns come in the order their keys first appear. A column whose values disagree in type
(`{"v": 1}` then `{"v": "a"}`) is read as text rather than failing. A UTF-8 byte-order mark is
ignored, and an array cut off before its closing `]` is an error, not a shorter table.

Nested values — objects and arrays, read as `Struct` and `List` columns — are shown in the grid
as compact JSON (pretty-printed in the row drawer), and sorting or filtering one works on that JSON
text, so a filter matches what you read. Lists that Arrow can order natively (element by element)
sort that way. A CSV or TSV export writes the same JSON into the cell.

The schema comes from the first 20,000 values — the same ones on every read, remembered per file
version — so `schema`, the first grid window and a window far down agree. A value past those that
disagrees with them (an integer column that turns to text at row 50,000) widens that file's schema
instead of failing the read; a key that first appears past them is not shown.

SQL (`--features sql`) reads JSON through this same reader rather than DataFusion's own, which
infers line by line, so every layout, `--json-path`, `--flatten` and the widening above apply in
SQL exactly as in the grid. A local file is streamed: each query makes its own pass over it and
holds only the batches in flight, so `LIMIT 10` stops reading early and a count or `GROUP BY` over
a large file runs in memory set by the query — at the cost of decoding the file again for each
query. The query's column types are the sampled ones; a value past the sample that does not fit
them widens the file's schema, and the query is planned again with it. A streamed result that has
already sent rows cannot be planned again without sending some twice, so it stops with an error
instead, and the next run reads the value. A sorted or filtered grid window over JSON goes through
SQL too, complete over the whole file rather than its first 200,000 rows. A JSON file in an object
store streams the same way, each pass a request of its own that stops where the pass stops.

### Flattening nested columns

`--flatten` / `?flatten=` reads each struct column as one column per field, named by its path:
`user: {name, geo: {lat}}` becomes `user.name` and `user.geo.lat`, in the struct's place. Those
columns sort, filter, profile and export like any other, and SQL names them quoted
(`SELECT "user.name" FROM t`). The grid's **Flatten structs** button (shown when a source has a
struct column) does the same for a tab, including that tab's SQL.

| Value | Meaning |
|---|---|
| `--flatten`, `?flatten`, `all` | every level |
| a number `n` | the first `n` levels: at `1`, `user.geo` stays a struct |
| `none`, `0` | off (the default) |

It is a view of the source, not a way of parsing it, so it works for every format with struct
columns — JSON objects, nested Parquet, Iceberg and Delta — and changes nothing for one without
(CSV, a database table). A field of a null struct is null. Lists and maps stay whole, because
spreading one would turn a row into many; an empty struct stays too. Two columns that would share
a name (a `user.name` column beside a `user` struct with a `name` field) are refused rather than
one shadowing the other.

The SQL engine flattens with a view over the table, so a sorted or filtered grid window still runs
over the whole file. A Parquet footer profile (`profile --fast`, `?scan=0`) lists the fields but
has statistics only for top-level columns — Parquet's statistics API does not reach inside a
struct, which is also why the struct column itself never had them.

Recognized object-store schemes: `s3` (`s3a`), `gs` (`gcs`), `az` (`azure`, `abfs`,
`abfss`, `adl`). These are recognized in **every** build — without `--features
object-store` a URI gets a "rebuild with `--features object-store`" message instead of a
filesystem error. Object-store credentials come only from the environment (see
[OPERATIONS.md](./OPERATIONS.md#object-store-credentials-byo)).

## Catalogs (`catalogs.toml`)

With `--features catalog`, a table in an Iceberg REST catalog is named by a `catalog://` reference
wherever a path goes: the CLI, `?path=`, `/v1/list?dir=`, `--table name=…` and a workspace's saved
connections. Polaris, Lakekeeper, Nessie and Unity Catalog serve the protocol, and Lakeleto is
tested against all four (`ops/catalog-interop/`): Polaris, Lakekeeper and Nessie with the
credentials each vends, and Unity Catalog over files on the same machine. Glue and S3 Tables serve
it behind AWS request signing ([below](#aws-glue-and-s3-tables-sigv4)). A
[DuckLake](#ducklake-catalogs), whose catalog is a SQLite or Postgres database, is named the same
way.

```text
catalog://<catalog>/<level>/…/<level>/<table>
```

- **`<catalog>` is a name you configure**, never a hostname: letters, digits and `-`, at most 63
  characters, any case. So a saved reference keeps working when the catalog moves.
- **The last segment is the table, and the ones before it are namespace levels.** A trailing `/`
  names a namespace: `catalog://prod/` lists prod's namespaces, and `catalog://prod/sales/` lists
  what is in `sales`.
- **Segments are percent-encoded:** a `/` in a name is `%2F`, an `@` is `%40` and a `%` is `%25`.
- **A snapshot suffix (`@<id>` or `@<timestamp>`) is read by `lakeleto diff` only**, which compares
  the table at that snapshot by its metadata (see the guide). Anywhere else it is refused.
- **A reference never carries a credential.**

### Where catalogs are configured

`$LAKELETO_HOME/catalogs.toml` (by default `~/.lakeleto/catalogs.toml`), and the environment. The
keys are the ones the Iceberg REST clients use, so an entry copies over from pyiceberg or Spark.

```toml
[catalog.prod]
type = "rest"                                     # the default
uri = "https://polaris.example.com/api/catalog"
warehouse = "analytics"
oauth2-server-uri = "https://polaris.example.com/api/catalog/v1/oauth/tokens"
scope = "PRINCIPAL_ROLE:ALL"
# The secret comes from LAKELETO_CATALOG__PROD__CREDENTIAL, so it stays out of this file.

[catalog.dev]
uri = "http://localhost:8181"
s3.endpoint = "http://localhost:9000"
s3.path-style-access = true
```

| Key | Meaning |
|---|---|
| `type` | `rest`, the default, or `ducklake` ([DuckLake catalogs](#ducklake-catalogs), which take their own keys) |
| `uri` | The catalog's base URI. Over `https`, or over plain `http` only to this machine (`localhost`, `127.0.0.1`, `::1`): a catalog sends logins and storage credentials. `localhost` is always `127.0.0.1` or `::1`, whatever a resolver says. A catalog (or an `oauth2-server-uri`) on this machine is reached directly, never through a proxy the environment names, and then so is everything else the catalog's client sends. |
| `warehouse` | Sent to `GET /v1/config`, which answers with the catalog's defaults and route prefix |
| `credential` | `<client-id>:<client-secret>` (or just the secret) for OAuth2 client credentials |
| `token` | A static bearer token, instead of `credential` |
| `rest.sigv4-enabled` | `true` to sign every request with AWS SigV4 instead of sending a token, as AWS Glue's and S3 Tables' endpoints require. See [AWS Glue and S3 Tables](#aws-glue-and-s3-tables-sigv4). |
| `rest.signing-region` | The AWS region requests are signed for. Required with `rest.sigv4-enabled`, unless `client.region` is set |
| `rest.signing-name` | The service requests are signed for: `glue`, `s3tables`, or `execute-api` (the default, as pyiceberg's) |
| `rest.signing-identity` | `call` (the default) or `machine`: whether this machine's AWS credentials sign for a call that carries no AWS identity of its own. With `call`, such a call is refused. |
| `rest.sigv4-trusted-endpoint` | `true` to sign for a `uri` that is not AWS's endpoint for the signing name and region (`<signing-name>.<region>.amazonaws.com` and its `amazonaws.com.cn`, `api.aws` and `-fips` forms), such as a VPC endpoint, a gateway or a test catalog. Without it, such a `uri` is refused at load. |
| `client.access-key-id`, `client.secret-access-key`, `client.session-token` | AWS keys to sign with, pyiceberg's names. Without them, the call's own AWS identity signs. They sign; they do not read the table's files (that is `s3.*`). |
| `oauth2-server-uri` | The token endpoint for `credential`. Set it: without it the login goes to the catalog's own `/v1/oauth/tokens`, which the REST spec deprecates, and Lakeleto warns. |
| `scope` | The OAuth2 scope (default `catalog`) |
| `header.<name>` | A header sent with every request. An empty value turns a header off, including `X-Iceberg-Access-Delegation`, which Lakeleto sends as `vended-credentials`. |
| `s3.*`, `gcs.*`, `adls.*`, `client.region` | Storage settings, and storage keys for a catalog that vends none |
| `storage-fallback` | `ambient` (the default) or `none`: whether a table the catalog neither vends nor configures credentials for is read with this machine's own |

- **Environment variables:** `LAKELETO_CATALOG__<NAME>__<KEY>`. `__` separates the name, the key
  and a nested key's parts (joined with `.`), a single `_` stands for `-`, and both are lowercased.
  - `LAKELETO_CATALOG__PROD__OAUTH2_SERVER_URI` sets `oauth2-server-uri` for `prod`.
  - `LAKELETO_CATALOG__DEV__S3__ENDPOINT` sets `s3.endpoint` for `dev`.
  - A variable wins over the file's value, and an empty one removes it. A catalog can be
    configured with variables alone.
- **Unknown keys are kept and reported**, so a misspelt key is not silently ignored.
- **The file is read the first time a reference is used,** so a malformed file fails catalog
  references and nothing else.
- **On Unix, Lakeleto warns when the file holds a secret and others can read it.**

### Whose credentials read a table's files

The first of these that applies:

1. **Vended by the catalog for the table.** Lakeleto asks for them on every `loadTable`. It uses
   the `storage-credentials` entry whose prefix is the longest match for the table's location,
   else the credentials in `loadTable`'s `config`. When they carry an expiry, fresh ones are
   fetched from the catalog shortly before it, through its credentials endpoint if it lists one,
   else by loading the table again. They are held in memory, and never written to disk.
2. **The catalog's own storage keys**, from `catalogs.toml` or its variables.
3. **This machine's credentials**, as an `s3://` read uses them, unless the catalog sets
   `storage-fallback = "none"`, which refuses the read instead. The catalog still says where the
   table is, its endpoint included, so set `none` for a catalog you don't trust with them.

`lakeleto info` and `/v1/info` say which one a read used (`vended`, `catalog` or `ambient`), and
the `/v1/schema` response carries it as `credentials`.

**An `s3://` read never signs as the host's role by accident.** A read whose options read no
environment (as an embedding service's per-call identity can) and name no credential source of
their own is refused, rather than signed with the role from the host's instance metadata. So is
one that names part of a source (half of web identity, a session token alone), whether or not it
reads the environment. To read a public bucket unsigned, set `aws_skip_signature = true`. Reads
with this machine's own variables, as the CLI and `serve` make them, are unchanged. GCS and Azure
reads are not held to this yet.

### AWS Glue and S3 Tables (SigV4)

*Added after 0.5.0.* With `rest.sigv4-enabled`, Lakeleto signs each request to a catalog with AWS
SigV4 instead of sending a bearer token, as AWS Glue's and S3 Tables' Iceberg REST endpoints
take it. Set `rest.sigv4-enabled`, the region, and the signing name AWS gives for the endpoint.
`uri` carries no query (`?…`): a signed request's query is its own.

```toml
# AWS Glue Data Catalog. `warehouse` is the account ID (the catalog ID), or
# "<account-id>:s3tablescatalog/<table-bucket>" for S3 Tables through Glue.
[catalog.glue]
uri = "https://glue.us-east-1.amazonaws.com/iceberg"
warehouse = "111122223333"
rest.sigv4-enabled = "true"
rest.signing-region = "us-east-1"
rest.signing-name = "glue"
rest.signing-identity = "machine"   # this machine's AWS credentials sign the CLI's calls

# Amazon S3 Tables' own endpoint. `warehouse` is the table bucket's ARN.
[catalog.s3tables]
uri = "https://s3tables.us-east-1.amazonaws.com/iceberg"
warehouse = "arn:aws:s3tables:us-east-1:111122223333:bucket/mybucket"
rest.sigv4-enabled = "true"
rest.signing-region = "us-east-1"
rest.signing-name = "s3tables"
rest.signing-identity = "machine"   # or the catalog's own client.access-key-id and
                                    # client.secret-access-key
```

- **Whose credentials sign,** the first of these that applies:
  1. the catalog's own `client.access-key-id` and `client.secret-access-key` (and
     `client.session-token`);
  2. the call's own AWS identity, as a server attaches its caller's, when it names a credential
     source of its own: keys, web identity (its token file and its role both), or a container
     credentials endpoint;
  3. this machine's, **only with `rest.signing-identity = "machine"`**, for a call that carries no
     identity (as the CLI's and `serve`'s do) or one that names nothing of its own but reads this
     machine's environment. They are found as an `s3://` read finds them: `AWS_ACCESS_KEY_ID` and
     `AWS_SECRET_ACCESS_KEY` (and `AWS_SESSION_TOKEN`), then web identity
     (`AWS_WEB_IDENTITY_TOKEN_FILE` and `AWS_ROLE_ARN`), then the ECS or EKS Pod Identity
     credentials endpoint, then EC2 instance metadata. Profiles in `~/.aws/config` are not read:
     `aws configure export-credentials --format env` prints the variables for one.
- **Refused before anything is sent:**
  - **an identity for another cloud,** which is never replaced by this machine's;
  - **an identity that names part of a source:** half of web identity (a token file or a role,
    not both), half of Pod Identity, or a session token with no keys. It is refused whether or not
    it reads this machine's environment, and even with `rest.signing-identity = "machine"`: the
    environment could complete it as another principal, and AWS's SDK would sign what is left
    incomplete as the host's role. A tenant's role on a host's projected token names both;
  - **an identity that names no credential and does not read this machine's environment,** such as
    an empty one or one with only a region, which AWS's SDK would sign as the host's role from
    instance metadata. Refused even with `rest.signing-identity = "machine"`;
  - **a call this machine would sign for, without `rest.signing-identity = "machine"`:** one with
    no identity, or one whose identity reads this machine's environment and names nothing of a
    source. Under `serve` that keeps a remote caller from borrowing the server's role. With the
    setting, such a call signs as whatever this machine's chain finds, the host's role included.
- **An identity's own source is the one that signs.** When it names one, this machine's
  `AWS_ACCESS_KEY_ID`, session token and web identity settings are left out, so they cannot
  outrank the role it names.
- **`warehouse` is required.** The catalog's configuration is fetched once and kept for every
  caller, and without a warehouse AWS answers for whichever account signed, so the next caller
  would be sent to the first caller's account.
- **Only this configuration turns signing on.** A catalog's `GET /v1/config` cannot, and signing
  replaces `token`, `credential` and `header.authorization`, so setting one with it is refused.
- **Signed requests go to AWS's endpoint, or to one you trust.** A signature, and the session
  token of temporary credentials (`X-Amz-Security-Token`), go to whatever `uri` names. So `uri`
  must be `https` to AWS's endpoint for the signing name in the signing region:
  `<signing-name>.<region>.amazonaws.com` (`glue.us-east-1.amazonaws.com`,
  `s3tables.us-east-1.amazonaws.com`), its `-fips`, `amazonaws.com.cn` and `api.aws` forms, or
  `<api-id>.execute-api.<region>.amazonaws.com` for API Gateway. A bucket's host, another
  region's endpoint or another service's is refused, though it is under `amazonaws.com`.
  Anything else needs `rest.sigv4-trusted-endpoint = "true"`, and `uri` must still be `https`, or
  `http` to this machine, as for any login.
- **The table's files** are read as above: credentials the catalog vends, the catalog's `s3.*`
  keys, then this machine's. They are read in `s3.region` or `client.region`, else in
  `rest.signing-region`. Vended credentials are renewed as the call that loaded the table.
- **`storage-fallback = "none"` is about the files, not the login.** Whether this machine's AWS
  credentials sign the catalog's requests is `rest.signing-identity`'s to say.
- **Checked:** Lakeleto's signatures are the ones botocore, AWS's Python SDK, computes for the
  same requests, an S3 Tables ARN prefix and a session token included. Every catalog request
  Lakeleto sends is a read with no body, and is signed as one. Its query is sent in AWS's strict
  encoding (a space as `%20`, never `+`), which every reading of it agrees on. They have not yet been run
  against Glue or S3 Tables themselves.

**Refused before any file is read:**
- a table whose catalog requires row filters or column masks (`read-restrictions`), which Lakeleto
  cannot apply yet;
- a table that requires server-side scan planning;
- a table whose catalog signs requests itself (`s3.remote-signing-enabled`) instead of vending
  credentials.

### DuckLake catalogs

*Added after 0.5.0.* A [DuckLake](https://ducklake.select) keeps its catalog (schemas, tables,
columns, data files, deleted rows and every snapshot) as rows in a SQL database, and its data as
Parquet files. With `--features catalog` and `sqlite` or `postgres`, Lakeleto reads one, read
only, wherever a `catalog://` reference goes: `catalog://<name>/<schema>/<table>`.

```toml
[catalog.lake]
type = "ducklake"
metadata = "sqlite:///srv/lake/metadata.sqlite"   # or postgres://reader@db.example.com/lake
data-path = "s3://bucket/lake/"                     # where the data is, if the catalog says it relative
s3.region = "eu-west-1"
```

| Key | Meaning |
|---|---|
| `metadata` | The catalog's database: `sqlite:///absolute/path` or `postgres://user[:password]@host/database`. It is opened read only (a Postgres session with `default_transaction_read_only`). A Postgres off this machine is reached over verified TLS only (see below). A URL that carries a password is a secret: Lakeleto never prints it, and warns when `catalogs.toml` holds it and others can read the file. Set it with `LAKELETO_CATALOG__<NAME>__METADATA` to keep it out of the file. |
| `data-path` | Where the lake's data is, an absolute path or an object-store URI. Needed when the catalog records its data path relative (`DATA_PATH 'data/'`), which DuckDB resolves against the directory it runs in; it replaces the recorded one when set. |
| `metadata-schema` | The Postgres schema the catalog's tables are in, when not the connection's default (DuckDB's `METADATA_SCHEMA`). |
| `s3.*`, `gcs.*`, `adls.*`, `storage-fallback` | Storage keys and settings for data in an object store, as for a REST catalog that vends none: the catalog's keys, else this machine's credentials unless `storage-fallback = "none"`. |

- **A Postgres off this machine is reached over verified TLS, whatever `metadata` asks.** Its
  connections are `sslmode=verify-full`: the server's certificate is checked for the host
  `metadata` names (for a `hostaddr`, that address), against Mozilla's roots and the
  certificates in `sslrootcert` (or `PGSSLROOTCERT`). A server whose CA is not one of Mozilla's,
  a private CA or a managed service's own (Amazon RDS's, for one), needs its CA there:
  `postgres://reader@db.internal/lake?sslrootcert=/etc/ssl/db-ca.pem`. A server named by its IP
  address needs that address in its certificate. `sslmode=disable` (in the
  URL or `PGSSLMODE`) is refused at load. Only a Unix socket (`?host=/var/run/postgresql`) or a
  loopback address (`127.0.0.1`, `[::1]`, or a `hostaddr` that is one) is reached as the URL asks.
  `localhost` is a name, which a resolver decides, so it is held to TLS too. A Postgres database
  source (`postgres://…?table=…`) is not held to this: it connects as its URL asks.
- **A schema is a namespace, one level deep.** `catalog://lake/` lists the schemas, and
  `catalog://lake/main/` the tables in `main`. Listings, `schema` and `info` name the format
  `ducklake`, and `--format ducklake` (like `iceberg`) agrees with any catalog reference.
- **A table is read at one snapshot, its newest.** Every row read from the catalog is the one
  visible at that snapshot, so what DuckDB commits meanwhile does not mix into the answer.
  `lakeleto diff catalog://lake/main/orders@12 catalog://lake/main/orders` compares two snapshots
  by the catalog alone, reading no data file: an `@<snapshot>` is its id, or an RFC 3339 instant
  for the newest snapshot at or before it.
- **Columns are matched to data files by id**, which DuckDB writes into each file and a rename
  keeps, so a renamed column reads in files written before the rename. A column added with a
  default reads as that default in rows written before it.
- **Deleted rows are dropped,** whether a delete file holds them or the catalog keeps them itself.
- **Rows the catalog keeps itself** (DuckDB inlines a small insert into the database rather than
  writing a file) are read with the rest, up to a million a table: past that, flush them to Parquet
  with `CALL ducklake_flush_inlined_data(…)`.
- **Checked against DuckDB:** the tests read a lake DuckDB wrote (`tests/data/ducklake_lake.py`)
  and compare each answer with DuckDB's own, with its catalog in SQLite, and in Postgres when
  `LAKELETO_TEST_DUCKLAKE_PG` names one (see `tests/ducklake.rs`; name it by `127.0.0.1` or a
  socket, or by a host whose certificate verifies).

**Refused rather than read wrongly:**
- a catalog in another DuckLake format version than 1.1, or an encrypted lake;
- a data or delete file that is not Parquet, or a data file added from outside the lake, whose
  columns are mapped by name;
- a nested column (`STRUCT`, `LIST`, `MAP`), or a type with no Arrow equivalent here (`INTERVAL`,
  `HUGEINT`, `VARIANT`, geometry);
- a file DuckDB merged from several snapshots' files, at a snapshot older than the newest it
  holds: which of its rows that snapshot saw is written in the file row by row, and not read;
- a file path that leaves the lake's data path.

## Feature flags

`Cargo.toml` `[features]`. `default = []` — the pure-Rust local reader (Parquet, CSV/TSV, JSON
and Arrow IPC), which always compiles fast with no C++ toolchain.

| Feature | Turns on | Adds |
|---|---|---|
| *(default)* | `LocalReaderEngine` | Parquet (Snappy, gzip and LZ4 pages), CSV/TSV/JSON, plain-text tables (`.data`, `.txt`…), Weka ARFF, Arrow IPC (LZ4 included) and gzip-compressed text reads (schema/head/profile/info/grid). |
| `sql` | `DataFusionEngine` (+ tokio) | Read-only SQL: the `query` command with `--engine sql`, and `POST /v1/query`. Pushes sort/filter/count into DataFusion. Reads Parquet, CSV/TSV and Arrow IPC natively; JSON and compressed text through the local reader, streamed a pass per query; Iceberg tables (a catalog's and a DuckLake's included) through the local reader, a data file at a time, for the columns a query names, skipping the files a filter's statistics rule out; Delta tables and Parquet directories likewise, skipping the files a filter on a partition column rules out. |
| `iceberg` | self-contained Iceberg reader (apache-avro) | Read Iceberg tables: current-snapshot Parquet via metadata + Avro manifests, merge-on-read positional + equality deletes (scoped by sequence number, and, as Iceberg scopes them, by partition spec and partition: a delete reaches the files of its own spec and partition, or every file when its spec partitions nothing; where the reader cannot prove two partitions differ, as with a value it does not decode, or a manifest that leaves a file's partition spec unsaid on a table that has had several, a delete applies anyway and can over-delete), schema evolution (columns, and the fields inside a struct, a list or a map, matched by field id and read in the current schema's types; one a file leaves out taken from its identity partition, the table's name mapping, its v3 initial default (a list's or a map's is refused), or null), statistics/partition pruning. Reads compressed manifests, and zstd data files, Iceberg's default since 1.4, through the zstd that reads the manifests. |
| `catalog` | Iceberg REST catalogs and DuckLakes (reqwest + toml; implies `iceberg` and `object-store`) | `catalog://` tables read through the catalogs in [`catalogs.toml`](#catalogs-catalogstoml), with the credentials a catalog vends; `lakeleto catalog ls`; catalogs in the file browser. A DuckLake's catalog database needs `sqlite` or `postgres` too, as the release binaries have. |
| `object-store` | BYO-credential `s3://`/`gs://`/`az://` reads (object_store + url + futures + tokio) | Every read op over a remote URI with *your own* env credentials, zero hosted compute. Ranged Parquet reads (footer + touched row groups); JSON and CSV streamed, a request per read, and a located JSON records member by its range. With `iceberg`, a table in a store is read in place: the current snapshot's metadata and manifests are fetched, and its data files are read by ranged requests. Nothing is copied to disk. |
| `serve` | `lakeleto serve` / `lakeleto open` (axum + rust-embed + tokio) | The HTTP/JSON `/v1/*` API and the embedded SPA (bundled via rust-embed — air-gapped). Add `sql` too for a working `POST /v1/query`. |
| `remote` | `RemoteEngine` → the over-HTTP seam (reqwest) | `--engine remote` / `--remote-url`; a client for another `lakeleto serve` (optional). Also enables `--workspace-remote` sync in `serve`. |
| `mcp` | `lakeleto mcp` (no new crate) | The MCP server for agents: [`mcp` tools](#mcp-tools) over stdio, read-only, and with `serve`, [`POST /v1/mcp`](#mcp-over-http). Its tools read what the build's other features read. |
| `parquet-out` | Parquet output from the CLI (no new crate) | `-o parquet`, and `--out` to a `.parquet` file. Every build writes the Arrow formats (`-o arrow`, `-o arrows`); Parquet is a feature because its writer is about 530 KB of the default build. |
| `compression` | zstd, bzip2, xz and Brotli (zstd, bzip2, liblzma, brotli; zstd and xz are C) | `.zst`, `.bz2` and `.xz` text, zstd-compressed buffers in Arrow files, and Parquet pages compressed with zstd (Polars' default) or Brotli. gzip text, and Snappy, gzip and LZ4 Parquet, read in every build. With `sql` it adds no crate, as DataFusion links the same four. |
| `zip` | tables inside ZIP archives (zip, crc32fast; members are inflated by flate2, which every build links) | `data.zip/iris.data`, through a ZIP inside one, or `data.zip` alone for its one table; a `.zip` listed as a folder by the browser, `/v1/list` and MCP. See [Supported inputs](#supported-inputs). |
| `excel` | spreadsheets (calamine, which brings zip) | `.xlsx`, `.xlsm`, `.xlsb`, `.xls` and `.ods`: the first sheet with cells, its header found and its columns typed by their cells. |
| `xml` | XML documents (quick-xml, which `excel` already links) | `.xml`, and feeds with `--format xml`: the element that repeats is the rows, its attributes and the text of what it holds the columns, typed as CSV is. No entity a document declares is read. |
| `avro` | Avro files (arrow-avro, with none of its codecs; `snap` and `crc32fast`, which other features link) | `.avro` Object Container Files, as Spark, Kafka Connect, BigQuery exports and fastavro write them: an exact row count from the blocks, windows that decode only the blocks they cover, deflate and snappy blocks, zstandard, bzip2 and xz with `compression`. Not in the release binaries yet. |
| `msgpack` | MessagePack files (no new crate) | `.msgpack` and `.mpk`, read as the JSON they hold: timestamps as RFC 3339 text, binary as hex. Not in the release binaries yet. |
| `cbor` | CBOR files (no new crate) | `.cbor`, or a file that starts with CBOR's self-describe tag, read as the JSON it holds: a CBOR sequence a row an item, epoch times as RFC 3339 text, bignums as numbers. Not in the release binaries yet. |
| `yaml` | YAML files (serde-saphyr and the four crates it brings; base64, which every build links through Arrow) | `.yaml` and `.yml`, read as the JSON they hold, as YAML 1.2: a stream a row a document, aliases and merge keys expanded within limits. Without it, `.yaml` and `.yml` are not listed as tables; with it, they are listed only in a folder that holds no other table. Not in the release binaries yet. |
| `flight` | `lakeleto flight` (arrow-flight, tonic; brings `sql`) | The read-only [Flight SQL server](#flight-sql-server) for ADBC and JDBC clients. arrow-flight is held to the Arrow version in the lock. |
| `openlineage` | OpenLineage events (reqwest) | `--openlineage` and `OPENLINEAGE_URL`: `check`, `diff` and exports sent as runs. Off unless an endpoint is given. See [OpenLineage events](#openlineage-events). And `--lineage-from`: `lineage` and `GET /v1/lineage` ask a lineage server about a table. See [Lineage beside a table](#lineage-beside-a-table). |
| `observe` | Pulse observations (reqwest) | `lakeleto observe`: a table's row count, size and last change sent to a Pulse monitor (doneyet's freshness and volume watch). Nothing is sent but by that command. With `openlineage`, `remote` or `catalog`, it adds no crate. See [Pulse observations](#pulse-observations). |
| `otel` | OpenTelemetry traces from `serve` (reqwest, getrandom; brings `serve`) | `serve --otlp-endpoint`: each `/v1` request and its engine calls sent to a collector as spans. Off unless an endpoint is given. With `remote`, it adds no crate. See [OpenTelemetry traces](#opentelemetry-traces). |
| `duckdb` | *(inert — no code)* | Nothing, and nothing is planned: the `sql` (DataFusion) engine covers what a DuckDB backend would. A no-op feature. |

The release binaries and the published image are built with
`--features serve,sql,iceberg,object-store,catalog,sqlite,postgres,mysql,delta,mcp,remote,parquet-out,compression,contracts,zip,excel,xml,openlineage,observe,flight`
(`contracts`, `zip`, `excel` and `xml` from 0.6.0, `openlineage`, `observe` and `flight` from 0.7.0), and the Windows and macOS installers add `desktop`. The container image the
[`Dockerfile`](../Dockerfile) builds from source has
`--features serve,sql,iceberg,object-store,catalog,mcp,compression`.

**Time zones.** A zoned timestamp prints in its column's zone. Every build prints UTC (`UTC`,
`Etc/UTC`, `Z`, `GMT` and the tz database's other names for it) and offsets such as `+02:00`. Any
other zone (`Europe/Paris`) needs the tz database, which `sql` links through DataFusion, so the
release binaries and the image print every zone; a build without `sql` refuses such a column in
text output, naming the zone. `schema`, and `-o arrow|arrows|parquet`, keep the zone the file has.

## Flight SQL server

`lakeleto flight` serves the tables named on its command line to any Flight SQL client: ADBC
drivers (Python, R, Go, Java), JDBC tools, notebooks. It is read-only.

```bash
lakeleto flight --token "$LAKELETO_TOKEN" \
  --table orders=warehouse/orders --table events=s3://lake/events/
```

**What it answers.**
- **Statements** (`CommandStatementQuery`).
  - Each is one `SELECT`, `WITH` or `EXPLAIN` (without `ANALYZE`) over the declared tables, run by
    the SQL engine. Anything else is `INVALID_ARGUMENT`.
  - Only the tables a statement names are registered for it. An Iceberg or Delta table or a
    Parquet directory is read a data file at a time, and a JSON table streamed through the local
    reader, as `lakeleto query` reads them.
  - The query runs when the client asks for its `FlightInfo`, so the schema sent back is the
    result's own, a zero-row result's included.
  - The result waits for the client's `DoGet` under a ticket no client can guess, which one fetch
    uses up. One not fetched within 60 seconds is dropped.
  - At most 16 statements are open at once, waiting or streaming. One more is
    `RESOURCE_EXHAUSTED`, for the client to try again.
- **The catalog.** `GetCatalogs`, `GetDbSchemas`, `GetTables`, `GetTableTypes` (`TABLE`) and
  `GetSqlInfo` (the server's name and version, and that it is read-only).
  - `GetTables` keeps to the request's catalog, schema and table-name patterns before it reads
    anything. A pattern longer than 1024 characters is `INVALID_ARGUMENT`.
  - Asked for schemas, it gives each table the one its queries return. An Iceberg or Delta table,
    or a Parquet directory, is read from its metadata, never loaded.
  - A listing with schemas counts as an open statement while it runs. A table whose schema cannot
    be read is left out of it, with a warning on stderr.
  - Every table is in catalog `lakeleto_tables`, schema `main`. These are the names the SQL
    engine itself registers tables under, so a name a client reads from the listing queries back,
    quoted and qualified or not: `SELECT * FROM "lakeleto_tables"."main"."orders"`.
  - A configured catalog's name is letters, digits and `-`, so `lakeleto_tables` can never be one.
- **Everything else is `UNIMPLEMENTED`:** prepared statements, Substrait plans, updates and ingest,
  transactions, and the key and type-info queries. That status lets a client fall back: ADBC's
  Python driver prepares a plain `execute` first, and on `UNIMPLEMENTED` sends it as a statement.

**Bounds.**
- A result past `--max-rows` is an error at the row that passes it, never a short result that
  looks whole.
- `--timeout` holds from the request that runs a statement to the end of reading its result. A
  client that stops reading keeps its statement open only until then: the read stops, the result
  ends in `DEADLINE_EXCEEDED`, and its place is free. Rows read out before the deadline can
  still reach the client after it; what the deadline ends is the read and the place, not the
  delivery of what was read in time.
- A client that hangs up mid-fetch stops the read. HTTP/2 pings (every 30 s, answered within
  10 s) and TCP keepalive (60 s) drop a connection whose client has gone, with whatever was
  waiting to be sent on it. A client that is there but does not read keeps up to two batches per
  stream waiting to be sent (and, until the deadline, the one the read holds while it waits for
  room), plus what HTTP/2 buffers, until it reads or goes.

**Who may call.** With `--token`, every call carries it, checked before any method runs:
`authorization: Bearer <token>`, or `Basic` credentials whose password is the token. A client that
logs in with a user name and password does a handshake, and the server answers with the bearer
token. An empty token is refused at start. A loopback bind needs no token. A non-loopback bind
without one is warned about on start, as `serve` warns, since every declared table is open to
anyone who reaches it.

**How it is reached.**
- With `--tls-cert` and `--tls-key`, the server speaks TLS: clients connect to
  `grpc+tls://host:port` and verify the certificate.
- Without them it speaks plaintext gRPC, on loopback by default.
- On any other address, plaintext is refused at start: the token and the rows would cross the
  network in the clear. `--plaintext` allows it, for a TLS proxy or tunnel in front, and says so
  on start.

```bash
lakeleto flight --addr 0.0.0.0:50051 --token "$LAKELETO_TOKEN" \
  --tls-cert /etc/lakeleto/flight.crt --tls-key /etc/lakeleto/flight.key \
  --table orders=s3://lake/orders
```

**Checked with.**
- `tests/flight.rs` drives the server with arrow-flight's own client, over TLS and in plaintext.
- `ops/flight_adbc_smoke.py` drives it with Python's ADBC driver, over TLS too:
  `pip install -r ops/flight_adbc_requirements.txt`, then
  `python3 ops/flight_adbc_smoke.py target/debug/lakeleto`. It makes the run's certificate with
  OpenSSL 1.1.1 or later (for `-addext`); macOS's LibreSSL `openssl` lacks it.
- CI (the `ci` workflow, `.github/workflows/ci.yml`) runs both on every change to main and every
  pull request, on a pinned driver. A monthly catalog run takes the latest driver, to catch the
  drift.

## OpenLineage events

With the `openlineage` feature, Lakeleto sends the runs of `check`, `diff` and exports to an
OpenLineage endpoint (Marquez, or any server that takes `POST /api/v1/lineage`). They are the only
data the binary sends anywhere but to what it reads, and **nothing is sent unless an endpoint is
given**: no default names one.

**Where to.**
- `--openlineage <url>` is the endpoint itself, as Covenant's `check --openlineage` takes it.
- Without it, `OPENLINEAGE_URL` names the server, as dagron and the OpenLineage clients read it, and
  events go to its `/api/v1/lineage`. Empty is unset.
- `OPENLINEAGE_API_KEY`, when set, is sent as `Authorization: Bearer <key>`. It is never printed.
- `OPENLINEAGE_NAMESPACE` is the job namespace; it is `lakeleto` unless set.
- The endpoint is `https`, or plain `http` only to this machine (`localhost`, `127.0.0.1`, `::1`),
  and carries no user or password: the key goes in `OPENLINEAGE_API_KEY`. `--openlineage` that
  breaks the rule is refused before anything is read (exit 1). An `OPENLINEAGE_URL` that does is a
  warning, and the command runs and sends nothing, since a scheduler sets it for every command. So
  `http://marquez:5000` is refused: reach Marquez over `https`, or through a tunnel to this machine.
- A redirect is not followed. A proxy the environment names is used for the network, never for this
  machine, and `localhost` is always `127.0.0.1` or `::1`, whatever a hosts file or resolver says.
  Each event waits at most 10 seconds to connect and 30 in all.

**What is sent.** Each run is two events, sent once the command has finished (an export once its
file is in place): `START`, then `COMPLETE` or `FAIL`.
- A check whose gates failed, or a diff that found a change, **completed**: its result is the
  report and the exit code. A run the command ends with an error is `FAIL`, whether a flag
  refused it or a read failed. The error's text is not sent.
- Both are sent when the command ends, so a run killed before then is never sent. A command waits
  for its events to be sent, at most 10 seconds to connect and 30 in all for each event.
- `serve` sends each `/v1/export` the same way, off the response path. An export refused before
  its table resolved, such as a path outside `--root`, is no run.
- `serve`'s exports are sent one at a time, by one thread. At most 64 runs wait while an endpoint
  is slow or down, and one that finds them all waiting is dropped with a warning. An endpoint
  holds that one thread, never the threads that read tables.
- Nothing that goes wrong sending changes what the command did. It is one warning on stderr, and
  the exit code and output stand. An endpoint that refuses `START` gets no end event. A message
  names the endpoint without its query, so a token put there does not reach a log.
- Each event has `eventTime` (UTC, to the millisecond), `run.runId` (a UUIDv7 shared by the two),
  `job`, `inputs`, `outputs`, `producer` (Lakeleto's release at its tag) and `schemaURL`
  (OpenLineage 2-0-2).
- `job` is the namespace above and a name: the command and what it is about. Examples are
  `check file:/data/orders.parquet`, `diff s3://lake/a s3://lake/b` and
  `export file:/out/q.parquet`. An export to a file is named for the file whether or not it was
  written, so its failed runs are runs of the same job. `/v1/export` is named for the table it
  read.
- `inputs` is each table the command was asked to read, named even when it was refused before
  reading. A table read twice, such as a diff against its own snapshot, is one input.
- `outputs` is the file an export wrote. It is empty for an export that failed, and for
  `/v1/export`, whose file is wherever the browser saved it.
- `check`'s input carries two facets in its end event, as Covenant's does:
  - `dataQualityAssertions`: each gate that passed or failed, by its name (`row-count`,
    `freshness`…; a gate that judged nothing is left out), at severity `error`. With `--contract`,
    also the `contract` gate and each rule the contract declares, by field, under Covenant's rule
    names, failed if any row broke it. A rule's severity is `error`, or `warn` when the contract's
    policy is `on_violation: warn`, as Covenant sends it. The `contract` gate fails the check
    either way.
  - `dataQualityMetrics`: `rowCount`; `columnMetrics` with each column's `nullCount` where it is
    known; and `bytes`, `fileCount` and `lastUpdated` when the check measured them.
- No row, no value and no credential is sent.

**How a table is named** (ADR-0002 §6, and dagron's names for what it schedules):

| Table | Namespace | Name |
|---|---|---|
| A file or directory here | `file` | its absolute path |
| An object or prefix | `s3://<bucket>` (`s3a://` too), `gs://<bucket>` (`gcs://` too) | the key, without a trailing `/` |
| An ADLS object | `abfss://<container>@<account>.dfs.core.windows.net` | the path. An `az://<container>/…` name takes the account from `AZURE_STORAGE_ACCOUNT_NAME`, as the read does; without it, no event is sent |
| A catalog table | its location, named as above | as above, with a `symlinks` facet naming it `<namespace>.<table>` in the catalog's URI, and a `catalog` facet (`iceberg` or `ducklake`, the catalog's type, name and URI, and its warehouse when that is a URI). A DuckLake's URI is its Postgres server, named by its host, without the login. Any other `metadata` (a SQLite file, a Postgres reached through a socket directory named as its host) has none: it is never sent, and the symlink's namespace is `catalog://<name>` |
| Postgres | `postgres://<host>:<port>` | `<database>.<schema>.<table>`: the table names its schema |
| MySQL | `mysql://<host>:<port>` | `<database>.<table>` |
| A table at `@<snapshot>` (a `diff` side), or a mart read by `<mart>@latest` | | its table, or the mart: the version read is no part of the name. A file there by its whole name, `@` and all, is that file |

No name carries a user, password or query. A table with no name in OpenLineage's naming
conventions (SQLite), or one read through `--remote-url` by a relative path, sends no event and
says why on stderr. The OpenLineage conventions name a local file `file://<host>`; Lakeleto uses
`file`, as Covenant does, so the two name the same file alike.

## Lineage beside a table

With the `openlineage` feature, `lakeleto lineage <table>` asks a lineage server which jobs wrote a
table and which read it. A server started with `--lineage-from` answers the same question at
`GET /v1/lineage?path=`, which the web app shows as a table's **Lineage** view. The table is asked
about by the name [the events Lakeleto sends](#openlineage-events) give it, so what Lakeleto's own
checks, diffs and exports sent is found there beside what every other job sent about it.

```bash
export LAKELETO_LINEAGE_TOKEN=…                        # sent as a bearer token, never printed
lakeleto --lineage-from marquez:https://marquez.internal lineage s3://lake/orders
lakeleto serve --root /srv/lake --lineage-from dagron:https://dagron.internal
```

**Which server.** `--lineage-from` (or `LAKELETO_LINEAGE_FROM`) names it by its kind and its root:

| Kind | What is asked | Written by | Read by |
|---|---|---|---|
| `marquez:<url>` | `GET <url>/api/v1/lineage?nodeId=dataset:<namespace>:<name>&depth=1`: the graph one job out from the table | the jobs with an edge into the table, each with its latest run's `state` and end (`at`) | **readers**: the jobs with an edge out of it, the same way |
| `dagron:<url>` | `GET <url>/api/datasets/events?uri=&limit=100` (its latest updates) and `GET <url>/api/datasets?limit=500` | the workflows whose tasks updated the table, each task once, with when it last did | **subscribers**: the workflows its `on_datasets:` wakes, which is not the same as who reads it |

- The root is `https`, or plain `http` only to this machine, with no user, password, query or
  fragment, as an event endpoint is. One that breaks the rule is refused before anything is asked
  (exit 1), and `serve` does not start. As for events, `localhost` is always `127.0.0.1` or `::1`,
  and a proxy is never used for this machine.
- `LAKELETO_LINEAGE_TOKEN`, when set, is sent as `Authorization: Bearer <key>`. Without it, Marquez
  is sent `OPENLINEAGE_API_KEY`, the key the events go with; dagron is sent none.
- dagron is asked by the URI it gives the table itself: `file://<path>` for a file here,
  `<namespace>/<name>` for the rest (`s3://lake/orders`). dagron names a file it schedules with the
  namespace `file://` where Lakeleto writes `file`; the URI is the same either way. A workflow
  whose task writes a table declares that URI in `produces:` for its runs to be found here: a
  mart's is its directory's, without `@latest` (see
  [`examples/dagron/orders_mart.yaml`](../examples/dagron/orders_mart.yaml)).
- dagron names a table's subscribers only beside the 500 tables it lists, the most recently updated
  first. Beyond them, who subscribes is `null` (not known), never `[]` (no one), and a note says
  so.
- One request to Marquez, two to dagron, each waiting at most 10 seconds to connect and 30 in all.
  No redirect is followed. An answer is read to at most 8 MiB, a side lists at most 200 jobs (a
  note counts the rest), and a name keeps at most 512 characters.
- Through `--remote-url`, `lineage` names a path as the server's file: an absolute path is asked
  about as it is, and a relative one is refused.

**What it answers.** `-o json` and `GET /v1/lineage` print the same:

```json
{
  "dataset": { "namespace": "s3://lake", "name": "orders" },
  "from": "marquez",
  "known": true,
  "producers": [
    { "name": "load_orders", "namespace": "etl", "task": null, "state": "COMPLETED",
      "at": "2026-12-01T10:00:00Z", "run_id": "870492da-ecfb-4be0-91b9-9a89ddd3db90" }
  ],
  "consumers": [],
  "consumers_are": "readers",
  "notes": []
}
```

- `known` is `false` when the server has no record of the table by this name: Marquez's `404`, or
  no update of it and no row for it in dagron. `producers` is then `[]`; `consumers` is `[]` from
  Marquez, and `null` (not known) from dagron, which names subscribers only beside a table it
  lists. That is an answer, not an error: exit 0, and `200` over HTTP.
- `consumers` is `null` where the server cannot say; `consumers_are` says whether they are
  `readers` (Marquez) or `subscribers` (dagron).
- A job's keys are always there; what the server did not say is `null` (`task` is dagron's,
  `namespace` and `state` Marquez's).
- The text output prints the same lists, and escapes what in a name could move a terminal's
  cursor.

**Over HTTP.** `serve --lineage-from …` answers `GET /v1/lineage?path=` with the JSON above, and
lists it in `/v1/engines`'s `endpoints`.
- `path` is confined to `--root` as any table's is, so a path outside it, and any object-store,
  database or catalog reference, is refused with `403` before anything is asked. It is named as
  `/v1/export`'s run names it.
- No row is read, and the table need not be there: a table since removed can still have a record.
- A server without `--lineage-from` leaves the route out of `endpoints` and answers it with `501`.
- A lineage server that cannot be reached, refuses the key, or sends something that is no answer
  is a `502` naming it and why.
- At most 4 lookups run at once; one asked for past them is refused with `429`, not queued.
- The server asks with its own key, not the client's: anyone who may call the server sees what
  the lineage server says about the tables under `--root`. A server with no `--root` asks about
  any local path it is given, so its callers see what the key can see of every file's record.

## Pulse observations

With the `observe` feature, `lakeleto observe <table> --monitor <slug>` sends one observation of
the table to a Pulse monitor: the step a pipeline runs after it writes the table, so Pulse's
freshness and volume checks watch the table and not the job.

```bash
export DONEYET_API_URL=https://doneyet.example DONEYET_ADMIN_TOKEN=…
lakeleto observe marts/orders@latest --monitor orders-daily
```

**What is sent.** The body Pulse's `POST /api/v1/pulse/monitors/{slug}/observe` takes, from the
table's metadata and its listing. Nothing is read from a scan.
- `observed_at` is when the table last changed: a table format's commit time (Iceberg, Delta), or
  else the latest modification of its files. That is the watermark Pulse's freshness check reads,
  so a pipeline that runs but writes nothing shows as stale.
- `row_count` is the count a format keeps in its own metadata: Parquet, Arrow and Avro files,
  Iceberg net of position deletes, Delta. A CSV or JSON file, or an Iceberg table with equality
  deletes, has none, and nothing is counted to make one.
- `byte_size` is the size of the table's files, when every one's size is known.
- A field the table cannot tell is left out, and the output says why. Nothing is estimated:
  Pulse's volume check skips an observation with no count, where an invented one would trip it.
- A table whose last change is not known (a database's, say) is refused, as an
  observation stamped with the time of the run would call it fresh when nobody knows.
  `--at-now` leaves `observed_at` out instead, for Pulse to stamp with its own clock: for such a
  table, or a step that has just written the table.

**Where, and with what.**
- The server is `--pulse <url>`, or `DONEYET_API_URL`, the variable doneyet's own CLI reads: the
  bare address, without `/api/v1`. `https` anywhere, plain `http` only to this machine, and no
  credentials, query or fragment in it, as for [OpenLineage events](#openlineage-events). A
  redirect is not followed, a proxy is never used for this machine, and `localhost` is always
  `127.0.0.1` or `::1`.
- The token is `DONEYET_ADMIN_TOKEN`'s, sent as a bearer token: a workspace owner's or admin's,
  or a workspace token. It is never a flag, which would put it in argv, and it is never printed.
  Pulse takes no observation without one, so its absence is refused before the table is read.
- The slug is sent as one path segment, every character but letters, digits and `-_.~`
  percent-encoded; `.` and `..`, which a client would resolve away, are refused.

**Output and exit.** `-o table` (the default) prints each field as sent, or why it was not;
`-o json` prints `{"monitor", "pulse", "sent", "not_sent"}`, `not_sent` naming each field left
out and why. Exit 0 once Pulse has taken it. Anything Pulse refuses is an error naming the
status and what it most likely means (`401` the token, `403` its role, `404` the slug or the
address), never the token or the response's body.

**In a dagron workflow.** [`examples/dagron/orders_mart.yaml`](../examples/dagron/orders_mart.yaml)
is a mart refresh as three dagron tasks:
- `check --max-age`: the landing data is fresh, or the run stops;
- `create-table --version`: a new version, promoted only when it passes. It declares
  `produces: ["file:///srv/lake/marts/orders_daily"]`, the URI `lineage` asks dagron about;
- `observe` of the mart's `@latest`, its token a dagron secret.

A refused version exits 3, so `observe` does not run, and Pulse sees a mart that did not move.

## OpenTelemetry traces

With the `otel` feature, `serve --otlp-endpoint <url>` sends a trace of each `/v1` request to an
OpenTelemetry collector (the OpenTelemetry Collector, Jaeger, Tempo, or any service that takes
OTLP over HTTP). **Nothing is sent unless the flag is given**: no default and no environment
variable names a collector.

**Where to.**
- `<url>` is the collector's base URL, `http://localhost:4318` for a collector on this machine,
  and spans go to its `/v1/traces`. A URL that already ends with `/v1/traces` is used as it is.
- It is `https`, or plain `http` only to this machine (`localhost`, `127.0.0.1`, `::1`), and
  carries no user, password, query or fragment, since a URL is argv. One that breaks the rule is
  refused before the server starts (exit 1), and the refusal does not repeat the URL.
- A redirect is not followed. A proxy the environment names is used for the network, never for this
  machine, and `localhost` is always `127.0.0.1` or `::1`, whatever a hosts file or resolver says.
  Each batch waits at most 5 seconds to connect and 10 in all.
- The `OTEL_EXPORTER_OTLP_*` variables are not read yet.

**What is sent.**
- Each `/v1` request is a span of kind `SERVER` named `<method> <route>`, `GET /v1/rows` say. The
  route is the one the server declares (`/v1/workspaces/{id}`), never the path asked for; a path
  the server has no route for is named by its method alone. The SPA and `/healthz` are not traced.
- It carries `http.request.method`, `http.route` and `http.response.status_code`. A `5xx` makes it
  an error, with `error.type` the status. It ends when the response's last byte is sent, or when
  the client goes away, so a streamed answer is timed to its end.
- Each engine call made for it is a span of kind `INTERNAL` under it, named `engine.<call>`
  (`engine.scan`, `engine.query`, `engine.schema`…), carrying `lakeleto.engine`, the engine's name.
  A call that fails is an error, with `error.type` the kind of failure (`Io`, `Query`,
  `TooLarge`…), never its message. A streamed query's span ends when its stream does.
- **No path, query string, filter value, SQL, column name or error message is sent**, nor any
  row. A span carries the service (`service.name` `lakeleto`, `service.version`), its times, and
  the attributes above.
- Spans are sent as OTLP/HTTP JSON, in batches of at most 512, at least every 5 seconds, by one
  thread. At most 2,048 wait while a collector is slow or down; past that they are dropped and
  counted. A collector that fails is a warning on stderr, at most one a minute, never a request
  that fails. A stopping server sends what it holds, waiting at most 5 seconds.

**Whose trace.** A request that carries a W3C `traceparent` header continues its caller's trace,
its span under the caller's. One whose caller is not recording (`sampled` off) is not recorded
here either. Any other request, a `traceparent` that does not read as W3C's included, starts a
trace of its own. Every request is recorded otherwise: there is no sampling of Lakeleto's own yet.
`tracestate` is not read or passed on.

`lakeleto serve` reads with its own engines; it does not read through `--remote-url`. A
program that serves Lakeleto's API over the library's remote engine (`RemoteEngine`) passes
the trace on: each request the remote engine sends carries a `traceparent` naming the engine
call it is made for, so a traced server at the other end records its spans in the same trace,
under that call, and one asked for a caller not recording records nothing either. The header is
written from the ids read, never copied from the request, and is sent only while the request
is being traced.

## Deep links

A deep link is the web app's address with a table in it: `lakeleto open` points the browser at
one, and any tool can write one to open a table it made or watches (a run's outputs, a catalog
entry, an incident). This is the contract, **version 1**:

```text
{server}/?path={reference}
```

- **`server`** is the address the web app is served at: `http://127.0.0.1:8080`, or a prefix
  behind a proxy (`https://lake.example/lakeleto`). No credentials, query or fragment.
- **`path`** is any reference the `/v1` routes take, as it is given to them, percent-encoded
  whole: everything but `A–Z a–z 0–9 - _ . ~ /`, so `+` is `%2B` and a space `%20` (a query
  string reads a bare `+` as a space). What rides inside it stays inside it:
  - a version: `marts/orders@latest`, `s3://lake/orders@4821903`,
    `catalog://prod/sales/orders@2026-12-01T00:00:00Z`;
  - a database URI's table: `sqlite:///srv/shop.db?table=orders` is
    `?path=sqlite%3A///srv/shop.db%3Ftable%3Dorders`.
- **A relative reference is the server's**, as on every route: taken from its `--root`, or else
  from the folder it was started in. A tool writes the reference as the server should read it,
  never made absolute against the folder the tool runs in. (`lakeleto open` makes its file
  absolute because it starts the server itself, there.)
- **No credentials, ever.** A reference with a password in it (in the URI's userinfo, or a
  `password`, `pwd`, `secret` or `token` in its query) is no link: a link is pasted, logged and
  kept in history. `lakeleto open` refuses one.
- **`v`** is the contract's version. A version-1 link carries none; the web app reads `v=1` as
  version 1, and opens nothing from a link with any other `v`, saying it was made for another
  version, rather than reading a later contract as this one.
- **What else the app reads:** `api=<server>` points the app at a Lakeleto served elsewhere (the
  connect dialog's address), and `#token=` is a token someone chose to share. Neither is the
  link's: a tool never writes a token into a link. Any other parameter is ignored, and the first
  `path` wins.
- **Once.** The app opens the link with the first workspace it loads, as that workspace's active
  tab, then takes `path` and `v` out of the address, so a reload does not open it again.

The cases every emitter and the app agree on are `frontend/test/fixtures/deep-links.json`:
Lakeleto's Rust tests write each reference's link from it (`lakeleto::link::deep_link`), and the
web app's read each link back to its reference. A tool that writes links can test against the
same file. A change that would read a version-1 link differently is version 2.

## `serve` HTTP/JSON endpoints

`lakeleto serve` (and `open`) bind `--addr` (default `127.0.0.1:8080`). Errors return
`{ "error": ... }` with a mapped status: `400` bad request/format, `403` outside
`--root`, `404` not found / unknown `/v1/*` endpoint, `413` export over the byte cap or a drift
over too many files, `429` both of the places diffs and drifts share are taken,
`501` a needed feature (e.g. `sql`) wasn't compiled in, `502` remote engine, `503` too many
queries running or streamed answers being delivered (see below), `500` other IO. Non-API paths fall back to the SPA's `index.html`.

**At most four queries run at once.** `POST /v1/query`, `GET /v1/export`, a [saved query's
export](#a-saved-querys-export), `POST /v1/tables` and a workspace run each run a query over a
source and hold its answer in memory while they work (an export up to 512 MiB), so a server runs
four of them at a time, a dashboard refreshing a saved query among them. Another waits up to 10
seconds for one to end, then is refused with `503` and `Retry-After: 5`. A query holds its place
until its work ends, whether or not its client is still waiting. Grid windows, previews and
profiles are not counted; diffs have [their own limit](#diff-over-http).

**A streamed query (`stream: true`) counts among the four only while it opens**: its plan and
first batch, which is where a sort or an aggregate does its work. Then it is delivered as fast as
its client reads, and a client that stops reading stops it without holding up anyone else's query.
At most 16 streams are delivered at once, each holding a thread and whatever its plan keeps in
memory (a sort's sorted rows); a 17th is refused at once with `503` and `Retry-After: 5`, before
it takes one of the four places. **A client that stays connected and reads none of its stream for
60 seconds (`--stream-stall`) has it cut**: the read stops, its place comes back, and its response
is cut off rather than finished, so what it read never passes for the whole answer (the connection
closes without the last chunk, and the Arrow stream has no end-of-stream marker). A server whose
clients pause longer between reads (a notebook that stops to plot each batch) can give them up to
an hour; one serving many clients that may stop can cut them sooner, from 1 second (`open` and the
desktop app always take 60, and do not read `LAKELETO_STREAM_STALL`). The stall time is timed per
write of at most 64 KiB, so a client that keeps reading steadily, however slowly, is not cut,
however long its answer takes. So 16 clients that stop reading refuse every other stream (and
nothing else) for the stall time at most (a minute by default). **A client that keeps reading, but
slowly, keeps its place for as long as its answer takes, unless `--stream-max-time` gives streams
a most time**: there is no minimum rate, and by default no limit on a stream's total time, so 16
such clients hold every place until they finish. With `--stream-max-time`, a stream still being
delivered that long after its first write is cut as a stalled one is, its place given back and its
response left unfinished, however steadily its client reads. It is cut at its next write once its
time is up, whichever write that is: a batch the engine is still computing is finished first (the
limit cannot interrupt it), and a stream whose time runs out on its end-of-stream marker is cut
there, so a client can have read every row and still be told the answer was cut. `open` and the
desktop app set none. This is the SQL engine's way, which reads as it writes. An engine that
answers whole (a database's, or a remote server's) has its whole answer in memory until it is
delivered, so its stream keeps its place among the four until then, as any other query does.

### Read endpoints

| Method | Path | Purpose |
|---|---|---|
| `GET` | `/healthz` | Liveness (`ok`); always open, even with a token. |
| `GET` | `/v1/engines` | The protocol version, what each engine does, the server's limits, and the endpoints it answers (see [below](#the-protocol-version-and-v1engines)). |
| `GET` | `/v1/schema?path=&format=` | Columns, types, nullability, row count, and `read_as` when Lakeleto chose how to read the file (a sniffed separator or header, the sheet it read). `path` may name a table inside a ZIP: `d.zip/data/t.csv`. |
| `GET` | `/v1/info?path=&format=` | Format (`ducklake` for a DuckLake table), engine, size, rows, columns. Under `--root`, `path` is named from the root. |
| `GET` | `/v1/preview?path=&limit=&format=` | First N rows (default 50) as `{ columns, rows }`, or Arrow IPC (see below). |
| `GET` | `/v1/profile?path=&scan=&format=&distributions=` | Per-column null %, distinct, min/max and [distribution](#distributions) (`scan=0` = Parquet footer fast path, with no distribution; `distributions=false` leaves them out). |
| `GET` | `/v1/rows?path=&offset=&limit=&sort=&desc=&filter=col:op:value&cols=a,b` | Grid window: filter → sort (nulls last either way; a database table's as its database orders them) → page → project. `limit` clamped to 10000. Arrow IPC on request (see below). |
| `GET` | `/v1/stats?path=&filter=col:op:value` | Column profile, distributions included, over the **filtered** view. |
| `GET` | `/v1/files?path=&format=` | The data files a table is read from: how many (`files`), their bytes (`bytes`) and when the table last changed (`updated_ms`, milliseconds since the epoch), each `null` when unknown, and no paths. Under `--root`, a path that names nothing is a `404`. What `lakeleto check` gates files and freshness on through `--remote-url`. |
| `GET` | `/v1/diff?left=&right=&key=&fast=&scan=&sample=&distributions=&shift_threshold=&format=` | What changed between two tables: the report `lakeleto diff -o json` prints (see [below](#diff-over-http)). |
| `GET` | `/v1/drift?path=&ref=` | The schema variants across a directory of Parquet files: the report `lakeleto drift -o json` prints (see [below](#schema-drift-across-a-directory)). |
| `GET` | `/v1/export?path=&fmt=csv\|tsv\|json\|ndjson\|parquet&sort=&filter=&cols=` | Current view as a download, whole or refused: past 1,000,000 rows or 512 MiB, or sorted or filtered over [part of its table](#an-export-is-the-whole-view-or-refused), a `413`. Exporting a [new table](#new-tables) adds a [`lakeleto-provenance`](#provenance-on-an-export) header. A server sending [OpenLineage events](#openlineage-events) sends each export as a run. Through a remote engine, the far server's export, handed on ([below](#what---remote-url-calls-and-what-it-does-not)). |
| `HEAD` | `/v1/export?…` (as the `GET`) | The `GET`'s headers, and those of its refusals that need no row read: no row read, no query place taken, no OpenLineage run. A view past the row or byte cap, or read over part of its table, is the `GET`'s to refuse ([below](#following-a-mart-head-and-etag)). A [mart's version](#following-a-mart-head-and-etag) carries an `ETag`. |
| `GET` | `/v1/list?dir=` | File browser: subdirs + readable data files (defaults to `--root`, else cwd). Under `--root`, `dir`, `parent` and each entry's `path` are [named from the root](#what---root-confines) (`.` for the root, with no `parent`). A [mart](#marts)'s directory is listed with `format: "mart"`. In builds with `zip`, a `.zip` is listed as a folder, and `dir` may name it or a folder in it (`d.zip/data`): its tables are listed at the paths they are read by. A `.txt` or `.dat`, or a YAML file, is listed only in a folder with no other table. |
| `GET` | `/v1/mart?path=&limit=` | A [mart](#marts)'s versions, newest first, each with its state and the record that promoted it (see [below](#a-marts-versions)). |
| `GET` | `/v1/lineage?path=` | Which jobs wrote the table and which read it, from the lineage server `--lineage-from` names: what `lakeleto lineage -o json` prints (see [Lineage beside a table](#lineage-beside-a-table)). Only on a server with one. |
| `POST` | `/v1/query` | `{ sql, file?, tables[] }` → `{ columns, rows }`, or Arrow IPC (see below). Needs `sql`, or over database tables `sqlite`, `postgres` or `mysql`. |

Every endpoint that reads a source also takes `json_path=` and `flatten=` (as the `--json-path` and
`--flatten` flags), and so does each entry of `/v1/query`'s `tables[]`.

#### Distributions

A profile from a scan (`/v1/profile`, `/v1/stats`, `lakeleto profile -o json`) gives each column
the shape of its scanned values, in one of two optional fields (protocol `1.4`):

```json
{ "name": "amount_usd", "data_type": "Float64", …,
  "histogram": [ { "lo": "0", "hi": "100", "count": 2729 }, …, { "lo": "1100", "hi": "1172.35", "count": 4 } ] }
{ "name": "city", "data_type": "Utf8", …,
  "top_values": [ { "value": "Singapore", "count": 550 }, { "value": "Toronto", "count": 517 }, … ] }
```

- **`histogram`**, for an integer, float, decimal, date, time or timestamp column: bins in order,
  about one per square root of the values and at most 20. Each holds the values from `lo` up to
  but not including `hi`; the last also holds its `hi`, which is the column's `max`. The first
  `lo` is at or below the `min`. Edges print as `min` and `max` do. A number's bins are a round
  width wide (1, 2 or 5 times a power of ten) and start at a multiple of it; a date's or time's
  split the scanned span evenly. The counts add up to the column's non-null values, less any NaN
  or infinity, which no bin holds.
- **`top_values`**, for a text or boolean column: the ten most frequent values, most frequent
  first, ties in value order, each with its count. A value past 200 characters is cut there and
  ends in `…`; its count is the whole value's. Once the profile's distinct-value cap is hit
  (`distinct_capped`), a value first seen after it isn't counted, so the list is the most frequent
  among the values seen before the cap.

A share of a column (a top value's, the NaN left out of the bins) is over **`values`**, the
column's non-null values in the rows profiled, which a scanned profile gives every column. Take it
rather than `scanned_rows`, which a filtered `/v1/stats` counts before its filter.

Neither distribution is given from footer statistics (`scan=0`, `--fast`), which read no values;
for a column with no value; or for a nested, binary or other column. A client must not require them:
an older server, or an engine that predates them, sends neither.

#### Diff over HTTP

`GET /v1/diff` answers with the report `lakeleto diff -o json` prints (`version: 1`), for the same
two tables. The web app's **Diff** view is built on it.

- **The sides.** `left` is the table compared from, the old one or the reference. `right` is the one
  compared with. Either can be `<table>@<snapshot>`, which is read by its table's metadata, with no
  row read, by the same rule as the command (ADR-0002).
- **Options.** As the command's flags:
  - `key=` (repeated, or comma-separated) compares the rows too, and needs `sql`.
  - `fast=true` takes the statistics from Parquet footers.
  - `scan=N` takes them from the first N rows of each side, up to 100,000.
  - `sample=N` sets how many rows of each kind a keyed diff shows, up to 100.
  - `distributions=true` compares each shared column's distribution too, and
    `shift_threshold=` (above 0, at most 1; 0.1 when not given) is the shift that counts as a
    change: the report's `distributions`, and `distribution` in `found` (protocol 1.4). See the
    guide's [`--distributions`](GUIDE.md#what-changed-since-yesterday-diff).
  - `format=`, `json_path=` and `flatten=` read both sides.
  - A usage error (`fast` with `scan` or with `distributions`, `sample` with no key,
    `shift_threshold` with no `distributions`, `key`, `scan` or `distributions` with a snapshot)
    is a `400`, saying which.
- **Cost.** With `sql` and none of `fast` or `scan`, statistics are exact: both tables are read
  whole, and with `distributions` each is read twice more. A key holds the left side's key and compared columns in memory. A server sets no deadline
  on a diff, and a client that gives up does not stop it, as with every other buffered endpoint.
  So **at most two diffs run at once**, [drifts](#schema-drift-across-a-directory) counted with
  them: another is refused with `429` until one ends, a diff its client stopped waiting for
  included. On large tables, use `fast` or `scan`.
- **Under `--root`.** Both sides are confined like any read. A snapshot address is refused (`403`):
  an Iceberg snapshot's manifests can name files anywhere, and only the table as it is now is
  confined.
- **Remote engine.** A server reading through a remote engine refuses a diff (`501`), as
  `lakeleto diff --remote-url` does.
- **Lineage.** A diff over HTTP sends no OpenLineage run: it is a look, not a pipeline step.

Filter ops: `eq ne lt le gt ge contains notcontains startswith endswith in isnull notnull`
(aliases `= != < <= > >= ~ !~ ^ $`); `in` takes a comma-separated list (`status:in:new,open`).
With `sql`, sort/filter/count are pushed into DataFusion and are exact over the whole table; an
Iceberg or Delta table or a Parquet directory is read a data file at a time. A database
table's are pushed into the database's own SQL. Without `sql` the local reader works over a
bounded set (`scan_cap`, default 200k) and the response's `bounded` flag marks a partial view. Either way a window is the same on every request: unsorted rows come
in file order, and rows with equal sort keys in file order too, so consecutive pages meet
exactly. (With `sql`, a CSV or TSV is sorted by key and then by each row's place in the file, in
one pass. Any other table's sorted window that a tie touches is read a second time to guarantee
that, which costs a sort by a many-duplicates column about as much as a plain scan of the file. A
window of any table that reaches past row 50,000 is read in two passes instead, which keep a
sample of the rows and a band around the window rather than every row before it, so its memory
stays flat however deep it is. A JSON file is still decoded once, and a JSON, CSV or TSV object in
a store downloaded once: the first pass keeps the rows it reads in a temporary file, LZ4-compressed
in the system's temporary directory (`TMPDIR` moves it), for the second to read back — 120 MiB for
a 256 MB CSV — and the source is read again if that file can't be written. A Parquet object's
first pass downloads only the columns it sorts and filters by.)

#### Schema drift across a directory

`lakeleto drift <dir>` and `GET /v1/drift?path=` read the footer of every Parquet file a read of
the directory reads, and no row (`scanned_rows: 0`). They report the same thing, `lakeleto drift -o
json` and the endpoint field for field, with `format_version: 1`:

- **`variants`:** the distinct schemas the files hold, the most files first. A variant is its
  columns, their types (Arrow's, as a read meets them) and their order. Each has its files, rows,
  bytes, first file, and the values each `key=value` partition takes among its files (the least,
  the greatest, numbers compared as numbers, and how many).
- **`reference`:** the variant the others are compared with: the one most files hold, ties going to
  the one whose first file sorts first, or the file `--ref` / `ref=` names. Each other variant's
  `diff` lists the columns it adds, drops and retypes against it, and whether the columns they
  share are in another order.
- **`conflicts`:** every column the files give more than one type, each type with its file count
  and first file. A read of the directory fails on exactly these.
- **`files`, `unreadable`:** every file, by its path below the directory, with its variant, rows,
  bytes, row groups, partition values and the columns it declares required; and every file whose
  footer could not be read, with why. An unreadable file does not stop the walk.
- **`found`:** the kinds of difference found, as `--fail-on` names them: `added-column`,
  `removed-column` and `column-order` against the reference, `type-change` for a conflict, and
  `unreadable`.

**`--fail-on`** takes those names, `schema` (`added-column`, `removed-column` and `type-change`:
not `column-order`, which a reader that finds columns by name never sees) and `any`, and exits 3
when one is found; without it the command exits 0. `type-conflict` and `dropped-column` are taken for
`type-change` and `removed-column`. **`--ref`** names a file by its path below the directory, or,
on the command line, as a path to it; over HTTP, `ref=` is matched against the directory's own
files by name and opens nothing else.

**What it refuses:** a single file, a Delta or Iceberg table (its columns are its metadata's), a
directory with no `.parquet` file, an object-store prefix (remote drift is a later item), and
`--remote-url` (ask the server's `GET /v1/drift`).

**Size:** the report has an entry for every file, about 300 bytes of JSON each, so a directory of
a million files answers about 300 MB, held whole while it is written. The text report shows at
most 50 variants and 10 files of each; `-o json` has every one. Over HTTP, a directory of more
than 100,000 Parquet files (about 30 MB of report) is refused with `413` before a footer is read:
run `lakeleto drift` where the files are.

**Over HTTP:** the directory is confined to `--root` as any read is, each of its files included, and
each again as it is opened: the path a file resolves to must be under the root and is the one
opened, resolved again beneath the root by the kernel on Linux 5.6 and later (`openat2`, refusing a
link anywhere on the way), and on Linux the opened file's own path is read back and checked as well
(a file whose path cannot be read back is refused), so a link put in the directory after it was
listed leads nowhere outside the root. On macOS the open refuses a link anywhere on the way
(macOS 11 and later) and the opened file's path is read back and checked too. Where `openat2` is
not offered, a folder above the file swapped for a link at the instant between that check and the
open still leads the open there, and what it opened is refused, unread; on Windows any part of the
path is followed. See [What `--root` confines](#what---root-confines). A file refused there
refuses the whole drift (`403`); one that is gone by then, or
is not a regular file (a pipe or a device named `*.parquet`, found before it is opened; one swapped
in after that check where a file is opened by its path is opened without waiting, then refused), is
listed as unreadable. A drift takes one of the two places a diff takes ([Diff over HTTP](#diff-over-http)):
another is refused with `429`; the place is taken before the directory is listed. So with both
taken, a path that names nothing, or names a single file, is refused with `429` too, not looked for:
only a malformed request or one with no `path`, a path outside `--root` and an object-store URI are
refused before a place is asked for. Footers are read on up to 16 threads. A server sets no
deadline: a drift runs to its end whether or not its client still waits, and holds its place until
then. 4,000 files take about 1.7 s from a cold page cache on 4 cores, and about 0.13 s warm: a
release build over four-column files of 10 rows under `day=/hour=` partitions, one of them retyped
(the layout `tests/drift.rs`'s ignored `four_thousand_files` writes), with
`/proc/sys/vm/drop_caches` written before the cold run.

#### An export is the whole view or refused

`GET /v1/export` sends every row of the view, sorted and filtered as asked, or a `413` saying
why it cannot (since protocol `1.14`; before, it sent part of the view and said nothing):

- **Past 1,000,000 rows** (`limits.max_export_rows`). The view is read with one row more, so a
  view of exactly that many exports and a larger one is refused. Filter it, or query what you
  need.
- **Sorted or filtered over part of its table.** In a build without the `sql` feature (the
  release binaries have it, and its engine reads every file format the build reads), the local
  reader sorts and filters the table's first 200,000 rows in memory. For a table of that many
  rows or more, the view is that of those rows, and its export is refused. The same table
  unsorted and unfiltered exports whole, up to the cap.
- **Past 512 MiB** once written (`limits.max_export_bytes`), as before.

A `HEAD` reads no row, so it refuses none of these: its `200` says what the `GET` would send if
it sends the view, not that it will.

A saved query's export and a new table were already whole or refused at the same cap. Through
`--remote-url` the export is the far server's: whole or refused when that server is at `1.14`,
and cut as before by an older one.

#### Provenance on an export

An export of one table that Lakeleto [created](#new-tables) carries what the table says about
itself, so a dashboard or a report reading the export can show which table and when without
parsing Parquet. It is an [RFC 8941](https://www.rfc-editor.org/rfc/rfc8941) dictionary:

```text
lakeleto-provenance: name="marts/revenue_by_city", created_at_ms=1762700000000, rows=24, provenance_version=1, lakeleto_version="0.4.1"
```

It describes the **table** the rows came from, whatever `sort`, `filter` or `cols` the export
applied: `rows` is the table's row count, not the export's. Other programs can write the same
record into the Parquet files they make; such a file names its writer in `writer="…"` (for example
`writer="example-writer 1.0.0"`) in place of `lakeleto_version`, and its `rows` counts that file.
Members may be added, and a client ignores members it does not know. The full record (the SQL and the tables it read) stays in the
Parquet footer under `lakeleto.provenance`. There is no header for a Parquet file whose footer
holds no such record or one that does not read, for anything but a single local Parquet file, or for a footer whose name or version a header
cannot carry or whose numbers are past RFC 8941's 15 digits; an export never fails over
provenance.

#### The protocol version, and `/v1/engines`

The HTTP contract is versioned as `major.minor`, today `1.17`. The major is the path: a change
that would break a client is served under `/v2`, beside `/v1`, and doesn't change what `/v1`
means. The minor counts additions: it goes up when `/v1` gains an endpoint, a field or a
parameter, so a client written against `1.0` works against any `1.x` and ignores fields it
doesn't know. Three minors are the exception, each changing what a path means or answers rather
than adding to it: `1.5`; `1.12`, from which a relative path under `--root` is the root's on every
route (and `1.13` names listed files from the root, so that a name read back is that file again);
and `1.14`, from which an export that was cut short is a `413` where it was a `200`.

The server sends its version on **every response**, as `X-Lakeleto-Protocol: 1.17`: answers,
errors, `401`s, `/healthz` and the page alike, so a client learns it from whatever it asked
first. A server that sends no version predates versioning (Lakeleto 0.3 and earlier), and speaks
a subset of `1.0`. `1.1` added the [new-table](#new-tables) endpoints, `writes` below, and
`truncated` on a run record. `1.2` added the [`lakeleto-provenance`](#provenance-on-an-export)
header on an export of a new table. `1.3` added [`GET /v1/diff`](#diff-over-http), which a client
offers only when `endpoints` lists it. `1.4` added a column's [distribution](#distributions) to
a profile: `histogram` and `top_values`, each absent when the profile has none to give, and
`values`, the count a share of the column is over; [`viz`](#a-saved-querys-chart) on a saved
query; and [a saved query's export](#a-saved-querys-export). `1.5` added [marts](#marts): a
path ending in `@latest` names a mart's latest promoted version on every route, a mart's
unpromoted version is a `403`, and an export of a version carries `lakeleto-mart`. It changed
what a path means: a file literally named `…@latest` is no longer read by that name, and a
directory holding a mart is no longer read as one table. `1.6` added
[`GET /v1/mart`](#a-marts-versions) and `format: "mart"` in a listing. `1.7` added
[`HEAD /v1/export`](#following-a-mart-head-and-etag), which reads no row, and a mart version's
`ETag` on its export. `1.8` added [`GET /v1/drift`](#schema-drift-across-a-directory), the
schema variants across a directory's files. `1.9` added `GET /v1/files`, a table's files, bytes
and last change, which `check --remote-url` gates on. `1.10` added
[`GET /v1/lineage`](#lineage-beside-a-table), on a server with a lineage server to ask. `1.11`
added [`POST /v1/mcp`](#mcp-over-http), MCP on the server's own port. `1.12` is the other minor
that changed what a path means: under `--root`, a relative path is
[the root's](#what---root-confines) on every route, where it was the server's working
directory's, and [`GET /v1/mart`](#a-marts-versions) names a mart and its versions from the root.
`1.13` names the other paths a server under `--root` sends back from the root too: a listing's
folder, parent and entries, `/v1/info`'s `path` and `/v1/drift`'s `dataset`, where they were
absolute. `1.14` makes [an export the whole view or refused](#an-export-is-the-whole-view-or-refused):
a `413` where it sent the first rows and said nothing. `1.15` lets a workspace save
[name the version it replaces](#a-save-that-names-the-version-it-replaces): a stale one is a
`409`, where it overwrote. `1.16` keeps
[open tabs apart from the workspace](#open-tabs-are-each-callers-own), and `1.17` gives a
workspace [notes](#notes). Each part is a number:
`1.10` is after `1.9`.

`GET /v1/engines` says what the server is and does:

| Field | |
|---|---|
| `version` | The server's Lakeleto version. |
| `protocol` | The contract it speaks, as above. |
| `engines` | Every engine it reads with, each with its `engine` name, the `formats` it reads, and whether it runs `sql`, `profile`s, is `remote`, answers grid windows (`scan`) and filtered `stats` (`filtered_stats`). The read engine comes first, then the SQL engine and the database engine when the build has them. |
| `engine` | The read engine's entry, also first in `engines`. |
| `sql_available` | Whether it runs SQL over files. |
| `ee` | Whether it is a Lakeleto Cloud (`ee`) build. |
| `limits` | The caps it enforces: export rows and bytes, query rows (and the default), workspace run rows, and `max_db_connections`, which is always `null`: a workspace connects to as many databases as it holds. 0.6 builds reported `2`. Through a remote engine, `max_export_rows` is the far server's, which writes the export, and is left out when the far server does not say it; `max_export_bytes` is the lowest of this server's, the far server's and the remote engine's 256 MiB. |
| `endpoints` | The endpoints it answers. `POST /v1/query` is left out when no engine runs SQL, the two [new-table](#new-tables) endpoints when it has no `--write-dir`, and [`GET /v1/lineage`](#lineage-beside-a-table) when it has no `--lineage-from`. |
| `writes` | Present only when the server was started with `--write-dir`: `{dir, max_rows, max_bytes}`, where new tables go and how big one may be. Absent, the server creates no tables. |

One set of rules, which the CLI shares, decides which engine answers a request: a database table
goes to the database engine, SQL to the SQL engine, a sorted or filtered `/v1/rows` window to the
SQL engine when it reads the table's format, and every other read to the read engine.

#### Result encoding — `Accept: application/vnd.apache.arrow.stream`

`/v1/preview`, `/v1/rows` and `POST /v1/query` answer **JSON by default**. A request whose
`Accept` contains the exact token `application/vnd.apache.arrow.stream` gets the same rows as
an uncompressed **Arrow IPC stream** instead (`Content-Type` echoes that media type).

| `Accept` | Answer |
|---|---|
| *(absent)* | JSON |
| `*/*` | JSON — this is what browsers and `fetch()` send |
| `application/json` | JSON |
| anything unrecognised | JSON (never a `406`; negotiation cannot fail) |
| `application/vnd.apache.arrow.stream` | Arrow IPC stream |

The Arrow body carries rows only, so the counts the JSON body states inline come back as
response headers — `X-Lakeleto-Offset`, `X-Lakeleto-Num-Rows`, `X-Lakeleto-Matched-Rows`,
`X-Lakeleto-Total-Known`, `X-Lakeleto-Scanned-Rows`, `X-Lakeleto-Bounded` on `/v1/rows`, and
`X-Lakeleto-Capped` on `/v1/preview` and `POST /v1/query`. Booleans are spelled `true`/`false`.
(They are headers, not Arrow schema metadata, so the schema a client decodes is exactly the
schema the server read.)

This is the codec the `remote` engine speaks, and the reason it can return rows at all: unlike
a JSON rendering it preserves a result's real Arrow types — an `Int64` beyond 2⁵³, a decimal, a
timestamp — and the columns of a zero-row window. The stream is uncompressed on purpose, so any
Arrow implementation can read it without a matching codec; the client refuses a *compressed*
stream for its own reasons (a compressed body declares the size it decompresses to, and that
declaration would size the client's allocation).

#### What `--remote-url` calls, and what it does not

The table above is the **server's** surface. The `remote` engine is a **client** for a subset of
it, pointed at any server that speaks the contract:

| trait method | request it makes | encoding |
|---|---|---|
| `schema` | `GET /v1/schema?path=&format=` | JSON |
| `profile`, and `stats` with no filter | `GET /v1/profile?path=&format=&scan=&distributions=` | JSON |
| `stats` with filters | `GET /v1/stats?path=&format=&filter=` | JSON |
| `preview` | `GET /v1/preview?path=&format=&limit=` | Arrow IPC |
| `scan` (a grid window) | `GET /v1/rows?path=&format=&offset=&limit=&sort=&desc=&filter=&cols=` | Arrow IPC, counts in `X-Lakeleto-*` headers |
| `files` | `GET /v1/files?path=&format=` (protocol 1.9) | JSON |
| `export` (a server's `GET /v1/export`, handed on) | `GET /v1/export?path=&format=&fmt=&sort=&desc=&filter=&cols=` | the export's bytes |
| `export_head` (its `HEAD`) | `HEAD /v1/export?…`, the same query, of a server at protocol 1.7 or later | its labels; none from an older server, or one that refuses the method |
| `query` / `query_capped` | `POST /v1/query` | Arrow IPC |
| `query_stream` | `POST /v1/query` with `"stream": true` | Arrow IPC, read a message at a time |
| `capabilities` | `GET /v1/engines`, once | JSON |
| `metadata` | *(nothing — deliberately not served)* | — |

So a server reading through another serves the grid: a window, its filters and its sort are the
far server's, as are a filtered column's statistics and its exports. What the client checks:

- **A window is refused before it is sent if the wire would carry it as another.** A filter on a
  column whose name holds `:`, a column to show whose name holds `,`, and a window of no rows or
  more than the most a server returns (which it would clamp) never leave the machine.
- **An export is the far server's, handed on whole or not at all.** No window can carry one, so
  `GET /v1/export` asks the far server for its own export of the view: the path as this server
  resolved it, the format asked for (`jsonl` as `ndjson`), the sort, filters and columns, and no
  offset or limit. It is read under the lower of this server's 512 MiB and the remote engine's 256
  MiB, and an export past it is a `413`, never its first bytes. The far server's `ETag`,
  `lakeleto-mart` and `lakeleto-provenance` come through, so a dashboard following a mart there
  reads it only when it moved; nothing else it sends does, and the media type is the one this
  server names for the format. `HEAD` asks the far server's `HEAD`, reading no row; a far server
  from before protocol 1.7 (or one that does not say, or cannot be asked) is not asked, since its
  `HEAD` ran the whole export, and one that refuses the method (`405`, `501`) has said nothing.
  Either way the `HEAD` here is a `200` with no `ETag`, and a dashboard reads the rows. What the
  far server refuses, its `413` included, is a `502` carrying its message, as on every route
  through a remote engine, whatever the byte cap: a refusal's body is read under its own 64 KiB.
  The rows an export holds are the far server's to cap, at its own `limits.max_export_rows`, which
  `/v1/engines` here states: past it, a far server at protocol 1.14 refuses the export (a `502`
  here), and an older one cuts it without saying. A saved query's export is still refused through
  a remote engine: nothing says when the far server cut a query's answer.
- **A window's counts must agree with its rows.** A missing or unreadable `X-Lakeleto-*` count is
  an error, as is a body holding other than the rows its header says, or more than were asked.
- **Statistics with filters carry no `scan_limit`**: `/v1/stats` takes none, so the far server
  profiles every row the filters keep. With no filter, `stats` is the table's profile, which does.
- **`files` is asked only of a server at protocol 1.9 or later.** Before it, the files stay
  unknown, as they were; `check --remote-url` gates on them when they are known.
- **`metadata` is not served.** Nothing calls it through a remote engine (a diff through one is
  refused), and its columns, statistics and notes name columns a column grant could not reliably
  withhold.
- **A streamed query hands over each batch as it arrives.** It is read a message at a time, under
  the request's deadline and the caller's cancel, each message held to the byte cap below before
  it is read. An answer that ends without Arrow's end-of-stream marker, or cut inside a message,
  is an error, never a shorter result, and a compressed answer is refused. A query with no row cap
  returns what the server returns with none: at most its default, 10,000 rows from `serve` and the
  plane (`limits.default_query_rows`), not every row.

`--remote-url` points at **whatever speaks this contract** — a `lakeleto serve` you host, or a
hosted plane that serves part of it. Three things follow, and each is discovered the ordinary
way rather than configured:

- **A server may answer only some of these routes.** An unserved one replies `404` or `501`
  carrying the server's own message, and `schema`/`profile` are separate endpoints from the row
  methods, so a server can answer one and not the other.
- **The server resolves its own refs.** With `--remote-url` set the CLI does **not** resolve the
  path locally: it forwards the string opaquely and lets the peer decide what it names — a file
  path there, a catalog name, a table id. `?format=` is sent only when you passed `--format`;
  otherwise the server infers it. `--json-path` and `--flatten` travel the same way, as query
  parameters and on each table of a `query`.
- **A server may impose limits this contract does not name** (how many tables one query may
  register, which paths it will accept at all). Those arrive as an ordinary `4xx` with the
  server's own message.

The client's capabilities are the server's: the formats its read engine reads, whether it runs
SQL over files and profiles, and whether it answers `/v1/rows` and `/v1/stats` (`scan`,
`filtered_stats`), from `GET /v1/engines`, asked once and kept. A server that
doesn't answer `/v1/engines` within 5 seconds, because it is down or doesn't serve that route, is
reported as capabilities unknown, with no formats and no SQL; its other routes are still called.
One whose refusal arrives whole, its status and message within the 5 seconds, is asked again
next time. One that holds the ask for the whole 5 seconds without answering, or sends a status
and then holds its body that long, is not asked again for 30 seconds: until then the capabilities, the export's
row limit and whether it answers `HEAD /v1/export` are given at once as for a server that did
not answer, so a near server's `/v1/engines` states no formats and no `max_export_rows` until
then, and the web app writes no mart manifest; its **Open in dagpane** asks `/v1/engines` again
when the answer it connected with stated no bound, so it writes one once the far server answers. A caller whose own deadline ends sooner learns
nothing of the server and leaves it to be asked again; an answer ends the 30 seconds. A table's
files and `lakeleto engines --remote-url …` ask whatever the 30 seconds. `lakeleto engines
--remote-url …` prints what the server says: its version, its protocol, and a row per engine. It
fails when the server can't say.

A response body over **256 MiB** is refused by the client (`Content-Length` where the server
declares one, and the read itself where it does not; a streamed answer's messages count toward
it as they arrive), and every call — metadata and rows alike — reports the server's own
`{"error": …}` message rather than a bare status line. A body still arriving when the request's
deadline passes ends as a deadline, not as a transport error.

### Workspace data-plane endpoints ("Postman" workbench)

Persisted through a `WorkspaceStore` (local JSON + Parquet result cache by default; a
`--workspace-remote` server behind the same contract). All under `/v1/*`, so the same
`--token`/`--root` gates apply.

| Method | Path | Purpose |
|---|---|---|
| `GET` / `POST` | `/v1/workspaces` | List / create a workspace. |
| `GET` / `PUT` / `DELETE` | `/v1/workspaces/{id}` | Fetch / save / delete a workspace. A save can [name the version it replaces](#a-save-that-names-the-version-it-replaces). |
| `GET` / `PUT` | `/v1/workspaces/{id}/tabs` | The caller's [open tabs](#open-tabs-are-each-callers-own), kept beside the workspace. |
| `GET` / `POST` | `/v1/workspaces/{id}/history` | Run history (newest first) / sync-append a record. |
| `POST` | `/v1/workspaces/{id}/runs` | Run SQL/scan (root-confined), record it + cache the result (row cap 100,000). |
| `GET` | `/v1/workspaces/{id}/runs/{run_id}?offset=&limit=` | A window over a cached run result. |
| `PUT` / `GET` / `HEAD` | `/v1/workspaces/{id}/runs/{run_id}/result` | Raw Parquet result bytes (sync up/down; upload cap 128 MiB). `HEAD` says whether there is one without reading it. |
| `GET` | `/v1/workspaces/{id}/export` | Download a portable workspace bundle. |
| `POST` | `/v1/workspaces/import` | Import a bundle (mints a fresh id). |
| `GET` / `HEAD` | `/v1/workspaces/{id}/queries/{query_id}/export?fmt=csv\|tsv\|json\|ndjson\|parquet` | A [saved query's result](#a-saved-querys-export), run now, as a download — the URL a dashboard reads it at. |
| `POST` | `/v1/workspaces/{id}/runs/{run_id}/table` | `{name}` → save a cached run as a new table. Only with `--write-dir`; only a run that succeeded, was cached, and is known to be whole (`truncated: false`). |

The local store lives under `$LAKELETO_HOME` (`~/.lakeleto/workspaces/<id>/` —
`workspace.json` · `history.jsonl` · `results/*.parquet`).

A run record carries `truncated`: `false` when its result is the whole answer, `true` when the
run stopped at its row cap with more rows to give. Records from before protocol `1.1` have none.

#### A save that names the version it replaces

Two clients that load one workspace and both save it would, by default, leave only the second
one's document: the last writer wins. From protocol `1.15` a save can refuse to do that.

- `GET /v1/workspaces/{id}` answers with an `ETag`: the document's `updated_at_ms` in double
  quotes (`"1797960485944"`). So does every `PUT` that is taken. A save moves `updated_at_ms`
  strictly forward, so the tag names one state of the document.
- `PUT /v1/workspaces/{id}` with that tag in `If-Match` is taken only while the workspace is
  still at it. Otherwise it is a **`409`** and nothing is written:

  ```json
  { "error": "workspace ws-1 has changed since it was loaded: …", "current": { …the document as it is now… } }
  ```

  The response's `ETag` is the current document's. A client carries its own changes onto
  `current` and saves again with that tag; the web app does this by item (a source, a saved
  query, a tab, a variable), keeps its own copy of an item both sides changed, and says which.
- `If-Match: *` asks only that the workspace exists. A list of tags matches if any does, and a
  weak tag (`W/"…"`) is read like a strong one, since a proxy that compresses a response
  weakens its tag. Anything else in `If-Match` is a `400`: a precondition the server cannot
  read is never taken for none.
- **A `PUT` with no `If-Match` is taken as before**, so a script or an older client is
  unchanged, and can still overwrite. A server before `1.15` ignores the header and takes the
  save. A client that needs the guard checks the server's protocol first
  (`X-Lakeleto-Protocol`, or `/v1/engines`).

The web app also looks at the workspace when its window comes back into view, and once a
minute while it is in view, and merges in what someone else changed the same way, so a person
who is only reading sees it too. It sends nothing to do so.

The compare and the write are one step inside one server process. Through
`--workspace-remote` the precondition is sent on to the far server and its refusal comes back
as the same `409`, so it holds only when that server is at `1.15` or later: the near server
states its own protocol and stamps its own `ETag`, whichever the far one is.

#### Open tabs are each caller's own

A workspace document has a `tabs` field, and until protocol `1.16` the web app kept its open
tabs there. Two people in one workspace then shared one tab list, and every tab either of them
opened or typed in was a save of the whole document. From `1.16` the open tabs are kept beside
the document, under a version of their own:

- `GET /v1/workspaces/{id}/tabs` answers `{ "tabs": [...], "updated_at_ms": N }` with an
  `ETag` (`"N"`). For a caller who has saved none it is `{ "tabs": null, "updated_at_ms": 0 }`.
  `null` is not `[]`: the web app seeds a `null` once from the document's `tabs`, so a
  workspace from before opens as it was, and leaves `[]` empty, so closing every tab sticks.
- `PUT /v1/workspaces/{id}/tabs` with `{ "tabs": [...] }` replaces them. `If-Match` works as it
  does [for the workspace](#a-save-that-names-the-version-it-replaces): `"0"` for a first
  save, a `409` with `{ "error", "current" }` for a stale one, a `400` for one that cannot be
  read. Two windows of one person merge their tabs this way.
- Neither touches the workspace document or its `ETag`, so a tab click never makes anyone's
  save of the workspace stale. The document's own `tabs` is kept as it is given and the web
  app sends it back unchanged, for a client from before `1.16` on the same workspace.
- `GET /v1/workspaces/{id}/export` carries the caller's tabs as the bundle's `tabs`, and
  `POST /v1/workspaces/import` makes a bundle's `tabs` the importer's own, leaving the new
  document's empty: what one person had open is not handed to everyone the workspace is
  shared with. Where a server that knows its callers cannot keep them, the import is refused.

**Whose tabs.** `lakeleto serve` has one token or none and tells no caller from another, so it
keeps **one set of tabs per workspace**: one person on two machines sees the same tabs, and
two people sharing one server still share them. A server that knows its callers keeps a set
for each.

**When a server keeps none.** A server before `1.16` answers `404` for the route, and a
workspace store that keeps no tabs (a far server before `1.16` behind `--workspace-remote`, or
a store built on the library without them) answers `501`. The web app then keeps its tabs in
the document, as before. If a server refuses the `PUT` with a `403` or `402` (a caller it lets
read but not write), or stops keeping tabs while a workspace is open, the web app keeps that
person's tabs in the browser and shows no error. Tabs that were a person's own are never moved
into the document.

**In a shared browser.** Tabs kept in the browser are stored for the caller the server names in
`GET /v1/engines` (`caller`), so the next person to sign in there is not shown them. A Cloud
plane that names none gets none stored. They stay in that browser until the server takes a
save of that person's tabs.

Each tab set is bounded by the request body limit, like a workspace.

#### Notes

A workspace holds notes (protocol `1.17`): Markdown a person writes beside the queries, about
what a result shows and why. They are part of the workspace document:

```json
"notes": [{ "id": "note-1f3a", "title": "first look", "folder": "runbook", "pinned": true,
            "body_md": "Revenue is in [this query](lakeleto:query/q-9c2e).",
            "created_at_ms": 1797960000000, "updated_at_ms": 1797960500000 }]
```

- **The server keeps `body_md` as it is given and never reads or renders it.** A field of a
  note it does not name is kept too.
- **A `PUT` whose document has no `notes` key keeps the notes there are.** Such a document
  comes from a client from before notes, which dropped the field it did not know and is
  writing the rest back. `"notes": []` removes them. A workspace that never had a note has no
  `notes` key.
- **A bundle of a workspace with notes is `bundle_version` 2.** A Lakeleto from before notes
  refuses to import it, where it would otherwise import it and drop them. A bundle of a
  workspace without notes is still version 1. An import keeps every item's id, so a note's
  links hold.

**Links.** A Markdown link whose address starts `lakeleto:` leads into the workspace:
`lakeleto:query/<saved query id>`, `lakeleto:conn/<connection id>` (with `#<column>` for a
column), `lakeleto:note/<note id>`, `lakeleto:run/<run id>` and `lakeleto:table/<path>`, the
path percent-encoded and subject to `--root` like any other. A table link is to a path only:
an address with a scheme (`postgres://`, `s3://`) is not followed from a note, since a note
can label a link anything, and is opened from a saved source instead. A link to something
that is gone is drawn as a broken link.

**Two people in one note.** When a save is refused and both sides changed the same note, the
web app keeps its own text in the note and the other writer's as one more note beside it,
"(other version)", and says so. There is one such note for each note, rewritten each time, so
it does not pile up. The "(other version)" note itself gets no copy: if both sides change that
one, each app keeps its own and names it, as for any other item.

**Through `--workspace-remote`,** a far server from before `1.17` would drop `notes` and answer
`200`. The near server asks which protocol it speaks (`/v1/engines`) before it first sends any,
and refuses the save with a `501` that says so, with nothing saved. If the far server does not
say, and drops them, the save fails after the fact and the message says the rest was saved.

**Going back to an older Lakeleto.** A server from before `1.17` started on the same workspace
folder does not know `notes`, and its next save of a workspace writes the file without them.
Export the workspaces that have notes first: a newer Lakeleto imports them back.

**Results in a note.** A fenced block shows a result where it is written:

````
```lakeleto query=q-9c2e view=chart
```
```lakeleto run=run-18f3
```
````

- `query=<saved query id>` shows what the query answers, over the source it was saved with, up to
  its first 200 rows. It runs when a person presses Run on the note or the block, never because
  the note was opened: a note and its queries can come in a bundle someone sent. It is asked
  through `POST /v1/query`, so it is not in the run history. The answer is not saved in the note.
- `run=<run id>` shows the result kept of a past run ("Save result rows" in the History panel),
  as it was, and runs nothing. A run whose result was not kept says so, as does every run in an
  imported workspace, since a bundle does not carry results.
- `view=table` or `view=chart`, else as the query was saved. `kind=`, `x=` and `y=` pick another
  chart, `series=<column>` draws a series for each value of a column, and `stack=true` (or
  `false`) stacks its bars or areas; any left out is filled in to fit. A chart the answer has no columns for says so and
  shows one that fits. A value with a space in it is written in double quotes.
- An answer to a query that changed since, by its SQL, source or a variable, says so. A changed
  query laid over a chart is not drawn until the block runs again.

A note shows its first 30 results. An app from before this shows the block as the code it is.

**What a note is attached to.** `anchors`, a list on the note, attaches it to a dataset or a
column: `{ "conn": "<connection id>", "column": "city" }`, or `{ "path": "sales/2026.parquet" }`
for a table that is not a saved source; `column` is left out for the whole. The web app shows the
note beside the column in Schema and Profile. The server keeps `anchors` as it keeps any field of
a note it does not name, so this needs no protocol step, and the web app leaves an entry of a
kind it does not know as it is. It writes no address with a scheme there, since everyone the
workspace is shared with reads the note.

**A note is untrusted text.** A bundle is a file someone sends, and a note on a shared server
is opened by everyone the workspace is shared with. The web app reads a note into a small tree
and draws that; it never sets HTML. So markup, a `<script>`, an entity or an event handler is
shown as the text it is. A link is followed only to `http:`, `https:`, `mailto:` or
`lakeleto:`, as the browser's own URL parser reads the scheme; any other is left as typed.
An image is not drawn, so opening a note calls no third party.

The web app shows notes only against a server at `1.17` or later.

#### A saved query's chart

A saved query in a workspace can carry `viz`, how the web app shows its result (protocol `1.4`):

```json
{ "name": "revenue by city", "sql": "SELECT city, sum(amount) AS revenue FROM t GROUP BY city", …,
  "viz": { "view": "chart", "chart": { "kind": "bar", "x": "city", "y": "revenue" } } }
```

The server keeps it as it is given and never reads it, as it does a tab's `view`, so the app can
change its shape without a server release. It is absent from a query saved without a chart and
from every query saved before `1.4`; a client must not require it.

What the web app writes in `chart`, besides `kind`, `x` and `y`, each optional and each ignored
by an app that does not know it:
- `color`: the series' palette colour, `"s1"` to `"s8"` (blue, orange, aqua, yellow, pink,
  green, violet, red). Never a colour value; without one the chart is the accent blue.
- `label`: the series' name in the legend.
- `series`: a column that splits the answer into a series for each of its values, for a bar, line,
  area or scatter. Each value takes a palette colour, so `color` and `label` are not used with it.
  One the answer has no such column for is said under the chart, which is drawn as one series.
- `stack`: `true` stands the series of a bar or area chart, and its layers, on each other.
- `layers`: up to four saved queries drawn over the chart, each
  `{ "query": "<saved query id>", "x": "<column>", "y": "<column>", "color": "s2", "label": "…" }`.
  A layer names its query by id, so a rename keeps it, and reads only that query's SQL, over its
  own connection. The app runs a layer after the tab's own query (through `POST /v1/query`, so it
  is not in the run history), and a layer whose query is gone says so under the chart.

```json
"viz": { "view": "chart", "chart": { "kind": "line", "x": "day", "y": "total",
  "layers": [{ "query": "q-1f3a", "x": "day", "y": "n", "color": "s2" }] } }
```

#### A saved query's export

`GET /v1/workspaces/{id}/queries/{query_id}/export?fmt=` answers with a saved query's result,
run when it is asked, in the formats [`/v1/export`](#read-endpoints) writes (`csv` when `fmt` is
not given; `fmt=parquet` keeps the types). It is the URL a dashboard reads a saved query at — the
web app's **Open in dagpane** writes a dagpane manifest that does — so the dashboard is
live, the SQL is in no URL or access log, and an edit to the saved query changes what the URL
answers. Protocol `1.4`; listed in `/v1/engines`' `endpoints` only by a server that runs SQL (an
SQL or a database engine).

- **Run as saved.** Over the query's connection's table as `t` (a database connection's SQL
  names its own tables), read with the query's `flatten` and `json_path` and the connection's
  `format`. The workspace's `{{variables}}` are put into the SQL and the connection's path, as
  the web app puts them in: a key no variable sets is a `400` that names every one, never a query
  run with `{{key}}` in it.
- **The query decides.** Only `fmt` comes from the URL; `path`, `sort`, `filter` or `cols` is a
  `400`. A query with no connection, or one whose connection is gone, is a `400` that says how to
  give it one; an unknown workspace or query is a `404`.
- **As safe as `POST /v1/query`.** The same read-only guard, the same `--root` confinement and
  the same token.
- **Whole or refused.** Past 1,000,000 rows, or 512 MiB, a `413` — never the first rows, since a
  dashboard showing part of an answer would not say so. Never from the remote engine, whose peer
  caps rows without saying (`501`).
- **Never cached** (`Cache-Control: no-store`). `HEAD` checks all a `GET` checks short of running
  the query — the query, its connection, its variables, its SQL — and answers with no `ETag`: a
  dashboard that asks before each refresh learns it cannot tell, and reads the export once.

### New tables

The one way Lakeleto creates a table: a query's result kept as a table that every tool can open
by name. It never touches a table that exists. (The workspace store, which keeps workspaces,
history and cached results under `$LAKELETO_HOME`, is separate and unchanged by this.)

| Method | Path | Purpose |
|---|---|---|
| `POST` | `/v1/tables` | `{name, sql?, file?, tables[]}` → run the SQL (read-only, as `POST /v1/query`) or copy the one table, each entry of `tables[]` read as `/v1/query` reads it (`format`, `json_path`, `flatten`), and write the result as `<write-dir>/<name>.parquet`. `201` with `{name, path, rows, bytes, columns, provenance}`. |

- **Off unless `serve --write-dir` is given.** Without it both write endpoints answer `403`, and
  `GET /v1/engines` neither lists them nor carries `writes`. With it, `writes` says
  `{dir, max_rows, max_bytes}`.
- **A name is 1–3 `/`-separated parts** of letters, digits, `_` and `-`, each starting with a
  letter or digit: `marts/revenue_by_city`. Never a path: `..`, a leading `/`, a dot or an
  extension is a `400`.
- **New only.** A name that exists, as any file, is a `409`, decided atomically when the file is
  published, so two writers racing for one name cannot both win.
- **Whole or absent.** Rows are written to a hidden temporary file beside the destination and
  published only once complete; a failure leaves no table. Publishing is a hard link, so a write
  directory on a file system without them (FAT, some network mounts) is refused.
- **Never from a remote result.** A server or CLI reading through the remote engine writes no
  table (`501`, or exit 1): the peer caps the rows it returns without saying so. Write the table
  on the server that holds the data.
- **Complete or refused.** The server holds the result in memory, so a table it writes is capped
  at 1,000,000 rows and 512 MiB; a bigger result is a `413`, never a shortened table.
  `lakeleto create-table` streams to disk and has no cap.
- **Self-describing.** The Parquet footer carries `lakeleto.provenance`: the name, the SQL and the
  tables it read (or the workspace run), the row count, the time and the Lakeleto version.

### Marts

A mart is a table refreshed by versions, none of them ever replaced: `marts/revenue@latest` is
the newest version that passed its checks, and each version stays readable by its own name, so a
monthly pack can pin the one it showed. It is the [new-table](#new-tables) write, run again on a
schedule, with checks that decide what `@latest` becomes (ADR-0003, "Decided: refresh").

```bash
lakeleto create-table marts/revenue --version --write-dir ./tables \
  --table orders=./orders.parquet --sql-file revenue.sql
```

```text
tables/marts/revenue/
  .lakeleto-mart              says the directory is a mart
  v20261129T040000Z.parquet   a version, named by the UTC second it was written
  v20261130T040000Z.parquet
  promoted/000001.json        a promotion record: which version, checked against which, by what
  promoted/000002.json
  v20261130T040000Z.withdrawn a withdrawal
```

- **A version** is a new table, `<mart>/v<timestamp>`, with the version in its provenance's
  `name`. Names only increase: a version takes the later of the current second and the second
  after the newest one there, so a clock that steps back cannot hide a new version behind an old
  one. A name another writer took first is never replaced; the rows are written again under the
  next one, five times at most, then the command fails. A mart's name is one or two parts, since
  its versions take the third.
- **Promotion.** Once written, the version is checked against the version `@latest` resolves to:
  - **schema**: no column removed, and none changed in type or nullability (a column added
    passes);
  - **row-count**: no more than `--max-row-drop` percent of the rows gone (10 unless given);
  - **contract**, with `--contract FILE`: every row of the version checked against the data
    contract as `check --contract` checks a table, and no more rows breaking it than the contract
    allows. `--model`, `--allow-unenforced` and `--unique-memory` mean what they do for `check`.

  The schema and row-count gates are read from the Parquet footers and read no rows; a contract
  reads every row once, through the SQL engine, against the version alone. The first version has
  no baseline for the first two, and is promoted if its contract (when given) passes. A version
  that passes gets the next numbered record in `promoted/`; one that fails stays, unpromoted,
  and the command exits `3`. A check that can't tell (a contract's `unique` rules past
  `--unique-memory`) is an error (exit `1`), and the version stays unpromoted too; with
  `--allow-unenforced` the contract gate passes partially instead, as it does for `check`, and
  the report says the promotion was partial. A contract
  that does not read, names no such model, or has rules this checker cannot enforce without
  `--allow-unenforced`, and a refresh with no SQL engine to read the rows (`--engine local`), are
  refused before anything is written, and so is `--contract` in a build without the `contracts`
  feature (the release binaries have it from 0.6). A refresh without `--contract` checks no
  contract, whatever the one before it checked. `check`'s nulls, files and freshness gates are
  not part of promotion.
- **A promotion record** keeps what was promoted, when, by which Lakeleto, and the checks it
  passed: each gate's `gate`, `status` (`pass`, or `skipped` for a first version, with nothing
  to compare it with), `reason` and `details`, as the refresh reported them. A `contract` check
  names its contract (`id`, `version` and the `model` the version was checked as) and says
  `"partial": true` when rules were left unchecked under `--allow-unenforced`, its details saying
  which. A version promoted without `--contract` has no `contract` check, so the records tell
  the two apart. A record is never rewritten, and the mart's records are its trail:

  ```json
  {
    "record": 2,
    "version": "v20261130T040000Z",
    "baseline": "v20261129T040000Z",
    "promoted_at_ms": 1796011200000,
    "lakeleto_version": "0.6.0",
    "checks": [
      { "gate": "schema", "status": "pass", "reason": "no column removed or changed" },
      { "gate": "row-count", "status": "pass", "reason": "1200 → 1188 rows: 12 fewer (1.00%), within the 10% allowed" },
      { "gate": "contract", "status": "pass", "reason": "no violation in 1188 rows",
        "contract": { "id": "orders", "version": "1.0.0", "model": "orders" } }
    ]
  }
  ```

  The contract is named by its id and version, not its text: a contract edited without a new
  version reads the same here. Gate names and statuses are text, so a reader ignores a gate it
  does not know, and a record a later Lakeleto writes with one still reads.
- **One promotion at a time.** A record is created only if its number is free. A promotion that
  loses its number to another reads the records again, checks against the winner, and tries the
  next number, five times at most. Only a version newer than `@latest` may be promoted, so a slow
  refresh overtaken by a newer one exits `1` with its version unpromoted. Schedule one refresh of
  a mart at a time. A withdrawal takes no number: one made while a refresh's checks run leaves
  that refresh checked against the version just withdrawn, so withdraw between refreshes.
- **`<mart>@latest`** is the version named by the highest-numbered record whose version is not
  withdrawn, resolved on each read, by the CLI and by every server route (`/v1/export?path=
  ./tables/marts/revenue@latest`, in a dagpane `http` source, say). A mart with nothing promoted
  is a `404`. `@latest` on anything but a mart, or on an object-store, database or catalog URI,
  is refused. A record that cannot be read is an error: `@latest` never passes over it to an
  older version. `lakeleto flight --table rev=…@latest` is the exception: Flight resolves its
  tables once, when it starts, so it serves the version that was latest then until it is
  restarted.
- **An unpromoted version** is refused (`403` over HTTP, exit `1` on the CLI) to anyone who did
  not ask for it. On the machine that holds it, `--unpromoted` reads it, saying on stderr that it
  is not promoted: `lakeleto head --unpromoted ./tables/marts/revenue/v20261130T040000Z.parquet`.
  `--unpromoted` is refused with `--remote-url` and by `serve`, `open`, `mcp` and `flight`:
  nothing serves an unpromoted version.
- **Withdrawal.** `lakeleto create-table marts/revenue --write-dir ./tables --withdraw
  v20261130T040000Z` creates `v20261130T040000Z.withdrawn`, and `@latest` falls back to the
  version promoted before it. The version stays readable by its name, so a pack that pinned it
  still opens. Only a promoted version can be withdrawn; withdrawing one twice says so and
  changes nothing. With every promoted version withdrawn, `@latest` names nothing (`404`), and
  the next refresh is promoted as a first one, with nothing to check it against.
- **The mart's directory is not a table.** Reading `marts/revenue`, or a directory holding it
  (`marts`), is refused: a directory is read with every Parquet file under it, which would union
  every version. And no table is written inside a mart: `create-table` and `POST /v1/tables`
  refuse a name there (`409`), since a table named like a version would sort after every real
  one.
- **Under `--root`**, `<mart>@latest` is confined by `<mart>`, before its marker or records are
  read, and the version it resolves to is confined like any file: a mart outside the root, or
  reached through a symlink to outside it, is refused with the same `403` as any other path
  there.
- **Nothing is deleted.** Lakeleto keeps every version in 0.6. Whatever prunes must keep the
  version `@latest` resolves to, however old: if refreshes stop, it is what dashboards show.
- **`-o json`** prints the refresh: `mart`, `version`, `table` (as a new table's), `state`
  (`promoted` or `unpromoted`), `record`, `baseline`, `gates` (as `check -o json` writes them),
  `contract` (with `--contract`: its `id`, `version` and `model`) and `latest`.

#### A mart's versions

`GET /v1/mart?path=<a mart's directory>` lists the mart's versions, newest first: the newest
`limit` (100 unless given; one under 1 is taken as 1, and one over 1,000 as 1,000) of `total`,
and `latest`, what `@latest` resolves to
(`null` with nothing promoted, or every promoted version withdrawn; the mart is still listed). Each
version has its `path`, its `state` (`promoted`, `withdrawn`, or `unpromoted`: it failed its checks
or is still being checked), its file's `bytes` (left out for a version file that is not a
regular file: Lakeleto writes none, and a symlink's would be the size of whatever it points at,
which may be outside `--root`), the `promotion` record that promoted it (its
checks among them) and, when withdrawn, `withdrawn_at_ms` as its marker says. A refused refresh
writes no record, so an unpromoted version's listing says nothing of why: the refresh's own report
does. Every record is read, once, whatever `limit` is (where `@latest` reads only down to the
first version not withdrawn), and a version's state is told from them as `@latest` tells it; a
record that cannot be read is an error, never a version listed as unpromoted. Under `--root` the
mart is confined as any path is, and `mart` and each version's `path` are relative to the root
however the mart was asked for (`.` when the root is the mart), so a name sent back reads the same
table on a server started anywhere with that root (protocol `1.12`; before, they were the path
asked for). Without `--root` they are the path asked for. It reads no row, so it takes none of the four places a query
takes. In `GET /v1/list`, a mart's directory has `format: "mart"`. Protocol `1.6`.

The web app opens a mart from its file list on these versions: what `@latest` is, each version's
state and checks (the newest 100, and up to 1,000 when asked for more), **Open** for `@latest` or
a version (an unpromoted one is served by no one), and
**Diff** for a promoted version against the version it was checked against, the form filled and
nothing compared until **Compare** is pressed. **Open in dagpane** downloads a dagpane manifest
that reads `/v1/export?fmt=parquet&path=<mart>@latest`, so the dashboard follows each promoted
refresh. Its source is held to `/v1/engines`' `limits.max_export_rows` when the server refuses
a larger export: one at protocol 1.14 or later whose read engine is its own (`engine.remote` is
false). From any other, to one row under it: an export from a server before 1.14, or read
through another server (whose protocol this one does not state), stops at that many rows without
saying so, and dagpane refuses one that may have been cut. A server whose `/v1/engines` does not
say that number gets no manifest, nor one that cuts at a single row, since no bound could be
right; when the answer the page connected with stated no number, the server is asked again first,
since one reading through another states none while its far server does not answer. It is offered
only while `@latest` names a version, and reads nothing else to write the file. The file names the server's address and the mart's path as `/v1/mart` gives it: under
`--root`, relative to the root, so the file reads the mart from a server started anywhere with
that root; without one, the path the tab was opened by. It holds no token. The tab writes
nothing: a version is withdrawn with `lakeleto create-table <mart> --withdraw <version>`.

#### A mart's version on an export

An export of a mart's version, by `@latest` or by name, says which version it is, as an
[RFC 8941](https://www.rfc-editor.org/rfc/rfc8941) dictionary beside
[`lakeleto-provenance`](#provenance-on-an-export):

```text
lakeleto-mart: version="v20261130T040000Z", state="promoted"
```

`state` is `promoted`, or `withdrawn` for a version read by its name after it was withdrawn.
Members may be added; a client ignores members it does not know, and must not require the
header (protocol `1.5`).

#### Following a mart: HEAD and ETag

A dashboard that reads `<mart>@latest` asks before each refresh whether it moved, and reads the
rows only when it did. Two things answer it (protocol `1.7`):

- **`HEAD /v1/export`** answers with the headers the `GET` with the same query sends, and refuses
  what it refuses: a missing `path`, a path out of `--root`, a version not promoted, nothing to
  resolve, a local table not there. It reads no row, takes none of the four query places and
  sends no OpenLineage run, and it says no `Content-Length`, which it cannot know. What only
  reading finds, it does not: an export too large, a filter on a column the table lacks, a table
  missing from a store, a catalog or a database; the `GET` refuses those. It still reads a
  Parquet footer for `lakeleto-provenance` and lists a mart's directory for the `ETag`, outside
  the four places, as every route resolves its path before taking one.
- **An `ETag`** on the export of a mart's version, by `@latest` or by name, on the `GET` and the
  `HEAD` alike. It is weak (`W/"…"`), since a later Lakeleto may encode the same rows in other
  bytes, and it changes when what the URL reads does: a new version promoted, one withdrawn, a
  version's file put back by hand. It also counts the mart's promotions and withdrawals, so it
  never comes back to a value it had: a client that kept the `ETag` it saw before reading the
  rows, as dagpane does, is not told "unchanged" when `@latest` falls back to a version it named
  before. A client compares it whole and reads nothing into its parts. Any other export has no
  `ETag`, so a client reads it again each time.

dagpane's `http` source asks a `HEAD` before each refresh and reads the export only when the
`ETag` moved: a dashboard of `<mart>@latest` costs a `HEAD` per refresh while the mart stands
still, and one read per promotion.

### Check reports as a table

`create-table --check-report` writes the reports `lakeleto check -o json` prints as a table: a
row for each gate of each report. Kept as a [mart](#marts), it is the data-quality history of
the tables checked, which a dashboard reads as it reads any mart:

```bash
lakeleto create-table dq/checks --version --write-dir ./tables --check-report reports/*.json
```

| Column | Type | What it holds |
|---|---|---|
| `checked_at` | timestamp (ms, UTC) | when the check measured the table |
| `table_name` | text | the table checked, as the report names it (never a database password) |
| `table_format` | text | its format, as the report names it |
| `engine` | text | the engine that counted its rows |
| `check_status` | text | how the whole check ended: `pass`, `skipped`, `unknown` or `fail` |
| `gate` | text | `schema`, `row-count`, `nulls`, `files`, `freshness` or `contract` |
| `gate_status` | text | how this gate ended, in the same words |
| `partial` | boolean | whether the gate judged only the rules it could (`--allow-unenforced`) |
| `reason` | text | the gate's line saying why |
| `details` | text, or null | a line for each thing the gate found; the contract gate's are its rules' counts |
| `row_count` | integer | the rows the check counted |
| `baseline_row_count` | integer, or null | the rows the baseline held, for a check that had one |
| `baseline_at` | timestamp, or null | when that baseline was taken |
| `updated_at` | timestamp, or null | when the table last changed, when its reader can tell |

- **The reports are the record.** A version is made from every report given, in the order the
  checks ran, whatever order they are named in. Keep the reports (they are small, and hold no
  value the checked table holds) and make each version from all of them: one made from fewer
  rows than `@latest` fails its row-count check and is not promoted, so a report left out does
  not quietly drop out of the history.
- **The columns never change.** They are the same whatever the reports hold, nullability
  included, so every version has the columns of the one before it. A column a later Lakeleto
  adds still promotes.
- **Reports only.** A baseline (which `check --update` writes), a JUnit report, an empty file, a
  report of a version this Lakeleto does not read (`version` 1 today) and one with no gates are
  each refused by name before anything is written. So is the same check given twice: the same
  table at the same millisecond.
- **In place of the query.** `--check-report` takes one or more files, and takes the place of
  `--sql`, `--sql-file`, `--table` and `--file`; it is not given with `--withdraw`. The rest of
  `create-table` is unchanged: with `--version` a mart and its checks, `--contract` included;
  without, a plain new table.
- **A file the size of no report** (64 MiB) is refused before it is read, so a glob that also
  matches something large costs nothing to refuse.
- **Where it came from.** The provenance names each report by its path, as it names the tables
  a query read: `"from": {"kind": "query", "tables": [{"name": "check_report", "path":
  "reports/…json"}, …]}`.
- **A check that could not run has no row.** It prints no report and exits 1 (the table missing,
  a baseline that does not read), so its night leaves a gap in the history, and the pipeline's
  own exit is what says so. Keep only a report that was printed.

A nightly step that keeps the report of every check that ran, a failure included, and remakes
the history from all of them:

```bash
report="reports/orders-$(date -u +%Y%m%dT%H%M%SZ).json"
lakeleto check ./tables/orders.parquet --baseline orders.baseline.json --update -o json \
  > "$report.tmp"
checked=$?
# A check that could not run printed no report: keep only one that did.
if [ -s "$report.tmp" ]; then mv "$report.tmp" "$report"; else rm -f "$report.tmp"; fi
lakeleto create-table dq/checks --version --write-dir ./tables --check-report reports/*.json
exit "$checked"
```

- **Not under `set -e`.** A check that fails exits 3, and `set -e` would end the step there,
  before its report, the one most worth keeping, is kept and recorded. The step keeps the check's
  exit as its own instead.
- **The first night needs a report.** Until one report is kept, `reports/*.json` matches nothing,
  the shell passes the pattern as it is, and `create-table` refuses it as a file it cannot read.
