<img src="docs/images/lakeleto-logo.svg" alt="" width="72">

# Lakeleto

**Lakeleto — the Postman of lakehouse tables.** Point it at a `.parquet`, `.csv`, or `.tsv` and
see the schema, a clean row preview, and per-column profiles **near-instantly** — no signup, no
upload, no server, offline. A single static binary that runs on your laptop or inside a
locked-down CI runner. (`.tsv` is read tab-delimited; `--format tsv` forces it for any name.)

[![License: Apache-2.0](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](LICENSE)
[![Release](https://img.shields.io/github/v/release/lucheeseng827/lakeleto?sort=semver)](https://github.com/lucheeseng827/lakeleto/releases)
[![crates.io](https://img.shields.io/crates/v/lakeleto)](https://crates.io/crates/lakeleto)
[![Docker pulls](https://img.shields.io/docker/pulls/mancube/lakeleto)](https://hub.docker.com/r/mancube/lakeleto)
[![Image size](https://img.shields.io/docker/image-size/mancube/lakeleto?sort=semver&label=image)](https://hub.docker.com/r/mancube/lakeleto)
[![Platforms](https://img.shields.io/badge/platform-linux%20%7C%20macOS%20%7C%20windows-informational)](https://github.com/lucheeseng827/lakeleto/releases)

**Status: released.** The current release is **0.7.3** (2026-12-24). Each tagged release
publishes:
- signed binaries for Linux (musl, `x86_64` and `aarch64`), macOS (`x86_64` and `aarch64`) and
  Windows (`x86_64`), a macOS `.dmg` and a Windows `.msi`, with `SHA256SUMS` and an SBOM, on the
  [GitHub release](https://github.com/lucheeseng827/lakeleto/releases);
- a multi-arch image (`linux/amd64`, `linux/arm64`), `mancube/lakeleto`;
- the `lakeleto` crate on crates.io;
- a Homebrew formula (`brew install lucheeseng827/lakeleto/lakeleto`).

It ships the lean, pure-Rust **local reader** engine (Parquet, CSV/TSV, JSON, Arrow IPC, plain-text
tables such as the UCI repository's `.data` files, and Weka ARFF; tables inside ZIP downloads with
`--features zip`, spreadsheets with `--features excel`, XML documents with `--features xml`) behind a
single [`Engine`](src/engine/mod.rs) trait, with `schema` / `head` / `profile` / `info`
commands, table/JSON/NDJSON/CSV output, a virtualized-grid SPA (`--features serve`), an
opt-in DataFusion **SQL** engine (`--features sql`, read-only), a self-contained **Iceberg**
reader (`--features iceberg`), **BYO-credential `s3://`/`gs://`/`az://` reads**
(`--features object-store`), and the **Lakeleto Cloud** engine seam (`--features
remote`).

## See it in action

`lakeleto serve` opens the workspace in a browser: a virtualized grid over the file, its schema
and column profiles with each column's distribution, and a SQL tab that charts its answer, with
saved sources, saved queries, variables and a run history. A mart opens on its versions. The UI
is embedded in the binary, so it works offline. The profile, the charts and the mart are of a
0.6.0 build from before its version bump, whose header still reads 0.5.0, reading 6,000 sample
orders; the rest are of 0.4.0 reading a folder of Parquet, CSV and TSV files.

| Grid — virtualized, with per-column filters and sorting done by the server | Schema — every column's type and nullability | Profile — nulls, distinct values, min and max, and each column's distribution |
|---|---|---|
| [![Lakeleto grid view](docs/screenshots/lakeleto-grid.webp)](docs/screenshots/lakeleto-grid.webp) | [![Lakeleto schema view](docs/screenshots/lakeleto-schema.webp)](docs/screenshots/lakeleto-schema.webp) | [![Lakeleto profile view](docs/screenshots/lakeleto-profile.webp)](docs/screenshots/lakeleto-profile.webp) |

| Chart — a SQL result as a bar, line, area, scatter, donut or histogram, kept with its query | Chart over time — a line of a result's dates, in their order | Mart — a table refreshed by versions; `@latest` is the newest that passed its checks |
|---|---|---|
| [![Lakeleto chart of a SQL result](docs/screenshots/lakeleto-chart.webp)](docs/screenshots/lakeleto-chart.webp) | [![Lakeleto line chart over weeks](docs/screenshots/lakeleto-chart-line.webp)](docs/screenshots/lakeleto-chart-line.webp) | [![Lakeleto mart versions](docs/screenshots/lakeleto-mart.webp)](docs/screenshots/lakeleto-mart.webp) |

| SQL — read-only DataFusion over the tab's source, registered as `t` | Workbench — a saved query filed in a folder, a variable, and the run history | Run across — one query against several connections at once |
|---|---|---|
| [![Lakeleto SQL tab](docs/screenshots/lakeleto-sql.webp)](docs/screenshots/lakeleto-sql.webp) | [![Lakeleto workbench with saved query and history](docs/screenshots/lakeleto-workbench.webp)](docs/screenshots/lakeleto-workbench.webp) | [![Lakeleto run across connections](docs/screenshots/lakeleto-run-across.webp)](docs/screenshots/lakeleto-run-across.webp) |

| Row detail — one row as fields, copied as JSON, `WHERE` or `INSERT` | Command palette — files, connections, saved queries and tabs by name | Dark theme |
|---|---|---|
| [![Lakeleto row detail](docs/screenshots/lakeleto-row-detail.webp)](docs/screenshots/lakeleto-row-detail.webp) | [![Lakeleto command palette](docs/screenshots/lakeleto-palette.webp)](docs/screenshots/lakeleto-palette.webp) | [![Lakeleto SQL tab in the dark theme](docs/screenshots/lakeleto-sql-dark.webp)](docs/screenshots/lakeleto-sql-dark.webp) |

## Why it exists

No Rust tool owns "the Postman of lakehouse tables." The engine is a **commodity** —
DuckDB, Polars, DataFusion all read Parquet/CSV/Iceberg — so the value is entirely in the
**UX and packaging**: instant, offline, no-account inspection of columnar data sitting on
your disk (or, later, your cloud bucket with your own credentials).

## Architecture

Two load-bearing seams, both traits: [`Engine`](src/engine/mod.rs) carries **reads**, and
[`WorkspaceStore`](src/workspace.rs) carries the **workbench** (connections, saved queries,
run history + cached results). Everything above a seam binds only to the trait, so every
backend below it is swappable — including a hosted cloud one.

A third trait, [`Catalog`](src/catalog/mod.rs), says what a table's name refers to and what lives
under it. Its one implementation so far, `PathCatalog`, is Lakeleto's format detection and
directory browsing, for names that are paths, object-store URIs or database URIs.

[![Lakeleto system context](docs/images/architecture-system-context.png)](docs/images/architecture-system-context.png)

<sub>Redrawn from the Mermaid source below, organised around the two seams. The drawing
merges the CLI and SPA into one clients node, merges the read and workspace route groups
into the one server that hosts them, and collapses each trait's implementations into a
single node per seam. Source:
[`docs/images/architecture-system-context.html`](docs/images/architecture-system-context.html).
The same topology as Mermaid, for diffing and for editing the drawing from:</sub>

```mermaid
flowchart LR
    subgraph clients [Clients]
        CLI[lakeleto CLI]
        SPA["embedded SPA<br/>(multi-tab workspace UI)"]
    end
    subgraph server ["lakeleto serve (--features serve, axum)"]
        API["/v1/* read endpoints"]
        WSAPI["/v1/workspaces/* data plane"]
        GUARD["--root confinement<br/>(confine_entry / confine_members)"]
    end
    subgraph engines ["trait Engine (reads)"]
        LOCAL["LocalReaderEngine<br/>Parquet · CSV/TSV · JSON · Arrow IPC (default)"]
        SQL["DataFusionEngine<br/>(--features sql, read-only)"]
        REMOTE["RemoteEngine → Lakeleto Cloud<br/>(--features remote)"]
    end
    subgraph stores ["trait WorkspaceStore (workbench)"]
        LS["LocalStore<br/>JSON docs + Parquet result cache"]
        CS["RemoteStore → Lakeleto Cloud<br/>(--features remote), same contract"]
    end
    DATA[("Parquet / CSV / Iceberg<br/>local disk or s3://gs://az://")]
    HOME[("~/.lakeleto/workspaces/&lt;id&gt;/<br/>workspace.json · history.jsonl · results/*.parquet")]

    CLI --> API
    SPA --> API
    SPA --> WSAPI
    API --> GUARD --> LOCAL
    GUARD --> SQL
    GUARD -.-> REMOTE
    WSAPI --> GUARD
    WSAPI --> LS
    WSAPI -.-> CS
    LOCAL --> DATA
    SQL --> DATA
    LS --> HOME
```

The workspace **run** flow — how a query becomes a history entry with a re-openable cached
result (failures are recorded too):

```mermaid
sequenceDiagram
    participant UI as SPA tab (SQL)
    participant S as lakeleto serve
    participant G as --root guard
    participant E as Engine (sql | local)
    participant W as WorkspaceStore

    UI->>S: POST /v1/workspaces/id/runs (sql, path, preview)
    S->>G: confine_entry / confine_members(path)
    alt outside --root
        G-->>UI: 403 (nothing recorded)
    else confined
        S->>E: query(sql, t=path) or preview(path, cap)
        alt engine ok
            E-->>S: RowBatch
            S->>W: append_run(ok, rows) writes results/run-id.parquet
            S-->>UI: run + preview rows
            UI->>S: GET /v1/workspaces/id/runs/run_id (windowed by offset, limit)
            S->>W: run_result(...) windowed read of the cached Parquet
            W-->>UI: rows (no re-scan)
        else engine error
            S->>W: append_run(error)
            S-->>UI: 4xx/5xx error
        end
    end
```

## Install

**Windows and macOS: download the installer.** Double-click it, and Lakeleto lands in the Start Menu / Applications like any other app — no terminal, nothing to configure.

| | Download | What you get |
|---|---|---|
| **Windows** | `lakeleto-<version>-x64.msi` | Installs for your user (no admin prompt), adds a **Lakeleto** Start Menu entry, and puts the `lakeleto` CLI on your PATH |
| **macOS** | `Lakeleto-<version>.dmg` | Universal (Intel + Apple Silicon). Drag to **Applications** |

Clicking the Start Menu / Applications entry starts the local viewer and opens your browser at it. Lakeleto then lives in the **system tray / menu bar** — that is where **Quit** is. Clicking it a second time just reopens the tab rather than starting a second copy. Everything runs on your own machine; nothing is uploaded.

> The installed app asks the OS for a free port rather than taking `8080`, so the address bar shows something like `http://127.0.0.1:53863/` and the number differs between runs. That is deliberate: `8080` is one of the most contended ports on a working machine, and an app that insists on it is an app that regularly cannot start. Don't bookmark the URL — use the tray icon. (`lakeleto serve` is unchanged and still defaults to `8080`, because there you chose it.)

The rest of the channels are unchanged, and remain the right answer for servers, CI and scripting. Prebuilt binaries ship on every [release](https://github.com/lucheeseng827/lakeleto/releases) for **Linux** (x86_64/aarch64, static musl), **macOS** (Intel/Apple Silicon), and **Windows** (x86_64). Every artifact — installers included — carries a cosign signature (`.sig`/`.pem`), a SHA256, and SLSA build provenance.

```bash
# cargo-binstall — fetches the right prebuilt binary for your platform (no compile)
cargo binstall lakeleto

# Homebrew (macOS + Linux)
brew install lucheeseng827/lakeleto/lakeleto   # or: brew tap lucheeseng827/lakeleto && brew install lakeleto

# Docker (linux/amd64 + linux/arm64, distroless)
docker run --rm -p 8080:8080 -v "$PWD:/data:ro" mancube/lakeleto serve --addr 0.0.0.0:8080 --root /data

# from source
cargo install lakeleto --features serve,sql,iceberg,object-store,catalog,mcp
```

**Windows:** `cargo binstall lakeleto` pulls the `x86_64-pc-windows-msvc` zip automatically. Or download `lakeleto-x86_64-pc-windows-msvc.zip` from the release, unzip, and run `lakeleto.exe` — a single static executable, no install step.

## Running it — step by step (no terminal experience needed)

Everything runs on your own machine; your data is never uploaded.

### Windows

1. Download **`lakeleto-<version>-x64.msi`** from the [latest release](https://github.com/lucheeseng827/lakeleto/releases/latest).
2. **Double-click it.** It installs for your user only, so there is no admin prompt.
3. Open **Lakeleto** from the Start Menu. Your browser opens with the viewer; point it at a file or a folder.
4. **To quit:** right-click the Lakeleto icon in the system tray (bottom-right, possibly under the `^` arrow) → **Quit Lakeleto**. Closing the browser tab leaves it running so you can come back to it.

> **First run:** if the release is not yet signed with an Authenticode certificate, SmartScreen warns "Windows protected your PC / unknown publisher" — click **More info → Run anyway**. Every artifact is cosign-signed and ships a `.sha256` you can verify.

### macOS

1. Download **`Lakeleto-<version>.dmg`** — one universal download; you do not need to know whether your Mac is Intel or Apple Silicon.
2. Open it and **drag Lakeleto to Applications**.
3. Launch it from Applications (or Spotlight). Your browser opens with the viewer.
4. **To quit:** click the Lakeleto icon in the menu bar (top-right) → **Quit Lakeleto**. It has no Dock icon by design — it is a menu-bar app.

> **First run:** if the release is not yet notarized, macOS says "cannot be opened because the developer cannot be verified" — right-click **Lakeleto.app** in Finder → **Open** once, which offers an Open button the plain double-click does not.

### Prefer the terminal?

**The CLI is installed too**, with the same feature set as the release tarballs — SQL, Iceberg, Delta, `s3://`/`gs://`/`az://`, and the SQLite/Postgres/MySQL connectors.

| | Where it lands | On your PATH? |
|---|---|---|
| **Windows** | `%LOCALAPPDATA%\Lakeleto\lakeleto.exe` | **Yes** — the `.msi` adds the install folder to your user PATH. Open a *new* terminal; one already running won't have picked it up. |
| **macOS** | `Lakeleto.app/Contents/MacOS/lakeleto` | **Not by default.** Use the tray menu's **Install command line tool…**, which links it into `/usr/local/bin` — that one is in `/etc/paths`, so a new shell finds it with nothing to edit. If that directory is not writable it falls back to `~/.local/bin`, which is *not* on the default macOS `PATH`: the dialog then gives you the `export PATH` line to add to your shell profile, and until you do, `lakeleto` stays `command not found`. |

Both platforms also have **Copy CLI path** in the tray menu, which puts the full path on your clipboard — the installed app is otherwise silent about the CLI existing at all.

`brew install lucheeseng827/lakeleto/lakeleto` still installs the CLI on its own, and remains the tidiest route on macOS if you only want the terminal half. **Install command line tool…** only ever claims `/usr/local/bin/lakeleto` when nothing is using it. A real file stays; so does a **symlink that still resolves** — which is the form `brew` actually writes, a link into `../Cellar`. Either way that install keeps working and you're told to remove it first. The one thing it does take over is a symlink pointing at nothing, left behind by a `Lakeleto.app` you moved or deleted.

> **One caveat if you run both at once.** The tray app and a terminal `lakeleto serve` are separate processes on different ports, but they share the workspace store under `$LAKELETO_HOME`. Its write locks are in-process, so they don't coordinate across processes. What that costs you: a workspace file is written to a temporary file and renamed over the old one, so a reader never sees a half-written one — but two simultaneous *edits* can still lose one, and a `save` racing a `delete` can leave the workspace either gone or back from the dead. Run history is appended in `O_APPEND` mode, which keeps each process writing at the end but does not guarantee that two processes' records stay whole and separate. Read commands (`schema`, `head`, `profile`, `query`) are unaffected.

```bash
lakeleto open ~/Downloads/yourfile.parquet      # browser opens automatically
lakeleto serve --root ~/Documents/data          # or browse a folder at http://127.0.0.1:8080
```

### Linux

```bash
tar xzf lakeleto-x86_64-unknown-linux-musl.tar.gz    # -> ./lakeleto
./lakeleto open yourfile.parquet                     # opens your browser
./lakeleto serve --root ~/data                        # or browse a folder at http://127.0.0.1:8080
```

### Once it's open in the browser

> **New here?** The [**usage guide**](docs/GUIDE.md) walks through real workflows —
> viewing daily data, batch-querying many files at once (*Run across*), and reading
> your S3/GCS/Azure data locally — with copy-paste examples.

Point at a file or a folder and you get, with no setup:

- **Grid** — scroll the rows, all of them: the grid reads them from the server a window at a time as you scroll; type in a column's **filter** box (substring by default, or prefix `>` `<` `>=` `<=` `=` `!=` for comparisons); click a header to **sort**, or drag its right edge to **resize** the column (double-click the edge to fit it); click a cell to copy it; click a row's number for full **Row detail**.
- **Schema** — every column, its type, nullability, and the exact row count.
- **Profile** — per-column null %, distinct count, min/max, sample values, and each column's
  distribution: a histogram for numbers, dates and times, the most frequent values for the rest.
- **SQL** — run read-only `SELECT …` over the table (the current file is the table `t`), and
  press **Chart** to see the answer as a bar, line, area, scatter, donut or histogram. **Save query** keeps
  the chart with it.
- **Marts** — a table kept by `lakeleto create-table <mart> --version` opens on its versions:
  which one `@latest` is, which failed its checks or was withdrawn, and the checks each passed.
- **Export / Download view** — save the current (filtered/sorted) view as CSV, JSON, or Parquet.

Stop it from the tray / menu-bar icon (**Quit Lakeleto**) if you installed it, or with **Ctrl + C** in the terminal if you started it there.

## Command-line reference

For scripting and pipelines, every view is also a one-shot command (no server, prints to stdout):

```bash
# (paths below are relative to this module dir: .)
# schema — columns, types, nullability (+ exact row count for Parquet, from the footer)
cargo run --bin lakeleto -- schema  examples/people.csv

# preview the first N rows
cargo run --bin lakeleto -- head    examples/people.csv -n 5

# per-column profile: null %, distinct, min/max, samples (bounded scan)
cargo run --bin lakeleto -- profile examples/people.csv

# --fast: near-instant profile from the Parquet footer statistics — no row scan, so
# nulls / min / max are exact over the WHOLE file (distinct + samples aren't computed)
cargo run --bin lakeleto -- profile --fast data.parquet

# point it at a DIRECTORY of .parquet files (a `foo.parquet/part-*` split or Hive-partitioned
# subdirs) to read them as one table — columns are unioned across files, sidecars ignored, and
# Hive `key=value` dir names (e.g. year=2024/month=03) become extra columns
cargo run --bin lakeleto -- schema dataset.parquet/

# quick info + which engines this binary has
cargo run --bin lakeleto -- info    examples/people.csv
cargo run --bin lakeleto -- engines

# pipe-friendly output
cargo run --bin lakeleto -- head examples/people.csv -o json
cargo run --bin lakeleto -- info examples/people.csv -o json

# diff — what changed between two tables, of any formats: columns added, removed or retyped,
# row counts, each shared column's nulls / min / max (every row, with SQL; `--fast` from Parquet
# footers). `-o markdown` for a pull request; `--fail-on` exits 3 on the kinds it names
cargo run --bin lakeleto -- diff examples/sample-data/orders.csv examples/sample-data/orders.parquet
cargo run --bin lakeleto -- diff before.parquet after.parquet --fail-on removed-column,type-change
```

SQL is an **opt-in** upgrade (heavy DataFusion build stays out of the default binary):

```bash
cargo run --features sql --bin lakeleto -- \
  query "SELECT city, count(*) n, avg(score) avg_score FROM t GROUP BY city ORDER BY n DESC" \
  --file examples/people.csv

# with SQL, diff also compares the rows, matched by a key: added, removed, changed, and where
cargo run --features sql --bin lakeleto -- \
  diff before.parquet after.parquet --key order_id

# check — a gate for CI: a table against the baseline it was, exit 3 on a column removed or
# retyped, rows dropped past --max-row-drop, a share of nulls risen past --max-null-rise, files
# jumped past --max-file-jump, or (with --max-age) a table that has not changed for too long.
# The first run writes the baseline with --update; -o junit for a CI system's test view
cargo run --features sql --bin lakeleto -- \
  check warehouse/orders --baseline checks/orders.json --update
cargo run --features sql --bin lakeleto -- \
  check warehouse/orders --baseline checks/orders.json --max-age 24h
```

## The backend + UI: `lakeleto serve` / `lakeleto open`

`lakeleto serve` exposes every `Engine` operation over HTTP **and** serves an embedded
single-page UI (bundled into the binary via `rust-embed`, so it works air-gapped). This is
the contract the localhost SPA calls **and** the same one the `RemoteEngine` (Lakeleto
Cloud) client speaks, so the endpoint surface is fixed before either is built. Opt-in behind
`--features serve` (add `sql` for `POST /v1/query`):

```bash
# start the server + UI at http://127.0.0.1:8080
cargo run --features serve,sql --bin lakeleto -- serve

# …or open a file straight in the UI (starts the server, launches a browser tab)
cargo run --features serve,sql --bin lakeleto -- open examples/people.csv
```

The UI (`frontend/`, React and TypeScript built by Vite into `frontend/dist/`, which the binary
embeds) is a **virtualized data grid** with a file browser, click-to-sort, per-column filters,
row numbers, click-to-copy cells, and export, plus Schema / Profile / SQL tabs. The grid draws
only the rows in view, over a scroll area sized to the table, and reads them from `/v1/rows` 200
at a time as it scrolls, sorted and filtered by the server, keeping 8,000 at most. So it scrolls
from the first row of a two-million-row Parquet file to its last. A CSV, TSV or JSON file has no
row count until its last window is read, so its scrollbar grows as you scroll. Non-API routes
fall back to the SPA; `/v1/*` misses return `404` JSON.

The multi-tab workbench: saved queries, per-tab variables, run history, and multiple
connections — every query cached to a re-openable result.

The screenshots are under [See it in action](#see-it-in-action). They are regenerated when the
UI changes — a screenshot showing an older layout (or, as these once did, an older product name)
is a documentation bug, not a cosmetic one.

| Method | Path | Purpose |
|--------|------|---------|
| `GET`  | `/healthz` | liveness |
| `GET`  | `/v1/engines` | protocol version, every engine's capabilities, limits, endpoint list |
| `GET`  | `/v1/schema?path=&format=` | columns, types, nullability, row count |
| `GET`  | `/v1/info?path=&format=` | format, engine, size, rows, columns |
| `GET`  | `/v1/preview?path=&limit=&format=` | first N rows as `{ columns, rows }` (or Arrow — see below) |
| `GET`  | `/v1/profile?path=&scan=&format=&distributions=` | per-column null %, distinct, min/max and distributions (`scan=0` = footer-stats fast path for Parquet; `distributions=false` leaves them out) |
| `GET`  | `/v1/rows?path=&offset=&limit=&sort=&desc=&filter=col:op:value&cols=a,b` | grid window (filter → sort → page → project; or Arrow — see below) |
| `GET`  | `/v1/stats?path=&filter=col:op:value` | column profile over the **filtered** view |
| `GET`  | `/v1/export?path=&fmt=csv\|tsv\|json\|ndjson\|parquet&sort=&filter=&cols=` | current view as a download |
| `GET`  | `/v1/list?dir=` | file browser: subdirs + readable data files |
| `POST` | `/v1/query` | `{ sql, file?, tables[] }` → `{ columns, rows }` (or Arrow — see below; needs `sql`) |
| `POST` | `/v1/mcp` | the [MCP tools](#let-an-ai-agent-read-your-tables-lakeleto-mcp) on MCP's streamable HTTP transport (needs `mcp`) |

These are the routes the grid and an agent use most. [CONFIG.md](docs/CONFIG.md#serve-httpjson-endpoints)
lists every one, among them `GET /v1/files`, `GET /v1/lineage`, `GET /v1/diff`, `GET /v1/drift` and
the mart and workspace routes.

Every response names the contract it speaks in an `X-Lakeleto-Protocol` header (`1.17` today), as
`/v1/engines` does in its `protocol` field. A minor version only adds; a change that would break a
client would be served under `/v2`. See [CONFIG.md](docs/CONFIG.md#the-protocol-version-and-v1engines).

**Rows as Arrow.** The three row-returning endpoints (`/v1/preview`, `/v1/rows`,
`POST /v1/query`) answer JSON unless the request's `Accept` names the exact token
`application/vnd.apache.arrow.stream`, in which case the body is an uncompressed **Arrow IPC
stream** of the same rows, and the counts the JSON body carries inline travel as `X-Lakeleto-*`
response headers instead. Which counts depends on the endpoint, because the JSON bodies differ:
`/v1/rows` sends `X-Lakeleto-Offset`, `-Num-Rows`, `-Matched-Rows`, `-Total-Known`,
`-Scanned-Rows` and `-Bounded`; `/v1/preview` and `POST /v1/query` send only
`X-Lakeleto-Capped`.

```console
$ curl -H 'Accept: application/vnd.apache.arrow.stream' \
    'http://127.0.0.1:8080/v1/preview?path=data.parquet&limit=1000' > rows.arrows
```

JSON stays the default *and* the answer to every other `Accept` — including the `*/*` a browser
sends — so nothing that exists today changes, and no request is ever refused with a `406`. Arrow
is the only encoding that returns a result's real Arrow types (an `Int64` past 2⁵³, a decimal, a
timestamp) and a zero-row window's columns, which is why it — not JSON — is what one Lakeleto
reads from another.

**What `--remote-url` actually does.** The `remote` engine (`--features remote`) is a client for
this same `/v1/*` contract, pointed at **whatever speaks it** — a `lakeleto serve` you run (a
workstation, a jump box, a machine that can see a lake your laptop cannot), or a hosted plane
that serves part of it. It calls `GET /v1/schema`, `GET /v1/profile` (JSON),
`GET /v1/preview` + `POST /v1/query` (Arrow, the query streamed a batch at a time), and for the
grid `GET /v1/rows` (a window: its filters, sort, page and columns), `GET /v1/stats` (a filtered
column's statistics) and, from a server at protocol 1.9 or later, `GET /v1/files` (a table's
files, bytes and last change). An export through it is the far server's own `GET /v1/export`,
handed on whole (or refused, never cut) with its `ETag` and mart labels, since no window holds a
whole table.

A server need not serve all of it, and need not read files: **the server resolves its own
refs**. With `--remote-url` set, Lakeleto does not resolve the path on your machine — it
forwards the string as you typed it and lets the server decide what it names, which is how a ref
only that server understands works at all:

```bash
lakeleto head "some://ref/only/the/server/knows" --remote-url https://the-server
```

`--format` is the one thing you can still assert; without it the server infers the format the
same way it would for its own paths. A route the server does not serve answers `404`/`501`, and
a limit it imposes but this contract does not name (how many tables one query may register, say)
answers `4xx` — both carrying the server's own message.

Filter ops: `eq ne lt le gt ge contains notcontains startswith endswith in isnull notnull` (or
`= != < <= > >= ~ !~ ^ $`); `in` takes a comma-separated list (`status:in:new,open`). With the
`sql` feature, a sorted or filtered window is **pushed into DataFusion** (`WHERE` / external
`ORDER BY` / `LIMIT`/`OFFSET` + exact `count(*)`) and is exact over the whole table; an Iceberg or
Delta table or a Parquet directory is read a data file at a time, and a sort or an aggregate
spills to disk past `--sql-memory`. A database table's
window is pushed into the database's own SQL. Without `sql`, the local reader sorts/filters with
Arrow kernels over a bounded working set (`scan_cap`, default 200k rows); the response's
`bounded` flag then marks a partial view for a very large file.

```bash
curl 'localhost:8080/v1/schema?path=examples/people.csv'
curl 'localhost:8080/v1/profile?path=examples/people.csv'
curl -sX POST localhost:8080/v1/query -H 'content-type: application/json' \
  -d '{"sql":"SELECT city, count(*) n FROM t GROUP BY city","file":"examples/people.csv"}'
```

Errors return `{ "error": ... }` with a mapped status (`400` bad request/format, `404` not
found, `501` when a needed feature — e.g. `sql` — wasn't compiled in).

**Bearer auth (before you expose it).** `--token <TOKEN>` (or `LAKELETO_TOKEN`) gates every
`/v1/*` route behind `Authorization: Bearer <TOKEN>` (or a `?token=` query param on a loopback
bind, for a link made by hand); `/healthz` and the SPA stay open so the page can load. The token is
constant-time compared. `lakeleto open`/`lakeleto serve` print/launch the URL with the token in its
`#fragment`, which a browser never sends, and the SPA sends it in the header on every request,
downloads included. Binding to a non-loopback address without a token prints a warning.

> **Prefer the header.** The `?token=` query param is a convenience for the loopback browser
> flow — but a token in a URL can leak through browser history, shell history, and proxy/access
> logs. Use the `Authorization` header for scripts and anything non-local; treat `?token=` as
> loopback-only.

```bash
# generate a token, keep it in a variable, and run the server in the background:
TOKEN="$(openssl rand -hex 16)"
lakeleto serve --token "$TOKEN" &          # serves on http://127.0.0.1:8080/
curl -H "Authorization: Bearer $TOKEN" 'localhost:8080/v1/schema?path=examples/people.csv'
```

## Sits next to your cloud data: `s3://` / `gs://` / `az://` (BYO credentials)

Point Lakeleto at a table in an object store and it reads it **with your own credentials and
zero hosted compute** — nothing is uploaded, no Lakeleto server is involved, the bytes go
straight from your bucket to your machine. Opt-in behind `--features object-store`:

```bash
# credentials come from the environment, exactly as the cloud SDKs expect them:
export AWS_ACCESS_KEY_ID=…  AWS_SECRET_ACCESS_KEY=…  AWS_REGION=us-east-1
cargo run --features object-store --bin lakeleto -- schema s3://my-bucket/events.parquet
cargo run --features object-store --bin lakeleto -- head   gs://my-bucket/events.parquet -n 20

# browse a bucket prefix in the UI, same grid as local disk:
cargo run --features serve,object-store --bin lakeleto -- serve
curl 'localhost:8080/v1/list?dir=s3://my-bucket/warehouse/'
```

Recognised schemes: `s3://` (`s3a://`), `gs://` (`gcs://`), `az://` (`azure://`/`abfs[s]://`/
`adl://`). Credentials are read from the environment and nowhere else (`AWS_ACCESS_KEY_ID` /
`AWS_SECRET_ACCESS_KEY` / `AWS_REGION` / `AWS_ENDPOINT` / `AWS_SESSION_TOKEN`,
`GOOGLE_APPLICATION_CREDENTIALS` / `GOOGLE_SERVICE_ACCOUNT`, `AZURE_STORAGE_ACCOUNT_NAME` /
`AZURE_STORAGE_ACCOUNT_KEY`); S3-compatible stores (MinIO, R2) work via `AWS_ENDPOINT`.
**Remote Parquet is read with ranged requests** (only the footer + the row groups a window
touches), so it stays larger-than-memory just like local files. **Remote JSON and CSV stream**:
a read requests the object and stops the transfer where it stops reading, a located JSON records
member is fetched by its byte range, and every request is pinned to the version (ETag) the read
began with. Every `Engine` op — `schema`/`head`/`profile`/grid/`export`/browse — works over a
remote URI for free. Build without the feature and a URI gets a clear "rebuild
with `--features object-store`" message rather than a filesystem error.

## Let an AI agent read your tables: `lakeleto mcp`

`lakeleto mcp` serves your tables to an AI agent over the [Model Context
Protocol](https://modelcontextprotocol.io). Claude Code, Claude Desktop, Cursor or any other MCP
client starts it and talks to it on stdin and stdout, and everything it can do is read:

| Tool | What it answers |
|---|---|
| `list` | What's in a directory, an object-store prefix, a database or a catalog namespace. |
| `describe` | What's in a table, without reading its rows: columns and types, the row count, and for a Parquet file each column's null count, min and max from its footer. |
| `preview` | Rows, from any offset, optionally only some columns. |
| `profile` | Per-column null %, distinct count, min/max and samples, from a bounded scan. |
| `query` | One read-only SQL statement (`SELECT` / `WITH` / `EXPLAIN`) over the tables it names. Writes are refused. Needs `sql`, or a database driver for a database's own SQL. |
| `checksum` | Whether two tables hold the same rows, in any two formats, without returning one: a CSV against a Parquet file, a table against its copy. Needs `sql`. |
| `catalog_ls` | The configured Iceberg REST catalogs, their namespaces and their tables. Needs `catalog`. |

```bash
# Claude Code, confined to one directory:
claude mcp add lakeleto -- lakeleto mcp --root /path/to/data
```

`--root` confines it as it confines `serve`. A call returns at most 1,000 rows (`--max-rows`)
and 32 KiB of JSON (`--max-bytes`), and says `truncated` when it was cut, so an agent narrows its
question rather than filling its context. A call still running after 30 seconds (`--timeout`) is
answered with an error: reading files stops there, but a database query that has started runs
on to its end, and its result is dropped. It is in the release binaries and the Docker image;
from source, build with `--features mcp`. Claude Desktop, Cursor and Docker configurations are in the
[usage guide](docs/GUIDE.md), the tools' arguments and results in [CONFIG.md](docs/CONFIG.md).

A running `lakeleto serve` answers the same tools at `POST /v1/mcp`, MCP's streamable HTTP
transport, under its `--token` and `--root`:

```bash
claude mcp add --transport http lakeleto http://127.0.0.1:8080/v1/mcp \
  --header "Authorization: Bearer $LAKELETO_TOKEN"
```

## The one idea: an `Engine` trait

Because the engine is a commodity, everything is built around a single trait
([`src/engine/mod.rs`](src/engine/mod.rs)): the CLI and the API, and through the API the UI,
read only through `dyn Engine`:

| Backend | Feature | Reads | SQL | Role |
|---------|---------|-------|-----|------|
| `LocalReaderEngine` | *(default)* | Parquet (Snappy, gzip and LZ4 pages, and zstd/Brotli with `compression`), CSV/TSV, JSON, Arrow IPC; text compressed with gzip, and zstd/bzip2/xz with `compression` | — | lean, pure-Rust MVP engine; compiles in seconds |
| `DataFusionEngine` | `sql` | Parquet, CSV/TSV and Arrow IPC natively; JSON and compressed text streamed through the local reader; Iceberg, Delta and Parquet directories through it, a data file at a time | ✅ (read-only) | the SQL power engine |
| `DatabaseEngine` | `sqlite` / `postgres` / `mysql` | a database's tables (`sqlite://`, `postgres://`, `mysql://`) | ✅ (read-only, the database's own SQL) | live databases; sort, filter and paging pushed into the database |
| `RemoteEngine` | `remote` | the server's, from `GET /v1/engines` | the server's | the **Lakeleto Cloud** seam |
| Iceberg reader | `iceberg` | Iceberg | — | self-contained (metadata + Avro manifests → Parquet); merge-on-read **positional + equality deletes** (scoped by sequence number and partition; where a manifest leaves a file's partition spec unsaid on a table that has had several, a delete applies anyway and can over-delete), compressed manifests, **schema evolution** (columns, and the fields inside a struct, a list or a map, matched by field id and read in the current schema's types; one a file leaves out taken from its identity partition, the table's name mapping, its v3 initial default (a list's or a map's is refused), or null), **statistics/partition pruning** (skip files by manifest bounds) |
| Delta reader | `delta` | Delta Lake, on disk, or in an object store with `object-store` | — | self-contained: replays `_delta_log` from its newest checkpoint (single-file or multi-part; V2 checkpoints are refused) through the commits after it (add/remove, latest schema, partition values); in a store, the log and checkpoint are read through it and the data files by ranged requests, with nothing copied to disk |
| Data contracts | `contracts` | — | — | `check --contract`: every row against an ODCS or Covenant contract, with Covenant's validator in process; brings `sql`, whose engine streams the rows |
| Flight SQL server | `flight` | the declared tables | ✅ (read-only, the SQL engine) | `lakeleto flight`: ADBC (Python, R, Go, Java), JDBC tools and notebooks query the tables named on its command line ([details](docs/CONFIG.md#flight-sql-server)) |
| OpenLineage events | `openlineage` | — | — | `check`, `diff` and exports sent as OpenLineage runs, naming what they read and wrote; nothing is sent unless an endpoint is given ([what is sent](docs/CONFIG.md#openlineage-events)) |
| Pulse observations | `observe` | — | — | `lakeleto observe`: a table's row count, size and last change, from its metadata alone, sent to a Pulse monitor (doneyet's freshness and volume watch) ([what is sent](docs/CONFIG.md#pulse-observations)) |
| Object-store reads | `object-store` | remote Parquet/CSV/JSON/Arrow (`s3://`/`gs://`/`az://`) | — | the local engine over your bucket with your own creds; ranged Parquet and Arrow, streamed JSON and CSV, compressed text decompressed as it streams, zero hosted compute |

One `EngineRegistry` decides which engine answers each request, for the CLI and the API alike:
a database table goes to the database engine, SQL to the SQL engine, a sorted or filtered grid
window to the SQL engine when it reads the table's format, and every other read to the read
engine.

**Which engine does the UI get built on first? The local one.** The hosted engine is *not* a
separate product — it is one more `Engine`, added later, behind the same trait. That is a
deliberate, adversarially-reviewed design decision.

## Design principles

- **Lean by default.** `cargo build -p lakeleto` pulls only `arrow`/`parquet`/`csv` — no
  C++ toolchain, no async runtime, no server. Heavy engines are off-by-default features
  (same pattern as `module_52/edgeguard-ner`'s `onnx` gate). Arrow/Parquet are constrained to
  the **58** major line and DataFusion to **54** (semver `"58"`/`"54"`, i.e. the major line,
  not an exact pin), in lockstep with `module_62`, so one Arrow major lives in the workspace.
- **Headless-first.** The CLI is the scriptable surface the desktop UI (Phase 2) is built
  on top of — both bind to the same trait, so `lakeleto schema` and the UI can never diverge.
- **Read-only.** `lakeleto query` rejects anything that isn't a `SELECT`/`WITH`/`EXPLAIN`
  (guard ported from `module_62`). An explorer never mutates your data. The one way it creates a
  table is opt-in and create-only: `lakeleto create-table` (and `serve --write-dir`) keeps a query's result as a
  *new* Parquet table and refuses a name that exists — see `docs/CONFIG.md`, "New tables".
- **Your data stays yours.** Local reads never touch the network. Object-store reads
  (`--features object-store`) use *your own* credentials with zero hosted compute — the bytes
  go bucket→machine, nothing is uploaded. The remote *engine* is opt-in and explicitly a
  *optional seam*, not a default.

## Layout

```
lakeleto/
├── Cargo.toml                     # lean default; sql/remote/iceberg are opt-in features
├── src/
│   ├── main.rs                    # `lakeleto` binary
│   ├── lib.rs                     # crate root + re-exports
│   ├── cli.rs                     # clap surface: schema/head/profile/info/engines/query/serve/open/mcp
│   ├── source.rs                  # Source + Format; `Source::detect` hands off to PathCatalog
│   ├── catalog/                   # the Catalog trait; PathCatalog: format detection (directory shape →
│   │                              #   extension → magic bytes; s3:// URIs) and directory browsing
│   ├── format/                    # the file readers behind one trait: CSV/TSV, JSON, Arrow IPC, and
│   │                              #   codec.rs, which decompresses .gz/.zst/.bz2/.xz text as it is read
│   ├── render.rs                  # table / json / ndjson / csv / tsv text; parquet / arrow / arrows bytes
│   ├── api.rs                     # `lakeleto serve` HTTP/JSON API + embedded SPA (feature: serve)
│   ├── mcp/                       # `lakeleto mcp`: the MCP server for agents, over stdio (feature: mcp)
│   ├── confine.rs                 # `--root`: the confinement `serve` and `mcp` share
│   ├── iceberg.rs                 # self-contained Iceberg reader (feature: iceberg)
│   ├── objstore.rs                # BYO-credential s3://,gs://,az:// reads (feature: object-store)
│   ├── workspace.rs               # the WorkspaceStore trait + LocalStore (the workbench)
│   ├── workspace_remote.rs        # RemoteStore: the workbench on another server (feature: remote)
│   ├── error.rs                   # one error type across the trait seam
│   └── engine/
│       ├── mod.rs                 # the Engine trait + shared schema/profile helpers
│       ├── registry.rs            # EngineRegistry: which engine answers which request
│       ├── local.rs               # LocalReaderEngine (default)
│       ├── sql.rs                 # DataFusionEngine (feature: sql)
│       ├── delta.rs               # self-contained Delta Lake reader (feature: delta)
│       ├── database.rs            # DatabaseEngine, read-only (features: sqlite/postgres/mysql)
│       └── remote.rs              # RemoteEngine — Lakeleto Cloud seam (feature: remote)
├── frontend/                      # the web app: React + TypeScript in src/, built by Vite into
│                                  #   dist/ (committed: `cargo build` needs no Node), which `serve` embeds
└── examples/people.csv
```

## Which tool for which job

Lakeleto is one of three tools that each do one job and meet at files and HTTP:

| If you want to… | Use |
|---|---|
| land JSON your systems emit as Parquet or Iceberg tables, appended or upserted | **shapeshift** |
| open a table or file, query, profile and chart it, and keep an answer as a new table or a mart | **Lakeleto** |
| show it as a live dashboard, shared or embedded in your app | **dagpane** |

Each works on its own; none needs the others installed. Lakeleto creates new tables and never
changes an existing one: for a table that grows by append or upsert, land it with shapeshift;
for a dashboard others keep open, use dagpane.

## Roadmap

The seam and the local engine (Phase 0–1) are in, and the UI, SQL, Iceberg reader, and
object-store reads have all landed behind the trait. Next is hardening and polish of that
shipped surface. The hosted **Lakeleto Cloud** plane has been written but is not released; its
code is not in the public repository.
