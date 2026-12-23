//! The `lakeleto` command surface — thin glue over the [`Engine`](crate::engine::Engine) trait.
//!
//! Every subcommand picks a `Box<dyn Engine>` and calls the trait. That indirection is the
//! whole point: the same commands work against the local reader, the DataFusion engine, or
//! a remote Lakeleto Cloud endpoint — and the future UI reuses this exact selection logic.

use std::io::{IsTerminal, Write};
use std::path::{Path, PathBuf};

use clap::{Parser, Subcommand, ValueEnum};

use crate::context::RequestContext;
use crate::engine::local::LocalReaderEngine;
use crate::engine::registry::{EngineRegistry, Need};
use crate::engine::{Engine, NamedSource, RowStream};
use crate::error::{EngineError, Result};
#[cfg(unix)]
use crate::place::descriptor;
use crate::place::Place;
use crate::render::{self, Output};
use crate::source::{Flatten, Source};

/// Rows a profile scans when nobody says otherwise — the `--scan` default, the
/// `serve --default-scan` default, and what the desktop launcher serves with.
/// Shared so those three cannot drift into disagreeing about what "default"
/// means for the same computation.
pub const DEFAULT_SCAN: usize = 10_000;

/// Lakeleto — instant local Parquet/Iceberg/CSV explorer ("the Postman of lakehouse tables").
///
/// It reads Parquet, CSV/TSV, JSON and Arrow IPC locally, and with features Iceberg and Delta
/// tables, object stores and databases; a hosted "Lakeleto Cloud" engine is on the roadmap (see
/// `lakeleto engines`).
#[derive(Parser, Debug)]
#[command(name = "lakeleto", version, about)]
pub struct Cli {
    /// Output format: table (the default), json, ndjson, csv or tsv, and for rows (`head`,
    /// `query`, `catalog ls`) also arrow (Arrow IPC file), arrows (Arrow IPC stream) or parquet
    /// (in builds with the `parquet-out` feature, as the release binaries are). With `--out` and
    /// no `-o`, the file's extension picks it.
    #[arg(short = 'o', long, global = true, value_enum)]
    pub output: Option<Output>,

    /// Write the output to this file instead of stdout (`-` is stdout). The file appears only when
    /// the command succeeds, renamed into place from a temporary file beside it, so a failed run
    /// leaves no half-written file and keeps the one that was there.
    #[arg(long, global = true, value_name = "FILE")]
    pub out: Option<PathBuf>,

    /// Which engine reads the data.
    #[arg(long, global = true, value_enum, default_value_t = EngineChoice::Auto)]
    pub engine: EngineChoice,

    /// Lakeleto server endpoint — any server speaking the `/v1/*` contract (implies
    /// `--engine remote` when set). The path is then the SERVER's to resolve, not this
    /// machine's. Env: LAKELETO_REMOTE_URL.
    #[arg(long, global = true, env = "LAKELETO_REMOTE_URL")]
    pub remote_url: Option<String>,

    /// Bearer token for the remote Lakeleto server. Env: LAKELETO_REMOTE_TOKEN.
    #[arg(
        long,
        global = true,
        env = "LAKELETO_REMOTE_TOKEN",
        hide_env_values = true
    )]
    pub remote_token: Option<String>,

    /// Read the source as this format instead of inferring it
    /// (parquet/csv/tsv/json/iceberg/delta/database).
    ///
    /// Locally this is the same override `?format=` is on the API. Against `--remote-url` it is
    /// the only way to name a format at all: the ref is not resolved on this machine, so with
    /// no `--format` the server infers it (see `Source::unresolved`).
    #[arg(long, global = true, value_name = "FORMAT")]
    pub format: Option<String>,

    /// Read a mart's unpromoted versions too: one that failed its checks, or is still being
    /// checked, read by its name on the machine that holds it, to see why. Without it such a
    /// version is refused, as every server refuses it; with it, reading one says so on stderr.
    /// Not with `--remote-url`, nor with a command that serves (`serve`, `open`, `mcp`, `flight`).
    #[arg(long, global = true)]
    pub unpromoted: bool,

    /// Read a JSON source's rows from this place inside the document instead of detecting it:
    /// a JSON Pointer (`/data`, `/response/items`) or a top-level member name (`data`). `""`
    /// reads the document as it is, unwrapping nothing.
    ///
    /// Without it, a single JSON object with exactly one member holding an array of objects is
    /// read from that member (`lakeleto schema` shows which). Travels to `--remote-url` as
    /// `?json_path=`.
    #[arg(long, global = true, value_name = "POINTER")]
    pub json_path: Option<String>,

    /// Read struct columns as one column per field, named by its path (`user.geo.lat`), so nested
    /// data sorts, filters and exports like any other column. `--flatten` spreads every level,
    /// `--flatten=1` only the first; lists and maps stay whole.
    ///
    /// Takes its value after `=` only, so `--flatten data.json` still reads `data.json`. Travels to
    /// `--remote-url` as `?flatten=`.
    #[arg(
        long,
        global = true,
        value_name = "LEVELS",
        num_args = 0..=1,
        require_equals = true,
        default_missing_value = "all"
    )]
    pub flatten: Option<String>,

    /// The most bytes one read decompresses a compressed file (`t.csv.gz`, `t.ndjson.zst`) to,
    /// before it stops with an error: the guard against a small file that inflates without end.
    /// A number of bytes, or one with a suffix in powers of 1024: `512M`, `8GiB`. Env:
    /// LAKELETO_MAX_DECOMPRESSED.
    #[arg(
        long,
        global = true,
        value_name = "BYTES",
        env = "LAKELETO_MAX_DECOMPRESSED",
        default_value = "4GiB",
        value_parser = parse_bytes
    )]
    pub max_decompressed: u64,

    /// The most memory one SQL query's sorts, aggregates and joins hold. Past it a sort or an
    /// aggregate spills to disk (`--spill-dir`) and goes on; a join, which cannot, stops the query
    /// with an error naming this. A size as for `--max-decompressed`, or `unlimited` for no limit
    /// (nothing then spills). Defaults to half the machine's memory, or of its container's limit
    /// in one; for `serve` and `open`, which run up to 4 queries at once, a quarter of that each.
    /// Env: LAKELETO_SQL_MEMORY. In builds with the `sql` feature.
    #[arg(
        long,
        global = true,
        value_name = "BYTES",
        env = "LAKELETO_SQL_MEMORY",
        value_parser = parse_memory_limit
    )]
    pub sql_memory: Option<MemoryLimit>,

    /// The directory SQL queries spill to past `--sql-memory`: an existing one, on a disk with room
    /// for what a query sorts. Defaults to the system's temporary directory. Env:
    /// LAKELETO_SPILL_DIR. In builds with the `sql` feature.
    #[arg(long, global = true, value_name = "DIR", env = "LAKELETO_SPILL_DIR")]
    pub spill_dir: Option<PathBuf>,

    /// Send this run to an OpenLineage endpoint (Marquez's `/api/v1/lineage`, say) as START and
    /// COMPLETE, or FAIL, events naming the datasets it read and wrote: for `check` (with each
    /// gate and contract rule as an assertion, and what it measured), `diff`, `head` or `query`
    /// writing `--out` to a file, and `serve`'s `/v1/export`. Without it, OPENLINEAGE_URL names a
    /// server to send them to (its `/api/v1/lineage`). The key is OPENLINEAGE_API_KEY's. A failure
    /// to send is one warning, and the exit code stands. In builds with the `openlineage` feature.
    #[arg(long, global = true, value_name = "URL")]
    pub openlineage: Option<String>,

    /// The lineage server `lineage` asks which jobs wrote a table and which read it:
    /// `marquez:<url>` (an OpenLineage backend's root) or `dagron:<url>` (dagron's gateway). https,
    /// or plain http only to this machine. The key is LAKELETO_LINEAGE_TOKEN's (for Marquez,
    /// OPENLINEAGE_API_KEY's when that is not set). Env: LAKELETO_LINEAGE_FROM. In builds with the
    /// `openlineage` feature.
    #[cfg(feature = "openlineage")]
    #[arg(
        long,
        global = true,
        value_name = "KIND:URL",
        env = "LAKELETO_LINEAGE_FROM"
    )]
    pub lineage_from: Option<String>,

    #[command(subcommand)]
    pub cmd: Cmd,
}

/// `--sql-memory`: a number of bytes, or no limit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MemoryLimit {
    Bytes(u64),
    Unlimited,
}

impl Cli {
    /// What one SQL query may hold and where it spills: `--sql-memory` and `--spill-dir`, refused
    /// here if the directory is not one, rather than at a query's first spill.
    #[cfg(feature = "sql")]
    pub fn sql_memory(&self) -> Result<crate::engine::sql::SqlMemory> {
        // A server runs several queries at once, each with a pool of its own: by default they
        // share what one command's query would have.
        let queries = match &self.cmd {
            #[cfg(feature = "serve")]
            Cmd::Serve { .. } | Cmd::Open { .. } => crate::api::QUERIES_AT_ONCE,
            _ => 1,
        };
        let mut memory = crate::engine::sql::SqlMemory::shared_by(queries);
        match self.sql_memory {
            None => {}
            Some(MemoryLimit::Unlimited) => memory.limit = None,
            Some(MemoryLimit::Bytes(bytes)) => {
                memory.limit = Some(usize::try_from(bytes).unwrap_or(usize::MAX))
            }
        }
        if let Some(dir) = &self.spill_dir {
            if !dir.is_dir() {
                return Err(EngineError::Other(format!(
                    "--spill-dir {} is not a directory",
                    dir.display()
                )));
            }
            memory.spill_dir = Some(dir.clone());
        }
        Ok(memory)
    }

    /// The context a one-shot command reads under: nothing to say about the call, but whether it
    /// may read a mart's unpromoted versions (`--unpromoted`).
    pub fn context(&self) -> RequestContext {
        let ctx = RequestContext::detached();
        if self.unpromoted {
            ctx.with_unpromoted()
        } else {
            ctx
        }
    }

    /// The output format: `-o` when given, else the one `--out`'s extension names, else `table`.
    pub fn output(&self) -> Output {
        self.output
            .or_else(|| {
                // `.md` asks for Markdown only of `diff`, and `.xml` for JUnit only of `check`, the
                // commands with those forms: any other writes its usual text to such a file, as it
                // always has.
                self.out_file()
                    .and_then(Output::for_path)
                    .filter(|o| match o {
                        Output::Markdown => matches!(self.cmd, Cmd::Diff { .. }),
                        Output::Junit => matches!(self.cmd, Cmd::Check { .. }),
                        _ => true,
                    })
            })
            .unwrap_or(Output::Table)
    }

    /// `--out`'s file, or `None` for stdout (no `--out`, or `--out -`).
    fn out_file(&self) -> Option<&Path> {
        self.out.as_deref().filter(|p| p.as_os_str() != "-")
    }
}

/// Engine selection. `auto` = local, unless `--remote-url` is set.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum EngineChoice {
    Auto,
    Local,
    Sql,
    Remote,
}

#[derive(Subcommand, Debug)]
pub enum Cmd {
    /// Print the schema (columns, types, nullability, row count).
    Schema { path: PathBuf },

    /// Preview the first N rows.
    Head {
        path: PathBuf,
        #[arg(short = 'n', long, default_value_t = 10)]
        rows: usize,
    },

    /// Profile columns (null %, distinct, min/max, samples) from a bounded scan.
    Profile {
        path: PathBuf,
        /// Max rows to scan for the profile.
        #[arg(long, default_value_t = DEFAULT_SCAN)]
        scan: usize,
        /// Near-instant profile from the Parquet footer statistics — no row scan (exact
        /// nulls/min/max over the whole file; distinct + samples aren't computed).
        #[arg(long)]
        fast: bool,
    },

    /// Quick source info (format, engine, row count, file size).
    Info { path: PathBuf },

    /// List the engine backends compiled into this binary and their capabilities. With
    /// `--remote-url`, also the server's: its version, the protocol it speaks, and its engines.
    Engines,

    /// Browse the Iceberg REST catalogs configured in `$LAKELETO_HOME/catalogs.toml` or
    /// `LAKELETO_CATALOG__…` variables. Needs `--features catalog`.
    #[cfg(feature = "catalog")]
    Catalog {
        #[command(subcommand)]
        cmd: CatalogCmd,
    },

    /// Compare two tables, of any formats: their columns, their row counts, and each shared
    /// column's null count, minimum and maximum. Statistics read every row of each side when the
    /// build runs SQL (the release binaries do); `--fast` takes them from Parquet footers, and
    /// `--scan N` from the first N rows. Exits 3 when a kind of difference `--fail-on` names is
    /// found, 0 otherwise. `-o table` (the default), `json` or `markdown`.
    Diff {
        /// The table to compare from: the old one, or the reference. `<table>@<snapshot>` names an
        /// Iceberg or Delta table at one of its snapshots (`@<id>`, a Delta version, or
        /// `@<RFC 3339 instant>`); both sides are then compared by their table metadata, with no
        /// row read.
        left: PathBuf,
        /// The table to compare it with: the new one. Takes `@<snapshot>` as the left side does.
        right: PathBuf,
        /// Statistics from Parquet footers: exact over each file, with no row read. Single
        /// Parquet files only.
        #[arg(long, conflicts_with = "scan")]
        fast: bool,
        /// Statistics from the first N rows of each side instead of every row: quicker, and a
        /// difference it finds may not be one between the tables.
        #[arg(long, value_name = "N")]
        scan: Option<std::num::NonZeroUsize>,
        /// Compare the rows too, matched by these columns, which must name one row on each side:
        /// rows added, removed and changed, and in which columns. Comma-separated or repeated,
        /// so a column whose name holds a comma cannot be a key. Runs in the SQL engine, which
        /// holds the left side's key and compared columns in memory.
        #[arg(long, value_delimiter = ',', value_name = "COLUMNS")]
        key: Vec<String>,
        /// With `--key`, how many rows of each kind to show.
        #[arg(long, value_name = "N", default_value_t = crate::diff::SAMPLE_ROWS, requires = "key")]
        sample: usize,
        /// Compare each shared column's distribution too: a number's, date's or time's over bins
        /// both sides share, text's and a boolean's by their most frequent values. Each gets a
        /// shift from 0 to 1, a lower bound on how far apart the two are. Reads each side twice
        /// more: every row with the SQL engine, otherwise the rows `--scan` reads.
        #[arg(long, conflicts_with = "fast")]
        distributions: bool,
        /// With `--distributions`, the shift at or past which a column's distribution counts as
        /// changed (`--fail-on distribution`).
        #[arg(long, value_name = "SHIFT", default_value_t = crate::shift::DEFAULT_THRESHOLD, requires = "distributions", value_parser = shift_threshold)]
        shift_threshold: f64,
        /// Exit 3 when any of these is found: added-column, removed-column, type-change,
        /// nullability, column-order, row-count, stats, distribution, added-rows, removed-rows,
        /// changed-rows, or the groups schema (the first four), rows (the last three) and any.
        /// Comma-separated or repeated.
        #[arg(long, value_enum, value_delimiter = ',', value_name = "KINDS")]
        fail_on: Vec<crate::diff::FailOn>,
    },

    /// A table as two numbers: its row count, and the sum of its rows' digests, read from every
    /// row. A row's digest is a hash of one written form of its values, which a database can
    /// compute in its own SQL, so a file and a database table that hold the same rows give the
    /// same two numbers, whatever the order of the rows or the columns. A column of a type with no
    /// such form (a list, a struct, binary) is refused by name; `--columns` digests the others.
    /// `-o table` (the default) or `json`.
    #[cfg(feature = "sql")]
    Checksum {
        /// The table: a file, a directory, or an object-store or catalog URI.
        path: PathBuf,
        /// Digest these columns alone, named as the table spells them. Comma-separated or
        /// repeated.
        #[arg(long, value_delimiter = ',', value_name = "NAMES")]
        columns: Vec<String>,
    },

    /// The schema variants across the files of a directory of Parquet files, from their footers:
    /// which files and partitions hold each, how each differs from a reference — columns added,
    /// dropped, retyped or reordered — and every column the files give more than one type, which
    /// a read of the directory fails on. No row is read. Exits 3 when a kind of difference
    /// `--fail-on` names is found, 0 otherwise. `-o table` (the default) or `json`.
    Drift {
        /// The directory.
        path: PathBuf,
        /// The file whose columns the others are compared with, by its path below the directory
        /// (`year=2024/part-0.parquet`) or as a path to it. Without it, the variant the most files
        /// hold. Where columns have only been added over time, name the oldest file: each new
        /// column then shows as added, and not as dropped from the files that predate it.
        #[arg(long = "ref", value_name = "FILE")]
        reference: Option<String>,
        /// Exit 3 when any of these kinds is found. Without it, drift reports and exits 0.
        /// Comma-separated or repeated.
        #[arg(long, value_enum, value_delimiter = ',', value_name = "KINDS")]
        fail_on: Vec<crate::drift::FailOn>,
    },

    /// The jobs that wrote a table and the jobs that read it, as the lineage server
    /// `--lineage-from` names knows them: Marquez's lineage graph, or dagron's dataset registry,
    /// where its consumers are the workflows a new version wakes (`on_datasets:`). The table is
    /// named as the OpenLineage events Lakeleto sends name it. `-o table` (the default) or `json`.
    #[cfg(feature = "openlineage")]
    Lineage {
        /// The table: a path, an object URI, or a catalog or database reference.
        reference: String,
    },

    /// Send a table's row count, size and last change to a Pulse monitor (doneyet's freshness and
    /// volume watch): the step a pipeline runs after it writes the table. From the table's
    /// metadata and its listing only, never a scan; what it cannot tell cheaply is left out, and
    /// the output says why. The observation's time is the table's last change, and a table whose
    /// last change is not known is refused unless `--at-now`. The token is
    /// `DONEYET_ADMIN_TOKEN`'s, never a flag. `-o table` (the default) or `json`.
    #[cfg(feature = "observe")]
    Observe {
        /// The table: a path, an object URI, or a catalog or database reference.
        reference: String,
        /// The Pulse monitor's slug.
        #[arg(long, value_name = "SLUG")]
        monitor: String,
        /// The doneyet server (`https://doneyet.example`), when `DONEYET_API_URL` does not name
        /// it. Plain http only to this machine.
        #[arg(long, value_name = "URL")]
        pulse: Option<String>,
        /// Leave the observation's time to Pulse's clock: for a table whose last change is not
        /// known (a database's, say), or a step that has just written it.
        #[arg(long)]
        at_now: bool,
    },

    /// Check a table against a baseline file of what it was, and how long ago it changed: a gate
    /// for CI and pipelines. Fails (exit 3) on a column removed, retyped or changed in
    /// nullability, rows dropping by more than `--max-row-drop`, a column's share of nulls rising
    /// by more than `--max-null-rise`, its files or their bytes growing or shrinking by more than
    /// `--max-file-jump`, with `--max-age` a table that changed longer ago than that, or with
    /// `--contract` rows that break a data contract (feature `contracts`). Counts
    /// every row in the SQL engine, which the release binaries have, or a single Parquet file from
    /// its footer (`--fast`). `-o table` (the default), `json` or `junit`.
    #[command(group = clap::ArgGroup::new("against").required(true).multiple(true).args(["baseline", "max_age", "contract"]))]
    Check {
        /// The table to check.
        path: PathBuf,
        /// The baseline file: what the table was, as a check with `--update` wrote it. A JSON
        /// file with no value the table holds in it, meant to be committed.
        #[arg(long, value_name = "FILE")]
        baseline: Option<PathBuf>,
        /// Write what the table is now as the baseline, when the check passes or there is no
        /// baseline yet. A check that fails leaves the baseline as it was: to accept the change,
        /// remove the file and run `--update` again.
        #[arg(long, requires = "baseline")]
        update: bool,
        /// Count a single Parquet file from its footer, with no row read: exact, and quick. A
        /// column whose nulls the footer did not record is not counted, and the nulls gate is
        /// then unknown. A build without SQL counts a Parquet file this way anyway.
        #[arg(long)]
        fast: bool,
        /// Fail when the rows drop by more than this share, in percent. Exactly this passes.
        #[arg(long, value_name = "PCT", default_value_t = crate::check::DEFAULT_MAX_ROW_DROP,
              value_parser = clap::value_parser!(u32).range(0..=100))]
        max_row_drop: u32,
        /// Fail when a column's share of nulls rises by more than this many percentage points.
        #[arg(long, value_name = "POINTS", default_value_t = crate::check::DEFAULT_MAX_NULL_RISE,
              value_parser = clap::value_parser!(u32).range(0..=100))]
        max_null_rise: u32,
        /// Fail when the table's data files, or their bytes, grow or shrink by more than this
        /// factor: `2` (the default), `1.5`. Named, it also fails a table whose files are not
        /// counted here instead of skipping it.
        #[arg(long, value_name = "FACTOR", value_parser = crate::check::parse_factor)]
        max_file_jump: Option<u64>,
        /// Fail when the table last changed longer ago than this: `30m`, `24h`, `7d`. From an
        /// Iceberg table's current snapshot, a Delta table's latest commit, or a file's
        /// modification time.
        #[arg(long, value_name = "AGE", value_parser = crate::check::parse_age)]
        max_age: Option<u64>,
        /// Check every row against this data contract — an ODCS v3 document, or Covenant's own —
        /// with Covenant's validator, and fail when it finds more violations than the contract
        /// allows. Needs the `contracts` feature.
        #[arg(long, value_name = "FILE")]
        contract: Option<PathBuf>,
        /// The model of the contract this table is, when the contract has more than one.
        #[arg(long, value_name = "NAME", requires = "contract")]
        model: Option<String>,
        /// Check a contract that has rules this checker cannot enforce, on the rules it can; the
        /// report says the check was partial. Without it such a contract is refused.
        #[arg(long, requires = "contract")]
        allow_unenforced: bool,
        /// The most memory the contract's `unique` rules may hold the values they have seen in,
        /// each counted as its text and 100 bytes to hold it: a number of bytes, or one with a
        /// suffix in powers of 1024 — `512M`, `2GiB`. Past it a value not held before is not
        /// checked for the rest of the table (a repeat of one held still is), and the contract
        /// gate is unknown, or partial with `--allow-unenforced`.
        #[arg(
            long,
            value_name = "BYTES",
            requires = "contract",
            default_value = "512MiB",
            value_parser = parse_bytes
        )]
        unique_memory: u64,
    },

    /// Run SQL over one or more tables (needs `--features sql`, or `--engine remote`).
    Query {
        /// The SQL to run, e.g. "SELECT city, count(*) FROM t GROUP BY city". May start with a
        /// `--` comment, as a query pasted from a `.sql` file often does.
        #[arg(allow_hyphen_values = true)]
        sql: String,
        /// Register a table: `--table name=path` (repeatable).
        #[arg(long = "table", value_name = "NAME=PATH")]
        tables: Vec<String>,
        /// Shorthand for a single table registered as `t`.
        #[arg(long)]
        file: Option<PathBuf>,
    },

    /// Write a query's result, or a copy of one table, as a NEW Parquet table under a write
    /// directory, with its provenance in the file. Never replaces anything: a name that exists is
    /// refused, and the table appears whole or not at all. Needs `--features parquet-out`, as the
    /// release binaries have.
    #[cfg(feature = "parquet-out")]
    CreateTable {
        /// The new table's name: 1 to 3 `/`-separated parts of letters, digits, `_` and `-`.
        /// `marts/revenue_by_city` is written as `<write-dir>/marts/revenue_by_city.parquet`.
        name: String,
        /// The directory new tables are written under. It must exist. Env: LAKELETO_WRITE_DIR.
        #[arg(long, env = "LAKELETO_WRITE_DIR")]
        write_dir: PathBuf,
        /// SQL whose result becomes the table, e.g. "SELECT city, sum(amount) AS revenue FROM t
        /// GROUP BY city" (needs `--features sql`, or `--engine remote`). Without it or
        /// `--sql-file`, the one table given is copied. May start with a `--` comment.
        #[arg(long, allow_hyphen_values = true, conflicts_with = "sql_file")]
        sql: Option<String>,
        /// Read the SQL from this file instead: a mart kept as a `.sql` file beside the
        /// pipeline that builds it.
        #[arg(long, value_name = "FILE")]
        sql_file: Option<PathBuf>,
        /// Register a table: `--table name=path` (repeatable).
        #[arg(long = "table", value_name = "NAME=PATH")]
        tables: Vec<String>,
        /// Shorthand for a single table registered as `t`.
        #[arg(long)]
        file: Option<PathBuf>,
        /// Write `check -o json` reports as the table: a row for each gate of each report, saying
        /// what was checked, when, and how the gate ended. Takes one or more files (a shell glob
        /// gives a directory of them), in place of `--sql`, `--sql-file`, `--table` and `--file`,
        /// and not with `--withdraw`. With
        /// `--version`, a mart of them: data-quality history, rebuilt from every report kept. See
        /// CONFIG "Check reports as a table".
        #[arg(
            long = "check-report",
            value_name = "FILE",
            num_args = 1..,
            conflicts_with_all = ["sql", "sql_file", "tables", "file"]
        )]
        check_reports: Vec<PathBuf>,
        /// Write the result as a new version of the mart `<name>` (1 or 2 parts), and promote it
        /// if it passes its checks against the version `<name>@latest` resolves to: no
        /// column removed or changed, no more than `--max-row-drop` percent of the rows gone, and,
        /// with `--contract`, every row within the data contract. A version that fails stays,
        /// unpromoted, and the command exits 3. See CONFIG "Marts".
        #[arg(long)]
        version: bool,
        /// With `--version`: the share of rows a new version may lose against `@latest`, in
        /// percent, before it is not promoted.
        #[arg(
            long,
            value_name = "PCT",
            requires = "version",
            default_value_t = crate::check::DEFAULT_MAX_ROW_DROP
        )]
        max_row_drop: u32,
        /// With `--version`: check every row of the new version against this data contract — an
        /// ODCS v3 document, or Covenant's own — as `check --contract` does, and promote it only
        /// if no more rows break it than the contract allows. Read and compiled before anything is
        /// written. Needs the `contracts` feature.
        #[arg(long, value_name = "FILE", requires = "version")]
        contract: Option<PathBuf>,
        /// The model of the contract the mart is, when the contract has more than one.
        #[arg(long, value_name = "NAME", requires = "contract")]
        model: Option<String>,
        /// Check a contract that has rules this checker cannot enforce, on the rules it can; the
        /// promotion's contract gate says it was partial. Without it such a contract is refused.
        #[arg(long, requires = "contract")]
        allow_unenforced: bool,
        /// The most memory the contract's `unique` rules may hold the values they have seen in, as
        /// `check --unique-memory`. Past it a value not held before is not checked for the rest of
        /// the version: the contract gate cannot tell and the version is not promoted, or, with
        /// `--allow-unenforced`, the gate passes partially.
        #[arg(
            long,
            value_name = "BYTES",
            requires = "contract",
            default_value = "512MiB",
            value_parser = parse_bytes
        )]
        unique_memory: u64,
        /// Withdraw this promoted version of the mart `<name>`: `@latest` falls back to the version
        /// promoted before it. The version stays readable by its name. Reads no table.
        #[arg(
            long,
            value_name = "VERSION",
            conflicts_with_all = ["version", "sql", "sql_file", "tables", "file", "check_reports"]
        )]
        withdraw: Option<String>,
    },

    /// Serve the HTTP/JSON API + embedded SPA (the backend the UI + Lakeleto Cloud speak). Needs `--features serve`.
    #[cfg(feature = "serve")]
    Serve {
        /// Address to bind.
        #[arg(long, default_value = "127.0.0.1:8080", env = "LAKELETO_ADDR")]
        addr: String,
        /// Default row cap for `/v1/profile` when the request omits `scan`.
        #[arg(long, default_value_t = DEFAULT_SCAN)]
        default_scan: usize,
        /// Require this bearer token on `/v1/*` (else the API is open). Env: LAKELETO_TOKEN.
        #[arg(long, env = "LAKELETO_TOKEN", hide_env_values = true)]
        token: Option<String>,
        /// With no `--token`, also answer requests addressed to this host name. Without a token a
        /// server answers only requests addressed to an IP address or `localhost` (and the name in
        /// `--addr`, if it has one), so that a web page cannot reach it through a DNS name pointed
        /// at it (DNS rebinding). Repeat it, or give several separated by commas. A name alone,
        /// such as `lakeleto.internal`: no scheme, port or wildcard.
        #[arg(
            long = "allowed-host",
            value_name = "NAME",
            env = "LAKELETO_ALLOWED_HOSTS",
            value_delimiter = ','
        )]
        allowed_hosts: Vec<String>,
        /// Confine `/v1/*` file access to this directory (reject reads/browse outside it). Off by
        /// default — set it when exposing the API beyond your own machine.
        #[arg(long)]
        root: Option<PathBuf>,
        /// Sync workspaces to a remote `/v1/workspaces/*` endpoint (another server, or the hosted
        /// cloud plane) instead of the local store. Needs `--features remote`.
        #[arg(long, env = "LAKELETO_WORKSPACE_REMOTE")]
        workspace_remote: Option<String>,
        /// Bearer token for `--workspace-remote`.
        #[arg(long, env = "LAKELETO_WORKSPACE_REMOTE_TOKEN", hide_env_values = true)]
        workspace_remote_token: Option<String>,
        /// Keep workspaces, history and cached results under this directory instead of
        /// `$LAKELETO_HOME`. Lets two servers run side by side without sharing a store — and
        /// gives the tray launcher and `serve` a way not to collide over one home.
        #[arg(long, env = "LAKELETO_WORKSPACE_HOME")]
        workspace_home: Option<PathBuf>,
        /// Let the API write NEW tables under this directory (`POST /v1/tables`, and saving a
        /// run as a table). Off by default, when the server creates no tables. A new table never
        /// replaces a file; with `--root`, this directory must be inside it. Deliberately not
        /// read from the environment: a server creates tables only when its command line says so.
        #[arg(long, value_name = "DIR")]
        write_dir: Option<PathBuf>,
        /// Seconds a streamed query (`POST /v1/query` with `stream: true`) waits for a client that
        /// stays connected and reads none of it, before the stream is cut and its place given
        /// back: 1 to 3600. Each of the 16 streams served at once is held at most this long by a
        /// client that stops reading; one that keeps reading, however slowly, is never cut.
        #[arg(long, value_name = "SECONDS", env = "LAKELETO_STREAM_STALL",
              default_value_t = crate::api::STREAM_STALL.as_secs(),
              value_parser = clap::value_parser!(u64).range(
                  crate::api::STREAM_STALL_MIN.as_secs()..=crate::api::STREAM_STALL_MAX.as_secs()))]
        stream_stall: u64,
        /// Seconds a streamed query may take to deliver in all, its client reading or not, before
        /// it is cut and its place given back: 1 to 86400. Unset, as by default, a stream takes as
        /// long as its answer takes: a client that keeps reading, however slowly, keeps its place.
        #[arg(long, value_name = "SECONDS", env = "LAKELETO_STREAM_MAX_TIME",
              value_parser = clap::value_parser!(u64).range(
                  1..=crate::api::STREAM_MAX_TIME_MAX.as_secs()))]
        stream_max_time: Option<u64>,
        /// Send a trace of each `/v1` request, and the engine calls made for it, to this
        /// OpenTelemetry collector over OTLP/HTTP: its base URL (`http://localhost:4318`), or its
        /// `/v1/traces` URL. `https`, or plain `http` to this machine only. A span carries the
        /// route and the status, never a path, a filter value or SQL. Unset, as by default, nothing
        /// is sent. Needs a build with the `otel` feature.
        #[arg(long, value_name = "URL")]
        otlp_endpoint: Option<String>,
    },

    /// Open a file in the embedded SPA: start the server and launch a browser tab. Needs `--features serve`.
    #[cfg(feature = "serve")]
    Open {
        /// File to open (Parquet/CSV) — deep-linked into the UI via `?path=`.
        path: PathBuf,
        #[arg(long, default_value = "127.0.0.1:8080", env = "LAKELETO_ADDR")]
        addr: String,
        #[arg(long, default_value_t = DEFAULT_SCAN)]
        default_scan: usize,
        /// Require this bearer token on `/v1/*`. Env: LAKELETO_TOKEN.
        #[arg(long, env = "LAKELETO_TOKEN", hide_env_values = true)]
        token: Option<String>,
        /// Confine `/v1/*` file access to this directory (reject reads/browse outside it).
        #[arg(long)]
        root: Option<PathBuf>,
    },

    /// Let an AI agent read your tables over the Model Context Protocol, on stdin and stdout:
    /// the tools `list`, `describe`, `preview`, `profile`, `query` and `catalog_ls`, all
    /// read-only. An MCP client starts this command itself. Needs `--features mcp`.
    #[cfg(feature = "mcp")]
    Mcp {
        /// Read only under this directory: anything outside it, and every object-store,
        /// database and catalog reference, is refused. Relative paths are taken from it.
        #[arg(long)]
        root: Option<PathBuf>,
        /// Rows `profile` scans when the call doesn't say.
        #[arg(long, default_value_t = DEFAULT_SCAN)]
        default_scan: usize,
        /// The most rows `preview` and `query` return in one call.
        #[arg(long, default_value_t = crate::mcp::DEFAULT_MAX_ROWS,
              value_parser = clap::builder::RangedU64ValueParser::<usize>::new().range(1..))]
        max_rows: usize,
        /// The most bytes of JSON one call returns; rows past it are left out, and the result
        /// says so.
        #[arg(long, default_value_t = crate::mcp::DEFAULT_MAX_BYTES,
              value_parser = clap::builder::RangedU64ValueParser::<usize>::new().range(1024..))]
        max_bytes: usize,
        /// Seconds a call may run before it is answered with an error. Reading files stops
        /// there; a database query that has started runs on, and its result is dropped.
        #[arg(long, default_value_t = crate::mcp::DEFAULT_TIMEOUT_SECS,
              value_parser = clap::builder::RangedU64ValueParser::<u64>::new().range(1..))]
        timeout: u64,
    },
    /// Serve the tables named here to Flight SQL clients — ADBC (Python, R, Go, Java), JDBC tools,
    /// notebooks — read-only, over gRPC: each statement one `SELECT`, `WITH` or `EXPLAIN` over
    /// them, run by the SQL engine. Needs `--features flight`, which the release binaries have.
    #[cfg(feature = "flight")]
    Flight {
        /// Bind address for the gRPC listener. Loopback by default; any other address needs
        /// --tls-cert and --tls-key, or --plaintext.
        #[arg(long, default_value = "127.0.0.1:50051", env = "LAKELETO_FLIGHT_ADDR")]
        addr: String,
        /// Speak TLS with this certificate chain (PEM, leaf first). Needs --tls-key.
        /// Env: LAKELETO_FLIGHT_TLS_CERT.
        #[arg(
            long,
            value_name = "PEM",
            env = "LAKELETO_FLIGHT_TLS_CERT",
            requires = "tls_key",
            conflicts_with = "plaintext"
        )]
        tls_cert: Option<std::path::PathBuf>,
        /// The private key of --tls-cert (PEM). Env: LAKELETO_FLIGHT_TLS_KEY.
        #[arg(
            long,
            value_name = "PEM",
            env = "LAKELETO_FLIGHT_TLS_KEY",
            requires = "tls_cert",
            hide_env_values = true
        )]
        tls_key: Option<std::path::PathBuf>,
        /// Serve plaintext gRPC on an address other than loopback: for a TLS proxy or tunnel in
        /// front of this server. Without it, such an address needs --tls-cert and --tls-key.
        #[arg(long)]
        plaintext: bool,
        /// Require this token on every call: `authorization: Bearer <token>`, or a login with it
        /// as the password. Env: LAKELETO_TOKEN.
        #[arg(long, env = "LAKELETO_TOKEN", hide_env_values = true)]
        token: Option<String>,
        /// A table to serve, as `name=reference` (repeatable): a path, an object-store URI or a
        /// catalog reference (not a database's, yet). SQL reaches it as `name`.
        #[arg(long = "table", value_name = "NAME=REF", required = true)]
        tables: Vec<String>,
        /// The most rows one statement returns. A result with more is an error, never a short
        /// one.
        #[arg(long, default_value_t = 1_000_000,
              value_parser = clap::builder::RangedU64ValueParser::<usize>::new().range(1..))]
        max_rows: usize,
        /// Seconds a statement may take, from the request that runs it to the end of its fetch
        /// (at most a week).
        #[arg(long, default_value_t = 300,
              value_parser = clap::builder::RangedU64ValueParser::<u64>::new().range(1..=604_800))]
        timeout: u64,
    },
}

/// `lakeleto catalog …`.
#[cfg(feature = "catalog")]
#[derive(Subcommand, Debug)]
pub enum CatalogCmd {
    /// List what is under a reference: the configured catalogs (with no reference, or
    /// `catalog://`), a catalog's namespaces (`catalog://prod/`), or a namespace's namespaces and
    /// tables (`catalog://prod/sales/`). Prints names, types and URIs, never a credential.
    Ls {
        /// What to list: `catalog://`, `catalog://<catalog>/` or `catalog://<catalog>/<namespace>/`.
        reference: Option<String>,
    },
}

/// What a command read, for the OpenLineage events its run is sent as: each input as its
/// reference names it (for a `diff` side at a snapshot, its table), and a check's report with
/// the rules its contract holds the rows to.
#[cfg_attr(not(feature = "openlineage"), allow(dead_code))]
struct Record {
    inputs: Vec<PathBuf>,
    #[cfg(feature = "openlineage")]
    check: Option<(crate::check::CheckReport, crate::lineage::ContractRules)>,
}

impl Record {
    /// What `cmd` was asked to read, named before anything can refuse it, so a run that fails
    /// says what it was for; the command refines it once it has resolved what it reads.
    fn asked(cmd: &Cmd) -> Record {
        Record {
            inputs: asked_inputs(cmd),
            #[cfg(feature = "openlineage")]
            check: None,
        }
    }
}

/// Run the CLI. Returns a process exit code.
pub fn run(cli: Cli) -> Result<i32> {
    #[cfg(feature = "openlineage")]
    let lineage = lineage_for(&cli)?;
    #[cfg(not(feature = "openlineage"))]
    lineage_for(&cli)?;
    let mut record = Record::asked(&cli.cmd);
    let result = run_command(&cli, &mut record);
    #[cfg(feature = "openlineage")]
    if let Some(lineage) = lineage {
        send_lineage(&cli, lineage, &record, &result);
    }
    result
}

/// The command a run is sent to OpenLineage as: `check`, `diff`, an `export` (`head` or `query`
/// writing `--out` to a file), or `serve`, whose exports the server sends.
fn lineage_command(cli: &Cli) -> Option<&'static str> {
    match &cli.cmd {
        Cmd::Check { .. } => Some("check"),
        Cmd::Diff { .. } => Some("diff"),
        Cmd::Head { .. } | Cmd::Query { .. } if cli.out_file().is_some() => Some("export"),
        #[cfg(feature = "serve")]
        Cmd::Serve { .. } => Some("serve"),
        _ => None,
    }
}

/// `--openlineage` on a command that sends nothing is refused, since it could only be a mistake.
/// OPENLINEAGE_URL is not: a scheduler sets it for every command it runs.
fn refuse_lineage_elsewhere(cli: &Cli) -> Result<()> {
    match (&cli.openlineage, lineage_command(cli)) {
        (Some(_), None) => Err(EngineError::Other(format!(
            "--openlineage sends a run of `check`, `diff`, an export (`head` or `query` writing \
             `--out` to a file) or `serve`'s exports, and `{}` is none of them",
            command_name(&cli.cmd)
        ))),
        _ => Ok(()),
    }
}

/// The run to send, if one is asked for: refused before anything is read when `--openlineage`
/// names an endpoint the rule refuses. `serve` sends its own.
#[cfg(feature = "openlineage")]
fn lineage_for(cli: &Cli) -> Result<Option<(crate::lineage::Run, &'static str)>> {
    refuse_lineage_elsewhere(cli)?;
    match lineage_command(cli) {
        None | Some("serve") => Ok(None),
        Some(command) => Ok(crate::lineage::destination(cli.openlineage.as_deref())?
            .map(|to| (crate::lineage::Run::start(to), command))),
    }
}

/// Without the feature, `--openlineage` is refused, naming it; OPENLINEAGE_URL warns, once.
#[cfg(not(feature = "openlineage"))]
fn lineage_for(cli: &Cli) -> Result<()> {
    refuse_lineage_elsewhere(cli)?;
    if cli.openlineage.is_some() {
        return Err(EngineError::missing_feature(
            "send a run to OpenLineage",
            "openlineage",
        ));
    }
    if lineage_command(cli).is_some()
        && std::env::var_os("OPENLINEAGE_URL").is_some_and(|v| !v.is_empty())
    {
        eprintln!(
            "lakeleto: warning: OPENLINEAGE_URL is set, but this build has no `openlineage` \
             feature: no OpenLineage event is sent"
        );
    }
    Ok(())
}

/// Where `serve` sends each `/v1/export`, if anywhere: `--openlineage`, or OPENLINEAGE_URL, by
/// the rule a run of any other command is sent by.
#[cfg(all(feature = "serve", feature = "openlineage"))]
fn serve_lineage(cli: &Cli) -> Result<Option<crate::api::Lineage>> {
    crate::lineage::destination(cli.openlineage.as_deref())
}

/// Without the feature a server sends nothing; [`lineage_for`] has said so.
#[cfg(all(feature = "serve", not(feature = "openlineage")))]
fn serve_lineage(_: &Cli) -> Result<Option<crate::api::Lineage>> {
    Ok(None)
}

/// The lineage server `serve --lineage-from` (or LAKELETO_LINEAGE_FROM) names, which
/// `GET /v1/lineage` asks: refused at start when it is not one, as a bad --openlineage is.
#[cfg(all(feature = "serve", feature = "openlineage"))]
fn serve_lineage_from(cli: &Cli) -> Result<Option<crate::api::LineageFrom>> {
    cli.lineage_from
        .as_deref()
        .map(|from| {
            crate::lineage::read::Server::parse(from)
                .map_err(|why| EngineError::Other(format!("cannot ask --lineage-from: {why}")))
        })
        .transpose()
}

/// Without the feature there is no `--lineage-from`, and a server asks no lineage server.
#[cfg(all(feature = "serve", not(feature = "openlineage")))]
fn serve_lineage_from(_: &Cli) -> Result<Option<crate::api::LineageFrom>> {
    Ok(None)
}

/// The collector `serve --otlp-endpoint` names, held to [`crate::otel::Endpoint`]'s rule.
#[cfg(feature = "otel")]
fn serve_traces(flag: Option<&str>) -> Result<Option<crate::api::Traces>> {
    flag.map(|url| {
        crate::otel::Endpoint::parse(url).map_err(|why| {
            EngineError::Other(format!("cannot send traces to --otlp-endpoint: {why}"))
        })
    })
    .transpose()
}

/// Without the feature, `--otlp-endpoint` is refused, naming it: a server asked for traces it
/// cannot send would otherwise look traced and send nothing.
#[cfg(all(feature = "serve", not(feature = "otel")))]
fn serve_traces(flag: Option<&str>) -> Result<Option<crate::api::Traces>> {
    match flag {
        Some(_) => Err(EngineError::missing_feature(
            "send traces to an OpenTelemetry collector",
            "otel",
        )),
        None => Ok(None),
    }
}

/// Send the run `record` describes, once its result is whole (an export's file in place): START,
/// then COMPLETE, or FAIL for an error. A failed gate, or a diff that found a change, completed.
/// Nothing is sent when an input has no OpenLineage name, and a failure to send changes nothing
/// but a warning on stderr.
#[cfg(feature = "openlineage")]
fn send_lineage(
    cli: &Cli,
    (run, command): (crate::lineage::Run, &'static str),
    record: &Record,
    result: &Result<i32>,
) {
    use crate::lineage::{self, Input, Outcome};
    let ctx = RequestContext::detached();
    let remote = uses_remote(cli);
    let mut inputs = Vec::with_capacity(record.inputs.len());
    for path in &record.inputs {
        let named = path
            .to_str()
            .ok_or_else(|| format!("{} is not UTF-8, so it has no name", path.display()))
            .and_then(|reference| lineage::dataset(&ctx, reference, remote));
        match named {
            Ok(dataset) => inputs.push(Input {
                dataset,
                facets: None,
            }),
            Err(why) => return lineage::warn(&format!("no OpenLineage event is sent: {why}")),
        }
    }
    if let (Some((report, rules)), Some(input)) = (&record.check, inputs.first_mut()) {
        input.facets = Some(lineage::check_facets(report, rules));
    }
    // An export is named for its file, written or not; only a written one is an output.
    let file = match (command, cli.out_file()) {
        ("export", Some(file)) => match lineage::local(file) {
            Ok(dataset) => Some(dataset),
            Err(why) => return lineage::warn(&format!("no OpenLineage event is sent: {why}")),
        },
        _ => None,
    };
    let outputs: Vec<_> = file.iter().filter(|_| result.is_ok()).cloned().collect();
    let outcome = match result {
        Ok(_) => Outcome::Complete,
        Err(_) => Outcome::Fail,
    };
    let job = lineage::Job {
        command,
        named_for: file.as_ref(),
    };
    let events = run.events(&job, &inputs, &outputs, outcome);
    let to = run.destination().shown();
    match run.send(&events) {
        Ok(()) => eprintln!(
            "lakeleto: openlineage: START and {} sent → {to}",
            outcome.event_type()
        ),
        Err(why) => lineage::warn(&format!("OpenLineage events not sent to {to}: {why}")),
    }
}

fn run_command(cli: &Cli, record: &mut Record) -> Result<i32> {
    // A one-shot CLI invocation genuinely has nothing to say about the call: no deadline, no
    // canceller, no tenant. `detached()` names that rather than pretending otherwise — and it
    // is the context on which `RequestContext::check` short-circuits, so threading it through
    // the readers costs a branch here.
    //
    // The obvious upgrade is Ctrl-C cancelling the read instead of killing the process
    // mid-write. That needs a portable signal handler, which std does not have and which is
    // not worth a dependency on the lean default build; when `serve` is compiled in, its
    // tokio signal handling could supply one.
    let ctx = cli.context();
    refuse_unpromoted_elsewhere(cli)?;
    crate::source::set_max_decompressed(cli.max_decompressed);
    #[cfg(feature = "sql")]
    crate::engine::sql::set_sql_memory(cli.sql_memory()?);
    let output = cli.output();
    check_output(
        &cli.cmd,
        output,
        cli.out.is_some(),
        cli.out_file().is_none() && std::io::stdout().is_terminal(),
    )?;
    // Everything a command prints goes through this, so `--out` captures it whole or not at all.
    let mut sink = Sink::open(cli.out_file())?;
    // What the process exits with once the output is whole: 0, or what a command found says.
    let mut code = 0;
    match &cli.cmd {
        Cmd::Schema { path } => {
            let source = source_for(cli, path)?;
            let engine = engines_for(cli)?.resolve(Need::Read(&source))?;
            let schema = engine.schema(&ctx, &source)?;
            write!(sink, "{}", render::schema(&schema, output)?)?;
        }
        Cmd::Head { path, rows } => {
            let source = source_for(cli, path)?;
            let engine = engines_for(cli)?.resolve(Need::Read(&source))?;
            let batch = engine.preview(&ctx, &source, *rows)?;
            // The streaming writer, over a batch already in hand: byte for byte what the buffered
            // renderer prints for the text formats, and the only writer of the binary ones.
            render::stream_rows(RowStream::from_batch(batch), output, &mut sink)?;
        }
        Cmd::Profile { path, scan, fast } => {
            let source = source_for(cli, path)?;
            let engine = engines_for(cli)?.resolve(Need::Read(&source))?;
            // `--fast` selects the footer-statistics path (scan_limit 0).
            let scan_limit = if *fast { 0 } else { *scan };
            let prof = engine.profile(&ctx, &source, scan_limit)?;
            write!(sink, "{}", render::profile(&prof, output)?)?;
        }
        Cmd::Info { path } => {
            let source = source_for(cli, path)?;
            let engine = engines_for(cli)?.resolve(Need::Read(&source))?;
            let schema = engine.schema(&ctx, &source)?;
            let info = render::SourceInfo {
                path: source.display(),
                // With `--remote-url` the server detects the format, so there is none here. A
                // catalog's table is in the format its read reports (`ducklake`, `iceberg`).
                format: (!source.is_unresolved()).then(|| match source.is_catalog() {
                    true => schema.format.clone(),
                    false => source.format.to_string(),
                }),
                engine: engine.name().to_string(),
                // Only a source resolved here is sized here. With `--remote-url` the path is a
                // reference for the server, and a local directory that happens to share its name
                // is somebody else's: walking it would report its size beside the remote schema.
                size_bytes: (!source.is_unresolved())
                    .then(|| crate::source::size_on_disk(&source.path))
                    .flatten(),
                row_count: schema.row_count,
                columns: schema.columns.len(),
                credentials: schema.credentials,
            };
            write!(sink, "{}", render::info(&info, output)?)?;
        }
        Cmd::Engines => {
            write!(sink, "{}", render_engines())?;
            if uses_remote(cli) {
                write!(sink, "{}", render_server(cli, &ctx)?)?;
            }
        }
        #[cfg(feature = "catalog")]
        Cmd::Catalog {
            cmd: CatalogCmd::Ls { reference },
        } => {
            let catalogs = crate::catalog::Catalogs::configured();
            let rows = catalog_ls(&catalogs, &ctx, reference.as_deref())?;
            render::stream_rows(RowStream::from_batch(rows), output, &mut sink)?;
        }
        Cmd::Diff {
            left,
            right,
            fast,
            scan,
            key,
            sample,
            distributions,
            shift_threshold,
            fail_on,
        } => {
            use crate::diff::{DiffOptions, StatsMode};
            // A distribution nobody compares could never be found to shift.
            if !*distributions && fail_on.contains(&crate::diff::FailOn::Distribution) {
                return Err(EngineError::Other(
                    "`--fail-on distribution` needs `--distributions`: without it no distribution \
                     is compared, so it could never fail"
                        .to_string(),
                ));
            }
            // Through a server, every read and query is capped and answered by its own catalog of
            // sources; nothing yet shows a diff made that way comes out whole. Refused rather than
            // trusted until a test does.
            if uses_remote(cli) {
                return Err(EngineError::UnsupportedOperation {
                    engine: "remote".to_string(),
                    op: "diff two tables".to_string(),
                    hint: "run `lakeleto diff` where the tables are: on that machine, or over \
                           paths and object-store URIs this machine can read"
                        .to_string(),
                });
            }
            // A row kind with no key could never be found, so the job it guards could never fail.
            if key.is_empty() {
                use crate::diff::FailOn;
                if let Some(rows) = fail_on.iter().find(|f| {
                    matches!(
                        f,
                        FailOn::AddedRows
                            | FailOn::RemovedRows
                            | FailOn::ChangedRows
                            | FailOn::Rows
                    )
                }) {
                    return Err(EngineError::Other(format!(
                        "`--fail-on {}` needs `--key`: without one no row is compared, so it could \
                         never fail",
                        rows.to_possible_value()
                            .map(|v| v.get_name().to_string())
                            .unwrap_or_default()
                    )));
                }
            } else if cli.engine == EngineChoice::Local {
                return Err(EngineError::Other(
                    "`--key` compares rows in the SQL engine, and `--engine local` reads with none: \
                     drop `--engine local`"
                        .to_string(),
                ));
            }
            let (left, left_at) = diff_side(cli, left)?;
            let (right, right_at) = diff_side(cli, right)?;
            // A side at a snapshot is its table: the dataset is the table, read as it was then.
            record.inputs = vec![left.path.clone(), right.path.clone()];
            let stats = match (*fast, *scan) {
                (true, _) => StatsMode::Footer,
                (false, Some(n)) => StatsMode::Sample(n.get()),
                (false, None) => StatsMode::Auto,
            };
            let report = crate::diff::diff_snapshots(
                &ctx,
                &engines_for(cli)?,
                (&left, left_at.as_ref()),
                (&right, right_at.as_ref()),
                &DiffOptions {
                    stats,
                    key: key.clone(),
                    sample_rows: *sample,
                    distributions: distributions.then_some(*shift_threshold),
                },
            )?;
            let text = match output {
                Output::Json => {
                    serde_json::to_string_pretty(&report)
                        .map_err(|e| EngineError::Other(format!("encode the diff: {e}")))?
                        + "\n"
                }
                Output::Markdown => crate::diff::render_markdown(&report),
                _ => crate::diff::render_text(&report),
            };
            write!(sink, "{text}")?;
            if report.fails(fail_on) {
                code = crate::diff::EXIT_FOUND;
            }
        }
        #[cfg(feature = "sql")]
        Cmd::Checksum { path, columns } => {
            // A server caps what a query returns, and the sum of some rows is no checksum.
            if uses_remote(cli) {
                return Err(EngineError::UnsupportedOperation {
                    engine: "remote".to_string(),
                    op: "read a table's checksum".to_string(),
                    hint: "run `lakeleto checksum` where the table is: on that machine, or over a \
                           path or object-store URI this machine can read"
                        .to_string(),
                });
            }
            let source = source_for(cli, path)?;
            let report = crate::checksum::checksum(&ctx, &engines_for(cli)?, &source, columns)?;
            let text = match output {
                Output::Json => {
                    serde_json::to_string_pretty(&report)
                        .map_err(|e| EngineError::Other(format!("encode the checksum: {e}")))?
                        + "\n"
                }
                _ => crate::checksum::render_text(&report),
            };
            write!(sink, "{text}")?;
        }
        Cmd::Drift {
            path,
            reference,
            fail_on,
        } => {
            // A server's files are its own to walk: `GET /v1/drift` asks it.
            if uses_remote(cli) {
                return Err(EngineError::UnsupportedOperation {
                    engine: "remote".to_string(),
                    op: "read a dataset's drift".to_string(),
                    hint: "run `lakeleto drift` where the files are, or ask the server's \
                           `GET /v1/drift`"
                        .to_string(),
                });
            }
            let name = path.to_string_lossy();
            if crate::source::is_object_uri(&name) {
                return Err(crate::drift::remote_refused(&name));
            }
            let source = resolve_local(cli, path, cli.format.as_deref())?;
            // `--ref` may be typed as a path from here: as its path below the directory, if it is
            // one; otherwise as given, for the dataset's own names to match.
            let reference = reference.as_deref().map(|r| {
                crate::drift::below(&source.path, Path::new(r)).unwrap_or_else(|| r.to_string())
            });
            let report = crate::drift::drift(&ctx, &source, reference.as_deref())?;
            let text = match output {
                Output::Json => {
                    serde_json::to_string_pretty(&report)
                        .map_err(|e| EngineError::Other(format!("encode the drift: {e}")))?
                        + "\n"
                }
                _ => crate::drift::render_text(&report),
            };
            write!(sink, "{text}")?;
            if report.fails(fail_on) {
                code = crate::drift::EXIT_FOUND;
            }
        }
        #[cfg(feature = "observe")]
        Cmd::Observe {
            reference,
            monitor,
            pulse,
            at_now,
        } => {
            use crate::observe;
            // Where and with what token are settled before the table is read.
            let refused = |why: String| EngineError::Other(format!("cannot send to Pulse: {why}"));
            let to = observe::target(pulse.as_deref(), monitor).map_err(refused)?;
            let token = observe::token().map_err(refused)?;
            let source = source_for(cli, Path::new(reference))?;
            let engine = engines_for(cli)?.resolve(Need::Read(&source))?;
            let schema = engine.schema(&ctx, &source)?;
            let files = engine.files(&ctx, &source)?;
            let (sent, not_sent) = observe::observation(&schema, &files, *at_now)
                .map_err(|why| EngineError::Other(format!("nothing sent to Pulse: {why}")))?;
            observe::send(&to, &token, &sent, monitor).map_err(|why| {
                EngineError::Other(format!("Pulse at {} did not take it: {why}", to.shown()))
            })?;
            let report = observe::Report {
                monitor: monitor.clone(),
                pulse: to.shown().to_string(),
                sent,
                not_sent,
            };
            let text = match output {
                Output::Json => {
                    serde_json::to_string_pretty(&report)
                        .map_err(|e| EngineError::Other(format!("encode the report: {e}")))?
                        + "\n"
                }
                _ => observe::render_text(&report),
            };
            write!(sink, "{text}")?;
        }
        #[cfg(feature = "openlineage")]
        Cmd::Lineage { reference } => {
            use crate::lineage::read;
            let from = cli.lineage_from.as_deref().ok_or_else(|| {
                EngineError::Other(format!(
                    "name the server to ask: --lineage-from marquez:<url> or dagron:<url> \
                     (or {})",
                    read::FROM_ENV
                ))
            })?;
            let server = read::Server::parse(from)
                .map_err(|why| EngineError::Other(format!("cannot ask --lineage-from: {why}")))?;
            // Named as the events this machine sends name it; with `--remote-url`, as the
            // server's do, for which a path is the server's own. The refusal names the table as
            // `why` does, never as given: a database URI's password is in that.
            let dataset = crate::lineage::dataset(&ctx, reference, uses_remote(cli))
                .map_err(|why| EngineError::Other(format!("no lineage name: {why}")))?;
            let neighbours = read::lookup(&server, &dataset).map_err(|why| {
                EngineError::Other(format!("lineage from {}: {why}", server.shown()))
            })?;
            let text = match output {
                Output::Json => {
                    serde_json::to_string_pretty(&neighbours)
                        .map_err(|e| EngineError::Other(format!("encode the lineage: {e}")))?
                        + "\n"
                }
                _ => read::render_text(&neighbours, &server.shown()),
            };
            write!(sink, "{text}")?;
        }
        Cmd::Check {
            path,
            baseline,
            update,
            fast,
            max_row_drop,
            max_null_rise,
            max_file_jump,
            max_age,
            contract,
            model,
            allow_unenforced,
            unique_memory,
        } => {
            use crate::check;
            // Through a server a check's counts are one aggregate row, which the server's caps on
            // a result never cut. A contract streams every row, which they would: refused.
            if uses_remote(cli) && contract.is_some() {
                return Err(EngineError::UnsupportedOperation {
                    engine: "remote".to_string(),
                    op: "check a data contract".to_string(),
                    hint: "a server caps the rows it answers with, so a contract would see only \
                           some of them: run `lakeleto check --contract` where the table is"
                        .to_string(),
                });
            }
            // Refused before anything is read: a build without the validator cannot keep the
            // promise `--contract` makes, whatever else the check could do.
            if contract.is_some() && !cfg!(feature = "contracts") {
                return Err(EngineError::missing_feature(
                    "check a data contract",
                    "contracts",
                ));
            }
            let source = source_for(cli, path)?;
            // A contract is read, compiled and resolved before the table is counted, and a
            // database table's refused: either stops the check before it spends a scan.
            let prepared = match contract {
                Some(_) if source.format == crate::source::Format::Database => {
                    return Err(check::database_contract())
                }
                Some(path) => Some(check::prepare_contract(&check::ContractArgs {
                    path: path.clone(),
                    model: model.clone(),
                    allow_unenforced: *allow_unenforced,
                    unique_memory: *unique_memory,
                })?),
                None => None,
            };
            // Read before the table is: a baseline that does not read stops the check before it
            // spends a scan.
            let old = match baseline {
                Some(file) => check::read_baseline(file, *update)?,
                None => None,
            };
            let now = check::now_ms();
            let counting = if *fast {
                check::Counting::Footer
            } else {
                check::Counting::Auto
            };
            let check::Measurement {
                fingerprint: measured,
                engine,
                mut notes,
                listed,
            } = check::measure(&ctx, &engines_for(cli)?, &source, counting, now)?;
            let limits = check::Limits {
                max_row_drop_pct: *max_row_drop,
                max_null_rise_points: *max_null_rise,
                max_file_jump: max_file_jump.unwrap_or(check::DEFAULT_MAX_FILE_JUMP),
                files_asked: max_file_jump.is_some(),
                max_age_ms: *max_age,
            };
            let no_baseline = if baseline.is_some() {
                "no baseline yet: this check writes the first"
            } else {
                "no `--baseline`"
            };
            let (mut gates, schema) =
                check::judge(&measured, old.as_ref(), &limits, now, no_baseline);
            let contract = match &prepared {
                Some(prepared) => {
                    let result = check::run_contract(&ctx, &engines_for(cli)?, &source, prepared)?;
                    gates.push(check::contract_gate(&result));
                    Some(result)
                }
                None => None,
            };
            let status = check::overall(&gates);
            if let Some(base) = &old {
                if base.source != measured.source {
                    notes.push(format!(
                        "the baseline was taken of {}, and this is {}",
                        base.source, measured.source
                    ));
                }
            }
            let mut report = check::CheckReport {
                version: check::REPORT_VERSION,
                engine,
                measured,
                baseline_path: baseline.as_ref().map(|p| p.display().to_string()),
                baseline: old,
                schema,
                gates,
                status,
                baseline_written: false,
                contract,
                notes,
            };
            // A baseline that cannot be written is said in the report, which is still printed,
            // and the check errs: the next run would compare with the old one. Nor is one
            // written whose files went unlisted: it would turn the files gate off for good.
            let mut unwritten = false;
            if *update && status == check::Status::Pass {
                if let Some(file) = baseline {
                    if !listed {
                        report.notes.push(
                            "the baseline was not updated: without the table's files it would \
                             leave the files gate nothing to compare in the checks after it"
                                .to_string(),
                        );
                        unwritten = true;
                    } else if let Err(e) = check::write_baseline(file, &report.measured) {
                        report
                            .notes
                            .push(format!("the baseline could not be written: {e}"));
                        unwritten = true;
                    } else {
                        report.baseline_written = true;
                    }
                }
            }
            #[cfg(feature = "openlineage")]
            {
                let rules = match &prepared {
                    Some(p) => crate::lineage::ContractRules {
                        declared: p.declared_rules(),
                        warn_only: p.warn_only(),
                    },
                    None => crate::lineage::ContractRules::default(),
                };
                record.check = Some((report.clone(), rules));
            }
            let text = match output {
                Output::Json => {
                    serde_json::to_string_pretty(&report)
                        .map_err(|e| EngineError::Other(format!("encode the check: {e}")))?
                        + "\n"
                }
                Output::Junit => check::render_junit(&report),
                _ => check::render_text(&report, now),
            };
            write!(sink, "{text}")?;
            code = report.exit_code();
            if unwritten && code == 0 {
                code = 1;
            }
        }
        Cmd::Query { sql, tables, file } => {
            if cli.engine == EngineChoice::Local {
                return Err(EngineError::UnsupportedOperation {
                    engine: "local".to_string(),
                    op: "run SQL".to_string(),
                    hint: "the local reader has no SQL planner — use `--engine sql` \
                           (build with `--features sql`) or `--engine remote`"
                        .to_string(),
                });
            }
            let named = build_named_sources(cli, tables, file)?;
            let engine = engines_for(cli)?.resolve(Need::Query(&named))?;
            // Streamed, and uncapped: on your own machine a `SELECT *` you typed is a `SELECT *`
            // you meant. With `--output csv|tsv|ndjson|json` the rows reach stdout as the engine
            // produces them, so memory is one batch rather than the whole answer and `| head`
            // starts printing immediately. `--output table` still collects — column widths are a
            // property of every row, so alignment cannot begin before the last one arrives.
            //
            // An engine that cannot produce incrementally takes the trait's default here and
            // behaves exactly as it did before.
            let stream = engine.query_stream(&ctx, sql, &named, None)?;
            render::stream_rows(stream, output, &mut sink)?;
        }
        #[cfg(feature = "parquet-out")]
        Cmd::CreateTable {
            name,
            write_dir,
            sql,
            sql_file,
            tables,
            file,
            check_reports,
            version,
            max_row_drop,
            contract,
            model,
            allow_unenforced,
            unique_memory,
            withdraw,
        } => {
            use crate::table_out::{Origin, OriginTable, WriteDir};
            // A server caps the rows it returns (`query` without a limit gets its default, a
            // preview its ceiling) and the remote engine cannot tell this client when it did, so a
            // table written from a remote result could hold the first rows of an answer under a
            // name that claims the whole of it. The server can tell, so the write belongs there.
            if uses_remote(cli) {
                return Err(EngineError::UnsupportedOperation {
                    engine: "remote".to_string(),
                    op: "write a new table from a remote result".to_string(),
                    hint: "a server caps the rows it returns, so the table could be the first \
                           rows of the answer — write it where the data is: `POST /v1/tables` on \
                           a server started with `--write-dir`, or `lakeleto create-table` on \
                           that machine"
                        .to_string(),
                });
            }
            let wd = WriteDir::open(write_dir)?;
            // Checked before anything is read, so a bad name costs no query.
            wd.target(name)?;
            if let Some(withdraw) = withdraw {
                // A version's name, checked before it is any part of a path.
                if crate::mart::parse_version(withdraw).is_none() {
                    return Err(EngineError::Other(format!(
                        "`{withdraw}` is not a version's name: a version is named \
                         v<YYYYMMDD>T<HHMMSS>Z, as `create-table --version` prints it"
                    )));
                }
                let dir = wd.existing_dir(name).map_err(|e| match e {
                    // Not there at all: no mart of that name.
                    EngineError::Forbidden(_)
                        if !wd.target(name).is_ok_and(|t| t.with_extension("").exists()) =>
                    {
                        EngineError::Other(format!(
                            "there is no mart `{name}` under {}",
                            wd.path().display()
                        ))
                    }
                    e => e,
                })?;
                let mart = crate::mart::Mart::at(&dir).ok_or_else(|| {
                    EngineError::Other(format!(
                        "{} is not a mart, so it has no version to withdraw",
                        dir.display()
                    ))
                })?;
                let withdrawn = mart.withdraw(withdraw)?;
                let latest = mart.latest()?;
                write!(
                    sink,
                    "{}",
                    render_withdrawal(&mart, withdraw, withdrawn, latest.as_deref(), output)?
                )?;
                sink.finish()?;
                return Ok(code);
            }
            let from_file = match sql_file {
                Some(path) => Some(std::fs::read_to_string(path).map_err(|e| {
                    EngineError::Other(format!("--sql-file {}: {e}", path.display()))
                })?),
                None => None,
            };
            // Check reports are the table's rows, read and refused before anything is written.
            let reports = match check_reports.as_slice() {
                [] => None,
                files => Some(crate::check_table::read(files)?),
            };
            let named = match reports {
                Some(_) => Vec::new(),
                None => build_named_sources(cli, tables, file)?,
            };
            let sql = sql
                .as_deref()
                .or(from_file.as_deref())
                .filter(|s| !s.trim().is_empty());
            let from = match &reports {
                Some(reports) => reports.origin(),
                None => Origin::Query {
                    sql: sql.map(str::to_string),
                    tables: named
                        .iter()
                        .map(|n| OriginTable {
                            name: n.name.clone(),
                            path: n.source.display(),
                        })
                        .collect(),
                },
            };
            match sql {
                Some(_) if cli.engine == EngineChoice::Local => {
                    return Err(EngineError::UnsupportedOperation {
                        engine: "local".to_string(),
                        op: "run SQL".to_string(),
                        hint: "the local reader has no SQL planner — use `--engine sql` (build \
                               with `--features sql`) or `--engine remote`, or leave out `--sql` \
                               to copy one table"
                            .to_string(),
                    });
                }
                None if reports.is_none() && named.len() != 1 => {
                    return Err(EngineError::Other(
                        "without `--sql` a new table is a copy of one table — give exactly one, \
                         or the SQL that combines them"
                            .to_string(),
                    ));
                }
                _ => {}
            }
            let engines = engines_for(cli)?;
            // Called again for each name a version tries, since a name taken by another writer is
            // never replaced.
            let rows = || -> Result<RowStream> {
                if let Some(reports) = &reports {
                    return Ok(reports.stream());
                }
                match sql {
                    // Streamed and uncapped, as `query` is: the rows go to disk as the engine
                    // produces them, so memory is one batch however big the table.
                    Some(q) => engines
                        .resolve(Need::Query(&named))?
                        .query_stream(&ctx, q, &named, None),
                    None => {
                        let one = &named[0].source;
                        let engine = engines.resolve(Need::Read(one))?;
                        Ok(RowStream::from_batch(engine.preview(
                            &ctx,
                            one,
                            usize::MAX,
                        )?))
                    }
                }
            };
            if *version {
                use crate::check;
                // A contract is read, compiled and resolved, and the engine that reads every row
                // found, before anything is written: nothing is removed, so a refresh that could
                // never be checked must not leave a version behind.
                let prepared = match contract {
                    Some(_) if !cfg!(feature = "contracts") => {
                        return Err(EngineError::missing_feature(
                            "check a mart's version against a data contract",
                            "contracts",
                        ));
                    }
                    Some(path) => {
                        // What `check::run_contract` asks of the engines for the version it reads,
                        // a local Parquet file, asked here before there is one: it picks the SQL
                        // engine by format alone, so a name stands in for the file.
                        let version_like = [NamedSource {
                            name: "t".to_string(),
                            source: Source::with_format(
                                "version.parquet",
                                crate::source::Format::Parquet,
                            ),
                        }];
                        if crate::diff::exact_engine(&engines, &version_like).is_none() {
                            return Err(EngineError::Other(
                                "`--contract` reads every row of the new version through the SQL \
                                 engine, and `--engine local` runs none: drop `--engine local`"
                                    .to_string(),
                            ));
                        }
                        Some(check::prepare_contract(&check::ContractArgs {
                            path: path.clone(),
                            model: model.clone(),
                            allow_unenforced: *allow_unenforced,
                            unique_memory: *unique_memory,
                        })?)
                    }
                    None => None,
                };
                // The contract is about the version alone, so it reads its rows once, however many
                // times another promotion makes this one check again.
                let mut contract_gate: Option<(check::Gate, crate::mart::ContractRef)> = None;
                let refresh = crate::mart::refresh(&wd, name, rows, from, |mart, v, baseline| {
                    let gates =
                        crate::mart::gates(&ctx, &engines, mart, v, baseline, *max_row_drop)?;
                    let mut checked = crate::mart::Checked::from(gates);
                    if let Some(prepared) = &prepared {
                        let (gate, contract) = match &contract_gate {
                            Some(done) => done.clone(),
                            None => {
                                let source = Source::with_format(
                                    mart.version_path(v),
                                    crate::source::Format::Parquet,
                                );
                                let result =
                                    check::run_contract(&ctx, &engines, &source, prepared)?;
                                let done = (
                                    check::contract_gate(&result),
                                    crate::mart::ContractRef {
                                        id: result.contract,
                                        version: result.version,
                                        model: result.model,
                                    },
                                );
                                contract_gate = Some(done.clone());
                                done
                            }
                        };
                        checked.gates.push(gate);
                        checked.contract = Some(contract);
                    }
                    Ok(checked)
                })?;
                write!(sink, "{}", render_refresh(&refresh, output)?)?;
                code = refresh.exit_code();
            } else {
                let table = wd.write(name, rows()?, from)?;
                write!(sink, "{}", render_new_table(&table, output)?)?;
            }
        }
        #[cfg(feature = "serve")]
        Cmd::Serve {
            addr,
            default_scan,
            token,
            allowed_hosts,
            root,
            workspace_remote,
            workspace_remote_token,
            workspace_home,
            write_dir,
            stream_stall,
            stream_max_time,
            otlp_endpoint,
        } => {
            // Refused before anything else starts, as a bad --openlineage is.
            let traces = serve_traces(otlp_endpoint.as_deref())?;
            let store = workspace_store(workspace_remote, workspace_remote_token, workspace_home)?;
            let write_dir = write_dir
                .as_deref()
                .map(crate::table_out::WriteDir::open)
                .transpose()?;
            crate::api::serve(
                addr,
                EngineRegistry::local(),
                *default_scan,
                None,
                token.clone(),
                canon_root(root)?,
                store,
                write_dir,
                serve_lineage(cli)?,
                serve_lineage_from(cli)?,
                crate::api::StreamLimits::default()
                    .with_stall(std::time::Duration::from_secs(*stream_stall))
                    .with_max_time(stream_max_time.map(std::time::Duration::from_secs)),
                traces,
                allowed_hosts,
            )?;
        }
        #[cfg(feature = "serve")]
        Cmd::Open {
            path,
            addr,
            default_scan,
            token,
            root,
        } => {
            // Absolutize so the server resolves the file regardless of its own working dir: the
            // server is started here, so here is where a relative path was meant.
            let abs = std::fs::canonicalize(path).unwrap_or_else(|_| path.clone());
            let url = crate::link::deep_link(&format!("http://{addr}"), &abs.to_string_lossy())
                .map_err(|why| EngineError::Other(format!("cannot open it: {why}")))?;
            crate::api::serve(
                addr,
                EngineRegistry::local(),
                *default_scan,
                Some(url),
                token.clone(),
                canon_root(root)?,
                None,
                None,
                None,
                None,
                crate::api::StreamLimits::default(),
                None,
                &[],
            )?;
        }
        #[cfg(feature = "mcp")]
        Cmd::Mcp {
            root,
            default_scan,
            max_rows,
            max_bytes,
            timeout,
        } => {
            let limits = crate::mcp::Limits {
                default_scan: *default_scan,
                max_rows: *max_rows,
                max_bytes: *max_bytes,
                timeout: std::time::Duration::from_secs(*timeout),
                timeout_is_a_flag: true,
            };
            let tools = crate::mcp::Tools::new(EngineRegistry::local(), canon_root(root)?, limits);
            crate::mcp::serve_stdio(tools)?;
        }
        #[cfg(feature = "flight")]
        Cmd::Flight {
            addr,
            tls_cert,
            tls_key,
            plaintext,
            token,
            tables,
            max_rows,
            timeout,
        } => {
            // The tables are read where this server runs; a second server between would cap them.
            if uses_remote(cli) {
                return Err(EngineError::UnsupportedOperation {
                    engine: "remote".to_string(),
                    op: "serve Flight SQL".to_string(),
                    hint: "a Flight SQL server reads its tables itself: run `lakeleto flight` \
                           where they are, without `--remote-url`"
                        .to_string(),
                });
            }
            let named = build_named_sources(cli, tables, &None)?;
            let limits = crate::flight::Limits {
                max_rows: *max_rows,
                timeout: std::time::Duration::from_secs(*timeout),
                held_for: crate::flight::HELD_FOR,
            };
            // A certificate or key that cannot be read stops the start.
            let tls = match (tls_cert, tls_key) {
                (Some(cert), Some(key)) => Some(crate::flight::Tls::read(cert, key)?),
                _ => None,
            };
            let flight =
                crate::flight::Flight::new(EngineRegistry::local(), named, limits, token.clone())?;
            crate::flight::serve(addr, flight, tls, *plaintext)?;
        }
    }
    sink.finish()?;
    Ok(code)
}

/// Refuse an output a command cannot give, before anything is read or any file is created.
///
/// The binary formats are rows, so only the commands that print rows take them: a schema, a
/// profile or `info` is a description, which Parquet and Arrow have no shape for. They are also
/// never written to a terminal, where they are noise that can leave it in a strange state, and
/// where nobody asked for bytes: `--out`, a redirect and a pipe all say where they should go.
/// The servers print a log, not a result, and `mcp` speaks its protocol on stdout, so none of
/// them takes `--out`. And a build without `parquet-out` refuses `-o parquet` here, naming the
/// feature, rather than after the read.
fn check_output(cmd: &Cmd, output: Output, out: bool, stdout_is_terminal: bool) -> Result<()> {
    let refuse = |msg: String| Err(EngineError::Other(msg));
    let name = command_name(cmd);
    if out && matches!(name, "serve" | "open" | "mcp" | "flight") {
        return refuse(format!(
            "`{name}` takes no `--out`: it serves until stopped and prints a log, not a result"
        ));
    }
    // A diff is a report with three forms; Markdown is only a diff's.
    if name == "diff" && !matches!(output, Output::Table | Output::Json | Output::Markdown) {
        return refuse(format!(
            "`diff` prints a report: `-o table`, `json` or `markdown`, not `{}`",
            output.name()
        ));
    }
    // Each is a report with two forms.
    if matches!(name, "drift" | "checksum") && !matches!(output, Output::Table | Output::Json) {
        return refuse(format!(
            "`{name}` prints a report: `-o table` or `json`, not `{}`",
            output.name()
        ));
    }
    // Each answers in a report of two forms; `observe` is refused before it posts anything.
    if matches!(name, "lineage" | "observe") && !matches!(output, Output::Table | Output::Json) {
        let what = if name == "lineage" {
            "what a server knows"
        } else {
            "what it posted"
        };
        return refuse(format!(
            "`{name}` prints {what}: `-o table` or `json`, not `{}`",
            output.name()
        ));
    }
    // A check is a report with three forms; JUnit is only a check's.
    if name == "check" && !matches!(output, Output::Table | Output::Json | Output::Junit) {
        return refuse(format!(
            "`check` prints a report: `-o table`, `json` or `junit`, not `{}`",
            output.name()
        ));
    }
    if output == Output::Markdown && name != "diff" {
        return refuse(format!(
            "`-o markdown` is `diff`'s report for a pull request; `{name}` has no Markdown form: \
             use `-o table` or `-o json`"
        ));
    }
    if output == Output::Junit && name != "check" {
        return refuse(format!(
            "`-o junit` is `check`'s report for a CI system; `{name}` has no JUnit form: use \
             `-o table` or `-o json`"
        ));
    }
    if output.is_binary() {
        if !matches!(name, "head" | "query" | "catalog") {
            return refuse(format!(
                "`-o {}` writes rows, from `head`, `query` or `catalog ls`; `{name}` prints a \
                 description, which it has no shape for: use `-o json`",
                output.name()
            ));
        }
        if output == Output::Parquet && !render::WRITES_PARQUET {
            return Err(render::no_parquet_writer());
        }
        if stdout_is_terminal {
            return refuse(format!(
                "`-o {}` is binary, and stdout is a terminal: write it to a file with \
                 `--out <file>`, or redirect it or pipe it to the program that reads it",
                output.name()
            ));
        }
    }
    Ok(())
}

/// A memory limit: `unlimited` (any case), or a size as [`parse_bytes`] reads it, not zero.
///
/// Public so the plane's own `--sql-memory` reads the same spellings as this one.
pub fn parse_memory_limit(s: &str) -> std::result::Result<MemoryLimit, String> {
    if s.trim().eq_ignore_ascii_case("unlimited") {
        return Ok(MemoryLimit::Unlimited);
    }
    match parse_bytes(s)? {
        0 => Err("`0` would refuse every query: use `unlimited` for no limit".into()),
        bytes => Ok(MemoryLimit::Bytes(bytes)),
    }
}

/// A size in bytes: a number, or one with a suffix in powers of 1024 (`K`, `M`, `G`, `T`, each
/// with or without `i` and `B`, in any case): `4096`, `512M`, `8GiB`.
fn parse_bytes(s: &str) -> std::result::Result<u64, String> {
    let s = s.trim();
    let digits = s.find(|c: char| !c.is_ascii_digit()).unwrap_or(s.len());
    let (number, unit) = s.split_at(digits);
    let number: u64 = number.parse().map_err(|_| {
        format!("`{s}` is not a size: a number of bytes, as `4096`, `512M` or `8GiB`")
    })?;
    let shift = match unit.trim().to_ascii_lowercase().as_str() {
        "" | "b" => 0,
        "k" | "kb" | "kib" => 10,
        "m" | "mb" | "mib" => 20,
        "g" | "gb" | "gib" => 30,
        "t" | "tb" | "tib" => 40,
        _ => {
            return Err(format!(
                "`{s}` has an unknown unit: use K, M, G or T (powers of 1024)"
            ))
        }
    };
    number
        .checked_mul(1u64 << shift)
        .ok_or_else(|| format!("`{s}` is more bytes than can be counted"))
}

/// A different 64-bit value on every call, from the random keys std seeds a `HashMap` with: no
/// crate needed for a name that only has to differ from its neighbours.
fn random_suffix() -> u64 {
    use std::hash::{BuildHasher, Hasher};
    std::collections::hash_map::RandomState::new()
        .build_hasher()
        .finish()
}

/// `--unpromoted` reads a mart's unpromoted versions on the machine that holds them. A server
/// never serves one, so a command that serves refuses it, and `--remote-url` reads another
/// machine's, which its server would refuse.
fn refuse_unpromoted_elsewhere(cli: &Cli) -> Result<()> {
    if !cli.unpromoted {
        return Ok(());
    }
    let serves = match &cli.cmd {
        #[cfg(feature = "serve")]
        Cmd::Serve { .. } | Cmd::Open { .. } => true,
        #[cfg(feature = "mcp")]
        Cmd::Mcp { .. } => true,
        #[cfg(feature = "flight")]
        Cmd::Flight { .. } => true,
        _ => false,
    };
    if serves {
        return Err(EngineError::Other(format!(
            "`{} --unpromoted`: a mart's unpromoted version failed its checks or is still being \
             checked, and nothing serves one — read it with the CLI on this machine instead",
            command_name(&cli.cmd)
        )));
    }
    if uses_remote(cli) {
        return Err(EngineError::Other(
            "`--unpromoted` with `--remote-url`: a server never serves a mart's unpromoted \
             version — read it with the CLI on the machine that holds it"
                .to_string(),
        ));
    }
    Ok(())
}

/// `source` resolved as this command reads: under its context, so `--unpromoted` reaches the
/// mart check, with a note on stderr when what it names is an unpromoted version.
fn resolve_local(cli: &Cli, path: &Path, format: Option<&str>) -> Result<Source> {
    let source = Source::resolve_in(
        path,
        format,
        &cli.context(),
        crate::source::RemoteProbe::Ambient,
    )?;
    if cli.unpromoted {
        if let Ok(Some((mart, version, crate::mart::State::Unpromoted))) =
            crate::mart::version_of(&source.path)
        {
            eprintln!(
                "lakeleto: reading {version} of the mart {}, which is NOT promoted: it failed its \
                 checks or is still being checked",
                mart.dir().display()
            );
        }
    }
    Ok(source)
}

/// The subcommand's name as it is typed, for messages.
fn command_name(cmd: &Cmd) -> &'static str {
    match cmd {
        Cmd::Schema { .. } => "schema",
        Cmd::Head { .. } => "head",
        Cmd::Profile { .. } => "profile",
        Cmd::Info { .. } => "info",
        Cmd::Diff { .. } => "diff",
        #[cfg(feature = "sql")]
        Cmd::Checksum { .. } => "checksum",
        Cmd::Drift { .. } => "drift",
        #[cfg(feature = "openlineage")]
        Cmd::Lineage { .. } => "lineage",
        #[cfg(feature = "observe")]
        Cmd::Observe { .. } => "observe",
        Cmd::Check { .. } => "check",
        Cmd::Engines => "engines",
        #[cfg(feature = "catalog")]
        Cmd::Catalog { .. } => "catalog",
        Cmd::Query { .. } => "query",
        #[cfg(feature = "parquet-out")]
        Cmd::CreateTable { .. } => "create-table",
        #[cfg(feature = "serve")]
        Cmd::Serve { .. } => "serve",
        #[cfg(feature = "serve")]
        Cmd::Open { .. } => "open",
        #[cfg(feature = "mcp")]
        Cmd::Mcp { .. } => "mcp",
        #[cfg(feature = "flight")]
        Cmd::Flight { .. } => "flight",
    }
}

/// Where a command's output goes: stdout, or what `--out` names.
enum Sink {
    Stdout(std::io::BufWriter<std::io::Stdout>),
    File(OutFile),
    /// A device, a named pipe, or whatever else is there and is no regular file, such as
    /// `/dev/null`; or a file some process has open, by its descriptor, such as `/dev/stdout`. It
    /// is written to, as a shell redirect would. Renaming a file over it would take it away from
    /// everything else that uses it, which root may do.
    Device(PathBuf, std::io::BufWriter<std::fs::File>),
}

impl Sink {
    /// Stdout when `file` is `None`, else a temporary file beside where it leads, or a device or
    /// an open file as it is.
    fn open(file: Option<&Path>) -> Result<Sink> {
        let Some(dest) = file else {
            return Ok(Sink::Stdout(std::io::BufWriter::new(std::io::stdout())));
        };
        let mut open = std::fs::OpenOptions::new();
        let device = match Place::of(dest).map_err(|e| out_error(dest, e))? {
            #[cfg(unix)]
            Place::Open(number) => descriptor(number),
            // What it has written stays, and what is written now comes after it.
            #[cfg(unix)]
            Place::OpenElsewhere(at) => open.append(true).open(at),
            Place::Path(at) => match std::fs::metadata(&at) {
                Ok(m) if !m.is_file() && !m.is_dir() => open.write(true).open(at),
                _ => return Ok(Sink::File(OutFile::create(&at)?)),
            },
        };
        let device = device.map_err(|e| out_error(dest, e))?;
        Ok(Sink::Device(
            dest.to_path_buf(),
            std::io::BufWriter::new(device),
        ))
    }

    /// The command succeeded: flush stdout or the device, or put the file in place.
    fn finish(self) -> Result<()> {
        match self {
            Sink::Stdout(mut w) => Ok(w.flush()?),
            Sink::File(f) => f.commit(),
            Sink::Device(dest, mut w) => w.flush().map_err(|e| out_error(&dest, e)),
        }
    }
}

impl Write for Sink {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        match self {
            Sink::Stdout(w) => w.write(buf),
            Sink::File(f) => f.writer().write(buf),
            Sink::Device(_, w) => w.write(buf),
        }
    }

    fn flush(&mut self) -> std::io::Result<()> {
        match self {
            Sink::Stdout(w) => w.flush(),
            Sink::File(f) => f.writer().flush(),
            Sink::Device(_, w) => w.flush(),
        }
    }
}

/// What went wrong with `--out`, which it names.
fn out_error(dest: &Path, what: impl std::fmt::Display) -> EngineError {
    EngineError::Other(format!("--out {}: {what}", dest.display()))
}

/// `--out`'s file, written under a temporary name beside its destination and renamed over it only
/// when the command succeeds.
///
/// A failed run removes the temporary file and leaves the destination as it was, which matters
/// most for the binary formats: a Parquet file cut off before its footer is not a shorter file but
/// an unreadable one. Beside the destination because a rename is only atomic within one file
/// system. A run killed outright (Ctrl-C included, as the CLI has no signal handler) still leaves
/// the destination as it was, but the hidden temporary file stays behind.
///
/// On Unix the temporary file is private (0600) from the moment it exists, and at the rename it
/// takes the destination's permission bits, as a destination a shell redirect truncates keeps
/// them: a report made private stays private. A new destination gets what a plain create gives
/// it. Ownership, ACLs and the setuid, setgid and sticky bits are not carried over.
///
/// A symbolic link has been followed before ([`Place::of`]), as a redirect follows it: the file it
/// leads to is replaced or made, and the link stays.
struct OutFile {
    dest: PathBuf,
    tmp: PathBuf,
    file: Option<std::io::BufWriter<std::fs::File>>,
    committed: bool,
    /// The permission bits a file created plainly here gets, the umask applied: what a
    /// destination that does not exist yet is given at the rename.
    #[cfg(unix)]
    created_mode: u32,
}

impl OutFile {
    /// Refuse a directory or a path that names no file, then create the temporary file beside
    /// `dest`.
    fn create(dest: &Path) -> Result<OutFile> {
        OutFile::create_with(dest, random_suffix)
    }

    /// [`OutFile::create`], drawing each temporary name's suffix from `suffix`, which a test
    /// chooses.
    fn create_with(dest: &Path, mut suffix: impl FnMut() -> u64) -> Result<OutFile> {
        let named = |what: String| out_error(dest, what);
        if dest.is_dir() {
            return Err(named("is a directory".to_string()));
        }
        if dest.file_name().is_none() {
            return Err(named("names no file".to_string()));
        }
        // The process ID alone is not a unique name: a run killed before its rename leaves its file
        // behind, and in a container lakeleto is PID 1 on every run, so the next run would find
        // that file and stop. Two containers writing to one volume can both be PID 1 at the same
        // time, too. So the name carries a random suffix, the file is created exclusively, and a
        // name already taken is a reason to draw another, never to delete a file that may be in
        // use. Any other failure, such as a directory that does not exist, is final. The name is
        // the same length whatever the destination is called, so a destination named as long as
        // the file system allows still has a temporary name beside it.
        let mut created = None;
        for _ in 0..8 {
            let tmp = dest.with_file_name(format!(
                ".lakeleto.{}-{:016x}.tmp",
                std::process::id(),
                suffix()
            ));
            match std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&tmp)
            {
                Ok(file) => {
                    created = Some((tmp, file));
                    break;
                }
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
                Err(e) => return Err(named(e.to_string())),
            }
        }
        let (tmp, file) = created
            .ok_or_else(|| named("eight temporary names beside it were all taken".to_string()))?;
        #[cfg_attr(not(unix), allow(unused_mut))]
        let mut out = OutFile {
            dest: dest.to_path_buf(),
            tmp,
            file: Some(std::io::BufWriter::new(file)),
            committed: false,
            #[cfg(unix)]
            created_mode: 0,
        };
        // Built first, so that if this fails the file is removed as the value drops.
        #[cfg(unix)]
        out.make_private().map_err(|e| named(e.to_string()))?;
        Ok(out)
    }

    /// Note what a plain create gave the file, then make it private: no one else reads the output
    /// while it is written, or after a killed run leaves it behind.
    #[cfg(unix)]
    fn make_private(&mut self) -> std::io::Result<()> {
        use std::os::unix::fs::PermissionsExt;
        let file = self.file.as_ref().expect("made private once").get_ref();
        let created = file.metadata()?.permissions().mode() & 0o777;
        file.set_permissions(std::fs::Permissions::from_mode(0o600))?;
        self.created_mode = created;
        Ok(())
    }

    /// Where the output is written until [`OutFile::commit`].
    fn writer(&mut self) -> &mut std::io::BufWriter<std::fs::File> {
        self.file
            .as_mut()
            .expect("written only before it is committed")
    }

    /// Flush the file to disk and rename it over the destination.
    fn commit(mut self) -> Result<()> {
        let named = |what: String| out_error(&self.dest, what);
        let file = self.file.take().expect("committed once");
        let file = file
            .into_inner()
            .map_err(|e| named(e.error().to_string()))?;
        file.sync_all().map_err(|e| named(e.to_string()))?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = match std::fs::metadata(&self.dest) {
                Ok(existing) => existing.permissions().mode() & 0o777,
                Err(_) => self.created_mode,
            };
            file.set_permissions(std::fs::Permissions::from_mode(mode))
                .map_err(|e| named(e.to_string()))?;
        }
        // Closed before the rename, which Windows refuses on a file that is still open.
        drop(file);
        std::fs::rename(&self.tmp, &self.dest).map_err(|e| named(e.to_string()))?;
        self.committed = true;
        Ok(())
    }
}

impl Drop for OutFile {
    fn drop(&mut self) {
        if !self.committed {
            self.file.take();
            let _ = std::fs::remove_file(&self.tmp);
        }
    }
}

/// Canonicalize the optional `--root` confinement dir — it must exist and be a directory, so a
/// typo fails fast at startup rather than silently confining nothing.
#[cfg(any(feature = "serve", feature = "mcp"))]
fn canon_root(root: &Option<PathBuf>) -> Result<Option<PathBuf>> {
    let Some(r) = root else { return Ok(None) };
    let canon = std::fs::canonicalize(r)
        .map_err(|e| EngineError::Other(format!("--root {}: {e}", r.display())))?;
    if !canon.is_dir() {
        return Err(EngineError::Other(format!(
            "--root {} is not a directory",
            r.display()
        )));
    }
    // The server still starts: what it refuses is unchanged, but the operator hears why now.
    if let Some(warning) = crate::confine::startup_warning(&canon) {
        eprintln!("lakeleto: WARNING {warning}");
    }
    Ok(Some(canon))
}

/// Pick the workspace store from the flags: a remote sync target, an explicit local directory, or
/// (the default) the on-disk store under `$LAKELETO_HOME` that `api::serve` builds for itself.
///
/// `--workspace-remote` and `--workspace-home` are mutually exclusive rather than layered: one
/// says "the store is over there", the other says "the store is in this directory", and silently
/// letting one win would put a user's workspaces somewhere they did not ask for.
#[cfg(feature = "serve")]
fn workspace_store(
    remote_url: &Option<String>,
    remote_token: &Option<String>,
    home: &Option<PathBuf>,
) -> Result<Option<std::sync::Arc<dyn crate::workspace::WorkspaceStore>>> {
    if remote_url.is_some() && home.is_some() {
        return Err(EngineError::Other(
            "--workspace-remote and --workspace-home both set: the store is either remote or in \
             a local directory, not both"
                .to_string(),
        ));
    }
    if let Some(dir) = home {
        return Ok(Some(std::sync::Arc::new(crate::workspace::LocalStore::at(
            dir,
        )?)));
    }
    remote_store(remote_url, remote_token)
}

/// Build the `--workspace-remote` store override: a [`RemoteStore`](crate::workspace_remote)
/// syncing the workbench to another `/v1/workspaces/*` server. `None` (the default) keeps the
/// local on-disk store; without `--features remote` the flag is a clear build-feature error.
#[cfg(feature = "serve")]
fn remote_store(
    url: &Option<String>,
    token: &Option<String>,
) -> Result<Option<std::sync::Arc<dyn crate::workspace::WorkspaceStore>>> {
    let Some(url) = url else { return Ok(None) };
    #[cfg(feature = "remote")]
    {
        Ok(Some(std::sync::Arc::new(
            crate::workspace_remote::RemoteStore::new(url.clone(), token.clone()),
        )))
    }
    #[cfg(not(feature = "remote"))]
    {
        let _ = (url, token);
        Err(EngineError::missing_feature(
            "sync workspaces to a remote store",
            "remote",
        ))
    }
}

// ---- engine selection -----------------------------------------------------------------

/// Will this invocation read through the `remote` engine?
///
/// [`engines_for`] builds its remote registry exactly when this says so, so the
/// source-resolution decision below cannot drift from the engine actually selected.
/// It is deliberately *not* `cli.remote_url.is_some()`: `--engine local --remote-url …` reads
/// locally, and handing that a source nothing resolved would be a confusing failure.
fn uses_remote(cli: &Cli) -> bool {
    match cli.engine {
        EngineChoice::Remote => true,
        EngineChoice::Auto => cli.remote_url.is_some(),
        EngineChoice::Local | EngineChoice::Sql => false,
    }
}

/// What a command was asked to read, as its command line names each table: its run's inputs
/// until the command resolves them. Only the commands a run is sent for name any.
fn asked_inputs(cmd: &Cmd) -> Vec<PathBuf> {
    match cmd {
        Cmd::Check { path, .. } | Cmd::Head { path, .. } => vec![path.clone()],
        Cmd::Diff { left, right, .. } => vec![lineage_side(left), lineage_side(right)],
        Cmd::Query { tables, file, .. } => file
            .iter()
            .cloned()
            .chain(
                tables
                    .iter()
                    .filter_map(|spec| spec.split_once('=').map(|(_, p)| PathBuf::from(p))),
            )
            .collect(),
        _ => Vec::new(),
    }
}

/// What a `diff` side reads, before [`diff_side`] has resolved it: a name that is not on disk and
/// ends in a snapshot address is its table. A store table named whole with an `@` is told only by
/// a probe, which this does not send; [`diff_side`]'s answer replaces it.
fn lineage_side(path: &Path) -> PathBuf {
    match path.to_str().and_then(crate::snapshot::split) {
        Some((table, _)) if !path.exists() && !crate::source::is_database_uri(table) => {
            PathBuf::from(table)
        }
        _ => path.to_path_buf(),
    }
}

/// A `diff` side's table, and the snapshot it names when it names one, by
/// [`crate::diff::side`]'s rule, with `--format`, `--json-path` and `--flatten`. A remote engine's
/// sources are the server's to resolve, so an object URI goes to it whole.
/// `--shift-threshold`: a shift above 0 and at most 1.
fn shift_threshold(text: &str) -> std::result::Result<f64, String> {
    match text.parse::<f64>() {
        Ok(t) if t > 0.0 && t <= 1.0 => Ok(t),
        _ => Err(format!(
            "a shift is above 0 and at most 1 (0.1 is a tenth of the values), not `{text}`"
        )),
    }
}

fn diff_side(cli: &Cli, path: &Path) -> Result<(Source, Option<crate::snapshot::SnapshotRef>)> {
    let remote = uses_remote(cli);
    crate::diff::side(path, cli.format.as_deref(), remote, |path, format| {
        let source = if remote {
            Source::unresolved(path, format)?
        } else {
            resolve_local(cli, path, format)?
        };
        with_source_flags(cli, source)
    })
}

/// Turn a command-line path into the [`Source`] the selected engine should be handed.
///
/// This is the whole of the local-vs-remote resolution rule, in one place because every command
/// needs the same answer. **A remote engine resolves its own sources.** [`Source::detect`] is
/// local — it stats the path, walks directories, sniffs magic bytes — so running it for a ref
/// that only the *server* can interpret resolves it against the wrong machine: the command fails
/// on the laptop and never reaches the network. When the read is going out over HTTP the string
/// is therefore passed through opaquely (honouring an explicit `--format`, and otherwise leaving
/// the format for the server to infer) and the peer decides what it names.
///
/// Nothing here knows about any particular scheme or product: *any* opaque string a server
/// understands travels this way, and a plain path that happens to exist on both machines is
/// simply one of them.
fn source_for(cli: &Cli, path: &Path) -> Result<Source> {
    let source = if uses_remote(cli) {
        Source::unresolved(path, cli.format.as_deref())?
    } else {
        resolve_local(cli, path, cli.format.as_deref())?
    };
    with_source_flags(cli, source)
}

/// `source` as the flags that shape any source say: `--json-path` and `--flatten`.
fn with_source_flags(cli: &Cli, source: Source) -> Result<Source> {
    let flatten = match cli.flatten.as_deref() {
        Some(value) => Flatten::parse(value)?,
        None => None,
    };
    source
        .with_json_path(cli.json_path.as_deref())
        .map(|source| source.with_flatten(flatten))
}

/// The engines this invocation reads with, as `--engine` and `--remote-url` choose them.
///
/// - **remote** (`--engine remote`, or `--remote-url` with `--engine auto`): one remote engine
///   answers every request, and the server resolves the sources.
/// - **sql:** DataFusion reads files as well as running SQL.
/// - **local:** the local reader, with no SQL.
/// - **auto:** this build's engines ([`EngineRegistry::local`]).
///
/// Every mode but remote reads a database table with the database engine when the build has one,
/// since it is the only engine that can.
fn engines_for(cli: &Cli) -> Result<EngineRegistry> {
    if uses_remote(cli) {
        let remote = make_remote(cli)?;
        return Ok(EngineRegistry::new(remote.clone())
            .with_sql(remote.clone())
            .with_database(remote));
    }
    Ok(match cli.engine {
        EngineChoice::Local => {
            EngineRegistry::new(std::sync::Arc::new(LocalReaderEngine::default()))
                .with_local_database()
        }
        EngineChoice::Sql => {
            let sql = make_sql()?;
            EngineRegistry::new(sql.clone())
                .with_sql(sql)
                .with_local_database()
        }
        EngineChoice::Auto | EngineChoice::Remote => EngineRegistry::local(),
    })
}

#[cfg(feature = "sql")]
fn make_sql() -> Result<std::sync::Arc<dyn Engine>> {
    Ok(std::sync::Arc::new(
        crate::engine::sql::DataFusionEngine::new(),
    ))
}

#[cfg(not(feature = "sql"))]
fn make_sql() -> Result<std::sync::Arc<dyn Engine>> {
    Err(EngineError::missing_feature("run SQL", "sql"))
}

#[cfg(feature = "remote")]
fn make_remote(cli: &Cli) -> Result<std::sync::Arc<dyn Engine>> {
    Ok(std::sync::Arc::new(remote_engine(cli)?))
}

#[cfg(feature = "remote")]
fn remote_engine(cli: &Cli) -> Result<crate::engine::remote::RemoteEngine> {
    let url = cli.remote_url.clone().ok_or_else(|| {
        EngineError::Remote(
            "no endpoint — pass `--remote-url https://...` or set LAKELETO_REMOTE_URL".to_string(),
        )
    })?;
    Ok(crate::engine::remote::RemoteEngine::new(
        url,
        cli.remote_token.clone(),
    ))
}

#[cfg(not(feature = "remote"))]
fn make_remote(_cli: &Cli) -> Result<std::sync::Arc<dyn Engine>> {
    Err(EngineError::missing_feature(
        "use the remote engine",
        "remote",
    ))
}

// ---- helpers --------------------------------------------------------------------------

/// What `create-table` prints: a summary for a person, or the [`NewTable`] for a program.
///
/// [`NewTable`]: crate::table_out::NewTable
#[cfg(feature = "parquet-out")]
fn render_new_table(table: &crate::table_out::NewTable, output: Output) -> Result<String> {
    let json = |v: std::result::Result<String, serde_json::Error>| {
        v.map(|s| s + "\n")
            .map_err(|e| EngineError::Other(format!("encode the new table: {e}")))
    };
    match output {
        Output::Json => json(serde_json::to_string_pretty(table)),
        Output::Ndjson => json(serde_json::to_string(table)),
        _ => Ok(format!(
            "created table {}\n  path:    {}\n  rows:    {}\n  bytes:   {}\n  columns: {}\n",
            table.name,
            table.path,
            table.rows,
            table.bytes,
            table.columns.join(", ")
        )),
    }
}

/// `create-table --version`'s report: the version, what it was checked against, and whether
/// `@latest` moved to it.
#[cfg(feature = "parquet-out")]
fn render_refresh(refresh: &crate::mart::Refresh, output: Output) -> Result<String> {
    use std::fmt::Write as _;

    use crate::diff::visible;
    use crate::mart::State;

    let json = |v: std::result::Result<String, serde_json::Error>| {
        v.map(|s| s + "\n")
            .map_err(|e| EngineError::Other(format!("encode the refresh: {e}")))
    };
    match output {
        Output::Json => return json(serde_json::to_string_pretty(refresh)),
        Output::Ndjson => return json(serde_json::to_string(refresh)),
        _ => {}
    }
    let t = &refresh.table;
    let mut out = String::new();
    let _ = writeln!(out, "mart      {}", visible(&refresh.mart));
    let _ = writeln!(
        out,
        "version   {}  ({} rows, {} bytes)",
        refresh.version, t.rows, t.bytes
    );
    let _ = writeln!(out, "  path:    {}", visible(&t.path));
    let _ = writeln!(out, "  columns: {}", visible(&t.columns.join(", ")));
    match &refresh.baseline {
        Some(b) => {
            let _ = writeln!(out, "checked   against {b}, what `@latest` resolved to");
        }
        None => {
            let _ = writeln!(out, "checked   against nothing: the mart's first promotion");
        }
    }
    out.push('\n');
    for gate in &refresh.gates {
        let _ = writeln!(
            out,
            "  {:<8} {:<10} {}",
            gate.status.name().to_ascii_uppercase(),
            gate.name.name(),
            visible(&gate.reason)
        );
        if let Some(c) = refresh
            .contract
            .as_ref()
            .filter(|_| gate.name == crate::check::GateName::Contract)
        {
            let _ = writeln!(
                out,
                "  {:<8} {:<10}   contract {} {}, model {}",
                "",
                "",
                visible(&c.id),
                visible(&c.version),
                visible(&c.model)
            );
        }
        for detail in &gate.details {
            let _ = writeln!(out, "  {:<8} {:<10}   {}", "", "", visible(detail));
        }
    }
    out.push('\n');
    let latest = refresh.latest.as_deref().unwrap_or("nothing");
    match refresh.state {
        State::Promoted => {
            let _ = writeln!(
                out,
                "result    PROMOTED (record {}{}): `@latest` is {latest}",
                refresh.record.unwrap_or_default(),
                if refresh.gates.iter().any(|g| g.partial) {
                    ", partially: some contract rules were left unchecked"
                } else {
                    ""
                }
            );
        }
        _ => {
            let _ = writeln!(
                out,
                "result    NOT PROMOTED: `@latest` is still {latest}. The version stays, \
                 unpromoted: read it with `--unpromoted` to see why"
            );
        }
    }
    Ok(out)
}

/// `create-table --withdraw`'s report.
#[cfg(feature = "parquet-out")]
fn render_withdrawal(
    mart: &crate::mart::Mart,
    version: &str,
    withdrawn: bool,
    latest: Option<&str>,
    output: Output,
) -> Result<String> {
    let mart_dir = mart.dir().display().to_string();
    let body = serde_json::json!({
        "mart": mart_dir,
        "version": version,
        "withdrawn": withdrawn,
        "latest": latest,
    });
    let json = |v: std::result::Result<String, serde_json::Error>| {
        v.map(|s| s + "\n")
            .map_err(|e| EngineError::Other(format!("encode the withdrawal: {e}")))
    };
    match output {
        Output::Json => json(serde_json::to_string_pretty(&body)),
        Output::Ndjson => json(serde_json::to_string(&body)),
        _ => Ok(format!(
            "{} {version} of {}\n`@latest` is {}\n",
            if withdrawn {
                "withdrew"
            } else {
                "already withdrawn:"
            },
            crate::diff::visible(&mart_dir),
            latest.unwrap_or("nothing: no promoted version is left")
        )),
    }
}

fn build_named_sources(
    cli: &Cli,
    tables: &[String],
    file: &Option<PathBuf>,
) -> Result<Vec<NamedSource>> {
    let mut out = Vec::new();
    if let Some(path) = file {
        out.push(NamedSource {
            name: "t".to_string(),
            source: source_for(cli, path)?,
        });
    }
    for spec in tables {
        let (name, path) = spec.split_once('=').ok_or_else(|| {
            EngineError::Other(format!("bad --table `{spec}` (expected name=path)"))
        })?;
        out.push(NamedSource {
            name: name.to_string(),
            source: source_for(cli, Path::new(path))?,
        });
    }
    if out.is_empty() {
        return Err(EngineError::Other(
            "no tables — pass `--file path` or `--table name=path`".to_string(),
        ));
    }
    Ok(out)
}

/// State of an engine backend, as shown by `lakeleto engines`.
enum CapState {
    /// Compiled in and functional.
    On,
    /// A real engine, gated behind a cargo feature that isn't enabled in this binary.
    Off,
    /// A feature flag that exists but wires nothing — the door is held open, not walked through.
    /// Distinguished from [`CapState::Off`] because "rebuild with --features x" is bad advice for
    /// a flag that would still do nothing afterwards, and not called "planned", because nothing is.
    Inert,
}

/// `lakeleto catalog ls`: the configured catalogs (name, type, URI), or what is under a catalog or
/// a namespace (name, kind, reference), as rows the `-o` formats all print.
#[cfg(feature = "catalog")]
fn catalog_ls(
    catalogs: &crate::catalog::Catalogs,
    ctx: &RequestContext,
    reference: Option<&str>,
) -> Result<crate::engine::RowBatch> {
    use std::sync::Arc;

    use arrow_array::{ArrayRef, RecordBatch, StringArray};
    use arrow_schema::{DataType, Field, Schema};

    let reference = match reference {
        None => crate::catalog::CatalogRef::root(),
        Some(r) => crate::catalog::CatalogRef::parse(r)?,
    };
    let columns: [(&str, Vec<String>); 3] = if reference.catalog().is_none() {
        let configs = catalogs.configs()?;
        [
            (
                "name",
                configs.iter().map(|c| c.name().to_string()).collect(),
            ),
            (
                "type",
                configs.iter().map(|c| c.kind().to_string()).collect(),
            ),
            (
                "uri",
                // A DuckLake's is its database, shown without its password.
                configs
                    .iter()
                    .map(|c| match (c.uri(), c.get("metadata")) {
                        (Some(uri), _) => uri.to_string(),
                        (None, Some(db)) => crate::source::redact_uri_password(db).into_owned(),
                        (None, None) => String::new(),
                    })
                    .collect(),
            ),
        ]
    } else {
        let listing = catalogs.list(ctx, &reference)?;
        if listing.truncated {
            eprintln!(
                "lakeleto: {} holds more than {} entries; showing the first",
                listing.listing.dir,
                listing.listing.entries.len()
            );
        }
        let entries = &listing.listing.entries;
        [
            ("name", entries.iter().map(|e| e.name.clone()).collect()),
            (
                "kind",
                entries
                    .iter()
                    .map(|e| {
                        if e.kind == "dir" {
                            "namespace"
                        } else {
                            "table"
                        }
                        .to_string()
                    })
                    .collect(),
            ),
            (
                "reference",
                entries.iter().map(|e| e.path.clone()).collect(),
            ),
        ]
    };
    let schema = Arc::new(Schema::new(
        columns
            .iter()
            .map(|(name, _)| Field::new(*name, DataType::Utf8, false))
            .collect::<Vec<_>>(),
    ));
    let arrays: Vec<ArrayRef> = columns
        .into_iter()
        .map(|(_, values)| Arc::new(StringArray::from(values)) as ArrayRef)
        .collect();
    let batch = RecordBatch::try_new(schema.clone(), arrays).map_err(EngineError::arrow)?;
    Ok(crate::engine::RowBatch {
        schema,
        batches: vec![batch],
    })
}

/// `lakeleto engines`: a row for every backend this build has or could have, saying whether it is
/// compiled in and what it reads, then the legend for the marks.
fn render_engines() -> String {
    let mut out = String::from("Lakeleto engine backends:\n\n");

    // The format lists come from the same helpers the engines' `capabilities()` use, so this
    // command and `GET /v1/engines` cannot disagree about what the build can read.
    let formats = crate::engine::readable_formats().join(", ");
    out.push_str(&cap_line(LocalReaderEngine::LABEL, &formats, CapState::On));
    // The SQL engine's own list, not the local reader's: they answer different questions (today
    // with the same formats), and this row has to match what `DataFusionEngine::capabilities`
    // reports.
    out.push_str(&cap_line(
        "sql (DataFusion)",
        &format!(
            "{} + read-only SQL",
            crate::engine::sql_readable_formats().join(", ")
        ),
        feature_state(cfg!(feature = "sql")),
    ));
    // Named by the CONTRACT rather than by any one server, because that is what the engine
    // binds to: a `lakeleto serve` speaks all of it, and a hosted plane may speak part of it —
    // an unserved route just answers 404/501 with the server's own message. `scan` (the grid's
    // filter → sort → window) is unimplemented on this engine, hence the exclusion.
    out.push_str(&cap_line(
        "remote (any `/v1/*` server)",
        "schema/profile/preview/SQL over HTTP (rows as Arrow IPC); no grid windowing",
        feature_state(cfg!(feature = "remote")),
    ));
    out.push_str(&cap_line(
        "iceberg (reader)",
        "iceberg tables (current-snapshot Parquet)",
        feature_state(cfg!(feature = "iceberg")),
    ));
    out.push_str(&cap_line(
        "delta (reader)",
        "delta lake tables (log and checkpoints)",
        feature_state(cfg!(feature = "delta")),
    ));
    // The file formats the local reader opens, read as objects. (An Iceberg or Delta table in a
    // store is its own reader's to list.)
    out.push_str(&cap_line(
        "object-store (s3/gs/az)",
        "remote parquet, csv, tsv, json and arrow via your own creds",
        feature_state(cfg!(feature = "object-store")),
    ));
    out.push_str(&cap_line(
        "catalog (Iceberg REST)",
        "catalog:// tables, with the credentials the catalog vends",
        feature_state(cfg!(feature = "catalog")),
    ));
    // The BYO-database connectors. Listed per backend rather than as one "database" row because
    // each is its own cargo feature and a lean build can carry any subset of them.
    out.push_str(&cap_line(
        "sqlite (read-only)",
        "sqlite files + connection URIs",
        feature_state(cfg!(feature = "sqlite")),
    ));
    out.push_str(&cap_line(
        "postgres (read-only)",
        "postgres:// connections",
        feature_state(cfg!(feature = "postgres")),
    ));
    out.push_str(&cap_line(
        "mysql (read-only)",
        "mysql:// connections",
        feature_state(cfg!(feature = "mysql")),
    ));
    // ROADMAP Phase 5 records this as deliberately not built, and the flag as kept, inert:
    // `--features duckdb` compiles and wires nothing, and this row is what keeps that from being
    // silent.
    out.push_str(&cap_line(
        "duckdb",
        "not built — the `sql` (DataFusion) engine covers this",
        CapState::Inert,
    ));
    out.push_str(
        "\nLegend: ✓ available · · not compiled (rebuild with the named --features) · ○ inert \
         (the feature flag exists but wires nothing).\n\
         The UI binds to the `Engine` trait, so every backend is interchangeable.\n",
    );
    out
}

/// What the server `--remote-url` names says it runs, as its `GET /v1/engines` answers.
#[cfg(feature = "remote")]
fn render_server(cli: &Cli, ctx: &RequestContext) -> Result<String> {
    let remote = remote_engine(cli)?;
    let server = remote.server(ctx)?;
    Ok(server_listing(remote.endpoint(), &server))
}

#[cfg(not(feature = "remote"))]
fn render_server(cli: &Cli, _ctx: &RequestContext) -> Result<String> {
    make_remote(cli).map(|_| String::new())
}

/// The server's part of `lakeleto engines`: its version, its protocol and whether this client
/// speaks it, and a row per engine.
#[cfg(feature = "remote")]
fn server_listing(endpoint: &str, server: &crate::engine::remote::ServerInfo) -> String {
    use crate::protocol::{compatible, PROTOCOL_VERSION};
    let protocol = match server.protocol.as_deref() {
        Some(version) if compatible(version) => version.to_string(),
        Some(version) => format!(
            "{version} (this client speaks {PROTOCOL_VERSION}: a different major, so its routes \
             may not mean what this client expects)"
        ),
        None => "unversioned (the server predates protocol 1.0)".to_string(),
    };
    let mut out = format!(
        "\nThe server at {endpoint}:\n\n  version : {}\n  protocol: {protocol}\n\n",
        server.version.as_deref().unwrap_or("unknown"),
    );
    // A server that predates the list names only its read engine.
    let engines = match server.engines.as_slice() {
        [] => std::slice::from_ref(&server.engine),
        engines => engines,
    };
    for engine in engines {
        let mut reads = engine.formats.join(", ");
        if engine.sql {
            reads.push_str(" + read-only SQL");
        }
        out.push_str(&cap_line(&engine.engine, &reads, CapState::On));
    }
    out
}

/// `cfg!(feature = ...)` -> the state its row should render in.
fn feature_state(compiled: bool) -> CapState {
    if compiled {
        CapState::On
    } else {
        CapState::Off
    }
}

/// One row of `lakeleto engines`: the state's mark, the backend's name, what it reads, and a note
/// when it is not compiled in or is inert.
fn cap_line(name: &str, formats: &str, state: CapState) -> String {
    let (mark, note) = match state {
        CapState::On => ("✓", ""),
        CapState::Off => ("·", " (not compiled)"),
        CapState::Inert => ("○", " (inert — the feature flag wires nothing)"),
    };
    format!("  {mark} {name:<32} reads: {formats}{note}\n")
}

#[cfg(test)]
mod tests {
    use super::*;

    /// What `diff` reads `<name>@<snapshot>` as, for the names whose telling takes no request:
    /// a path that exists is itself, as are a database URI, a ref a remote engine resolves, and a
    /// store object named with a format that keeps no snapshot. (A store name the probes tell is
    /// tested against a stand-in store, in `tests/object_store_delta.rs`.)
    #[test]
    fn a_diff_side_names_a_snapshot_only_where_its_whole_name_is_nothing() {
        use crate::snapshot::SnapshotRef;
        let dir = tempfile::tempdir().unwrap();
        let there = dir.path().join("there@2");
        std::fs::write(&there, "id\n1\n").unwrap();
        let gone = dir.path().join("gone@2");
        let side = |argv: &[&str], name: &str| {
            let mut args = vec!["lakeleto"];
            args.extend_from_slice(argv);
            args.extend(["diff", name, name]);
            let cli = Cli::try_parse_from(&args).unwrap();
            diff_side(&cli, Path::new(name))
                .map(|(source, at)| (source.path.to_string_lossy().into_owned(), at))
        };
        let (there, gone) = (there.to_str().unwrap(), gone.to_str().unwrap());
        assert_eq!(
            side(&["--format", "csv"], there).unwrap(),
            (there.to_string(), None)
        );
        assert_eq!(
            side(&["--format", "csv"], gone).unwrap(),
            (
                gone.trim_end_matches("@2").to_string(),
                Some(SnapshotRef::Id(2))
            )
        );
        let database = "sqlite:///nowhere.db?table=t@2";
        assert_eq!(side(&[], database).unwrap(), (database.to_string(), None));
        let object = "s3://bucket/data@7";
        for argv in [
            &["--remote-url", "http://127.0.0.1:9"][..],
            &["--format", "csv"][..],
            &["--format", "parquet"][..],
        ] {
            assert_eq!(
                side(argv, object).unwrap(),
                (object.to_string(), None),
                "{argv:?}"
            );
        }
    }

    /// `serve --stream-max-time` is unset unless given, and takes 1 to 86400: a stream has no most
    /// time unless the operator gives it one.
    #[cfg(feature = "serve")]
    #[test]
    fn a_stream_has_no_most_time_unless_given_and_at_most_a_day() {
        let most = |extra: &[&str]| {
            let mut argv = vec!["lakeleto", "serve"];
            argv.extend_from_slice(extra);
            Cli::try_parse_from(&argv).map(|cli| match cli.cmd {
                Cmd::Serve {
                    stream_max_time, ..
                } => stream_max_time,
                _ => panic!("not a serve"),
            })
        };
        assert_eq!(most(&[]).unwrap(), None);
        assert_eq!(most(&["--stream-max-time", "1"]).unwrap(), Some(1));
        assert_eq!(most(&["--stream-max-time", "86400"]).unwrap(), Some(86_400));
        for refused in ["0", "86401", "-1", "1h"] {
            assert!(
                most(&["--stream-max-time", refused]).is_err(),
                "--stream-max-time {refused} was taken"
            );
        }
    }

    /// `serve --allowed-host` lists no name unless given, and takes several, repeated or
    /// separated by commas.
    #[cfg(feature = "serve")]
    #[test]
    fn allowed_hosts_are_none_unless_given_and_repeat() {
        let names = |extra: &[&str]| {
            let mut argv = vec!["lakeleto", "serve"];
            argv.extend_from_slice(extra);
            match Cli::try_parse_from(&argv).unwrap().cmd {
                Cmd::Serve { allowed_hosts, .. } => allowed_hosts,
                _ => panic!("not a serve"),
            }
        };
        if std::env::var_os("LAKELETO_ALLOWED_HOSTS").is_none() {
            assert!(names(&[]).is_empty());
        }
        assert_eq!(
            names(&["--allowed-host", "a.internal", "--allowed-host", "b,c"]),
            ["a.internal", "b", "c"]
        );
    }

    /// `serve --stream-stall` is 60 seconds unless given, and takes 1 to 3600: a stalled reader
    /// holds its stream's place until the stall time is up, so there is no "never".
    #[cfg(feature = "serve")]
    #[test]
    fn the_stream_stall_is_a_minute_unless_given_and_held_to_an_hour() {
        let stall = |extra: &[&str]| {
            let mut argv = vec!["lakeleto", "serve"];
            argv.extend_from_slice(extra);
            Cli::try_parse_from(&argv).map(|cli| match cli.cmd {
                Cmd::Serve { stream_stall, .. } => stream_stall,
                _ => panic!("not a serve"),
            })
        };
        assert_eq!(stall(&[]).unwrap(), 60);
        assert_eq!(stall(&["--stream-stall", "5"]).unwrap(), 5);
        assert_eq!(stall(&["--stream-stall", "1"]).unwrap(), 1);
        assert_eq!(stall(&["--stream-stall", "3600"]).unwrap(), 3600);
        for refused in ["0", "3601", "-1", "1m"] {
            assert!(
                stall(&["--stream-stall", refused]).is_err(),
                "--stream-stall {refused} was taken"
            );
        }
    }

    /// The `--unique-memory` default the help shows is the library's.
    #[test]
    fn the_unique_memory_default_is_the_library_budget() {
        let cli =
            Cli::try_parse_from(["lakeleto", "check", "t.csv", "--contract", "c.yaml"]).unwrap();
        let Cmd::Check { unique_memory, .. } = cli.cmd else {
            panic!("not a check");
        };
        assert_eq!(unique_memory, crate::check::DEFAULT_UNIQUE_MEMORY);
    }

    /// `lakeleto engines` has a row for the catalog backend, which says whether this build has it.
    #[test]
    fn engines_lists_the_catalog_backend_as_this_build_has_it() {
        let listing = render_engines();
        let row = listing
            .lines()
            .find(|l| l.contains("catalog (Iceberg REST)"))
            .unwrap_or_else(|| panic!("no catalog row in:\n{listing}"));
        assert_eq!(
            row.contains("(not compiled)"),
            !cfg!(feature = "catalog"),
            "{row}"
        );
    }

    /// `lakeleto engines` says what each row is: the inert `duckdb` flag as inert, not planned,
    /// since nothing is; the local engine by the label `/v1/engines` gives it rather than by
    /// crates; and the object-store row by every file format it reads, not two of them.
    #[test]
    fn engines_names_each_backend_for_what_it_is() {
        let listing = render_engines();
        let row = |name: &str| {
            listing
                .lines()
                .find(|l| l.contains(name))
                .unwrap_or_else(|| panic!("no {name} row in:\n{listing}"))
                .to_string()
        };
        assert!(!listing.contains("planned"), "{listing}");
        assert!(row("duckdb").ends_with("(inert — the feature flag wires nothing)"));
        assert!(listing.contains("○ inert (the feature flag exists but wires nothing)"));
        assert!(row("local (built-in reader)").contains("json, arrow"));
        let remote = row("object-store (s3/gs/az)");
        for format in ["parquet", "csv", "tsv", "json", "arrow"] {
            assert!(remote.contains(format), "{format} missing from {remote}");
        }
    }

    /// Every mode but remote reads a database table with the database engine, the only one that
    /// can: `lakeleto head 'sqlite:///x.db?table=t'` used to reach the file reader, and
    /// `lakeleto query` over one the SQL engine, and neither reads a database. (`--engine local`
    /// runs no SQL, so `query` refuses it before asking for an engine.)
    #[test]
    #[cfg(feature = "sqlite")]
    fn a_database_table_goes_to_the_database_engine_in_every_local_mode() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("x.db");
        std::fs::File::create(&db).unwrap();
        let uri = format!("sqlite://{}?table=t", db.display());
        let mut modes = vec!["auto", "local"];
        if cfg!(feature = "sql") {
            modes.push("sql");
        }
        for mode in modes {
            let cli = Cli::try_parse_from(["lakeleto", "--engine", mode, "head", &uri]).unwrap();
            let source = source_for(&cli, Path::new(&uri)).unwrap();
            assert_eq!(source.format, crate::source::Format::Database, "{mode}");
            let engines = engines_for(&cli).unwrap();
            let read = engines.resolve(Need::Read(&source)).unwrap();
            assert_eq!(read.name(), "database", "{mode}");
            if mode == "local" {
                continue;
            }
            let tables = [NamedSource {
                name: "t".to_string(),
                source,
            }];
            let query = engines.resolve(Need::Query(&tables)).unwrap();
            assert_eq!(query.name(), "database", "{mode}");
        }
    }

    /// `create-table` through a remote engine is refused before anything is sent: a server caps
    /// the rows it returns without telling the remote engine, so the table could be the answer's
    /// first rows. Port 1 is closed, so a request would fail differently; and nothing is written.
    #[cfg(feature = "parquet-out")]
    #[test]
    fn create_table_refuses_a_remote_result_that_could_be_capped() {
        let dir = tempfile::tempdir().unwrap();
        let wd = dir.path().to_str().unwrap();
        let csv = concat!(env!("CARGO_MANIFEST_DIR"), "/examples/people.csv");
        for extra in [&["--sql", "SELECT * FROM t"][..], &[][..]] {
            for engine in [
                &["--remote-url", "http://127.0.0.1:1"][..],
                &["--engine", "remote"],
            ] {
                let mut argv = vec!["lakeleto"];
                argv.extend_from_slice(engine);
                argv.extend_from_slice(&["create-table", "t", "--write-dir", wd, "--file", csv]);
                argv.extend_from_slice(extra);
                let err = run(Cli::try_parse_from(&argv).unwrap()).unwrap_err();
                assert!(
                    matches!(&err, EngineError::UnsupportedOperation { engine, .. } if engine == "remote"),
                    "{argv:?}: {err}"
                );
            }
        }
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
    }

    /// `--check-report` takes one or more files in place of the tables a new table is made from,
    /// and nothing else that says what its rows are. A file that is not a report is refused by its
    /// name before anything is written.
    #[cfg(feature = "parquet-out")]
    #[test]
    fn check_reports_take_the_place_of_the_tables_a_new_table_is_made_from() {
        let parse = |extra: &[&str]| {
            let mut argv = vec!["lakeleto", "create-table", "dq/checks", "--write-dir", "wd"];
            argv.extend_from_slice(&["--check-report", "a.json", "b.json"]);
            argv.extend_from_slice(extra);
            Cli::try_parse_from(&argv)
        };
        let Cmd::CreateTable { check_reports, .. } = parse(&[]).unwrap().cmd else {
            panic!("not create-table")
        };
        assert_eq!(
            check_reports,
            [PathBuf::from("a.json"), PathBuf::from("b.json")]
        );
        for clash in [
            &["--sql", "SELECT 1"][..],
            &["--sql-file", "q.sql"],
            &["--table", "t=x.csv"],
            &["--file", "x.csv"],
            &["--withdraw", "v20261129T000000Z"],
        ] {
            let err = parse(clash).unwrap_err().to_string();
            assert!(err.contains("cannot be used with"), "{clash:?}: {err}");
        }
        let dir = tempfile::tempdir().unwrap();
        let wd = dir.path().join("wd");
        std::fs::create_dir(&wd).unwrap();
        let baseline = dir.path().join("orders.baseline.json");
        std::fs::write(&baseline, r#"{"version": 1, "taken_ms": 1}"#).unwrap();
        let err = run(Cli::try_parse_from([
            "lakeleto".as_ref(),
            "create-table".as_ref(),
            "dq/checks".as_ref(),
            "--version".as_ref(),
            "--write-dir".as_ref(),
            wd.as_os_str(),
            "--check-report".as_ref(),
            baseline.as_os_str(),
        ])
        .unwrap())
        .unwrap_err()
        .to_string();
        assert!(
            err.contains("orders.baseline.json") && err.contains("is a baseline"),
            "{err}"
        );
        assert_eq!(std::fs::read_dir(&wd).unwrap().count(), 0);
    }

    /// `query` runs on the engine `--engine` chooses. `--engine local` has none, and refuses
    /// before it reads anything; `auto` runs it when the build has the SQL engine.
    #[test]
    fn query_runs_on_the_chosen_engine_and_local_refuses_it() {
        let csv = concat!(env!("CARGO_MANIFEST_DIR"), "/examples/people.csv");
        let query = |mode: &str| {
            run(Cli::try_parse_from([
                "lakeleto",
                "--engine",
                mode,
                "-o",
                "csv",
                "query",
                "--file",
                csv,
                "SELECT count(*) AS n FROM t",
            ])
            .unwrap())
        };
        let err = query("local").unwrap_err().to_string();
        assert!(err.contains("no SQL planner"), "{err}");
        let auto = query("auto");
        assert_eq!(auto.is_ok(), cfg!(feature = "sql"), "{auto:?}");
        if let Err(e) = auto {
            assert!(!e.to_string().contains("no SQL planner"), "{e}");
            assert!(e.to_string().contains("`sql`"), "{e}");
        }
    }

    /// `--engine local` reads files with the local reader and runs no SQL; `auto` runs SQL when
    /// the build has the engine for it.
    #[test]
    fn the_engine_flag_chooses_the_read_engine_and_whether_sql_runs() {
        let engines = |mode: &str| {
            engines_for(&Cli::try_parse_from(["lakeleto", "--engine", mode, "engines"]).unwrap())
                .unwrap()
        };
        let local = engines("local");
        assert_eq!(local.read_engine().name(), "local");
        assert!(!local.has_sql());
        let auto = engines("auto");
        assert_eq!(auto.read_engine().name(), "local");
        assert_eq!(auto.has_sql(), cfg!(feature = "sql"));
        let sql =
            engines_for(&Cli::try_parse_from(["lakeleto", "--engine", "sql", "engines"]).unwrap());
        assert_eq!(sql.is_ok(), cfg!(feature = "sql"));
        match sql {
            Ok(sql) => {
                assert_eq!(sql.read_engine().name(), "sql");
                assert!(sql.has_sql());
            }
            Err(e) => assert!(e.to_string().contains("`sql`"), "{e}"),
        }
    }

    /// A build without the remote engine says so when asked to list a server, rather than list
    /// nothing.
    #[test]
    #[cfg(not(feature = "remote"))]
    fn listing_a_server_names_the_feature_this_build_lacks() {
        let cli =
            Cli::try_parse_from(["lakeleto", "--remote-url", "http://127.0.0.1:1", "engines"])
                .unwrap();
        let err = run(cli).unwrap_err().to_string();
        assert!(err.contains("`remote`"), "{err}");
    }

    /// The server's part of `lakeleto engines` names its version and protocol, says when this
    /// client speaks another major or the server predates versioning, and lists every engine.
    #[test]
    #[cfg(feature = "remote")]
    fn the_server_listing_names_its_protocol_and_every_engine() {
        let server = |protocol: serde_json::Value, engines: serde_json::Value| {
            let info: crate::engine::remote::ServerInfo =
                serde_json::from_value(serde_json::json!({
                    "version": "0.4.0",
                    "protocol": protocol,
                    "engine": { "engine": "reader", "formats": ["parquet", "csv"], "sql": false,
                                "profile": true, "remote": false },
                    "engines": engines,
                    "sql_available": true,
                }))
                .unwrap();
            server_listing("http://lake:7878", &info)
        };
        let both = serde_json::json!([
            { "engine": "reader", "formats": ["parquet", "csv"], "sql": false,
              "profile": true, "remote": false },
            { "engine": "sql (DataFusion)", "formats": ["parquet"], "sql": true,
              "profile": true, "remote": false },
        ]);

        let listing = server("1.0".into(), both.clone());
        assert!(
            listing.contains("The server at http://lake:7878:"),
            "{listing}"
        );
        assert!(listing.contains("version : 0.4.0\n"), "{listing}");
        assert!(listing.contains("protocol: 1.0\n"), "{listing}");
        let rows: Vec<&str> = listing.lines().filter(|l| l.contains("reads:")).collect();
        assert_eq!(rows.len(), 2, "{listing}");
        assert!(rows[0].contains("reader") && rows[0].ends_with("reads: parquet, csv"));
        assert!(
            rows[1].ends_with("reads: parquet + read-only SQL"),
            "{}",
            rows[1]
        );

        let later = server("1.4".into(), both.clone());
        assert!(
            later.contains("protocol: 1.4\n"),
            "a later minor only adds: {later}"
        );
        let other = server("2.0".into(), both);
        assert!(
            other.contains(&format!(
                "protocol: 2.0 (this client speaks {}",
                crate::protocol::PROTOCOL_VERSION
            )),
            "{other}"
        );
        // A server from before versioning, and before the engine list: its read engine stands in.
        let old = server(serde_json::Value::Null, serde_json::json!([]));
        assert!(old.contains("protocol: unversioned"), "{old}");
        assert_eq!(
            old.lines().filter(|l| l.contains("reads:")).count(),
            1,
            "{old}"
        );
    }

    /// [`Cli::output`]: `-o` first, then `--out`'s extension, then `table`.
    #[test]
    fn the_format_is_o_then_the_out_extension_then_table() {
        let output = |args: &[&str]| {
            let mut argv = vec!["lakeleto"];
            argv.extend_from_slice(args);
            Cli::try_parse_from(argv).unwrap().output()
        };
        assert_eq!(output(&["head", "t.csv"]), Output::Table);
        assert_eq!(
            output(&["head", "t.csv", "--out", "r.parquet"]),
            Output::Parquet
        );
        assert_eq!(
            output(&["head", "t.csv", "--out", "r.arrow"]),
            Output::Arrow
        );
        assert_eq!(
            output(&["head", "t.csv", "--out", "r.arrows"]),
            Output::Arrows
        );
        // `-o` wins over the extension, wherever it is given.
        assert_eq!(
            output(&["head", "t.csv", "-o", "csv", "--out", "r.parquet"]),
            Output::Csv
        );
        assert_eq!(output(&["-o", "arrows", "head", "t.csv"]), Output::Arrows);
        // An extension that names no format, and stdout, leave the default.
        assert_eq!(output(&["head", "t.csv", "--out", "r.txt"]), Output::Table);
        assert_eq!(output(&["head", "t.csv", "--out", "-"]), Output::Table);
    }

    /// [`check_output`] over commands, formats and destinations.
    #[test]
    fn binary_output_is_for_rows_and_never_for_a_terminal() {
        let head = Cmd::Head {
            path: "t.csv".into(),
            rows: 10,
        };
        let query = Cmd::Query {
            sql: "SELECT 1".into(),
            tables: Vec::new(),
            file: None,
        };
        // A file or a pipe takes the bytes.
        for output in [Output::Arrow, Output::Arrows] {
            assert!(check_output(&head, output, true, false).is_ok());
            assert!(check_output(&head, output, false, false).is_ok());
            assert!(check_output(&query, output, false, false).is_ok());
        }
        // Parquet too, where the build writes it, and otherwise a refusal naming the feature.
        let parquet = check_output(&head, Output::Parquet, true, false);
        assert_eq!(parquet.is_ok(), render::WRITES_PARQUET, "{parquet:?}");
        if let Err(e) = parquet {
            assert!(e.to_string().contains("--features parquet-out"), "{e}");
        }
        // A terminal does not, and the refusal says where they can go instead.
        let err = check_output(&head, Output::Arrow, false, true)
            .unwrap_err()
            .to_string();
        assert!(err.contains("terminal") && err.contains("--out"), "{err}");
        assert!(err.starts_with("`-o arrow` is binary"), "{err}");
        // Text is fine anywhere.
        assert!(check_output(&head, Output::Csv, false, true).is_ok());
        assert!(check_output(&head, Output::Table, false, true).is_ok());
        // A description has no rows to write, whatever it would be written to.
        let schema = Cmd::Schema {
            path: "t.csv".into(),
        };
        let err = check_output(&schema, Output::Arrow, true, false)
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("writes rows") && err.contains("`schema`"),
            "{err}"
        );
        assert!(check_output(&Cmd::Engines, Output::Arrows, false, false).is_err());
        assert!(check_output(&schema, Output::Json, true, false).is_ok());
    }

    /// `mcp` speaks its protocol on stdout, so `--out` is refused, and a terminal is no matter.
    #[cfg(feature = "mcp")]
    #[test]
    fn a_server_takes_no_out() {
        let mcp = Cmd::Mcp {
            root: None,
            default_scan: DEFAULT_SCAN,
            max_rows: 1,
            max_bytes: 1024,
            timeout: 1,
        };
        let err = check_output(&mcp, Output::Table, true, false)
            .unwrap_err()
            .to_string();
        assert!(err.contains("`mcp` takes no `--out`"), "{err}");
        assert!(check_output(&mcp, Output::Table, false, true).is_ok());
    }

    /// A temporary file already there for the same destination, from the same process ID, does
    /// not block `--out`. It stands in for one a killed run left behind in a container, where
    /// lakeleto is PID 1 on every run, and for a second container writing to the same volume.
    #[test]
    fn a_temporary_file_already_there_does_not_block_out() {
        let dir = tempfile::tempdir().unwrap();
        let dest = dir.path().join("report.arrow");
        let first = OutFile::create(&dest).unwrap();
        let mut second = OutFile::create(&dest).expect("a second temporary name");
        assert_ne!(first.tmp, second.tmp);
        second.writer().write_all(b"rows").unwrap();
        second.commit().unwrap();
        assert_eq!(std::fs::read(&dest).unwrap(), b"rows");
        // The first is still someone's: it is removed by its own run, not by the second.
        assert!(first.tmp.exists());
        drop(first);
        let left: Vec<_> = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect();
        assert_eq!(left, ["report.arrow"]);
    }

    /// `--sql-memory` takes a size, or `unlimited`; never 0, which would refuse every query.
    #[test]
    fn a_memory_limit_is_a_size_or_unlimited() {
        assert_eq!(
            parse_memory_limit("512M"),
            Ok(MemoryLimit::Bytes(512 << 20))
        );
        assert_eq!(parse_memory_limit("Unlimited"), Ok(MemoryLimit::Unlimited));
        assert!(parse_memory_limit("0").is_err());
        assert!(parse_memory_limit("lots").is_err());
        // Unset only where the shell running the test leaves both unset.
        let set = |name| std::env::var_os(name).is_some();
        if !set("LAKELETO_SQL_MEMORY") && !set("LAKELETO_SPILL_DIR") {
            let cli = Cli::try_parse_from(["lakeleto", "engines"]).unwrap();
            assert_eq!(cli.sql_memory, None);
            assert_eq!(cli.spill_dir, None);
        }
    }

    /// The default memory is the machine's, unlimited takes the limit away, and a spill directory
    /// that is not one is refused before any query.
    #[cfg(feature = "sql")]
    #[test]
    fn sql_memory_follows_its_flags() {
        let set = |name| std::env::var_os(name).is_some();
        if !set("LAKELETO_SQL_MEMORY") && !set("LAKELETO_SPILL_DIR") {
            let cli = Cli::try_parse_from(["lakeleto", "engines"]).unwrap();
            assert_eq!(
                cli.sql_memory().unwrap(),
                crate::engine::sql::SqlMemory::default()
            );
        }
        let cli =
            Cli::try_parse_from(["lakeleto", "--sql-memory", "unlimited", "engines"]).unwrap();
        assert_eq!(cli.sql_memory().unwrap().limit, None);
        let dir = tempfile::tempdir().unwrap();
        let spill = dir.path().to_str().unwrap();
        let cli = Cli::try_parse_from([
            "lakeleto",
            "--sql-memory",
            "64M",
            "--spill-dir",
            spill,
            "engines",
        ])
        .unwrap();
        let memory = cli.sql_memory().unwrap();
        assert_eq!(memory.limit, Some(64 << 20));
        assert_eq!(memory.spill_dir.as_deref(), Some(dir.path()));
        let missing = dir.path().join("missing");
        let cli = Cli::try_parse_from([
            "lakeleto",
            "--spill-dir",
            missing.to_str().unwrap(),
            "engines",
        ])
        .unwrap();
        assert!(cli.sql_memory().is_err());
    }

    /// A server runs up to [`crate::api::QUERIES_AT_ONCE`] queries at once, each with a pool of
    /// its own, so by default they share what one command's query has; `--sql-memory` is each
    /// query's, as it says.
    #[cfg(all(feature = "sql", feature = "serve"))]
    #[test]
    fn a_servers_queries_share_the_default_sql_memory() {
        use crate::engine::sql::{default_limit, machine_memory};
        if std::env::var_os("LAKELETO_SQL_MEMORY").is_none() {
            let shared = Some(default_limit(machine_memory(), crate::api::QUERIES_AT_ONCE));
            for args in [&["lakeleto", "serve"][..], &["lakeleto", "open", "x.csv"]] {
                let cli = Cli::try_parse_from(args).unwrap();
                assert_eq!(cli.sql_memory().unwrap().limit, shared, "{args:?}");
            }
            let one = Cli::try_parse_from(["lakeleto", "engines"]).unwrap();
            assert_eq!(
                one.sql_memory().unwrap().limit,
                Some(default_limit(machine_memory(), 1))
            );
        }
        let cli = Cli::try_parse_from(["lakeleto", "--sql-memory", "64M", "serve"]).unwrap();
        assert_eq!(cli.sql_memory().unwrap().limit, Some(64 << 20));
    }

    /// `--max-decompressed` takes bytes, or a size in powers of 1024 however its unit is written.
    #[test]
    fn a_size_is_bytes_or_a_power_of_1024() {
        for (given, bytes) in [
            ("4096", 4096),
            ("0", 0),
            ("512K", 512 << 10),
            ("512kib", 512 << 10),
            ("64M", 64 << 20),
            ("8GiB", 8 << 30),
            ("8 GB", 8 << 30),
            ("1T", 1 << 40),
        ] {
            assert_eq!(parse_bytes(given), Ok(bytes), "{given}");
        }
        for given in ["", "lots", "4X", "-1", "1.5G", "99999999999T"] {
            assert!(parse_bytes(given).is_err(), "{given}");
        }
        let cli = Cli::try_parse_from(["lakeleto", "engines"]).unwrap();
        assert_eq!(
            cli.max_decompressed,
            crate::source::DEFAULT_MAX_DECOMPRESSED
        );
    }

    /// The temporary name `--out` makes for `dest` from `suffix`.
    fn temp_name(dest: &Path, suffix: u64) -> PathBuf {
        dest.with_file_name(format!(
            ".lakeleto.{}-{suffix:016x}.tmp",
            std::process::id()
        ))
    }

    /// A temporary name already taken is passed over, and the file that has it is left alone: it
    /// may be another run's, still being written.
    #[test]
    fn a_taken_temporary_name_is_passed_over_and_its_file_left_alone() {
        let dir = tempfile::tempdir().unwrap();
        let dest = dir.path().join("report.arrow");
        let taken = temp_name(&dest, 7);
        std::fs::write(&taken, b"another run's").unwrap();
        let mut suffixes = [7, 7, 8].into_iter();
        let mut out = OutFile::create_with(&dest, || suffixes.next().expect("three names at most"))
            .expect("the third name is free");
        assert_eq!(suffixes.next(), None, "a name was drawn after a free one");
        assert_eq!(out.tmp, temp_name(&dest, 8));
        out.writer().write_all(b"rows").unwrap();
        out.commit().unwrap();
        assert_eq!(std::fs::read(&dest).unwrap(), b"rows");
        assert_eq!(std::fs::read(&taken).unwrap(), b"another run's");
    }

    /// Eight taken names in a row is not bad luck, so `--out` stops there, rather than drawing
    /// forever, and says why.
    #[test]
    fn out_stops_after_eight_taken_names() {
        let dir = tempfile::tempdir().unwrap();
        let dest = dir.path().join("report.arrow");
        std::fs::write(temp_name(&dest, 7), b"another run's").unwrap();
        let mut drawn = 0;
        let err = OutFile::create_with(&dest, || {
            drawn += 1;
            7
        })
        .err()
        .expect("no free name");
        assert_eq!(drawn, 8);
        assert!(err.to_string().contains("were all taken"), "{err}");
        assert!(!dest.exists());
    }

    /// Any other failure, such as a directory that does not exist, is reported at once: another
    /// name would fail the same way.
    #[test]
    fn out_reports_a_missing_directory_at_once() {
        let dir = tempfile::tempdir().unwrap();
        let dest = dir.path().join("missing").join("report.arrow");
        let mut drawn = 0;
        let err = OutFile::create_with(&dest, || {
            drawn += 1;
            7
        })
        .err()
        .expect("no directory to write in")
        .to_string();
        assert_eq!(drawn, 1, "{err}");
        assert!(
            err.starts_with(&format!("--out {}: ", dest.display())),
            "{err}"
        );
        assert!(!err.contains("taken"), "{err}");
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
    }

    /// The temporary file is hidden beside its destination, where the rename is atomic, and its
    /// name is the same length whatever the destination is called, so a destination named as long
    /// as a file system allows still gets one.
    #[test]
    fn the_temporary_file_is_beside_its_destination_whatever_that_is_called() {
        let dir = tempfile::tempdir().unwrap();
        // 250 bytes: within the 255 a name may have on Linux, macOS and Windows, and too long for a
        // temporary name made by adding to it.
        let dest = dir.path().join(format!("{}.arrow", "r".repeat(244)));
        let mut out = OutFile::create(&dest).unwrap();
        assert_eq!(out.tmp.parent(), Some(dir.path()));
        let name = out.tmp.file_name().unwrap().to_str().unwrap();
        assert!(
            name.starts_with(".lakeleto.") && name.ends_with(".tmp"),
            "{name}"
        );
        out.writer().write_all(b"rows").unwrap();
        out.commit().unwrap();
        assert_eq!(std::fs::read(&dest).unwrap(), b"rows");
    }

    /// The sink keeps `Write`'s promise for `flush`, which the Arrow and Parquet writers call when
    /// they finish: what was written leaves the buffer for the file, or for stdout.
    #[test]
    fn a_flush_through_the_sink_reaches_the_file() {
        let dir = tempfile::tempdir().unwrap();
        let dest = dir.path().join("rows.csv");
        let mut sink = Sink::open(Some(&dest)).unwrap();
        sink.write_all(b"a,b\n").unwrap();
        let tmp = match &sink {
            Sink::File(f) => f.tmp.clone(),
            _ => unreachable!("--out writes a file"),
        };
        assert_eq!(std::fs::read(&tmp).unwrap(), b"", "buffered until flushed");
        sink.flush().unwrap();
        assert_eq!(std::fs::read(&tmp).unwrap(), b"a,b\n");
        sink.finish().unwrap();
        assert_eq!(std::fs::read(&dest).unwrap(), b"a,b\n");
    }

    /// What is no regular file is written to and stays what it was: a rename over `/dev/null`, which
    /// root may make, takes it away from the whole machine. A pipe stands in for it here.
    #[cfg(unix)]
    #[test]
    fn out_writes_to_a_device_and_does_not_replace_it() {
        use std::os::unix::fs::FileTypeExt;
        let dir = tempfile::tempdir().unwrap();
        let pipe = dir.path().join("pipe");
        let made = std::process::Command::new("mkfifo").arg(&pipe).status();
        assert!(made.unwrap().success());
        let link = dir.path().join("link");
        std::os::unix::fs::symlink(&pipe, &link).unwrap();
        for dest in [&pipe, &link] {
            let reader = std::thread::spawn({
                let pipe = pipe.clone();
                move || std::fs::read(pipe).unwrap()
            });
            let mut sink = Sink::open(Some(dest)).unwrap();
            assert!(matches!(sink, Sink::Device(..)));
            sink.write_all(b"a,b\n").unwrap();
            sink.finish().unwrap();
            assert_eq!(reader.join().unwrap(), b"a,b\n");
            let kind = std::fs::symlink_metadata(&pipe).unwrap().file_type();
            assert!(kind.is_fifo());
            assert!(std::fs::symlink_metadata(&link).unwrap().is_symlink());
        }
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 2);
        let mut null = Sink::open(Some(Path::new("/dev/null"))).unwrap();
        assert!(matches!(null, Sink::Device(..)));
        null.write_all(b"rows").unwrap();
        null.finish().unwrap();
    }

    /// A link stays a link, and the file it leads to is the one that is replaced, whole, or made.
    #[cfg(unix)]
    #[test]
    fn out_follows_a_symbolic_link() {
        let (dir, elsewhere) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let real = elsewhere.path().join("rows.csv");
        std::fs::write(&real, b"old").unwrap();
        let link = dir.path().join("latest.csv");
        std::os::unix::fs::symlink(&real, &link).unwrap();
        // One that leads there by another, from its own folder.
        let first = dir.path().join("first.csv");
        std::os::unix::fs::symlink("latest.csv", &first).unwrap();
        for (link, old) in [(&link, "old"), (&first, "old"), (&link, ""), (&first, "")] {
            match old {
                "" => std::fs::remove_file(&real).unwrap(),
                old => std::fs::write(&real, old).unwrap(),
            }
            let mut sink = Sink::open(Some(link)).unwrap();
            let Sink::File(out) = &sink else {
                panic!("{link:?} leads to a file");
            };
            assert_eq!(
                out.tmp.parent(),
                Some(&*elsewhere.path().canonicalize().unwrap())
            );
            sink.write_all(b"new").unwrap();
            assert_eq!(std::fs::read(&real).unwrap_or_default(), old.as_bytes());
            sink.finish().unwrap();
            assert_eq!(std::fs::read(&real).unwrap(), b"new");
        }
        let is_link = |p: &Path| std::fs::symlink_metadata(p).unwrap().is_symlink();
        assert!(is_link(&link) && is_link(&first));

        let (a, b) = (dir.path().join("a"), dir.path().join("b"));
        std::os::unix::fs::symlink(&a, &b).unwrap();
        std::os::unix::fs::symlink(&b, &a).unwrap();
        let why = Sink::open(Some(&a)).err().unwrap().to_string();
        assert!(why.contains("too many symbolic links"), "{why}");
        assert!(is_link(&a) && is_link(&b));
    }

    /// In a folder like `/tmp`, a link that anyone may have made is not followed: root would write
    /// over whatever it leads to. Only root can make another user's link, so nothing is tried when
    /// the tests are run by anyone else.
    #[cfg(unix)]
    #[test]
    fn out_does_not_follow_another_users_link_where_anyone_can_make_one() {
        use std::os::unix::fs::{lchown, symlink, PermissionsExt};
        let dir = tempfile::tempdir().unwrap();
        let (shared, real) = (dir.path().join("shared"), dir.path().join("real.csv"));
        std::fs::write(&real, "old").unwrap();
        std::fs::create_dir(&shared).unwrap();
        let link = shared.join("report.csv");
        symlink(&real, &link).unwrap();
        let nobody = Some(65_534);
        if lchown(&link, nobody, None).is_err() {
            return;
        }
        let mode =
            |bits| std::fs::set_permissions(&shared, PermissionsExt::from_mode(bits)).unwrap();
        mode(0o1777);
        let why = Sink::open(Some(&link)).err().unwrap().to_string();
        assert!(why.contains("another user's symbolic link"), "{why}");
        assert_eq!(std::fs::read(&real).unwrap(), b"old");

        let follows =
            || matches!(Sink::open(Some(&link)), Ok(Sink::File(f)) if f.dest.ends_with("real.csv"));
        for bits in [0o755, 0o777] {
            mode(bits);
            assert!(follows(), "{bits:o} is not that of a folder like `/tmp`");
        }
        mode(0o1777);
        lchown(&shared, nobody, None).unwrap();
        assert!(follows(), "the folder is its owner's");
        lchown(&shared, Some(1), None).unwrap();
        assert!(!follows());
        lchown(&link, Some(0), None).unwrap();
        assert!(follows(), "it is the runner's own");
    }

    /// A descriptor of this process is known by any of its names, and another process's for what it
    /// is.
    #[cfg(unix)]
    #[test]
    fn a_descriptor_is_known_by_its_path() {
        let dir = tempfile::tempdir().unwrap();
        let link = dir.path().join("stdout");
        std::os::unix::fs::symlink("/dev/fd/1", &link).unwrap();
        let place = |p: &Path| Place::of(p).unwrap();
        for own in [Path::new("/dev/stdout"), Path::new("/dev/fd/1"), &link] {
            assert_eq!(place(own), Place::Open(1), "{own:?}");
        }
        let digits = dir.path().join("1");
        assert_eq!(place(&digits), Place::Path(digits.clone()));
        #[cfg(target_os = "linux")]
        {
            let parent = PathBuf::from(format!(
                "/proc/{}/fd/1",
                std::os::unix::process::parent_id()
            ));
            assert_eq!(place(&parent), Place::OpenElsewhere(parent.clone()));
        }
        assert!(descriptor(i32::MAX).is_err() && descriptor(-1).is_err());
    }

    /// `--out` keeps a destination's permission bits, so a report made private stays private and
    /// one shared with a group stays shared, writes privately until the rename, and gives a new
    /// file what a plain create gives it.
    #[cfg(unix)]
    #[test]
    fn out_keeps_the_destinations_permissions_and_writes_privately() {
        use std::os::unix::fs::PermissionsExt;
        let mode = |p: &Path| std::fs::metadata(p).unwrap().permissions().mode() & 0o777;
        let set = |p: &Path, m: u32| {
            std::fs::set_permissions(p, std::fs::Permissions::from_mode(m)).unwrap();
        };
        let dir = tempfile::tempdir().unwrap();

        let report = dir.path().join("report.arrow");
        std::fs::write(&report, b"old").unwrap();
        set(&report, 0o600);
        let mut out = OutFile::create(&report).unwrap();
        assert_eq!(mode(&out.tmp), 0o600, "private while it is written");
        out.writer().write_all(b"new").unwrap();
        out.commit().unwrap();
        assert_eq!(std::fs::read(&report).unwrap(), b"new");
        assert_eq!(mode(&report), 0o600, "a private report stays private");

        set(&report, 0o640);
        OutFile::create(&report).unwrap().commit().unwrap();
        assert_eq!(mode(&report), 0o640, "kept, not tightened");

        let plain = dir.path().join("plain");
        std::fs::File::create(&plain).unwrap();
        let fresh = dir.path().join("fresh.arrow");
        OutFile::create(&fresh).unwrap().commit().unwrap();
        assert_eq!(
            mode(&fresh),
            mode(&plain),
            "a new file is created as any other"
        );
    }
}
