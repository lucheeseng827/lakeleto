# Lakeleto — usage guide

A task-oriented tour: start it, understand how it thinks, then worked examples —
**viewing daily data**, **exploring in the browser**, **batch-querying many files
at once**, **reusable `{{variables}}`**, **reading your S3 / GCS / Azure data
locally**, and **letting an AI agent read your tables**.

Everything runs on your own machine. Lakeleto never uploads your data and needs
no account or server.

> The prebuilt release binary already includes every optional engine (`serve`,
> `sql`, `iceberg`, `object-store`, `catalog`, `delta`, the `sqlite`/`postgres`/`mysql`
> database connectors, and `remote`, a client for another Lakeleto server) on top of the
> built-in `local` reader, the MCP server (`mcp`), Parquet output (`parquet-out`), the zstd,
> bzip2, xz and Brotli decoders (`compression`) and, from 0.6.0, data contracts (`contracts`) and
> the ZIP, spreadsheet and XML readers (`zip`, `excel`, `xml`) and, from 0.7.0, OpenLineage
> events and lineage (`openlineage`), Pulse observations (`observe`) and the Flight SQL server
> (`flight`), so the commands below are just `lakeleto …` — no `--features` flag needed. If you
> build from source, add
> `--features serve,sql,iceberg,object-store,catalog,delta,sqlite,postgres,mysql,mcp,remote,parquet-out,compression,contracts,zip,excel,xml,openlineage,observe,flight`.

---

## 1. Two ways to start

| You want to… | Command | What happens |
| --- | --- | --- |
| Open **one file** in the browser | `lakeleto open sales.parquet` | starts the local viewer **and opens your browser** at that file |
| Browse a **folder** of data | `lakeleto serve --root ./data` | serves the UI at <http://127.0.0.1:8080>; browse any file under `./data` |
| **Inspect from the terminal** (no UI) | `lakeleto schema sales.parquet` | prints schema/rows/profile to stdout — good for scripts & pipes |

Stop the server anytime with **Ctrl-C**. (New to the terminal? See the
"Running it — step by step" section in the [README](../README.md).)

---

## 2. How Lakeleto thinks (the 3 ideas)

1. **A source is a file or a folder.** Parquet, CSV/TSV, JSON or Arrow IPC on
   local disk (text gzip-, zstd-, bzip2- or xz-compressed too), an Iceberg or Delta
   table, a database table, or an object-store URI (`s3://…`). Point Lakeleto at it
   and it reads the bytes directly — no import step, no copy.
2. **In SQL, your source is the table `t`.** The SQL tab (and `lakeleto query`)
   register the current file as a table named `t`, so every query is
   `… FROM t`. Queries are **read-only** — Lakeleto is an explorer, not an editor.
3. **The engine is a swappable detail.** `local` (pure-Rust Arrow reader) is the
   default; `sql` (DataFusion) kicks in for SQL and for grid filter/sort;
   `iceberg` and `object-store` extend *where* it can read. You never pick one —
   Lakeleto routes automatically. `lakeleto engines` lists what your binary has.

**Workspaces & connections** (the browser workbench):

- **Save source** pins the current file to the left **CONNECTIONS** list so you
  can reopen it and target it from *Run across* (see Example 3).
- A **workspace** groups your tabs, saved sources, saved queries, and run
  history. It persists on disk under `~/.lakeleto/workspaces/<id>/`
  (override the location with `LAKELETO_HOME`), so your setup survives a restart.

---

## 3. Example — view today's data (and a folder of daily files)

**One dated file.** Just open it:

```bash
lakeleto open exports/orders-2026-07-18.parquet
```

You land on the **Grid**; flip to **Schema**, **Profile**, or **SQL** at the top.

**A whole folder as one table.** Point Lakeleto at a *directory* of Parquet
files and it reads them as a single table — columns are unioned across files:

```bash
lakeleto open exports/orders.parquet/          # a foo.parquet/part-*.parquet split
# or serve the parent and click into it:
lakeleto serve --root ./exports
```

**Partitioned (Hive-style) folders.** If your daily dumps live in
`date=YYYY-MM-DD/` subdirectories, those `key=value` directory names become real
columns you can filter and group on:

```text
warehouse/orders/
  date=2026-07-16/part-0.parquet
  date=2026-07-17/part-0.parquet
  date=2026-07-18/part-0.parquet
```

```bash
lakeleto open warehouse/orders/
```

Now `date` is a column. In the **SQL** tab:

```sql
SELECT date, count(*) AS orders, round(sum(amount), 2) AS revenue
FROM t
GROUP BY date
ORDER BY date DESC
```

> **Daily-review tip:** keep a terminal handy and alias your latest dump, e.g.
> `lakeleto open "exports/orders-$(date +%F).parquet"` on macOS/Linux — one
> command each morning opens today's file in the browser.

### What changed since yesterday (`diff`)

`lakeleto diff` compares two tables — any two Lakeleto reads, in any formats — and says what
changed, from the left one (the old, or the reference) to the right one:

```bash
lakeleto diff exports/orders-2026-07-17.parquet exports/orders-2026-07-18.parquet
```

```text
left   exports/orders-2026-07-17.parquet  (parquet, local engine)
right  exports/orders-2026-07-18.parquet  (parquet, local engine)
found  added-column, removed-column, row-count, stats

schema
  + channel  Utf8 (nullable)
  - rating   Float64 (nullable)

rows
  5000 → 4998  (-2, -0.04%)

statistics  (exact: every row of each side, sql engine)
  column      nulls      min        max
  city        0 → 1      Berlin     Toronto
  amount_usd  0          5.01       1172.35 → 99999.0
  (8 more shared columns unchanged)
```

- **Schema:** columns added (`+`), removed (`-`) and changed (`~`: type or nullability), matched by
  name, and whether the shared ones moved. A type change is the physical one: a CSV's `Int64`
  against a Parquet file's `Int32` is reported, though the values may be the same.
- **Statistics** read every row of each side when your build has SQL (the release binaries do).
  Numbers compare as numbers (`2` and `2.0` are one value); a column that holds text on one side
  and numbers on the other is shown and listed as *not compared*, never as changed.
  `--fast` takes them from Parquet footers instead — exact, and no row read — for two single
  Parquet files. `--scan N` reads the first N rows of each, which is quicker and is a sample: a
  difference it finds may not be one between the tables, and the report says so.
- **Rows, matched by a key** (needs SQL): `--key order_id` (or `--key id,day` for a key of two
  columns) counts the rows added, removed, changed and unchanged, which columns the changed ones
  changed in, and shows a few of each (`--sample N`, 5 by default):

  ```bash
  lakeleto diff yesterday.parquet today.parquet --key order_id
  ```

  ```text
  rows by key  (order_id)
    added 1 · removed 3 · changed 11 · unchanged 4986
    changed in: amount_usd 10, city 1
    + order_id=999999  customer=cust_0640  city=London  …
    - order_id=100010  customer=cust_0597  city=Nairobi  …
    ~ order_id=100000  amount_usd: 23.29 → 25.62
  ```

  The key must name one row on each side: a key that repeats is refused, rather than matching
  rows many to many and miscounting. A null key matches a null key. A key of integers is never
  matched against one of floats — a float holds every integer only up to 2^53, so two keys could
  match as one — and is refused. Columns compare when their values are of one kind, whatever the
  width — an `Int32` against an `Int64`, text against text, an integer against a float (as
  floats) — and any other shared column is listed as *not compared*, never as changed. `NaN`
  matches `NaN`; `0.0` and `-0.0` differ. The comparison runs in the SQL engine, which holds the
  left side's key and compared columns in memory, so put the smaller table on the left. `--key`
  is refused for a database table (read by its own engine, which cannot join it to a file) and
  with `--engine local` (which runs no SQL).

**How the values spread (`--distributions`).** A table can keep its columns, its row count, even
its minimum and maximum, while its values move: more orders from one channel, prices drifting up.
`--distributions` compares how each shared column spreads on the two sides:

```bash
lakeleto diff yesterday.parquet today.parquet --distributions
```

```text
distributions  (exact: every row of each side, sql engine; a shift of 0.1 or more is a change)
  column    shift
  score     0.1314  changed
  amount    0.0993
  channel   0.0831           phone 9.9% → 18.2%, web 50% → 45.4%, store 30.1% → 27.4%
  id        0
  not compared: note (more than 50,000 distinct values on the left side: its most frequent are not known)
```

- **A shift is 0 to 1.** For a number, date or time it is the largest gap between the two sides'
  cumulative shares, measured at 1,000 even steps across the range both sides cover: 0.13 means
  that at some value, 13% more of one side's values lie at or below it than the other's. For text
  and booleans it is the share of values that would have to change for one side to look like the
  other, over each side's ten most frequent values and the rest counted as one.
- **It is a lower bound.** Values between two steps, or among the rest, can differ in ways the
  measure does not see, so 0 means no difference was seen, not that the two are the same.
- **What is not known is not compared**, rather than given a number: a side with no value, a
  column with more than 50,000 distinct values on a side (an id, free text), distinct values that
  outgrow the 256 MiB a diff holds for them across all columns, two kinds of value, or a date
  stored in two types.
- **Where it reads.** With the SQL engine, every row of each side, read twice more, a batch at a
  time, and checked against the rows the statistics counted; otherwise the rows `--scan` reads
  (10,000 by default), and the report says so. Reading every row costs: on two 500,000-row,
  12-column Parquet files a debug build's diff took 0.1 s, and 6.5 s with `--distributions`. `--fast`
  and `@<snapshot>` read no values and refuse it. `-o json` adds each column's bins (the ones a
  Profile histogram has, shared by the two sides) and its values with both sides' counts.

**In CI.** `--fail-on` names the kinds of difference that fail the job; any other is reported and
passes. It exits `3` when one is found, `0` when none is, and `1` on an error:

```bash
lakeleto diff baseline.parquet build/output.parquet --key id \
  --fail-on removed-column,type-change,removed-rows -o markdown --out diff.md
```

The kinds are `added-column`, `removed-column`, `type-change`, `nullability`, `column-order`,
`row-count`, `stats`, `distribution`, `added-rows`, `removed-rows` and `changed-rows`, and the
groups `schema` (the first four: not the order, which a reader that finds columns by name never
sees), `rows` (the three row kinds) and `any`; a row kind needs `--key`, and `distribution` needs
`--distributions`. A column's distribution counts as changed at a shift of `--shift-threshold`
or more (0.1, a tenth, unless given), and a value entering or leaving a side's ten most frequent
does not, by itself, count: at the tenth place, a tie can swap them.

```bash
lakeleto diff baseline.parquet build/output.parquet --distributions --shift-threshold 0.2 \
  --fail-on schema,distribution
``` `-o markdown` writes a
report for a pull request comment — every value, column name and path in it is inline code, so
whatever a table holds (an `@mention`, a link, an image) shows as text and never renders. In the
terminal and in Markdown, a control character a value holds is written as its escape (`\n`,
`\x1b`), so data cannot move the cursor or hide a line. `-o json` writes the whole report, values
whole, with a `version` and a `found` list for a script to read.

The source flags — `--format`, `--json-path`, `--flatten` — apply to both sides, so leave them out
when the two are different formats: each side's format is found on its own.

**A table against an earlier snapshot of itself.** An Iceberg or Delta table keeps its history, so
`<table>@<snapshot>` names it as it was — `@<id>` (an Iceberg snapshot id, a Delta version) or
`@<instant>` (RFC 3339, such as `@2026-10-01T00:00:00Z`: the snapshot current then):

```bash
lakeleto diff warehouse/orders@41 warehouse/orders          # version 41 against today
lakeleto diff s3://lake/orders@2026-10-01T00:00:00Z s3://lake/orders --fail-on schema
lakeleto diff catalog://prod/sales/orders@4182309823479 catalog://prod/sales/orders
```

```text
left   warehouse/orders@41  (delta, local engine, committed 2026-11-20T09:12:44.017Z)
right  warehouse/orders@44  (delta, local engine, committed 2026-11-26T14:30:08.135Z)
found  row-count, stats
```

Both sides are then compared by the table's **metadata** — an Iceberg table's manifests, a Delta
table's log — at the snapshot each names, the side without `@` at the newest. No row and no data
file is read: in a store, an Iceberg side costs a request for its metadata, its manifest list and
each manifest, and a Delta side the log's listing, its checkpoint and each commit after it (and for
`@<instant>`, a few more commits, each read whole). A snapshot whose files were since cleaned up
still compares. Each side shows the snapshot it was compared at, which is how to see which one an
`@<instant>` found, and when it was committed: a Delta version's in-commit timestamp when it records
one, otherwise the latest time its log records.

- **What is compared:** the schema the snapshot was written with (the side without `@`: the table's
  current schema, which a schema change sets without a new snapshot), its rows, and each column's
  nulls, minimum and maximum — only where the metadata makes them exact, so a difference found is
  one in the data. Text and binary bounds are left out (writers truncate them), as are a Delta
  table's timestamp bounds (cut to milliseconds) and float bounds (the protocol leaves NaN unsaid),
  and an Iceberg float's where a file counted no NaN. An Iceberg snapshot with delete files gives no
  rows or statistics, since only reading the deletes would count them, and one that records no
  `schema-id` (as early v1 writers did not) is refused, since its columns are not recorded. Each
  leaving-out, a file whose metadata gives nothing for a column among them, is a note in the report.
- **`@<instant>` on a Delta table** needs in-commit timestamps (`delta.enableInCommitTimestamps`).
  Without them the protocol dates a commit by its log file's modification time, which a copy or a
  checkout resets, so it is refused: name the version (`@<n>`) instead. An Iceberg table answers
  from its `snapshot-log`.
- **Not with a snapshot:** `--key`, `--fast` and `--scan` read rows or footers, and are refused.
  Only `diff` takes `@<snapshot>`. Anywhere else it is refused, pointing here, except for a store
  name read with `--format`, which skips the probe that tells: that is read whole, and fails as a
  table that is not there. A name that exists whole is still that name: a directory called
  `orders@2`, or a store prefix with a table under it (found by the same probes a bare prefix always
  takes, run even with `--format iceberg` or `delta`). If the store refuses that probe, or it fails,
  that is the error: the name is not read as a snapshot of another table on a guess. A database URI,
  a ref sent with `--remote-url`, and a store object named with another format (`--format csv`) are
  always taken whole.

### Which files changed shape (`drift`)

A folder of Parquet files written over months is read as one table only while every file agrees on
its columns' types. When one file says `amount` is a whole number and the rest say a decimal, the
read fails, and the error names the first pair of files it met. `lakeleto drift` reads every
file's footer, and no row, and says what the files hold:

```bash
lakeleto drift orders
```

```text
drift      orders  (7 files, 7,000 rows, from their footers: no row read)
reference  variant 1, day=2026-07-01/part-0.parquet  (the one most files hold; --ref names another)
variants   3

variant 1 (reference)  5 files, 5,000 rows
  columns     order_id Int64, amount Float64, status Utf8
  partitions  day 2026-07-01–2026-07-05 (5 values)

variant 2  1 file, 1,000 rows
  added       channel Utf8
  partitions  day=2026-07-06
  files       day=2026-07-06/part-0.parquet

variant 3  1 file, 1,000 rows
  retyped     amount: Float64 in the reference, Int32 here
  added       channel Utf8
  partitions  day=2026-07-07
  files       day=2026-07-07/part-0.parquet

conflicts  1 column the files give more than one type, so a read of the directory fails:
  amount: Float64 in 6 files (first day=2026-07-01/part-0.parquet); Int32 in 1 file (first day=2026-07-07/part-0.parquet)

found      added-column, type-change

-- generated by lakeleto v0.7.4 — https://github.com/lucheeseng827/lakeleto
```

- **A variant** is a set of columns, of the same types, in the same order. A file's nullability is
  not part of it: a read of the folder makes every column nullable.
- **The reference** is the variant most files hold. `--ref day=2026-07-01/part-0.parquet` names
  another, by its path below the folder or as a path to it.
- **In CI**, `--fail-on` exits 3 on the kinds it names: `added-column`, `removed-column`,
  `type-change` (a column the files give two types: the read would fail), `column-order`,
  `unreadable` (a file whose footer could not be read), or `schema` and `any`. Without it, drift
  reports and exits 0. Columns that have only been added over time are healthy. To gate on a
  column going missing without failing on that, name the oldest file:

  ```bash
  lakeleto drift orders --ref day=2026-07-01/part-0.parquet --fail-on type-change,removed-column
  ```

  Against the oldest file, a new column reads as added, not as missing from every older file.
- **The last line** says what wrote the report, so one pasted into a ticket or a CI log says where
  it came from. It comes after a blank line, and the lines above it are as they were.
- **`-o json`** writes the whole report, every file with its variant, rows, bytes and partition
  values, and nothing else: it has no footer. It carries `format_version: 1`, so a tool that keeps
  reports to compare later can tell one of another version.
- **What it reads:** a local folder of Parquet files, the same files a read of it reads. A Delta or
  Iceberg table's columns are its metadata's (`lakeleto diff t@1 t@2` compares two of its
  versions), and an object-store prefix is not read yet.
- **In the web app** (`lakeleto serve`, `lakeleto open`), the same report opens in a Drift tab of
  its own:
  - **From where:** a folder whose read fails because its files give a column two types offers
    **≋ See which files differ** under the error. The sidebar's Files section has a ≋ for the
    folder it lists, and one on each folder's row as you point at it; ⌘K offers "Schema drift of
    this folder".
  - **What it shows:** first each column the files give more than one type, with how many files
    give each type, the first of them and its partitions (**All N** lists them, fifty at a time).
    Then each variant: its files, rows, size, partitions, and how its columns differ from the
    reference.
    Its › lists its files, fifty at a time, with each file's rows, row groups, size and the
    columns it declares required. Last, the files whose footers could not be read, and why.
  - **Click a file's path** to open that file in a tab of its own. **Use as reference** on a file
    compares every other file with it; **Compare with the most-held variant** goes back.
  - It asks once when the tab opens, and again only when you press **Ask again** or choose a
    reference. A busy server's `429` and a folder past its bound's `413` are shown as the server
    words them.

### Do two stores hold the same rows? (`checksum`)

`lakeleto diff` needs to read both tables. When the other copy is in a database, or on a machine
this one cannot reach, compare two numbers instead:

```bash
lakeleto checksum exports/orders.parquet
```

```text
exports/orders.parquet
  rows  3
  sum   2698581415962850066
  spec  1.0 (md5-60)

columns
  day    days since 1970-01-01
  id     exact at 0 place(s)
  name   text
  score  rounded to 6 place(s)
```

`sum` adds up one digest per row. A row's digest is 60 bits of the MD5 of its values, each written
in one form that every store can spell: a decimal as an integer at its scale, a date as days, a
timestamp as microseconds. A database computes the same digest over its own table in SQL, so when
both numbers match, both copies hold the same rows, and no row has left either.

- **Order and width play no part.** The rows may come in any order, the columns too, and an `INT`
  equals a `BIGINT`. A duplicated row counts twice.
- **Compare like with like.** Two checksums mean the same only where every column was written in the
  same form: a decimal at two places on one side and four on the other gives another sum. `-o json`
  carries each column's form in `columns`, with the spec's version. `exact at 6 place(s)` and
  `rounded to 6 place(s)` are the same form; the second says that a value could have had more.
- **Floats are rounded to 6 places**, so a change smaller than that is not seen.
- **What it will not digest** is refused by name: a list, a struct, a map, binary, a time of day.
  `--columns id,name` digests the columns it names alone.
- **Name the columns where one copy has more.** A table landed from a database's changes often
  has columns of its own beside them, such as a log position. They are digested too unless
  `--columns` leaves them out, and then the numbers differ over the same rows.
- **What it reads:** any file, folder or lakehouse table this machine reads. A database's own table
  is the database's to compute. A text file, such as a CSV or a JSON file, is read twice: for what types
  its columns have, and then for the rows. A JSON file with a whole number past 2^63 is read once more.
- **What a CSV cannot say is not seen:** `007` and `7` are one number, and an empty field is a null,
  in quotes or not. Of a JSON file, `1` and `"1"` are the same in a column that has text too, or a
  whole number past 2^63.
- **Of a folder of CSV files, each has the same columns in the same order**, or it is refused.
- **A whole number past 2^63 in a CSV or a JSON file is compared as text**, with every digit, and so is
  the rest of its column: there `1e20` and `100000000000000000000` are two values. Against a column of
  numbers, such as a `UBIGINT` in Parquet, it is refused.
- **A column with a decimal point in one row is of floats**, in a CSV as in a JSON file, and so is one with an
  exponent. Two whole numbers past 2^53 in it that are next to each other can be one value.
- **An agent asks for two tables at once**, by the `checksum` tool of
  [`lakeleto mcp`](#10-example--let-an-ai-agent-read-your-tables-mcp). That reads both, so it writes each column in
  one form for the two of them, and a `decimal(9,2)` and a CSV's float compare.

**An Iceberg, Delta or DuckLake table that is checked again and again** need not be read in full.
`--state` keeps the sum of each data file, and the next run opens only the files whose sum it does not
have:

```bash
lakeleto checksum warehouse/orders --state checks/orders.sums.json
```

```text
warehouse/orders
  rows  48210933
  sum   27786910034519027743216540
  spec  1.0 (md5-60)
  files 412 (3 read, 409 known)
```

- **A file is read again when its rows may be others:** when more of them are deleted, when the
  table's schema, partitioning or name mapping changes, and after an upgrade of Lakeleto. The table's
  metadata and delete files are read every time.
- **A file that is known is not opened**, so one that was damaged, lost or written over in place since
  is not noticed. Nor is one that a Delta log removed and added again with the same path, size and
  modification time. Run it without `--state` now and then.
- **Give each table a state of its own, and each set of `--columns`.** One of another Iceberg or Delta
  table is refused. A state has only the files of the last run, so a run over other columns reads them all,
  and so does one that names a table on this machine by another path.
- **The state holds the table's id, and each data file's row count and sum**, and no value, name or
  path. The sum of a file with one row is that row's digest, which a guess at the row can be held to, so
  the file keeps the permissions it is given, though not its owner, who is whoever ran last: run it as
  one user. What is in it is believed: let only the job write it.
- When it cannot be written, the numbers are printed all the same and the exit is `1`.
- A Parquet folder has no metadata that says when a file changed, so it is always read in full.

### Is the table still what it was? (`check`)

`lakeleto check` is a gate for a CI job or a pipeline step: it measures a table and compares it
with a **baseline** — what the table was the last time the check passed — and fails when it moved
too far. The first run writes the baseline:

```bash
lakeleto check warehouse/orders --baseline checks/orders.json --update
```

Every later run compares with it, and exits `3` when a check fails, `0` when none does, and `1`
on an error:

```bash
lakeleto check warehouse/orders --baseline checks/orders.json --max-age 24h
```

```text
check     warehouse/orders  (delta, rows counted by sql)
now       8 rows · 3 files, 4.0 KB · changed 2h 5m ago
baseline  checks/orders.json  (10 rows · 3 files, 4.8 KB · changed 1d 2h ago, taken 1d ago)

  FAIL     schema     1 column removed, 0 columns changed
                        removed  city  Utf8
                        added    team  Utf8  (allowed)
  FAIL     row-count  10 → 8 rows: 2 fewer (20.00%), more than the 10% allowed
  FAIL     nulls      1 column rose more than the 5 points allowed
                        name: 10.00% → 37.50% null
  PASS     files      within 2×
                        files  3 → 3
                        bytes  5017 → 4198
  PASS     freshness  last changed 2h 5m ago, within the 1d allowed

result    FAIL
```

- **schema:** a column removed, retyped or changed in nullability fails. A column added, or the
  columns in a new order, is reported and passes: a table that grows is a healthy one.
- **row-count:** fails when the rows drop by more than `--max-row-drop` percent (10 by default;
  exactly 10% passes).
- **nulls:** fails when a column's share of nulls rises by more than `--max-null-rise` percentage
  points (5 by default) — 0.1% to 40% fails; twice the rows with twice the nulls is the same share.
- **files:** fails when the table's data files, or their bytes, grow or shrink by more than
  `--max-file-jump` (2× by default). They are the files the reader reads: a file's or an
  object's own, a Parquet directory's `.parquet` files, an Iceberg table's current snapshot —
  on this machine, in a store or behind a catalog, read as your identity for the store — and a
  Delta table's, from its log, on this machine or in a store. For anything else (a database
  table) the gate is skipped, unless `--max-file-jump` is given, which asks for it: then it is
  unknown.
- **freshness:** with `--max-age 30m`, `24h` or `7d`, fails when the table last changed longer ago
  than that — an Iceberg table's current snapshot, a Delta table's latest commit, or a file's
  modification time. It needs no baseline: `lakeleto check t.parquet --max-age 1d` alone is a
  check.

Each gate passes, fails, is **skipped** (nothing to compare: no baseline yet), or is **unknown** —
asked for, and it could not be told, such as `--max-age` on a table whose last change is not
recorded here. An unknown gate makes the check exit `1`, never `0`: a gate that could not judge
never reads as one that passed.

**Every row is counted.** The rows and each column's nulls are counted by the SQL engine, which
the release binaries have. For a single Parquet file, `--fast` reads them from its footer instead
— exact, and no row read — which is also how a build without SQL counts one; anything else
without SQL is refused, rather than gated on a sample. A column whose nulls the footer did not
record (a list column's never are) is not counted, so the nulls gate is unknown: drop `--fast` to
count every row.

**The baseline** is a JSON file with a `version`, the table's columns, its row count, each
column's null count, its files and bytes, and when it last changed — and no value the table holds,
so it can be committed beside the job that checks it. `--update` writes it when the check passes
or there is none yet, whole or not at all, making the directories it is in when they are missing;
a baseline that cannot be written is said in the report, which is still printed, and the check
exits `1`. When the table's files could not be listed — a store's `HEAD` that timed out — the
rows are still counted and a note says why, but `--update` writes no baseline from that run, and
exits `1`: a baseline without the files would leave the `files` gate nothing to compare from then
on. A check that fails leaves the baseline as it was, so the next run
still compares with the last good table. To accept a change that fails a gate — a column dropped
on purpose — remove the file and run `--update` again. A baseline of another version is refused,
never misread.

**In CI.** `-o junit` (or `--out report.xml`) writes the report as JUnit XML, which GitHub
Actions, GitLab and Jenkins show as tests: one test case a gate, a failed gate a `<failure>`, an
unknown one an `<error>`. `-o json` writes the whole report, with a `version`, both fingerprints
and each gate's status, for a script to read. In the terminal and in JUnit, a control character a
column name holds is written as its escape (`\x1b`), so it cannot drive a terminal or break a
CI's XML parser.

```yaml
# .github/workflows/data.yml
- run: lakeleto check warehouse/orders --baseline checks/orders.json --max-age 24h --out check.xml
```

An orchestrator's shell step runs the same command — an Airflow `BashOperator`, a Dagster
`op` that shells out, a dagron step — and fails the step on a non-zero exit.

**Through a server** (`--remote-url`), the server counts the rows and nulls: its answer is one
row, which no cap on a result cuts, so the counts are every row's. The table's files come from
the server's `GET /v1/files` (protocol 1.9 and later), so `files` and `freshness` gate as they do
here; against an older server, or one that cannot tell a table's files, `files` skips and
`freshness` is unknown (`--max-age` asks for it). `--contract` is refused through a server — it streams every row,
and a server answers with only some — and so is a database table, as every remote read of one is.

**A database table** (`sqlite://…?table=orders`, `postgres://…?table=orders`) is counted in its
own database — one `count(*)` and a `count(<column>)` a column, in its own quoting — and gated
like any table. It has no files here and no recorded last change, so `files` and `freshness` skip,
or are unknown when `--max-file-jump` or `--max-age` asks for them; `--fast` and `--contract` are
refused for it. The baseline and the report carry the URI with its password masked. SQLite and
Postgres are tested; MySQL takes the same path untested.

**Against a data contract.** `--contract orders.odcs.yaml` checks every row against an ODCS v3
contract — or a Covenant one — with Covenant's validator, and fails when there are more
violations than the contract's policy allows (none, unless it says). A contract is a check on its
own, or beside a baseline:

```bash
lakeleto check warehouse/orders --contract contracts/orders.odcs.yaml
```

```text
contract  orders 1.0.0  (model orders)

  FAIL     contract   4 violations in 3 rows, 0 allowed
                        amount  min: 1, first at data row 2
                        currency  allowed: 2, first at data row 2
                        id  unique: 1, first at data row 3
```

The report counts each rule's violations and says where each first broke — never the value, so a
CI log does not keep what the table holds. The text counts data rows from 1, not counting a CSV's
header; JSON's `first_row` counts them from 0, as Covenant does. The rows are checked in the
table's own order — a table of more than one data file one file after another, a directory's by
path and an Iceberg or Delta table's as its metadata lists them, as the grid shows them unsorted —
so the row reported is that row's place in the table, the same on every run, and so is the row
from which a `unique` field that outgrows `--unique-memory` (below) stops being fully checked.
`--model <name>` picks the model when the contract has several. A contract with rules the validator cannot enforce (a SQL quality check, say) is refused;
`--allow-unenforced` checks the rest, and the report says the check was **partial** — in the text
(`PASS, partially`), in JSON (`"partial": true` and the rules left unchecked), and in JUnit (the
test case's output). The contract is read and compiled before the table is: a contract that does
not read, a model it does not have, or rules it cannot enforce stop the check before any row is.
A contract is read within limits: a file of up to 1 MiB, parsed by Covenant within its own — an
anchor keeps at most 10,000 events and 1 MiB of text for its aliases (`*name`) to replay, the text
with aliases expanded is at most 8 MiB, and a document has at most 250,000 values — which a
contract written by hand stays far below (an ODCS contract of AdventureWorks' tables is 192 KB and
11,521 values). Past them it is refused, so a few kilobytes of aliases cannot make the check hold
gigabytes. A key given twice in one mapping is an error, and a merge key (`<<: *base`) merges.
The rows are streamed through the SQL engine a batch at a time — a second read of the table, after
the one that counts it — and memory holds a batch, plus every distinct value seen so far of a
field the contract says is `unique`, up to `--unique-memory` (512 MiB unless given: `2G`, `256M`).
Covenant counts each value as its text and 100 bytes to hold it, set by measurement: 2 million
36-character ids took 234 MiB at their peak, and count as 259. From the first value with no room,
no value not held before is held: a repeat of one held is still caught, a repeat of one not held is
not, every other rule is still checked on every row, and the gate says from which data row: it is
**unknown** (exit `1`), not a pass, unless `--allow-unenforced` accepts it as partial. It needs the `contracts` feature, which builds
the SQL engine with it; the release binaries have it from 0.6. A database table's contract is
refused for now.

### Into your lineage graph (`--openlineage`)

A check, a diff or an export that runs in a pipeline can say so to the lineage server the rest of
the pipeline reports to (Marquez, or any OpenLineage endpoint), with a build that has the
`openlineage` feature (the release binaries do, from 0.7.0):

```bash
export OPENLINEAGE_URL=https://marquez.internal       # the server; dagron reads the same variable
export OPENLINEAGE_API_KEY=…                          # sent as a bearer token, never printed
lakeleto check s3://lake/orders --baseline orders.baseline.json
lakeleto --openlineage https://marquez.internal/api/v1/lineage diff orders@41 orders
```

Each run is a `START` and then a `COMPLETE` (a failed gate completed: the gate's verdict is the
result) or a `FAIL` (an error). It names the tables it read, and an export (`--out` to a file)
also names the file it wrote. A check also sends what it found: each gate and contract rule as an
assertion, and the row count and null counts as metrics. No row or value is sent. Nothing is sent
unless an endpoint is given, and an endpoint that is down costs a warning, never the command's
result. [OpenLineage events](CONFIG.md#openlineage-events) has what each event holds and how
tables are named.

### Who wrote a table, and who reads it (`--lineage-from`)

The same lineage server answers the other way: which jobs wrote a table, and which read it.
Lakeleto asks about the table by the name its own events give it, so the jobs found beside it are
everything the pipeline reported, Lakeleto's runs among them:

```bash
export LAKELETO_LINEAGE_TOKEN=…                        # sent as a bearer token, never printed
lakeleto --lineage-from marquez:https://marquez.internal lineage s3://lake/orders
lakeleto serve --root /srv/lake --lineage-from dagron:https://dagron.internal
```

From Marquez the readers are the jobs that read the table; from dagron they are the workflows a
new version of it wakes (its `on_datasets:` subscribers), which is not the same thing, and the
answer says which. A server started with `--lineage-from` shows the same as a table's
**Lineage** view in the web app. [Lineage beside a table](CONFIG.md#lineage-beside-a-table) has
what is asked of each server and what the answer holds.

### Where a slow request spent its time (`--otlp-endpoint`)

A server built with the `otel` feature can send a trace of each `/v1` request to the
OpenTelemetry collector your services already report to (the OpenTelemetry Collector, Jaeger,
Tempo, or any that takes OTLP over HTTP):

```bash
lakeleto serve --root /srv/lake --otlp-endpoint http://localhost:4318
```

Each request is a span named for its route (`GET /v1/rows`), and each engine call made for it a
span under it (`engine.scan`), so a slow grid window shows whether its time went in the engine or
elsewhere. A client that sends a W3C `traceparent` header finds the server's spans in its own
trace. A span says the route, the status and the engine, never a path, a filter value or SQL, so
a trace can go wherever the rest of your traces go. Nothing is sent unless the flag is given, and
a collector that is down costs a warning, never a request. [OpenTelemetry
traces](CONFIG.md#opentelemetry-traces) has what each span holds.

### Open data: ZIP downloads, `.data` files, ARFF and spreadsheets

Datasets from the UCI Machine Learning Repository, and many from other portals, come as a ZIP
holding a header-less `.data` file, a `;`-separated CSV, a Weka `.arff` or a spreadsheet
(`ops/open_data_oracle.py` checks 28 files from 22 popular UCI datasets against pandas and
scipy). Each opens as it is downloaded:

```bash
lakeleto open phishing+websites.zip                # its one table: Training Dataset.arff
lakeleto schema iris.zip                           # iris.zip holds 2 tables: open one by its path …
lakeleto head iris.zip/iris.data                   # header-less: columns column_1 … column_5
lakeleto head bank+marketing.zip/bank.zip/bank-full.csv   # a ZIP inside a ZIP, `;`-separated
lakeleto query 'SELECT "Result", count(*) FROM t GROUP BY 1' --table t=phishing+websites.zip
lakeleto open "default of credit card clients.xls" # a spreadsheet's first sheet
```

- **A ZIP** opens as its one table. A `.txt`, `.dat`, `.test` or YAML file in it counts only when
  nothing else does, since a dataset often ships its notes as `.txt` and its settings as YAML.
  With more than one, Lakeleto lists them with the path to open each by: the archive's path, then
  the table's inside it. The browser shows an archive as a folder. Nothing is extracted to disk.
- **Plain-text tables** (`.data`, `.test`, `.txt`, `.dat`) are sniffed:
  - the separator, including runs of spaces;
  - whether the first row is a header;
  - lines before the table, such as `adult.test`'s `|1x3 Cross validator`;
  - the spaces after each comma;
  - `?`, which the UCI repository writes for a missing value.

  `schema` says what it found, on its `read as:` line. A first row is a header when it is text
  over columns of numbers, or names of another length than a column whose values all share one.
  A file whose every column is text of varying length cannot show its header that way: it reads
  as having none, its first row data, and `read as:` says `with no header`. Column names are in
  the dataset's `.names` file, which is prose, so a table without a header is `column_1`,
  `column_2`… (rename in SQL: `SELECT column_1 AS sepal_length …`). The browser and MCP's `list`
  show a `.txt` or `.dat` only in a folder that holds no other table, since it is so often the
  notes beside one; it opens by its path either way.
- **A CSV split on `;`**, as Excel writes it in much of Europe, is read on its `;`. Text in
  Windows-1252 rather than UTF-8 is read as such, told by its first 64 KiB.
- **ARFF** reads as its header declares. Nominal values that look like numbers (`{-1,1}`) stay the
  labels they are; `CAST` them in SQL to compute with them.
- **Spreadsheets** read their first sheet with cells: `read as:` names it and the workbook's other
  sheets. The header is the widest row of text above the data: a title above it is skipped, and a
  row of text below it is data. A column of numbers, dates or booleans is typed so; a column that
  mixes kinds is text.
- A column the first rows read as whole numbers, which turns out to hold `77.5` further down, is
  read as numbers with a fraction: the whole file's types are used once a value does not fit.
- Reading a URL (`https://…zip`) is not supported yet: download the file first.

### Compressed files, and Arrow files from Python

A compressed text file opens as the format it holds, and an Arrow file as the table it is:

```bash
lakeleto open logs/2026-07-18.ndjson.gz        # gzip: decompressed as it is read
lakeleto head exports/orders.csv.zst -n 20     # zstd, bzip2 and xz too
lakeleto open features.feather                 # df.to_feather(…) in pandas, df.write_ipc(…) in Polars
lakeleto schema features.feather               # the exact row count, from the file's footer
lakeleto open events.avro                      # Avro, as Spark, Kafka Connect and fastavro write it (--features avro)
lakeleto open export.yaml                      # YAML, MessagePack and CBOR read as the JSON they hold (--features yaml, msgpack, cbor)
```

- **Compressed text:** `.csv`, `.tsv`, `.json`, `.ndjson` and `.jsonl` with `.gz`, `.zst`, `.bz2`
  or `.xz` after them. A file in an object store is decompressed as it streams, so the first rows
  arrive without a download. Every build reads gzip; zstd, bzip2 and xz need
  `--features compression` when you build from source, and the release binaries have it. A read
  stops at 4 GiB of decompressed bytes, which `--max-decompressed` changes: the guard against a
  small file that inflates without end.
- **Parquet from Polars:** Polars compresses Parquet with zstd unless told otherwise, as Iceberg
  does its data files; pyarrow, pandas, DuckDB and Spark use Snappy. Every build reads Snappy, gzip
  and LZ4 Parquet; zstd and Brotli need `--features compression` when you build from source
  (`iceberg` reads zstd too), and the release binaries have it. A build without them refuses such
  a file's rows, naming the feature; `schema`, `info` and `profile --fast`, which read only its
  footer, work all the same.
- **Arrow:** `.arrow`, `.feather` and `.ipc` files, and `.arrows` streams, as pyarrow, pandas,
  Polars and `lakeleto -o arrow` write them. A file says how many rows it holds in its footer, so
  the grid knows its end, and a window reads only the batches it covers, from an object store too.
  Feather's default LZ4 compression reads in every build, zstd with `compression`. Feather v1 files,
  from pyarrow before 0.17, are not read.
- **Avro:** `.avro` files, as Spark, Kafka Connect, BigQuery exports and fastavro write them,
  with `--features avro` when you build from source. The release binaries do not have it yet.
  The grid knows the end of the file from its blocks, and a window reads only the blocks it
  covers. Logical types (decimals, dates, timestamps, UUIDs) arrive typed. A union of several
  types is a struct with a field for each, so `SELECT choice.long FROM t` works. deflate and
  snappy blocks read with `avro`; zstandard, bzip2 and xz need `compression` too.
- **YAML, MessagePack and CBOR:** `.yaml` and `.yml`, `.msgpack` and `.mpk`, and `.cbor` files,
  with `--features yaml`, `msgpack` or `cbor` when you build from source. The release binaries do
  not have them yet. Each reads to the rows the same data written as JSON does: a records member
  is found, or named with `--json-path`, and a stream of YAML documents, MessagePack values or
  CBOR items is a row each. Bytes are hex, timestamps are RFC 3339 text, and NaN is null. YAML is
  read as YAML 1.2: `yes`, `no` and Norway's `NO` stay text, as do `017` and dates, and aliases
  and merge keys (`<<`) are expanded, up to 16 times the file's size. A build without `yaml` does
  not list `.yaml` files as tables, as most are configuration, and one with it lists them only in
  a folder that holds no other table.
- **Time zones:** a tz-aware UTC column, a pandas `datetime64[…, UTC]` or a pyarrow
  `timestamp[us, tz=UTC]`, shows as `2024-01-02T03:04:05Z` in every build, and so does a column
  in an offset such as `+02:00`. Another zone, such as `Europe/Paris`, is shown in its own time by
  the release binaries and the image. A build from source without `--features sql` has no time
  zone database, and refuses such a column in text output, naming its zone.

---

## 4. Example — explore a table in the browser

Once a file is open:

- **Grid** — scroll rows, from the first to the last: the grid reads them a window
  at a time as you scroll, so a two-million-row file stays smooth. A CSV, TSV or
  JSON file's total isn't known until its end is read, so the footer says
  `≥ N` and the scrollbar grows as you scroll. Type in a
  column's **filter** box: plain text is a *contains* match; prefix
  `>` `<` `>=` `<=` `=` `!=` for comparisons (e.g. `>= 100` on an amount column,
  or `Singapore` on a city column). Click a header to **sort** (empty cells go
  last either way; a database table sorts as its database does), a cell to copy
  it, a row's number for the full **Row detail** panel.
- **Schema** — every column, its type, nullability, and the exact row count.
- **Profile** — per-column null %, distinct count, min/max, and sample values —
  a fast data-quality read on any file — and each column's **distribution**: a histogram
  for a number, date or time, the most frequent values for text and booleans, drawn beside
  its type. Open a column (its `›`) to draw it large; hover a bar for its range or value and
  count. A distribution is over the rows the profile scanned, as the header says, and a
  footer-only profile (`--fast`) has none.
- **Diff** — what changed between this table and another, or one of its own snapshots
  (type `@41` for version 41): the columns, the row count, each column's nulls, min and max, and
  with a **key** the rows added, removed and changed. The same report as
  [`lakeleto diff`](#what-changed-since-yesterday-diff). It reads nothing until you press
  **Compare**; exact statistics read both tables whole, so on a large table pick footers or a
  sample. Offered only by a server that answers it, as `lakeleto serve` does.
- **SQL** — read-only `SELECT … FROM t`. Results render in the same grid, or as a chart:
  press **Chart** above them ([Chart an answer](#chart-an-answer)). On a server started with
  `--write-dir`, **Save as table…** beside **Run** keeps the query's whole answer as a table
  ([Keep an answer as a table](#keep-an-answer-as-a-table)).
- **Download view** — save the *current* (filtered + sorted) view as CSV, JSON,
  or Parquet.

Everything above is also a one-shot terminal command for scripting:

```bash
lakeleto schema  sales.parquet
lakeleto head    sales.parquet -n 20
lakeleto profile sales.parquet
lakeleto profile --fast sales.parquet          # instant, from Parquet footer stats
lakeleto query "SELECT city, count(*) n FROM t GROUP BY city ORDER BY n DESC" --file sales.csv
lakeleto head sales.parquet -o json | jq .     # pipe-friendly
```

### Output for other tools

`-o` picks the format (`table`, `json`, `ndjson`, `csv`, `tsv`), and for rows, from `head`, `query`
and `catalog ls`, three that keep their types for the next program: `parquet`, `arrow` and
`arrows`. `--out <file>` writes to a file instead of stdout and, with no `-o`, takes the format
from the file's extension:

```bash
# A Parquet file DuckDB, Polars, pandas or Spark reads as a table, with its types:
lakeleto query "SELECT * FROM t WHERE amount > 100" --file sales.csv --out big.parquet
duckdb -c "SELECT city, sum(amount) FROM 'big.parquet' GROUP BY city"

# An Arrow stream straight into Python, with no file in between:
lakeleto head sales.parquet -n 100000 -o arrows | python -c '
import sys, polars as pl
print(pl.read_ipc_stream(sys.stdin.buffer).describe())'

# An Arrow file (Feather v2) for pandas.read_feather or polars.read_ipc:
lakeleto head sales.parquet --out sample.arrow
```

- **`arrow` or `arrows`.** `arrow` is the Arrow IPC *file* format, what `.arrow` and `.feather`
  name, and its readers look for an index at the end of the file. `arrows` is the *stream* format,
  which a reader takes from a pipe as it arrives (`polars.read_ipc_stream`,
  `pyarrow.ipc.open_stream`). DuckDB reads the Parquet file, but takes neither format from a pipe.
- **Nested columns stay nested.** A list, struct or map is the formats' own, where `csv` writes
  it as JSON text. A dictionary-encoded column, such as a pandas or Polars categorical, keeps its
  dictionary in `parquet` and `arrows`; `arrow` writes its values, because that format holds one
  dictionary per column for the whole file.
- **`--out` is all or nothing.** The file appears only when the command succeeds. A failed run
  leaves no half-written file, and keeps the one that was there. On Unix it also keeps that
  file's permissions, so a report you made private stays private, and nobody else can read the
  output while it is being written. A run you interrupt keeps the old file too, but can leave
  its hidden temporary file beside it, named `.lakeleto.<pid>-<hex>.tmp`, for you to delete.
  A symbolic link is followed, unless it is another user's in a folder like `/tmp`. A device, a
  named pipe or stdout by its path (`/dev/null`, `/dev/stdout`) is written to as the output comes,
  so there a failed run can leave half of it.
- **Not on a terminal.** These three are bytes, so Lakeleto refuses to print them to a terminal:
  give `--out`, redirect, or pipe.
- **Parquet needs `--features parquet-out`** when you build from source. The release binaries
  and the image have it; without it, `-o parquet` is refused before anything is read. Its writer
  is about 530 KB of the default build, where the Arrow writers are about 110 KB, so every build
  writes `arrow` and `arrows`.

### Keep an answer as a table

A query you'll come back to can be kept as a table of its own, which the browser lists and every
tool reads:

```bash
lakeleto create-table marts/revenue_by_city --write-dir ./tables \
  --table orders=./orders.parquet \
  --sql "SELECT city, sum(amount) AS revenue FROM orders GROUP BY city"
```

That writes `./tables/marts/revenue_by_city.parquet`. Lakeleto never replaces a table: run it
again and it refuses, so pick a new name (`marts/revenue_by_city_2026_07`). `--sql-file
mart.sql` reads the SQL from a file.

### Refresh a table every day: a mart

An answer a dashboard reads every morning is a **mart**: each run writes a new version, and
`@latest` names the newest one that passed its checks.

```bash
lakeleto create-table marts/revenue --version --write-dir ./tables \
  --table orders=./orders.parquet --sql-file revenue.sql
```

The first run writes `./tables/marts/revenue/v<UTC timestamp>.parquet` and promotes it. Each run
after that checks its version against the one before: no column removed or changed, and no more
than a tenth of the rows gone (`--max-row-drop 25` allows a quarter). With `--contract
orders.yaml`, every row is also held to that data contract, as `lakeleto check --contract` holds a
table (the release binaries have the `contracts` feature this needs from 0.6). A version that
passes moves
`@latest`; one that fails stays where it is, unpromoted, the command exits `3`, and dashboards
keep showing the last good one. Each promotion leaves a record in
`./tables/marts/revenue/promoted/`, saying which version it promoted, against which, and the
checks it passed, the contract among them by name.

```bash
lakeleto head ./tables/marts/revenue@latest
lakeleto head --unpromoted ./tables/marts/revenue/v20261130T040000Z.parquet   # why did it fail?
lakeleto create-table marts/revenue --write-dir ./tables --withdraw v20261130T040000Z
```

A server reads it the same way: `/v1/export?path=./tables/marts/revenue@latest` is always the
latest good version, and its `lakeleto-mart` header says which. A version that failed its checks
is never served. In the browser (`lakeleto serve`), the mart shows in the file list with ◈:
click it for its versions, newest first, with which is `@latest`, which failed or was withdrawn,
and the checks each one passed. **Open @latest** opens what dashboards show, **Diff** on a
version compares it with the one it was checked against, and **◫ Open in dagpane** downloads a
dashboard of `@latest` ([below](#open-a-mart-in-dagpane)). CONFIG's "Marts" has the rest.

In the browser, start the server with `lakeleto serve --write-dir ./tables`, and **Save as
table…** appears in two places:

- **The SQL tab**, beside **Run**. It runs the query whose result is shown again on the server
  (the SQL that ran, not an edit made since) and writes its whole answer, not the 200 rows the
  tab shows, read as that run read it (**Flatten structs**, JSON **Records**), so the table has
  the columns the tab showed. The server holds that
  answer in memory, so past 1,000,000 rows or 512 MiB it is refused, never shortened: use
  `create-table`, which streams.
- **A cached run** in the history, when the run is known to be whole.

Either way the new table opens in a tab of its own.

### Keep a history of checks: a data-quality mart

`check` says whether a table is still what it was tonight. Its reports, kept, say how it has
been: `create-table --check-report` makes them a table, a row for each gate of each check, and
as a mart, the history a dashboard shows.

```bash
lakeleto check ./tables/orders.parquet --baseline checks/orders.json --update -o json \
  > reports/orders-20261130.json
lakeleto create-table dq/checks --version --write-dir ./tables --check-report reports/*.json
lakeleto query "SELECT checked_at, table_name, gate, reason FROM t WHERE gate_status = 'fail'" \
  --file ./tables/dq/checks@latest
```

Keep every report, a failed check's above all: each version of `dq/checks` is made from all of
them, and one made from fewer rows than the version before it is not promoted, so a report left
out cannot drop out of the history unnoticed. A check that could not run (exit 1: the table
missing, say) prints no report. CONFIG's "Check reports as a table" has the columns, and a
nightly step that keeps only the reports that were printed.

### Chart an answer

A SQL result, and a run's cached result, can be drawn instead of listed: press **Chart** above
it, and **Table** to go back. The app picks a first chart from the result's columns, the first
column that isn't a number along x and the first number up y, and the selects above the chart
change it:

- **Bar** — a bar per row, in the result's order, standing on zero. The chart for
  `SELECT city, sum(amount) AS revenue FROM t GROUP BY city ORDER BY revenue DESC`.
- **Line** — a number over a date, a time or a number, joined in x's order.
- **Area** — a line with the space under it filled down to zero, so its axis starts there, as a
  bar's does. For a quantity whose size matters over time, not only its direction.
- **Scatter** — a point per row: a number against a number, a date or a time.
- **Donut** — a slice per row, each row's number as its share of their sum, with the sum in the
  middle and every slice's name, number and share listed beside the ring.
  - A slice has a size, so a row whose number is zero, negative or missing is left out, and the
    caption counts those.
  - Past eight rows, the seven largest keep their own slice and the rest are one grey slice
    named for how many they are. For more parts than that, or parts close in size, bars read
    better.
  - Its slices take the palette in order, so it has no colour select and draws no layers.
- **Histogram** — one number, date or time column binned as the Profile tab bins it: round
  widths for a number, even ones for a date or a time.

Over a text column, a line, an area or a scatter puts a row at each step, in the result's order.
y is always a number column, and only the kinds the result's columns can draw are offered.
Hover a bar, a point or a slice for its row's values.

Two more selects appear beside the kind when it has them. Neither changes a value or an axis,
only how the marks are painted, and both are kept with the chart:

| Kind | Line | Look |
|---|---|---|
| Bar | | Plain, Gradient, Hatched, Glow |
| Line | Straight, Smooth, Steps | Plain, Dashed, Glow |
| Area | Straight, Smooth, Steps | Plain, Gradient, Hatched, Dotted |
| Scatter | | Plain, Glow |
| Donut | | Plain, Glow |

- **Smooth** is a curve through every point that never rises above or dips below the two values
  it joins, so it shows no peak the data does not have. **Steps** hold each value level around
  its own x and turn halfway to the next.
- **Gradient** fades a bar from its value's end towards zero, and an area from the top of the
  plot to zero. **Hatched** and **Dotted** fill with lines or dots of the series' colour.
  **Glow** puts a soft halo of the mark's own colour behind it.
- A chart of several series, split by a column or with layers, draws them all in the same line and
  look, each in its own colour.

**Colour by a column.** An answer in long form, such as
`SELECT month, region, sum(amount) AS revenue FROM t GROUP BY 1, 2`, holds several series in one
column. **colour by** draws a bar, line, area or scatter for each value of that column, named in a
legend. For bars and areas a select beside it then puts the series **Side by side** (areas:
**Overlaid**) or **Stacked**.

- **A stack's height is the sum** of its rows, and hovering any part gives its own value and that
  sum. Values below zero stack down from zero, apart from those above it. Where a series has no row
  it adds nothing, and the caption counts those places.
- **Nothing is added up for you otherwise.** Of two rows with the same x and the same series, the
  first is drawn as a bar and the caption counts the other: `GROUP BY` both columns to draw their
  sum.
- **Colours go to the values in their own order**, not the rows', so another run that returns the
  same values colours them the same. Rows with no value in the column are a series of their own.
- **Eight colours, so eight series at most.** With more values, the seven largest keep a colour.
  The others are one grey series, their sum in a stack and all their points in a scatter; bars,
  lines and areas that don't stack leave them out, and the caption says how many.
- A saved query laid over the chart takes a colour from the other end of the palette, and stands on
  the stack when the chart is stacked.

- **It draws the rows the tab holds:** the first 200 of a SQL result, the first 500 of a cached
  run. The caption says how many it drew, how many it left out for having no value to draw, and
  when those rows are not the whole answer (`the first 200 of 5,000 rows`, or that the query
  stopped at its row cap). To chart a big table, aggregate in the SQL, so each row is a bar or a
  point.
- **Kept with the query.** The chart belongs to the tab, and **Save query** keeps it, so the
  query reopens as its chart. If the query's columns change so the chart no longer fits, the
  first chart that fits is drawn, with a note that says so.
- **A colour of its own.** The **colour** select picks one of eight palette colours, blue (the
  accent) by default. Each has a light and a dark shade, so the chart reads in either theme, and
  the colour is kept with the chart when the query is saved. **Open in dagpane** does not carry
  it: dagpane draws the pane in its own colours.
- **Drawn by the app.** No chart library and nothing fetched: the chart is SVG, in the page's
  colours.

### Open a saved query in dagpane

A chart answers once. To keep answering — a dashboard that shows the query's answer as it is now,
whenever someone looks — open the saved query in dagpane, the dashboard server: hover its row
under **Saved queries** and press **◫**. Lakeleto downloads `<name>.dagpane.toml`, a dashboard
with one pane, the query's chart as dagpane draws it:

```bash
dagpane check revenue-by-city.dagpane.toml    # reads the query once and says what is wrong
dagpane run revenue-by-city.dagpane.toml      # serves the dashboard at http://127.0.0.1:8787
```

- **Live.** The dashboard reads the query from this Lakeleto, which runs it again each time —
  every 5 minutes while someone is viewing it (`refresh_secs` in the file). An edit to the saved
  query reaches the dashboard without a new file; Lakeleto must be running for it to read.
- **The query needs a connection**, so the dashboard knows which table it reads: **★ Save
  source** first, open the source from **Connections**, and save the query from that tab. Its
  `{{variables}}` are the workspace's, put in by the server.
- **Its chart, as dagpane draws it:** a bar is a bar; a line over numbers, dates or times is a
  line, its points in x's order; a line over text is bars. An area is the line along its top,
  and a donut is bars of the same numbers. dagpane draws no scatter or histogram, so those, and
  a query with no chart, are the result as a table; so is a chart split by a column, since a
  dagpane pane draws one series. The file says which, and why. A look or a
  curve is Lakeleto's own and is not carried over.
- **A token is named, never written.** On a server started with `--token`, set `LAKELETO_TOKEN`
  to it before running dagpane; dagpane sends it in a header, and over a network only over
  `https`.
- **dagpane reads URLs only when built with `--features http`.**
- **Whole or refused.** A result past 1,000,000 rows is refused, never cut: aggregate in the SQL.

### Open a mart in dagpane

A [mart](#refresh-a-table-every-day-a-mart) is already the answer a dashboard reads. On its tab,
**◫ Open in dagpane** downloads `<mart>.dagpane.toml`, a dashboard of the mart's `@latest`:

```bash
dagpane check revenue.dagpane.toml    # reads the mart once and says what is wrong
dagpane run revenue.dagpane.toml      # serves the dashboard at http://127.0.0.1:8787
```

- **It follows `@latest`.** The dashboard reads `/v1/export?path=<mart>@latest`, which the server
  resolves on each read. Every 5 minutes while someone is viewing it, dagpane asks whether it
  moved (a `HEAD`, which reads no row) and reads the mart only when it did. A refresh that is
  promoted reaches the dashboard with no new file; one that fails its checks leaves it on the
  last good version. To show one version for good, as a pack does, put the version's file in the URL in
  place of `@latest`.
- **Nothing promoted, nothing offered.** While `@latest` names no version the button is off.
- **The file names where the mart is.** Its URL holds the server's address and the mart's path,
  percent-encoded. Under `--root` the path is inside the root (`marts/revenue@latest`), so the
  file keeps working when the server is started from another folder; without `--root` it is the
  path on the server the tab was opened by (`/srv/tables/marts/revenue@latest`), and whoever reads
  the file learns that much of the server's folders. Share it as you would the server's address. It holds no token: with one set, `bearer_env` names the variable dagpane reads
  it from.
- **A table, to start.** A mart has no chart of its own, so the pane is the mart as a table; the
  file says how to make it a bar or a line.
- **Whole or refused.** An export holds at most 1,000,000 rows, and a server at protocol 1.14
  refuses one of a larger mart, so the dashboard's source takes that many (`max_rows = 1000000`).
  An older server, or one reading through another with `--remote-url`, says nothing when a mart
  has more, so the source then takes one row fewer (`max_rows = 999999`): dagpane refuses an
  export that may have been cut rather than show part of the mart as all of it. A mart is meant
  to be aggregated well under that.
- **A token is named, never written**, and dagpane needs `--features http`, as for a saved query.

---

## 5. Example — batch-query many files at once ("Run across")

**Run across** runs *one* SQL query against *several* files and shows the results
side by side. It's built for same-shape files — daily dumps, per-region exports,
partitions — where you want the same aggregation over each and a quick compare.

Because each source is registered as the table **`t`**, write the query against
`t` and it runs once per selected source.

1. Open each file you want to compare (one tab each), e.g.
   `orders-2026-07-16.parquet`, `…-07-17.parquet`, `…-07-18.parquet`.
2. On each tab, click **Save source** — they appear under **CONNECTIONS** on the
   left. *Run across targets these saved connections.*
3. On any tab, open the **SQL** sub-tab and type your query over `t`:
   ```sql
   SELECT count(*) AS rows, round(sum(amount), 2) AS revenue FROM t
   ```
4. Click **▶ Run across…** (it enables only on the SQL tab). A dialog lists every
   connection as a **target** with a checkbox and the shared, editable SQL.
5. Tick the targets → **Run**. Each file executes the same SQL; you get one
   result row per file. A file whose schema doesn't fit the query shows an error
   on *that* row only — the others still run.

> **CLI equivalent** for scripting a fan-out — loop the same query over files:
> ```bash
> for f in exports/orders-2026-07-*.parquet; do
>   echo "== $f =="
>   lakeleto query "SELECT count(*) rows, round(sum(amount),2) revenue FROM t" --file "$f" -o json
> done
> ```

**Related, but different:** the sidebar's *Run folder* runs each **saved query**
(each with its *own* SQL) once — a saved report pack. *Run across* is one SQL
over many sources.

---

## 6. Example — reusable values with variables (`{{...}}`)

Variables are **Postman-style `{{key}}` placeholders**. They're resolved in **both the
SQL and the path** right before a query runs — a literal text substitution
(`{{key}}` → its value). They live per-workspace and persist.

**Set one:** sidebar → **Variables** → **+ Variable** → a key and a value, e.g.
`city = Singapore`, `min_amt = 100`, `day = 2026-07-18`.

**Use in SQL** (the current source is the table `t`). Because it's a literal replace,
**you write the quotes** for string values and leave numbers bare:

```sql
-- {{city}} → Singapore   (you supply the quotes)
SELECT * FROM t WHERE city = '{{city}}'

-- numeric → no quotes
SELECT tier, count(*) AS n, round(avg(amount_usd), 2) AS avg_usd
FROM t
WHERE amount_usd > {{min_amt}}
GROUP BY tier
ORDER BY n DESC

-- date / timestamp
SELECT * FROM t WHERE order_ts >= TIMESTAMP '{{day}} 00:00:00'
```

**Use in the path box too** — swap the source without retyping it:

```
C:\exports\orders-{{day}}.parquet
s3://my-bucket/events/{{day}}.parquet
```

Change `day` once and every tab/query that references `{{day}}` re-points.

Notes:

- It's a **literal substitution**, not a bound parameter — quote strings yourself,
  leave numbers unquoted. (So don't paste untrusted text into a value.)
- An **unresolved** `{{x}}` shows an "unset" warning chip in the toolbar until you
  define it.
- Pairs well with **Run across** (§5): one `{{min_amt}}` query fanned over many files.

## 7. Example — read your S3 / GCS / Azure data locally

Point Lakeleto at an object-store URI and it reads the table **with your own
credentials and zero hosted compute** — the bytes go straight from your bucket to
your machine, nothing is uploaded, and no hosted or remote Lakeleto service is in
the path. The only Lakeleto process is the CLI (or a local `lakeleto serve`)
running on your own machine.

Credentials come from the environment, exactly as the cloud SDKs expect:

```bash
# AWS S3 (and S3-compatible: MinIO, Cloudflare R2, … via AWS_ENDPOINT)
export AWS_ACCESS_KEY_ID=…  AWS_SECRET_ACCESS_KEY=…  AWS_REGION=us-east-1
lakeleto schema s3://my-bucket/events/2026-07-18.parquet
lakeleto head   s3://my-bucket/events/2026-07-18.parquet -n 20

# Google Cloud Storage
export GOOGLE_APPLICATION_CREDENTIALS=/path/to/key.json
lakeleto profile gs://my-bucket/events.parquet

# Azure Blob
export AZURE_STORAGE_ACCOUNT_NAME=…  AZURE_STORAGE_ACCOUNT_KEY=…
lakeleto schema az://my-container/events.parquet
```

Browse a bucket prefix in the **UI**, same grid as local disk:

```bash
lakeleto serve                     # then in the browser, open a source and paste:
#   s3://my-bucket/warehouse/
```

Details worth knowing:

- **Schemes:** `s3://` (`s3a://`), `gs://` (`gcs://`), `az://`
  (`azure://` / `abfs[s]://` / `adl://`).
- **Ranged reads:** remote **Parquet** is read with range requests — only the
  footer plus the row groups a window touches — so it stays larger-than-memory
  just like local files.
- **Streamed JSON and CSV:** remote **JSON** and **CSV** are read as they
  arrive. A grid window or a SQL pass over JSON requests the object and stops
  the transfer where it stops reading; a JSON records member (`/data`) is
  fetched by its byte range once located; a CSV read is one request, its schema
  inferred from the rows it reads; and every request asks for the version (ETag)
  the read began with, so an object replaced mid-read fails that read rather
  than mixing two versions. A long read — a large object, or a query result read
  slowly — that outlasts the store's request timeout carries on from where it
  stopped.
- **Iceberg and Delta tables:** a table's prefix opens it
  (`lakeleto open s3://my-bucket/warehouse/orders`), told apart by its `_delta_log/` (Delta) or
  `metadata/` (Iceberg). Its metadata, or its log and checkpoint, are read through the store, and
  its data files by ranged requests, as far as a read goes: nothing is copied to disk.
- **S3-compatible stores:** set `AWS_ENDPOINT=https://…` for MinIO, R2, etc.
- **Env-only:** credentials are read from the environment and nowhere else; they
  are never written to disk or a config file.
- Every operation — schema / head / profile / grid / SQL / export / browse — works
  over a remote URI exactly as it does locally.

> **Note:** with `--root` set, object-store URIs are refused (root confines reads
> to a local directory). Run without `--root` — or on a trusted machine — when
> reading remote data.

---

## 8. Example — query a database (SQLite · Postgres · MySQL)

Lakeleto can point at a **live database** the same way it points at a file — your
own connection, **read-only**, nothing copied. SQLite, Postgres, and MySQL all
ship in the release binary.

A database is addressed by a **connection URI**:

```text
sqlite:///C:/data/app.db                       # SQLite file (Windows: forward slashes, triple slash)
sqlite:///home/me/app.db?table=orders          #   …one table
postgres://user:{{PGPASS}}@host:5432/shop      # Postgres
mysql://user:{{MYSQLPASS}}@host:3306/shop      # MySQL
```

A URI **without** `?table=` opens the whole database and **lists its tables**; add
`?table=<name>` to open one directly.

**Add it in the UI** — sidebar **CONNECTIONS → ＋** → pick **SQLite / Postgres /
MySQL** → paste the URI (+ an optional table) → **Add**. The connection is saved
and opened. Editing a connection (the ✎ on its row) reopens the same form.

> **Passwords:** use a `{{VAR}}` in the URI (e.g. `…:{{PGPASS}}@…`) and define
> `PGPASS` under **Variables** — the secret is substituted at query time and is
> **not** stored in the workspace file. (See §6.)

Once connected:

- **Browse tables** — a whole-database connection lists its tables in **Files**;
  click one to open it.
- **Explore** — the usual **Grid / Schema / Profile**, with column filters + sort
  pushed down to SQL against the database.
- **Run SQL** on the **SQL** tab — query the real database tables directly (not a
  single `t`), e.g.
  ```sql
  SELECT city, count(*) AS n, round(sum(amount), 2) AS total
  FROM orders GROUP BY city ORDER BY n DESC
  ```

Read-only by design (an explorer, not an editor) — write statements are refused
and the connection is opened read-only. NUMERIC/DECIMAL render as numbers and
dates/timestamps as text.

**From the terminal**, a database URI goes wherever a path does:

```bash
lakeleto head 'sqlite:///home/me/app.db?table=orders'
lakeleto schema 'sqlite:///home/me/app.db?table=orders'
lakeleto query --file 'sqlite:///home/me/app.db' \
  "SELECT city, count(*) AS n FROM orders GROUP BY city ORDER BY n DESC"
```

The SQL runs on the database itself, so it names the database's own tables.

## 9. Example — lakehouse tables (Iceberg · Delta · partitioned Parquet)

Point Lakeleto at a lakehouse table directory and it reads the **correct current
snapshot**, not the raw files. All auto-detected — no format flag needed.

**Iceberg** — a directory containing `metadata/`:

```bash
lakeleto open ./warehouse/db/orders            # local Iceberg table
```
Reads the current snapshot's Parquet data files (incl. merge-on-read positional and
equality deletes), every file in the table's current schema. A column, or a field inside a
struct, a list or a map, is found in a file by its field id, whatever it was called then. One
an older file does not have reads as Iceberg says it should: the file's partition value where
the table is partitioned by the column (as in a table migrated from Hive), a column of a name
the table's name mapping gives, the column's v3 initial default, or null. A file's column of a
type that Iceberg does not widen to the table's is refused by its name, not shown as null, and so
is a list or a map whose initial default a file needs. In a table with a `variant` or a `geometry`,
which Lakeleto does not map, that column is shown as Parquet has it.
Also works over object storage — an `s3://bucket/warehouse/db/orders`
prefix with a `metadata/` child auto-detects as Iceberg and is read with your own
env credentials (see §7 for the AWS/GCS/Azure vars):
```bash
lakeleto open s3://my-bucket/warehouse/db/orders
```
It is read in place. Lakeleto fetches the current snapshot's metadata and manifests,
then reads data files by ranged requests, only as far as a read goes: a page of the
grid reads part of one file. Earlier snapshots, and files the table no longer uses,
are never fetched, and nothing is copied to disk.

**Iceberg through a REST catalog** — name the table, not where it is
(`--features catalog`; Polaris, Lakekeeper, Nessie, Unity Catalog):

```bash
# ~/.lakeleto/catalogs.toml
#   [catalog.prod]
#   uri = "https://polaris.example.com/api/catalog"
#   warehouse = "analytics"
#   oauth2-server-uri = "https://polaris.example.com/api/catalog/v1/oauth/tokens"
export LAKELETO_CATALOG__PROD__CREDENTIAL='<client-id>:<client-secret>'

lakeleto catalog ls                         # the configured catalogs
lakeleto catalog ls catalog://prod/         # prod's namespaces
lakeleto catalog ls catalog://prod/sales/   # what is in sales
lakeleto info catalog://prod/sales/orders   # rows, columns, and whose credentials read it
lakeleto open catalog://prod/sales/orders   # in the browser
lakeleto query "SELECT count(*) FROM t" --table t=catalog://prod/sales/orders
```
The catalog says which metadata is current and vends credentials for the table's
files, which Lakeleto keeps in memory and asks for again before they expire. In the
browser, open a `catalog://` reference from **Open a source**: the sidebar then lists
its namespace, and its folders and tables open like any others. Keys, environment
variables and the credential order are in
[CONFIG.md](./CONFIG.md#catalogs-catalogstoml).

**Delta Lake** — a directory containing `_delta_log/`:

```bash
lakeleto open ./warehouse/delta_orders
```
Lakeleto replays the transaction log (`_delta_log`), so an overwritten or
row-deleted table reads the **right rows** — not the stale/removed Parquet files
still sitting on disk. Partition columns are filled from the log. The replay
starts from the newest checkpoint, so a table whose old commits log cleanup has
removed reads correctly; a commit missing after the checkpoint is an error, never
a table read short. The same table in an object store opens the same way
(`lakeleto open s3://my-bucket/warehouse/delta_orders`), read as your identity,
with nothing copied to disk. (V2 checkpoints, named with a UUID or keeping their
files in `_sidecars/`, aren't read yet: a table only one can rebuild is refused,
naming it.)

**Hive-partitioned Parquet** — a directory of `date=…/region=…/*.parquet`:

```bash
lakeleto open ./warehouse/sales_lake
```
Read as one table with the `key=value` partition directories exposed as columns.

**SQL over all of these** works on the **SQL** tab (and `lakeleto query`) — the
current table is `t`, partition columns included:
```sql
SELECT region, count(*) AS n, round(sum(revenue), 2) AS rev
FROM t GROUP BY region ORDER BY n DESC
```

---

## 10. Example — let an AI agent read your tables (MCP)

`lakeleto mcp` lets an AI agent read your tables: Claude Code, Claude Desktop,
Cursor, or any other client of the [Model Context Protocol](https://modelcontextprotocol.io).
The client starts it and talks to it on its stdin and stdout, so there is nothing
for you to run. Everything it can do is read.

**Claude Code** — add it, confined to your project's `data/` folder:

```bash
claude mcp add lakeleto -- lakeleto mcp --root "$PWD/data"
```

or share it with everyone on the project, in `.mcp.json`:

```json
{
  "mcpServers": {
    "lakeleto": {
      "command": "lakeleto",
      "args": ["mcp", "--root", "${CLAUDE_PROJECT_DIR}/data"]
    }
  }
}
```

**Claude Desktop** — *Settings → Developer → Edit Config* opens
`claude_desktop_config.json` (macOS: `~/Library/Application Support/Claude/`,
Windows: `%APPDATA%\Claude\`). Desktop starts a server from no particular folder,
so give it absolute paths; `which lakeleto` (`where lakeleto` on Windows) prints
the binary's:

```json
{
  "mcpServers": {
    "lakeleto": {
      "command": "/usr/local/bin/lakeleto",
      "args": ["mcp", "--root", "/Users/me/data"]
    }
  }
}
```

**Cursor** — `.cursor/mcp.json` in the project, or `~/.cursor/mcp.json` for every
project:

```json
{
  "mcpServers": {
    "lakeleto": {
      "type": "stdio",
      "command": "lakeleto",
      "args": ["mcp", "--root", "${workspaceFolder}"]
    }
  }
}
```

**From the Docker image**, with the folder mounted read-only (`-i` keeps stdin
open), in any of the files above:

```json
{
  "mcpServers": {
    "lakeleto": {
      "command": "docker",
      "args": ["run", "-i", "--rm", "-v", "/Users/me/data:/data:ro",
               "mancube/lakeleto", "mcp", "--root", "/data"]
    }
  }
}
```

Then ask in plain words — *"what's in orders.parquet?"*, *"which cities have the
most orders?"*, *"is the export the same as the table?"* — and the agent picks the tools:

| Tool | What it does |
| --- | --- |
| `list` | What's in a directory: its subdirectories and tables. Also an object-store prefix, a database's tables, or a catalog namespace. |
| `describe` | What's in a table, without reading its rows: columns and types, the row count, and for a Parquet file each column's null count, min and max from its footer. A CSV or JSON file stores neither, so its types are inferred from its first rows. |
| `preview` | Rows, from any `offset`, optionally only some `columns`. |
| `profile` | For each column: null count and fraction, distinct values, min, max and samples, from a scan of up to `scan` rows. A column's distribution is left out, so a wide table's columns fit the reply. |
| `query` | One read-only SQL statement over the tables it names (`path` is the table `t`). Anything that writes is refused. |
| `checksum` | Whether two tables hold the same rows, in any two formats: `path` and `against`. It returns two counts and two sums, and no row ([what they are](#do-two-stores-hold-the-same-rows-checksum)). |
| `catalog_ls` | The configured Iceberg REST catalogs, their namespaces and their tables. |

What keeps it in bounds:

- `--root <dir>` — only paths under `<dir>` can be read, and relative paths are
  taken from it. Object-store, database and catalog references are refused, as
  with `serve` (§11). Without `--root`, the agent can read whatever your user can.
- `--max-rows <N>` (default `1000`) and `--max-bytes <N>` (default `32768`) — the
  most one call returns. A result that was cut says `truncated` and why, so the
  agent narrows its question rather than filling its context.
- `--timeout <secs>` (default `30`) — a call that runs longer is answered with
  an error. Reading files stops at the deadline; a database query that has
  started runs on to its end, and its result is dropped.
- A refused call says what kind of refusal it is (`forbidden`, `not_found`,
  `query`, `deadline`, `invalid_arguments`, …), so the agent can correct itself.

> The agent sees what the tools return, and so does the service that runs it.
> Point `--root` at data you're happy for both to read.

**From a running `lakeleto serve`.** A server answers the same tools at
`POST /v1/mcp`, so an agent can use the server you already run, under its
`--token` and `--root`, without starting a process of its own:

```bash
export LAKELETO_TOKEN=$(openssl rand -hex 16)
lakeleto serve --root "$PWD/data" --token "$LAKELETO_TOKEN"

# in another terminal
claude mcp add --transport http lakeleto http://127.0.0.1:8080/v1/mcp \
  --header "Authorization: Bearer $LAKELETO_TOKEN"
```

or in `.mcp.json`:

```json
{
  "mcpServers": {
    "lakeleto": {
      "type": "http",
      "url": "http://127.0.0.1:8080/v1/mcp",
      "headers": { "Authorization": "Bearer ${LAKELETO_TOKEN}" }
    }
  }
}
```

A call there has the limits `lakeleto mcp` has with no flags: 1,000 rows, 32 KiB
and 30 seconds. To keep the token from the agents altogether, put
[MCPdef](https://github.com/lucheeseng827/mcpdef) (0.7.0 or later) in front:
[`examples/mcpdef/lakeleto.toml`](../examples/mcpdef/lakeleto.toml) gives it the
token, allows only the read tools, and records each call in MCPdef's audit log
under the agent that made it. Each agent has a key of its own:

```bash
mcpdef keys create --name alice --role reader   # prints alice's key, and the [[key]] for the config
mcpdef run --http --config lakeleto.toml        # with LAKELETO_TOKEN set, as for `lakeleto serve`

claude mcp add --transport http lakeleto http://127.0.0.1:7878/mcp \
  --header "Authorization: Bearer mcpdef_key_..."
```

The tools have their server's name in front there: `query` is `lakeleto__query`.

---

### From a notebook or a JDBC tool (Flight SQL)

The release binaries (from 0.7.0), and any build with the `flight` feature, serve your tables to
any Flight SQL client, read-only:

```bash
lakeleto flight --token s3cret --table orders=data/orders.parquet --table events=s3://lake/events/
```

From Python, with ADBC (`pip install adbc_driver_flightsql pyarrow pandas`; pandas only for the
last line):

```python
import adbc_driver_flightsql.dbapi as flight_sql

conn = flight_sql.connect(
    "grpc://127.0.0.1:50051",
    db_kwargs={"adbc.flight.sql.authorization_header": "Bearer s3cret"},
)
cur = conn.cursor()
cur.execute("SELECT region, sum(amount) AS total FROM orders GROUP BY region")
df = cur.fetch_arrow_table().to_pandas()
```

Off this machine, give it a certificate: `--tls-cert` and `--tls-key` (PEM) make it
`grpc+tls://host:50051`. Plaintext on any address but loopback is refused unless you pass
`--plaintext`, for a TLS proxy or tunnel in front. A client trusts a private certificate with
`"adbc.flight.sql.client_option.tls_root_certs": open("ca.pem").read()` in `db_kwargs`.

Each table is `lakeleto_tables.main.<name>`, which is how a tool that browses catalogs lists it.
Every statement is one read query. A result past `--max-rows` (a million rows unless set) is an
error, not a cut-off answer. [Flight SQL server](CONFIG.md#flight-sql-server) has the details.

## 11. Sharing it safely (beyond your own machine)

By default `serve` binds to loopback (`127.0.0.1`) and the API is open — fine for
your own machine. If you expose it (a shared box, a container), lock it down:

```bash
lakeleto serve \
  --addr 0.0.0.0:8080 \
  --root /data \
  --token "$(openssl rand -hex 16)"
```

- `--root <dir>` — refuse any read or browse outside `<dir>` (and all
  object-store URIs). A relative path is taken from it, wherever the server was
  started. Canonicalized at startup.
- `--token <tok>` — require `Authorization: Bearer <tok>` on every `/v1/*` call
  (or `?token=` on a loopback bind, for a link made by hand; the page never uses it).
  `/healthz` and the SPA stay open so the page
  loads.

Open the page and it asks for the token: the **Connect to a server** dialog opens when the server
refuses the page, with a box for the token (or click **Connect…** at the top right). **Check**
asks the server's `/v1/engines` and nothing else, and shows what it says of itself (its version,
engine, formats, whether it runs SQL, how many rows it answers with); **Connect** then opens its
workspaces. The token goes only to the server it was typed for, in the `Authorization` header, and
is kept out of the page's address; this tab keeps it, so a reload stays signed in. A link of the
form `http://host:8080/#token=<tok>` signs in the same way, for sharing, and is the form
`lakeleto serve` prints and `lakeleto open` launches: a browser never sends a fragment, and the
page takes it out of its address. **Download view** sends the token in the header too: with a
token it fetches the export and hands it over once whole, so a very large export is held in the
tab's memory first; with no token it follows a plain link, which streams. For an export larger
than a tab should hold, fetch `/v1/export` with the header:
`curl -H "Authorization: Bearer <tok>" "http://host:8080/v1/export?path=…&fmt=csv"`.

The dialog also connects to another server, or to this one below a path, but a Lakeleto server
takes no requests from another server's page (it sends no CORS headers): to use a server, open its
own address, unless a proxy in front of it adds them.

Prefer an SSH tunnel or a reverse proxy with TLS over binding `0.0.0.0`
directly. See [OPERATIONS.md](OPERATIONS.md) and [DEPLOY.md](DEPLOY.md).

---

## 12. Where things live · stopping · resetting

- **Workspace state:** `~/.lakeleto/workspaces/<id>/` (`workspace.json`,
  `history.jsonl`, `results/*.parquet`). Override the base with `LAKELETO_HOME`.
- **Stop the server:** Ctrl-C in its terminal.
- **Reset a workspace:** delete its folder under `~/.lakeleto/workspaces/`, or use
  **Delete** in the workspace bar.

## 13. Troubleshooting

| Symptom | Fix |
| --- | --- |
| Double-clicking the binary flashes a window and closes | It's a command-line tool — run it from a terminal (see the README walkthrough). |
| Windows SmartScreen "unknown publisher" | **More info → Run anyway**; the download is cosign-signed with a `.sha256` you can verify. |
| macOS "cannot verify the developer" | Right-click the file → **Open** once, or `xattr -d com.apple.quarantine ./lakeleto`. |
| An object-store URI errors about a missing feature | Use the release binary (all engines built in), or rebuild with `--features object-store`. |
| Port 8080 already in use | `lakeleto serve --addr 127.0.0.1:8090` (any free port). |
| An MCP client shows no Lakeleto tools | Run its command in a terminal, e.g. `lakeleto mcp --root /Users/me/data`: it should wait quietly for input (Ctrl-C to quit). An error there — a `--root` that doesn't exist, a binary built without `mcp` — is what the client hit. Claude Desktop needs absolute paths. |
| A *Run across* / SQL query errors on one file only | That file's schema doesn't fit the query (a column it lacks); the other targets still run. |

---

See also: [CONFIG.md](CONFIG.md) (every flag & env var) ·
[OPERATIONS.md](OPERATIONS.md) · [DEPLOY.md](DEPLOY.md) · the
[README](../README.md) quick tour.
