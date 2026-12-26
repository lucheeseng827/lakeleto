# Changelog

All notable changes to Lakeleto are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project aims to
adhere to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added
- **`lakeleto checksum --state FILE` reads only the data files that are new or have other rows
  deleted,** for an Iceberg, Delta or DuckLake table that is digested again and again. The file keeps
  each data file's sum under a digest of all that it follows from, and no value, name or path of the table's
  ([guide](docs/GUIDE.md#do-two-stores-hold-the-same-rows-checksum)). `-o json` has `files`, with how
  many there are and how many were read.
- **An agent can ask whether two tables hold the same rows:** `checksum`, a tool of `lakeleto mcp` and of
  `POST /v1/mcp`. It takes `path` and `against`, of any two formats, and answers `same` with each one's
  row count and sum, and no row. Each column is written in one form for both, so a `decimal(9,2)`
  compares with a CSV's float. It reads every row of both, within the call's deadline.
- **`lakeleto checksum --columns` takes a column's name in any capitals**, as the spec compares names,
  unless two columns differ in nothing else.
- **Notes.** A workspace holds notes: Markdown written beside the queries, about what a result
  shows and why (protocol `1.17`).
  - **In the web app:** a Notes section in the sidebar, grouped by folder as saved queries
    are (title a note `folder/title`), and a tab to write a note in beside how it reads.
    "Insert link…" writes a link to a saved query, a source or another note, and a click on
    one opens it. A link to something deleted is drawn as broken.
  - **A note is drawn as text.** Markup, a `<script>` and an image in a note are shown as
    typed: nothing in a note runs, and nothing is fetched for one. A link is followed only to
    `http:`, `https:`, `mailto:` or into the workspace.
  - **On the server** a note is part of the workspace document, kept as given. A save from a
    client that knows no notes keeps them, an export of a workspace with notes is a version 2
    bundle that an older Lakeleto refuses, and an import keeps what a note's links name.
  - **Two people in one note:** when both changed it, each keeps their own text in the note
    and gets the other's as "(other version)" beside it, one for each note.
  - **Before going back to an older Lakeleto** on the same workspace folder, export the
    workspaces that have notes: an older server's next save writes the file without them.
  - **A note about a column shows beside that column**, in Schema and Profile, however the
    table was opened. "＋" beside a column, or above them for the whole dataset, starts a note
    attached to it. A link to a column in any note's text (`lakeleto:conn/<id>#<column>`) counts
    the same.
  - **What a note is about says so.** A source and a saved query in the sidebar show how many
    notes are about them and open them, and a note lists the notes that link to it. Notes are in
    the command palette too.
  - **Notes' tabs reopen with the workspace**, titled as the note is now.
  - **A note can show results.** "Insert result…" puts a saved query's table or chart in a note,
    with the queries laid over the chart, or the kept result of a past run as it was that day.
    "Run note" runs the queries it shows, one after another; a query edited since its answer
    says so. Opening a note runs nothing, and running one adds nothing to the run history.
  - A note is attached to a saved source, or to a plain path. A table opened by a database or
    bucket address is saved as a source first: a note is read by everyone in the workspace, and
    such an address can hold a password.
  See [CONFIG](docs/CONFIG.md#notes). The web bundle grew about 41 KB, charts below included; no dependency was added.
- **A chart can be coloured by a column, and stacked.** "colour by" draws a bar, line, area or
  scatter for each value of a column, so an answer with a row for each month and region is one
  series for each region, and bars and areas can stand on each other
  ([guide](docs/GUIDE.md#chart-an-answer)).
  - A stack is as tall as the sum of its rows, and hovering any part says that sum.
  - Past eight values the seven largest keep a colour. The others are one grey series in a stack or
    a scatter, and otherwise left out, with the caption saying how many.
  - Both are kept with a saved query, and a result in a note takes `series=` and `stack=`.
    "Open in dagpane" writes a chart split by a column as a table, and says so.

- **A teammate's change shows up without saving first.** The web app looks at the workspace
  when its window comes back into view, and once a minute while it is in view (never more
  than once in ten seconds). What someone else changed is merged in and said in a line at the
  top; what is on screen and not yet saved stays there and is saved after. Before, an app
  learned of another's change only when its own next save was refused. It is one `GET` of the
  workspace, and one of the person's tabs where the server keeps them.

### Changed
- **Open tabs are kept beside the workspace, not in it** (protocol `1.16`). A workspace
  document held the open tabs, so every tab opened, closed or typed in was a save of the whole
  workspace, and two people in one workspace shared one tab list.
  - **The server:** `GET` and `PUT /v1/workspaces/{id}/tabs` hold the caller's open tabs under
    their own version, with `If-Match` as a workspace save has. `null` is "never saved", told
    apart from `[]`. The workspace document, its `tabs` field and its version are not touched,
    and an export carries the caller's tabs, which an import makes the importer's own.
    `lakeleto serve` tells no caller from another, so it keeps one set per workspace.
  - **The web app** saves its tabs there, and the workspace only when a source, a saved query,
    a variable or its name changes. Two windows of one person merge their tabs when they
    collide. A workspace from before opens on the tabs its document held, once. Against a
    server without the route the app keeps tabs in the document as before, and where a server
    lets a person read but not write, it keeps their tabs in the browser, with no error, stored
    for that person alone. Tabs that were a person's own are never moved into the document.
  - **The save loop is one module** (`frontend/src/saver.ts`), used for the workspace and for
    the tabs, with its own tests.
  - **For code that implements `WorkspaceStore`:** `tabs` and `save_tabs` are new and
    provided: a store that leaves them out keeps no tabs, a server over it answers `501`, and
    the web app falls back to the document.
  See [CONFIG](docs/CONFIG.md#open-tabs-are-each-callers-own).
- **`lakeleto checksum` follows version 1.0 of the row-digest spec**, and says `spec  1.0` where it
  said `0.1-draft`. None of its numbers changes in any 1.x. They are the ones 0.7 gave, except for a
  table with one of these:
  - Some doubles from 8.5 billion up. Where two shortest decimals are equally close, as `.2` and `.3`
    are to 1125899906842624.25, the even one is now taken. Postgres and DuckDB print that one, so a
    file with such a value no longer differs from the table it was copied from.
  - A capital letter past Z in a column's name. Only A to Z are lower-cased now, so `É` and `é` are
    two columns, as they are to Postgres and DuckDB.
- **`lakeleto checksum` sees every value of a CSV or JSON file.** It took a column's type from the first
  rows, 1,000 of a CSV and 20,000 of a JSON file, and cut what came after to it: a time's milliseconds
  where the first times had none, and a JSON field that no record had so far. Two files that differed
  only there had one sum. It now reads the file through for its types first, so such a file is read
  twice, and the sum of one that has such values is another. `query` still goes by the first rows.
- **`lakeleto checksum` takes a CSV's column that has no value**, in all rows or in the first ones. It was
  refused as of no type.
- **`lakeleto checksum` refuses a folder of CSV files whose columns are not the same in each, in the same
  order.** It read a file's values by their place under the names of another file, and gave the sum of
  rows that are in neither. `query` still reads such a folder so.
- **`lakeleto checksum` sees every digit of a JSON file's whole numbers past 2^63**, such as large ids. They
  were read as floats, and two that are next to each other had one sum. They are compared as text, as
  a CSV's are.
- **`lakeleto checksum` refuses an infinite date or timestamp.** Arrow and Parquet have none, and
  DuckDB writes one as the largest number of the type. It was summed as that number, a day in the
  year 5881580, where a database refuses it. In a column of nanoseconds that number is also
  2262-04-11 23:47:16.854775807, pandas' `Timestamp.max`, so a table that marks an open end with it
  has no checksum either.
- **`lakeleto checksum` takes a decimal of more than 38 digits' precision**, as BigQuery's
  `BIGNUMERIC` is exported. It is compared at 18 places at most, and a value of more than 38 digits
  once scaled is refused.

### Fixed
- **`examples/mcpdef/lakeleto.toml` no longer has MCPdef 0.7.0 refuse every tool call.** It asked for a
  session for each agent and took nothing that says which agent is calling. Each agent now has a
  key, which also names it in MCPdef's audit log, and they share one session: with one each, two
  agents could be answered `busy` where the config said a call waits. `examples/mcpdef/check.sh`
  runs the two together, in CI.
- **On macOS, a folder that is written to while it is read under `--root` no longer fails with "Invalid
  argument" now and then.** A link deleted just as it was looked at gave that error; it is passed over,
  as any file deleted meanwhile is.
- **A scatter over a text column with queries laid over it draws every row,** not the first at each
  value.
- **The last date along a chart's x is no longer cut off** at the plot's right edge.
- **Areas over a text column, laid over each other, no longer fold back on themselves** where a
  layer's rows come in another order than the chart's.
- **A far date in Parquet's old timestamp type is the date that was written.** Spark, Hive and Impala
  write timestamps in 96 bits (`INT96`). Lakeleto read them as nanoseconds since 1970, which reach from
  1677 to 2262, and showed any date outside of that as another one, with nothing said: the `9999-12-31`
  that often stands for "no end" was `1816-03-29`. It was so in the grid, SQL, `profile`, `diff` and
  `checksum`, for files, folders, stores and Delta tables (Iceberg tables have an entry of their own below).
  - **They are read as microseconds now,** and shown as `Timestamp(µs)` where they were `Timestamp(ns)`.
    The digits below a microsecond are left out, as DuckDB leaves them out. Where the writer noted another
    unit or a time zone for the column, as PyArrow can, it is read as that says.
  - **The `checksum` of a table with a far date in such a column is another one than before.** So can that
    of a Delta table be whose files have digits below a microsecond: a time before 1970 was rounded up and
    is rounded down, as in any other file, and a list of the old type, which is digested as text, has
    them no more. Any other table's is the same.
  - **A folder in which older files have the old type, and newer ones all microseconds or all nanoseconds,
    is one table** in microseconds, where most were refused for a column of two types; `lakeleto drift`
    finds no conflict in it either. If the newer ones are in UTC, so is the column. Where a writer noted
    another unit or a time zone for the old ones, the newer ones must have the same, as before.
  - **`lakeleto check` takes the two types for one** in a baseline of a Parquet file or folder that an
    earlier version wrote. Such a baseline does not say which of its columns had the old type, so a column
    of today's nanoseconds that is rewritten in microseconds passes too, until the baseline is written
    again (`--update`). One that this version takes through a `--remote-url` server of an earlier one says
    that the column changed, once that server is upgraded. `lakeleto diff` says that the types differ where
    one file has the old type and the other has nanoseconds.
  - **What is left:** SQL over files in a store, or over a pattern of local ones (`data/*.parquet`), still
    reads a far date wrong inside a list whose parts have other names than the Parquet format gives them,
    such as Hive's (`bag.array_element`). SQL over one local file or a folder reads it right, and so does
    the grid, until it is told to sort or filter a file in a store, which SQL does.
- **SQL compares a timestamp with a date before 1677 or after 2262.** `WHERE at < '9999-12-31'` was refused
  ("Overflow converting 9999-12-31 00:00:00 to Nanosecond") for a table of any format, whatever the unit
  of its column, and so was such a filter in the grid. It now finds the right rows, for `=`, `<>`, `<`, `<=`,
  `>`, `>=`, `BETWEEN` and `IN`, with a text, a `TIMESTAMP` or a `DATE`.
  - **A date column with such a date in it** compares with a timestamp too. It was refused as well.
  - **A column in nanoseconds beside a time in another unit** that nanoseconds do not hold, such as
    `at < arrow_cast('9999-12-31', 'Timestamp(µs)')`, found no row and said nothing.
  - **A date beside a column that has a time zone** is compared whatever the season. `day <= at` was refused
    ("Selectivity is out of limit") for some columns, whose times lie on both sides of a change of the clock.
  - **A time with more digits than the column has is compared as it is written.** In a column of seconds
    `at = '2024-05-06T00:00:00.5'` found the row of `00:00:00`, and `at < '2024-05-06T00:00:00.5'` did not.
    The same was so of a digit below a millisecond or a microsecond in a column of those.
    What a query rounds itself is still rounded, as in `at = '2024-05-06T00:00:00.5'::timestamp(0)`.
  - **What is left:** such a date is refused as before where it is not itself compared with a column, as in
    `SELECT TIMESTAMP '9999-12-31'`, `coalesce(at, TIMESTAMP '9999-12-31')`, `CASE at WHEN '9999-12-31'` or
    `at < (SELECT DATE '9999-12-31')`: there, write `'9999-12-31'::timestamp(6)`. So are `to_timestamp()` of one
    and a cast to `TIMESTAMP` of a column that has one. And where a column itself has such a date, so are:
    `(SELECT max(at) FROM t) > '2024-01-01'`; `at IN ('9999-12-31', ns)` with a column `ns` in nanoseconds; a
    date column beside a timestamp column in `JOIN … USING` and in most `IN (SELECT …)`, in
    `at BETWEEN day AND '…'` if `at` has a time zone, and in some `ORDER BY` and `PARTITION BY`, such as by
    `day < ns`; and a timestamp column that is a dictionary.
- **A CSV file with line breaks inside quotes is no longer refused by a query.** The columns' types are inferred
  from its first 1,000 rows, and these were cut in parts of some KB at any line break, so that a query of all but
  the smallest of such files failed with "unequal lengths between records". Where it did, the types are now those
  that the grid gives such a file, also for one in a store and for a folder. A file that has a row of another
  length is still refused, by its line in the file.
- **A large CSV file with line breaks inside quotes has the rows that it has.** Such a file of 10 MB or more,
  or a folder of files that come to that, was cut in parts to be read by several cores, and a break inside
  quotes could be taken for the end of a row. `query`, `checksum` and every other read by the SQL engine
  then had a few rows too many, with parts of a value in the wrong columns, or were refused with
  "incorrect number of fields". Such a table is now gone through for one first, once by a server and by each
  command, which takes a second or two a GB where there are many quotes. If it has none it is read by all
  cores, as before, and else by one, which takes longer. A CSV in a store is always read by one.
- **The Files panel is no longer empty when a workspace reopens on a file at the top of
  `--root`.** The web app listed the folder of the first open tab, and for a file named
  without a folder (as one at the top of the root is, since protocol `1.13`) asked for a
  folder of its sample data. The server refused it and the panel showed its "start the server
  with a folder" hint. It now lists the server's own folder.
- **A workspace save can no longer silently replace someone else's.** Two clients that loaded
  one workspace and both saved it left only the second one's document, without a word to
  either: an API client that added eight tabs lost them to the web app's next autosave.
  - **The server** (protocol `1.15`): `GET /v1/workspaces/{id}` and every save answer with an
    `ETag`, the document's `updated_at_ms` in quotes. A `PUT` that sends it in `If-Match` is
    taken only while the workspace is still at that version. Otherwise it is a `409` that
    writes nothing and carries the document as it now is. A `PUT` with no `If-Match` is taken
    as before, and one whose `If-Match` cannot be read is a `400`. A save now moves
    `updated_at_ms` strictly forward, also within one millisecond.
  - **The web app** names its version on every save. Refused, it carries its own changes onto
    the document it was handed, shows the result and saves that: each side's sources, saved
    queries, tabs and variables are kept, an item only one side removed stays removed unless
    the other edited it, and for an item both changed it keeps its own and names it. It also
    sends one save at a time, and no longer replaces what was typed while a save was in
    flight with the server's echo of it.
  - **Through `--workspace-remote`** the precondition is passed on, and the far server's
    refusal is the same `409`, where any far `409` used to come back as a `502`.
  - **For code that implements `WorkspaceStore`:** the required method is now `save_if(id,
    workspace, expected_version)`, a compare-and-set; `save` is provided from it. A store that
    implemented `save` implements `save_if` in its place.
  See [CONFIG](docs/CONFIG.md#a-save-that-names-the-version-it-replaces).
- **An Iceberg data file without one of the table's columns is read as Iceberg reads it.** Such a
  column read as null, and an equality delete that compares it missed its rows, which came back as
  live ones. Now, in Iceberg's order:
  - **The file's partition gives the value** of a column the table is partitioned by as it is: a
    table migrated from Hive leaves it out of its files. Where Lakeleto cannot tell the value, the
    column is refused by its name, and a query, a checksum or an unfiltered page of the grid that
    asks for other columns is not.
  - **The table's name mapping** (`schema.name-mapping.default`) says what the columns of a file
    with no field ids are, so one renamed since the migration is found. A mapping that is not one is
    refused where a file needs it.
  - **The column's initial default** (format version 3) fills the files older than it. One of a list
    or a map is not read: a file that needs it is refused by the column's name.
  - A file's column that has a field id is read by that alone, never by its name. One added under
    the name of one dropped before no longer shows the dropped one's values; and a file whose ids
    are none of the table's, which was read by name, has nulls in every column, as in Iceberg.
- **The fields inside an Iceberg struct, list or map are found as its columns are.** One added,
  dropped, renamed, moved or given a wider type since a file was written could read as null, show
  another field's values, or refuse the table, and which of them could depend on a filter. Now each
  is found by its field id, or by the name mapping, and one a file is older than is its initial
  default or null.
  - The type shown for such a column is now the table's own, and not the one its first data file
    has: a `LargeUtf8` or `LargeList` inside it is a `Utf8` or a `List`, and `"UTC"` is `"+00:00"`.
    `lakeleto check` takes the two for one type in a baseline from an earlier version. Where the
    fields themselves are others than in the first file (one added, dropped, widened, or required
    in one of the two), it says that the column changed until that baseline is taken again. So it does
    with a baseline taken by this version through a `--remote-url` server of an earlier one, once
    that server is upgraded.
  - The field ids inside such a column are in its type, so `lakeleto check` finds one that was
    dropped and added again under its name, given a baseline that has them.
- **An Iceberg file is read by its Parquet schema alone,** not by the Arrow schema some writers
  leave beside it. Where that lacked the field ids the file has, its columns were read by name; and
  a file of deleted positions whose paths a writer had as Arrow's large text was refused.
- **The old 96-bit timestamps in an Iceberg table's files are the dates they are.** Spark and Hive
  write them. One before 1677 or after 2262, such as `9999-12-31` for no end date, read as another
  date where the file had no Arrow schema beside its own. A `timestamp_ns` column, which has no such
  dates, keeps all its digits.
- **An Iceberg file's column that is not of the table's type is refused, by its name,** unless
  Iceberg widens the one to the other: an `int` to a `long`, a `float` to a `double`, a decimal to
  one of more digits, or a date to a timestamp. A value that did not convert, such as text in a
  column that is now a number, read as null.
- **An Iceberg table partitioned by a `uuid`, or by two columns of one `fixed` or `decimal` type,
  opens.** Its manifests, as some writers write them, were not read.
- **Columns of Iceberg's `timestamp_ns`, `timestamptz_ns` and `unknown` types** (format version 3)
  read in a table whose files do not have them yet, which was refused.
- **An Iceberg equality delete reaches the rows it names, and no others.** A `float` column widened
  to `double` is compared as the number it is; a delete of the null partition stays in it; and two
  text keys no longer match by a separator inside one. A delete file that does not say which columns
  it compares, or that has not one it says, is refused: the first was passed over, giving deleted
  rows back, and the second read that column as null and deleted rows by it. So is a delete of a
  field that no schema of the table has as a column, which deleted nothing. A delete file that
  reaches none of the table's files, being older than they are or of another partition, is not read.
- **A filter on an Iceberg table with a nested column no longer loses rows.** In a file of several
  row groups with a struct, list or map before the filtered column, the row groups to skip were
  chosen by another column's bounds.
- **A partition field over several columns** (format version 3) keeps its place, so the fields
  after it prune by their own values.
- **`lakeleto check --update` keeps the baseline's permissions,** and two that write one baseline at
  the same time in containers of their own no longer fail: each was process 1, and so gave its
  temporary file the other's name.
- **`--out` no longer replaces a device.** `--out /dev/null` or `--out /dev/stdout`, run as root (as
  in most containers), renamed the finished file over the device, which was then gone for everything
  else on the machine; run by anyone else it failed. A device or a named pipe is now written to as
  it is, and `/dev/stdout` is the program's own stdout wherever that goes: with `>> log`, what is in
  the log stays. A symbolic link is followed, where it was replaced by a file, but for another
  user's in a folder like `/tmp`, which is refused as Linux refuses it. `check --update` follows a
  link to its baseline by the same rule, and refuses one that is a device or an open file.
- **Text a DuckLake catalog keeps in its database keeps its spaces.** Rows not yet written to Parquet,
  and column defaults, were read with the spaces around a text value cut off.

## [0.7.4] - 2026-12-25

One query could end the whole process, a server's too. This fixes that, and nothing else. **Upgrade any server
that other people or agents can query.**

### Fixed
- **A query that nests very deep is refused, where it ended the process.** A long `a AND b AND c …`, a sum, a
  `UNION` or a chain of `WITH` tables is planned a level inside another. A query of many hundreds of levels (25
  KB of text can have 2,000) overflowed the thread's stack, which ended a server along with all that it ran, in
  `serve`, `flight`, `mcp`, the grid's filters and `lakeleto query` alike. A query now has the stack that its
  levels need, and one of too many is an error that says so (`400` over HTTP): of more than 2,000 in one
  expression, one `UNION` or the joins of one `FROM`, or 5,000 in all, `WITH` tables that are made of one
  another counted together ([OPERATIONS.md](docs/OPERATIONS.md)). So is one of more than 100 brackets inside one
  another, most of which the parser refused at 50 already, and one that makes a column whose type nests more
  than 100 levels. An `IN (…)` list, a `CASE`'s branches and a `SELECT`'s columns are no levels, and may be as
  many as before; but the branches of a `CASE` that comes down to one condition, as `CASE … THEN 'a' … END =
  'a'` does if at most two of them give `'a'`, are planned as conditions, and count. A `NATURAL JOIN` or an
  `INTERSECT` of tables with thousands of columns could end the process too, by a text of 30 bytes, and is
  answered.

## [0.7.3] - 2026-12-24

Closes a gap that 0.7.2 left in `--root`, and fixes two things beside it.

### Security
- **The SQL engine could still read a file outside a server's `--root`, in two cases.** The engine is told a
  file's path as text, after the path is checked, and could make another path of that text. By `/v1/query`, by
  a sort or a filter, and by the `query` tool of `lakeleto mcp`, a file outside was read:
  - where a link in the root led to a file whose path has a name that is not UTF-8, which Linux allows, and a
    link named as that text, with U+FFFD in it, led outside. It took someone who can create files in the root,
    and is new in 0.7.2;
  - where the root's own path begins with a single letter and `|`, as `/c|/data` does: the file of the same
    name under `/c:/data` was read in its place. This one took only a request.

  From reading the code, a name on Windows that ends in a dot or a space, or has a `:`, was open to the same.
  Lakeleto now asks the engine which file it would open, and refuses with a `400` unless it is the one that
  was checked. A file refused so is still read without a sort, a filter or SQL. **Upgrade a server that relies
  on `--root` from any earlier version.**

### Fixed
- **SQL finds a file whatever its extension is.** A file with `*`, `?` or `[` in its path and a space in its
  extension, such as `run[1]/data.part 1`, was answered with "No files found".
- **Under `--root`, a link to a folder of CSV, TSV or Arrow files reads the files that the link's own name
  says,** as it does without `--root`. 0.7.2 went by the name of the folder that it leads to, so `current`, a
  link to `v1.2/`, was answered with "No files found".

## [0.7.2] - 2026-12-24

A security fix for servers that rely on `--root`, and nothing else.

### Security
- **A server's `--root` could be left by way of the SQL engine.** `serve`, `open` and `mcp` with `--root`
  answered with the rows of a table outside it, in a build with `sql`, as the release binaries are, for:
  - `none/../../other/file.csv`, where `none` is not there, is a file, or is a link to a directory
    deeper in the root: the check resolved the path as the system does and found nothing to refuse,
    and the engine took the `..` as text;
  - `link.csv/.`, where `link.csv` leads outside: without the dot it was refused;
  - `lin*.csv`, which matches a link that leads outside;
  - a directory read with `format=csv`, `tsv` or `arrow` that has such a link in it.

  The first needs nothing but a request, with the token where the server has one, and reaches any CSV,
  TSV, Parquet or Arrow file that the server's user can read, and other text as far as it reads as one
  of those. It was open on `/v1/query`; on `/v1/rows` and `/v1/export` with a sort or a filter; on a
  workspace's runs and the export of one of its queries; on `POST /v1/tables` with `sql`, which writes
  the rows to a new table (with `--write-dir`); on `/v1/diff`, for a path that also names a file in the
  root; and to the `query` tool of `lakeleto mcp`. **Upgrade a server that relies on `--root`.** Until
  then, run it as a user that can read only what is under the root.
- **A directory outside `--root` could be listed,** by `/v1/list` and MCP's `list`, through a link in the
  root whose name ends in `@latest`: each directory's name, and each table's name, format and size.
- **A mart is not read from outside `--root`.** `/v1/mart` gave back a mart's versions, their sizes and
  what their promotion records say where a link named `x@latest` leads to a mart outside, and what a
  promotion record says where that record, or the directory of them, is a link that leads out.
- **A table's metadata is not read from outside `--root`.** Where an Iceberg table's `metadata/`, or a file
  in it, is a link that leads out, its columns, size and time were given back. A Delta table's log was
  read before it was refused, so an error in it could be told.
- **Links in a directory of data files could hold a server.** With two links to itself, or with a few
  directories that link to each other, a read of it did not end. In a directory of Parquet files a link
  back to a directory that it is in is now passed over; one that is read as CSV, TSV or Arrow was refused
  for such a link, and is still. A directory whose links lead to the same ones over and over, so that more
  than 100,000 entries are listed again, is refused, with `--root` or without. The walk no longer runs on
  the threads that answer requests.
- **A refusal under `--root` says less of what is outside.** A directory of Parquet files with a link to a
  directory or to a `.parquet` file that leads out is refused as any path outside is, but for a name that
  begins with `_` or `.`, which is never read. Before, it named a mart that was there, and passed over a
  directory with no Parquet files. An answer can still tell whether a link in the root leads to a
  directory, to a file or to nothing.

### Changed
- **Under `--root`, a path in it that names no file is a `404` on every route,** with a sort, a filter or
  SQL too, and is not read as a pattern. `/v1/files` answered `200` with nulls for one. One with a `..`
  after a directory that is not there is a `403`.

### Fixed
- **A file with `*`, `?` or `[` in its name is read by its name in SQL,** as `report[1].csv` is. It was
  taken for a pattern: not found, or another file read in its place.

## [0.7.1] - 2026-12-23

More ways to draw an answer: area and donut charts, and looks and curves for the kinds there were.

### Added
- **Two more charts, and looks for the ones there were.** A SQL result's chart can now be an
  **Area** (a line filled down to zero) or a **Donut** (a slice per row, as its share of the
  sum, with every slice's name, number and share listed beside it). And a bar, line, area,
  scatter or donut can be drawn in a look, picked beside its kind:
  - **Bar:** gradient, hatched or glow. **Line:** dashed or glow. **Area:** gradient, hatched or
    dotted. **Scatter** and **Donut:** glow.
  - A line or an area can join its points **smooth** or in **steps** as well as straight. The
    smooth curve never goes above or below the two values it joins, so it invents no peak.
  - A look changes how a mark is painted, never a value or an axis. Plain and straight stay
    the default, and a chart saved before this draws exactly as it did.
  - A donut leaves out rows whose number is zero, negative or missing, and says how many. Past
    eight rows the seven largest keep a slice each and the rest are one grey slice.
  - Still drawn by the app as SVG, with no chart library: the web bundle grows by about 9 KB.
  - **Open in dagpane** writes an area as a line pane and a donut as bars, and says so in the
    file. An app from before this release reads a saved area or donut as a chart it cannot
    draw, and draws the result's first chart instead.

## [0.7.0] - 2026-12-23

Bounded and streamed: SQL spills to disk instead of growing without end, and reads an Iceberg or
Delta table or a Parquet directory a data file at a time. A server reading through another
(`--remote-url`) serves the grid, hands on its exports and streams its queries, and the web app
connects to a server you name. `lakeleto checksum` gives a table as two numbers a database can
check for its own copy ([guide](docs/GUIDE.md#do-two-stores-hold-the-same-rows-checksum)). Also in
this release: YAML, MessagePack, CBOR and Avro files; traces to an OpenTelemetry collector; who
wrote a table and who reads it (OpenLineage); `lakeleto observe` to a Pulse monitor; MCP on
`serve`'s own port; saved queries laid over a chart; and contracts checked by Covenant 0.3. The
release binaries gain `openlineage`, `observe` and `flight`. A server with no token now answers
only the names it is reached by on this machine: read Security before upgrading one reached by
another name.

### Security
- **A server with no token answers only the names it is reached by on this machine.** Before,
  `lakeleto serve` with no `--token` answered a request addressed to any name, so a web page
  could reach it through DNS rebinding: a page on a name its author controls points that name
  at `127.0.0.1` once loaded, the browser takes the server for the page's own origin, and the
  page reads whatever `/v1/*` answers, every file under `--root` included. A write route took
  the page's JSON too, and `/v1/mcp`'s `Origin` check matched the page's own name.
  - Now a server with no token answers a request only when its `Host` (and the authority of an
    HTTP/2 or absolute-form request) is an IP address, `localhost` or a name under
    `.localhost`, the name in `--addr`, or a name listed with the new `--allowed-host`
    (repeatable; env `LAKELETO_ALLOWED_HOSTS`, comma-separated). Anything else is a `403`
    naming the flag, on every route, the UI and `/healthz` included.
  - A server with a token is unchanged: a page that rebound a name has no token.
  - The documented Docker setup (`serve --addr 0.0.0.0:8080`, published to `127.0.0.1`) is
    covered: the guard keys on the token, not the bind address.
  - **Upgrading:** a tokenless server reached by a name, such as a compose or Kubernetes service
    name (`http://lakeleto:8080`), a LAN or `/etc/hosts` name, or a reverse proxy that passes the
    client's `Host` through, gets a `403` until that name is given with `--allowed-host`. By an
    IP address or `localhost`, nothing changes. `lakeleto open` and the desktop launcher serve
    on `127.0.0.1` and are unaffected.
- **A blank token no longer serves to anyone.** `lakeleto serve --token ""` (or an empty or
  all-space `LAKELETO_TOKEN`) started a server that took `Authorization: Bearer ` with nothing
  after it, or `?token=` on a loopback bind, as the token: anyone who sent it was let in.
  `serve` and `open` now refuse a blank token before they start, with the message `flight`
  gives, and `flight` refuses an all-space one as well as an empty one. A router built with an
  empty token matches no request.
- **`?token=` is taken only on a socket bound to loopback.** Whether a server took the URL
  form of its token, and whether it warned of an open API, was read from how `--addr` began
  (`127.`, `localhost`, `::1`), so a name that began `localhost` and resolved to another address
  took a token in a URL over the network. The address the socket bound now decides, as it does
  for `flight`; a name that resolves to loopback (an `/etc/hosts` alias) counts as loopback.
- **A peer's row counts are added up checked.** An Arrow batch's row count is read from its
  message, and a batch with no columns has no buffer that bounds it, so a server could send
  batches whose counts, added up, came round past the largest number to a small one: a `/v1/rows`
  window of four such batches matched an `x-lakeleto-num-rows: 3` header in a release build (a
  debug build panicked). An Arrow answer whose rows add up past any count is now refused as
  malformed, and a streamed query ends in an error at the batch that would pass it.
- **A catalog on this machine is reached directly, and `localhost` is always this machine.**
  An Iceberg REST catalog allowed plain `http` to `localhost`, `127.0.0.1` or `::1`, but its
  client went through any proxy the environment named (`HTTP_PROXY`, `ALL_PROXY`), which was then
  handed the catalog's token in the clear. A catalog, or an `oauth2-server-uri`, on this machine
  is now reached directly, and then so is the rest of what that catalog's client sends. And the
  catalog, OpenLineage (events and `--lineage-from`), Pulse and OTLP clients now resolve
  `localhost` to `127.0.0.1` and `::1` themselves, so a hosts file or resolver that named another
  machine cannot take plain http there.
- **A contract is read within bounds.** Covenant 0.2 parses a contract with serde_yaml 0.9,
  which expands aliases (`*name`) without bounding what they replay: a 15 KB contract of one
  anchor aliased 3,000 times made `lakeleto check --contract` (and `create-table --version
  --contract`) in the 0.6 release binary hold 910 MiB (GHSA-36qr-pvm3-2q86). Lakeleto now takes
  covenant-data 0.3, whose reader bounds it (0.2.1 is yanked):
  - a file past 1 MiB, or not UTF-8, is refused unread (`src/contract_text.rs`);
  - an anchor keeps at most 10,000 events and 1 MiB of text for its aliases to replay, a
    document's text with its aliases expanded is at most 8 MiB, and a document has at most
    250,000 values. Past them a contract is refused with Covenant's message, which says which
    limit, and where the anchor was defined and used;
  - an alias bomb is refused holding 4 to 25 MiB, and a file at the size limit of one-letter
    values, the most values a file can hold, 28 MiB. Tests hold each with Lakeleto's counting
    allocator;
  - a contract that reuses one anchor in every field reads, holding under 2 MiB. The largest
    contract here, of AdventureWorks' tables, is 192 KB and 11,521 values.

### Added
- **`lakeleto checksum <table>`: a table as two numbers another store can check.** Its row count
  and the sum of its rows' digests, over every row, by a written form of each value that a
  database can compute in its own SQL. So a Parquet export and the Postgres table it came from
  give the same two numbers when they hold the same rows, whatever the order of the rows and the
  columns and however wide each column was written. `-o json` adds the form each column was
  written in, which two checksums must share to be compared.
  - A column with no such form (a list, a struct, binary) is refused by name; `--columns` digests
    the others.
  - It reads files and lakehouse tables, through the SQL engine (the release binaries have it). A
    database's table is refused, as is a `--remote-url` server, whose queries are capped.
  - The spec is in `src/row_digest`. No crate is added: the hash is one DataFusion links already.
- **A chart has a colour.** A **colour** select beside a chart's columns picks one of eight
  palette colours: blue, the accent, by default, and orange, aqua, yellow, pink, green, violet
  and red. Each colour has its own shade for the light and the dark theme, and the order keeps
  neighbouring colours apart for the common colour-vision deficiencies.
  - It is kept with the tab and in a saved query's `viz` as a palette slot (`"color": "s2"`),
    never a colour value, and the server still keeps `viz` without reading it. A colour this app
    does not know reads as none, and the chart draws in the accent.
  - A chart with no colour draws exactly as before.
  - This is the first step of saved queries overlaid on one chart. The chart is now drawn from a
    list of series, with a legend when it has more than one.
- **Saved queries laid over a chart.** **+ Layer** beside a SQL tab's chart picks a saved query,
  runs it, and offers the columns of its answer that lie along the chart's x and its numbers for
  y. A chart lays up to four over its own answer, each in the next free palette colour, which
  stays with it when another layer is removed, with a legend and a caption line per series.
  - A layer runs after the tab's query, never in its place: over its saved connection, else over
    the tab's source, read as the query was saved. It runs through `/v1/query`, so it is not in
    the run history and never cached, and it draws the first 200 rows of its answer, saying so
    when the answer was longer.
  - Its x lies along the chart's: a number with a number, a date or timestamp with either, a
    time of day with a time of day, text with text. Over bars, or text, each distinct x value
    has a band, the chart's own first; a series draws its first row for a value and counts the
    rest as left out, rather than adding them up.
  - A layer that fails, whose columns no longer fit, or whose saved query is gone, says so under
    the chart, with a button to remove it; the chart is drawn either way.
  - Layers are kept in the chart's settings, with the tab and in a saved query's `viz`
    (`"layers": [{"query": "q-…", "x": "day", "y": "n"}]`), by the saved query's id. They are not
    drawn on a histogram, nor over a cached run's result.
- **`lakeleto observe` sends a table to a Pulse monitor** (feature `observe`, in the release
  binaries): `lakeleto observe <table> --monitor <slug>` posts the table's row count, size and
  last change to doneyet's Pulse, the step a pipeline runs after it writes the table.
  - All of it from the table's metadata and listing: no row is read. What the table cannot tell
    is left out and the output says why; nothing is estimated.
  - The observation's time is the table's last change, so a run that writes nothing shows as
    stale. A table whose last change is not known is refused unless `--at-now`.
  - The token is `DONEYET_ADMIN_TOKEN`'s and the server `--pulse` or `DONEYET_API_URL`, as
    doneyet's CLI reads them, under the URL rule OpenLineage events are held to. It and
    `openlineage` now share one endpoint rule and client (`src/endpoint.rs`).
- **A dagron recipe for a mart refresh** (`examples/dagron/orders_mart.yaml`): `check --max-age`,
  `create-table --version` and `observe` as three dagron tasks. The refresh declares `produces:`
  with the URI `lineage` asks dagron about, which a test holds the recipe to.
- **Deep links are a versioned contract.** `{server}/?path={reference}`, the reference
  percent-encoded whole, opens a table in the web app; `docs/CONFIG.md` ("Deep links") is version
  1, and `frontend/test/fixtures/deep-links.json` holds the cases: Lakeleto's Rust tests write each
  link from it and the web app's read each one back, so a tool that writes links can test against
  the same file.
  - A relative reference is the server's (its `--root`'s), so a tool writes it as the server
    reads it.
  - A link never carries a password: `lakeleto open` refuses a reference with one, which it used
    to hand the browser, and so its history.
  - `v` is the contract's version: none, or `v=1`, is this one, and the web app opens nothing from
    a link with another `v` and says why, rather than misreading it. It takes `v` out of the
    address with `path` once the link is used.
- **MCP on `serve`'s own port.** A `serve` built with the `mcp` feature answers the tools of
  `lakeleto mcp` at `POST /v1/mcp`, on MCP's streamable HTTP transport (protocol `1.11`):
  - it is under the server's `--token` and confined to its `--root`, and a relative `path` is
    taken from the root, as over stdio;
  - every message is read as `lakeleto mcp` reads a line, and a test sends one table of messages
    over both and compares the answers;
  - it has `lakeleto mcp`'s default limits (1,000 rows, 32 KiB, 30 seconds a call);
  - 8 calls run at once, and a `query` also waits for one of the server's query places;
  - one JSON-RPC message per request, answered as `application/json`, with no stream;
  - `notifications/cancelled` stops a call: `initialize` names a session (`Mcp-Session-Id`, 128
    random bits), and a cancellation sent in it stops that session's call, answered `cancelled` at
    once, as request ids repeat across clients. Only a session the server named is taken (the
    last 1,024, a day each since last used, and any with a call still open); any other is a
    `404`, so the client begins again. A call is taken in a session only while the session is
    kept, so every call taken in one can be cancelled;
  - revisions `2025-03-26` to `2025-11-25`;
  - a request from a web page is answered only from the server's own origin and, on a loopback
    bind, only by a loopback name, against a page that rebinds its name to `127.0.0.1`.

  `examples/mcpdef/lakeleto.toml` puts MCPdef in front, holding the token and allowing only the
  read tools.
- **Who wrote a table, and who reads it.** With the `openlineage` feature, `lakeleto lineage
  <table>` asks a lineage server which jobs wrote the table and which read it, naming the table
  as the OpenLineage events Lakeleto sends name it, so its own checks, diffs and exports are found
  there beside every other job's. `--lineage-from` (or `LAKELETO_LINEAGE_FROM`) names the server:
  - `marquez:<url>`: the jobs one edge in and out of the table in Marquez's lineage graph, each
    with its latest run's state and end;
  - `dagron:<url>`: the workflows whose tasks updated it, and the workflows its `on_datasets:`
    wakes, which are its subscribers rather than its readers.

  A server started with `--lineage-from` answers the same at `GET /v1/lineage?path=` (protocol
  `1.10`), and the web app shows it as a table's **Lineage** view. The route is listed in
  `/v1/engines` only by a server that has a lineage server to ask; it is confined to `--root` as
  any table's is, and at most 4 lookups run at once (`429` past them). A table the lineage server
  has no record of is an answer (`known: false`), not an error; who subscribes in dagron beyond
  the 500 datasets it lists is `null`, not none. The server's key is
  `LAKELETO_LINEAGE_TOKEN`, or Marquez's `OPENLINEAGE_API_KEY`, and is never printed.
- **YAML, MessagePack and CBOR files open as the JSON they hold.** With the `yaml`, `msgpack` and
  `cbor` features, a `.yaml` or `.yml`, `.msgpack` or `.mpk`, or `.cbor` file is turned into JSON
  text as it is read, and the JSON reader reads it. A CBOR file is also known by its self-describe
  tag, whatever its name. So each reads to the rows the same data written as JSON does, but for a
  map with two keys of one column name (below):
  - a records member is found, or named with `--json-path`;
  - a stream of values (YAML documents, MessagePack values, a CBOR sequence) is a row each;
  - nested maps are structs;
  - it reads in the grid and in SQL, from disk or an object store, compressed or not.

  What these formats have and JSON does not:
  - bytes (MessagePack's and CBOR's, YAML's `!!binary`) are lower-case hex;
  - MessagePack's timestamps and CBOR's epoch times are RFC 3339 text in UTC;
  - another MessagePack extension is `{type, data}`;
  - a CBOR bignum is its number, and any other CBOR tag is the item it tags;
  - NaN and the infinities are null;
  - a map key that is a number, a boolean or null is its text, and a key that is a list or a
    map is refused;
  - two keys of one map that are the same column name, a key written twice or `1` and `"1"`,
    are refused, naming it, where JSON's reader would keep only one of them.

  YAML is read as YAML 1.2's core schema:
  - `yes`, `no` and Norway's `NO` are text, and so are dates;
  - a number written with a leading zero (`017`) or an underscore (`1_000`) is text, as an id or
    a postcode is;
  - a tag such as CloudFormation's `!Ref` is dropped, and `!!timestamp` is refused;
  - anchors, aliases and merge keys (`<<`) are expanded: a map's own keys, then what it merges
    that it has no key for, the first map merged having a key over a later one; a merge key
    holds a map, a list of maps or `null`, and a quoted `"<<"` is a key like any other;
  - a key written twice in one map is refused.

  Limits:
  - What a YAML file's aliases expand to may be at most 16 times its size (64 MiB for a smaller
    file) and within `--max-decompressed`, so a "billion laughs" file is refused. The parser runs
    on a thread of its own and streams: turning a 200,000-row document into text held under
    1 MiB.
  - In all three formats, values nested deeper than 120 levels are refused.
  - In all three, the maps open at once hold at most 100,000 keys between them; past that a file
    is refused as too large. This bounds what the YAML parser keeps of a map's own keys to find
    one written twice: a map of 400,000 keys is refused holding under 24 MiB.
  - What a YAML map merges (`<<`) is held until its own keys are in, at most 100,000 keys and
    16 MiB across the maps open; past that a file is refused as too large. A 40,000-key map
    merged inline is held in 12 MiB where the parser's own merging took 94 MiB, merging an
    anchored one four times takes what merging it once does, and a merge in each row streams.
    The parser's own limit of 10,000 merge keys a stream no longer applies; its limit of 50,000
    aliases a document does, so `<<: *defaults` in each row reads up to 50,000 rows a document.

  `.yaml` and `.yml` are claimed only by a build with `yaml`, as most such files are
  configuration. Even then, a YAML file is listed only in a folder that holds no other table, and
  is a ZIP's one table only when the ZIP holds no other, as a `.txt` is. Not in the release
  binaries yet.
- **Avro files open in the grid and in SQL.** With the `avro` feature, an Avro Object Container
  File (`.avro`, or a file of any name that starts with `Obj` and the byte 1), as Spark, Kafka
  Connect, BigQuery exports and fastavro write it, reads as rows. Its logical types arrive as
  Arrow's: decimals, dates, timestamps with and without a zone, times, and UUIDs as 16 bytes.
  Enums arrive as dictionaries, and arrays, maps and records as lists, maps and structs. A union
  of a type and null is that type, nullable. A union of more types is a struct with a field for
  each type, so JSON, CSV, the profile and SQL (`choice.long`) carry it. Blocks compressed with
  deflate or snappy read in every build with `avro`; zstandard, bzip2 and xz need `compression`
  too. A file's rows are counted from its blocks' heads, without decoding one, and a window
  decodes only the blocks it covers: by seeking in a file, and by one ranged request in an object
  store. SQL reads it through the same reader, a block at a time, rather than DataFusion's Avro
  source, which inflates a block with no limit. Limits:
  - a block is inflated to at most 64 MiB, and within `--max-decompressed`;
  - a header is read to at most 16 MiB;
  - a schema whose rows, or whose arrays' items, are written in no bytes, or that nests deeper
    than 64 levels, is refused;
  - a damaged file fails with an error that says where, never a hang. The tests flip every byte
    of a file three ways and cut it at every byte.

  Not in the release binaries yet.
- **`serve` can send traces to an OpenTelemetry collector.** With the `otel` feature,
  `serve --otlp-endpoint <url>` sends a span for each `/v1` request, named for its route
  (`GET /v1/rows`), and one for each engine call made for it (`engine.scan`, `engine.query`…),
  over OTLP/HTTP. A request carrying a W3C `traceparent` joins its caller's trace, and one whose
  caller is not recording is not recorded. The library's remote engine passes the trace on, so a
  program serving the API over it keeps one trace across both servers. A span carries the method,
  the route, the status, the engine's name and an error's kind: never a path, a query string, a
  filter value, SQL or an error's message. Nothing is sent unless the flag is
  given; a collector that is slow or down holds one thread and costs a warning, never a request,
  and a traced server answers byte for byte as an untraced one. The collector is `https`, or
  `http` to this machine only. Not in the release binaries yet.
- **SQL queries spill to disk instead of growing without end.** A query's sorts, aggregates and
  joins hold at most `--sql-memory` (`LAKELETO_SQL_MEMORY`), by default half the machine's memory,
  or of the process's cgroup limit where that is smaller: a container's, or a cgroup below the
  root such as a systemd service's `MemoryMax=`, the tightest from the process's own cgroup up
  (found where its mount shows it, a container given a mount of its own cgroup included).
  `serve`, `open` and the desktop app run up to four queries at once, each with a pool of its
  own, so by default each has a quarter of that (at least 16 MiB), and the four running hold the
  half one command's query would. A streamed answer keeps its query's pool until it is
  delivered, after it gives back its place, and up to 16 are delivered at once, so a server that
  streams can hold that many pools more. A `--sql-memory` given is each query's. Past it
  a sort or an aggregate writes to `--spill-dir` (`LAKELETO_SPILL_DIR`, by default the
  system's temporary directory) and finishes with every row; a join, which cannot spill, stops
  with a `too large` error (HTTP 413) naming the flag. `--sql-memory unlimited` keeps the old
  behaviour. An `ORDER BY` over 600,000 rows under an 8 MiB limit held 11 MB at most, against
  47 MB with no limit, and returned every row in order.
- **SQL reads an Iceberg table a data file at a time.** A query over an Iceberg table, whether on
  this machine, in an object store, behind a REST catalog or in a DuckLake, no longer reads the
  whole table into memory before it starts. Its data files are read as the query asks for them,
  through the reader the grid uses, so deletes and schema evolution apply as they do in the grid,
  and a sort or an aggregate over the table spills under `--sql-memory` like one over a Parquet
  file. An `ORDER BY` over 600,000 rows in six data files, under an 8 MiB limit, held 10 MB at
  most, against 44 MB before; a sorted, filtered window held 9 MB of the 31 MB table, against
  41 MB. An error reading a data file mid-query keeps its kind: a missing file is the same error
  through SQL as in the grid.
  - Each data file is read for the columns the query names, plus the key columns of the equality
    deletes that apply to it. In an object store, `SELECT max(id)` fetched 0.9 MB of a table
    where every column is 7.2 MB, and `count(*)` fetched 7 KB.
  - A filter that compares a column with a value of its own type (an integer, a float or a
    string, with `=`, `<>`, `<`, `<=`, `>` or `>=`) skips the data files whose statistics show
    no row matches, as the grid's filter does.
- **SQL reads a Delta table a data file at a time.** A query over a Delta table, on this machine
  or in an object store, no longer reads the whole table into memory before it starts. The log is
  replayed once, as the grid replays it, and the live data files are read as the query asks for
  them: a column a file predates reads as null, and the partition columns are filled from the log.
  An `ORDER BY` over 600,000 rows in six files, under an 8 MiB limit, held 10 MB at most, against
  47 MB before; a sorted, filtered window held 9 MB of the 31 MB table, against 44 MB. A missing
  data file is the same error through SQL as in the grid.
  - Each data file is read for the data columns the query names, found by name; partition columns
    are never read from the file. In an object store, `SELECT max(id)` fetched 0.9 MB of a table
    where every column is 7.1 MB, and `count(*)` fetched 3 KB.
  - A filter that compares a partition column with a value of its own type (a boolean, an
    integer, a string, a date, a timestamp or a decimal) skips the data files whose partition
    value it rules out. Column statistics skip no Delta file yet.
- **SQL reads a directory of Parquet files a data file at a time.** A query over a directory of
  Parquet files, partitioned into `key=value` directories or not, no longer reads every file into
  memory before it starts. The directory is laid out once, as the grid lays it out: the union of
  its files' columns, from their footers, then a text column for each `key=value` directory, null
  for a file under no such directory. Its files are then read as the query asks for them, each
  confined to `--root` as it is opened. An `ORDER BY` over 600,000 rows in six files, under an
  8 MiB limit, held 10 MB at most, against 56 MB before; a sorted, filtered window held 9 MB of
  the 31 MB table, against 54 MB. A file that cannot be decoded is the same error through SQL as
  in the grid.
  - Each file is read for the columns the query names; a partition column is never read from a
    file.
  - A filter that compares a partition column with a string (`=`, `<>`, `<`, `<=`, `>` or `>=`)
    skips the files whose directory rules it out, a grid filter included.
- **A server reading through another serves the grid (`--remote-url`).** The remote engine now
  asks the far server for a grid window (`GET /v1/rows`: its filters, sort, page and columns),
  for a filtered column's statistics (`GET /v1/stats`) and for a table's files (`GET /v1/files`),
  where before a window through it answered `501` and its files were unknown.
  - A window the wire would carry as another is refused before anything is sent: a filter on a
    column whose name holds `:`, a column to show whose name holds `,`, and a window of no rows or
    past the most a server returns, which it would clamp.
  - A window's counts must agree with its rows: a missing or unreadable `X-Lakeleto-*` count, or a
    body holding other rows than its header says, is an error.
  - Statistics with filters carry no `scan_limit`: the far server profiles every row they keep.
  - `GET /v1/files` (protocol `1.9`) answers the files, bytes and last change a server reads for a
    table, and no paths, on `lakeleto serve` and on the plane (as `read.files`). A server below
    1.9 is not asked, and `check --remote-url` gates on the files only when they are known.
  - A table's metadata is deliberately not served: nothing reads it through a remote engine, and
    its columns, statistics and notes name columns a column grant could not reliably withhold.
- **A server reading through another hands on its exports (`--remote-url`).** `GET` and
  `HEAD /v1/export` answered `501` through a remote engine, since an export read the whole view
  through one window and a window holds at most 10,000 rows. Now the far server writes the
  export and this server hands it on.
  - One request for the view: the path as this server resolved it, the format asked for, the
    sort, filters and columns, and no window. It is read whole under the lower of the 512 MiB
    export cap and the remote engine's 256 MiB, and past it is a `413`, never the first bytes.
  - The far server's `ETag`, `lakeleto-mart` and `lakeleto-provenance` come through, so a
    dashboard following a mart there reads it only when it moved. Nothing else the far server
    sends does: the media type is the one named for the format.
  - `HEAD` asks the far server's `HEAD` and reads no row. A far server from before protocol 1.7
    (or one that does not say, or cannot be asked) ran the whole export for a `HEAD`, so it is
    not asked, and one that refuses the method (`405`, `501`) has said nothing: either way the
    answer is a `200` with no `ETag`, which a dashboard reads as "it may have moved".
  - A refusal from the far server is a `502` carrying its message, as on every route through a
    remote engine, however small the client's byte cap: a refusal's body is read under its own
    64 KiB, so one longer than the cap is no longer taken for a `413`.
  - `/v1/engines` states the far server's `limits.max_export_rows`, the rows its export holds
    (and, before protocol 1.14, stops at without saying), and leaves it out when the far server
    does not say it (so the web app writes no dagpane manifest it cannot bound);
    `max_export_bytes` is the lowest cap on the way.
  - A saved query's export is still refused through a remote engine: nothing says when the far
    server cut a query's answer.
- **A query through a remote engine streams.** `query_stream` reads the answer a message at a time
  and hands each batch over as it arrives, so a server reading through another frees its query
  place once the plan opens. It is held as the buffered read is: under the request's deadline and
  the caller's cancel, each message within the 256 MiB cap before it is read, a compressed answer
  refused, and an answer that ends without Arrow's end-of-stream marker, or is cut inside a
  message, an error rather than a shorter result. A query with no row cap returns at most the far
  server's default (10,000 rows from `serve` and the plane), as `query` does, not every row.
- **The web app connects to a server you name, with a token you type.** A **Connect to a server**
  dialog opens when the server refuses the page, and from **Connect…** at the top right. **Check**
  asks only `GET /v1/engines` and shows what the server says of itself (its version, engine,
  formats, SQL and row limits) before anything is read; **Connect** then opens its workspaces, and
  nothing of the server before it stays on the page.
  - The token is a password field, sent only to the server it was typed for, in the
    `Authorization` header, and never put in the page's address. Change the server and it is
    cleared. A token for this page's own server is kept for the tab, so a reload stays signed in;
    `?api=` remembers another server's address, never its token.
  - **Download view** sends the token in the header too. It followed a plain link carrying the
    token as `?token=`, which the browser kept in its history, and which a server off loopback
    refused (`401`) at an address showing the token. Now an export from a server that needs a
    token is fetched with the header and handed over once whole; with no token it is still a
    plain link, which streams. `lakeleto serve` prints, and `lakeleto open` launches, the page
    with the token in its fragment (`#token=`), which a browser never sends.
  - An address holding a user, a query or a fragment is refused (a token goes in the token field),
    as are schemes other than http and https, and an http server off this machine from an https
    page; plain http off this machine is taken with a warning.
  - A Lakeleto server sends no CORS headers, so the dialog reaches this page's own server, or one
    below a path on it, or a server behind a proxy that adds them. A check that cannot reach a
    server for want of them says so.

### Changed
- **`lakeleto drift`'s report says what wrote it.** Its last line, after a blank one, is
  `-- generated by lakeleto v<version> — https://github.com/lucheeseng827/lakeleto`, so a report
  pasted into a ticket or a CI log says where it came from. The lines above it are as they were,
  and the exit codes too. `-o json` is the report alone, with no footer, so `jq` and other parsers
  read it as before. OpenLineage events name the same repository as their producer, now from one
  constant.
- **A Parquet directory's footers are read once while its files stand as they are.** Each window
  of a directory (the grid's scroll, a schema, the SQL engine's plan) opened every file's footer to
  lay it out, and a window read late in it opened each file before it again to skip it: 20 windows
  of a 40-file directory opened 1,010 footers, now 60. The layout and each file's row count are
  kept for the 16 directories read last, by the root a caller is confined to, with the stamps of
  the files the walk opened, and a listing that differs in any file's name, size or last change
  walks again; on Unix so does any write or permission change, which moves a file's status change
  time. Elsewhere a file rewritten in place to the same size within the clock's resolution is not
  seen until something else changes.
- **The image's signature is no longer a tag on Docker Hub.** It is attached to
  the image's digest, so the tag list holds versions only. Checking one with
  `cosign verify` needs cosign 3 or later. The signature tags of 0.6.0 and before are removed:
  check those images with `cosign verify-attestation --type slsaprovenance1` instead.
- For the library: `WorkspaceStore` has a new required method, `has_result`, which says whether
  a run has a cached result without reading it (a file's name for `LocalStore`, `HEAD …/result`
  for `RemoteStore`, which `serve` answers without reading the result, and Lakeleto Cloud too
  unless a column grant applies: then it checks the columns on a one-row window, the file's
  footer and first page). It has no default, as one that read the result would defeat it: a
  store of your own needs it.
  Lakeleto Cloud asks it before a sync upload is admitted, where it decoded the result's first
  page before.
- **Contracts are read and checked by Covenant 0.3.** covenant-data 0.3 replaces 0.2.1, which is
  yanked (GHSA-36qr-pvm3-2q86), and brings serde-saphyr in place of serde_yaml (deprecated) and
  unsafe-libyaml: 414 crates in the release set, 5 more (serde-saphyr and the six it brings in,
  serde_yaml and unsafe-libyaml out). What can change for a contract or a run that worked before:
  - A contract of 100,000 to 250,000 values reads; Lakeleto's own limit, and the walk of the file
    it took to keep it, are gone.
  - A key given twice in one mapping of a contract is an error. Before, the last one won, so a
    field defined twice lost its first definition.
  - A merge key (`<<: *base`) merges, where it read as a field named `<<`.
  - `--unique-memory` is what Covenant holds, counted by Covenant: each distinct value's text and
    100 bytes, a repeat nothing. Lakeleto estimated it before, charging every value a batch held,
    repeats included, and stopped at the batch that would pass it. So a table stops later or not
    at all — 20,000 integer ids that stopped within 2 MiB now fit in it — and the row named is
    the first value's with no room, not its batch's first. From that row a repeat of a value held
    before is still caught, where uniqueness stopped altogether before; a repeat of one not held
    is not.
- **The Flight SQL server is in the release binaries.** The binaries, the image and the
  installers are built with `flight`, so `lakeleto flight` serves tables to ADBC (Python, R, Go,
  Java), JDBC tools and notebooks without a build from source. It listens only when run, and
  `serve` is unchanged. It costs 8 crates (arrow-flight, tonic, prost and what they bring) and
  681,472 bytes: a local x86_64 Linux release build is 48,753,928 of the 50,000,000-byte cap.
- **OpenLineage and Pulse are in the release binaries.** The binaries, the image and the
  installers are built with `openlineage` (`--openlineage`, `lakeleto lineage`,
  `GET /v1/lineage`) and `observe` (`lakeleto observe`) as well. Both are the HTTP client
  `catalog` already links, so the release build links the same 402 crates as before.
  - **Upgrading: a set `OPENLINEAGE_URL` now sends.** Under 0.6.0's binaries it only warned that
    the build had no `openlineage` feature. Now `check`, `diff`, `head`/`query --out` and
    `serve`'s `/v1/export` send their runs to it. dagron reads the same variable, so a Lakeleto
    step run under a dagron that sets it starts reporting to the same server. Unset it in that
    step's environment to keep the old behaviour. Nothing else is sent unless asked: `observe`
    posts only when run, and `LAKELETO_LINEAGE_FROM` only makes `serve` ask a lineage server when
    `GET /v1/lineage` is called.
- **Under `--root`, a relative path is the root's on every route.** `serve --root /srv/lake`
  reads `sales/orders.parquet` as `/srv/lake/sales/orders.parquet`, wherever it was started, as
  `lakeleto mcp` and `POST /v1/mcp` already did (protocol `1.12`). Before, a relative path was the
  server's working directory's, so a server started in a folder under its root read
  `sales/orders.parquet` from that folder. A relative path that climbs out of the root is refused
  as any path outside it is; without `--root`, nothing changes.
  - **Upgrading: a client of a server started below its root** that sent paths relative to where
    the server was started sends them relative to the root now, or sends them whole. Like `1.5`,
    this minor changes what a path means rather than adding to `/v1`.
  - `GET /v1/mart` names a mart and its versions relative to the root however the mart was asked
    for (`.` when the root is the mart), so the web app's **Open in dagpane** file names the mart
    inside the root, not where the root is on the server, and keeps working when the server is
    started elsewhere.
- **Under `--root`, the paths a server sends back are named from the root.** `GET /v1/list`'s
  `dir`, `parent` and entries, MCP's `list`, `GET /v1/info`'s `path` and `GET /v1/drift`'s
  `dataset` were absolute, so an answer said where the root sits on the server's machine. A
  listing of `/srv/lake/sales` is now `dir: "sales"` with `sales/orders.parquet` in it, however
  the folder was asked for; the root itself is `.`, with no `parent` (protocol `1.13`). A name
  has `/` between its folders whatever the server's system, a server on Windows included. The web
  app's **Open a source** box suggests from such a listing. A relative path reads the root's, so
  each still opens what it names. A workspace run's source, a new table's origin and lineage
  event names stay absolute, as records the server keeps. Without `--root`, nothing changes.
- **SQL with no `ORDER BY` over an Iceberg or Delta table or a Parquet directory no longer
  returns rows in the files' order.** Their files are read on as many partitions as the query
  runs on, so a query that does not order its rows may return them in another order than the
  files give. A `SELECT *` of every row came in the files' order before; one with a `LIMIT`
  already did not always. The grid's unsorted window and a contract check (`check --contract`)
  still read them in the files' order.
- **A descending sort puts empty cells last, as an ascending one does.** A sorted grid window
  the SQL engine read put nulls first when descending, and one the grid read itself put them
  last, so which you saw depended on the build and the table's format. Every sorted window (the
  grid's, `GET /v1/rows`, and an export of a sorted view) now puts nulls after every value in
  either direction. A database table's sort still runs in its database, which places nulls its
  own way (SQLite and MySQL first when ascending, PostgreSQL last). SQL you write keeps
  DataFusion's order, nulls first under `DESC`; add `NULLS LAST` for the grid's.
- **No limit on database connections.** A workspace could hold two SQLite, Postgres or MySQL
  connections at once, and the web app refused a third. It now holds as many as you add.
  `GET /v1/engines` still sends `limits.max_db_connections`, now always `null`.

### Fixed
- **`lakeleto mcp --timeout` with a number too large to keep no longer panics.** A timeout past
  what the clock can hold (`--timeout 18446744073709551615`) panicked the server on its first
  tool call, where the deadline was added to the time. It is now no limit, as a request's own
  context already takes it. `lakeleto flight` refuses such a timeout at start, as before, and
  takes at most a week.
- **A far server that never answers costs one wait, not one per request.** A server reading
  through another (`--remote-url`) asked the far server's `GET /v1/engines` again on each request
  that wanted its capabilities, its export row limit or its `HEAD`, and one that held the request
  without answering cost each of them 5 seconds: two for a near `/v1/engines`, one for each
  dashboard `HEAD` of an export. After one ask waits the whole 5 seconds unanswered, the far server
  is not asked again for 30 seconds, and those answers are given at once as for a server that did
  not answer. A refusal that arrives whole, its status and message within the wait, is still asked
  again next time, as a server warming up should be; one whose body stalls for the whole wait
  costs it as silence does, and counts as silence. A caller whose own deadline ended sooner says
  nothing of the server; an answer ends the 30 seconds. A table's files and
  `lakeleto engines --remote-url` still ask each time.
  The web app's **Open in dagpane** on a mart asks `/v1/engines` again when the answer it
  connected with states no export row bound, so a page that connected while the far server was
  silent writes the manifest once it answers, rather than only after reconnecting.
- **An export is the whole view or refused (protocol 1.14).** `GET /v1/export` sent the first
  1,000,000 rows of a larger view and said nothing, and in a build without the SQL engine (the
  release binaries have it) a sorted or filtered view of a table of 200,000 rows or more was the
  view of its first 200,000 rows only. A dashboard or a spreadsheet took either for the whole.
  Now both are a `413` that says which, as a saved query's export and a new table already were.
  - The view is read with one row past the cap, to tell a view of 1,000,000 rows from a larger
    one; the engine says when its sort or filter ran over part of the table.
  - Through `--remote-url` the export is the far server's: whole or refused when it is at 1.14,
    cut as before by an older one.
  - The web app's dagpane manifest for a mart takes the whole cap from a server that refuses a
    larger export (1.14 or later, writing its own), so dagpane reads a mart of exactly 1,000,000
    rows; from a server before 1.14, or one reading through another, it keeps to one row under,
    and from one that cuts at a single row it writes no manifest, where it wrote `max_rows = 1`.
- **A JSON float reads as the number its text writes.** serde_json read some floats one unit in
  the last place off (`1.6069380442589903e+60` as `1.6069380442589906e60`): in a JSON file read
  whole, in MessagePack, CBOR and YAML read through it, and in every answer a `--remote-url`
  server sends, a profile's fractions among them. It is now built with `float_roundtrip`, which
  adds no crate; a test reads seven such floats back to the bit from a JSON object, array and
  JSON Lines, in the grid and in SQL. serde_json parses text of nothing but floats some 10%
  slower (a 26 MB document of a million floats: about 205 ms before, 228 ms after).
- **`lakeleto engines` and `GET /v1/engines` list only the formats the build reads.** A format
  whose feature the build lacks (Excel, XML, Avro, MessagePack, CBOR, YAML) was listed as read,
  though opening one says which feature to rebuild with. The release binaries listed Avro,
  MessagePack, CBOR and YAML; a build without `excel` or `xml` listed those too.
- **An OpenLineage event names the table, not the version read.** A `check`, a `diff` or an
  export of a mart read by `<mart>@latest`, or of a table at `@<snapshot>`, now names the mart or
  the table, as a lineage server knows it; before, `sales@latest` was sent as a dataset of its
  own that no other job writes or reads. A file there by its whole name, `@` and all, is still
  that file.
- **A remote answer still arriving at its deadline is a deadline.** Through `--remote-url`, a body
  still being read when the request's deadline passed was reported as a transport error; it is
  now the deadline, as one that passes before the answer starts already was.
- **An Iceberg filter no longer skips data files by the wrong partition spec.** In a table whose
  partition spec had changed, a filter of `column = value` read each file's partition values as
  the current spec's, though a file written earlier holds its own spec's. It could skip a file
  that held matching rows, and answer with none. Partition values now skip files only in a table
  that has had one spec; column statistics still skip them as before.
- **An Iceberg equality delete no longer removes rows from files of another partition spec.** In a
  table whose partition spec had changed, every equality delete was applied to every older data
  file, since the reader could not tell which spec a file's partition values were under: a key
  deleted in one partition also went missing from the files of an earlier spec, and the read was
  still given as exact. Each manifest's spec is now taken from the manifest list, and a delete
  applies as Iceberg applies it: to the files of its own spec and partition, or to every file
  when its spec partitions nothing (no fields, or only `void` ones).
- **An Iceberg filter of `<` or `<=` on a float no longer skips a file holding a NaN.** A NaN with
  its sign bit set, which is what x86 computes for `0.0 / 0.0`, sorts below every number. A file's
  bounds leave NaN out, so `score < -1e300` could skip the file that held it and find no row.
  Such a filter now keeps a float column's file unless its manifest counts no NaN in it, as `>`,
  `>=` and `<>` already did.
- **A contract check names the same row on every run.** `check --contract` of a table DataFusion
  reads itself — a prefix of Parquet files in an object store, or a large CSV or Parquet file,
  which it may split into ranges — read its parts side by side, so the row it reported a rule
  first broke at, and past `--unique-memory` the count of repeats and the row checking for them
  stopped at, could differ between runs. Every table is now checked front to back, one file
  after another (a prefix's or a directory's by path, an Iceberg or Delta table's as its
  metadata lists them), so the row named is that row's place in the table.

## [0.6.0] - 2026-12-02

Query and present: a chart of a SQL result, distributions in Profile, Save as table from the SQL
tab, "Open in dagpane", and marts, tables refreshed by versions that a dashboard follows
([guide](docs/GUIDE.md#refresh-a-table-every-day-a-mart)). Also in this release: DuckLake catalogs,
SigV4-signed REST catalogs (Glue, S3 Tables), open data as it is downloaded (ZIP, Excel,
OpenDocument, XML), a Parquet folder's schema drift, and `--root` confining each file of a folder as
it is opened. The release binaries gain `contracts`, `zip`, `excel` and `xml`.

### Security
- **A DuckLake catalog's Postgres off this machine is reached over verified TLS only.** Its
  connections are `sslmode=verify-full` whatever `metadata` (or `PGSSLMODE`) asks, never sqlx's
  default `prefer`, which goes on in plaintext, login and all, when the server offers no TLS.
  `sslmode=disable` is refused at load. A Unix socket or a loopback address is reached as asked;
  `localhost` is held to TLS. Postgres database sources are unchanged.
  - **What may stop reading after upgrading:** a catalog named by `localhost` whose server has no
    certificate for that name (name it `127.0.0.1`, or a socket); and one whose server's CA is not
    in Mozilla's roots, such as a private CA or Amazon RDS's, until `sslrootcert` names that CA.
- **OpenLineage events never carry a path from a DuckLake's `metadata`.** Only a Postgres server,
  named by its host and without the login, is sent as `metadataUri`. Anything else, a SQLite file
  or a Postgres reached through a socket directory named as its host (or a `host` parameter), is
  sent with none, and its table's symlink is named in `catalog://<name>`.
- **An `s3://` read under options that read no environment and name no credential source is
  refused**, instead of being signed with the host's role from instance metadata. This is the
  case for options built with `StoreOptions::empty()` that carry no keys, such as an embedding
  service's per-call identity. Options that name part of a source (half of web identity, a session
  token alone) are refused whether or not they read the environment. `aws_skip_signature = true`
  reads a public bucket unsigned. Reads with this machine's own variables are unchanged; GCS and
  Azure reads are not held to this yet.
- **Under `--root`, each file of a Parquet directory is confined as it is opened**, not only when
  the directory was listed. The path it resolves to must be under the root and is the one opened. On
  Linux 5.6 and later the kernel resolves that path again beneath the root (`openat2`), refusing a
  link anywhere on the way, and the opened file's own path is read back and checked too. So a link
  put in the directory between its listing and its read, to a file outside the root, is refused
  (`403`, or a `forbidden` error over MCP) instead of read, and so is a folder above the file
  swapped for a link: nothing outside the root is opened or has its type told. What the kernel
  locates is checked under the root by its own path before its type is looked at, so the same holds
  for the root itself swapped for a link after the server started (which takes write access above
  it). On macOS the file is opened refusing a link anywhere on the way (`O_NOFOLLOW_ANY`, macOS 11
  and later; before 11, a link in its last place only), and its own path is read back (`F_GETPATH`)
  and checked under the root, so a regular file reached through a folder swapped for a link is
  refused: on macOS 11 and later it is not opened, and before 11 it is opened, then refused, unread.
  Where `openat2` is not offered (an older kernel, or a sandbox that refuses it), the path is opened
  without following a link in its last place (`O_NOFOLLOW`), and a folder above the file swapped for
  a link at the instant between that check and the open still leads the open outside the root, where
  the read-back refuses what it opened, unread. In both cases the check of the file's type before it
  is opened follows such a folder, which shows one thing about what it reaches outside the root: a
  pipe or device there is reported as not a regular file. On Windows any part of the path is
  followed. Such a swap takes write access inside the root. This holds for a directory's schema, its
  rows, SQL over it and its drift, on `serve` and `mcp`. A single file, and the data files an
  Iceberg or Delta table's metadata names, are checked when the read is planned, as before; a
  directory's file sizes and times are read through its listing.
  - **What may stop reading after upgrading:** a server under `--root` that cannot read an opened
    file's path back refuses each file of a directory (`403`, naming why) rather than reading it
    with only the check before the open: on Linux, one that cannot read its own `/proc/self/fd`; on
    macOS, one where `F_GETPATH` fails. A container's `/proc`, the images' unprivileged user
    included, can be read. Such a server, `open` or `mcp` says so once as it starts
    (`lakeleto: WARNING --root …: this process cannot read /proc/self/fd …`, or on macOS
    `… cannot read an opened file's path back (F_GETPATH: …)`) and still starts; a single file under
    the root is still read. On Linux that check holds the root without reading it (`O_PATH`), so a
    root that can be passed through but not listed is checked; macOS has no `O_PATH`, so there such
    a root is not checked at the start, though its files are as they are opened. Nothing swapped in
    for the root holds the start. No flag turns the read-back off: without it, what is left is the
    open by path, whose check a folder swapped for a link at that instant gets past. On such a host,
    make `/proc` readable; running without `--root` instead lifts the confinement from every read,
    not only these.
- **A pipe, device or socket named `*.parquet` in a directory no longer holds its read, and is
  checked before it is opened.** With `--root` or without, a directory's file that is not a regular
  file is an error, found before the file is opened: drift lists it as unreadable, and a read of the
  folder fails naming it. Opening a device can have effects (a tape rewinds, a watchdog starts), so
  none is opened. Under `--root` on Linux 5.6 and later it is checked on the file the kernel located
  beneath the root, which is the one then opened. Otherwise one swapped in after that check is
  refused once opened, and on Linux and macOS that open does not wait (`O_NONBLOCK`) and takes no
  terminal as the process's own (`O_NOCTTY`). This holds on the command line (`lakeleto drift`, a
  read of the folder) as well as on a server. Before, the file was opened: a pipe's open waited for
  something to write to it, and over HTTP held the drift's or the read's place until then.

### Added
- **`lakeleto drift <dir>`: which files of a Parquet folder changed shape.** It reads every file's
  footer, and no row, and reports the distinct schemas the files hold (columns, types, order),
  which files and partition values hold each, how each differs from a reference (columns added,
  dropped, retyped, reordered), and every column the files give more than one type, which is what
  fails a read of the folder. Files whose footers cannot be read are listed, not fatal. The
  reference is the schema most files hold, or the file `--ref` names. `--fail-on` exits 3 on the
  kinds it names, and drift exits 0 without it, so a folder whose columns have only been added to
  passes. `-o json` is a versioned report (`format_version: 1`). 4,000 files take about 1.7 s cold.
  See the guide's [`drift`](docs/GUIDE.md#which-files-changed-shape-drift).
- **`GET /v1/drift?path=&ref=` (protocol 1.8)**: the same report over HTTP, confined to `--root`
  with each of the folder's files, and sharing the two places a diff takes. A folder of more than
  100,000 Parquet files is refused with `413`. A file whose footer reader panics is listed as
  unreadable.
- **The web app's Drift view: a folder's schema drift in a tab of its own.** A folder whose read
  fails on a column its files give two types offers **≋ See which files differ** under the error;
  the sidebar's Files section and ⌘K open it for any folder. It names each such column, both types,
  how many files give each and where they sit, then each variant: its files, rows and partitions,
  and how its columns differ from the reference. A file's path opens the file in a tab; **Use as
  reference** compares every other file with it. See the guide's
  [`drift`](docs/GUIDE.md#which-files-changed-shape-drift).
- **Open data opens as it is downloaded.** A UCI Machine Learning Repository download (its
  phishing websites dataset among them), or another portal's file shaped like one: a ZIP holding a
  header-less `.data`, a `;`-separated CSV, a Weka `.arff` or a spreadsheet. Checked against
  pandas and scipy on 28 files from 22 popular UCI datasets — rows, columns, non-null counts and
  numeric sums.
  - **Tables in ZIP archives** (`--features zip`, in the release binaries): `data.zip/iris.data`,
    through ZIPs inside one (four deep at most; a deeper one is refused before it is inflated, and
    one opened is kept inflated for the next read when it fits in 256 MiB), or `data.zip` alone for its one
    table. Read as it inflates, under `--max-decompressed` and checked against its checksum,
    nothing extracted to disk. The browser lists an archive as a folder; `--root` confines the
    archive.
  - **Plain-text tables** (`.data`, `.test`, `.txt`, `.dat`, format `text`): the separator (runs of
    spaces among them), a header or none (`column_1`…), lines before the table, spaces after each
    separator and `?` as missing, sniffed from the first 64 KiB. A row whose every field is empty or
    `?` is skipped. A `.txt` or `.dat` is listed only
    in a folder with no other table, as a dataset's notes so often are one.
  - **A `.csv` split on `;`, a tab or `|`** when commas do not split it, and text in Windows-1252 (told by its first 64 KiB),
    are read as they are. A comma CSV reads as before.
  - **Weka ARFF** (`.arff`): typed by its header; dense and sparse rows.
  - **Spreadsheets** (`.xlsx`, `.xlsm`, `.xlsb`, `.xls`, `.ods`; `--features excel`, in the release
    binaries): the first sheet with cells, its header the widest row of text above the data, each
    column typed by its cells. Held to 512 MiB stored and inflated, a member that inflates past
    the size it declares refused. A sheet's grid (every cell from its first value to its last;
    in an `.xls` or `.ods`, with its formulas and every other sheet, all built at open) is held to
    256 MiB unless at least one cell in four holds a value (in an `.xls`, `.xlsx`, `.xlsm` or `.xlsb`,
    a cell counted once however often the file writes it), so a few values far apart are refused
    before the grid is built; and the text the cells hold, past that, to four times the sum of the
    text the file writes and 32 bytes (on 64-bit) for each cell it writes a string into, so a long shared string copied into many cells, or an
    `.ods` run of spaces made from a count, is refused before it is copied (an `.xls`'s formulas,
    rendered by calamine at open, are not counted yet). A file is read as the format its bytes are, whatever its name. A
    file is parsed once a version, not for each window of rows, and kept when it fits in 256 MiB
    of parsed sheets; a workbook on an object store is kept by its version as a file is, and a
    read of it fetches its first byte, so a credential that can no longer fetch it can't read it
    from what was kept.
  - **XML** (`.xml`, and `--format xml` for `.rss`/`.atom` feeds; `--features xml`, in the release
    binaries): the element that repeats is the row, found from the root down (an Atom feed's
    `<entry>`, a Socrata export's inner `<row>`, the World Bank API's records); a row's attributes
    and the text of the elements inside it are the columns (`country.id`, `address.city`,
    `tag_2`), surveyed over the whole document so no late field is lost, then typed as CSV is.
    No entity a document declares is read (XXE, entity bombs), and depth, paths, columns and a
    row's bytes are capped. A feature rather than always on: the lean build's size budget had no
    room for it. `quick-xml` is the one crate it adds, and `excel` already links it.
  - **How a file was read is said** when Lakeleto chose it: `schema` prints `read as:`
    (`` `;`-separated, with a header ``, `sheet `Data`, header in row 2`), and `/v1/schema` and the
    UI carry it as `read_as`.
  - **A value past the sampled rows that their types do not fit** (`77.5` in a column of whole
    numbers) widens the file's schema in the grid and in SQL, as JSON's already did, for a sniffed
    text file, a non-comma CSV and a compressed one. A comma CSV read by DataFusion is not.
- **DuckLake catalogs, read only.** A catalog with `type = "ducklake"` and `metadata` naming its
  SQLite or Postgres database (`sqlite:///path/metadata.sqlite`, `postgres://…`) serves its tables
  as `catalog://<name>/<schema>/<table>`, everywhere a `catalog://` reference goes, the SQL engine
  included. Needs `sqlite` or `postgres` beside `catalog`, as the release binaries have.
  - **At one snapshot:** a table is read at the newest, every catalog row filtered to it, and
    `lakeleto diff` describes an older one (`@<id>` or `@<instant>`) from the catalog alone.
  - **As DuckDB reads it:** columns matched to files by id, so a rename reads through; a column
    added with a default reads as that default in older rows; rows deleted through delete files or
    kept as deleted by the catalog are dropped; rows the catalog keeps inlined in its database are
    read, up to a million a table; a table with no rows reads as its columns.
  - **Where the data is:** the catalog's data path, or `data-path`, which a lake whose recorded
    path is relative (as DuckDB resolves it against its working directory) needs. Data in an object
    store is read with the catalog's `s3.*` keys, else this machine's credentials unless
    `storage-fallback = "none"`.
  - **Refused:** another DuckLake format version than 1.1, an encrypted lake, a non-Parquet file,
    a file mapped by column name, a nested column or an unmapped type, a merged file at a snapshot
    older than its newest rows, and a file path outside the data path.
  - **Checked against DuckDB:** a lake DuckDB wrote (`tests/data/ducklake_lake.py`) is read and
    each answer compared with DuckDB's own: with its catalog in SQLite in the test suite, and in
    Postgres when `LAKELETO_TEST_DUCKLAKE_PG` names one (run by hand, not in CI).
- **Nessie and Unity Catalog OSS in the catalog interop run.** `ops/catalog-interop/` now runs
  its checks (listings, rows and an added column, SQL, `head`, `serve`) against Project Nessie, which
  vends credentials through AssumeRole, and Unity Catalog OSS over local files, beside Polaris and
  Lakekeeper. `interop.py --catalogs` runs a subset. Unity Catalog's S3 credential vending, which
  goes through AWS STS, is not exercised yet.
- **REST catalogs can sign with AWS SigV4, for AWS Glue's and S3 Tables' endpoints.** A catalog with
  `rest.sigv4-enabled = "true"`, `rest.signing-region` and `rest.signing-name` (`glue`,
  `s3tables`; `execute-api` by default) signs every request instead of sending a token, as AWS's
  Iceberg REST endpoints require.
  - **Who signs:** the catalog's `client.access-key-id` and `client.secret-access-key` (and
    `client.session-token`), pyiceberg's names; else the call's own AWS identity, when it names a
    credential source of its own; else, only with `rest.signing-identity = "machine"`, this
    machine's, from `AWS_*` variables, web identity, the ECS or EKS Pod Identity endpoint, or EC2
    instance metadata. Profiles in `~/.aws/config` are not read.
  - **Refused:** signing with `token`, `credential` or `header.authorization`; no `warehouse`
    (without one, AWS answers for whichever account signs); a missing region;
    half a key pair; a signing setting without `rest.sigv4-enabled`. A catalog's own
    `GET /v1/config` cannot turn signing on, nor let this machine sign.
  - **Refused before anything is sent:** an identity for another cloud; an identity that names
    part of a source (half of web identity or of Pod Identity, a session token alone), with or
    without this machine's environment and even with `rest.signing-identity = "machine"`; an
    identity that names no credential and reads no environment (empty, a region alone), which
    AWS's SDK would sign as the host's instance role; and a call this machine would sign for,
    without `rest.signing-identity = "machine"`, which includes an identity that reads this
    machine's environment and names nothing of a source.
  - **Where to, exactly:** the `uri` must be AWS's endpoint for the signing name and region
    (`glue.us-east-1.amazonaws.com`, `s3tables.us-east-1.amazonaws.com`, their `-fips`,
    `amazonaws.com.cn` and `api.aws` forms, or `<api-id>.execute-api.<region>.amazonaws.com`).
    A bucket's host, another region's or another service's endpoint needs
    `rest.sigv4-trusted-endpoint = "true"` like any other.
  - **Renewal:** credentials the catalog vends are renewed as the call that loaded the table.
  - **Region:** with no `s3.region` or `client.region`, the tables' files are read in the signing
    region.
  - **Checked against botocore:** the signatures are the ones AWS's Python SDK computes for the
    same requests, an encoded ARN route prefix and a session token included. Not yet run against
    Glue or S3 Tables themselves.
- **A check report becomes a table: data-quality history as a mart.** `lakeleto create-table
  <name> --check-report <file>…` writes the reports `check -o json` prints as a table, a row for
  each gate of each report: when the check ran, the table, the gate, how it and the whole check
  ended, its reason and details, the rows counted and the baseline's. With `--version` it is a
  mart made from every report kept, so a version that lost a report fails its row-count check
  and is not promoted. CONFIG's "Check reports as a table" has the columns and a nightly step.
  - **The columns never change shape**, nullability included, whatever the reports hold, so one
    version's are always the next one's.
  - **Reports only:** a baseline, a JUnit report, an empty file, a report version this Lakeleto
    does not read (`1` today), a report with no gates, the same check given twice, and a file
    over 64 MiB (refused by its size before it is read) are refused by name before anything is
    written. The refusal of a check given twice names its source with any password redacted.
  - **In place of the query:** it conflicts with `--sql`, `--sql-file`, `--table`, `--file` and
    `--withdraw`. The provenance names each report by its path, as a `query` origin's tables
    named `check_report`, so a Lakeleto that reads provenance today reads these too.
- **Marts: a table refreshed by versions, read by `@latest` (protocol `1.5`).** `lakeleto
  create-table marts/revenue --version` writes the result as a new version,
  `marts/revenue/v<UTC timestamp>.parquet`, and promotes it if it passes its checks against the
  version `marts/revenue@latest` resolves to: no column removed or changed, and no more than
  `--max-row-drop` percent (10) of the rows gone, both read from the footers. A version that fails
  stays, unpromoted, and the command exits 3. Nothing is replaced or removed: a promotion is a
  numbered, create-only record that overlapping refreshes compete for, and the loser checks again
  against the winner. CONFIG's "Marts" has the rules.
  - **`<mart>@latest`** resolves on every read, by the CLI and every server route, to the newest
    promoted version not withdrawn. A record that cannot be read is an error, never a fall back
    to an older version.
  - **`create-table <mart> --withdraw <version>`** withdraws a promoted version: `@latest` falls
    back to the one before it, and the version stays readable by its name.
  - **An unpromoted version is served by no one**: `403` over HTTP, exit 1 on the CLI, unless
    `--unpromoted` asks for it on the machine that holds it (and stderr says it is unpromoted).
    `--unpromoted` is refused with `--remote-url` and by `serve`, `open`, `mcp` and `flight`.
  - **`lakeleto-mart: version="v…", state="promoted"`** on `GET /v1/export` of a version, so a
    dashboard reading `@latest` can say which it shows; `state="withdrawn"` for a withdrawn one
    read by name.
  - **`--contract FILE`** adds a data contract to promotion: every row of the new version checked
    as `check --contract` checks a table, read once through the SQL engine, and a version that
    breaks it more than the contract allows is not promoted (exit 3). The contract is read and
    compiled, and the SQL engine found, before anything is written, so a refresh that could not
    be checked leaves no version. Needs the `contracts` feature, as `check --contract` does.
  - **A promotion record names the checks it passed**: each gate's name, status, reason and
    details, a contract by its id, version and model, and whether its pass was partial. A version
    promoted without `--contract` has no contract check, so its record says so. `-o json` names
    the contract too.
  - **A mart's versions in the web app (protocol `1.6`).** A mart in the file list opens on its
    versions, newest first: which is `@latest`, which failed or was withdrawn, and the checks
    each passed. It opens `@latest` or a version, and a promoted version's Diff against the one
    it was checked against. `GET /v1/mart?path=&limit=` lists them, and `GET /v1/list` gives a
    mart's directory `format: "mart"`. A mart with nothing promoted lists too, with no `latest`.
    A version's `bytes` is its own file's and only a regular file's: a version file that is not
    one (a symlink, or a directory named like a version) is listed with none, so a link to outside
    `--root` tells nothing of what it points at.
  - **Open a mart in dagpane.** A mart's tab downloads `<mart>.dagpane.toml`, a dashboard that
    reads `<mart>@latest` through `/v1/export`, so each promoted refresh reaches it with no new
    file and a failed one leaves it on the last good version. Its source takes one row under
    the export's most (`max_rows = 999999`), so an export that may have been cut is refused,
    not shown as the whole mart. Offered while `@latest` names a version.
  - **A dashboard reads a mart only when it moved (protocol `1.7`).** `HEAD /v1/export` answers
    with the `GET`'s headers and refusals without reading a row or taking a query place; before,
    a `HEAD` ran the whole export and threw it away, and dagpane asks one before every refresh.
    An export of a mart's version carries a weak `ETag` that moves with each promotion and
    withdrawal and never comes back to a value it had, so a dashboard of `@latest` costs one
    `HEAD` per refresh and one read per promotion.
  - **Not yet:** `check`'s nulls, files and freshness gates are not part of promotion.
- **Distributions in Profile (protocol `1.4`).** A profile from a scan gives each column the
  shape of its values: a `histogram` for a number, date or time, the ten most frequent
  `top_values` for text and booleans. The web app draws them beside each column's type in the
  **Profile** tab, and large when a column is opened; `lakeleto profile -o json`,
  `GET /v1/profile` and `GET /v1/stats` carry them.
  - **Bins** are round-width for numbers (1, 2 or 5 times a power of ten) and even for dates and
    times, about one per square root of the values, at most 20. The last ends at the column's
    `max`; the counts add up to its non-null values, less NaN and infinities.
  - **Exact over the scan.** A distribution is over the rows the profile scanned. A footer-only
    profile (`--fast`, `scan=0`) has none, and past the distinct-value cap the top values are the
    most frequent among the values seen before it.
  - **`values`** on each scanned column: its non-null values, the count a share of it is over (a
    filtered `/v1/stats` counts `scanned_rows` before its filter).
  - **Optional on the wire**, so an older client or peer is unaffected. MCP's `profile` leaves
    them out, so a wide table's columns still fit its reply.
  - **Not computed by `lakeleto diff`**, which compares counts and ranges only: a `--scan` diff
    is spared the work (on two 500,000-row, 12-column Parquet files, a debug build's
    `diff --scan 500000` went from 8.5–9.0 s to 7.1–7.8 s), and its report is unchanged.
    `GET /v1/profile?distributions=false` leaves them out too, which is how a remote `diff` asks.

- **A chart of a SQL result.** The SQL tab, and a run's cached result, show a result as a
  **Table** or a **Chart**: bar, line, scatter or histogram, chosen from its columns, with the
  column along x and the number up y picked above it. Drawn as SVG by the app, with no chart
  library.
  - **Says what it draws.** The caption counts the rows drawn and any left out for having no
    value, and says when they are not the whole answer: the first 200 rows of a SQL result, or a
    query that stopped at its row cap.
  - **Saved with the query** as `viz` on a saved query (protocol `1.4`), which the server keeps
    verbatim, so a saved query reopens as its chart. A chart whose columns the result no longer
    has gives way to the first chart that fits, with a note.
- **Save as table… in the SQL tab.** With `serve --write-dir`, beside **Run**: the tab's query
  runs again on the server and its whole answer is written as a new table, through
  `POST /v1/tables` and its caps (refused past 1,000,000 rows or 512 MiB, never shortened), with
  the tab's flattening and JSON records path. Before, only a cached run could be saved, and only
  when it was whole.

- **Open a saved query in dagpane** (protocol `1.4`). A saved query's row in the sidebar
  downloads `<name>.dagpane.toml`: a dashboard of the query's chart that reads the query from
  Lakeleto, run again each time it refreshes (every 5 minutes while viewed), so it stays live and
  an edit to the query reaches it. dagpane draws bars, lines over numbers, dates and times, and
  tables; the file says when a chart became one of those.
  - **`GET /v1/workspaces/{id}/queries/{query_id}/export?fmt=`** answers with a saved query's
    result, run now, in `/v1/export`'s formats: over its connection's table, with its flattening
    and records path and the workspace's `{{variables}}` (a key none sets is a 400 naming it).
    Only `fmt` comes from the URL. The same read-only guard, `--root` and token as
    `POST /v1/query`; whole or a 413, never cut; never cached. `HEAD` answers without running it.
  - **A token is named, never written** (`LAKELETO_TOKEN`).
- **`lakeleto diff --distributions`: how each column's values spread, on both sides.** Each shared
  column gets a **shift**, 0 to 1: for a number, date or time the largest gap between the two
  sides' cumulative shares, measured at 1,000 even steps across the range both cover; for text
  and booleans the share of values that would have to change, over each side's ten most frequent
  and the rest. The table and markdown reports list the columns by shift, with text's largest
  moves in share (`phone 9.9% → 18.2%`); `-o json` adds the bins both sides share and each
  value's count on both.
  - **A lower bound**, so 0 is "no difference seen". What is not known — no value on a side, more
    than 50,000 distinct values on a side, distinct values past the 256 MiB a diff holds for them,
    two kinds of value, a date stored in two types — is *not compared*, never 0 or 1.
  - **`--fail-on distribution`** exits 3 when a column shifts by `--shift-threshold` or more (0.1
    unless given); a value entering or leaving a side's top ten does not count by itself. It
    needs `--distributions`.
  - **Every row with the SQL engine**, read twice more a batch at a time and checked against the
    statistics' row counts; otherwise the rows `--scan` reads, which the report says. The two agree exactly when a sample holds every row
    (`tests/diff_distributions.rs`). `--fast` and `@<snapshot>` refuse it.
  - **`GET /v1/diff?distributions=true&shift_threshold=`** (protocol 1.4, additive).
- **At most four queries at once.** `serve` runs four requests that run a query over a source at
  a time: `POST /v1/query`, `GET /v1/export`, a saved query's export, `POST /v1/tables` and a
  workspace run. Each holds its answer in memory while it works, so this bounds what a busy
  server takes, dashboards refreshing a saved query among them. Another waits up to 10 seconds
  for one to end, then is refused with `503` and `Retry-After: 5`. Grid windows, previews and
  profiles are not counted; diffs keep their own limit of two.
  - **A streamed query counts only while it opens**: its plan and first batch, where a sort or an
    aggregate does its work. A client that opens a stream and stops reading no longer holds a
    place. Streams being delivered have their own limit of 16; a 17th is refused at once with
    `503`, before it takes one of the four places. A stream from an engine that answers whole
    (database, remote) keeps its place until it is delivered, since its answer is in memory
    until then (`Engine::streams_incrementally`).
  - **A stream its client stops reading is cut after 60 seconds.** A client that stays
    connected and reads none of its stream for that long has it cut: the read stops, its places
    come back, and its response is cut off rather than finished (no last chunk, no Arrow
    end-of-stream marker), so it never passes for the whole answer. The time is per write of at
    most 64 KiB: a client that keeps reading steadily, however slowly, is not cut, and keeps its
    place for as long as its answer takes (there is no minimum rate or total time).
    `serve --stream-stall <SECONDS>` (`LAKELETO_STREAM_STALL`) sets another time, from 1 to
    3600: longer for clients that pause between reads, shorter for a server with many that may
    stop. `open` and the desktop app keep 60. For a program that embeds the library,
    `api::serve` takes the stall time as its last argument (`api::STREAM_STALL` is the default).
  - **A stream can have a most time.** `serve --stream-max-time <SECONDS>`
    (`LAKELETO_STREAM_MAX_TIME`), from 1 to 86400, cuts a stream still being delivered that long
    after its first write, however steadily its client reads, as a stalled one is cut: its place
    comes back and its response is left unfinished. Unset, as by default, a stream takes as long as
    its answer takes. `api::serve` takes both times as an `api::StreamLimits` in place of the stall
    time alone, built from `StreamLimits::default()` with `with_stall` and `with_max_time`.

### Changed
- **Data contracts are in the release binaries.** `contracts` joins the release feature set, so
  `check --contract` and a mart's `--contract` gate (`create-table --version --contract`) work in
  the binaries, installers and image a release publishes, with no build from source. Only the
  CLI reads a contract file; no `serve`, MCP or Flight route takes one. Covenant 0.2.1 parses
  it with `serde_yaml` (deprecated) and `unsafe-libyaml` until its next release.
- **The web app names things where they show, not in a browser pop-up.** **＋ New** makes a
  workspace at once, under the first name no other has ("Workspace", "Workspace 2", …), with the
  name in the header ready to type over. **Rename** edits the name there too, and so does a
  double-click on a tab. **Save query** and **Save as table…** open a name field beside their
  button, with the rules for a name beside it, and a description is typed under its saved query.
  **Delete** asks in the header, with Cancel focused. Enter keeps what was typed and Escape what
  was there. A rename also keeps what was typed when you click away; a save, which writes
  something, waits for its button, so a stray click never writes.
- **A name ending in `@latest` now names a mart.** A file literally named `x@latest` is no
  longer read by that name, on the CLI or a server: `@latest` on anything but a mart is refused.
- **A mart's directory is not read as one table**, nor is a directory holding one: a directory is
  read with every Parquet file under it, which would union every version. And no table is written
  inside a mart (`409` from `POST /v1/tables`).
- **The protocol is `1.8`** (0.5.x speaks `1.3`), each step a new minor:
  - `1.4`: distributions in a profile, a chart saved on a query, and a saved query's export;
  - `1.5`: `@latest`, the `403` for an unpromoted version, and the `lakeleto-mart` header;
  - `1.6`: `GET /v1/mart`, and format `mart` in `GET /v1/list`;
  - `1.7`: `HEAD /v1/export`, and a mart version's `ETag`;
  - `1.8`: `GET /v1/drift`.

### Fixed
- **A `UNION ALL` with a literal row can be kept as a table.** `create-table` and
  `POST /v1/tables` refused one: `a batch of the result does not have the result's columns`. When
  the literal changed a column's type (`SELECT id FROM t UNION ALL SELECT 2.5`), `query --out`
  refused it too, as Parquet and as Arrow.
  - **The SQL engine declares its physical plan's schema**, the one its batches are built to. It
    declared the plan's schema from before DataFusion coerces types, so a union whose literal
    widened a column (`Int32` to `Int64`, `Int64` to `Float64`) or whose sides read text
    differently (`Utf8`, `Utf8View`) named a type no batch had. Such a result's declared types are
    now what its rows are, in every output.
  - **A new table is held to the rule the other writers keep:** each batch has the result's column
    names and types, in order. Nullability may differ, as each side of a union says what its own
    side says; a null in a column the result says has none is refused.

## [0.5.1] - 2026-12-02

A web-app release cut from 0.5.0 (branch `lakeleto-release-0.5.1`), with the two changes below
and nothing else. Everything else under [Unreleased] ships in 0.6.

### Added
- **The web app's "Open a source" box lists the folder typed so far.** Click into it for the
  server's own folder; type a folder ending in `/` or `\` for its folders and data files, with
  each file's format and size, then a name to narrow them (names that start with it first, then
  names that contain it). ↑ and ↓ choose, Tab completes, Enter or a click goes into a folder or
  opens a file. The list comes from `GET /v1/list`, so a folder outside `--root` lists nothing
  and says so. A URI (`s3://`, `postgres://`) is not listed.
- **Grid columns resize.** Drag a header's right edge, or double-click it to fit the column to
  its header and the widest value in the rows on screen; from the keyboard, ← and → on the edge
  resize and Enter fits. Widths last while the tab shows the same columns, and are not saved.

## [0.5.0] - 2026-11-27

### Added
- **The web app's Diff view, and `GET /v1/diff` (protocol `1.3`).** An open table gets a **Diff**
  view beside Grid, Schema, Profile and SQL: compare it with another table, or with one of its own
  snapshots (`@41`), optionally by a key. It shows the columns added, removed and retyped, the row
  count, each column's nulls, min and max, and with a key the rows added, removed and changed,
  with a few of each. It reads nothing until **Compare** is pressed.
  - **The endpoint** answers the report `lakeleto diff -o json` prints, with `key`, `fast`, `scan`,
    `sample` and `format`, `json_path`, `flatten` as the command's flags; usage errors are `400`.
  - **Under `--root`** both sides are confined, and a snapshot address is refused (`403`), since a
    snapshot's manifests are not confined. Through a remote engine a diff is refused (`501`).
  - **At most two diffs run at once.** A client that gives up does not stop one, so another is
    refused with `429` until one ends.
  - **Shown only by a server that lists it** in `GET /v1/engines`; elsewhere it is not offered.
    A tab saved on Diff reopens on its grid.
  - **`lakeleto::diff::side`** is the rule the command and the endpoint both read a side by:
    `<table>@<snapshot>` is a snapshot address unless the whole name exists.
- **`lakeleto flight`: a read-only Flight SQL server (feature `flight`).**
  - **Clients:** ADBC drivers (Python, R, Go, Java), JDBC tools and notebooks query the tables
    named with `--table name=reference`: a path, an object-store URI or a catalog table. A
    database table is refused for now.
  - **Statements:** each is one `SELECT`, `WITH` or `EXPLAIN` run by the SQL engine, over only the
    tables it names. The result is held for one fetch under an unguessable ticket, for up to 60
    seconds, with at most 16 statements open.
  - **Bounds:** a result past `--max-rows` (default 1,000,000) is an error, never a short result.
    `--timeout` holds to the end of reading the result, a client that stops reading included.
    Rows read in time may still arrive after it.
  - **Catalog:** `GetCatalogs`, `GetDbSchemas`, `GetTables` (with schemas), `GetTableTypes` and
    `GetSqlInfo` list the tables as `lakeleto_tables.main.<name>`, the names SQL resolves.
  - **Refused:** everything else is `UNIMPLEMENTED`, so clients fall back. ADBC's Python driver
    does: its prepare falls back to a plain statement.
  - **Auth:** `--token` is checked on every call, as a bearer token or as a log-in's password. An
    empty token is refused at start.
  - **Transport:**
    - `--tls-cert` and `--tls-key` serve TLS (`grpc+tls://`), on the rustls the release set
      already links.
    - Plaintext on an address other than loopback is refused unless `--plaintext` says a TLS
      proxy or tunnel is in front.
    - HTTP/2 pings and TCP keepalive drop connections whose client has gone.
  - **Tested:** against arrow-flight's client in `tests/flight.rs`, and against Python's ADBC
    driver in `ops/flight_adbc_smoke.py`, both over TLS too. CI runs both on every Lakeleto pull
    request (a pinned driver), and the script monthly on the latest driver.
  - **Release set:** not in it yet.
- **OpenLineage events, opt-in (feature `openlineage`).** `check`, `diff` and exports (`head` or
  `query` writing `--out` to a file, and `serve`'s `/v1/export`) are sent as OpenLineage runs:
  `START`, then `COMPLETE` or `FAIL` (a failed gate or a diff that found a change completed; an
  error failed, without its text). Each names the tables it was asked to read, as ADR-0002 §6
  names them (ADLS as `abfss://<container>@<account>.dfs.core.windows.net`), and an export names
  the file it wrote; an export's job is named for its file, so its failures and successes are one
  job's runs. `check` attaches `dataQualityAssertions` (each gate that
  judged, and each rule a contract declares, at `warn` under `on_violation: warn`) and
  `dataQualityMetrics` (rows, null counts, bytes, files, last change), as Covenant does; the events are held to the published 2-0-2 schema and
  facets in the tests. Nothing is sent unless an endpoint is given: `--openlineage <url>` (the
  endpoint, refused before anything is read when the rule refuses it) or `OPENLINEAGE_URL` (the
  server, `/api/v1/lineage` added; a value the rule refuses is a warning). The rule is Covenant's:
  `https`, or `http` only to this machine, and no credentials in the URL; `OPENLINEAGE_API_KEY` is
  the bearer token. A catalog table is named by its location, with `symlinks` and `catalog`
  facets; a database by its host and port, never its credentials. An endpoint that fails costs a
  warning, never the exit code. Not in the release binaries yet.
- **`lakeleto diff <table>@<snapshot>`: a table against an earlier snapshot of itself.** An Iceberg
  or Delta table, on disk, in a store or behind a catalog, named at `@<id>` (an Iceberg snapshot id,
  a Delta version) or `@<RFC 3339 instant>` (the snapshot current then: an Iceberg table's
  `snapshot-log`, a Delta table's in-commit timestamps, refused without them). Both sides are
  compared by the table's metadata at the snapshot each names, the other at the newest: the schema
  the snapshot was written with, its rows, and each column's nulls, minimum and maximum where the
  metadata makes them exact — text, binary, Delta timestamp and float bounds, and an Iceberg
  snapshot with delete files, are left out with a note, so a difference found is one in the data. No
  row or data file is read; a snapshot whose files were since cleaned up still compares. Each side
  shows the snapshot and commit time it was compared at. `--key`, `--fast` and `--scan` are refused
  with a snapshot, and a snapshot address anywhere but `diff` is refused pointing at it (a store
  name read with `--format` skips the probe that tells, and is read whole). A name that exists whole
  is that name (`orders@2` the directory, or the store prefix with a table under it, `--format` or
  not); a store that refuses or fails the probe that tells is an error, not a read of another table.
  A Delta plan can stand at any version its log still holds, and says so when one was cleaned up or
  is not written yet. Checked: the log's statistics at a table's newest version equal an exact count
  over every row, for every statistic it gives.
- **Delta tables in object stores, and Delta checkpoints.** A Delta table at `s3://`, `gs://` or
  `az://` opens as one on disk does, read as the call's identity, with nothing copied to disk: its
  log and checkpoint through the store, its data files by ranged requests, only as far as a read
  goes. A bare prefix with a `_delta_log/` is detected as Delta, before Iceberg, as a directory
  is. On disk and in a store, the log is replayed from the newest checkpoint
  (`N.checkpoint.parquet`, or every part of a multi-part one) through the commits after it, so a
  table whose old commits log cleanup deleted reads correctly; before, it failed to open or read
  short. `_last_checkpoint` is a hint: in a store the log is listed from the version it names. A
  commit missing after the checkpoint is an error, never a short read. V2 checkpoints (named with
  a UUID, or keeping their files in `_sidecars/`) are not read: a table only one can rebuild is
  refused, naming it. A file's rows come from the log's statistics (`numRecords`) where the writer
  recorded them, so a count, and a window's skip past whole files, open no footer. `check`'s files
  gate and freshness now see a Delta table in a store. A log in a store that names a file on the
  host is refused.
- **`lakeleto check`: a gate for CI and pipelines.** Measures a table — its columns, its rows and
  each column's nulls (every row counted, by SQL), its data files and bytes, and when it last
  changed — and compares it with a baseline file a check with `--update` wrote. It fails (exit
  `3`) on a column removed, retyped or changed in nullability; rows dropping by more than
  `--max-row-drop` percent (10); a column's share of nulls rising by more than `--max-null-rise`
  points (5); the files or their bytes growing or shrinking by more than `--max-file-jump` (2×);
  or, with `--max-age`, a table that last changed longer ago than that, from an Iceberg table's
  current snapshot, a Delta table's latest commit or a file's modification time. A column added
  passes. A gate asked for that cannot be told exits `1`, never `0`. `--update` writes the
  baseline atomically when the check passes or there is none, never over a failing one, and never
  from a run whose files could not be listed (the rows are still counted, and a note says why); the
  baseline holds no value from the table and has a `version`. `-o table`, `json` (`version: 1`) or
  `junit` (new, `check`'s only: one test case a gate; `--out report.xml` picks it). Counts every
  row in the SQL engine (the release binaries have it), or a single Parquet file from its footer
  with `--fast` — the way a build without SQL counts one — where a column whose nulls the footer
  did not record is unknown. A database table (`sqlite://`, `postgres://`, `mysql://`) is counted
  in its own database, in its own quoting, with its password masked in the baseline and the
  report; MySQL is untested. The files gate and freshness reach tables in stores too: an Iceberg
  table's current snapshot, in a store or behind a catalog, read as the call's identity, and a
  single object's size and `Last-Modified`. Through `--remote-url` the server counts the rows (one
  aggregate row, which its result caps do not cut: a test counts 120,000 rows past them and
  matches the local count); the server's files are not seen, and `--contract` is refused.
- **`lakeleto check --contract`: every row against a data contract.** An ODCS v3 contract, or a
  Covenant one, judged by Covenant's Arrow validator (`covenant-data`) in process, over rows the
  SQL engine streams batch by batch. The `contract` gate fails when the violations pass the
  contract's `max_violations`; the report counts each rule's violations and gives the row each
  first broke at, never a value. A contract alone is a check. `--model` picks a model;
  `--allow-unenforced` checks a contract with rules the validator cannot enforce on the rest, and
  the gate is marked `partial` in every form. A table of no rows is still checked for the columns
  it lacks. Behind the new `contracts` feature (it brings `sql`), which the release set does not
  include yet.
- **`lakeleto check --unique-memory`: a `unique` rule's memory is bounded.** It holds every
  distinct value it has seen, so it gets a budget, 512 MiB unless given. Past it, the rest of the
  table is checked for every rule but uniqueness, and the contract gate is `unknown` (exit 1) and
  says from which data row, or a partial pass with `--allow-unenforced`. Duplicates found before
  the stop still fail it. The budget is Lakeleto's estimate from the values' lengths, set on the
  high side by measurement, until a Covenant release whose tracker counts it itself.
- **The Iceberg and Delta plans say when a table last changed.** An Iceberg plan carries the
  current snapshot's `timestamp-ms` (or the metadata's `last-updated-ms`), a Delta plan the latest
  time its log records (`commitInfo.timestamp`, an `add`'s `modificationTime`, a `remove`'s
  `deletionTimestamp`), and each Delta file its recorded `size`.
- **`lakeleto diff`: what changed between two tables.** Any two readable tables, across formats:
  columns added, removed, retyped or changed in nullability, and the shared ones moved; row
  counts; and each shared column's null count, minimum and maximum. Those read every row when the
  SQL engine can query both sides (a build with SQL, and neither side a database table); otherwise,
  or with `--scan N`, they are a sample of the first rows, reported as `sample` unless it read the
  whole table, and `--fast` takes them from two Parquet files' footers. With `--key <columns>` (needs SQL) it matches the rows by key and
  counts them added, removed, changed and unchanged, says which columns changed, and shows a few
  of each (`--sample N`). A key that repeats on either side, or an integer key against a float
  one, is refused; columns whose values are not of one kind are listed as not compared. `-o table`, `json` (`version: 1`) or `markdown`
  (new, for a pull request: everything a table supplies is inline code, so nothing in the data
  renders). `--fail-on <kinds>` exits `3` when a named kind is found, `0` otherwise. Refused through `--remote-url` for now.
- **Keep a query's answer as a new table.** `lakeleto create-table <name> --write-dir <dir>
  --sql …` (or `--sql-file`) writes the result, or a copy of one table, as
  `<dir>/<name>.parquet`, streamed to disk. On the server, `serve --write-dir <dir>` enables
  `POST /v1/tables` and `POST /v1/workspaces/{id}/runs/{run_id}/table`, and the web app gets a
  **Save as table…** button on a cached result, which opens the new table in a tab. It is the one
  way Lakeleto creates a table, and it only creates: a name that exists is refused (`409`, exit 1),
  never replaced; names are 1–3 path-safe parts confined to the write directory, which must be
  inside `--root`; a table appears whole or not at all; a result past the server's 1,000,000-row
  cap is refused, never shortened. Each table records its provenance (the SQL, the tables it
  read, the row count, the time, the version) in its Parquet footer under
  `lakeleto.provenance`. Off unless asked for: a server without `--write-dir` creates no
  tables, and the flag has no environment variable. (Workspaces, history and cached results are
  still kept in the workspace store, as before.) `create-table` needs the `parquet-out` feature, as
  the release binaries have.
- **A run says whether it is the whole answer.** A workspace run record carries `truncated`:
  whether it stopped at its row cap with more rows to give. Only a run known to be whole can be
  saved as a table. A run through the remote engine is never recorded as whole, and neither
  `create-table` nor `POST /v1/tables` writes a table from a remote result: the peer caps rows
  without saying so. A write directory on a file system without hard links is refused rather
  than published by a rename that could replace a file.
- **Protocol `1.1`:** the two write endpoints, `writes` on `GET /v1/engines` (present only when
  the server writes), and `truncated` on a run record. A `1.0` client is unaffected.
- **An export of a new table says which table, made when.** `GET /v1/export` of a table Lakeleto
  created adds a `lakeleto-provenance` header (`name`, `created_at_ms`, `rows`,
  `provenance_version`, `lakeleto_version`, as an RFC 8941 dictionary), whatever the view's sort,
  filter or columns. A dashboard or a report reading the export can show its source beside the
  numbers without parsing Parquet. **Protocol `1.2`.** No header for any other source, and an
  export never fails over provenance.
- **Another program can write the same provenance record.** The `lakeleto.provenance` record
  takes an optional `writer` (the program and its version) in place of `lakeleto_version`, which
  is now optional too; a record names one or the other. Lakeleto's own tables still carry
  `lakeleto_version` and no `writer`. A file another program stamped reads back like one Lakeleto
  wrote, and its export header carries `writer="…"`. Its `rows` counts the file the record is in.

### Changed
- **CI runs in this repository.** The `ci` workflow (`.github/workflows/ci.yml`) builds, lints and
  tests every change to main and every pull request: the default build, the release feature set
  with `flight`, and the database drivers without `sql`; the Flight SQL server under Python's ADBC
  driver (pinned, `ops/flight_adbc_requirements.txt`); and the committed `frontend/dist` against a
  fresh build. The release feature set is read from `release.yml`, so CI tests what ships.
- **The SQL engine registers a query's tables in catalog `lakeleto_tables`, schema `main`,**
  where it used DataFusion's defaults, `datafusion.public`. A table is still reached by its bare
  name. A qualified name, and an error that names a table in full, now read
  `lakeleto_tables.main.<name>`. Flight SQL lists the tables under these names, and neither is a
  name a configured catalog can take.
- **`api::serve` takes a ninth argument,** where the server's exports are sent as OpenLineage runs
  (`None` for nowhere), and `api::router_with_lineage` builds a router that sends them. A library
  caller of `serve` adds `None`.
- **`Engine::metadata` and `diff::diff_snapshots`.** A table described by its metadata at a
  snapshot, and a diff that takes one on either side; `diff::Side` gained `snapshot` and
  `committed_ms`, and `StatsMethod` gained `Metadata`. A JSON report's `stats.method` can now be
  `"metadata"`, so a script that switches on it needs that case. The report's `version` stays 1:
  fields and a value were added, none changed meaning.
- **`engine::delta`'s library surface.** `row_count` and `read_window` are gone: the engine reads a
  Delta plan's files itself, from disk or from a store, through `LocalReaderEngine`. `TablePlan`
  gained `log_files` (the log files it was read from), `version` (the version it stands at) and
  `in_commit_ms` (that version's in-commit timestamp), and `AddFile` gained `num_records` (the rows
  the log's statistics record) and `stats`.
- **The SQL engine's column statistics honour the grid's filters.** `Engine::stats` on the
  DataFusion engine used to fall back to an unfiltered profile; it now applies the filters (a
  `WHERE`) and profiles the matching rows, and reports `filtered_stats: true`.
- **A token the web app is opened with leaves the address bar on load.** `#token=` (a fragment,
  never sent to a server) is accepted beside `?token=`; either is kept in the tab's `sessionStorage`
  (so a reload still works) and sent only in the `Authorization` header, and the page sets
  `Referrer-Policy: no-referrer`.

### Fixed
- **A capped `EXPLAIN` describes its plan.** `serve`'s `POST /v1/query` and MCP's `query` cap
  their results, and the cap was planned as a limit above the `EXPLAIN`, which DataFusion refuses:
  `Explain must be root of the plan`. The cap now applies to a query's rows only; an `EXPLAIN`'s
  rows are bounded by its plan.
- **A Delta partition value written as an empty string reads as null.** The protocol says so for
  every type; a string partition column read it as `""`.

## [0.4.1] - 2026-11-04

### Fixed
- **A Parquet footer's missing null count is no longer read as 0.** A footer that did not record
  a column's nulls in every row group — a list column's, always — gave a footer profile 0 nulls.
  `profile --fast` now prints `?` for them, `diff --fast` leaves them not counted rather than
  comparing 0 with 0, and MCP's `describe` leaves them out. A profile on the wire says so with
  `null_count_known: false`; one without the field was counted, as before.
- **`lakeleto info` sizes a table directory by its files.** A Parquet dataset, an Iceberg table
  and a Delta table are directories, and `info` and `GET /v1/info` reported the directory's own
  entry — `4.0 KiB` on most filesystems, whatever the table held. They now report the sum of the
  files under it, metadata and logs included, as `du --apparent-size` does. Symlinks inside the
  table are not followed, so a server under `--root` sizes only the table's own files; a
  directory past a million entries, or one with anything unreadable, reports no size (`?`)
  rather than a partial one. With `--remote-url` nothing is sized locally: the path is the
  server's reference, and a local directory of the same name is not the table.
- **`lakeleto query` takes SQL that starts with a comment.** A query pasted from a `.sql` file
  often opens with `-- …`, and the command line refused it as an unknown option before any engine
  saw it; `create-table --sql` already took one. And the `database` engine's read-only guard
  (SQLite, Postgres, MySQL) read the comment as the statement's first word, so `/* … */ SELECT`
  was refused there as not a read. It now skips leading comments — only the forms all three
  dialects read as comments: `--` followed by a space, and `/* … */` to its first `*/`. MySQL's
  executable `/*! … */`, its `#` comments and an unterminated `/*` are still refused, so nothing
  a database would run is skipped.
- **`lakeleto open <file>` opens that file.** The command has always pointed the browser at
  `/?path=<file>`, but the web app never read the parameter, so it showed whatever the workspace
  restored, or the folder's first file on a fresh one. The linked file now opens as the active
  tab: its existing tab when one is open, a new one otherwise, beside the tabs the workspace
  restored. The parameter is used once and dropped from the address bar, so a reload doesn't
  reopen it, and the new tab is saved to the workspace like any other.
- **Windows paths show as `C:\…`, not `\\?\C:\…`.** The server canonicalizes a path to its
  extended-length form, and the path box already showed it plainly, but the Schema view's
  `source:` line, the Run across targets, the ⌘K palette, the launcher's connections and the
  sidebar and tab tooltips showed the raw form. Requests keep the canonical path.

## [0.4.0] - 2026-10-10

### Added
- **Compressed text: `t.csv.gz`, `t.ndjson.zst`, `t.tsv.bz2`, `t.json.xz`.** CSV, TSV and every
  JSON layout read as the format they hold, in the grid, `head`, `schema`, `profile` and SQL.
  Before, such a file was refused.
  - **gzip in every build**; zstd, bzip2 and xz with the new `compression` feature, which the
    release binaries, the image and the installers have. A build without a codec's decoder refuses
    the file up front, naming the feature.
  - **Decompressed as it is read**, so the first rows of a file in an object store arrive without a
    download. A JSON document's records member is read from the start each time: its offsets are
    the decompressed bytes'.
  - **`--max-decompressed`** (4 GiB unless set; env `LAKELETO_MAX_DECOMPRESSED`) stops a read that
    inflates past it with a `too large` error, 413 from `serve`: the guard against a small file
    that inflates without end.
  - A file whose bytes are not what its name says fails as such: `… is not valid gzip: …`.
  - The file browser lists compressed files, as the format they hold.
  - SQL reads a compressed file through the reader the grid uses, a pass at a time and under the
    same `--max-decompressed`: DataFusion's own decompression knows no limit.
- **Arrow IPC input: `.arrow`, `.feather`, `.ipc` files and `.arrows` streams.** What pyarrow,
  pandas, Polars and `-o arrow|arrows` write opens as a table; which framing a file has, its first
  bytes say.
  - **A file is read by its footer.** Its row count is exact, in `schema`, `info` and the grid's
    scrollbar, and a window reads only the record batches it covers: from an object store by
    ranged requests. What the footer says is kept per version of the file.
  - **A stream** is read front to back.
  - **Compressed buffers:** LZ4, pyarrow's Feather default, in every build, and zstd with
    `compression`. Feather v1 files are refused, with how to rewrite them.
  - SQL reads both framings through DataFusion. A file with no extension is recognised by its
    `ARROW1` magic.
- For the library: `Format::Arrow` is a new variant. `Source::require_uncompressed` is now
  `Source::require_decodable`, which refuses only a codec this build lacks. New are
  `Codec::decodable` and `source::{max_decompressed, set_max_decompressed,
  DEFAULT_MAX_DECOMPRESSED}`, and `cli::Cli` has a `max_decompressed` field.
- **Parquet and Arrow output for pipelines: `-o parquet`, `-o arrow`, `-o arrows` and `--out`.**
  `head`, `query` and `catalog ls` write their rows in a format the next program reads with its
  types: DuckDB, Polars, pandas, pyarrow or Spark.
  - **`arrow`** is the Arrow IPC file format (`.arrow`, Feather v2), and **`arrows`** the stream
    format, which a reader takes from a pipe:
    `lakeleto query … -o arrows | python -c '… pl.read_ipc_stream(sys.stdin.buffer)'`.
    **`parquet`** is Snappy-compressed. Lists, structs and maps stay nested, and `query` writes all
    three as the engine answers.
  - **`--out <file>`** writes to a file, and with no `-o` takes the format from its extension. The
    file appears only when the command succeeds: it is written under a temporary name beside the
    destination and renamed over it, so a failed run leaves no half-written file and keeps the one
    that was there. On Unix the temporary file is private, and the result keeps the permission
    bits of the file it replaces. `--out -` is stdout.
  - **Refused where they make no sense:** on a terminal, and on `schema`, `profile`, `info` and
    `engines`, which print descriptions rather than rows. Both are refused before anything is read.
  - **`-o parquet` needs the new `parquet-out` feature**, which the release binaries, the image and
    the installers have. Its writer is about 530 KB of the default build, against about 110 KB for
    the Arrow writers, which every build has.
  - For the library: `cli::Cli`'s `output` is now an `Option` (resolved by `Cli::output()`) beside
    a new `out` field, and `render::stream_rows` takes a `Send` writer, as Parquet's writer needs.
- **`lakeleto mcp`: an AI agent reads your tables (`--features mcp`).** An MCP client — Claude
  Code, Claude Desktop, Cursor — starts `lakeleto mcp` and speaks the Model Context Protocol on its
  stdin and stdout. Everything it can do is read.
  - **The tools.** `list` (a directory's tables, an object-store prefix, a database's tables, a
    catalog namespace); `describe` (columns and types, the row count, and for a Parquet file each
    column's null count, min and max from its footer, all without reading a row); `preview` (rows,
    from any offset, optionally only some columns); `profile` (column statistics from a bounded
    scan); `query` (one read-only SQL statement over the tables it names, with `sql` or a
    database driver); and `catalog_ls` (the configured Iceberg REST catalogs, with `catalog`).
    `tools/list` offers only the ones the build and flags can run.
  - **Bounded.** A call returns at most `--max-rows` rows (1,000) and `--max-bytes` of JSON
    (32 KiB), as arrays in column order rather than objects that repeat every name, and says
    `truncated` when it was cut. It is answered within `--timeout` seconds (30): the engines that
    can stop at the deadline do, and a call one doesn't stop is answered with an error when it
    passes.
  - **`--root`** confines it as it confines `serve`, and relative paths are taken from it.
  - **Refusals say what they are.** A refused call is a result with `isError` and a kind:
    `forbidden`, `not_found`, `query` (including a write the read-only guard refused), `deadline`,
    `invalid_arguments`, `unsupported`, …
  - **No new crate.** The protocol is a loop over `serde_json`: the `rmcp` SDK measured 0.9 MB
    larger in a release build. It speaks revisions 2024-11-05 to 2025-11-25, and a client of a
    later revision falls back to them. Calls run concurrently, up to 16 at once, a cancellation
    stops one, and a `ping` is answered during a long call.
  - The release binaries and the Docker image include it; the guide has configurations for Claude
    Code, Claude Desktop, Cursor and Docker.
- **`lakeleto::confine`**, the `--root` check, shared by `serve` and `mcp` so that they refuse the
  same paths with the same code.
- **A protocol version for the HTTP contract.** `lakeleto serve` speaks protocol `1.0`, and says
  so on every response, errors and refusals included, in an `X-Lakeleto-Protocol` header, and in
  the `protocol` field of `GET /v1/engines`. The major is the `/v1` in the path; a minor version
  only adds endpoints, fields and parameters. `lakeleto::protocol` holds the version and
  `compatible()`, which says whether a server's version is one this build speaks.
- **`/v1/engines` lists every engine.** Its new `engines` field has the capabilities of each engine
  the server reads with: the read engine, then the SQL and database engines when the build has
  them. `engine` stays, for clients that read only the read engine.
- **`lakeleto engines --remote-url …`** also prints what the server says it runs: its version, its
  protocol, and a row per engine.
- **`EngineRegistry`, which decides which engine answers what,** for the CLI and the API alike. A
  database table goes to the database engine, SQL to the SQL engine, a sorted or filtered grid
  window to the SQL engine when it reads the table's format, and every other read to the read
  engine. `EngineRegistry::local()` is this build's engines. `RemoteEngine::server()` returns what
  a server says about itself at `/v1/engines`.
- **Iceberg REST catalogs (`--features catalog`).** A table a catalog serves is named by
  reference, wherever a path goes: `lakeleto head catalog://prod/sales/orders`,
  `--table t=catalog://prod/sales/orders`, `?path=`, and the file browser.
  - **Configuration.** Catalogs are configured by name in `$LAKELETO_HOME/catalogs.toml`, with the
    keys the Iceberg REST clients use (`uri`, `warehouse`, `credential`, `token`,
    `oauth2-server-uri`, `scope`, `header.*`, `s3.*`, …), or entirely through
    `LAKELETO_CATALOG__<NAME>__<KEY>` variables, which win over the file.
  - **The protocol.** Lakeleto speaks the read side of it: `GET /v1/config` (with the warehouse,
    the route prefix and the namespace separator it answers), namespace and table listings
    (followed across pages, up to 10,000 entries), and `loadTable`.
  - **Logging in.** It logs in with a bearer token or OAuth2 client credentials, keeps the token in
    memory, and fetches a new one before it expires, or once when the catalog stops taking it.
  - **Reading.** A table is planned from the metadata `loadTable` hands over, so its metadata file
    is not fetched again.
  - **Credentials for the table's files.** They come from the catalog, which Lakeleto asks to vend
    them, matched to the table by the longest `storage-credentials` prefix. They are renewed
    through the catalog before they expire and never written to disk. Without vended
    credentials, the catalog's configured storage keys are used, then this machine's, unless the
    catalog sets `storage-fallback = "none"`. `lakeleto info` and `/v1/info` say which one a read
    used.
  - **Browsing.** `lakeleto catalog ls [catalog://…]` lists the configured catalogs, a catalog's
    namespaces, or a namespace's namespaces and tables, in every `-o` format, never printing a
    credential. `/v1/list?dir=catalog://…` lists the same for the file browser.
  - **Tables on the catalog's own disk.** A catalog that serves tables from its own disk, with
    `file://` metadata, is read from disk.
  - **What is refused.** A namespace, a table that does not exist and a misnamed catalog are each
    refused with what they are, and with the next step.
  - **Tested against Apache Polaris 1.8.0 and Lakekeeper 0.14.0**, each vending credentials for
    an S3 store. pyiceberg writes a table into each, and Lakeleto lists it, counts and queries it,
    and serves it to the grid, with the vended credentials alone.
- **A `Catalog` trait, for what a table's name refers to.** `Catalog::load_table` says what a name
  is, as a `TableHandle` (its location, format and codec), and `Catalog::list` says what lives
  under a name, in the shape the file browser shows. `PathCatalog` is its one implementation:
  Lakeleto's format detection and directory listing, moved behind the trait unchanged.
  `Source::detect_in`, `Source::resolve_in` and `list_dir` hand their work to it, and `serve`
  resolves and browses through it, so every path, object-store URI and database URI resolves as it
  did. Like detection, it lists an object-store prefix as the request's identity when the request
  carries one, and under `RemoteProbe::VendedOnly` it refuses to list one as the server. A catalog
  that serves tables by name plugs in as another implementation.

### Changed
- **`lakeleto engines` says what each backend is.**
  - The `duckdb` flag is shown as **inert**, not planned: it wires nothing, and nothing is planned
    for it.
  - The local engine is the **built-in reader**, in `lakeleto engines` and in `GET /v1/engines`
    alike. Its old label named three crates, which read as the formats it opens.
  - The object-store row lists every format it reads remotely: Parquet, CSV, TSV, JSON and Arrow.
- **The release binaries and the Docker image include the `remote` engine:** `--remote-url`, a
  client for another Lakeleto server, and `serve --workspace-remote`. The guide already said the
  release binaries had every engine, and they lacked this one. It adds no crate (`reqwest` is
  already in them for `catalog`) and 170 KB to a 45 MB binary.
- **The web grid scrolls through the whole table.** It showed a table's first 200 rows, sorted
  and filtered, and nothing past them. It now reads 200-row windows from `/v1/rows` as it
  scrolls, two at a time, draws only the rows in view over a scroll area sized to the table, and
  keeps 8,000 rows at most:
  - **Very tall tables.** A table taller than a browser can draw maps onto its scrollbar in
    proportion, and the wheel and the keys still move by rows.
  - **Unknown totals.** A CSV, TSV or JSON file's row count isn't known until its last window is
    read, so its scrollbar grows as you scroll and its footer says `≥ N`.
  - **Rows.** They are numbered, and a row's number opens it in Row detail.
  - **Failures.** A window that fails is asked for again after 3 seconds, then less often.
- **The CLI reads database tables.** `lakeleto head`, `schema`, `profile` and `info` read a
  `sqlite://`, `postgres://` or `mysql://` table with the database engine, and `lakeleto query`
  runs SQL over one on it, as `serve` already did. They used to hand it to the file reader or to
  DataFusion, neither of which reads a database. `--engine local` still runs no SQL.
- **`RemoteEngine` reports the server's capabilities.** The formats it reads, and whether it runs
  SQL and profiles, come from the server's `GET /v1/engines`, asked once and kept. It used to
  report `server-defined` formats and SQL whatever the server did. A server that doesn't answer
  within 5 seconds, or serves no `/v1/engines`, is reported as capabilities unknown, with no
  formats and no SQL, and asked again the next time.
- **`/v1/engines` offers `POST /v1/query` only when the server can run SQL:** on files with the
  `sql` engine, or on databases with a database engine. Without either, every query answered
  `501`.
- **`api::router` and `api::serve` take an `EngineRegistry`** in place of a read engine and
  optional SQL and database engines: `router(EngineRegistry::new(read).with_sql(sql), …)`.
- **A cancelled Iceberg read stops at its next batch.** It used to finish the data file it was in
  before checking the request's deadline and cancellation. From an object store each row group is
  a request, so a read nobody wanted any longer kept downloading the rest of the file.
- **An Iceberg table in an object store is read in place.** It used to be copied whole to a private
  temporary directory on its first read in a process: every object under the table's prefix,
  earlier snapshots and files no snapshot names included. Now:
  - the current snapshot's metadata, manifest list and manifests are fetched, a `GET` each, and
    nothing else the table has written;
  - data files are read by ranged requests, as Parquet objects are, so a page of the grid reads
    one footer and one row group;
  - the table's row count is the sum of what its manifests record for each file (a footer counts
    any file a manifest leaves out), so counting it opens no file. Local tables are counted the
    same way;
  - nothing is written to disk.

  On a 299 MiB table (8 data files of 500,000 rows, plus an old snapshot and an orphaned file) at
  31 MB/s with 20 ms per request, the first page of a fresh server took 12.8 s and 299 MiB of
  downloads, and now takes 0.7 s and 6 MiB; its schema and row count went from 12.7–12.8 s to
  0.4 s.
  The cost: every read now goes to the store, where the copy served reads after the first from
  disk. A later page takes 0.4–0.8 s rather than 0.05 s, and SQL over the table reads the current
  snapshot's data files on every query (7 s at 125 MB/s, where the copy took 0.7 s once it was
  made).

### Removed
- `objstore::materialize_prefix`, `objstore::materialize_prefix_with` and `iceberg::plan_object`,
  which made and read that copy.

### Fixed
- **`lakeleto info` prints what `-o` asks for.** It printed its `name : value` lines whatever
  `-o` said, so `info -o json` gave a script text it could not parse.
  - **`-o json`** is the object `GET /v1/info` returns: `path`, `format`, `engine`, `size_bytes`,
    `row_count`, `columns` and, for a catalog table, `credentials`. What is not known is `null`.
    The CLI and the API now build it from one type, so the two cannot drift apart.
  - **`-o ndjson`** is the same object on one line.
  - **`-o csv` and `-o tsv`** are a header and one row, with the same columns for every
    source, so the rows for many files line up under one header.
  - The default output is unchanged, and the binary formats are still refused.
- **Polars' Parquet reads without `sql`.** Polars compresses Parquet with zstd unless told
  otherwise, and every build without `sql` failed such a file's rows with "Disabled feature at
  compile time: zstd": the default build, whose Parquet reader decompressed Snappy only, and a
  build with `compression`, which read zstd text but not zstd Parquet. The release binaries, which
  have `sql`, read it all along.
  - **Snappy, gzip and LZ4 pages read in every build**, LZ4 in Hadoop's framing and the raw one,
    through the gzip and LZ4 decoders every build links for compressed text and Arrow files: no new
    crate, and about 48 KB.
  - **zstd and Brotli come with `compression`**, which the release binaries, the image and the
    installers have. `iceberg` reads zstd too, with the zstd it links for Avro manifests: Iceberg
    writes its data files zstd-compressed by default since 1.4. In the default build, zstd measured
    eight crates, over its crate budget, and Brotli 1.1 MB, over its size budget.
  - **A build without one refuses the file naming the feature**, where it used to fail in parquet's
    words, which name a feature of parquet's: "this Parquet file's pages are zstd-compressed, and
    this build decompresses Snappy, gzip and LZ4 only: zstd needs the `compression` feature
    (`cargo install lakeleto --features compression`), which the release binaries and the image
    have". It is an `unsupported format` error: 400 from `serve`, as before, and
    `unsupported_format` to an MCP client. `schema`, `info` and `profile --fast` read only the
    footer, and read such a file as before.
- **A timestamp in `UTC` prints in every build.** `timestamp[us, tz=UTC]` is what pandas, pyarrow
  and Polars write for tz-aware UTC data, and what the Parquet reader calls any column a file marks
  as adjusted to UTC, as DuckDB, Spark, Trino and Iceberg write them. The default build, which has
  no time zone database, printed such a column blank in `head`'s table, failed `-o csv`, `-o tsv`
  (after the header), `-o json` and `-o ndjson` with "only offset based timezones supported without
  chrono-tz feature", and profiled it with no min or max and one distinct value. Every build
  without `sql` failed the same way in the grid's `/v1/rows`, in its filters, and on an Iceberg
  equality delete keyed on a `timestamptz` column.
  - **A name of UTC prints as the offset `+00:00`:** `UTC`, `Etc/UTC`, `Z`, and the tz database's
    other names for its two zero-offset zones (`GMT`, `Zulu`, `Universal`, …). The values are UTC
    instants already, so every build prints them exactly as the release binaries do:
    `2024-01-02T03:04:05.123456Z`. `Z`, which no build could print, prints in all of them.
  - **Another named zone, such as `Europe/Paris`, needs the database.** The release binaries and
    the image have it, through DataFusion, and print the zone's own time as before. A build without
    it now refuses the column before writing anything, naming the zone and the builds that print it.
    The database measured 1.9 MB and four crates in the default build, over its size budget, and
    printing the instant in UTC instead would show a time the column does not hold.
  - Only text changes: `schema`, and `-o arrow`, `-o arrows` and `-o parquet`, keep the zone the
    file names.
  - For the library: `engine::profile_columns` returns a `Result`.

### Security
- **Catalog logins stay off the network and out of logs.** A catalog is reached over `https`, or
  over plain `http` only to this machine, and a login never follows a redirect. Tokens and
  vended credentials live in memory only, and are never printed in an error, a `Debug` value or
  `lakeleto catalog ls`. On Unix, Lakeleto warns when `catalogs.toml` holds a secret other users can
  read.
- **A table a catalog restricts is refused, not read in full.** Lakeleto refuses, before reading a
  file, a table whose catalog requires row filters or column masks it cannot apply
  (`read-restrictions`), server-side scan planning, or remote request signing.
- **`--root` refuses catalog references**, as it refuses object-store URIs, before anything reaches
  a catalog.
- **A table in an object store can no longer read a file on this machine.** When the table was
  copied to disk to be read, a manifest naming a local path or a `file://` URI was followed onto
  the local disk. Such a table is now refused with a 403, before the file is opened.

## [0.3.0] - 2026-10-03

### Added
- **A JSON document's records member unwraps to its rows.** `{"meta": {…}, "data": [{…}, …]}` —
  an API response, a GeoJSON `FeatureCollection` — used to be one row with a list column (or,
  pretty-printed, to fail outright). When a single top-level object has exactly one member holding
  a non-empty array of objects, its elements are the rows; `lakeleto schema` prints the member
  (`records: /data`) and `/v1/schema` returns it as `records_path`, so the unwrap is never silent.
  With no such member, or several, the object is still one row. The member is found once per file
  version, as the byte range of its array, and its records then stream like a top-level array's —
  sampled schema, widening on drift — so a grid window does not parse the document again.
  `.geojson` is now read as JSON.
- **`--json-path` / `?json_path=` choose the records explicitly**: a JSON Pointer
  (`/response/items`) or a top-level member name (`groups`), for documents detection cannot
  settle — two candidate arrays, records below the top level — and `""` to unwrap nothing. It
  travels to a `--remote-url` server, is accepted on every `/v1/*` read route and on workspace
  runs, and is refused on a source that is not JSON instead of being silently ignored.
- **The web app reads JSON at a records path.** A JSON tab's toolbar says where its rows come
  from — the member the reader detected (`Records: /data · auto`), a path set for the tab, or the
  whole document — and sets it as `--json-path` does: a JSON Pointer or a member name, **Whole
  document**, or **Auto** to detect again. The path is kept with the tab, applied to its SQL,
  saved with a saved query (`json_path`, like `flatten`) and restored when that query or a run
  from history is reopened, so SQL written against the records finds them again.
- **`--flatten[=levels]` / `?flatten=` read struct columns as one column per field**, named by its
  path — `user: {name, geo: {lat}}` becomes `user.name` and `user.geo.lat` — so nested data sorts,
  filters, profiles and exports like flat data, and SQL can name a field (`"user.name"`). `--flatten`
  is every level, a number that many. It works for any format with structs (JSON, nested Parquet,
  Iceberg, Delta): the local engine flattens as it reads, and the SQL engine through a view, so the
  file still streams and a sorted grid window still covers all of it. A field of a null struct is
  null in both — DataFusion's `get_field` alone would show a value stored beneath one. Lists, maps
  and empty structs stay whole, and two columns that would share a name are refused. The grid
  gains a **Flatten structs** toggle, kept with the tab and applied to its SQL.
- **SQL reads JSON.** `lakeleto query`, `POST /v1/query` and workspace runs accept `.json` /
  `.ndjson` / `.jsonl` / `.geojson` tables. They are read by the local JSON reader, not DataFusion's
  — which infers line by line and fails on pretty, wrapped or BOM-prefixed files — so every layout,
  `--json-path`, `--flatten` and schema widening apply in SQL as in the grid; a parity test reads
  each layout through both engines and gets the same schema and rows. A file is streamed into the
  query a batch at a time, one pass per query — read from disk, or for a file in an object store,
  requested afresh by each pass — so a query holds the batches in flight rather than the file:
  `LIMIT 10` stops reading once it has its rows, and a `count(*)` or `GROUP BY` over a large file
  runs in memory set by the query, not by the file. A value past the sampled rows that does not fit
  their column types widens the file's schema, and the query is planned again with it — unless it
  was already streaming rows to its caller; then it stops with an error, and the next run reads the
  value. Sorted and filtered JSON grid windows now go through SQL as well, so they cover the whole
  file rather than its first 200,000 rows; a sorted one counts what matches in the pass that sorts
  it, so it reads the file, or downloads the object, once.

### Changed
- **JSON and CSV in an object store stream.** An `s3://` / `gs://` / `az://` JSON, CSV or TSV file
  was fetched whole for every read — each grid window, schema and preview downloaded all of it. It
  is now read as its bytes arrive, as a local file is: a window requests the object and stops the
  transfer at its last row. A CSV read is one request: the rows its schema is inferred from are the
  first it decodes, so their bytes are kept as they arrive rather than downloaded again. A JSON
  records member is fetched by its byte range once located, and a JSON object's layout and schema
  are kept per version (its ETag) and per credential identity, so the next read goes straight to its
  rows. Every request asks for the version its read looked up, so an object replaced mid-read fails
  that read, with a message to run it again, rather than mixing two versions. A read that outlasts
  the store client's request timeout — a large object, or a streamed result its consumer reads
  slowly — asks again for what is left, of the same version. A connection that drops mid-read and
  cannot be resumed fails the read as the I/O error it is, rather than being taken for a malformed
  record. Over 2 million rows served by a local S3 stand-in, a grid window went from 0.7–0.9 s to
  0.2 s as a 255 MB NDJSON, and from 0.6 s to 0.03 s as a 256 MB CSV, with the server's peak memory
  down from about 510 MiB to 25–26 MiB for both.
- **A sorted grid window over a CSV is one pass over the file, tied or not.** With `sql`, a sorted
  window over a CSV or TSV file was counted by a query of its own — a pass over the whole file, and
  for an object in a store a download of all of it — before its parallel probe read the file again
  to sort it, and a tie that touched the window sent it to a third read on one partition, to break
  ties in the file's order. Now the scan numbers each row as it reads it, by partition and by place
  within one — DataFusion lays a file's partitions out in order, and the scan is kept to each
  partition's own ranges — so the parallel sort breaks ties by that number itself, and the TopK that
  keeps the best rows takes in every one that matches, so how many it took in is the count. Parquet
  keeps its probe and its count: its scan skips row groups by the threshold the TopK sets, which
  numbering its rows would cost it on every sort. Over the 256 MB CSV in a local S3 stand-in, every
  sorted window is now one download of the object, where an untied one was two and a tied one three.
  Against the version that already counted as it sorted, a tied window went from 1.3–1.6 s to 0.4 s
  and a window at row 1,000,000 from 9 s to 2.1 s; on a local file, a tied window from 1.4 s to
  0.3 s.
- **A sorted grid window deep into a CSV no longer holds every row before it.** With `sql`, a sorted
  window over a CSV or TSV kept the best `offset + limit` rows in every partition until its one pass
  was through, and every batch they came in, so the deeper the window the more memory: at row
  1,000,000 of the 256 MB benchmark CSV the server peaked at 705–781 MiB, and a window in the middle
  of a bigger file kept more. A window that reaches past 50,000 rows is now read in two passes. The
  first counts the rows that match and samples 65,536 of them by a hash of their place in the file,
  which bounds where the window falls; the second keeps only the rows between the bounds, about 2.3%
  of them, and cuts the window from those. Its rows and count are the one-pass read's, and should
  the bounds miss the window, about one time in a billion, it is read the one-pass way. At row
  1,000,000 of a local file the server now peaks at 82 MiB, and the window takes 0.57 s, from
  1.7–1.8 s. An object in a store is still downloaded once: the first pass writes the rows it reads
  to a temporary file, as a JSON file's does (below), for the second to read back, and the object is
  downloaded again only if that file can't be written. From a local S3 stand-in the window takes
  1.3–1.6 s, from 2.4 s, and peaks at 118–135 MiB, from 684–717 MiB, with 116–120 MiB on disk.
  A window whose filter keeps few rows can take longer than it did: with a filter that keeps an
  eighth of the rows, at row 100,000, 0.46–0.48 s from 0.34–0.36 s locally, at 75 MiB from
  118–119, and 0.56–0.62 s from 0.48–0.50 s over the stand-in.
- **A sorted grid window deep into Parquet or JSON no longer holds every row before it either.**
  With `sql`, a window that reaches past 50,000 rows into any table now takes the two passes a
  CSV's does. A Parquet file's rows are numbered as its parallel scan reads its row groups, and a
  filter still skips the row groups it rules out; a JSON file's, a flattened view's and a table's
  read into memory are numbered on one partition. Over the 2 million benchmark rows as a 98 MB
  Parquet file, at row 1,000,000, the server peaks at 142–168 MiB, from 1.1 GiB, and a window
  sorted by a key with ties takes 0.4–0.5 s, from 8.6–9.6 s, as a tie no longer sends it to a
  second read on one partition. A JSON file is still decoded, and downloaded from a store, once:
  its first pass writes the rows it reads to a temporary file, LZ4-compressed Arrow in the system's
  temporary directory, removed once the window is read, and the second pass reads them back. Should
  that file fail to be written, the second pass decodes the file again. As a 255 MB NDJSON file, at
  row 1,000,000, the server peaks at 52–55 MiB, from 349–352 MiB, and the window takes 3.0–3.2 s,
  from 7.4–7.9 s, with 86–88 MiB on disk; sorted by `id`, 2.9–3.2 s from 3.1–3.4 s, and with a
  filter that keeps an eighth of the rows, at row 100,000, 2.4–2.6 s from 2.5–2.7 s.
- **A JSON file's schema no longer depends on how far you scrolled.** Inference sampled 1,000
  values for `schema` but the whole window for a read, so a key first seen at row 1,200 was
  missing from `schema` yet present in a window past it, and a column could change type between
  windows; an unbounded read (SQL registration, `query`) sampled only 1,000 rows and failed on a
  later drift. Every read now uses the same first 20,000 values, remembered per file version
  (about 0.1 s on a 60 MiB file, paid once per version in `serve`), and a value past them that
  disagrees widens the file's schema instead of failing the read. Sampling streams, so the
  200,000-row sort/filter working set no longer holds its sample in memory as parsed values.
- **Every non-Parquet format is read through one registry.** CSV, TSV and JSON are
  `FormatReader`s in `src/format/`; the local engine has one arm for them where it had a CSV and a
  JSON branch in five places, and the format lists `GET /v1/engines` reports, SQL routing and
  extension detection are read off the registry. No behaviour change — the seam new formats plug
  into.
- **A compressed file is named, not misread.** `t.csv.gz` failed detection as an unknown
  extension, and with `--format csv` it was read as a table of compressed bytes. The last extension
  is now recognised as a codec (`gz`, `zst`, `bz2`, `xz`) over the format before it, and every
  read — local, SQL — refuses it with an error that says it is compressed. The file browser keeps
  hiding such files until they can be read.
- **JSON columns come in the order their keys first appear**, not alphabetically, nested fields
  included (`serde_json`'s `preserve_order`; `indexmap` was already in the tree).
- **Top-level JSON arrays stream.** An array used to be parsed whole and was refused above
  256 MiB; it is now fed element by element into the decoder, so it is bounded by the row window
  like NDJSON. An array cut off before its closing `]` is an error rather than a shorter table.

### Fixed
- **Nested columns work in the grid.** A struct cell showed `[object Object]` (and a list its
  elements comma-joined); sorting a struct column failed with "Sort not supported for data type
  Struct", and filtering any struct column failed because Arrow cannot cast a struct to text. Cells
  now show compact JSON (pretty-printed in the row drawer, and in copies, CSV downloads, the quick
  search and generated `WHERE`/`INSERT` too), nested columns get a wider default width, and
  sort/filter work on the same JSON text — structs and maps sorted by it, lists still sorted natively.
- **JSON files that failed to open now read.** A column whose values disagree in type
  (`{"v": 1}` then `{"v": "a"}`) failed on the first row that differed; it now reads as text.
  Pretty-printed objects and `jq` output failed in schema inference, which read lines rather than
  values; it now reads values. A UTF-8 byte-order mark failed the decoder; it is skipped. The
  reader lives in the new `src/format/json.rs`.
- **Sorting or filtering a JSON file in the grid works in `sql` builds.** `/v1/rows` sent every
  sorted or filtered window to the SQL engine whenever one was compiled in — the release binaries
  and the Docker image — and that engine cannot register JSON, so sorting or filtering *any*
  column of a `.json`/`.ndjson`/`.jsonl` file failed with "the `sql` engine cannot read json
  sources yet"; `/v1/export` of a filtered view failed the same way. A window now goes to the SQL
  engine only when its capabilities list the source's format, and the local reader's Arrow-kernel
  sort/filter answers the rest. The SQL engine's capabilities — and its `lakeleto engines` row —
  are now derived from the same predicate `register` refuses by, so the list the API routes on
  cannot drift from what the engine accepts.
- **Paging a sorted or filtered grid through SQL no longer repeats or skips rows.** DataFusion's
  parallel plan guarantees no order beyond the `ORDER BY`: a filtered window came back in
  whatever order its partitions finished, and a sorted one left rows with equal keys to timing —
  and even on one partition each page's `LIMIT` ordered them its own way. So the same window
  differed between runs, and the next page, a fresh query at a new offset, could overlap the last
  (14 of 100 rows, sorting a 5-million-row CSV by a three-value column). A filter-only window (and
  a filtered export) now runs on one partition, in the file's order. A sorted window is taken
  from the parallel plan with one row either side, and kept when no tie touches it — then it is
  the only right answer, so a sort by distinct values (an id, a timestamp) costs what it did.
  When a tie does touch it, it is read again with ties broken by position in the file: on 5
  million rows and 4 cores, ~1.2 s for a 146 MB CSV and ~0.5 s for Parquet, where the old,
  unstable answer took 0.3 s and 0.05 s.
- **The local engine orders tied sort keys as they were read.** Arrow's sort is unstable, so ties
  came out in an order of its own — the same on every request, but not the SQL engine's, so a
  lean build and a `sql` build showed a tied sort differently. Both now use file order.
- **A remote query's tables keep their read options.** `RemoteEngine::query` sent each table's
  name, path and format only, so a table read with `--json-path` reached the server without it.
  Tables now carry the same keys a single-source call sends (`json_path`, `flatten`).
- **CSV and TSV exports take nested columns.** Arrow's CSV writer refuses a list, struct or map
  column outright, so a view holding one — a JSON document read whole, a list of tags, a query
  that returns an array — failed to download as CSV or TSV with "Nested type List(…) is not
  supported in CSV", from `/v1/export` (the web app's **Download view**) and from
  `-o csv` / `-o tsv`. Each nested cell is now the compact JSON the grid shows for it, the form
  the web app's in-browser CSV already used, and a null is an empty cell; other columns are
  written as before.

## [0.2.0] - 2026-09-10

### Added
- **`--remote-url` forwards the path instead of resolving it, and a global `--format` was added.**
  Every read command used to call `Source::detect` *before* it picked an engine, and `detect` is
  local: it stats the path, walks directories and sniffs magic bytes. So a ref only the far side
  could interpret was resolved against your own filesystem, failed there, and never reached the
  network — `lakeleto head "some://server-ref" --remote-url https://server` died with
  `io error: No such file or directory`.

  The rule now is **a remote engine resolves its own sources** (`Source::unresolved`): when the
  read is going out over HTTP, the string is forwarded verbatim and the server decides what it
  names. Nothing in this crate knows what any particular ref means, which is the point — a plain
  path, a catalog name and a table id all travel the same way.

  `--format` (global) is the one thing a caller can still assert, on either engine; without it a
  remote request now sends **no `?format=` at all**, so the server infers the format the same way
  it would for its own paths. Guessing one would have been worse than sending nothing: `format`
  is an explicit *override* in this contract, so a client's guess becomes a server's instruction.
  The rule follows the selected engine rather than the mere presence of a URL, so
  `--engine local --remote-url …` still reads locally. `tests/cli_remote.rs` pins it.
- **The remote engine returns rows.** `RemoteEngine::preview` and `query`/`query_capped` were
  stubs that answered with an error string, so `--remote-url` got schema and profile but never
  data — from *any* server. They are implemented now, over a new Arrow-over-HTTP result codec,
  so `--remote-url <a lakeleto serve>` is a working read path rather than a wired-up seam.

  Scope, stated plainly: the peer is **any server that speaks this contract** — a self-hosted
  `lakeleto serve` (your workstation talking to a box that can see a lake your laptop cannot),
  or a hosted plane serving part of it. Partial service is normal and needs no configuration: a
  route a server does not answer comes back as a `404`/`501` carrying that server's own message,
  and `schema`/`profile` are separate endpoints from the row methods, so a server can answer one
  and not the other.

  The three row-returning endpoints (`GET /v1/preview`, `GET /v1/rows`, `POST /v1/query`) gained
  content negotiation: they answer **JSON by default**, and an uncompressed **Arrow IPC stream**
  when the request's `Accept` names the exact token `application/vnd.apache.arrow.stream`. Every
  other `Accept` — absent, `*/*`, `application/json`, anything unrecognised — is JSON, which is
  why the SPA needed no change; and there is no `406`, since the codec is always compiled and
  JSON is always a valid answer. The Arrow body carries rows only, so the counts the JSON bodies
  state inline travel as `X-Lakeleto-*` response headers (`Offset`, `Num-Rows`, `Matched-Rows`,
  `Total-Known`, `Scanned-Rows`, `Bounded`, `Capped`) rather than as Arrow schema metadata, which
  would have altered the schema a client decodes.

  Arrow rather than JSON because a JSON body is a *rendering*: an `Int64` past 2⁵³ rounds, a
  decimal or timestamp arrives as something the client has to guess at, and a zero-row window
  loses its columns entirely. The remote engine now gets back the same `RowBatch` the local
  reader produces, so everything above the `Engine` trait behaves identically no matter who read
  the bytes. Parquet was considered for the wire and deliberately kept where it is: it remains
  the at-rest result-cache codec (seekable, compressed, written once, windowed many times),
  while the wire wants a framed stream with no footer to seek back to. The stream is written
  uncompressed so any Arrow implementation can read it without a matching codec — the windows
  are already row-capped, so there is little to save.

  `arrow-ipc` is now a named dependency. It was already compiled in the default build (`parquet`
  pulls it in for its `arrow` feature), so this is a nameability change, not weight.

  Both ends of the codec are guarded rather than trusted. `to_arrow_ipc` refuses a `RowBatch`
  whose batches do not match its declared schema: `StreamWriter::write` performs no schema check
  of its own (unlike the Parquet writer next door, which does), so a divergent batch would be
  encoded *positionally* and answered with a `200` carrying silently mislabelled columns. The
  check compares `(name, data_type)` per field and ignores both metadata and nullability: neither
  changes how a byte is interpreted, and both legitimately differ between a DataFusion result's
  declared schema and the batches its plan emits — a `UNION ALL` mixing a `NOT NULL` source with
  a nullable one is the standard case, and comparing nullability rejected it.
  `from_arrow_ipc` refuses a **compressed** stream: writing uncompressed
  is a decision about what we send, and says nothing about what a peer frames — a compressed body
  declares its own decompressed length, and that declaration would size this client's allocation.
  `arrow-ipc` 58 has no reader-side switch for this, so the stream's framing is walked and each
  message's `BodyCompression` read before anything is decoded.

  `RemoteEngine` also bounds what it will buffer: a response over 256 MiB is refused, on the
  declared `Content-Length` where there is one and on the read itself where there is not. The
  body is still read before the status is acted on — deliberately, because the server's error
  message lives *in* that body — but it can no longer be unbounded. Every call now goes
  through that one path, so `schema` and `profile` surface the server's `{"error": …}` body the
  way the row calls always did — a wrong `--remote-token` reports what the server said about the
  token, not a bare `401`.

  Still deferred: `RemoteEngine::scan` (the grid's filter → sort → window over `GET /v1/rows`).
  The server already speaks the Arrow arm there; what is missing is the request half, which needs
  an exact inverse of the filter parser — separate risk, separate change. Until it lands, a
  remote engine has no grid windowing: `scan` answers `UnsupportedOperation` (a `501` through the
  API layer).

- **JSON is now a readable format.** `.json`, `.ndjson`, and `.jsonl` were advertised as openable
  but no engine read them, so every click was a guaranteed error. The engine now reads them via
  `arrow-json` (already in-tree for the NDJSON export, so no new dependency): newline-delimited
  JSON streams row by row, and a top-level `[...]` array is normalised to newline-delimited first,
  so both shapes read the same — for local files and, under `object-store`, for remote (`s3://`
  etc.) objects, mirroring how remote CSV is fetched-then-read. `/v1/engines` advertises `json` in
  the readable-format list. A bracketed array cannot be line-streamed, so it is buffered in full
  before the row window applies; to keep a single `preview?limit=50` from exhausting memory on a
  huge array, arrays over 256 MiB are rejected — with an error pointing at the newline-delimited
  form — before any allocation (checked against the file size locally, and the fetched length
  remotely). Newline-delimited JSON has no such limit: it streams, bounded by the row window.

- **Double-click installers for Windows and macOS.** Getting started used to mean
  download a zip, extract it, open a terminal in the right folder, and type a
  command — a sequence the README had to preface with *"double-clicking the file
  won't work"*. It now means downloading `lakeleto-<version>-x64.msi` or
  `Lakeleto-<version>.dmg` and double-clicking it.

  The `.msi` installs per-user, which is what keeps it free of a UAC elevation
  prompt: Lakeleto is a personal read-only viewer, not a service, so it has no
  business writing to Program Files. It adds a Start Menu entry, and puts the CLI
  on PATH so the terminal audience loses nothing. The `.dmg` is a universal
  build — one download, no asking people whether their Mac is Intel or Apple
  Silicon — presented as the usual drag-to-Applications window.

- **`lakeleto-desktop`, the launcher behind those entries** (`--features desktop`).
  It is what makes the icon work, and it exists because a GUI launch cannot assume
  any of the things `serve` gets from a terminal. It has no console window, opens
  the browser itself, and lives in the tray / menu bar, because a process with no
  console and no window is one the user otherwise cannot quit. Fatal errors go to
  `$LAKELETO_HOME/launcher.log`, since a windowless process reporting to a stderr
  nobody is attached to makes "I clicked it and nothing happened" unanswerable.

  It takes **a port the OS says is free**, never a well-known one. `8080` is among
  the most contended ports on a working machine — a spare Tomcat, a
  `python -m http.server`, a colleague's dev server — so a launcher that wants it
  is one that regularly cannot have it, and there is no terminal in which to
  report the bind failure. Binding to port 0 asks the kernel for a port nothing is
  using, which is by construction the least contended choice available. The
  consequence is that the URL differs between runs, so the running instance
  publishes its port to `$LAKELETO_HOME/desktop.port` and a second double-click
  finds it there and reopens the tab, rather than starting a rival server that
  would silently split the user's workspaces across two stores. The record is
  treated as evidence rather than truth — a killed launcher leaves a stale one —
  so the port is confirmed with a `GET /v1/engines` probe before it is reused.
  `lakeleto serve` is unchanged and still defaults to `8080`.

  Shipped as a separate binary, and off by default: it links a tray icon and an
  event loop, and the CLI's pitch is a lean static binary that also runs in a
  locked-down CI runner. Nothing here reaches a default build.

- **The Strata mark as icon art, generated rather than committed.** `src/icon.rs`
  writes PNG and multi-size ICO with no image dependency — PNG mandates zlib but
  permits *stored* (uncompressed) deflate, which costs a few KB per icon and saves
  a compression crate. `cargo run --features serve --example gen_icons` emits the
  Windows `.ico` and the macOS `.iconset` from the same geometry the tray icon
  draws, so the mark has one definition. The output is ~7 MB and is regenerated in
  CI rather than committed.

- **The tray menu can put the CLI on your PATH, and can tell you where it is.**
  Both installers ship `lakeleto` beside the launcher, but nothing in the
  installed experience said so — the Start Menu entry and the `.app` open a
  browser tab, and that was the whole story a user got.

  **Copy CLI path** (both platforms) puts the full path on the clipboard, via
  `pbcopy` / `clip` / `wl-copy` / `xclip` rather than a clipboard dependency.

  **Install command line tool…** is macOS-only, because the `.msi` already adds
  its install directory to the user's PATH and a menu item that answers "already
  installed" forever is worse than no menu item. A `.dmg` has no install step to
  run, and `Lakeleto.app/Contents/MacOS/` is on nobody's PATH, so this links the
  bundled binary into `/usr/local/bin` — chosen because it is in `/etc/paths` and
  therefore works in a new shell with no profile editing — falling back to
  `~/.local/bin` when that is root-owned, with the `export PATH` line the user
  then needs. It resolves the CLI as the running launcher's sibling, so moving or
  renaming the `.app` does not break it, and it replaces a stale symlink from an
  older location but **refuses to overwrite a real file**: that is almost
  certainly Homebrew's `lakeleto`, and clobbering someone's package manager is
  not a menu item's business. From a menu rather than on first launch, because
  symlinking into a shared bin directory unasked is not something a table viewer
  should do merely because it started.

- **`--workspace-home`.** The flag was documented in a code comment and did not exist,
  so two servers on one machine always shared `$LAKELETO_HOME` — including the tray
  launcher and a `serve` you started yourself. It is mutually exclusive with
  `--workspace-remote` rather than layered: the store is either over there or in a
  local directory, and silently picking one would put workspaces somewhere nobody asked.

- **Export as NDJSON and TSV** (`?fmt=ndjson` / `?fmt=tsv`), alongside CSV, JSON and
  Parquet. NDJSON is one object per line, which is what log and ETL pipelines consume;
  TSV pastes into a spreadsheet without the delimiter guessing that trips CSV up on any
  column containing a comma. `--output tsv` works on the CLI for the same reason.
  (Arrow IPC was considered and deliberately left out: it needs a new dependency and
  would pre-commit the result wire codec that the remote engine still has to choose.)

- **`GET /v1/info` reports a size for `s3://` / `gs://` / `az://` objects**, via one `HEAD`.
  It answered from the filesystem and returned nothing for a remote URI, which reads as
  "unknown" when the number is one cheap metadata request away. Still `None` when the URI
  is a prefix rather than an object, or the store will not say — a missing size is a
  cosmetic gap and failing the whole `info` call over it would not be. HTTP surface only:
  the CLI `lakeleto info` still sizes via the filesystem (the rest of the remote dataset
  story is queued as `remote-dataset-io`).

- **`GET /v1/engines` reports the limits it enforces** — export row and byte caps, the
  query cap and its default, the workspace-run cap, and how many databases a workspace
  may connect to at once (`null` = unlimited, which is what an EE build reports). A
  client that knows a bound can show it before someone hits it, rather than explaining a
  rejection afterwards. The database cap in particular used to be a literal in the
  frontend bundle, so changing an edition's terms meant rebuilding the frontend; the
  SPA now reads the server's number and keeps the old one only as a fallback for an
  older server. A test asserts the advertised query cap is the one actually applied.

- **Copy a row as a SQL `WHERE` clause or an `INSERT`**, next to the existing copy-as-JSON
  in the row-detail drawer. Looking at one row is usually the step before mentioning it
  somewhere else — in a ticket, a query, a fixture. String literals have their quotes
  doubled and nulls become `IS NULL` / `NULL` rather than the string "null". The drawer
  now says which form reached the clipboard, because three buttons that all silently
  succeed look exactly like three that silently fail.

- **A usage summary above the run history**: runs (and how many failed), rows read, total
  time, and the slowest successful run. Computed from the history already on screen — no
  new endpoint, no new state. A list of runs cannot answer "is this getting slower, and
  which one is the slow one", which is the question people open history to ask. Failures
  are excluded from "slowest" because a failed run's duration measures how long it took to
  give up.

- **Six more grid filter operators** — `does not contain`, `starts with`, `ends with`,
  `is one of a list`, `is null`, `is not null`. In the filter box: `!~`, `^`, `$`,
  `in:a,b,c`, `null`, `!null`, next to the `>` `<` `>=` `<=` `=` `!=` `~` already there.

  Two details worth knowing. The null tests read the column as it was read from disk,
  before any cast, because a cast can manufacture nulls and a null filter that counted
  those would be answering about the cast rather than the data. And a negative text
  filter is not the complement of the positive one over null cells: both `contains` and
  `does not contain` are false for a null, so filtering for "not X" never quietly
  surfaces rows whose value is unknown. A test pins that the two partition exactly the
  non-null rows, and another pins that the Arrow-kernel path and the generated-SQL path
  select **identical rows** for every operator — they are two implementations of the same
  vocabulary, and which one runs depends on how the binary was built. The text operators
  match `%` and `_` **literally** on every path: the SQL translations escape them (and MySQL
  gets its own `ESCAPE` character, because a backslash is itself special inside a MySQL
  string literal), so filtering a discount column for `50%` finds `50%`, not everything.

### Changed
- **The Strata mark is now in the UI**, in the workspace header and as the favicon,
  as inline SVG drawn from the same geometry as the tray and installer icons — so
  the brand is one shape everywhere rather than three that drift. The header's
  `· the Postman of lakehouse tables` subtitle is gone, and the browser tab now
  reads `Lakeleto` rather than `Lakeleto — the Postman of lakehouse tables`. The
  phrase stays in the README and the docs, where it is positioning; in the chrome
  of a tool you use daily it was a tagline occupying the space a logo should.
- The release workflow gained `installer-windows` and `installer-macos` jobs, both
  cosign-signed and checksummed like every other artifact. Authenticode signing and
  Apple notarization are wired but **credential-gated**: with the secrets unset the
  installers still build, and the job logs a warning rather than failing the
  release. Windows packaging pins **WiX 5** — 6 and 7 refuse to run until the Open
  Source Maintenance Fee EULA is accepted (`error WIX7015`).

- **Iceberg and Delta tables with modern deletes are refused, not answered wrongly.**
  Iceberg v3 replaces positional delete files with Puffin **deletion vectors**, and
  Delta has its own. Neither reader parses them, and both dropped them silently — so
  the deleted rows came back as live rows while the row count was still reported as
  exact. A table like that now refuses to open, with a message that names the
  mechanism and says how to get a readable table (compaction / `REORG … PURGE`).

  The refusal is scoped to the deletes, not to the version: a v3 Iceberg table using
  none of v3's unmodelled features reads exactly as before, and its `format-version`
  is now recorded rather than ignored. Delta additionally refuses **column mapping**
  (`delta.columnMapping.mode` = `name`/`id`), where the physical Parquet columns are
  named by id and every logical column would otherwise read as null. Any other
  reader feature a Delta `protocol` action declares is noted on stderr and read.

- **`serve --root` now confines Delta tables.** A Delta transaction log names its own
  data files, and the path may be absolute or contain `..` — so a table sitting
  legitimately inside the root could point at any file on the machine and have it
  read. `--root` is a per-format traversal whitelist rather than a general sandbox,
  and Delta had no entry in it. Iceberg and Parquet directories were already covered.

  Confining means replaying the log twice per request, and a Delta replay costs a
  read and a JSON parse per commit — so the planner now memoizes per table, keyed on
  the log's highest version, commit count, and mtime. The confinement pass and the
  reader's own share one replay.

- **`POST /v1/query` is bounded.** It ran the uncapped query path, so `SELECT *` over
  a large table materialized the whole result and serialized every row into one JSON
  body. It now accepts an optional `limit` (default 10,000, clamped to 100,000),
  pushes that bound into the plan, and returns `capped: true` when the result filled
  it, so a truncated answer cannot be mistaken for a complete one. `GET /v1/export`
  is still the way to pull a large result.

- **Delta tables are visible in the file browser.** `GET /v1/list` marked a directory
  as a table only when it looked like Iceberg, so a Delta table appeared as an
  ordinary folder even though clicking through to it read fine. It now checks
  `_delta_log/` first — the same order the reader uses, so the browser and the reader
  agree on a directory that has both.

### Fixed
- **`GET /v1/preview` and `GET /v1/profile` now bound a caller-supplied size.** `POST /v1/query`
  already clamped its `limit`, but `?limit=` on preview and `?scan=` on profile were taken
  verbatim, so `?limit=999999999` still materialised the whole table. Both now clamp a
  caller-supplied value to the same query cap; the operator-configured profile default (trusted)
  is left untouched when no value is passed.
- **A windowed CSV/TSV/JSON read no longer overflows on a large `offset`.** `GET /v1/rows`
  takes a caller-supplied `offset`, and the local reader computed `offset + limit` to size the
  scan — which panics in debug and wraps in release for an `offset` near `usize::MAX`. It now
  uses a saturating add, so an out-of-range offset yields an empty window instead of a crash.
- **A run no longer caches its result rows unless asked.** `POST /v1/workspaces/{id}/runs`
  unconditionally wrote the full result to the workspace store — and the store is a
  trait, so with `--workspace-remote` configured that sent the rows off the machine
  without anyone choosing it. Caching is now per-run (`"cache": true`), the record's
  `cached` flag reports what was actually written rather than what was hoped for, and
  the workbench carries a labelled *Save result rows* switch that says what turning it
  on does. History still records every run either way; what changes is whether the rows
  are kept, and a run whose rows were not kept re-runs when you click it.

- **`lakeleto engines` and `GET /v1/engines` stop under-reporting the binary.** Both
  claimed `parquet, csv` no matter which features were compiled in, and the engine
  list omitted delta, sqlite, postgres and mysql entirely. The format list is now
  derived from the build's own feature flags, and every backend has a row. The
  inert `duckdb` flag is shown as *planned* — ROADMAP Phase 5 said it would be, and
  it never was, so `--features duckdb` compiled and wired nothing without saying so.

## [0.1.4] - 2026-07-21

### Added
- **Bring your own database** — read-only connectors for **SQLite, Postgres, and
  MySQL** behind the same `Engine` trait (via sqlx). Address a table with a
  connection URI (`sqlite:///…?table=…`, `postgres://…`, `mysql://…`); a URI with
  no `?table=` browses the database's tables. Credentials can use `{{VAR}}`
  placeholders so they aren't stored in the workspace. NUMERIC/DECIMAL render as
  numbers and dates as text (via bigdecimal/chrono). New sidebar **＋ Add
  connection** form (SQLite / Postgres / MySQL / File) with editable properties.
- **Delta Lake tables** — a correct, self-contained reader that replays the
  `_delta_log` transaction log (add/remove, latest schema, partition columns from
  add-actions), so overwrites/deletes read the right snapshot instead of stale
  files. (JSON commit log; checkpoints not consulted.)
- **Iceberg on object storage** (`s3://` / `gs://` / `az://`) — an object-store
  Iceberg table is mirrored to a local temp dir and read with your own env
  credentials; a bare prefix with a `metadata/` child auto-detects as Iceberg.

### Fixed
- **SQL over Iceberg and over a Hive-partitioned Parquet directory** — the SQL
  engine now reads both (partition columns included) by materializing them through
  the local reader; previously Iceberg was unsupported in SQL and a partitioned
  directory dropped its partition columns.

## [0.1.3] - 2026-07-20

### Fixed
- **Windows: `serve`/`open` no longer panic on Ctrl-C.** The DataFusion engine
  owned a Tokio runtime that was dropped inside the serve runtime's async context
  at graceful shutdown ("Cannot drop a runtime in a context where blocking is not
  allowed"). The runtime is now a process-wide static, so nothing is dropped in an
  async context.

### Added
- **Theme toggle** in the header — cycles Auto → Light → Dark and persists (Auto
  follows the OS `prefers-color-scheme`).
- **New-tab launcher** — the `+` button opens a start page to open a data source
  (path/URI) or start a query on a saved connection.
- **Drag to reorder** — tabs and the sidebar sections can be dragged to reorder;
  sidebar order + collapse state persist.
- **Collapsible sidebar sections**, with **Files** first and clearly navigable.
- **Copy path** — the toolbar path is click-to-copy (and the Windows `\\?\`
  verbatim prefix is stripped for display/copy).
- **Version in the header** — `GET /v1/engines` now reports the running binary's
  version, shown under the title.
- **Modern scrollbars** — thin, always-visible rounded-pill scrollbars.

### Changed
- **Friendlier workspace import** — feeding a data file to "Import" (which loads a
  workspace bundle) now explains the mistake instead of a raw JSON parse error.

### Docs
- New usage guide (`docs/GUIDE.md`) with a variables (`{{...}}`) section, a
  step-by-step "Running it" walkthrough in the README, and a Docker Hub
  getting-started section.

## [0.1.2] - 2026-07-20

### Fixed
- **SQL/grid over `.tsv` files.** DataFusion's `register_csv` gates on a `.csv`
  extension and rejected `.tsv` (or `--format tsv` over any name) with
  "File path '….tsv' does not match the expected extension '.csv'". The reader
  is now told the file's real extension.
- **Grid "contains" filter on non-text columns.** A substring filter on a
  numeric/bool/temporal column errored ("There isn't a common type to coerce
  Float64 and Utf8 in LIKE expression"); the column is now cast to text so
  contains works on any type.
- **Grid overlapping the side panels.** With the Row-detail and History panels
  open, the wide data grid painted over them — the grid now owns its horizontal
  scroll and clips to its box.

## [0.1.1] - 2026-07-20

### Fixed
- **Windows: SQL tab / filtered grid no longer panic.** The SQL engine passed
  canonicalized paths (from `--root` or `fs::canonicalize`, which carry the
  Windows extended-length `\\?\` verbatim prefix) straight to DataFusion, whose
  `ListingTableUrl` can't round-trip that prefix — surfacing as
  `to_file_path() failed to produce an absolute Path`. The path is now normalized
  before registration, covering every DataFusion-backed operation
  (`POST /v1/query` and any `/v1/rows` scan with a filter/sort).

### Added
- **Windows x64 release binary.** Every release now ships a signed
  `lakeleto-x86_64-pc-windows-msvc.zip` (cosign + SHA256 + SLSA provenance),
  alongside the existing Linux (musl x86_64/aarch64) and macOS (Intel/Apple
  Silicon) artifacts. `cargo binstall lakeleto` resolves it automatically.
- **README `Install` section** covering binstall, Homebrew, Docker, and
  from-source across all platforms.

## [0.1.0] - 2026-07-20

First public release — the MVP scaffold for idea #25 "Lakeleto": instant, offline,
no-account inspection of columnar data, with the engine kept a commodity behind
one pluggable trait.

### Added
- **Pluggable `Engine` trait** (`src/engine/mod.rs`). Everything above the seam —
  CLI, `serve` endpoints, the SPA — binds only to `Box<dyn Engine>`, so every
  backend below it is swappable. The default build wires the lean, pure-Rust
  **`LocalReaderEngine`** (`arrow` + `parquet` + `csv`), which always compiles
  in seconds with no C++ toolchain, no async runtime, and no server.
- **Local reader for Parquet + CSV/TSV.** `.tsv` is read tab-delimited;
  `--format tsv` forces it for any name. A **directory** of `.parquet` files
  (a `foo.parquet/part-*` split or Hive-partitioned subdirs) reads as one table —
  columns unioned across files, sidecars ignored, Hive `key=value` dir names
  become columns.
- **CLI commands** (`schema` / `head` / `profile` / `info` / `engines` / `query`):
  - `schema` — columns, types, nullability (+ exact row count for Parquet, from
    the footer);
  - `head -n N` — first-N-rows preview;
  - `profile` — per-column null %, distinct, min/max, samples over a bounded
    scan; `--fast` reads Parquet footer statistics with no row scan (exact
    nulls/min/max over the whole file);
  - `info` — format, engine, size, rows, columns;
  - `engines` — which engines this binary was compiled with.
- **table / JSON / NDJSON / CSV output** (`-o`), pipe-friendly for scripting.
- **Optional DataFusion SQL engine** (`--features sql`). `lakeleto query "<SELECT>"
  --file …` runs read-only SQL over the same trait; a guard rejects anything that
  isn't `SELECT` / `WITH` / `EXPLAIN`. Heavy DataFusion build stays out of the
  default binary.
- **`lakeleto serve` / `lakeleto open` HTTP-JSON API + embedded SPA**
  (`--features serve`). Exposes every `Engine` op over HTTP and serves a
  build-step-free, virtualized data-grid SPA embedded in the binary via
  `rust-embed` (works air-gapped). Endpoints: `/healthz`, `/v1/engines`,
  `/v1/schema`, `/v1/info`, `/v1/preview`, `/v1/profile`, `/v1/rows` (grid window:
  filter → sort → page → project), `/v1/stats`, `/v1/export`, `/v1/list`, and
  `POST /v1/query` (needs `sql`). A `--root` boundary confines every path;
  `--token` (or `LAKELETO_TOKEN`) gates `/v1/*` behind a constant-time-compared
  bearer token. With `sql`, sort/filter scans push into DataFusion; without it,
  Arrow kernels sort/filter over a bounded working set (`scan_cap`, default 200k
  rows) and mark a partial view with a `bounded` flag.
- **Self-contained Iceberg reader** (`--features iceberg`). Reads Apache Iceberg
  tables on the existing arrow-58 stack — parses `metadata.json` + the Avro
  manifest-list/manifests to find the current snapshot's Parquet data files —
  with merge-on-read positional + equality deletes (sequence-number aware),
  compressed manifests, schema evolution (field-id match/cast/null-fill), and
  statistics/partition pruning. No dependency on `iceberg-datafusion`.
- **BYO-credential object-store reads** (`--features object-store`). Reads
  `s3://` (`s3a://`), `gs://` (`gcs://`), and `az://` (`azure://`/`abfs[s]://`/
  `adl://`) tables with the user's **own** environment credentials and zero
  hosted compute — bytes go bucket→machine, nothing is uploaded. Remote Parquet
  uses ranged requests (footer + touched row groups) to stay
  larger-than-memory; every `Engine` op works over a remote URI.
- **Paid Lakeleto Cloud engine seam** (`--features remote`). `RemoteEngine` speaks
  the same HTTP/JSON contract as `serve`, reserving the hosted-plane seam behind
  the trait; the hosted plane itself is future work.
- **`cargo binstall` support** — the release fetches the prebuilt `lakeleto`
  binary from the GitHub release instead of compiling.
- Release scaffolding: `LICENSE` (Apache-2.0), `NOTICE`, `CONTRIBUTING.md` (DCO),
  `SECURITY.md`, `CODE_OF_CONDUCT.md`, and this changelog.

[Unreleased]: https://github.com/lucheeseng827/lakeleto/compare/v0.7.4...HEAD
[0.7.4]: https://github.com/lucheeseng827/lakeleto/compare/v0.7.3...v0.7.4
[0.7.3]: https://github.com/lucheeseng827/lakeleto/compare/v0.7.2...v0.7.3
[0.7.2]: https://github.com/lucheeseng827/lakeleto/compare/v0.7.1...v0.7.2
[0.7.1]: https://github.com/lucheeseng827/lakeleto/compare/v0.7.0...v0.7.1
[0.7.0]: https://github.com/lucheeseng827/lakeleto/compare/v0.6.0...v0.7.0
[0.6.0]: https://github.com/lucheeseng827/lakeleto/compare/v0.5.1...v0.6.0
[0.5.1]: https://github.com/lucheeseng827/lakeleto/compare/v0.5.0...v0.5.1
[0.5.0]: https://github.com/lucheeseng827/lakeleto/compare/v0.4.1...v0.5.0
[0.4.1]: https://github.com/lucheeseng827/lakeleto/compare/v0.4.0...v0.4.1
[0.4.0]: https://github.com/lucheeseng827/lakeleto/releases/tag/v0.4.0
[0.3.0]: https://github.com/lucheeseng827/lakeleto/releases/tag/v0.3.0
[0.2.0]: https://github.com/lucheeseng827/lakeleto/releases/tag/v0.2.0
[0.1.0]: https://github.com/lucheeseng827/lakeleto/releases/tag/v0.1.0
