"""Writes tests/data/ducklake_lake: a DuckLake catalog in SQLite, with DuckDB's answers about it.

    pip install duckdb==2.0.1
    python tests/data/ducklake_lake.py tests/data/ducklake_lake

The lake's data path is written relative (`data/`), so nothing of the machine that wrote it is in
the catalog; a reader sets `data-path` to where `data/` is. Its tables:

- main.kinds_inlined and main.kinds_flushed hold the same seven rows, one column of each type
  Lakeleto maps: the first as rows the catalog keeps in its database, the second flushed to
  Parquet by DuckDB. Read alike, they show the text the catalog keeps reads as DuckDB's values.
- main.orders has a history: 100 rows written to Parquet, 30 of them deleted through a delete
  file and 2 more kept as deleted in the catalog, rows inlined under two schema versions, a column
  renamed (`name` to `label`), one added with a default (`qty DEFAULT 7`, which files written
  before it read as 7), one added and dropped, and 100 rows more in a second Parquet file.
- main.empty has columns and no rows; main.parts is partitioned by `region`; main.merged's two
  files were merged into one holding rows of two snapshots (`partial_max`).
- main.rewritten's file was rewritten without its deleted rows, so the row ids its rows carry
  (`_ducklake_internal_row_id`, 10-19) are not their places in it (0-9); a row of it is then
  deleted in the catalog, which records the row's place in the file.
- main.defaults has no deleted rows, so a filtered read of it takes the reader's unfiltered-file
  path: its first 30 rows were written before `qty INTEGER DEFAULT 7` was added.
- sales.regions is in a second schema; sales.gone was created and dropped.

expected.json holds what DuckDB answers: each snapshot's row count of main.orders, its rows now,
and the snapshots the other checks name.
"""

import json
import os
import shutil
import sys

import duckdb

out = os.path.abspath(sys.argv[1])
# `--postgres "dbname=… host=… user=… password=…"` keeps the catalog in that (empty) database
# instead, for tests/ducklake.rs's Postgres run; the data and expected.json are still written to
# `out`.
postgres = sys.argv[3] if len(sys.argv) > 3 and sys.argv[2] == "--postgres" else None
shutil.rmtree(out, ignore_errors=True)
os.makedirs(out)
os.chdir(out)

c = duckdb.connect()
c.execute("INSTALL ducklake")
c.execute("LOAD ducklake")
c.execute("SET TimeZone = 'UTC'")
if postgres:
    c.execute("INSTALL postgres")
    c.execute(f"ATTACH 'ducklake:postgres:{postgres}' AS lake (DATA_PATH 'data/')")
else:
    c.execute("ATTACH 'ducklake:sqlite:metadata.sqlite' AS lake (DATA_PATH 'data/')")
c.execute("USE lake")


def snapshot():
    return c.execute("SELECT max(snapshot_id) FROM ducklake_snapshots('lake')").fetchone()[0]


# One column of each type Lakeleto maps, in two tables: one inlined, one flushed.
KINDS = """(b BOOLEAN, i8 TINYINT, i16 SMALLINT, i32 INTEGER, i64 BIGINT, u8 UTINYINT,
    u16 USMALLINT, u32 UINTEGER, u64 UBIGINT, f32 FLOAT, f64 DOUBLE, dec DECIMAL(10,2),
    s VARCHAR, j JSON, bl BLOB, d DATE, t TIME, ts TIMESTAMP, tstz TIMESTAMPTZ,
    ts_ms TIMESTAMP_MS, ts_ns TIMESTAMP_NS, ts_s TIMESTAMP_S, u UUID)"""
ROWS = """
    (true, -8, -16, -32, -64, 8, 16, 32, 64, 1.5, 2.25, 12.34, 'héllo, "world"', '{"a": 1}',
     '\\xAA\\xBB'::BLOB, DATE '2024-01-02', TIME '03:04:05.123456',
     TIMESTAMP '2024-01-02 03:04:05.123456', TIMESTAMPTZ '2024-01-02 03:04:05.123456+00',
     TIMESTAMP_MS '2024-01-02 03:04:05.123', TIMESTAMP_NS '2024-01-02 03:04:05.123456789',
     TIMESTAMP_S '2024-01-02 03:04:05', UUID 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'),
    (NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL,
     NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL),
    (false, 127, 32767, 2147483647, 9223372036854775807, 255, 65535, 4294967295,
     18446744073709551615, -0.25, 1e300, -99999999.99, '', '[]', ''::BLOB, DATE '1970-01-01',
     TIME '00:00:00', TIMESTAMP '1970-01-01 00:00:00', TIMESTAMPTZ '1969-12-31 23:59:59+00',
     TIMESTAMP_MS '1970-01-01 00:00:00', TIMESTAMP_NS '1970-01-01 00:00:00',
     TIMESTAMP_S '1970-01-01 00:00:00', UUID '00000000-0000-0000-0000-000000000000')"""
# Floats no decimal writes exactly, and infinity and NaN, as the catalog writes them as text.
FLOATS = """
    (0.1::FLOAT, 0.1::DOUBLE + 0.2::DOUBLE), (1::FLOAT / 3, 1::DOUBLE / 3),
    ('nan'::FLOAT, 'inf'::DOUBLE), ('-inf'::FLOAT, '-nan'::DOUBLE)"""
for table in ["kinds_inlined", "kinds_flushed"]:
    c.execute(f"CREATE TABLE {table} {KINDS}")
    c.execute(f"INSERT INTO {table} VALUES {ROWS}")
    c.execute(f"INSERT INTO {table} (f32, f64) VALUES {FLOATS}")
c.execute("CALL ducklake_flush_inlined_data('lake', table_name => 'kinds_flushed')")

# A table with a history.
history = []
c.execute("CREATE TABLE orders (id BIGINT, name VARCHAR, amount DECIMAL(10,2))")
c.execute(
    "INSERT INTO orders SELECT i, 'n' || i, i * 1.25 FROM range(1, 101) r(i)"
)  # Parquet
c.execute("DELETE FROM orders WHERE id BETWEEN 31 AND 60")  # a delete file
c.execute("DELETE FROM orders WHERE id IN (5, 7)")  # deletes kept in the catalog
c.execute("INSERT INTO orders VALUES (101, 'a', 1.01), (102, NULL, 1.02), (103, 'c', NULL)")
c.execute("ALTER TABLE orders RENAME COLUMN name TO label")
c.execute("INSERT INTO orders VALUES (104, 'd', 1.04), (105, 'e', 1.05)")
c.execute("ALTER TABLE orders ADD COLUMN qty INTEGER DEFAULT 7")
c.execute("ALTER TABLE orders ADD COLUMN tmp VARCHAR")
c.execute("ALTER TABLE orders DROP COLUMN tmp")
c.execute(
    "INSERT INTO orders SELECT i, 'm' || i, i * 0.5, i FROM range(201, 301) r(i)"
)  # Parquet, with qty
c.execute("DELETE FROM orders WHERE id = 104")  # an inlined row ends
for (s,) in c.execute(
    "SELECT snapshot_id FROM ducklake_snapshots('lake') ORDER BY snapshot_id"
).fetchall():
    try:
        n = c.execute(f"SELECT count(*), coalesce(sum(id), 0) FROM orders AT (VERSION => {s})").fetchone()
        history.append([s, n[0], int(n[1])])
    except duckdb.Error:
        pass  # orders did not exist yet
rows = c.execute(
    "SELECT id, label, CAST(amount AS VARCHAR), qty FROM orders ORDER BY id"
).fetchall()

c.execute("CREATE TABLE empty (a INTEGER, b VARCHAR)")

c.execute("CREATE TABLE parts (k INTEGER, region VARCHAR)")
c.execute("ALTER TABLE parts SET PARTITIONED BY (region)")
c.execute(
    "INSERT INTO parts SELECT i, CASE WHEN i % 2 = 0 THEN 'eu' ELSE 'us' END FROM range(40) r(i)"
)

c.execute("CREATE TABLE merged (i INTEGER)")
c.execute("INSERT INTO merged SELECT i FROM range(0, 50) r(i)")
merged_before = snapshot()
c.execute("INSERT INTO merged SELECT i FROM range(50, 100) r(i)")
c.execute("CALL ducklake_merge_adjacent_files('lake', 'merged')")
c.execute("CALL ducklake_cleanup_old_files('lake', cleanup_all => true)")

# Rows written to files whatever their number, for the tables below.
def no_inlining(table):
    c.execute(f"CALL ducklake_set_option('lake', 'data_inlining_row_limit', 0, table_name => '{table}')")


c.execute("CREATE TABLE rewritten (i INTEGER)")
no_inlining("rewritten")
c.execute("INSERT INTO rewritten SELECT i FROM range(100, 120) r(i)")
c.execute("DELETE FROM rewritten WHERE i < 110")  # a delete file
c.execute("CALL ducklake_rewrite_data_files('lake', 'rewritten', delete_threshold => 0)")
c.execute("CALL ducklake_set_option('lake', 'data_inlining_row_limit', 10, table_name => 'rewritten')")
c.execute("DELETE FROM rewritten WHERE i = 115")  # kept in the catalog, by place in the file
rewritten = [r[0] for r in c.execute("SELECT i FROM rewritten ORDER BY i").fetchall()]

c.execute("CREATE TABLE defaults (id INTEGER)")
no_inlining("defaults")
c.execute("INSERT INTO defaults SELECT i FROM range(0, 30) r(i)")
c.execute("ALTER TABLE defaults ADD COLUMN qty INTEGER DEFAULT 7")
c.execute("INSERT INTO defaults SELECT i, i % 10 FROM range(30, 60) r(i)")
defaults_qty_7 = c.execute("SELECT count(*) FROM defaults WHERE qty = 7").fetchone()[0]

c.execute("CREATE SCHEMA sales")
c.execute("CREATE TABLE sales.regions (code VARCHAR, name VARCHAR)")
c.execute("INSERT INTO sales.regions VALUES ('eu', 'Europe'), ('us', 'United States')")
c.execute("CREATE TABLE sales.gone (x INTEGER)")
c.execute("DROP TABLE sales.gone")

expected = {
    "orders": {"history": history, "rows": [list(r) for r in rows]},
    "parts": {
        "count": c.execute("SELECT count(*) FROM parts").fetchone()[0],
        "sum": int(c.execute("SELECT sum(k) FROM parts").fetchone()[0]),
    },
    "merged": {
        "before": merged_before,
        "count": c.execute("SELECT count(*) FROM merged").fetchone()[0],
    },
    "rewritten": rewritten,
    "defaults": {"qty_7": defaults_qty_7},
    "snapshot": snapshot(),
}
c.execute("USE memory")
c.execute("DETACH lake")
c.close()
with open("expected.json", "w") as f:
    json.dump(expected, f, indent=1)
    f.write("\n")
