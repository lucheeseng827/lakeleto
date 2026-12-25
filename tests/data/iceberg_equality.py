"""Writes tests/data/iceberg_equality: Iceberg tables with equality deletes, by Iceberg's own writers.

    pip install fastavro==1.14.0 pyarrow==27.0.0
    python tests/data/iceberg_equality.py <written> tests/data/iceberg_equality

`<written>` is a folder of tables that a program using Iceberg's Java library wrote to `/warehouse`,
and beside each `<name>.rows.json`, its live rows as the library's own reader reads them: a list of
objects, a column's value by its name. The tables are ones whose data files leave out a column of
theirs, and one whose column changed its type:

- zones: files without the column the table is partitioned by, as a migrated Hive table has, so
  each file's `region` is its partition's; and deletes that compare it.
- readings: the same of an `int`, a `float` and a `timestamptz` the table is partitioned by.
- keys (format version 3): files written before a column with an `initial-default` was added.
- promoted: files written before an `int` column became a `long`, and deletes on it.

Only the current metadata and what it reads are kept, and each path in them is made relative (`.`
for `/warehouse/<name>`), which a reader resolves from where the table is.
"""

import json
import os
import shutil
import sys

import fastavro
import pyarrow.compute as pc
import pyarrow.parquet as pq

written, out = (os.path.abspath(p) for p in sys.argv[1:3])


def moved(value, old):
    """`value` with each string and byte string of it that holds the path `old` made relative."""
    if isinstance(value, str):
        return value.replace(old, ".")
    if isinstance(value, bytes):
        return value.replace(old.encode(), b".")
    if isinstance(value, dict):
        return {key: moved(v, old) for key, v in value.items()}
    if isinstance(value, list):
        return [moved(v, old) for v in value]
    return value


def avro(name, path, old, each=lambda record: record):
    """Copies an Avro file of `name`'s metadata, its paths made relative and each of its records as
    `each` returns it; returns them."""
    with open(os.path.join(written, name, path), "rb") as f:
        reader = fastavro.reader(f)
        kept = {k: v for k, v in reader.metadata.items() if not k.startswith("avro.")}
        schema, records = reader.writer_schema, [each(moved(r, old)) for r in reader]
    with open(os.path.join(out, name, path), "wb") as f:
        fastavro.writer(f, schema, records, codec="deflate", metadata=moved(kept, old),
                        sync_marker=b"row-by-row-table")
    return records


def parquet(name, entry, old):
    """Copies a manifest entry's file. One of positional deletes names data files in its rows, so it
    is written again, and the entry given its size."""
    file = entry["data_file"]
    source, target = (os.path.join(d, name, file["file_path"]) for d in (written, out))
    os.makedirs(os.path.dirname(target), exist_ok=True)
    if file["content"] == 1:
        rows = pq.read_table(source, partitioning=None)
        at = rows.schema.get_field_index("file_path")
        paths = pc.replace_substring(rows["file_path"], old, ".")
        pq.write_table(rows.set_column(at, rows.schema.field(at), paths), target)
        file["file_size_in_bytes"] = os.path.getsize(target)
    else:
        shutil.copy(source, target)
    return entry


shutil.rmtree(out, ignore_errors=True)
for name in ("zones", "readings", "keys", "promoted"):
    old = f"/warehouse/{name}"
    os.makedirs(os.path.join(out, name, "metadata"))
    with open(os.path.join(written, name, "metadata", "version-hint.text")) as f:
        current = f"metadata/v{f.read().strip()}.metadata.json"
    with open(os.path.join(written, name, current)) as f:
        meta = json.load(f)
    now = next(s for s in meta["snapshots"] if s["snapshot-id"] == meta["current-snapshot-id"])
    files = 0
    for manifest in avro(name, now["manifest-list"].removeprefix(old + "/"), old):
        files += len(avro(name, manifest["manifest_path"], old, lambda e: parquet(name, e, old)))
    meta = moved(meta, old) | {"snapshots": [moved(now, old)], "snapshot-log": [], "metadata-log": []}
    with open(os.path.join(out, name, "metadata", "v1.metadata.json"), "w") as f:
        json.dump(meta, f, indent=1)
    with open(os.path.join(out, name, "metadata", "version-hint.text"), "w") as f:
        f.write("1")
    shutil.copy(os.path.join(written, f"{name}.rows.json"), os.path.join(out, f"{name}.rows.json"))
    print(name, files, "files")
