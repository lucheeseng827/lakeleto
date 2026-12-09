"""Write the Avro files under tests/data/avro/ with fastavro, a writer other than the one Lakeleto
reads with, so the tests read files as Spark, Kafka Connect and pandas users have them. fastavro
1.14.0 needs Python 3.11 or newer; below 3.14 it takes zstd from the backport, from 3.14 on from
the standard library, hence the marker.

    python3 -m venv /tmp/avro-venv
    /tmp/avro-venv/bin/pip install fastavro==1.14.0 cramjam==2.15.0 \
        "backports.zstd==1.8.1; python_version < '3.14'"
    /tmp/avro-venv/bin/python tests/data/avro.py

`types.avro` holds one row per kind of value the tests check, logical types and unions among them.
`cities.<codec>.avro` is the same 300 rows in each codec Avro defines, a block every few rows, so a
window reads from the middle of a file. The bytes are fixed: the sync marker is given and nothing
depends on the clock, so writing them again changes nothing.
"""
import datetime
import decimal
import os
import uuid

import fastavro

HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, "avro")
SYNC = bytes(range(16))

TYPES = {
    "type": "record",
    "name": "Kinds",
    "namespace": "lakeleto.tests",
    "fields": [
        {"name": "id", "type": "long"},
        {"name": "name", "type": "string"},
        {"name": "score", "type": ["null", "double"]},
        {"name": "active", "type": "boolean"},
        {"name": "small", "type": "int"},
        {"name": "ratio", "type": "float"},
        {"name": "amount", "type": {"type": "bytes", "logicalType": "decimal",
                                    "precision": 10, "scale": 2}},
        {"name": "price", "type": {"type": "fixed", "name": "Money", "size": 8,
                                   "logicalType": "decimal", "precision": 12, "scale": 3}},
        {"name": "uid", "type": {"type": "string", "logicalType": "uuid"}},
        {"name": "day", "type": {"type": "int", "logicalType": "date"}},
        {"name": "at_ms", "type": {"type": "long", "logicalType": "timestamp-millis"}},
        {"name": "at_us", "type": {"type": "long", "logicalType": "timestamp-micros"}},
        {"name": "local_ms", "type": {"type": "long", "logicalType": "local-timestamp-millis"}},
        {"name": "local_us", "type": {"type": "long", "logicalType": "local-timestamp-micros"}},
        {"name": "clock", "type": {"type": "int", "logicalType": "time-millis"}},
        {"name": "color", "type": {"type": "enum", "name": "Color",
                                   "symbols": ["RED", "GREEN", "BLUE"]}},
        {"name": "tags", "type": {"type": "array", "items": "string"}},
        {"name": "attrs", "type": {"type": "map", "values": "long"}},
        {"name": "point", "type": {"type": "record", "name": "Point",
                                   "fields": [{"name": "x", "type": "double"},
                                              {"name": "y", "type": "double"}]}},
        {"name": "choice", "type": ["null", "long", "string"]},
        {"name": "raw", "type": {"type": "fixed", "name": "Four", "size": 4}},
        {"name": "blob", "type": "bytes"},
    ],
}

UTC = datetime.timezone.utc


def kinds(i):
    return {
        "id": i,
        "name": ["Ada", "Grace", "Edsger", "Barbara", "Ken"][i],
        "score": None if i == 2 else 10.5 * i,
        "active": i % 2 == 0,
        "small": -i,
        "ratio": 0.25 * i,
        "amount": decimal.Decimal("12345.67") * (-1 if i == 3 else 1) + i,
        "price": decimal.Decimal("-1.500") + i,
        "uid": uuid.UUID(int=0x1234_5678_9ABC_DEF0_1234_5678_9ABC_DEF0 + i),
        "day": datetime.date(2026, 1, 1) + datetime.timedelta(days=i),
        "at_ms": datetime.datetime(2026, 3, 4, 5, 6, 7, 8000 * (i + 1), tzinfo=UTC),
        "at_us": datetime.datetime(2026, 3, 4, 5, 6, 7, 123 + i, tzinfo=UTC),
        "local_ms": datetime.datetime(2026, 7, 1, 12, 0, 0, 1000 * i),
        "local_us": datetime.datetime(2026, 7, 1, 12, 0, 0, i),
        "clock": datetime.time(13, 14, 15, 16000 * i),
        "color": ["RED", "GREEN", "BLUE"][i % 3],
        "tags": [f"t{j}" for j in range(i)],
        "attrs": {f"k{j}": j * 10 for j in range(i % 3)},
        "point": {"x": float(i), "y": -float(i)},
        "choice": [None, 7, "seven"][i % 3],
        "raw": bytes([i, i + 1, i + 2, i + 3]),
        "blob": b"\x00\xff" * i,
    }


CITIES = {
    "type": "record",
    "name": "City",
    "fields": [
        {"name": "id", "type": "long"},
        {"name": "city", "type": "string"},
        {"name": "population", "type": ["null", "long"]},
    ],
}

NAMES = ["Lisbon", "Paris", "Kyoto", "Lagos", "Quito", "Oslo", "Hanoi", "Accra", "Lima", "Perth"]


def cities():
    for i in range(300):
        yield {
            "id": i,
            "city": NAMES[i % len(NAMES)],
            "population": None if i % 7 == 0 else 1000 * i,
        }


def write(name, schema, records, codec="null", sync_interval=16000):
    path = os.path.join(OUT, name)
    with open(path, "wb") as f:
        fastavro.writer(f, fastavro.parse_schema(schema), records, codec=codec,
                        sync_interval=sync_interval, sync_marker=SYNC)
    print(f"{path}: {os.path.getsize(path)} bytes")


os.makedirs(OUT, exist_ok=True)
write("types.avro", TYPES, [kinds(i) for i in range(5)])
for codec in ["null", "deflate", "snappy", "zstandard", "bzip2", "xz"]:
    # About twenty rows a block: fifteen blocks to a file.
    write(f"cities.{codec}.avro", CITIES, cities(), codec=codec, sync_interval=256)
