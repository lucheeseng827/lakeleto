"""Write the files under tests/data/serialized/ with Python's own writers: msgpack, cbor2 and
ruamel.yaml, none of them the code Lakeleto reads with, so the tests read what those libraries
write and not what Lakeleto's own tests encode by hand. The pinned msgpack and cbor2 need Python
3.10 or newer, so `python3` below must be one.

    python3 -m venv /tmp/serialized-venv
    /tmp/serialized-venv/bin/pip install msgpack==1.2.4 cbor2==6.3.0 ruamel.yaml==0.19.1
    /tmp/serialized-venv/bin/python tests/data/serialized.py

`cities.<ext>` is one document, a `meta` member and 200 records under `data`, the same in JSON,
MessagePack, CBOR and YAML, so each reads to the rows the JSON does. `stream.<ext>` is the same
records one value after another: JSON lines, MessagePack values end to end, a CBOR sequence
(RFC 8742) and a YAML stream of documents. `kinds.<ext>` is one record per format holding the
values that format has and JSON does not: timestamps, binary, extension types, big numbers,
floats that are not finite, keys that are not text. The bytes are fixed: nothing depends on the
clock, so writing them again changes nothing.
"""
import io
import json
import math
import os

import cbor2
import msgpack
from ruamel.yaml import YAML

HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, "serialized")

CITIES = ["Accra", "Lima", "Oslo", "São Paulo", "Zürich", "Hanoi", "Perth", "Turin", "Cusco",
          "Dakar"]
COUNTRIES = ["GH", "PE", "NO", "BR", "CH", "VN", "AU", "IT", "PE", "SN"]


def record(i):
    return {
        "id": i,
        "city": CITIES[i % 10],
        # "NO" is Norway: a YAML 1.1 reader takes it for false, a YAML 1.2 reader for text.
        "country": COUNTRIES[i % 10],
        "population": None if i % 10 == 7 else 1000 * (i + 1),
        "score": round(i * 0.1, 1),
        "active": i % 3 == 0,
        "tags": ["t%d" % (i % 4)] * (i % 3),
        "loc": {"lat": round(-30 + i * 0.25, 2), "lon": i * 2},
    }


ROWS = [record(i) for i in range(200)]
DOC = {"meta": {"source": "lakeleto tests", "rows": len(ROWS)}, "data": ROWS}


def yaml_text(docs):
    y = YAML(typ="safe", pure=True)
    y.default_flow_style = False
    y.allow_unicode = True
    # Keys in the order they were written, as the JSON and binary files have them.
    y.representer.sort_base_mapping_type_on_output = False
    out = io.StringIO()
    y.dump_all(docs, out)
    return out.getvalue().encode()


def write(name, data):
    with open(os.path.join(OUT, name), "wb") as f:
        f.write(data)


def cities():
    write("cities.json", json.dumps(DOC, ensure_ascii=False).encode())
    write("cities.msgpack", msgpack.packb(DOC))
    write("cities.cbor", cbor2.dumps(DOC))
    write("cities.yaml", yaml_text([DOC]))
    write("stream.jsonl", b"".join(json.dumps(r, ensure_ascii=False).encode() + b"\n"
                                   for r in ROWS))
    write("stream.msgpack", b"".join(msgpack.packb(r) for r in ROWS))
    write("stream.cbor", b"".join(cbor2.dumps(r) for r in ROWS))
    write("stream.yaml", yaml_text(ROWS))


def kinds_msgpack():
    t = msgpack.Timestamp
    single = msgpack.Packer(use_single_float=True)
    record = {
        "ts32": t(1700000000, 0),
        "ts64": t(1700000000, 123456789),
        "ts96": t(-1, 500000000),
        "bin": b"\x00\xffab",
        "ext": msgpack.ExtType(5, b"\x01\x02"),
        "u64": 2**64 - 1,
        "i64": -2**63,
        "nan": math.nan,
        "inf": -math.inf,
        "keys": {1: "one", -2: "minus two", False: "no", None: "nothing", 1.5: "half"},
    }
    body = msgpack.packb(record)
    # One float written as a 32-bit float, as a writer set to single precision writes it.
    f32 = single.pack("f32") + single.pack(0.1)
    # The record is a map of ten pairs (0x8a); with the float it is eleven (0x8b).
    assert body[0] == 0x8a
    write("kinds.msgpack", bytes([0x8b]) + body[1:] + f32)


def kinds_cbor():
    record = {
        "date": cbor2.CBORTag(0, "2024-02-29T23:59:60.5+01:00"),
        "epoch": cbor2.CBORTag(1, 1700000000),
        "epoch_f": cbor2.CBORTag(1, 1700000000.25),
        "big": 2**64,
        "neg_big": -(2**64) - 1,
        "huge": 2**200,
        "bin": b"\x00\xffab",
        "half": 1.5,
        "nan": math.nan,
        "undefined": cbor2.undefined,
        "simple": cbor2.CBORSimpleValue(99),
        "uri": cbor2.CBORTag(32, "https://example.org/a"),
        "keys": {1: "one", -2: "minus two", False: "no", None: "nothing", 1.5: "half"},
    }
    # Self-described (tag 55799), so a file with no extension is still known for CBOR. Canonical,
    # so 1.5 is written as a half float, the shortest that holds it.
    write("kinds.cbor", cbor2.dumps(cbor2.CBORTag(55799, record), canonical=True))


# Written by hand, not by a library: what YAML has is in how it is written.
KINDS_YAML = """\
# A comment, then the things a YAML document has and JSON does not.
plain: text with no quotes
norway: NO
yes_word: yes
octal_like: 0o17
leading_zero: 017
hex: 0x1F
float_exp: 6.02e+23
not_a_number: .nan
infinity: -.inf
tilde: ~
empty:
date_like: 2024-02-29
time_like: 2024-02-29T23:59:60Z
binary: !!binary AP9hYg==
quoted: "a \\"quoted\\" line\\n"
literal: |
  first line
  second line
folded: >
  one
  sentence
anchor: &shared [1, 2, 3]
alias: *shared
merged:
  <<: {inherited: 1}
  own: 2
1: integer key
? [a, b]
: unused
"""


def kinds_yaml():
    # The complex key ([a, b]) has no column name; strip it for the file read as a table.
    text = KINDS_YAML.replace("? [a, b]\n: unused\n", "")
    write("kinds.yaml", text.encode())
    write("complex_key.yaml", b"a: 1\n? [a, b]\n: unused\n")


def main():
    os.makedirs(OUT, exist_ok=True)
    cities()
    kinds_msgpack()
    kinds_cbor()
    kinds_yaml()


if __name__ == "__main__":
    main()
