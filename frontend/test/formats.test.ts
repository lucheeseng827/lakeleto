// Which sources read as JSON (src/formats.ts), under Node's own test runner: `npm test`.
import assert from "node:assert/strict";
import { test } from "node:test";
import { isJsonSource, readsAsJson } from "../src/formats.ts";

test("a source read through the JSON reader is known by its extension", () => {
  for (const p of ["a.json", "a.ndjson", "a.jsonl", "a.geojson", "a.msgpack", "a.MPK", "a.cbor", "a.yaml", "a.yml", " s3://b/k.yml "])
    assert.ok(isJsonSource(p), p);
  for (const p of ["a.csv", "a.parquet", "a.avro", "a.xml", "a.yaml.bak", "msgpack", ""]) assert.ok(!isJsonSource(p), p);
});

test("a schema's format reads as JSON as the server's Format::reads_as_json does", () => {
  for (const f of ["json", "msgpack", "cbor", "yaml"]) assert.ok(readsAsJson(f), f);
  for (const f of ["csv", "parquet", "xml", "avro", "", null, undefined]) assert.ok(!readsAsJson(f), String(f));
});
