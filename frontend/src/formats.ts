// Which sources the server reads as JSON. No imports, so Node's test runner loads it as it is.

/** Is this a source read as JSON — JSON itself, or MessagePack, CBOR or YAML, which the server reads
 *  through its JSON reader? By its extension, as the server detects one (src/source.rs), past the
 *  codec suffix it reads through (`orders.yaml.gz`). */
export const isJsonSource = (p: string): boolean =>
  /\.(json|ndjson|jsonl|geojson|msgpack|mpk|cbor|ya?ml)(\.(gz|gzip|zst|zstd|bz2|xz))?$/i.test((p || "").trim());

/** Does a schema's `format` read as JSON, with a records path — see `isJsonSource`. Mirrors
 *  `Format::reads_as_json` (src/source.rs). */
export const readsAsJson = (format: string | null | undefined): boolean =>
  format === "json" || format === "msgpack" || format === "cbor" || format === "yaml";
