// What the Drift tab says about a directory's schema variants, as pure functions: tested by Node's
// own test runner (test/drifts.test.ts) against reports `lakeleto drift -o json` wrote, with no
// build and no browser. The wording follows the command's text report (src/drift.rs).
import type { DriftConflict, DriftFile, DriftPartition, DriftPartitionRange, DriftReport, DriftVariant } from "./api";

/** What a directory's read says when two of its files give a column different types (the local
 *  reader's `dataset_layout`, src/engine/local.rs; tests/api.rs pins it on `GET /v1/schema`'s
 *  400): the error a data tab offers the Drift view on. */
export const SCHEMA_MISMATCH = "parquet dataset schema mismatch";

/** Is this error a directory's read failing on a column its files give more than one type? */
export const isSchemaMismatch = (err?: string | null): boolean => !!err && err.includes(SCHEMA_MISMATCH);

/** How many files a page of a variant's files shows; "Show more" adds as many again. */
export const FILES_PAGE = 50;

/** A count as Lakeleto prints one, its thousands grouped: `4,000`. */
export const thousands = (n: number): string => n.toLocaleString("en-US");

/** A count with its noun, `1 file` or `3 files`. */
export const plural = (n: number, one: string, many: string): string => `${thousands(n)} ${n === 1 ? one : many}`;

/** A file's path below the dataset (`/`-separated, as the report writes it) as a path the server
 *  opens: joined to the directory with the directory's own separator. A Windows directory as a
 *  listing names it (`\\?\C:\data\events`) takes no `/`, so the file's `/`s become `\`s there. */
export function memberPath(dir: string, rel: string): string {
  const back = dir.includes("\\") && !dir.includes("/");
  const base = dir.replace(/[\\/]+$/, "");
  return back ? `${base}\\${rel.replace(/\//g, "\\")}` : `${base}/${rel}`;
}

/** Each variant's files, in the order the files sort in: one pass over the report's files, since a
 *  directory may hold a variant a file. A file naming no variant the report holds is left out. */
export function filesByVariant(r: DriftReport): DriftFile[][] {
  const out: DriftFile[][] = r.variants.map(() => []);
  for (const f of r.files) out[f.variant]?.push(f);
  return out;
}

/** For a column the files give more than one type, the files that give each of its types, in the
 *  order the report lists the types and the files sort in. A file gives the type its variant holds
 *  the column as; one whose variant lacks the column gives none. One pass over the files. */
export function conflictFiles(r: DriftReport, c: DriftConflict): DriftFile[][] {
  const at = new Map(c.types.map((t, i) => [t.data_type, i] as const));
  const typeOf = r.variants.map((v) => v.columns.find((col) => col.name === c.column)?.data_type);
  const out: DriftFile[][] = c.types.map(() => []);
  for (const f of r.files) {
    const t = typeOf[f.variant];
    const i = t == null ? undefined : at.get(t);
    if (i != null) out[i].push(f);
  }
  return out;
}

/** A file's partitions as its path names them, `year=2024/month=05`; `""` for none. */
export const partitionText = (ps: DriftPartition[]): string => ps.map((p) => `${p.key}=${p.value}`).join("/");

/** A partition range as the report writes it: `year=2023` for one value, `month 01–04 (4 values)`
 *  for more. */
export const rangeText = (r: DriftPartitionRange): string =>
  r.values === 1 ? `${r.key}=${r.min}` : `${r.key} ${r.min}–${r.max} (${thousands(r.values)} values)`;

/** Each way a variant differs from the reference, one line each, as the report words them:
 *  retyped first (what fails a read), then added, dropped and the order. None for the reference. */
export function diffLines(v: DriftVariant): { kind: "retyped" | "added" | "dropped" | "order"; text: string }[] {
  return [
    ...v.diff.retyped.map((c) => ({ kind: "retyped" as const, text: `${c.name}: ${c.reference_type} in the reference, ${c.data_type} here` })),
    ...v.diff.added.map((c) => ({ kind: "added" as const, text: `${c.name} ${c.data_type}` })),
    ...v.diff.dropped.map((c) => ({ kind: "dropped" as const, text: `${c.name} ${c.data_type}` })),
    ...(v.diff.reordered ? [{ kind: "order" as const, text: "the columns it shares with the reference, in another order" }] : []),
  ];
}

/** How the reference was chosen, in words; one a later Lakeleto chooses another way, as it is. */
export function referenceHow(chosen: string): string {
  switch (chosen) {
    case "most-files": return "the variant the most files hold";
    case "named": return "the file you chose";
    default: return chosen;
  }
}

/** The reference a report was made with, as a request names it: the file asked for, or `null` for
 *  the variant the most files hold. */
export function reportRef(r: DriftReport): string | null {
  return r.reference?.chosen === "named" ? r.reference.file : null;
}

/** What to say under a refused request's error when the report still shown was made with another
 *  reference than the one asked for, so the two are not read as one: `null` when they agree, or no
 *  report is shown. "Ask again" asks for the reference asked for. */
export function askedNote(asked: string | null, shown: DriftReport | null): string | null {
  if (!shown || reportRef(shown) === asked) return null;
  return asked === null
    ? "That asked to compare with the variant the most files hold. The report below is the one before."
    : `That asked to compare with ${asked}. The report below is the one before.`;
}

/** What a kind of difference the report found is called here, from its `--fail-on` name; one this
 *  client does not know, as it is. */
export function foundLabel(kind: string): string {
  switch (kind) {
    case "added-column": return "columns added";
    case "removed-column": return "columns dropped";
    case "type-change": return "a column retyped";
    case "column-order": return "columns reordered";
    case "unreadable": return "unreadable files";
    default: return kind;
  }
}

/** The report's one line: how many files and rows, read from their footers. */
export function summaryLine(r: DriftReport): string {
  const rows = r.files.reduce((n, f) => n + f.rows, 0);
  const all = r.files.length + r.unreadable.length;
  const how = r.scanned_rows === 0 ? "from their footers: no row read" : `${plural(r.scanned_rows, "row", "rows")} read`;
  return `${plural(all, "file", "files")}, ${plural(rows, "row", "rows")}, ${how}`;
}
