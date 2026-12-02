// The Drift tab's wording and paths (src/drifts.ts), under Node's own test runner: `npm test`.
//
// test/fixtures/events*.drift.json are what `lakeleto drift events -o json` printed (the second
// with `--ref year=2024/month=05/part-0.parquet`) for a directory holding every kind of drift once:
// three files of a base schema and one with no rows, one with a column added, one with a column
// dropped, one with `amount` INT32 where the rest hold DOUBLE, one with the columns reordered, a
// file that is not Parquet, and a `_SUCCESS` sidecar. They are the server's own output, not
// written by hand, so a change in the report's shape shows here.
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { test } from "node:test";
import type { DriftReport } from "../src/api.ts";
import {
  askedNote, conflictFiles, diffLines, filesByVariant, foundLabel, isSchemaMismatch, memberPath, partitionText, plural,
  rangeText, referenceHow, reportRef, SCHEMA_MISMATCH, summaryLine,
} from "../src/drifts.ts";

const fixture = (name: string): DriftReport =>
  JSON.parse(readFileSync(new URL(`./fixtures/${name}`, import.meta.url), "utf8")) as DriftReport;
const byMost = fixture("events.drift.json");
const byNamed = fixture("events.ref.drift.json");

test("the fixtures are the report this client reads", () => {
  for (const r of [byMost, byNamed]) {
    assert.equal(r.format_version, 1);
    assert.equal(r.scanned_rows, 0);
    assert.equal(r.files.length, 8);
    assert.equal(r.unreadable.length, 1);
    assert.equal(r.variants.length, 5);
  }
  assert.equal(byMost.reference?.chosen, "most-files");
  assert.equal(byNamed.reference?.chosen, "named");
  assert.equal(byNamed.reference?.file, "year=2024/month=05/part-0.parquet");
});

test("each variant's files are its own, as many as it counts, its first file first", () => {
  for (const r of [byMost, byNamed]) {
    const by = filesByVariant(r);
    assert.equal(by.length, r.variants.length);
    by.forEach((files, i) => {
      assert.equal(files.length, r.variants[i].files, `variant ${i + 1}`);
      assert.equal(files[0].path, r.variants[i].first_file, `variant ${i + 1}`);
      assert.ok(files.every((f) => f.variant === i));
    });
    assert.equal(by.flat().length, r.files.length, "every file once");
  }
  // A file naming a variant the report does not hold is left out, never thrown on.
  const odd: DriftReport = { ...byMost, files: [...byMost.files, { ...byMost.files[0], path: "x.parquet", variant: 99 }] };
  assert.equal(filesByVariant(odd).flat().length, byMost.files.length);
});

test("the files that give each of a conflict's types are as many as the report counts, its first first", () => {
  for (const r of [byMost, byNamed]) {
    assert.equal(r.conflicts.length, 1);
    const c = r.conflicts[0];
    assert.equal(c.column, "amount");
    const files = conflictFiles(r, c);
    assert.equal(files.length, c.types.length);
    c.types.forEach((t, i) => {
      assert.equal(files[i].length, t.files, t.data_type);
      assert.equal(files[i][0].path, t.first_file, t.data_type);
    });
  }
  // The odd one out, by name: the file, the column, both types and the partition.
  const c = byMost.conflicts[0];
  const [doubles, ints] = conflictFiles(byMost, c);
  assert.deepEqual(c.types.map((t) => t.data_type), ["Float64", "Int32"]);
  assert.equal(doubles.length, 7);
  assert.deepEqual(ints.map((f) => f.path), ["year=2024/month=05/part-0.parquet"]);
  assert.equal(partitionText(ints[0].partitions), "year=2024/month=05");
  // The variant that drops a column the conflict is not about still gives `amount` its type; one
  // that lacks the column gives none.
  const without: DriftReport = { ...byMost, conflicts: [{ column: "note", types: [{ data_type: "Utf8", files: 1, first_file: "year=2024/month=01/part-0.parquet" }] }] };
  assert.deepEqual(conflictFiles(without, without.conflicts[0]).map((fs) => fs.map((f) => f.path)), [["year=2024/month=01/part-0.parquet"]]);
});

test("each variant's difference from the reference is worded as the command words it", () => {
  const lines = byMost.variants.map((v) => diffLines(v).map((l) => `${l.kind} ${l.text}`));
  assert.deepEqual(lines, [
    [],
    ["added note Utf8"],
    ["dropped name Utf8View"],
    ["retyped amount: Float64 in the reference, Int32 here"],
    ["order the columns it shares with the reference, in another order"],
  ]);
  // Against the INT32 file, the base files are the retyped ones, and the reference has no lines.
  const ref = byNamed.reference!;
  assert.deepEqual(diffLines(byNamed.variants[ref.variant]), []);
  assert.deepEqual(diffLines(byNamed.variants[0]).map((l) => l.text), ["amount: Int32 in the reference, Float64 here"]);
  assert.equal(referenceHow(byMost.reference!.chosen), "the variant the most files hold");
  assert.equal(referenceHow(ref.chosen), "the file you chose");
  assert.equal(referenceHow("newest"), "newest");
});

test("partitions are worded as the command words them", () => {
  assert.deepEqual(byMost.variants[0].partitions.map(rangeText), ["year=2023", "month 01–04 (4 values)"]);
  assert.equal(rangeText({ key: "day", min: "000", max: "166", values: 167, files: 4000 }), "day 000–166 (167 values)");
  assert.equal(rangeText({ key: "d", min: "1", max: "1001", values: 1001, files: 1001 }), "d 1–1001 (1,001 values)");
  assert.equal(partitionText([]), "");
  assert.equal(partitionText(byMost.unreadable[0].partitions), "year=2024/month=07");
});

test("the summary is the command's first line", () => {
  assert.equal(summaryLine(byMost), "9 files, 31 rows, from their footers: no row read");
  assert.equal(plural(1, "file", "files"), "1 file");
  assert.equal(plural(4000, "file", "files"), "4,000 files");
});

test("a file opens at the directory joined to its path below it, with the directory's separator", () => {
  const rel = "year=2024/month=05/part-0.parquet";
  assert.equal(memberPath("/srv/data/events", rel), "/srv/data/events/year=2024/month=05/part-0.parquet");
  assert.equal(memberPath("/srv/data/events/", rel), "/srv/data/events/year=2024/month=05/part-0.parquet");
  assert.equal(memberPath("events", rel), "events/year=2024/month=05/part-0.parquet");
  assert.equal(memberPath("/", "a.parquet"), "/a.parquet");
  // A Windows directory as a listing names it takes no `/`: a verbatim path would not open with one.
  assert.equal(memberPath("\\\\?\\C:\\data\\events", rel), "\\\\?\\C:\\data\\events\\year=2024\\month=05\\part-0.parquet");
  assert.equal(memberPath("C:\\data\\events\\", "a.parquet"), "C:\\data\\events\\a.parquet");
  assert.equal(memberPath("C:/data/events", rel), "C:/data/events/year=2024/month=05/part-0.parquet");
});

test("a directory's read failing on a retyped column is what offers the Drift view", () => {
  // As `GET /v1/schema` answers it (tests/api.rs pins the text) and `lakeleto schema` prints it.
  const err = "unsupported format: parquet dataset schema mismatch: column `amount` is `Float64` in one file but `Int32` in /srv/data/events/year=2024/month=05/part-0.parquet";
  assert.ok(err.includes(SCHEMA_MISMATCH));
  assert.ok(isSchemaMismatch(err));
  assert.equal(isSchemaMismatch("unsupported format: /srv/data/x contains no .parquet files"), false);
  assert.equal(isSchemaMismatch(null), false);
  assert.equal(isSchemaMismatch(""), false);
});

test("a kind of difference is named here, and one not known here as it is", () => {
  assert.deepEqual(byMost.found.map(foundLabel), ["columns added", "columns dropped", "a column retyped", "columns reordered", "unreadable files"]);
  assert.equal(foundLabel("nullability"), "nullability");
});

test("a refused request says which reference it asked for when the report shown was made with another", () => {
  assert.equal(reportRef(byMost), null);
  assert.equal(reportRef(byNamed), "year=2024/month=05/part-0.parquet");
  // "Use as reference" refused (a busy server's 429) over the default report.
  assert.equal(
    askedNote("year=2024/month=05/part-0.parquet", byMost),
    "That asked to compare with year=2024/month=05/part-0.parquet. The report below is the one before.",
  );
  // "Compare with the most-held variant" refused over a report made with a chosen file.
  assert.equal(
    askedNote(null, byNamed),
    "That asked to compare with the variant the most files hold. The report below is the one before.",
  );
  // "Ask again" refused with the reference the shown report was made with, or nothing shown: no note.
  assert.equal(askedNote(null, byMost), null);
  assert.equal(askedNote("year=2024/month=05/part-0.parquet", byNamed), null);
  assert.equal(askedNote("year=2024/month=05/part-0.parquet", null), null);
});
