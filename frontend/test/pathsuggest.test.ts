// What the "Open a source" box suggests (src/pathsuggest.ts), under Node's own test runner:
// `npm test`.
import assert from "node:assert/strict";
import { test } from "node:test";
import { listedFor, listingError, matching, picked, splitTyped, suggestsFor } from "../src/pathsuggest.ts";

const dir = (name: string, path: string) => ({ name, path, kind: "dir" as const });
const file = (name: string, path: string) => ({ name, path, kind: "file" as const, format: "csv", size: 10 });

test("what is typed splits at its last separator, either kind", () => {
  assert.deepEqual(splitTyped(""), { dir: "", prefix: "" });
  assert.deepEqual(splitTyped("wine"), { dir: "", prefix: "wine" });
  assert.deepEqual(splitTyped("C:\\w\\uci\\data\\wi"), { dir: "C:\\w\\uci\\data\\", prefix: "wi" });
  assert.deepEqual(splitTyped("C:/w/uci/data/"), { dir: "C:/w/uci/data/", prefix: "" });
  assert.deepEqual(splitTyped("/data/warehouse\\x"), { dir: "/data/warehouse\\", prefix: "x" });
});

test("a URI is not listed", () => {
  assert.equal(suggestsFor("C:\\data\\"), true);
  assert.equal(suggestsFor("/srv/data/"), true);
  assert.equal(suggestsFor("s3://bucket/"), false);
  assert.equal(suggestsFor("postgres://u@h/db"), false);
});

test("names starting with what was typed come first, then names containing it, ignoring case", () => {
  const es = [file("red-wine.csv", "a"), file("Wine-white.csv", "b"), file("iris.data", "c"), dir("wines", "d")];
  assert.deepEqual(matching(es, "wine").map((e) => e.name), ["Wine-white.csv", "wines", "red-wine.csv"]);
  assert.deepEqual(matching(es, "").map((e) => e.name), es.map((e) => e.name));
  assert.deepEqual(matching(es, "zzz"), []);
  assert.equal(matching(es, "", 2).length, 2);
});

test("a picked entry keeps the folder as typed; a folder ends in its separator", () => {
  assert.equal(picked("C:\\w\\uci\\data\\wi", dir("wine-quality", "C:\\w\\uci\\data\\wine-quality")), "C:\\w\\uci\\data\\wine-quality\\");
  assert.equal(picked("C:/w/uci/data/wine-quality/r", file("winequality-red.csv", "C:/w/uci/data/wine-quality\\winequality-red.csv")),
    "C:/w/uci/data/wine-quality/winequality-red.csv");
  assert.equal(picked("/srv/", dir("lake", "/srv/lake")), "/srv/lake/");
});

test("from the server's own folder, a pick is the entry's path, without the verbatim prefix", () => {
  assert.equal(picked("", dir("iris", "\\\\?\\C:\\w\\uci\\data\\iris")), "C:\\w\\uci\\data\\iris\\");
  assert.equal(picked("ir", file("iris.csv", "\\\\?\\C:\\w\\iris.csv")), "C:\\w\\iris.csv");
  assert.equal(picked("", dir("share", "\\\\?\\UNC\\host\\share")), "\\\\host\\share\\");
  assert.equal(picked("", dir("lake", "/srv/lake")), "/srv/lake/");
});

test("a path outside --root is said in words a user can act on", () => {
  assert.equal(listingError("forbidden: path is outside the server root (--root)"), "Outside the folder this server can read (its --root).");
  assert.equal(listingError("no such directory"), "no such directory");
});

test("a listing is of the folder asked, however the server names it", () => {
  // Nothing typed: the server's own folder, whatever it is called.
  assert.equal(listedFor("", "/srv/data"), true);
  assert.equal(listedFor("", "."), true);
  // As asked, with or without the separator typed last.
  assert.equal(listedFor("/srv/data/sub/", "/srv/data/sub"), true);
  assert.equal(listedFor("C:\\w\\data\\", "C:\\w\\data"), true);
  assert.equal(listedFor("\\\\?\\C:\\w\\", "C:\\w"), true);
  // Under --root, named from the root (protocol 1.13).
  assert.equal(listedFor("/srv/data/", "."), true);
  assert.equal(listedFor("./", "."), true);
  assert.equal(listedFor("sub/", "sub"), true);
  assert.equal(listedFor("./sub/", "sub"), true);
  assert.equal(listedFor("/srv/data/sub/deeper/", "sub/deeper"), true);
  assert.equal(listedFor("C:\\w\\data\\sub\\deeper\\", "sub\\deeper"), true);
  // Another folder than the one asked (the sample backend's fallback) is not.
  assert.equal(listedFor("sub/", "/data/warehouse"), false);
  assert.equal(listedFor("/srv/other/", "/data/warehouse"), false);
  assert.equal(listedFor("/srv/data/subway/", "way"), false);
  assert.equal(listedFor("/srv/data/sub/", "other"), false);
});

test("the folder a file is listed from: a name with no folder is in the server's own, not the sample store's", async () => {
  const { folderOf } = await import("../src/pathsuggest.ts");
  // Under `--root` a file is named from the root (protocol 1.13), so one at the top has no
  // separator. Its folder is the server's default, which is asked for as "".
  assert.equal(folderOf("mini.tsv"), "");
  assert.equal(folderOf("sub/orders.csv"), "sub");
  assert.equal(folderOf("a/b/c.parquet"), "a/b");
  assert.equal(folderOf("/srv/data/x.csv"), "/srv/data");
  assert.equal(folderOf("/x.csv"), "/");
  assert.equal(folderOf("C:\\data\\x.csv"), "C:\\data");
  assert.equal(folderOf("s3://bucket/key/x.parquet"), "s3://bucket/key");
  assert.equal(folderOf(""), "");
});
