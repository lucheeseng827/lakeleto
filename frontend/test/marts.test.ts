// The mart tab's wording and paths (src/marts.ts), under Node's own test runner: `npm test`.
//
// Away from UTC, so that a change showing a version's time or a record's milliseconds in local
// time, not as the UTC they name, fails here.
process.env.TZ = "America/Los_Angeles";

import assert from "node:assert/strict";
import { test } from "node:test";
import {
  baselinePath, canOpen, checkLine, latestPath, MART_LIST_MAX, moreVersions, sizeText, stateHint, stateLabel, utc, versionTime,
} from "../src/marts.ts";

const version = (over: Record<string, unknown> = {}) => ({
  version: "v20261130T040000Z",
  path: "/srv/tables/marts/revenue/v20261130T040000Z.parquet",
  state: "promoted",
  ...over,
});

test("a version's name is the UTC second it was written", () => {
  assert.equal(versionTime("v20261130T040000Z"), "2026-11-30 04:00:00 UTC");
  assert.equal(versionTime("v20261130T040000"), null);
  assert.equal(versionTime("revenue"), null);
  assert.equal(utc(Date.UTC(2026, 10, 30, 4, 0, 7, 450)), "2026-11-30 04:00:07 UTC");
  // A corrupt record's time is shown as it is, never thrown (which would blank the tab).
  assert.equal(utc(Number.NaN), "NaN");
  assert.equal(utc(1e20), "100000000000000000000");
});

test("more versions are offered while there are more and the server lists more", () => {
  assert.equal(moreVersions(4, 4), null);
  assert.deepEqual(moreVersions(100, 101), { limit: MART_LIST_MAX, label: "Show all 101" });
  assert.deepEqual(moreVersions(100, 5000), { limit: MART_LIST_MAX, label: "Show the newest 1,000" });
  assert.equal(moreVersions(1000, 5000), null);
});

test("the latest promoted version is labelled latest, and a state not known here as it is", () => {
  const v = version();
  assert.equal(stateLabel(v, "v20261130T040000Z"), "latest");
  assert.equal(stateLabel(v, "v20261201T040000Z"), "promoted");
  assert.equal(stateLabel(version({ state: "withdrawn" }), "v20261130T040000Z"), "withdrawn");
  assert.equal(stateLabel(version({ state: "quarantined" }), null), "quarantined");
  assert.equal(stateHint("quarantined"), "");
  assert.match(stateHint("unpromoted"), /writes no record of why/);
});

test("every version but an unpromoted one is offered to open", () => {
  assert.equal(canOpen(version()), true);
  assert.equal(canOpen(version({ state: "withdrawn" })), true);
  assert.equal(canOpen(version({ state: "quarantined" })), true);
  assert.equal(canOpen(version({ state: "unpromoted" })), false);
});

test("a check is one line, its contract and a partial pass named", () => {
  assert.equal(checkLine({ gate: "schema", status: "pass", reason: "no column removed or changed" }), "schema pass");
  assert.equal(
    checkLine({ gate: "contract", status: "pass", reason: "…", partial: true, contract: { id: "orders", version: "1.0.0", model: "orders" } }),
    "contract pass (orders 1.0.0, partial)",
  );
  assert.equal(checkLine({ gate: "approval", status: "attested", reason: "…" }), "approval attested");
});

test("the baseline is the version beside this one that it was checked against", () => {
  const promoted = version({ promotion: { record: 2, version: "v20261130T040000Z", baseline: "v20261129T040000Z", promoted_at_ms: 0, lakeleto_version: "0.6.0" } });
  assert.equal(baselinePath(promoted), "/srv/tables/marts/revenue/v20261129T040000Z.parquet");
  const first = version({ promotion: { record: 1, version: "v20261130T040000Z", baseline: null, promoted_at_ms: 0, lakeleto_version: "0.6.0" } });
  assert.equal(baselinePath(first), null);
  assert.equal(baselinePath(version({ state: "unpromoted" })), null);
  const windows = version({ path: "C:\\tables\\revenue\\v20261130T040000Z.parquet", promotion: promoted.promotion });
  assert.equal(baselinePath(windows), "C:\\tables\\revenue\\v20261129T040000Z.parquet");
});

test("a mart's latest is read at <mart>@latest, and sizes read as a person reads them", () => {
  assert.equal(latestPath("/srv/tables/marts/revenue"), "/srv/tables/marts/revenue@latest");
  assert.equal(latestPath("/srv/tables/marts/revenue/"), "/srv/tables/marts/revenue@latest");
  assert.equal(sizeText(512), "512 B");
  assert.equal(sizeText(1536), "1.5 KB");
  assert.equal(sizeText(undefined), "");
});
