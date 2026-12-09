// The Lineage tab's wording (src/lineages.ts), under Node's own test runner: `npm test`.
//
// test/fixtures/orders.<mode>.lineage.json are what `lakeleto --lineage-from <kind>:<url> lineage
// s3://lake/orders -o json` printed against a server on this machine answering as Marquez and
// dagron answer: one that knows the table (`marquez`, `dagron`), one that does not
// (`marquez-unknown`, `dagron-unknown`), and a dagron that has updates of it but lists 500 tables
// updated since, which are the ones it names subscribers for (`dagron-unlisted`). They are the command's own output, not written by hand,
// so a change in the answer's shape shows here.
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { test } from "node:test";
import type { LineageNeighbours } from "../src/api.ts";
import { consumersHeading, datasetName, emptySide, jobColumns, jobRows, SERVER } from "../src/lineages.ts";

const fixture = (mode: string): LineageNeighbours =>
  JSON.parse(readFileSync(new URL(`./fixtures/orders.${mode}.lineage.json`, import.meta.url), "utf8")) as LineageNeighbours;
const marquez = fixture("marquez");
const marquezUnknown = fixture("marquez-unknown");
const dagron = fixture("dagron");
const dagronUnlisted = fixture("dagron-unlisted");
const dagronUnknown = fixture("dagron-unknown");
const all = [marquez, marquezUnknown, dagron, dagronUnlisted, dagronUnknown];

test("the fixtures are the answers this client reads", () => {
  for (const a of all) {
    assert.deepEqual(a.dataset, { namespace: "s3://lake", name: "orders" });
    assert.ok(Array.isArray(a.producers));
    assert.ok(Array.isArray(a.notes));
  }
  assert.deepEqual([marquez, marquezUnknown].map((a) => a.from), ["marquez", "marquez"]);
  assert.deepEqual([dagron, dagronUnlisted, dagronUnknown].map((a) => a.from), ["dagron", "dagron", "dagron"]);
  assert.deepEqual(all.map((a) => a.known), [true, false, true, true, false]);
  assert.equal(marquez.consumers_are, "readers");
  assert.equal(dagron.consumers_are, "subscribers");
});

test("the dataset is shown as a job's name shows it", () => {
  assert.equal(datasetName(marquez.dataset), "s3://lake/orders");
  assert.equal(datasetName({ namespace: "file", name: "/data/orders.csv" }), "file:/data/orders.csv");
  assert.equal(SERVER[marquez.from], "Marquez");
  assert.equal(SERVER[dagron.from], "dagron");
});

test("Marquez's readers are read by; dagron's subscribers are whom a new version wakes", () => {
  assert.equal(consumersHeading(marquez), "Read by");
  assert.equal(consumersHeading(dagron), "Wakes (on_datasets: subscribers)");
});

test("a side with no job says none recorded, and one not known says so, never none", () => {
  assert.equal(emptySide(marquez, "producers"), null);
  assert.equal(emptySide(marquez, "consumers"), null);
  assert.equal(emptySide(marquezUnknown, "producers"), "No job recorded.");
  assert.equal(emptySide(marquezUnknown, "consumers"), "No job recorded.");
  assert.equal(emptySide(dagron, "consumers"), null);
  // Updated, but not among the tables dagron lists: who subscribes is not known.
  assert.equal(dagronUnlisted.consumers, null);
  assert.equal(emptySide(dagronUnlisted, "producers"), null);
  assert.equal(emptySide(dagronUnlisted, "consumers"), "Not known.");
  assert.match(dagronUnlisted.notes[0], /not among the 500/);
  // Never updated and not listed: no writer, and subscribers not known.
  assert.equal(emptySide(dagronUnknown, "producers"), "No job recorded.");
  assert.equal(emptySide(dagronUnknown, "consumers"), "Not known.");
  assert.match(dagronUnknown.notes[0], /no update of it/);
  assert.equal(emptySide({ ...dagron, consumers: [] }, "consumers"), "No workflow subscribes.");
});

test("a side's rows keep what the server said and leave the rest empty", () => {
  const writers = jobRows(marquez.producers);
  assert.deepEqual(writers.map((r) => r.job), ["load_orders"]);
  assert.equal(writers[0].namespace, "etl");
  assert.equal(writers[0].state, "COMPLETED");
  assert.equal(writers[0].task, "");
  // Marquez says no task: no task column.
  assert.ok(!jobColumns(writers).some((c) => c.key === "task"));
  assert.deepEqual(jobColumns(writers).map((c) => c.key), ["job", "namespace", "state", "at", "run"]);

  const readers = jobRows(marquez.consumers ?? []);
  assert.deepEqual(readers.map((r) => r.job).sort(), ["check s3://lake/orders", "daily_revenue"]);

  // dagron: a workflow with its task, each task once, with when it last did.
  const tasks = jobRows(dagron.producers);
  assert.deepEqual(tasks.map((r) => `${r.job}/${r.task}`).sort(), ["backfill/copy_orders", "nightly_orders/write_orders"]);
  assert.ok(jobColumns(tasks).some((c) => c.key === "task"));
  assert.ok(!jobColumns(tasks).some((c) => c.key === "namespace"));
  assert.deepEqual(jobRows(dagron.consumers ?? []).map((r) => r.job).sort(), ["orders_quality", "revenue_rollup"]);
  // Only the job's name is always a column.
  assert.deepEqual(jobColumns(jobRows([])).map((c) => c.key), ["job"]);
});
