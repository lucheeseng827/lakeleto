// What the Lineage tab says about the jobs beside a table, as pure functions: tested by Node's own
// test runner (test/lineages.test.ts) against answers `lakeleto lineage -o json` printed, with no
// build and no browser. The wording follows the command's text report (src/lineage/read.rs).
import type { LineageJob, LineageNeighbours, Row } from "./api";

/** The kind of server as its makers write it. */
export const SERVER: Record<LineageNeighbours["from"], string> = { marquez: "Marquez", dagron: "dagron" };

/** The dataset as a job's name shows it: `file:/data/orders.csv`, `s3://lake/orders`. */
export function datasetName(d: LineageNeighbours["dataset"]): string {
  return d.namespace.includes("://") ? `${d.namespace}/${d.name}` : `${d.namespace}:${d.name}`;
}

/** The heading over the consumers: who reads it (Marquez), or whom a new version wakes (dagron). */
export function consumersHeading(a: LineageNeighbours): string {
  return a.consumers_are === "readers" ? "Read by" : "Wakes (on_datasets: subscribers)";
}

/** What a side with no job says: none recorded, or not known, which is not none. */
export function emptySide(a: LineageNeighbours, side: "producers" | "consumers"): string | null {
  const jobs = side === "producers" ? a.producers : a.consumers;
  if (jobs == null) return "Not known.";
  if (jobs.length) return null;
  return side === "consumers" && a.consumers_are === "subscribers" ? "No workflow subscribes." : "No job recorded.";
}

/** A side's jobs as table rows: what the server did not say is left empty. */
export function jobRows(jobs: LineageJob[]): Row[] {
  return jobs.map((j) => ({
    job: j.name,
    namespace: j.namespace ?? "",
    task: j.task ?? "",
    state: j.state ?? "",
    at: j.at ?? "",
    run: j.run_id ?? "",
  }));
}

const COLUMNS = [
  { key: "job", label: "job" }, { key: "namespace", label: "namespace" }, { key: "task", label: "task" },
  { key: "state", label: "latest run" }, { key: "at", label: "at" }, { key: "run", label: "run id" },
];

/** The columns for `rows`: the job's name, and each other column some job has a value in. */
export function jobColumns(rows: Row[]): { key: string; label: string }[] {
  return COLUMNS.filter((c) => c.key === "job" || rows.some((r) => r[c.key] !== ""));
}
