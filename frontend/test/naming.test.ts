// The names the web app picks or keeps when a person names something in place.
import assert from "node:assert/strict";
import { test } from "node:test";
import { editedName, folderAndName, nextWorkspaceName } from "../src/naming.ts";

test("a new workspace takes the first name none has, read as a person reads it", () => {
  assert.equal(nextWorkspaceName([]), "Workspace");
  assert.equal(nextWorkspaceName(["My workspace"]), "Workspace");
  assert.equal(nextWorkspaceName(["Workspace"]), "Workspace 2");
  assert.equal(nextWorkspaceName([" workspace ", "Workspace 2"]), "Workspace 3");
  assert.equal(nextWorkspaceName(["Workspace", "WORKSPACE 3"]), "Workspace 2");
});

test("an edit keeps what was typed, or the name it had when nothing was or it was dropped", () => {
  assert.equal(editedName("  Q4 review ", "Workspace"), "Q4 review");
  assert.equal(editedName("   ", "Workspace"), "Workspace");
  assert.equal(editedName("", "Workspace"), "Workspace");
  assert.equal(editedName(null, "Workspace"), "Workspace");
});

test("a saved query's folder is what comes before its last slash", () => {
  assert.deepEqual(folderAndName("revenue by city"), { folder: null, name: "revenue by city" });
  assert.deepEqual(folderAndName(" charts/q4/revenue "), { folder: "charts/q4", name: "revenue" });
  assert.deepEqual(folderAndName("/revenue"), { folder: null, name: "/revenue" });
  assert.deepEqual(folderAndName("charts/"), { folder: "charts", name: "charts/" });
  assert.equal(folderAndName("  "), null);
  assert.equal(folderAndName(null), null);
});
