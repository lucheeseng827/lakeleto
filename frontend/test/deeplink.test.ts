// The deep-link contract, version 1 (src/deeplink.ts, docs/CONFIG.md "Deep links"), under Node's
// test runner. test/fixtures/deep-links.json is shared with src/link.rs: its tests write each
// reference's link, and these read each link back to the reference it was written for.
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { test } from "node:test";
import { DEEP_LINK_VERSION, parseDeepLink, withoutDeepLink } from "../src/deeplink.ts";

interface Contract {
  version: number;
  server: string;
  links: { name: string; reference: string; link: string }[];
  parsed: { name: string; search: string; path: string | null; refused?: boolean }[];
}
const contract: Contract = JSON.parse(readFileSync(new URL("./fixtures/deep-links.json", import.meta.url), "utf8"));

test("the fixture is this reader's version", () => {
  assert.equal(contract.version, DEEP_LINK_VERSION);
});

test("every link an emitter writes reads back to its reference", () => {
  assert.ok(contract.links.length > 0);
  for (const c of contract.links) {
    const url = new URL(c.link);
    assert.equal(url.origin + url.pathname, contract.server + "/", c.name);
    assert.deepEqual(parseDeepLink(url.search), { path: c.reference, error: null }, c.name);
  }
});

test("addresses read as the contract says, whoever wrote them", () => {
  for (const c of contract.parsed) {
    const got = parseDeepLink(c.search);
    assert.equal(got.path, c.path, c.name);
    assert.equal(got.error !== null, !!c.refused, c.name);
  }
});

test("a refusal names a plain version and never echoes anything else", () => {
  assert.match(parseDeepLink("?v=2&path=a.csv").error ?? "", /version 2 deep link/);
  const odd = parseDeepLink("?v=%3Cimg%20src%3Dx%3E&path=a.csv").error ?? "";
  assert.ok(odd.length > 0 && !odd.includes("<img"), odd);
});

test("a used link leaves the address with every other parameter kept", () => {
  const u = withoutDeepLink("http://127.0.0.1:7878/?api=https%3A%2F%2Flake.example&path=a.csv&v=1&keep=1#frag");
  assert.equal(u.searchParams.get("path"), null);
  assert.equal(u.searchParams.get("v"), null);
  assert.equal(u.searchParams.get("api"), "https://lake.example");
  assert.equal(u.searchParams.get("keep"), "1");
  assert.equal(u.hash, "#frag");
});
