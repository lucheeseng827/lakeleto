// The connect dialog's rules (src/endpoint.ts), under Node's own test runner: `npm test`.
import assert from "node:assert/strict";
import { test } from "node:test";
import { LakeletoHttpClient, type Engines } from "../src/api.ts";
import { engineRows, exportVia, isLoopback, looksLikeLakeleto, parseEndpoint, probeFailure, tokenStays } from "../src/endpoint.ts";

const HTTP_PAGE = { origin: "http://127.0.0.1:8080", protocol: "http:" };
const HTTPS_PAGE = { origin: "https://lake.example.com", protocol: "https:" };
const FILE_PAGE = { origin: "null", protocol: "file:" };

function ok(input: string, page = HTTPS_PAGE) {
  const e = parseEndpoint(input, page);
  assert.ok(e.ok, `${input}: ${!e.ok ? e.error : ""}`);
  return e;
}
function refused(input: string, page = HTTPS_PAGE): string {
  const e = parseEndpoint(input, page);
  assert.ok(!e.ok, `${input} should be refused, read as ${JSON.stringify(e)}`);
  return e.error;
}

test("an empty address is this page's own server", () => {
  assert.deepEqual(parseEndpoint("  ", HTTPS_PAGE), { ok: true, base: "", origin: HTTPS_PAGE.origin, sameOrigin: true });
  // A page no server served has no server of its own to fall back to.
  assert.match(refused("", FILE_PAGE), /enter the server's address/);
});

test("this page's own server, typed out, is still read as this page's", () => {
  for (const typed of ["https://lake.example.com", "https://lake.example.com/", "lake.example.com", "HTTPS://LAKE.example.com//"]) {
    const e = ok(typed);
    assert.equal(e.base, "", typed);
    assert.equal(e.sameOrigin, true, typed);
  }
  // A path alone is below this page's server; a page no server served has no server to be below.
  const path = ok("/lakeleto/");
  assert.equal(path.base, "https://lake.example.com/lakeleto");
  assert.equal(path.sameOrigin, true);
  assert.match(refused("/lakeleto", FILE_PAGE), /whole address/);
  // `//host` names a host, as a link would.
  assert.equal(ok("//plane.example.com/x").base, "https://plane.example.com/x");
  // Below a path on the same server: same origin, but the path is kept.
  const below = ok("https://lake.example.com/lakeleto/");
  assert.equal(below.base, "https://lake.example.com/lakeleto");
  assert.equal(below.sameOrigin, true);
});

test("a scheme is assumed: http for this machine, https for anywhere else", () => {
  assert.equal(ok("plane.example.com:8443").base, "https://plane.example.com:8443");
  assert.equal(ok("localhost:7070", HTTP_PAGE).base, "http://localhost:7070");
  assert.equal(ok("127.0.0.1:7070/", HTTP_PAGE).base, "http://127.0.0.1:7070");
  assert.equal(ok("[::1]:7070", HTTP_PAGE).base, "http://[::1]:7070");
  const other = ok("https://plane.example.com/v-root/");
  assert.equal(other.base, "https://plane.example.com/v-root");
  assert.equal(other.origin, "https://plane.example.com");
  assert.equal(other.sameOrigin, false);
});

test("a token is never part of an address", () => {
  assert.match(refused("https://user:secret@plane.example.com"), /token field/);
  assert.match(refused("https://secret@plane.example.com"), /token field/);
  assert.match(refused("https://plane.example.com/?token=secret"), /token field/);
  assert.match(refused("https://plane.example.com/#token=secret"), /token field/);
  assert.match(refused("https://plane.example.com/?"), /token field/);
  // An `@` further along the path is a path, not a user.
  assert.equal(ok("https://plane.example.com/team@x").base, "https://plane.example.com/team@x");
});

test("only http and https servers are reached", () => {
  assert.match(refused("ftp://plane.example.com"), /not ftp/);
  assert.match(refused("file:///etc/passwd"), /not file/);
  assert.match(refused("javascript:alert(1)"), /Not an address/);
  assert.match(refused("https://"), /Not an address/);
});

test("an https page does not reach an http server, except on this machine", () => {
  assert.match(refused("http://plane.example.com"), /https address/);
  assert.equal(ok("http://127.0.0.1:7070").base, "http://127.0.0.1:7070");
  assert.equal(ok("http://localhost:7070").warning, undefined);
});

test("plain http off this machine is taken, with a warning", () => {
  const e = ok("http://10.0.0.5:7070", HTTP_PAGE);
  assert.match(e.warning || "", /unencrypted/);
  assert.equal(ok("https://plane.example.com", HTTP_PAGE).warning, undefined);
});

test("loopback is this machine only", () => {
  for (const h of ["localhost", "LOCALHOST", "app.localhost", "127.0.0.1", "127.255.0.9", "[::1]"]) assert.ok(isLoopback(h), h);
  for (const h of ["localhost.example.com", "128.0.0.1", "127.0.0.1.example.com", "10.0.0.1", "[::2]"]) assert.ok(!isLoopback(h), h);
});

test("a token stays only beside the server it was typed for", () => {
  const plane = parseEndpoint("https://plane.example.com", HTTPS_PAGE);
  const planePath = parseEndpoint("https://plane.example.com/other", HTTPS_PAGE);
  const elsewhere = parseEndpoint("https://evil.example.net", HTTPS_PAGE);
  const port = parseEndpoint("https://plane.example.com:444", HTTPS_PAGE);
  assert.ok(tokenStays("https://plane.example.com", plane));
  assert.ok(tokenStays("https://plane.example.com", planePath));
  assert.ok(!tokenStays("https://plane.example.com", elsewhere));
  assert.ok(!tokenStays("https://plane.example.com", port));
  assert.ok(!tokenStays("https://plane.example.com", parseEndpoint("ftp://plane.example.com", HTTPS_PAGE)));
  assert.ok(!tokenStays(null, plane));
});

const PLANE: Engines = {
  version: "0.7.0", ee: true,
  limits: { max_query_rows: 100_000, default_query_rows: 10_000, max_run_rows: 100_000, max_db_connections: null },
  engine: { engine: "datafusion", formats: ["parquet", "csv"], sql: true, profile: true, remote: false },
  sql_available: true, endpoints: ["/v1/engines", "/v1/query"],
};

test("an answer is a Lakeleto server's only with its engine and endpoints", () => {
  assert.ok(looksLikeLakeleto(PLANE));
  assert.ok(!looksLikeLakeleto(null));
  assert.ok(!looksLikeLakeleto("<!doctype html>"));
  assert.ok(!looksLikeLakeleto({ engine: "datafusion", endpoints: [] }));
  assert.ok(!looksLikeLakeleto({ engine: { engine: 3 }, endpoints: [] }));
  assert.ok(!looksLikeLakeleto({ engine: { engine: "x" }, endpoints: "all" }));
  // A server that lists no endpoints is still one: the app reads none as an empty list.
  assert.ok(looksLikeLakeleto({ engine: { engine: "x" } }));
});

test("a server is described before anything is read from it", () => {
  const rows = Object.fromEntries(engineRows(PLANE));
  assert.equal(rows["Server"], "Lakeleto Cloud plane");
  assert.equal(rows["Version"], "0.7.0");
  assert.equal(rows["Engine"], "datafusion");
  assert.equal(rows["Formats"], "parquet, csv");
  assert.equal(rows["SQL"], "yes");
  assert.equal(rows["Query rows"], "10,000 by default, at most 100,000");
  assert.equal(rows["Export"], undefined);
  assert.equal(rows["Writes tables"], "no");

  const oss = Object.fromEntries(engineRows({
    ...PLANE, ee: undefined, version: undefined, sql_available: false, limits: { max_export_rows: 1_000_000, max_export_bytes: 512 * 1024 * 1024 },
    engine: { ...PLANE.engine, formats: [] }, writes: { dir: "/srv/out", max_rows: 10, max_bytes: 10 },
  }));
  assert.equal(oss["Server"], "Lakeleto server");
  assert.equal(oss["Version"], "not given");
  assert.equal(oss["Formats"], "none");
  assert.equal(oss["SQL"], "no");
  assert.equal(oss["Query rows"], undefined);
  assert.equal(oss["Export"], "at most 1,000,000 rows, 512 MiB");
  assert.equal(oss["Writes tables"], "yes, into /srv/out");
});

test("a failed check says why in words", () => {
  const other = { sameOrigin: false, origin: "https://plane.example.com" };
  const own = { sameOrigin: true, origin: HTTPS_PAGE.origin };
  const answered = (status: number, message = "nope") => Object.assign(new Error(message), { status });
  assert.match(probeFailure(answered(401), other), /needs a token, or refused this one/);
  assert.match(probeFailure(answered(403), other), /may not read/);
  assert.match(probeFailure(answered(404), other), /404/);
  assert.match(probeFailure(answered(503, "busy"), other), /503: busy/);
  assert.match(probeFailure(new TypeError("Failed to fetch"), other), /no CORS.*plane\.example\.com|plane\.example\.com.*no CORS/s);
  assert.match(probeFailure(new TypeError("Failed to fetch"), own), /this page's server/);
  assert.match(probeFailure(new SyntaxError("Unexpected token <"), own), /not as a Lakeleto server/);
  assert.match(probeFailure(Object.assign(new Error("t"), { name: "TimeoutError" }), own), /in time/);
});

test("an export is fetched with its token in a header, never sent in a link's address", () => {
  // No token to carry: the plain link, which streams.
  assert.equal(exportVia({ live: true, plane: false, token: false }), "link");
  // A token goes only in a header, on any server, so the export is fetched.
  assert.equal(exportVia({ live: true, plane: false, token: true }), "fetch");
  // A plane takes no token in an address, with or without one here.
  assert.equal(exportVia({ live: true, plane: true, token: true }), "fetch");
  assert.equal(exportVia({ live: true, plane: true, token: false }), "fetch");
  // The sample data is written by the page.
  assert.equal(exportVia({ live: false, plane: false, token: true }), "here");
});

test("the client's export address holds no token, and its download sends it in a header", async () => {
  const token = "t0k-distinctive-9f3";
  const client = new LakeletoHttpClient({ base: "http://127.0.0.1:8080/", token });
  const url = client.exportUrl({ path: "t.csv", fmt: "csv" })!;
  assert.ok(url.startsWith("http://127.0.0.1:8080/v1/export?"), url);
  assert.ok(!url.includes(token), url);

  // The browser's fetch, object URLs and link, stood in for, so no server or page is needed.
  const g = globalThis as Record<string, unknown>;
  const saved = { fetch: g.fetch, document: g.document, create: URL.createObjectURL, revoke: URL.revokeObjectURL };
  const asked: { url: string; headers: Record<string, string> }[] = [];
  const clicked: { href: string; download: string }[] = [];
  g.fetch = async (u: string, init: { headers: Record<string, string> }) => {
    asked.push({ url: u, headers: init.headers });
    return new Response("a\n1\n", { headers: { "content-disposition": 'attachment; filename="t.csv"' } });
  };
  g.document = {
    createElement: () => {
      const a = { href: "", download: "", click() { clicked.push({ href: a.href, download: a.download }); }, remove() {} };
      return a;
    },
    body: { appendChild() {} },
  };
  URL.createObjectURL = () => "blob:export";
  URL.revokeObjectURL = () => {};
  try {
    await client.download!({ path: "t.csv", fmt: "csv" });
  } finally {
    g.fetch = saved.fetch; g.document = saved.document;
    URL.createObjectURL = saved.create; URL.revokeObjectURL = saved.revoke;
  }
  assert.equal(asked.length, 1);
  assert.equal(asked[0].url, url);
  assert.equal(asked[0].headers.Authorization, `Bearer ${token}`);
  assert.deepEqual(clicked, [{ href: "blob:export", download: "t.csv" }]);
});
