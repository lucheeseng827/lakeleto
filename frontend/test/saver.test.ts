// The guarded save loop the app runs for a workspace document and for a person's open tabs
// (src/saver.ts): one save at a time, each naming the version the server last gave, and a
// refused one merged with what is on screen and sent again. `npm test` runs this in
// lakeleto-ci.yml.
import assert from "node:assert/strict";
import { test } from "node:test";
import { makeSaver, Refused, type Held, type SaverOpts } from "../src/saver.ts";
import { GIVE_UP_AFTER } from "../src/wsmerge.ts";

/** A value that merges as a set of words: enough to see whose words survive. */
type Words = string[];
const union = (base: Words, mine: Words, theirs: Words) => {
  const gone = base.filter((w) => !mine.includes(w));
  const value = [...theirs.filter((w) => !gone.includes(w)), ...mine.filter((w) => !theirs.includes(w) && !base.includes(w))];
  const same = (a: Words, b: Words) => a.join() === b.join();
  return { value, toSave: !same(value, theirs), incoming: !same(value, mine), clashes: [] };
};

/** A server under compare-and-set, with each request held until the test lets it go. */
function rig(start: Words) {
  const server: Held<Words> = { value: start, version: 1 };
  const sent: { value: Words; version: number }[] = [];
  const gates: (() => void)[] = [];
  const r = {
    server, sent, screen: start as Words | null, shown: [] as { value: Words; incoming: boolean }[], failures: [] as string[],
    hold: false,
    /** Let the oldest held request reach the server. */
    release() { gates.shift()?.(); },
    opts: {
      read: () => r.screen,
      async send(value, version) {
        sent.push({ value, version });
        if (r.hold) await new Promise<void>((go) => gates.push(go));
        if (version !== server.version) throw new Refused<Words>({ value: server.value, version: server.version });
        server.value = value; server.version += 1;
        return server.version;
      },
      merge: union,
      show(value, told) { r.shown.push({ value, incoming: told.incoming }); r.screen = value; },
      same: (a, b) => a.join() === b.join(),
      failed(message) { r.failures.push(message); },
      sleep: async () => {},
    } satisfies SaverOpts<Words>,
  };
  return r;
}
const tick = () => new Promise((r) => setTimeout(r, 0));

test("the first content after a load is what is saved already; a change after it is sent on the held version", async () => {
  const r = rig(["a"]);
  const s = makeSaver(r.opts);
  s.reset({ value: ["a"], version: 1 });
  r.screen = ["a", "opened-on-load"];
  assert.equal(s.changed(), false, "what the load itself put on screen is not a change");
  assert.equal(await s.save(), true);
  assert.equal(r.sent.length, 0);
  r.screen = ["a", "opened-on-load", "b"];
  assert.equal(s.changed(), true);
  assert.equal(await s.save(), true);
  assert.deepEqual(r.sent, [{ value: ["a", "opened-on-load", "b"], version: 1 }]);
  assert.equal(s.held()?.version, 2);
  assert.equal(s.changed(), false);
  await s.save();
  assert.equal(r.sent.length, 1, "nothing changed, nothing sent");
  // A load that names what is saved: anything else on screen is a change at once.
  s.reset({ value: ["a"], version: 2 }, ["a"]);
  r.screen = ["a", "from-a-link"];
  assert.equal(s.changed(), true);
});

test("a save asked for while one is in flight waits, and names the version the first was given", async () => {
  const r = rig([]);
  const s = makeSaver(r.opts);
  s.reset({ value: [], version: 1 }, []);
  r.hold = true;
  r.screen = ["one"];
  const first = s.save();
  await tick();
  r.screen = ["one", "two"];
  const second = s.save(), third = s.save();
  await tick();
  assert.equal(r.sent.length, 1, "only one request is out");
  r.release(); await first; await tick();
  assert.deepEqual(r.sent[1], { value: ["one", "two"], version: 2 }, "not version 1, which its own first save replaced");
  r.release(); r.release();
  assert.equal(await second, true); assert.equal(await third, true);
  assert.deepEqual(r.server.value, ["one", "two"]);
  assert.equal(r.sent.length, 2, "the third found nothing left to send");
  assert.deepEqual(r.shown, [], "nothing was refused");
});

test("a refused save merges what is on screen now, shows it, and saves that on their version", async () => {
  const r = rig(["a"]);
  const s = makeSaver(r.opts);
  s.reset({ value: ["a"], version: 1 }, ["a"]);
  // Someone else saves first.
  r.server.value = ["a", "theirs"]; r.server.version = 2;
  r.hold = true;
  r.screen = ["a", "mine"];
  const done = s.save();
  await tick();
  r.screen = ["a", "mine", "typed-in-flight"];
  r.hold = false; r.release();
  assert.equal(await done, true);
  assert.deepEqual(r.sent.map((x) => x.version), [1, 2]);
  assert.deepEqual(r.server.value, ["a", "theirs", "mine", "typed-in-flight"]);
  assert.deepEqual(r.shown, [{ value: ["a", "theirs", "mine", "typed-in-flight"], incoming: true }]);
  assert.equal(s.changed(), false);
  assert.deepEqual(r.failures, []);
});

test("a refusal with nothing of mine left to carry shows theirs and sends nothing more", async () => {
  const r = rig(["a", "b"]);
  const s = makeSaver(r.opts);
  s.reset({ value: ["a", "b"], version: 1 }, ["a", "b"]);
  // I close `b`; they closed it too, and saved first.
  r.server.value = ["a"]; r.server.version = 2;
  r.screen = ["a"];
  assert.equal(await s.save(), true);
  assert.equal(r.sent.length, 1);
  assert.equal(s.held()?.version, 2);
  assert.equal(s.changed(), false, "what is on screen is what the server holds");
});

test("a load while a save is in flight is not disturbed by that save's answer", async () => {
  const r = rig(["old"]);
  const s = makeSaver(r.opts);
  s.reset({ value: ["old"], version: 1 }, ["old"]);
  r.hold = true;
  r.screen = ["old", "edit"];
  const done = s.save();
  await tick();
  // Another workspace is opened before the answer comes.
  s.reset({ value: ["other"], version: 40 }, ["other"]);
  r.screen = ["other"];
  r.hold = false; r.release();
  await done;
  assert.deepEqual(s.held(), { value: ["other"], version: 40 });
  assert.equal(s.changed(), false);
  assert.deepEqual(r.shown, []);
});

test("refused every time, it stops and says so; any other failure is said once, and a later save still works", async () => {
  const r = rig(["a"]);
  const s = makeSaver({
    ...r.opts,
    // Something keeps writing: every save finds the server one version on.
    async send(value, version) {
      r.sent.push({ value, version });
      r.server.version += 1; r.server.value = [...r.server.value, `w${r.server.version}`];
      throw new Refused<Words>({ value: r.server.value, version: r.server.version });
    },
  });
  s.reset({ value: ["a"], version: 1 }, ["a"]);
  r.screen = ["a", "mine"];
  assert.equal(await s.save(), false);
  assert.equal(r.sent.length, GIVE_UP_AFTER);
  assert.equal(r.failures.length, 1);
  assert.match(r.failures[0], /keeps changing/);
  assert.ok(r.screen!.includes("mine"), "my change is still on screen");
  assert.equal(s.changed(), true, "and still to be saved");

  const q = rig(["a"]);
  let down = true;
  const t = makeSaver({ ...q.opts, async send(v, ver) { if (down) throw new Error("HTTP 503"); return q.opts.send(v, ver); } });
  t.reset({ value: ["a"], version: 1 }, ["a"]);
  q.screen = ["a", "b"];
  assert.equal(await t.save(), false);
  assert.deepEqual(q.failures, ["HTTP 503"]);
  down = false;
  assert.equal(await t.save(), true);
  assert.deepEqual(q.server.value, ["a", "b"]);
});

test("with nothing loaded, or nothing on screen, there is nothing to save", async () => {
  const r = rig(["a"]);
  const s = makeSaver(r.opts);
  assert.equal(s.changed(), false);
  assert.equal(await s.save(), true);
  s.reset({ value: ["a"], version: 1 }, ["a"]);
  r.screen = null;
  assert.equal(s.changed(), false);
  assert.equal(await s.save(), true);
  assert.equal(r.sent.length, 0);
});

// ---- looking at what the server holds without having anything to save (`pull`) ----

/** `rig`, with a `fetch` that reads the rig's server. */
function pulling(start: Words) {
  const r = rig(start);
  const fetched: number[] = [];
  const opts: SaverOpts<Words> = { ...r.opts, async fetch() { fetched.push(r.server.version); return { value: r.server.value, version: r.server.version }; } };
  return { r, fetched, s: makeSaver(opts) };
}

test("a look at an unchanged server changes nothing and sends nothing", async () => {
  const { r, s, fetched } = pulling(["a"]);
  s.reset({ value: ["a"], version: 1 }, ["a"]);
  await s.pull();
  assert.deepEqual(fetched, [1]);
  assert.deepEqual(r.shown, []); assert.equal(r.sent.length, 0);
  assert.equal(s.changed(), false);
});

test("someone else's change is shown without my saving anything, and my next save names their version", async () => {
  const { r, s } = pulling(["a"]);
  s.reset({ value: ["a"], version: 1 }, ["a"]);
  r.server.value = ["a", "theirs"]; r.server.version = 7;
  await s.pull();
  assert.deepEqual(r.shown, [{ value: ["a", "theirs"], incoming: true }]);
  assert.equal(r.sent.length, 0, "there was nothing of mine to send");
  assert.equal(s.held()?.version, 7);
  assert.equal(s.changed(), false);
  r.screen = ["a", "theirs", "mine"];
  assert.equal(await s.save(), true);
  assert.deepEqual(r.sent, [{ value: ["a", "theirs", "mine"], version: 7 }], "taken at once: no refusal to merge");
});

test("a look while I have something unsaved keeps it on screen and still to be saved", async () => {
  const { r, s } = pulling(["a"]);
  s.reset({ value: ["a"], version: 1 }, ["a"]);
  r.screen = ["a", "typed-not-yet-saved"];
  r.server.value = ["a", "theirs"]; r.server.version = 2;
  await s.pull();
  assert.deepEqual(r.screen, ["a", "theirs", "typed-not-yet-saved"], "a plain overwrite would have lost what I typed");
  assert.equal(s.changed(), true);
  assert.equal(r.sent.length, 0, "a look never sends");
  assert.equal(await s.save(), true);
  assert.deepEqual(r.sent, [{ value: ["a", "theirs", "typed-not-yet-saved"], version: 2 }]);
  assert.equal(r.shown.length, 1, "and the save was not refused");
});

test("a look waits for a save in flight, and an answer from before a reload is dropped", async () => {
  const { r, s, fetched } = pulling([]);
  s.reset({ value: [], version: 1 }, []);
  r.hold = true; r.screen = ["one"];
  const saving = s.save();
  await tick();
  const looking = s.pull();
  await tick();
  assert.deepEqual(fetched, [], "not while the save is out: its answer would be about a version already replaced");
  r.hold = false; r.release(); await saving; await looking;
  assert.deepEqual(fetched, [2]);
  assert.deepEqual(r.shown, [], "the server holds what I just saved");

  // A look whose answer arrives after another workspace was opened says nothing about it.
  let answer!: (h: Held<Words>) => void;
  const q = rig(["old"]);
  const t = makeSaver({ ...q.opts, fetch: () => new Promise<Held<Words>>((go) => { answer = go; }) });
  t.reset({ value: ["old"], version: 1 }, ["old"]);
  const late = t.pull();
  await tick();
  t.reset({ value: ["other"], version: 40 }, ["other"]); q.screen = ["other"];
  answer({ value: ["old", "changed"], version: 2 });
  await late;
  assert.deepEqual(t.held(), { value: ["other"], version: 40 });
  assert.deepEqual(q.shown, []);
});

test("a look that fails says nothing, and one with nowhere to look does nothing", async () => {
  const r = rig(["a"]);
  const s = makeSaver({ ...r.opts, fetch: async () => { throw new Error("offline"); } });
  s.reset({ value: ["a"], version: 1 }, ["a"]);
  await s.pull();
  assert.deepEqual(r.failures, [], "being offline for a moment is not an error to show");
  const plain = makeSaver(r.opts);
  plain.reset({ value: ["a"], version: 1 }, ["a"]);
  await plain.pull();
  assert.deepEqual(r.shown, []);
});

test("an edit taken back to what was last saved is still sent after a merge kept it on screen", async () => {
  // I add `mine`; a look merges `theirs` in. I then undo to exactly what I had saved before
  // either: that is a change from what the server now holds, and must be sent.
  const { r, s } = pulling(["a"]);
  s.reset({ value: ["a"], version: 1 }, ["a"]);
  r.screen = ["a", "mine"];
  r.server.value = ["a", "theirs"]; r.server.version = 2;
  await s.pull();
  assert.deepEqual(r.screen, ["a", "theirs", "mine"]);
  r.screen = ["a"];
  assert.equal(s.changed(), true, "the server holds `theirs`, which the screen no longer shows");
  assert.equal(await s.save(), true);
  assert.deepEqual(r.server.value, ["a"]);
  // And back to exactly what the server holds is no change.
  assert.equal(s.changed(), false);
});

test("the same after a save that was refused and then failed", async () => {
  const r = rig(["a"]);
  let n = 0;
  const s = makeSaver<Words>({ ...r.opts, async send(value, version) {
    n++;
    if (n === 1) throw new Refused<Words>({ value: ["a", "theirs"], version: 2 });
    if (n === 2) throw new Error("HTTP 503");
    return r.opts.send(value, version);
  } });
  s.reset({ value: ["a"], version: 1 }, ["a"]);
  r.server.value = ["a", "theirs"]; r.server.version = 2;
  r.screen = ["a", "mine"];
  assert.equal(await s.save(), false);
  r.screen = ["a"];
  assert.equal(s.changed(), true);
  assert.equal(await s.save(), true);
  assert.deepEqual(r.server.value, ["a"]);
});
