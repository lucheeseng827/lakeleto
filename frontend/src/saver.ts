// The guarded save loop, once, for everything the app keeps on a server under a version: the
// workspace document, and a person's open tabs (protocol 1.15 and 1.16).
//
// - One save at a time. A second sent while the first is in flight would name the version the
//   first is about to replace, and be refused by the app's own save.
// - Each save names the version the server last gave, so it cannot replace a change the app
//   has not seen.
// - A refused save is merged with what is on screen *now* (what was typed while it was in
//   flight is the person's too), shown, and sent again on the version the refusal carried.
// - The answer to a save started before a reload is dropped: it is about something else.
// - A look at the server with nothing to save (`pull`) goes through the same merge. What someone
//   else changed is shown, and what is on screen and not yet saved stays there, still to save.
//   A plain "load it again" would replace what was being typed.
//
// It holds no React and no network, so `test/saver.test.ts` runs it under Node.
import { GIVE_UP_AFTER, retryDelay } from "./wsmerge.ts";

/** What the server holds: a value, and the version a save of it must name. */
export interface Held<T> { value: T; version: number }

/** What `send` throws when the server refused a save as stale: what it holds instead. */
export class Refused<T> extends Error {
  current: Held<T>;
  constructor(current: Held<T>) {
    super("refused: the server holds a later version");
    this.name = "Refused";
    this.current = current;
  }
}

export interface SaverOpts<T> {
  /** What is on screen now, written the way it is saved. Null when there is nothing to save. */
  read(): T | null;
  /** Send `value`, naming `version`. Resolves to the version the server gave it; throws
   *  {@link Refused} when the server is no longer at `version`. */
  send(value: T, version: number): Promise<number>;
  /** Carry `mine` onto `theirs`, where `base` is what both last agreed on. */
  merge(base: T, mine: T, theirs: T): { value: T; toSave: boolean; incoming: boolean; clashes: string[] };
  /** Put a merged value on screen. `read()` must give it back afterwards. */
  show(value: T, told: { incoming: boolean; clashes: string[] }): void;
  same(a: T, b: T): boolean;
  /** A save failed, or was refused too many times running. Said once per save. */
  failed(message: string): void;
  busy?(on: boolean): void;
  sleep?(ms: number): Promise<void>;
  /** What the server holds now, for {@link Saver.pull}. Left out, a pull does nothing. */
  fetch?(): Promise<Held<T>>;
}

export interface Saver<T> {
  /** A load: the server holds `held` (null: nothing is loaded). `saved` is what counts as saved
   *  already; left out, whatever is on screen at the first `changed()` is, so that what a load
   *  itself opens is not sent as a change. */
  reset(held: Held<T> | null, saved?: T): void;
  /** Whether what is on screen is something the server has not taken. */
  changed(): boolean;
  /** Save what is on screen if the server does not have it. Resolves to whether it now does.
   *  Called while a save runs, it waits for that one and then saves again. */
  save(): Promise<boolean>;
  /** Look at what the server holds. If it has moved on, what is there is merged with what is
   *  on screen and shown; nothing is sent. Takes its turn with saves, and says nothing when it
   *  fails: a moment offline is not an error to show. */
  pull(): Promise<void>;
  held(): Held<T> | null;
}

export function makeSaver<T>(o: SaverOpts<T>): Saver<T> {
  let held: Held<T> | null = null;
  let saved: T | undefined;
  let load = 0;
  let running: Promise<boolean> | null = null;
  const sleep = o.sleep ?? ((ms: number) => new Promise<void>((r) => setTimeout(r, ms)));

  const once = async (): Promise<boolean> => {
    const mine = load;
    let value = o.read();
    if (value === null || held === null) return true;
    if (saved !== undefined && o.same(value, saved)) return true;
    o.busy?.(true);
    try {
      for (let refusals = 0; ; refusals++) {
        const base: Held<T> = held!;
        try {
          const version = await o.send(value, base.version);
          if (mine !== load) return true;
          held = { value, version };
          saved = value;
          return true;
        } catch (e) {
          if (!(e instanceof Refused)) throw e;
          if (mine !== load) return true;
          const now = o.read();
          if (now === null) return true;
          const theirs = (e as Refused<T>).current;
          const m = o.merge(base.value, now, theirs.value);
          held = theirs;
          o.show(m.value, { incoming: m.incoming, clashes: m.clashes });
          // What counts as saved is what the server holds now, not what it held before: an edit
          // taken back to the older value is a change from this one.
          saved = m.toSave ? theirs.value : m.value;
          if (!m.toSave) return true;
          if (refusals + 1 >= GIVE_UP_AFTER) {
            throw new Error("it keeps changing somewhere else, so the save was refused each time. Your changes are still here, and are sent again with your next one.");
          }
          value = m.value;
          await sleep(retryDelay(refusals));
          if (mine !== load) return true;
        }
      }
    } finally { o.busy?.(false); }
  };

  const look = async (): Promise<boolean> => {
    if (!o.fetch || held === null) return true;
    const mine = load;
    const theirs = await o.fetch();
    if (mine !== load || held === null || theirs.version === held.version) return true;
    const now = o.read();
    if (now === null) return true;
    const m = o.merge(held.value, now, theirs.value);
    held = theirs;
    o.show(m.value, { incoming: m.incoming, clashes: m.clashes });
    // With nothing of mine in it, what is shown is what the server holds. Otherwise what was
    // unsaved still is, and the next save names their version, so it is not refused.
    saved = m.toSave ? theirs.value : m.value;
    return true;
  };

  /** One thing at a time: a save, or a look. Each waits for the one before it. */
  const inTurn = (what: () => Promise<boolean>, failed: (message: string) => void): Promise<boolean> => {
    if (running) return running.then(() => inTurn(what, failed));
    const p: Promise<boolean> = what()
      .catch((e) => { failed((e as Error).message); return false; })
      .finally(() => { if (running === p) running = null; });
    running = p;
    return p;
  };
  const save = (): Promise<boolean> => inTurn(once, o.failed);

  return {
    reset(h, s) { load++; held = h; saved = s; },
    changed() {
      const value = o.read();
      if (value === null || held === null) return false;
      if (saved === undefined) { saved = value; return false; }
      return !o.same(value, saved);
    },
    save,
    pull: async () => { await inTurn(look, () => {}); },
    held: () => held,
  };
}
