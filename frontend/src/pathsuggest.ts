// pathsuggest — what the "Open a source" box offers as a path is typed: the folder typed so far,
// read through `/v1/list`, so the server's `--root` decides what can be seen, and that folder's
// entries whose names start with (then contain) what follows the last separator. PathInput.tsx
// draws it; test/pathsuggest.test.ts runs it under Node, which is why it imports only types.
import type { Entry } from "./api";

/** The folder to list for what is typed, and the part of a name typed after it. */
export interface PathQuery { dir: string; prefix: string; }

/** `typed` as a folder and a name begun in it. The folder is everything up to and including the
 *  last `/` or `\`. With no separator the name is in the server's own folder (`dir` is `""`,
 *  which `/v1/list` answers with `--root`, or the folder it was started in); an empty box lists
 *  that folder whole. */
export function splitTyped(typed: string): PathQuery {
  const i = Math.max(typed.lastIndexOf("/"), typed.lastIndexOf("\\"));
  return i < 0 ? { dir: "", prefix: typed } : { dir: typed.slice(0, i + 1), prefix: typed.slice(i + 1) };
}

/** Whether the box suggests for `typed`: a local path. A URI (`s3://…`, `postgres://…`) is left
 *  alone, since listing one reaches a network service, again for each folder typed. */
export const suggestsFor = (typed: string): boolean => !typed.includes("://");

/** A folder's entries that match `prefix`, ignoring case: names that start with it, then names
 *  that contain it, each in the listing's order, at most `max`. All of them for no prefix. */
export function matching(entries: Entry[], prefix: string, max = 50): Entry[] {
  const p = prefix.toLowerCase();
  if (!p) return entries.slice(0, max);
  const starts: Entry[] = [], contains: Entry[] = [];
  for (const e of entries) {
    const n = e.name.toLowerCase();
    if (n.startsWith(p)) starts.push(e);
    else if (n.includes(p)) contains.push(e);
  }
  return [...starts, ...contains].slice(0, max);
}

/** A path as the server printed it, without Windows' verbatim prefix (`\\?\C:\…`), as
 *  `displayPath` in api.ts writes it; repeated here so this file imports no code. */
const plain = (p: string) => p.replace(/^\\\\\?\\UNC\\/, "\\\\").replace(/^\\\\\?\\/, "");

/** The box's text once `e` is picked from the listing of what `typed` names: the folder as it was
 *  typed and the entry's name, so the path keeps the user's own form. From the server's own
 *  folder, where nothing was typed before the name, the entry's path as the server gives it. A
 *  folder ends in a separator, the one its path already uses, so its own entries list next. */
export function picked(typed: string, e: Entry): string {
  const { dir } = splitTyped(typed);
  const base = dir ? dir + e.name : plain(e.path);
  if (e.kind !== "dir") return base;
  const seps = base.match(/[\\/]/g);
  return base + (seps ? seps[seps.length - 1] : "/");
}

/** Whether a listing is of the folder `asked` named, so its entries' names can be joined to what
 *  was typed. Under `--root` the server names a folder from the root (protocol 1.13): `sub` for
 *  `/srv/data/sub/` or `./sub/`, and `.` for the root itself. A listing of another folder (a
 *  stand-in backend falls back to one it has) is not. */
export function listedFor(asked: string, listed: string): boolean {
  if (asked === "") return true;
  const norm = (p: string) => plain(p).replace(/\\/g, "/").replace(/(.)\/+$/, "$1");
  const a = norm(asked), l = norm(listed);
  // `.` is the server naming the folder asked as its root, however it was typed.
  if (a === l || l === ".") return true;
  const absolute = (p: string) => p.startsWith("/") || /^[A-Za-z]:\//.test(p);
  return !absolute(l) && a.endsWith("/" + l);
}

/** What a listing that failed says in the box: a path outside `--root` in words a user can act
 *  on, and anything else as the server said it. */
export function listingError(message: string): string {
  return /outside the server root/i.test(message)
    ? "Outside the folder this server can read (its --root)."
    : message;
}

/** The folder to list for a file that is open: the part of its path before the last separator.
 *  A name with no separator is in the server's own default folder, which is asked for as `""`:
 *  under `--root` a file at the top of the root is named that way (protocol 1.13). */
export function folderOf(path: string): string {
  const i = Math.max(path.lastIndexOf("/"), path.lastIndexOf("\\"));
  if (i < 0) return "";
  return i === 0 ? path.slice(0, 1) : path.slice(0, i);
}
