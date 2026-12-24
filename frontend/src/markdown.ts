// A note's Markdown, read into a small tree that the app draws (notes.tsx).
//
// A note is untrusted text. A workspace bundle is a file someone sends, and on a shared server
// a note is opened by everyone the workspace is shared with, each signed in. So:
//
// - the tree has no node for markup. `<script>`, an `<img onerror>`, an entity: all of it is a
//   `text` node, which the app draws as text. Nothing here is ever handed to `innerHTML`;
// - a link is one only when `linkTarget` says so: into the workspace (`lakeleto:`), or to
//   `http:`, `https:` or `mailto:`, as the browser's own URL parser reads the scheme. Anything
//   else stays the text that was typed;
// - an image is not drawn. Opening a note must not call a third party on the reader's behalf.
//
// The subset is the one a person writes notes in: headings, paragraphs, lists, quotes, rules,
// fenced code, and inline code, emphasis and links. Pure, so `test/markdown.test.ts` runs it
// under Node.

export type LinkTarget =
  | { kind: "web"; href: string }
  | { kind: "query" | "note" | "run"; id: string }
  | { kind: "conn"; id: string; column?: string }
  | { kind: "table"; path: string };

export type Inline =
  | { t: "text"; text: string }
  | { t: "code"; text: string }
  | { t: "strong"; children: Inline[] }
  | { t: "em"; children: Inline[] }
  | { t: "link"; to: LinkTarget; children: Inline[] };

export type Block =
  | { t: "heading"; level: 1 | 2 | 3 | 4 | 5 | 6; children: Inline[] }
  | { t: "para"; children: Inline[] }
  | { t: "list"; ordered: boolean; items: Inline[][] }
  | { t: "quote"; children: Inline[] }
  | { t: "code"; lang: string; text: string }
  /** A saved query's or a past run's result, shown here (`liveblocks.ts` reads `info`). */
  | { t: "live"; info: string }
  | { t: "rule" };

const ID = "[A-Za-z0-9_.~-]+";
const INTO = new RegExp(`^lakeleto:(?:(query|note|run)/(${ID})|conn/(${ID})(?:#(.+))?|table/(.+))$`, "i");
const WEB = new Set(["http:", "https:", "mailto:"]);
const decoded = (s: string): string | null => { try { return decodeURIComponent(s); } catch { return null; } };

/** Where a link's address goes, or null when it is not one this app follows. */
export function linkTarget(href: string): LinkTarget | null {
  const into = INTO.exec(href.trim());
  if (into) {
    if (into[1]) return { kind: into[1].toLowerCase() as "query" | "note" | "run", id: into[2] };
    if (into[3]) {
      if (into[4] === undefined) return { kind: "conn", id: into[3] };
      const column = decoded(into[4]);
      return column === null ? null : { kind: "conn", id: into[3], column };
    }
    // A path, never an address with a scheme: a note comes from anyone and can label a link
    // anything, and a click must not make the server open a database or a bucket its writer
    // chose. Those are opened from a saved source, where the address is shown.
    // The scheme is looked for without the spaces and control characters in the way of it: this
    // must not depend on whether whatever reads the path next would strip them.
    const path = decoded(into[5]);
    // eslint-disable-next-line no-control-regex
    const bare = (path ?? "").replace(/[\s\u0000-\u001f\u007f]/g, "");
    return path && bare && !/^[A-Za-z][A-Za-z0-9+.-]*:\/\//.test(bare) ? { kind: "table", path } : null;
  }
  // The scheme is read by the parser the browser follows a link with, so what is allowed here
  // is what would be followed: it strips the whitespace and control characters a hand-written
  // check would have to know about.
  let url: URL;
  try { url = new URL(href); } catch { return null; }
  return WEB.has(url.protocol) ? { kind: "web", href: url.href } : null;
}

/** The text of inline nodes, marks dropped: a link's label, a heading's words. */
export function textOf(nodes: Inline[]): string {
  return nodes.map((n) => ("children" in n ? textOf(n.children) : n.text)).join("");
}

const isWord = (c: string | undefined) => c !== undefined && /[A-Za-z0-9]/.test(c);
const isSpace = (c: string | undefined) => c === undefined || /\s/.test(c);

/** How many closing marks an opening `*`, `_` or `[` looks past before it is taken for a plain
 *  character. Without a bound, a note with an opener at every word looks through all the rest
 *  from each one. */
const LOOKAHEAD = 8;

/** One line of text, read for code, emphasis and links. A note is read again at every keystroke
 *  and may be written to be slow, so the whole of it is read in about one pass: where a mark
 *  was last looked for, and what was found, is remembered, and a search that cannot succeed is
 *  not made twice. */
function inline(src: string, allowLinks = true): Inline[] {
  const out: Inline[] = [];
  let buf = "";
  const flush = () => { if (buf) { out.push({ t: "text", text: buf }); buf = ""; } };
  // For each mark: the last place it was looked for from, and where it was found. A later
  // search from anywhere between the two has the same answer.
  const seen = new Map<string, { from: number; at: number }>();
  const find = (mark: string, from: number): number => {
    const last = seen.get(mark);
    if (last && from >= last.from && (last.at < 0 || from <= last.at)) return last.at;
    const at = src.indexOf(mark, from);
    seen.set(mark, { from, at });
    return at;
  };
  let i = 0;
  while (i < src.length) {
    const c = src[i];
    if (c === "\\" && i + 1 < src.length && /[!-/:-@[-`{-~]/.test(src[i + 1])) { buf += src[i + 1]; i += 2; continue; }
    if (c === "`") {
      const end = find("`", i + 1);
      if (end > i + 1) { flush(); out.push({ t: "code", text: src.slice(i + 1, end) }); i = end + 1; continue; }
    } else if (c === "!" && src[i + 1] === "[") {
      // An image: shown as it was typed, never drawn.
      const close = closeOfLink(src, i + 1, find);
      if (close) { buf += src.slice(i, close.end); i = close.end; continue; }
    } else if (c === "[" && allowLinks) {
      const close = closeOfLink(src, i, find);
      if (close) {
        const to = linkTarget(close.href);
        if (to) { flush(); out.push({ t: "link", to, children: inline(close.label, false) }); }
        else buf += src.slice(i, close.end);
        i = close.end; continue;
      }
    } else if (c === "*" && src[i + 1] === "*") {
      const end = find("**", i + 2);
      if (end > i + 2 && !isSpace(src[i + 2]) && !isSpace(src[end - 1])) {
        flush(); out.push({ t: "strong", children: inline(src.slice(i + 2, end), allowLinks) }); i = end + 2; continue;
      }
      buf += "**"; i += 2; continue;
    } else if (c === "*" || c === "_") {
      // `_` marks only at the edge of a word, so a snake_case_name is left alone.
      const opens = !isSpace(src[i + 1]) && (c === "*" || !isWord(src[i - 1]));
      if (opens) {
        let end = find(c, i + 1);
        for (let looked = 0; end > 0 && (isSpace(src[end - 1]) || (c === "_" && isWord(src[end + 1]))); looked++) {
          end = looked < LOOKAHEAD ? find(c, end + 1) : -1;
        }
        if (end > i + 1) { flush(); out.push({ t: "em", children: inline(src.slice(i + 1, end), allowLinks) }); i = end + 1; continue; }
      }
    }
    buf += c; i++;
  }
  flush();
  return out;
}

/** Whether the character at `at` has an odd run of backslashes before it, as many as are looked at. */
function isEscaped(src: string, at: number): boolean {
  let n = 0;
  while (n < 32 && src[at - 1 - n] === "\\") n++;
  return n % 2 === 1;
}

/** For a `[` at `open`: its label, its address and where the whole `[label](address)` ends. */
function closeOfLink(src: string, open: number, find: (mark: string, from: number) => number): { label: string; href: string; end: number } | null {
  // A `]` that is escaped is part of the label: the link picker writes a name's brackets so.
  let mid = find("](", open + 1);
  for (let looked = 0; mid >= 0 && isEscaped(src, mid); looked++) mid = looked < LOOKAHEAD ? find("](", mid + 2) : -1;
  if (mid < 0 || find(")", mid + 2) < 0) return null;
  // The address runs to its closing bracket, counting the ones inside it: a wiki address has them.
  let depth = 0;
  const stop = Math.min(src.length, mid + 2 + 2048);
  for (let j = mid + 2; j < stop; j++) {
    if (src[j] === "(") depth++;
    else if (src[j] === ")") { if (depth === 0) return { label: src.slice(open + 1, mid), href: src.slice(mid + 2, j), end: j + 1 }; depth--; }
  }
  return null;
}

const FENCE = /^ {0,3}(`{3,}|~{3,})[ \t]*([^\s`]*)(.*)$/;
/** How far below its line a live block's closing fence is looked for. It holds nothing between, so
 *  one that is not closed by then is being typed, and is its line alone. */
const LIVE_LINES = 8;
const HEADING = /^ {0,3}(#{1,6})[ \t]+(.*)$/;
/** A heading's words: the line after its marks, without the closing `#`s some write. Done by
 *  hand and from the end, since a pattern for it reads a long run of spaces again and again. */
function headingText(rest: string): string {
  const t = rest.trimEnd();
  let k = t.length;
  while (k > 0 && t[k - 1] === "#") k--;
  return k < t.length && (k === 0 || t[k - 1] === " " || t[k - 1] === "\t") ? t.slice(0, k).trimEnd() : t;
}
const RULE = /^ {0,3}([-*_])(?:[ \t]*\1){2,}[ \t]*$/;
const QUOTE = /^ {0,3}>[ \t]?(.*)$/;
const ITEM = /^ {0,3}([-*+]|\d{1,9}[.)])[ \t]+(.*)$/;

/** A note's Markdown as blocks, in order. */
export function parseMarkdown(src: string): Block[] {
  const lines = src.replace(/\r\n?/g, "\n").split("\n");
  const out: Block[] = [];
  let para: string[] = [];
  const flush = () => { if (para.length) { out.push({ t: "para", children: inline(para.join(" ")) }); para = []; } };
  for (let i = 0; i < lines.length; i++) {
    const line = lines[i];
    const fence = FENCE.exec(line);
    if (fence) {
      flush();
      const mark = fence[1];
      const closes = (l: string) => { const t = l.trim(); return t.length >= mark.length && t === mark[0].repeat(t.length); };
      if (fence[2] === "lakeleto") {
        out.push({ t: "live", info: fence[3].trim() });
        for (let j = i + 1; j < lines.length && j <= i + LIVE_LINES; j++) if (closes(lines[j])) { i = j; break; }
        continue;
      }
      const body: string[] = [];
      for (i++; i < lines.length; i++) {
        if (closes(lines[i])) break;
        body.push(lines[i]);
      }
      out.push({ t: "code", lang: fence[2] || "", text: body.join("\n") });
      continue;
    }
    if (!line.trim()) { flush(); continue; }
    const heading = HEADING.exec(line);
    const words = heading ? headingText(heading[2]) : "";
    if (heading && words) { flush(); out.push({ t: "heading", level: heading[1].length as 1 | 2 | 3 | 4 | 5 | 6, children: inline(words) }); continue; }
    if (RULE.test(line)) { flush(); out.push({ t: "rule" }); continue; }
    if (QUOTE.test(line)) {
      flush();
      const quoted: string[] = [];
      for (; i < lines.length && QUOTE.test(lines[i]); i++) quoted.push(QUOTE.exec(lines[i])![1]);
      i--;
      out.push({ t: "quote", children: inline(quoted.join(" ")) });
      continue;
    }
    const first = ITEM.exec(line);
    if (first) {
      flush();
      const ordered = /\d/.test(first[1]);
      const items: string[] = [];
      for (; i < lines.length; i++) {
        const item = ITEM.exec(lines[i]);
        if (item && /\d/.test(item[1]) === ordered) items.push(item[2]);
        // A line set in under an item goes on with it.
        else if (!item && /^[ \t]+\S/.test(lines[i]) && items.length) items[items.length - 1] += " " + lines[i].trim();
        else break;
      }
      i--;
      out.push({ t: "list", ordered, items: items.map((t) => inline(t)) });
      continue;
    }
    para.push(line.trim());
  }
  flush();
  return out;
}
