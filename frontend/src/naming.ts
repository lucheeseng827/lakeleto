// Names the web app picks or keeps for what a person names: kept apart from the components so
// they are tested without a browser.

/** The name a new workspace starts with: "Workspace", or the first "Workspace N" none has. Names
 * are compared as a person reads them, ignoring case and spaces at either end. */
export function nextWorkspaceName(names: readonly string[]): string {
  const taken = new Set(names.map((n) => n.trim().toLowerCase()));
  if (!taken.has("workspace")) return "Workspace";
  for (let n = 2; ; n++) if (!taken.has(`workspace ${n}`)) return `Workspace ${n}`;
}

/** What an edit of a name leaves: what was typed, trimmed; or, when nothing was, or the edit was
 * dropped (`null`), the name it had. */
export function editedName(typed: string | null, before: string): string {
  const t = typed?.trim();
  return t ? t : before;
}

/** A saved query's name typed as `folder/name`: the folder before the last `/`, when there is
 * one with something after it. `null` for nothing typed. */
export function folderAndName(typed: string | null): { folder: string | null; name: string } | null {
  const s = typed?.trim();
  if (!s) return null;
  const slash = s.lastIndexOf("/");
  const folder = slash > 0 ? s.slice(0, slash).trim() : null;
  const name = slash > 0 ? s.slice(slash + 1).trim() || s : s;
  return { folder: folder || null, name };
}
