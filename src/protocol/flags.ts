import type { AccountSeal } from "../keys/account-seal.js";
import { sanitizeNulBytesDeep } from "../util/sanitize.js";

const SYSTEM_FLAGS = new Set([
  "\\Seen",
  "\\Flagged",
  "\\Answered",
  "\\Draft",
  "\\Deleted",
  "\\Recent",
]);

/** A server's flag set as the readable mark columns of `messages`. */
export function markColumns(flags: ReadonlySet<string>) {
  return {
    is_seen: flags.has("\\Seen"),
    is_flagged: flags.has("\\Flagged"),
    is_answered: flags.has("\\Answered"),
    is_draft: flags.has("\\Draft"),
    is_deleted: flags.has("\\Deleted"),
  };
}

/** The keywords of a flag set, sealed, with the hashes they are compared by. */
export function sealKeywords(seal: AccountSeal, flags: ReadonlySet<string>) {
  const keywords = sanitizeNulBytesDeep([...flags].filter((f) => !SYSTEM_FLAGS.has(f)));
  return {
    keywords: seal.sealList("message.keywords", keywords),
    hashes: seal.keywordHashes(keywords),
  };
}
