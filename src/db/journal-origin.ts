import { type Kysely, sql } from "kysely";
import { createLogger } from "../util/logger.js";
import type { Database } from "./schema.js";

const log = createLogger("journal-origin");

/**
 * Starts the journal afresh when its lines were written by another database server, as after
 * loading a dump into a new one. A line is ordered by its transaction's number, and the new
 * server counts from the beginning: readers would find every new line before their position,
 * or the old lines after it, weeks later. Every reader is told `gap` or `stale` once and
 * compares its own state with the tables.
 *
 * A line this server wrote is never beyond the next number it will give out.
 *
 * @returns whether the journal was started afresh
 */
export async function restartForeignJournal(db: Kysely<Database>): Promise<boolean> {
  const foreign = await db.transaction().execute(async (trx) => {
    const { rows } = await sql<{ foreign: boolean }>`
      SELECT EXISTS (SELECT 1 FROM journal WHERE xid >= next.xid)
          OR EXISTS (SELECT 1 FROM journal_floors WHERE xid >= next.xid) AS foreign
      FROM (SELECT pg_snapshot_xmax(pg_current_snapshot())::text::bigint AS xid) next
    `.execute(trx);
    if (!rows[0].foreign) return false;
    await sql`DELETE FROM journal`.execute(trx);
    await sql`DELETE FROM journal_floors`.execute(trx);
    // Below this floor every earlier position reads as a gap.
    await sql`
      INSERT INTO journal_floors (account_id, xid, seq)
      SELECT account.id, now.xid, now.seq
      FROM (SELECT id FROM accounts UNION ALL SELECT id FROM dav_accounts) account, journal_now() now
    `.execute(trx);
    return true;
  });
  if (foreign) {
    log.warn("The journal came from another database server: it starts afresh, readers compare");
  }
  return foreign;
}
