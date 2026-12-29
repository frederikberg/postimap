import type { Kysely, RawBuilder } from "kysely";
import { sql } from "kysely";
import type { Database } from "./schema.js";

export interface SyncWriterOptions {
  /**
   * Marks the transaction as the initial full sync of a folder. The events trigger
   * suppresses per-row message notifications while this is set; the caller is
   * responsible for flipping `folders.initial_sync_done` (also via this helper) once the
   * folder's backfill completes, which fires the single sync_complete event instead.
   */
  backfill?: boolean;
  /**
   * Marks the journal lines of the transaction as being about mail mirrored again after the
   * server renumbered its folder, so that a consumer does not announce it as new.
   */
  replay?: boolean;
  /** The transaction only moves values to another key: nothing about the rows changed. */
  rekey?: boolean;
}

/**
 * Runs `fn` inside a transaction with `postimap.writer = 'sync'` set for its duration.
 * This is how every sync-engine write identifies itself to the database: outbound
 * enqueue triggers skip writes made this way, and the postimap_events NOTIFY payloads
 * report them with origin "sync" instead of "app".
 *
 * `SET LOCAL` resets at COMMIT/ROLLBACK, so it never leaks onto the next query on a
 * pooled connection.
 */
export async function withSyncWriter<T>(
  db: Kysely<Database>,
  fn: (trx: Kysely<Database>) => Promise<T>,
  options: SyncWriterOptions = {},
): Promise<T> {
  return db.transaction().execute(async (trx) => {
    await sql`SET LOCAL postimap.writer = 'sync'`.execute(trx);
    if (options.backfill) {
      await sql`SET LOCAL postimap.backfill = 'on'`.execute(trx);
    }
    if (options.replay) {
      await sql`SET LOCAL postimap.replay = 'on'`.execute(trx);
    }
    if (options.rekey) {
      await sql`SET LOCAL postimap.rekey = 'on'`.execute(trx);
    }
    return fn(trx);
  });
}

/** A list of hashes as a `bytea[]` parameter. */
export function hashArray(hashes: Buffer[]): RawBuilder<Buffer[]> {
  return sql<
    Buffer[]
  >`${`{${hashes.map((hash) => `"\\\\x${hash.toString("hex")}"`).join(",")}}`}::bytea[]`;
}
