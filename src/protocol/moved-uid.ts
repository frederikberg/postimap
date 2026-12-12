import type { Kysely } from "kysely";
import { sql } from "kysely";
import type { Database } from "../db/schema.js";
import { withSyncWriter } from "../db/writer.js";

export interface MovedUid {
  messageId: string;
  uid: number;
}

/**
 * Give each moved message the UID the server holds it under in its destination folder.
 *
 * A server that files messages under labels answers a move into a label the message already
 * carries with the UID it had there, so the mirror may already hold a row for that UID: the
 * copy it mirrored before the consumer's move. Writing the UID onto the moved row would then
 * break `UNIQUE (folder_id, imap_uid)`. The row that already has the UID is the mirror of the
 * server's message, so the moved row is its duplicate and is marked expunged; the
 * destination ends with one live row for the message.
 *
 * Returns the ids of the moved rows that were folded into an existing row.
 */
export async function settleMovedUids(db: Kysely<Database>, moved: MovedUid[]): Promise<string[]> {
  if (moved.length === 0) return [];
  const values = sql.join(moved.map((m) => sql`(${m.messageId}::uuid, ${String(m.uid)}::bigint)`));

  return withSyncWriter(db, async (trx) => {
    await sql`
      UPDATE messages AS m
      SET imap_uid = v.uid
      FROM (VALUES ${values}) AS v(id, uid)
      WHERE m.id = v.id
        AND NOT EXISTS (
          SELECT 1 FROM messages o
          WHERE o.folder_id = m.folder_id AND o.imap_uid = v.uid AND o.id <> m.id
        )
    `.execute(trx);

    const folded = await sql<{ id: string }>`
      UPDATE messages AS m
      SET expunged_at = now()
      FROM (VALUES ${values}) AS v(id, uid)
      WHERE m.id = v.id AND m.imap_uid IS NULL AND m.expunged_at IS NULL
      RETURNING m.id
    `.execute(trx);
    return folded.rows.map((r) => r.id);
  });
}
