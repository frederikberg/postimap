import { createHash, randomBytes, randomUUID } from "node:crypto";
import type postgres from "postgres";

/**
 * Stand-ins for what the services write into sealed, hash and digest columns. They have
 * the right form and open with no key: a schema test needs the form only.
 */
export function sealedLike(content: string): Buffer {
  return Buffer.concat([Buffer.from("a55e01", "hex"), randomBytes(36), Buffer.from(content)]);
}

export function hashLike(content: string): Buffer {
  return createHash("sha256").update(content).digest().subarray(0, 16);
}

export function digestLike(content: string): Buffer {
  return createHash("sha256").update(content).digest();
}

export interface MailFixture {
  holderId: string;
  accountId: string;
  folderId: string;
  otherFolderId: string;
}

/** A key holder, a mail account with its two keys, and two folders as the sync service writes them. */
export async function seedMailAccount(sql: postgres.Sql): Promise<MailFixture> {
  const fixture = {
    holderId: randomUUID(),
    accountId: randomUUID(),
    folderId: randomUUID(),
    otherFolderId: randomUUID(),
  };
  await sql`INSERT INTO key_holders (id, generation, key_id) VALUES (${fixture.holderId}, 1, 'key-1')`;
  await sql`
    INSERT INTO accounts (id, key_holder_id, name, connection)
    VALUES (${fixture.accountId}, ${fixture.holderId}, ${sealedLike("name")}, ${sealedLike("connection")})
  `;
  await sql`
    INSERT INTO account_keys (account_id, purpose, key_id, wrap_id, wrapped)
    VALUES (${fixture.accountId}, 'seal', ${randomBytes(8)}, ${`${fixture.accountId}/seal`}, ${randomBytes(48)}),
           (${fixture.accountId}, 'lookup', NULL, ${`${fixture.accountId}/lookup`}, ${randomBytes(48)})
  `;
  await sql.begin(async (tx) => {
    await tx`SET LOCAL postimap.writer = 'sync'`;
    await tx`
      INSERT INTO folders (id, account_id, imap_name, imap_name_hash, special_use)
      VALUES (${fixture.folderId}, ${fixture.accountId}, ${sealedLike("INBOX")}, ${hashLike("INBOX")}, 'inbox'),
             (${fixture.otherFolderId}, ${fixture.accountId}, ${sealedLike("Archive")}, ${hashLike("Archive")}, 'archive')
    `;
  });
  return fixture;
}

/** One message as the sync service mirrors it, outside a first backfill. */
export async function seedMessage(
  sql: postgres.Sql,
  fixture: MailFixture,
  uid: number,
): Promise<string> {
  const id = randomUUID();
  await sql.begin(async (tx) => {
    await tx`SET LOCAL postimap.writer = 'sync'`;
    await tx`
      INSERT INTO messages (id, account_id, folder_id, imap_uid, msg_key, envelope)
      VALUES (${id}, ${fixture.accountId}, ${fixture.folderId}, ${uid}, ${hashLike(`message ${uid}`)},
              ${sealedLike(`envelope ${uid}`)})
    `;
  });
  return id;
}
