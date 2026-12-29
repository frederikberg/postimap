import { randomUUID } from "node:crypto";
import type { Kysely } from "kysely";
import type postgres from "postgres";
import { afterAll, beforeAll, beforeEach, describe, expect, test } from "vitest";
import type { Database } from "../../../src/db/schema.js";
import { resolveThreadId } from "../../../src/protocol/threading.js";
import {
  connectPg,
  createTestDb,
  createTestSchema,
  dropTestSchema,
  getDatabaseUrl,
  truncateAll,
} from "../../setup/pg-helpers.js";
import { insertAccount, sealRow } from "../../setup/sealed-fixtures.js";
import { sealOf } from "../../setup/test-keys.js";

let pgSql: postgres.Sql;
let schema: string;
let db: Kysely<Database>;
let accountId: string;
let folderId: string;

beforeAll(async () => {
  const bootstrapSql = connectPg();
  schema = await createTestSchema(bootstrapSql);
  await bootstrapSql.end();
  pgSql = connectPg(schema);
  db = createTestDb(getDatabaseUrl(schema));
});

afterAll(async () => {
  if (db) await db.destroy();
  if (pgSql && schema) {
    await dropTestSchema(pgSql, schema);
    await pgSql.end();
  }
});

beforeEach(async () => {
  await truncateAll(pgSql);

  accountId = randomUUID();
  folderId = randomUUID();

  await insertAccount(pgSql, { id: accountId, is_active: true, state: "active" });

  await pgSql`INSERT INTO folders ${pgSql(sealRow("folders", { id: folderId, account_id: accountId, imap_name: "INBOX", display_name: "Inbox", special_use: "inbox" }))}`;
});

async function insertMessage(messageId: string, threadId?: string): Promise<string> {
  const rows = threadId
    ? await pgSql`INSERT INTO messages ${pgSql(sealRow("messages", { account_id: accountId, folder_id: folderId, imap_uid: Math.floor(Math.random() * 1_000_000), message_id: messageId, thread_id: threadId }))} RETURNING thread_id`
    : await pgSql`INSERT INTO messages ${pgSql(sealRow("messages", { account_id: accountId, folder_id: folderId, imap_uid: Math.floor(Math.random() * 1_000_000), message_id: messageId }))} RETURNING thread_id`;
  return rows[0].thread_id;
}

function hashesOf(...ids: string[]): Buffer[] {
  return ids.map((id) => sealOf(accountId).hash("message.message_id", id));
}

describe("resolveThreadId", () => {
  test("no references or in_reply_to starts a new thread", async () => {
    const threadId = await db
      .transaction()
      .execute((trx) => resolveThreadId(trx, accountId, hashesOf()));
    expect(threadId).toBeTruthy();

    const other = await db
      .transaction()
      .execute((trx) => resolveThreadId(trx, accountId, hashesOf()));
    expect(other).not.toBe(threadId);
  });

  test("in_reply_to matching an existing message joins its thread", async () => {
    const parentThreadId = await insertMessage("<parent@test.local>");

    const threadId = await db
      .transaction()
      .execute((trx) => resolveThreadId(trx, accountId, hashesOf("<parent@test.local>")));

    expect(threadId).toBe(parentThreadId);
  });

  test("resolves via whichever referenced ancestor is actually known, ignoring the rest", async () => {
    const parentThread = await insertMessage("<parent@test.local>");

    // <grandparent@test.local> was never synced -- only <parent@test.local> matches.
    const threadId = await db
      .transaction()
      .execute((trx) =>
        resolveThreadId(
          trx,
          accountId,
          hashesOf("<grandparent@test.local>", "<parent@test.local>"),
        ),
      );

    expect(threadId).toBe(parentThread);
  });

  test("no matching ancestor found in references or in_reply_to starts a new thread", async () => {
    await insertMessage("<unrelated@test.local>");

    const threadId = await db
      .transaction()
      .execute((trx) =>
        resolveThreadId(
          trx,
          accountId,
          hashesOf("<nowhere@test.local>", "<also-nowhere@test.local>"),
        ),
      );

    const unrelatedRow = await pgSql`
      SELECT thread_id FROM messages WHERE message_id_hash = ${hashesOf("<unrelated@test.local>")[0]}
    `;
    expect(threadId).not.toBe(unrelatedRow[0].thread_id);
  });

  test("a different account's message with the same message_id is never matched", async () => {
    const otherAccountId = randomUUID();
    const otherFolderId = randomUUID();
    await insertAccount(pgSql, { id: otherAccountId, is_active: true, state: "active" });
    await pgSql`INSERT INTO folders ${pgSql(sealRow("folders", { id: otherFolderId, account_id: otherAccountId, imap_name: "INBOX" }))}`;
    await pgSql`INSERT INTO messages ${pgSql(sealRow("messages", { account_id: otherAccountId, folder_id: otherFolderId, imap_uid: 1, message_id: "<shared-id@test.local>" }))}`;

    const threadId = await db
      .transaction()
      .execute((trx) => resolveThreadId(trx, accountId, hashesOf("<shared-id@test.local>")));

    const otherRow = await pgSql`
      SELECT thread_id FROM messages WHERE account_id = ${otherAccountId}
    `;
    expect(threadId).not.toBe(otherRow[0].thread_id);
  });

  test("a message bridging two existing threads merges them onto the older thread", async () => {
    const threadAId = await insertMessage("<a1@test.local>");
    // Ensure thread A is strictly older than thread B for a deterministic "adopt the older" check.
    await pgSql`UPDATE messages SET created_at = now() - interval '1 hour' WHERE message_id_hash = ${hashesOf("<a1@test.local>")[0]}`;

    const threadBId = await insertMessage("<b1@test.local>");
    expect(threadBId).not.toBe(threadAId);

    // A message referencing both threads' messages should merge B onto A (the older one).
    const canonical = await db
      .transaction()
      .execute((trx) =>
        resolveThreadId(trx, accountId, hashesOf("<a1@test.local>", "<b1@test.local>")),
      );

    expect(canonical).toBe(threadAId);

    const bRowAfterMerge = await pgSql`
      SELECT thread_id FROM messages WHERE message_id_hash = ${hashesOf("<b1@test.local>")[0]}
    `;
    expect(bRowAfterMerge[0].thread_id).toBe(threadAId);
  });
});
