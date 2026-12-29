import { randomUUID } from "node:crypto";
import type { Kysely } from "kysely";
import type postgres from "postgres";
import { afterAll, beforeAll, beforeEach, describe, expect, test } from "vitest";
import type { Database } from "../../../src/db/schema.js";
import { updateFlags } from "../../../src/protocol/message-sync.js";
import { getDatabaseUrl } from "../../setup/env.js";
import {
  connectPg,
  createTestDb,
  createTestSchema,
  dropTestSchema,
  truncateAll,
} from "../../setup/pg-helpers.js";
import { insertAccount, sealRow } from "../../setup/sealed-fixtures.js";
import { sealOf } from "../../setup/test-keys.js";

/**
 * A message is marked while a sync cycle already holds the server's older answer about it.
 * Written over the app's mark, that answer shows the message unmarked until the next cycle,
 * and whoever copies the row meanwhile copies it without the mark.
 */

let pgSql: postgres.Sql;
let db: Kysely<Database>;
let schema: string;
let accountId: string;
let folderId: string;
let messageId: string;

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
  messageId = randomUUID();
  await insertAccount(pgSql, { id: accountId, is_active: true, state: "active" });
  await pgSql`INSERT INTO folders ${pgSql(sealRow("folders", { id: folderId, account_id: accountId, imap_name: "INBOX", display_name: "Inbox", special_use: "inbox" }))}`;
  await pgSql`INSERT INTO messages ${pgSql(sealRow("messages", { id: messageId, account_id: accountId, folder_id: folderId, imap_uid: "100", subject: "Marked", from_addr: "from@test.local" }))}`;
});

const olderAnswer = () =>
  updateFlags(db, sealOf(accountId), folderId, [{ uid: 100, flags: new Set(["\\Seen"]) }], {
    yieldToQueued: true,
  });

async function marks() {
  const [row] = await pgSql`SELECT is_seen, is_flagged FROM messages WHERE id = ${messageId}`;
  return { ...row };
}

describe("an older answer of the server and a newer mark of the app", () => {
  test("a mark still on its way to the server stays", async () => {
    await pgSql`UPDATE messages SET is_flagged = true WHERE id = ${messageId}`;
    expect(await olderAnswer()).toBe(0);
    expect(await marks()).toEqual({ is_seen: false, is_flagged: true });
  });

  test("a mark committed while the answer waits for the row stays", async () => {
    let answered: Promise<number> | undefined;
    await pgSql.begin(async (trx) => {
      await trx`UPDATE messages SET is_flagged = true WHERE id = ${messageId}`;
      answered = olderAnswer();
      await expect
        .poll(async () => {
          const [{ waiting }] = await pgSql`
            SELECT count(*)::int AS waiting FROM pg_locks WHERE NOT granted`;
          return waiting;
        })
        .toBeGreaterThan(0);
    });
    expect(await answered).toBe(0);
    expect(await marks()).toEqual({ is_seen: false, is_flagged: true });
  });

  test("the server's answer counts again once the mark has arrived there", async () => {
    await pgSql`UPDATE messages SET is_flagged = true WHERE id = ${messageId}`;
    await pgSql`UPDATE sync_queue SET status = 'completed' WHERE message_id = ${messageId}`;
    expect(await olderAnswer()).toBe(1);
    expect(await marks()).toEqual({ is_seen: true, is_flagged: false });
  });
});
