import { randomUUID } from "node:crypto";
import type { Kysely } from "kysely";
import type postgres from "postgres";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, test } from "vitest";
import type { Database } from "../../../src/db/schema.js";
import { purgeExpired, type RetentionConfig } from "../../../src/sync/retention.js";
import { SyncAbortedError } from "../../../src/util/abort.js";
import {
  connectPg,
  createTestDb,
  createTestSchema,
  dropTestSchema,
  getDatabaseUrl,
  insertMirroredFolder,
  truncateAll,
} from "../../setup/pg-helpers.js";
import { insertAccount, sealRow, sealRows } from "../../setup/sealed-fixtures.js";
import { sealOf } from "../../setup/test-keys.js";
import { waitFor } from "../../setup/wait-for.js";

interface PostimapEvent {
  type: string;
  op: string;
  id: string;
  account_id?: string;
  origin?: string;
}

let pgSql: postgres.Sql;
let listenerSql: postgres.Sql;
let schema: string;
let db: Kysely<Database>;
let accountId: string;

let events: PostimapEvent[];
let subscription: { unlisten: () => Promise<void> } | undefined;

const config: RetentionConfig = {
  purgeExpungedAfterDays: 30,
  purgeFoldersAfterDays: 7,
  auditDays: 90,
  notificationsDays: 90,
  journalDays: 30,
  clearOutboxAfterDays: 14,
};

function daysAgo(days: number): Date {
  return new Date(Date.now() - days * 24 * 60 * 60 * 1_000);
}

beforeAll(async () => {
  const bootstrapSql = connectPg();
  schema = await createTestSchema(bootstrapSql);
  await bootstrapSql.end();
  pgSql = connectPg(schema);
  listenerSql = connectPg(schema);
  db = createTestDb(getDatabaseUrl(schema));
});

afterAll(async () => {
  if (db) await db.destroy();
  if (listenerSql) await listenerSql.end();
  if (pgSql && schema) {
    await dropTestSchema(pgSql, schema);
    await pgSql.end();
  }
});

beforeEach(async () => {
  await truncateAll(pgSql);

  accountId = randomUUID();
  await insertAccount(pgSql, { id: accountId, is_active: true, state: "active" });

  events = [];
  subscription = await listenerSql.listen("postimap_events", (payload) => {
    events.push(JSON.parse(payload) as PostimapEvent);
  });
});

afterEach(async () => {
  await subscription?.unlisten();
});

describe("PG Integration: retention purge", () => {
  test("hard-deletes messages expunged past the window, keeps recently-expunged ones", async () => {
    const folderId = randomUUID();
    await insertMirroredFolder(
      pgSql,
      (tx) =>
        tx`INSERT INTO folders ${tx(sealRow("folders", { id: folderId, account_id: accountId, imap_name: "INBOX", display_name: "Inbox" }))}`,
    );

    const oldId = randomUUID();
    const recentId = randomUUID();
    const liveId = randomUUID();

    await pgSql`INSERT INTO messages ${pgSql(
      sealRows("messages", [
        {
          id: oldId,
          account_id: accountId,
          folder_id: folderId,
          imap_uid: "1",
          subject: "old expunged",
          expunged_at: daysAgo(31),
        },
        {
          id: recentId,
          account_id: accountId,
          folder_id: folderId,
          imap_uid: "2",
          subject: "recent expunged",
          expunged_at: daysAgo(1),
        },
        {
          id: liveId,
          account_id: accountId,
          folder_id: folderId,
          imap_uid: "3",
          subject: "still live",
          expunged_at: null,
        },
      ]),
    )}`;

    const result = await purgeExpired(db, config);
    expect(result.messagesDeleted).toBe(1);

    const remaining = await pgSql`
      SELECT id FROM messages WHERE account_id = ${accountId} ORDER BY id
    `;
    const remainingIds = remaining.map((r) => r.id);
    expect(remainingIds).not.toContain(oldId);
    expect(remainingIds).toContain(recentId);
    expect(remainingIds).toContain(liveId);
  });

  test("cascades to attachments when purging an expunged message", async () => {
    const folderId = randomUUID();
    await insertMirroredFolder(
      pgSql,
      (tx) =>
        tx`INSERT INTO folders ${tx(sealRow("folders", { id: folderId, account_id: accountId, imap_name: "INBOX", display_name: "Inbox" }))}`,
    );
    const messageId = randomUUID();
    await pgSql`INSERT INTO messages ${pgSql(sealRow("messages", { id: messageId, account_id: accountId, folder_id: folderId, imap_uid: "1", subject: "old expunged", expunged_at: daysAgo(31) }))}`;
    await pgSql`
      INSERT INTO attachments (message_id, content_type) VALUES (${messageId}, 'application/pdf')
    `;

    await purgeExpired(db, config);

    const attachments = await pgSql`SELECT id FROM attachments WHERE message_id = ${messageId}`;
    expect(attachments).toHaveLength(0);
  });

  test("hard-deletes folders tombstoned past the window, keeps recently-tombstoned ones", async () => {
    const oldFolderId = randomUUID();
    const recentFolderId = randomUUID();
    const liveFolderId = randomUUID();

    await insertMirroredFolder(
      pgSql,
      (tx) =>
        tx`INSERT INTO folders ${tx(
          sealRows("folders", [
            {
              id: oldFolderId,
              account_id: accountId,
              imap_name: "Old",
              display_name: "Old",
              deleted_at: daysAgo(8),
            },
            {
              id: recentFolderId,
              account_id: accountId,
              imap_name: "Recent",
              display_name: "Recent",
              deleted_at: daysAgo(1),
            },
            {
              id: liveFolderId,
              account_id: accountId,
              imap_name: "INBOX",
              display_name: "Inbox",
              deleted_at: null,
            },
          ]),
        )}`,
    );

    const result = await purgeExpired(db, config);
    expect(result.foldersDeleted).toBe(1);

    const remaining = await pgSql`SELECT id FROM folders WHERE account_id = ${accountId}`;
    const remainingIds = remaining.map((r) => r.id);
    expect(remainingIds).not.toContain(oldFolderId);
    expect(remainingIds).toContain(recentFolderId);
    expect(remainingIds).toContain(liveFolderId);
  });

  test("counts messages the folder purge cascades away, not just the ones it deletes by id", async () => {
    // A message still attached to a folder being hard-deleted goes with it via the FK
    // cascade, never passing through the messages purge. Counting only what this function
    // deletes by id reports zero while rows are in fact being destroyed, which is exactly
    // backwards for the number an operator watches to see how much mail retention removes.
    const folderId = randomUUID();
    await insertMirroredFolder(
      pgSql,
      (tx) =>
        tx`INSERT INTO folders ${tx(sealRow("folders", { id: folderId, account_id: accountId, imap_name: "Cascaded", display_name: "Cascaded", deleted_at: daysAgo(8) }))}`,
    );
    await pgSql`INSERT INTO messages ${pgSql(
      sealRows("messages", [
        {
          account_id: accountId,
          folder_id: folderId,
          imap_uid: "1",
          subject: "Goes with the folder",
        },
        { account_id: accountId, folder_id: folderId, imap_uid: "2", subject: "So does this one" },
      ]),
    )}`;

    const result = await purgeExpired(db, config);

    expect(result.foldersDeleted).toBe(1);
    expect(result.messagesDeleted).toBe(2);
    const left = await pgSql`SELECT id FROM messages WHERE folder_id = ${folderId}`;
    expect(left).toHaveLength(0);
  });

  test("purges completed/dead sync_queue rows past the window, keeps pending and recent ones", async () => {
    const folderId = randomUUID();
    await insertMirroredFolder(
      pgSql,
      (tx) =>
        tx`INSERT INTO folders ${tx(sealRow("folders", { id: folderId, account_id: accountId, imap_name: "INBOX", display_name: "Inbox" }))}`,
    );

    await pgSql`
      INSERT INTO sync_queue (account_id, folder_id, action, status, payload, processed_at)
      VALUES
        (${accountId}, ${folderId}, 'flag_add', 'completed', '{"flag":"\\\\Seen"}', ${daysAgo(91)}),
        (${accountId}, ${folderId}, 'flag_add', 'dead', '{"flag":"\\\\Seen"}', ${daysAgo(91)}),
        (${accountId}, ${folderId}, 'flag_add', 'completed', '{"flag":"\\\\Seen"}', ${daysAgo(1)}),
        (${accountId}, ${folderId}, 'flag_add', 'pending', '{"flag":"\\\\Seen"}', ${null})
    `;

    const result = await purgeExpired(db, config);
    expect(result.queueDeleted).toBe(2);

    const remaining = await pgSql`
      SELECT status FROM sync_queue WHERE account_id = ${accountId} ORDER BY status
    `;
    expect(remaining.map((r) => r.status).sort()).toEqual(["completed", "pending"]);
  });

  test("purges old sync_audit rows, keeps recent ones", async () => {
    await pgSql`
      INSERT INTO sync_audit (account_id, direction, action, created_at)
      VALUES
        (${accountId}, 'inbound', 'insert', ${daysAgo(91)}),
        (${accountId}, 'inbound', 'insert', ${daysAgo(1)})
    `;

    const result = await purgeExpired(db, config);
    expect(result.auditDeleted).toBe(1);

    const remaining = await pgSql`SELECT id FROM sync_audit WHERE account_id = ${accountId}`;
    expect(remaining).toHaveLength(1);
  });

  test("clears what a finished outbox row holds, and keeps the row", async () => {
    // The trigger stamps updated_at on every write of a row.
    await pgSql`ALTER TABLE outbox DISABLE TRIGGER USER`;
    const row = async (
      status: string,
      finished: number,
      notice?: { acknowledged: number | null },
      kind = "send",
    ) => {
      const id = randomUUID();
      const content = kind === "append" ? { raw_source: Buffer.from("x") } : { subject: "Lunch" };
      await pgSql`INSERT INTO outbox ${pgSql(sealRow("outbox", { id, account_id: accountId, kind, status, updated_at: daysAgo(finished), ...content }))}`;
      await pgSql`INSERT INTO outbox_attachments ${pgSql({
        outbox_id: id,
        meta: sealOf(accountId).sealJson("outbox_attachment.meta", { filename: "a.pdf" }),
        data: sealOf(accountId).seal("attachment.data", Buffer.from("x")),
      })}`;
      if (notice) {
        const acknowledged = notice.acknowledged === null ? null : daysAgo(notice.acknowledged);
        await pgSql`INSERT INTO sync_notifications (account_id, action, outbox_id, acknowledged_at)
                    VALUES (${accountId}, 'send', ${id}, ${acknowledged})`;
      }
      return id;
    };
    const cleared = [
      await row("sent", 15),
      await row("sent", 15, undefined, "draft"),
      await row("sent", 15, undefined, "append"),
      await row("dead", 40, { acknowledged: 15 }),
    ];
    const kept = [
      await row("sent", 13),
      await row("failed", 15),
      await row("pending", 15),
      // Nobody has said yet that they saw it: the text is in no other place.
      await row("dead", 400, { acknowledged: null }),
      await row("sent", 400, { acknowledged: null }),
      await row("dead", 40, { acknowledged: 13 }),
    ];

    expect((await purgeExpired(db, config)).outboxCleared).toBe(cleared.length);
    expect((await purgeExpired(db, config)).outboxCleared).toBe(0);

    const rows = await pgSql`
      SELECT id, status, cleared_at IS NOT NULL AS cleared,
             draft IS NULL AND raw_source IS NULL AS empty,
             (SELECT count(*)::int FROM outbox_attachments a WHERE a.outbox_id = o.id) AS files
      FROM outbox o`;
    const found = new Map(rows.map((r) => [r.id, r]));
    for (const id of cleared) {
      expect(found.get(id)).toMatchObject({ cleared: true, empty: true, files: 0 });
    }
    for (const id of kept) {
      expect(found.get(id)).toMatchObject({ cleared: false, empty: false, files: 1 });
    }
    await pgSql`ALTER TABLE outbox ENABLE TRIGGER USER`;
  });

  test("paginates past a single batch (bulk expunged messages all get purged)", async () => {
    const folderId = randomUUID();
    await insertMirroredFolder(
      pgSql,
      (tx) =>
        tx`INSERT INTO folders ${tx(sealRow("folders", { id: folderId, account_id: accountId, imap_name: "INBOX", display_name: "Inbox" }))}`,
    );

    // More than the purge job's internal batch size (500), all expunged well past the window.
    const bulkCount = 620;
    await pgSql`
      INSERT INTO messages (account_id, folder_id, imap_uid, msg_key, envelope, expunged_at)
      SELECT ${accountId}, ${folderId}, gs::bigint, substring(sha256(gs::text::bytea) FROM 1 FOR 16),
             ${sealOf(accountId).sealJson("message.envelope", {})}, ${daysAgo(31)}
      FROM generate_series(1, ${bulkCount}) AS gs
    `;

    const result = await purgeExpired(db, config);
    expect(result.messagesDeleted).toBe(bulkCount);

    const remaining = await pgSql`
      SELECT count(*)::int AS n FROM messages WHERE account_id = ${accountId}
    `;
    expect(remaining[0].n).toBe(0);
  }, 30_000);

  test("is interruptible: an already-aborted signal stops the purge before any deletion", async () => {
    const folderId = randomUUID();
    await insertMirroredFolder(
      pgSql,
      (tx) =>
        tx`INSERT INTO folders ${tx(sealRow("folders", { id: folderId, account_id: accountId, imap_name: "INBOX", display_name: "Inbox" }))}`,
    );
    const messageId = randomUUID();
    await pgSql`INSERT INTO messages ${pgSql(sealRow("messages", { id: messageId, account_id: accountId, folder_id: folderId, imap_uid: "1", subject: "old expunged", expunged_at: daysAgo(31) }))}`;

    const controller = new AbortController();
    controller.abort();

    await expect(purgeExpired(db, config, controller.signal)).rejects.toThrow(SyncAbortedError);

    const remaining = await pgSql`SELECT id FROM messages WHERE id = ${messageId}`;
    expect(remaining).toHaveLength(1);
  });

  test("origin is reported as sync for the postimap_events delete of a purged message", async () => {
    const folderId = randomUUID();
    await insertMirroredFolder(
      pgSql,
      (tx) =>
        tx`INSERT INTO folders ${tx(sealRow("folders", { id: folderId, account_id: accountId, imap_name: "INBOX", display_name: "Inbox" }))}`,
    );
    const messageId = randomUUID();
    await pgSql`INSERT INTO messages ${pgSql(sealRow("messages", { id: messageId, account_id: accountId, folder_id: folderId, imap_uid: "1", subject: "old expunged", expunged_at: daysAgo(31) }))}`;
    await purgeExpired(db, config);

    // Filtered by op, not just id: the INSERT above also fires a message event for this
    // same id (origin=app), and NOTIFY delivery to the listener is async relative to the
    // INSERT's own response -- clearing `events` between the two isn't reliably ordered.
    await waitFor(() =>
      events.some((e) => e.type === "message" && e.id === messageId && e.op === "delete"),
    );
    const event = events.find(
      (e) => e.type === "message" && e.id === messageId && e.op === "delete",
    );
    expect(event).toMatchObject({ type: "message", op: "delete", id: messageId, origin: "sync" });
  });
});
