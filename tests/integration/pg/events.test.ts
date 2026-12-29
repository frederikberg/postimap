import { randomUUID } from "node:crypto";
import type { Kysely } from "kysely";
import type postgres from "postgres";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, test } from "vitest";
import type { Database } from "../../../src/db/schema.js";
import { OutboundProcessor } from "../../../src/sync/outbound.js";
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
import { waitFor } from "../../setup/wait-for.js";

interface PostimapEvent {
  v: number;
  type: "message" | "folder" | "account" | "outbox" | "notification";
  op: string;
  id: string;
  account_id?: string;
  container_id?: string;
  origin?: "sync" | "app";
  changed?: string[];
  backfill?: boolean;
  old_container_id?: string;
  message_id?: string;
  action?: string;
  error?: string;
}

let pgSql: postgres.Sql;
let listenerSql: postgres.Sql;
let db: Kysely<Database>;
let schema: string;
let accountId: string;
let folderId: string;

let events: PostimapEvent[];
let subscription: { unlisten: () => Promise<void> } | undefined;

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
  folderId = randomUUID();

  await insertAccount(pgSql, { id: accountId, is_active: true, state: "active" });

  await pgSql`INSERT INTO folders ${pgSql(sealRow("folders", { id: folderId, account_id: accountId, imap_name: "INBOX", display_name: "Inbox", special_use: "inbox" }))}`;

  events = [];
  subscription = await listenerSql.listen("postimap_events", (payload) => {
    events.push(JSON.parse(payload) as PostimapEvent);
  });
});

afterEach(async () => {
  await subscription?.unlisten();
});

// postimap_events is one global channel shared by every schema in this test database, so
// other pg-integration files running concurrently also produce traffic on it. Filtering
// by this test's own account_id (a fresh random UUID per test) is what makes collection
// exclusive to this test, the same way a real multi-account consumer would filter.
function eventsOfType(type: PostimapEvent["type"]): PostimapEvent[] {
  return events.filter((e) => e.type === type && e.account_id === accountId);
}

describe("postimap_events: messages", () => {
  test("INSERT fires a message event with origin=app", async () => {
    const messageId = randomUUID();
    await pgSql`INSERT INTO messages ${pgSql(sealRow("messages", { id: messageId, account_id: accountId, folder_id: folderId, imap_uid: "1", subject: "Hello" }))}`;

    await waitFor(() => eventsOfType("message").length > 0);
    const event = eventsOfType("message")[0];
    expect(event.v).toBe(2);
    expect(event.op).toBe("insert");
    expect(event.id).toBe(messageId);
    expect(event.account_id).toBe(accountId);
    expect(event.container_id).toBe(folderId);
    expect(event.origin).toBe("app");
  });

  test("UPDATE of a watched column reports it in changed[]", async () => {
    const messageId = randomUUID();
    await pgSql`INSERT INTO messages ${pgSql(sealRow("messages", { id: messageId, account_id: accountId, folder_id: folderId, imap_uid: "1" }))}`;
    await waitFor(() => eventsOfType("message").length > 0);
    events = [];

    await pgSql`UPDATE messages SET is_seen = true WHERE id = ${messageId}`;

    await waitFor(() => eventsOfType("message").length > 0);
    const event = eventsOfType("message")[0];
    expect(event.op).toBe("update");
    expect(event.changed).toEqual(["is_seen"]);
  });

  test("a move carries old_container_id alongside the destination", async () => {
    const messageId = randomUUID();
    const targetId = randomUUID();
    await pgSql`INSERT INTO folders ${pgSql(sealRow("folders", { id: targetId, account_id: accountId, imap_name: "Archive", display_name: "Archive" }))}`;
    await pgSql`INSERT INTO messages ${pgSql(sealRow("messages", { id: messageId, account_id: accountId, folder_id: folderId, imap_uid: "1" }))}`;
    await waitFor(() => eventsOfType("message").length > 0);
    events = [];

    await pgSql`
      UPDATE messages SET folder_id = ${targetId}, imap_uid = NULL WHERE id = ${messageId}
    `;

    await waitFor(() => eventsOfType("message").length > 0);
    const event = eventsOfType("message")[0];
    expect(event.changed).toContain("folder_id");
    expect(event.container_id).toBe(targetId);
    expect(event.old_container_id).toBe(folderId);
  });

  test("an update that is not a move omits old_container_id entirely", async () => {
    const messageId = randomUUID();
    await pgSql`INSERT INTO messages ${pgSql(sealRow("messages", { id: messageId, account_id: accountId, folder_id: folderId, imap_uid: "1" }))}`;
    await waitFor(() => eventsOfType("message").length > 0);
    events = [];

    await pgSql`UPDATE messages SET is_seen = true WHERE id = ${messageId}`;

    await waitFor(() => eventsOfType("message").length > 0);
    // Absent, not null: a flag change should not carry move fields at all.
    expect(eventsOfType("message")[0]).not.toHaveProperty("old_container_id");
  });

  test("UPDATE inside a sync-writer transaction reports origin=sync", async () => {
    const messageId = randomUUID();
    await pgSql`INSERT INTO messages ${pgSql(sealRow("messages", { id: messageId, account_id: accountId, folder_id: folderId, imap_uid: "1" }))}`;
    await waitFor(() => eventsOfType("message").length > 0);
    events = [];

    await pgSql.begin(async (tx) => {
      await tx`SET LOCAL postimap.writer = 'sync'`;
      await tx`UPDATE messages SET is_seen = true WHERE id = ${messageId}`;
    });

    await waitFor(() => eventsOfType("message").length > 0);
    expect(eventsOfType("message")[0].origin).toBe("sync");
  });

  test("UPDATE of only an unwatched column fires no event", async () => {
    const messageId = randomUUID();
    await pgSql`INSERT INTO messages ${pgSql(sealRow("messages", { id: messageId, account_id: accountId, folder_id: folderId, imap_uid: "1" }))}`;
    await waitFor(() => eventsOfType("message").length > 0);
    events = [];

    await pgSql`UPDATE messages SET size_bytes = 5 WHERE id = ${messageId}`;

    // Give NOTIFY a moment to arrive if it were going to.
    await new Promise((r) => setTimeout(r, 300));
    expect(eventsOfType("message")).toHaveLength(0);
  });

  test("DELETE fires an event with op=delete", async () => {
    const messageId = randomUUID();
    await pgSql`INSERT INTO messages ${pgSql(sealRow("messages", { id: messageId, account_id: accountId, folder_id: folderId, imap_uid: "1" }))}`;
    await waitFor(() => eventsOfType("message").length > 0);
    events = [];

    await pgSql`DELETE FROM messages WHERE id = ${messageId}`;

    await waitFor(() => eventsOfType("message").length > 0);
    expect(eventsOfType("message")[0].op).toBe("delete");
  });

  test("backfill suppression: INSERT under postimap.backfill='on' fires no message event", async () => {
    const messageId = randomUUID();
    await pgSql.begin(async (tx) => {
      await tx`SET LOCAL postimap.writer = 'sync'`;
      await tx`SET LOCAL postimap.backfill = 'on'`;
      await tx`INSERT INTO messages ${tx(sealRow("messages", { id: messageId, account_id: accountId, folder_id: folderId, imap_uid: "1" }))}`;
    });

    await new Promise((r) => setTimeout(r, 300));
    expect(eventsOfType("message")).toHaveLength(0);
  });
});

describe("postimap_events: folders", () => {
  test("initial_sync_done flipping true fires a single sync_complete event, not a generic update", async () => {
    await pgSql.begin(async (tx) => {
      await tx`SET LOCAL postimap.writer = 'sync'`;
      await tx`UPDATE folders SET initial_sync_done = true WHERE id = ${folderId}`;
    });

    await waitFor(() => eventsOfType("folder").length > 0);
    const folderEvents = eventsOfType("folder");
    expect(folderEvents).toHaveLength(1);
    expect(folderEvents[0].op).toBe("sync_complete");
    expect(folderEvents[0].backfill).toBe(true);
    expect(folderEvents[0].origin).toBe("sync");
  });

  test("special_use change fires a generic update event", async () => {
    await pgSql`UPDATE folders SET special_use = 'archive' WHERE id = ${folderId}`;

    await waitFor(() => eventsOfType("folder").length > 0);
    const event = eventsOfType("folder")[0];
    expect(event.op).toBe("update");
    expect(event.changed).toEqual(["special_use"]);
  });

  test("high-frequency bookkeeping columns (uidvalidity, total_count) do not fire events", async () => {
    await pgSql`UPDATE folders SET uidvalidity = '123', uidnext = '456' WHERE id = ${folderId}`;
    await new Promise((r) => setTimeout(r, 300));
    expect(eventsOfType("folder")).toHaveLength(0);
  });

  test("soft-delete (deleted_at set) fires an update event", async () => {
    await pgSql`UPDATE folders SET deleted_at = now() WHERE id = ${folderId}`;
    await waitFor(() => eventsOfType("folder").length > 0);
    expect(eventsOfType("folder")[0].changed).toEqual(["deleted_at"]);
  });
});

describe("postimap_events: accounts", () => {
  test("INSERT fires an account event", async () => {
    const newAccountId = randomUUID();
    await insertAccount(pgSql, { id: newAccountId });

    // A new account_id, so the standard eventsOfType (scoped to the fixture accountId)
    // doesn't apply here -- filter by the freshly inserted id directly.
    const forNewAccount = () => events.filter((e) => e.type === "account" && e.id === newAccountId);
    await waitFor(() => forNewAccount().length > 0);
    const event = forNewAccount()[0];
    expect(event.op).toBe("insert");
    expect(event.origin).toBe("app");
  });

  test("UPDATE is_active reports it in changed[]", async () => {
    await pgSql`UPDATE accounts SET is_active = false WHERE id = ${accountId}`;
    await waitFor(() => eventsOfType("account").length > 0);
    expect(eventsOfType("account")[0].changed).toEqual(["is_active"]);
  });

  test("a changed connection is reported by name, and only when the consumer changed it", async () => {
    const connection = (user: string) =>
      sealOf(accountId).sealJson("account.connection", { imap: { user }, smtp: null });
    await pgSql.begin(async (tx) => {
      await tx`SET LOCAL postimap.writer = 'sync'`;
      await tx`UPDATE accounts SET connection = ${connection("a")} WHERE id = ${accountId}`;
    });
    await pgSql`UPDATE accounts SET connection = ${connection("b")} WHERE id = ${accountId}`;

    await waitFor(() => eventsOfType("account").length > 0);
    expect(eventsOfType("account").map((e) => [e.origin, e.changed])).toEqual([
      ["app", ["connection"]],
    ]);
  });

  test("state transition made as the sync engine reports origin=sync", async () => {
    // Fixture accounts are inserted with state='active' already, so transition to a
    // genuinely different value or IS DISTINCT FROM sees no change and nothing fires.
    await pgSql.begin(async (tx) => {
      await tx`SET LOCAL postimap.writer = 'sync'`;
      await tx`UPDATE accounts SET state = 'syncing' WHERE id = ${accountId}`;
    });
    await waitFor(() => eventsOfType("account").length > 0);
    expect(eventsOfType("account")[0].origin).toBe("sync");
  });
});

describe("postimap_events: outbox", () => {
  test("INSERT fires an outbox event", async () => {
    const outboxId = randomUUID();
    await pgSql`INSERT INTO outbox ${pgSql(sealRow("outbox", { id: outboxId, account_id: accountId, kind: "send", to_addrs: '["to@test.local"]', subject: "Hi" }))}`;

    await waitFor(() => eventsOfType("outbox").length > 0);
    const event = eventsOfType("outbox")[0];
    expect(event.op).toBe("insert");
    expect(event.id).toBe(outboxId);
    expect(event.account_id).toBe(accountId);
  });

  test("UPDATE status reports changed=['status']", async () => {
    const outboxId = randomUUID();
    await pgSql`INSERT INTO outbox ${pgSql(sealRow("outbox", { id: outboxId, account_id: accountId, kind: "draft" }))}`;
    await waitFor(() => eventsOfType("outbox").length > 0);
    events = [];

    await pgSql`UPDATE outbox SET status = 'sent' WHERE id = ${outboxId}`;
    await waitFor(() => eventsOfType("outbox").length > 0);
    expect(eventsOfType("outbox")[0].changed).toEqual(["status"]);
  });

  test("a status transition made via the writer GUC reports origin=sync, not app", async () => {
    // OutboxProcessor wraps every status write in withSyncWriter -- PostIMAP moving a
    // row through pending/processing/sent is not an app action and must not be reported
    // as one, exactly like the message/folder/account triggers.
    const outboxId = randomUUID();
    await pgSql`INSERT INTO outbox ${pgSql(sealRow("outbox", { id: outboxId, account_id: accountId, kind: "draft" }))}`;
    await waitFor(() => eventsOfType("outbox").length > 0);
    events = [];

    await pgSql.begin(async (tx) => {
      await tx`SET LOCAL postimap.writer = 'sync'`;
      await tx`UPDATE outbox SET status = 'processing' WHERE id = ${outboxId}`;
    });

    await waitFor(() => eventsOfType("outbox").length > 0);
    expect(eventsOfType("outbox")[0].origin).toBe("sync");
  });
});

describe("postimap_events: a write given up on", () => {
  /** Queue an outbound action the way the messages triggers do, and hand back its id. */
  async function enqueue(messageId: string): Promise<string> {
    const [row] = await pgSql<{ id: string }[]>`
      INSERT INTO sync_queue (account_id, message_id, folder_id, action, payload)
      VALUES (${accountId}, ${messageId}, ${folderId}, 'flag_add', ${pgSql.json({ flag: "\\Seen" })})
      RETURNING id::text AS id
    `;
    return row.id;
  }

  async function insertMessage(): Promise<string> {
    const messageId = randomUUID();
    await pgSql`INSERT INTO messages ${pgSql(sealRow("messages", { id: messageId, account_id: accountId, folder_id: folderId, imap_uid: "1" }))}`;
    return messageId;
  }

  test("the outbound processor's own dead-lettering carries origin=sync", async () => {
    // A message with no imap_uid cannot be acted on, so
    // processEntry abandons it before reaching IMAP and nothing here needs a mail server
    // -- but that is a retry until the attempts run out, so the entry starts on its last
    // one.
    const messageId = randomUUID();
    await pgSql`INSERT INTO messages ${pgSql(sealRow("messages", { id: messageId, account_id: accountId, folder_id: folderId, imap_uid: null }))}`;
    const queueId = await enqueue(messageId);
    await pgSql`
      UPDATE sync_queue SET attempts = max_attempts - 1 WHERE id = ${queueId}::bigint
    `;
    events = [];

    const processor = new OutboundProcessor(
      db,
      getDatabaseUrl(schema),
      () => {
        throw new Error("IMAP must not be reached on this path");
      },
      async () => null,
      60_000,
      60_000,
      5,
      sealOf,
    );
    await processor.drain(accountId);

    // Nothing but PostIMAP ever inserts into that table -- there is no consumer INSERT
    // grant -- so an "app" origin here would name the consumer as the author of PostIMAP
    // giving up on its own work.
    await waitFor(() => eventsOfType("notification").length > 0);
    const event = eventsOfType("notification")[0];
    expect(event.origin).toBe("sync");
    expect(event.message_id).toBe(messageId);
  });

  test("a message with no UID yet is retried rather than abandoned on the first pass", async () => {
    // The usual reason a message has no imap_uid is a move ahead of this entry that has
    // not written the server's UID back yet -- transient, not a verdict. Dying on the
    // first pass would drop a write the very next attempt could have made.
    const messageId = randomUUID();
    await pgSql`INSERT INTO messages ${pgSql(sealRow("messages", { id: messageId, account_id: accountId, folder_id: folderId, imap_uid: null }))}`;
    const queueId = await enqueue(messageId);

    const processor = new OutboundProcessor(
      db,
      getDatabaseUrl(schema),
      () => {
        throw new Error("IMAP must not be reached on this path");
      },
      async () => null,
      60_000,
      60_000,
      5,
      sealOf,
    );
    await processor.drain(accountId);

    const [row] = await pgSql<{ status: string; attempts: number }[]>`
      SELECT status, attempts FROM sync_queue WHERE id = ${queueId}::bigint
    `;
    expect(row.status).toBe("failed");
    expect(row.attempts).toBe(1);
  });
});
