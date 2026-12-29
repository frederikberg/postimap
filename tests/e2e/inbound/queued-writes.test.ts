import { randomUUID } from "node:crypto";
import { afterAll, afterEach, beforeAll, describe, expect, test } from "vitest";
import { InboundSync } from "../../../src/sync/inbound.js";
import { OutboundProcessor } from "../../../src/sync/outbound.js";
import {
  clearMailpitMessages,
  connectImap,
  deliverTestEmail,
  type E2EContext,
  getDatabaseUrl,
  setupE2EContext,
  teardownE2EContext,
  testCapabilities,
  waitFor,
} from "../../setup/e2e-helpers.js";
import { pauseAt } from "../../setup/pause-point.js";
import { insertMirroredFolder } from "../../setup/pg-helpers.js";
import { sealRow, withSubject } from "../../setup/sealed-fixtures.js";
import { sealOf } from "../../setup/test-keys.js";

let ctx: E2EContext;

beforeAll(async () => {
  ctx = await setupE2EContext({ emailPrefix: "e2e-queued-writes" });
});

afterEach(async () => {
  await clearMailpitMessages();
});

afterAll(async () => {
  await teardownE2EContext(ctx);
});

function inbound(caps = testCapabilities): InboundSync {
  return new InboundSync(ctx.imapClient, ctx.db, sealOf(ctx.accountId), caps);
}

/**
 * ctx.imapClient is shared across this file, and getMailboxLock() is a no-op when the
 * mailbox is already selected -- so it never re-syncs with mail delivered externally
 * through a different connection. NOOP forces that refresh before a sync runs.
 */
async function refresh(): Promise<void> {
  if (ctx.imapClient.isConnected()) await ctx.imapClient.client.noop();
}

async function deliverToInbox(subject: string): Promise<void> {
  const client = await connectImap({ user: ctx.testEmail, password: ctx.testPassword });
  try {
    const before = (await client.status("INBOX", { messages: true })).messages ?? 0;
    await deliverTestEmail({ from: ctx.testEmail, to: ctx.testEmail, subject, text: subject });
    await waitFor(
      async () => ((await client.status("INBOX", { messages: true })).messages ?? 0) > before,
      { timeout: 10_000, interval: 300 },
    );
  } finally {
    await client.logout();
  }
}

describe("E2E: inbound sync does not undo a queued outbound write", () => {
  test("account-start fullSync does not un-expunge a message whose delete is still queued", async () => {
    const subject = `Resurrect fullSync ${randomUUID().slice(0, 8)}`;
    await deliverToInbox(subject);
    await refresh();
    await inbound().fullSync(ctx.folderId, "INBOX", true);
    const [msg] =
      await ctx.pgSql`SELECT id FROM messages WHERE id = ANY(${await withSubject(ctx.pgSql, ctx.accountId, subject)})`;

    // The contract's delete, as a consumer would issue it.
    await ctx.pgSql`UPDATE messages SET expunged_at = now() WHERE id = ${msg.id}`;
    const queued = await ctx.pgSql`
      SELECT status FROM sync_queue WHERE message_id = ${msg.id} AND action = 'delete'
    `;
    expect(queued).toHaveLength(1);
    expect(queued[0].status).toBe("pending");

    // What AccountSync.start() runs for every folder, before the outbound processor has
    // had a chance to actually expunge it on the server -- the message is still there.
    await refresh();
    await inbound().fullSync(ctx.folderId, "INBOX", true);

    const [after] = await ctx.pgSql`SELECT expunged_at FROM messages WHERE id = ${msg.id}`;
    expect(after.expunged_at).not.toBeNull();
    const stillQueued = await ctx.pgSql`
      SELECT status FROM sync_queue WHERE message_id = ${msg.id} AND action = 'delete'
    `;
    expect(stillQueued[0].status).toBe("pending");

    // Not duplicated either: the diff must not have re-inserted it as a new UID.
    const rows =
      await ctx.pgSql`SELECT id FROM messages WHERE id = ANY(${await withSubject(ctx.pgSql, ctx.accountId, subject)})`;
    expect(rows).toHaveLength(1);
  });

  test("condstore-tier syncFolder does the same on an ordinary cycle", async () => {
    const subject = `Resurrect condstore ${randomUUID().slice(0, 8)}`;
    await deliverToInbox(subject);
    await refresh();
    await inbound().fullSync(ctx.folderId, "INBOX", true);
    const [msg] =
      await ctx.pgSql`SELECT id FROM messages WHERE id = ANY(${await withSubject(ctx.pgSql, ctx.accountId, subject)})`;
    await ctx.pgSql`UPDATE messages SET expunged_at = now() WHERE id = ${msg.id}`;

    await refresh();
    const condstoreOnly = { ...testCapabilities, qresync: false };
    await inbound(condstoreOnly).syncFolder(ctx.folderId, "INBOX");

    const [after] = await ctx.pgSql`SELECT expunged_at FROM messages WHERE id = ${msg.id}`;
    expect(after.expunged_at).not.toBeNull();
  });

  test("a pending optimistic move out of a folder is not duplicated by that folder's own fullSync", async () => {
    const setupClient = await connectImap({ user: ctx.testEmail, password: ctx.testPassword });
    try {
      await setupClient.mailboxCreate("Archive").catch(() => {});
    } finally {
      await setupClient.logout();
    }
    const archiveId = randomUUID();
    await insertMirroredFolder(
      ctx.pgSql,
      (tx) =>
        tx`INSERT INTO folders ${tx(sealRow("folders", { id: archiveId, account_id: ctx.accountId, imap_name: "Archive", display_name: "Archive", special_use: "archive", initial_sync_done: true }))}`,
    );

    const subject = `No dup move ${randomUUID().slice(0, 8)}`;
    await deliverToInbox(subject);
    await refresh();
    await inbound().fullSync(ctx.folderId, "INBOX", true);
    const [msg] =
      await ctx.pgSql`SELECT id FROM messages WHERE id = ANY(${await withSubject(ctx.pgSql, ctx.accountId, subject)})`;

    // The optimistic move: PG moves the row before PostIMAP has told the server anything.
    await ctx.pgSql`
      UPDATE messages SET folder_id = ${archiveId}, imap_uid = NULL WHERE id = ${msg.id}
    `;
    const queued = await ctx.pgSql`
      SELECT status FROM sync_queue WHERE message_id = ${msg.id} AND action = 'move'
    `;
    expect(queued).toHaveLength(1);

    // A fullSync of the SOURCE folder -- the message is still there on the server, since
    // the move hasn't executed yet, and PG no longer has a row under this folder_id at
    // that UID at all.
    await refresh();
    await inbound().fullSync(ctx.folderId, "INBOX", true);

    const rows = await ctx.pgSql<{ id: string; folder_id: string; imap_uid: string | null }[]>`
      SELECT id, folder_id, imap_uid FROM messages
      WHERE id = ANY(${await withSubject(ctx.pgSql, ctx.accountId, subject)})
    `;
    expect(rows).toHaveLength(1);
    expect(rows[0].folder_id).toBe(archiveId);
    expect(rows[0].imap_uid).toBeNull();
  });
});

describe("E2E: copying a folder does not overwrite a mark on its way to the server", () => {
  function outbound(): OutboundProcessor {
    return new OutboundProcessor(
      ctx.db,
      getDatabaseUrl(ctx.schema),
      () => ctx.imapClient,
      async () => testCapabilities,
      60_000,
      60_000,
      5,
      sealOf,
    );
  }

  async function mirrorOne(label: string): Promise<{ id: string; uid: string }> {
    const subject = `${label} ${randomUUID().slice(0, 8)}`;
    await deliverToInbox(subject);
    await refresh();
    await inbound().fullSync(ctx.folderId, "INBOX", true);
    const [row] = await ctx.pgSql<{ id: string; uid: string }[]>`
      SELECT id, imap_uid::text AS uid FROM messages
      WHERE id = ANY(${await withSubject(ctx.pgSql, ctx.accountId, subject)})`;
    return row;
  }

  async function marks(id: string): Promise<{ is_flagged: boolean; is_answered: boolean }> {
    const [row] = await ctx.pgSql<{ is_flagged: boolean; is_answered: boolean }[]>`
      SELECT is_flagged, is_answered FROM messages WHERE id = ${id}`;
    return row;
  }

  test("a row that gets its UID while the folder is copied keeps the star, and another program's mark still arrives", async () => {
    const msg = await mirrorOne("Star during copy");
    // A message moved in: it has no UID until the move's result is written back.
    await ctx.pgSql`UPDATE messages SET imap_uid = NULL WHERE id = ${msg.id}`;
    await ctx.pgSql`UPDATE messages SET is_flagged = true WHERE id = ${msg.id}`;

    const other = await connectImap({ user: ctx.testEmail, password: ctx.testPassword });
    try {
      await other.mailboxOpen("INBOX");
      await other.messageFlagsAdd(msg.uid, ["\\Answered"], { uid: true });
    } finally {
      await other.logout();
    }

    // The write-back lands after the copy has worked out which UIDs it lacks.
    const client = ctx.imapClient.client;
    const fetch = client.fetch.bind(client);
    client.fetch = async function* (...args: Parameters<typeof fetch>) {
      await ctx.pgSql`UPDATE messages SET imap_uid = ${msg.uid} WHERE id = ${msg.id}`;
      yield* fetch(...args);
    };
    try {
      await refresh();
      await inbound().fullSync(ctx.folderId, "INBOX", false);
    } finally {
      client.fetch = fetch;
    }
    expect((await marks(msg.id)).is_flagged).toBe(true);

    await outbound().drain(ctx.accountId);
    await refresh();
    await inbound().syncFolder(ctx.folderId, "INBOX");
    expect(await marks(msg.id)).toEqual({ is_flagged: true, is_answered: true });
  });

  test("a row that gets its UID while the message is being stored keeps the star", async () => {
    const msg = await mirrorOne("Star during store");
    // Under another number the copy takes the message for one it lacks.
    await ctx.pgSql`UPDATE messages SET imap_uid = imap_uid + 1000 WHERE id = ${msg.id}`;
    await ctx.pgSql`UPDATE messages SET is_flagged = true WHERE id = ${msg.id}`;
    const pause = await pauseAt(ctx.pgSql, { table: "messages", event: "INSERT" });

    await refresh();
    const copy = inbound().fullSync(ctx.folderId, "INBOX", false);
    try {
      await pause.reached();
      await ctx.pgSql`UPDATE messages SET imap_uid = ${msg.uid} WHERE id = ${msg.id}`;
    } finally {
      await pause.release();
    }
    await copy;

    expect((await marks(msg.id)).is_flagged).toBe(true);
    await outbound().drain(ctx.accountId);
  });
});
