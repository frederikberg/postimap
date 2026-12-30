import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, test } from "vitest";
import { InboundSync } from "../../../src/sync/inbound.js";
import {
  appendBulkMessages,
  connectImap,
  deliverAndWait,
  type E2EContext,
  setupE2EContext,
  teardownE2EContext,
  testCapabilities,
} from "../../setup/e2e-helpers.js";
import { openRows, withSubject } from "../../setup/sealed-fixtures.js";
import { sealOf } from "../../setup/test-keys.js";

let ctx: E2EContext;

beforeAll(async () => {
  ctx = await setupE2EContext({ emailPrefix: "e2e-inbound" });
});

afterAll(async () => {
  await teardownE2EContext(ctx);
});

describe("E2E: inbound sync", () => {
  test("delivered email appears in PG after sync cycle", async () => {
    const uniqueSubject = `E2E New Mail ${randomUUID().slice(0, 8)}`;
    const bodyText = "This is the body for the E2E new-mail test.";

    const sync = new InboundSync(ctx.imapClient, ctx.db, sealOf(ctx.accountId), testCapabilities);

    // Initial (full) sync -- should be empty
    const initialResult = await sync.syncFolder(ctx.folderId, "INBOX");
    expect(initialResult.errors).toEqual([]);

    // Deliver email and wait for IMAP arrival
    const rawClient = await connectImap({ user: ctx.testEmail, password: ctx.testPassword });
    try {
      await deliverAndWait({
        from: ctx.testEmail,
        to: ctx.testEmail,
        subject: uniqueSubject,
        text: bodyText,
        imapClient: rawClient,
      });
    } finally {
      await rawClient.logout();
    }

    // Reconnect the IMAP client to get a fresh mailbox view
    await ctx.imapClient.disconnect();
    await ctx.imapClient.connect();

    // Run sync cycle
    const syncResult = await sync.syncFolder(ctx.folderId, "INBOX");
    expect(syncResult.errors).toEqual([]);
    expect(syncResult.newMessages).toBeGreaterThanOrEqual(1);

    // Verify message in PG
    const rows = await openRows(
      "messages",
      ctx.pgSql`
      SELECT *
      FROM messages
      WHERE folder_id = ${ctx.folderId} AND expunged_at IS NULL
    `,
    );

    expect(rows.length).toBeGreaterThanOrEqual(1);
    const msg = rows.find((r) => r.subject === uniqueSubject);
    expect(msg).toBeDefined();
    expect(msg?.body_text).toContain(bodyText);
    expect(msg?.from_addr).toContain(ctx.testEmail);
  });

  test("external IMAP flag change is reflected in PG after sync", async () => {
    const uniqueSubject = `Flag Test ${randomUUID().slice(0, 8)}`;

    const checkClient = await connectImap({ user: ctx.testEmail, password: ctx.testPassword });
    try {
      await deliverAndWait({
        from: ctx.testEmail,
        to: ctx.testEmail,
        subject: uniqueSubject,
        text: "Test body for flag change test.",
        imapClient: checkClient,
      });
    } finally {
      await checkClient.logout();
    }

    const sync = new InboundSync(ctx.imapClient, ctx.db, sealOf(ctx.accountId), testCapabilities);

    const result1 = await sync.syncFolder(ctx.folderId, "INBOX");
    expect(result1.errors).toEqual([]);
    expect(result1.newMessages).toBeGreaterThanOrEqual(1);

    const beforeRows = await ctx.pgSql`
      SELECT imap_uid, is_seen, updated_at FROM messages
      WHERE folder_id = ${ctx.folderId} AND id = ANY(${await withSubject(ctx.pgSql, ctx.accountId, uniqueSubject)}) AND expunged_at IS NULL
    `;
    expect(beforeRows).toHaveLength(1);
    const beforeUpdatedAt = new Date(beforeRows[0].updated_at).getTime();

    // Change flag via separate IMAP client (+FLAGS \\Seen)
    const flagClient = await connectImap({ user: ctx.testEmail, password: ctx.testPassword });
    try {
      const flagLock = await flagClient.getMailboxLock("INBOX");
      try {
        await flagClient.messageFlagsAdd({ uid: Number(beforeRows[0].imap_uid) }, ["\\Seen"], {
          uid: true,
        });
      } finally {
        flagLock.release();
      }
    } finally {
      await flagClient.logout();
    }

    const result2 = await sync.syncFolder(ctx.folderId, "INBOX");
    expect(result2.errors).toEqual([]);
    expect(result2.updatedFlags).toBeGreaterThanOrEqual(1);

    const afterRows = await ctx.pgSql`
      SELECT is_seen, updated_at FROM messages
      WHERE folder_id = ${ctx.folderId} AND id = ANY(${await withSubject(ctx.pgSql, ctx.accountId, uniqueSubject)}) AND expunged_at IS NULL
    `;
    expect(afterRows).toHaveLength(1);
    expect(afterRows[0].is_seen).toBe(true);
    expect(new Date(afterRows[0].updated_at).getTime()).toBeGreaterThan(beforeUpdatedAt);
  });

  test("120+ bulk messages sync into PG with no NULL body_text", async () => {
    const BULK_COUNT = 120;
    const appendClient = await connectImap({ user: ctx.testEmail, password: ctx.testPassword });
    await appendBulkMessages(appendClient, "INBOX", BULK_COUNT, ["\\Seen"]);
    await appendClient.logout();

    const sync = new InboundSync(ctx.imapClient, ctx.db, sealOf(ctx.accountId), testCapabilities);

    const result = await sync.syncFolder(ctx.folderId, "INBOX");
    expect(result.errors).toEqual([]);
    expect(result.newMessages).toBeGreaterThanOrEqual(BULK_COUNT);

    const rows = await openRows(
      "messages",
      ctx.pgSql`
      SELECT * FROM messages
      WHERE folder_id = ${ctx.folderId} AND expunged_at IS NULL
    `,
    );
    const bulk = rows.filter(
      (r) => typeof r.subject === "string" && r.subject.startsWith("Bulk message"),
    );

    expect(bulk.length).toBeGreaterThanOrEqual(BULK_COUNT);

    const nullBodies = bulk.filter((r) => r.body_text === null);
    expect(nullBodies).toHaveLength(0);

    const unseenCount = bulk.filter((r) => !r.is_seen).length;
    expect(unseenCount).toBe(0);
  });

  test("a message over storage.max_message_bytes is stored as envelope+flags only", async () => {
    const MAX_MESSAGE_BYTES = 4_000;
    const largeSubject = `E2E Oversized ${randomUUID().slice(0, 8)}`;
    const smallSubject = `E2E Normal ${randomUUID().slice(0, 8)}`;

    const appendClient = await connectImap({ user: ctx.testEmail, password: ctx.testPassword });
    try {
      const largeBody = "x".repeat(10_000);
      const largeRaw = Buffer.from(
        `From: sender@test.local\r\nTo: ${ctx.testEmail}\r\nSubject: ${largeSubject}\r\n` +
          `Date: ${new Date().toUTCString()}\r\nMessage-ID: <oversized-${randomUUID()}@test.local>\r\n` +
          `MIME-Version: 1.0\r\nContent-Type: text/plain; charset=utf-8\r\n\r\n${largeBody}\r\n`,
      );
      const smallRaw = Buffer.from(
        `From: sender@test.local\r\nTo: ${ctx.testEmail}\r\nSubject: ${smallSubject}\r\n` +
          `Date: ${new Date().toUTCString()}\r\nMessage-ID: <normal-${randomUUID()}@test.local>\r\n` +
          `MIME-Version: 1.0\r\nContent-Type: text/plain; charset=utf-8\r\n\r\nShort body.\r\n`,
      );
      expect(largeRaw.length).toBeGreaterThan(MAX_MESSAGE_BYTES);
      expect(smallRaw.length).toBeLessThan(MAX_MESSAGE_BYTES);

      await appendClient.append("INBOX", largeRaw, ["\\Seen"]);
      await appendClient.append("INBOX", smallRaw, ["\\Seen"]);
    } finally {
      await appendClient.logout();
    }

    const sync = new InboundSync(
      ctx.imapClient,
      ctx.db,
      sealOf(ctx.accountId),
      testCapabilities,
      MAX_MESSAGE_BYTES,
    );
    const result = await sync.syncFolder(ctx.folderId, "INBOX");
    expect(result.errors).toEqual([]);

    const rows = await openRows(
      "messages",
      ctx.pgSql`
      SELECT *
      FROM messages
      WHERE id = ANY(${[
        ...(await withSubject(ctx.pgSql, ctx.accountId, largeSubject)),
        ...(await withSubject(ctx.pgSql, ctx.accountId, smallSubject)),
      ]})
    `,
    );
    expect(rows).toHaveLength(2);

    const large = rows.find((r) => r.subject === largeSubject);
    expect(large?.is_truncated).toBe(true);
    expect(large?.body_text).toBeNull();
    expect(large?.raw_source).toBeNull();
    expect(large?.from_addr).toContain("sender@test.local");

    const small = rows.find((r) => r.subject === smallSubject);
    expect(small?.is_truncated).toBe(false);
    expect(small?.body_text).toContain("Short body.");

    const attachmentRows = await ctx.pgSql`
      SELECT a.id FROM attachments a
      JOIN messages m ON m.id = a.message_id
      WHERE m.id = ANY(${await withSubject(ctx.pgSql, ctx.accountId, largeSubject)})
    `;
    expect(attachmentRows).toHaveLength(0);
  });

  const MINUTE = 60_000;
  test.each([
    // Written in the morning, held back on the way, taken by the mail server just now.
    { name: "held back on its way", written: 180, stamps: [10, 175], filed: 10, arrived: 10 },
    // Another program copied it here without its date: the server files it as of now.
    {
      name: "an old one copied here",
      written: 90_000,
      stamps: [89_990, 89_995],
      filed: 0,
      arrived: 89_990,
    },
    { name: "one that names no server", written: 180, stamps: [], filed: 20, arrived: 20 },
  ])("arrived_at is when the mail server took a mail: $name", async (mail) => {
    const at = (minutes: number) =>
      new Date(Math.floor(Date.now() / 1000) * 1000 - minutes * MINUTE);
    const [arrived, written] = [at(mail.arrived), at(mail.written)];
    const subject = `Arrival ${randomUUID().slice(0, 8)}`;
    const stamps = mail.stamps.map(
      (minutes, i) =>
        `Received: from relay${i} by mx${i}.example.com\r\n (Postfix; TLS) id A${i};\r\n` +
        ` ${at(minutes).toUTCString().replace("GMT", "+0000")} (UTC)\r\n`,
    );
    const raw = `${stamps.join("")}From: a@example.com\r\nTo: b@example.com\r\nSubject: ${subject}\r\nDate: ${written.toUTCString()}\r\nMessage-ID: <${randomUUID()}@example.com>\r\n\r\nHello\r\n`;
    const client = await connectImap({ user: ctx.testEmail, password: ctx.testPassword });
    try {
      await client.append("INBOX", Buffer.from(raw), [], mail.filed ? at(mail.filed) : undefined);
    } finally {
      await client.logout();
    }
    await ctx.imapClient.disconnect();
    await ctx.imapClient.connect();
    const sync = new InboundSync(ctx.imapClient, ctx.db, sealOf(ctx.accountId), testCapabilities);
    expect((await sync.syncFolder(ctx.folderId, "INBOX")).errors).toEqual([]);

    const [row] = await ctx.pgSql`
      SELECT received_at, arrived_at FROM messages
      WHERE id = ANY(${await withSubject(ctx.pgSql, ctx.accountId, subject)})`;
    expect(row.received_at).toEqual(written);
    // The test took a moment since.
    expect(Math.abs(row.arrived_at.getTime() - arrived.getTime())).toBeLessThan(5_000);
  });
});
