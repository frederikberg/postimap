import type postgres from "postgres";
import { afterEach, describe, expect, test } from "vitest";
import { setupDavE2EContext, teardownDavE2EContext } from "../setup/dav-e2e-helpers.js";
import {
  createTestAddressbook,
  createTestCalendar,
  sampleContact,
  sampleEvent,
  testDavClient,
} from "../setup/dav-helpers.js";
import { type MomentContext, rawMail, setupMoment } from "../setup/moment-context.js";
import { startService } from "../setup/service.js";
import { waitFor } from "../setup/wait-for.js";

/**
 * What two passes over the same state must leave alone: the version of every content row, and
 * every sealed byte of the rows that carry the sync's own bookkeeping.
 */
async function state(sql: postgres.Sql) {
  const [{ all }] = await sql`
    SELECT jsonb_build_object(
      'messages', (SELECT jsonb_object_agg(id, xmin::text) FROM messages),
      'attachments', (SELECT jsonb_object_agg(id, xmin::text) FROM attachments),
      'objects', (SELECT jsonb_object_agg(id, xmin::text) FROM dav_objects),
      'folders', (SELECT jsonb_object_agg(id, ARRAY[imap_name, display_name, sync_error]) FROM folders),
      'collections', (SELECT jsonb_object_agg(id, ARRAY[href, slug, display_name, description, sync_error])
                      FROM dav_collections),
      'accounts', (SELECT jsonb_object_agg(id, ARRAY[name, connection, capabilities, state_error]) FROM accounts),
      'dav_accounts', (SELECT jsonb_object_agg(id, ARRAY[name, connection, discovered, state_error])
                       FROM dav_accounts)) AS all`;
  return all;
}

/** Journal lines about anything but an account changing its state. */
const news = (sql: postgres.Sql) =>
  sql`SELECT type, op, changed FROM journal WHERE changed IS DISTINCT FROM ARRAY['state']`;

const passes = () => new Promise((resolve) => setTimeout(resolve, 4_000));

describe("E2E: what did not change is not written", () => {
  let ctx: MomentContext;
  afterEach(async () => {
    await ctx?.close();
  });

  test.each([
    ["qresync", []],
    ["condstore", ["QRESYNC"]],
    ["full", ["QRESYNC", "CONDSTORE"]],
  ])("mail, tier %s: further passes and a restart", async (tier, hidden) => {
    ctx = await setupMoment("unchanged", ["Work"]);
    ctx.imapRelay.hide(...hidden);
    await ctx.mua.append("INBOX", rawMail("plain"), ["\\Seen", "Reise", "Arbeit"]);
    await ctx.mua.append("INBOX", rawMail("anonymous", { messageId: null }));
    await ctx.mua.append("INBOX", rawMail("large", { extra: [`X-Pad: ${"p".repeat(4_000)}`] }));
    await ctx.mua.append("Work", withAttachment(), ["\\Flagged"]);
    const options = { config: { MAX_MESSAGE_BYTES: 3_000 } };
    await ctx.start(options);
    await ctx.reaches("active");
    await waitFor(async () => (await ctx.rows("messages")).length === 4);
    const [{ sync_tier }] = await ctx.pgSql`SELECT sync_tier FROM sync_state`;
    expect(sync_tier).toBe(tier);
    await passes();

    const before = await state(ctx.pgSql);
    expect(Object.keys(before.attachments)).toHaveLength(1);
    await ctx.pgSql`DELETE FROM journal`;
    await passes();
    expect(await state(ctx.pgSql)).toEqual(before);
    await ctx.service.stop();
    await ctx.start(options);
    await ctx.reaches("active");
    await passes();
    expect(await state(ctx.pgSql)).toEqual(before);
    expect(await news(ctx.pgSql)).toEqual([]);
  });

  test("a message fetched again gets its marks only", async () => {
    ctx = await setupMoment("unchanged-again");
    await ctx.mua.append("INBOX", withAttachment(), ["Reise"]);
    await ctx.start();
    await ctx.reaches("active");
    await waitFor(async () => (await ctx.rows("messages")).length === 1);
    const content = () =>
      ctx.pgSql`SELECT m.id, m.envelope, m.raw_source, m.body_text, m.keywords, a.id AS file, a.data
                FROM messages m JOIN attachments a ON a.message_id = m.id`;
    const before = [...(await content())];
    await ctx.service.stop();
    // A row the mirror believes gone although the server has it: the next start fetches it.
    await ctx.pgSql.begin(async (tx) => {
      await tx`SET LOCAL postimap.writer = 'sync'`;
      await tx`UPDATE messages SET expunged_at = now()`;
    });
    await ctx.start();
    await waitFor(
      async () => (await ctx.pgSql`SELECT 1 FROM messages WHERE expunged_at IS NULL`).length === 1,
      { timeout: 15_000 },
    );
    expect([...(await content())]).toEqual(before);
  });
});

test("E2E: what did not change is not written: calendars and contacts", async () => {
  const ctx = await setupDavE2EContext("unchanged-dav");
  const client = testDavClient(ctx.davUsername);
  const calendar = await createTestCalendar(client);
  const book = await createTestAddressbook(client);
  for (const uid of ["a", "b", "c"]) {
    await client.put(`${calendar}${uid}.ics`, sampleEvent(uid), "text/calendar", { create: true });
    await client.put(`${book}${uid}.vcf`, sampleContact(uid), "text/vcard", { create: true });
  }
  // Every pass compares entry by entry instead of trusting the server's change marker.
  const options = { dav: { FULL_RECONCILE_SECONDS: 0 } };
  let service = await startService(ctx.schema, options);
  try {
    await waitFor(async () => (await ctx.pgSql`SELECT 1 FROM dav_objects`).length === 6, {
      timeout: 20_000,
    });
    await passes();
    const before = await state(ctx.pgSql);
    await ctx.pgSql`DELETE FROM journal`;
    await passes();
    expect(await state(ctx.pgSql)).toEqual(before);

    // The server does not know the marker the mirror holds for the calendar.
    await ctx.pgSql.begin(async (tx) => {
      await tx`SET LOCAL postimap.writer = 'sync'`;
      await tx`UPDATE dav_collections SET sync_token = 'http://radicale.org/ns/sync/gone', ctag = 'x'`;
    });
    await service.stop();
    service = await startService(ctx.schema, { dav: { FULL_RECONCILE_SECONDS: 3_600 } });
    await passes();
    expect(await state(ctx.pgSql)).toEqual(before);
    expect(await news(ctx.pgSql)).toEqual([]);

    // Each entry has another marker on the server than here, and the same content.
    const content = () => ctx.pgSql`SELECT id, data, envelope, href FROM dav_objects ORDER BY id`;
    const stored = [...(await content())];
    await service.stop();
    await ctx.pgSql.begin(async (tx) => {
      await tx`SET LOCAL postimap.writer = 'sync'`;
      await tx`UPDATE dav_objects SET etag = 'another'`;
    });
    service = await startService(ctx.schema, options);
    await waitFor(
      async () => (await ctx.pgSql`SELECT 1 FROM dav_objects WHERE etag = 'another'`).length === 0,
      { timeout: 15_000 },
    );
    expect([...(await content())]).toEqual(stored);
  } finally {
    await service.stop();
    await teardownDavE2EContext(ctx);
  }
}, 90_000);

function withAttachment(): Buffer {
  return Buffer.from(
    [
      "From: Friend <friend@elsewhere.test>",
      "To: me@test.local",
      "Subject: with a file",
      "Message-ID: <file@elsewhere.test>",
      "MIME-Version: 1.0",
      'Content-Type: multipart/mixed; boundary="b"',
      "",
      "--b",
      "Content-Type: text/html; charset=utf-8",
      "",
      "<p>see the file</p>",
      "--b",
      'Content-Type: application/pdf; name="report.pdf"',
      "Content-Disposition: attachment",
      "Content-Transfer-Encoding: base64",
      "",
      "JVBERi0xLjQ=",
      "--b--",
      "",
    ].join("\r\n"),
  );
}
