import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, test } from "vitest";
import { InboundSync } from "../../../src/sync/inbound.js";
import { OutboundProcessor } from "../../../src/sync/outbound.js";
import { simplePlainEmail } from "../../factories/mime.js";
import {
  connectImap,
  type E2EContext,
  getDatabaseUrl,
  setupE2EContext,
  teardownE2EContext,
  testCapabilities,
} from "../../setup/e2e-helpers.js";
import { sealRow } from "../../setup/sealed-fixtures.js";
import { sealOf } from "../../setup/test-keys.js";

/**
 * A server that files a message under labels (Gmail) answers a MOVE into a label the
 * message already carries without creating a second copy: the destination UID is the one
 * the message already had, or no UID is reported at all. Dovecot always creates a copy, so
 * the tests stand in for that answer on the client and keep every other step real.
 */
let ctx: E2EContext;

beforeAll(async () => {
  ctx = await setupE2EContext({ emailPrefix: "e2e-move-existing" });
});

afterAll(async () => {
  await teardownE2EContext(ctx);
});

function makeProcessor(): OutboundProcessor {
  return new OutboundProcessor(
    ctx.db,
    getDatabaseUrl(ctx.schema),
    () => ctx.imapClient,
    async () => testCapabilities,
    60_000,
    60_000,
    2,
    sealOf,
  );
}

interface Labelled {
  srcId: string;
  srcName: string;
  dstId: string;
  dstName: string;
  headerId: string;
  /** The row mirroring the copy the destination already held. */
  existingId: string;
  /** The row mirroring the source copy: the one a consumer moves. */
  movedId: string;
  srcUid: number;
  dstUid: number;
}

/** The same message in two folders, both mirrored. */
async function seedLabelled(): Promise<Labelled> {
  const tag = randomUUID().slice(0, 8);
  const srcName = `LabelSrc-${tag}`;
  const dstName = `LabelDst-${tag}`;
  const headerId = `<label-${tag}@test.local>`;
  const raw = Buffer.from(simplePlainEmail({ subject: `Labelled ${tag}`, messageId: headerId }));

  const setup = await connectImap({ user: ctx.testEmail, password: ctx.testPassword });
  try {
    await setup.mailboxCreate(srcName);
    await setup.mailboxCreate(dstName);
    await setup.append(srcName, raw);
    await setup.append(dstName, raw);
  } finally {
    await setup.logout();
  }

  const srcId = randomUUID();
  const dstId = randomUUID();
  await ctx.pgSql.begin(async (tx) => {
    await tx`SET LOCAL postimap.writer = 'sync'`;
    await tx`INSERT INTO folders ${tx([sealRow("folders", { id: srcId, account_id: ctx.accountId, imap_name: srcName }), sealRow("folders", { id: dstId, account_id: ctx.accountId, imap_name: dstName })])}`;
  });

  const inbound = new InboundSync(ctx.imapClient, ctx.db, sealOf(ctx.accountId), testCapabilities);
  await inbound.fullSync(srcId, srcName);
  await inbound.fullSync(dstId, dstName);

  const [moved] = await ctx.pgSql<{ id: string; imap_uid: string }[]>`
    SELECT id, imap_uid FROM messages WHERE folder_id = ${srcId}`;
  const [existing] = await ctx.pgSql<{ id: string; imap_uid: string }[]>`
    SELECT id, imap_uid FROM messages WHERE folder_id = ${dstId}`;
  expect(moved).toBeDefined();
  expect(existing).toBeDefined();
  return {
    srcId,
    srcName,
    dstId,
    dstName,
    headerId,
    existingId: existing.id,
    movedId: moved.id,
    srcUid: Number(moved.imap_uid),
    dstUid: Number(existing.imap_uid),
  };
}

/** What the app does to move a message: write the destination folder, clear the UID. */
async function consumerMoves(l: Labelled): Promise<void> {
  await ctx.pgSql`UPDATE messages SET folder_id = ${l.dstId}, imap_uid = NULL WHERE id = ${l.movedId}`;
}

/**
 * Makes MOVE behave like a label change: the message leaves the source and the answer
 * names `reply` as its UID in the destination (or nothing, for `null`).
 */
function answerMoveAsLabel(l: Labelled, reply: "existing-uid" | null): () => void {
  const client = ctx.imapClient.client;
  // biome-ignore lint/suspicious/noExplicitAny: replacing an instance method for the test
  (client as any).messageMove = async (uids: number[]) => {
    await client.messageDelete(uids, { uid: true });
    return {
      path: l.srcName,
      destination: l.dstName,
      uidMap: reply ? new Map([[l.srcUid, l.dstUid]]) : undefined,
    };
  };
  return () => {
    // biome-ignore lint/suspicious/noExplicitAny: undoing the instance-level replacement
    delete (client as any).messageMove;
  };
}

async function liveRowsIn(folderId: string) {
  return ctx.pgSql<{ id: string; imap_uid: string | null }[]>`
    SELECT id, imap_uid FROM messages
    WHERE folder_id = ${folderId} AND expunged_at IS NULL ORDER BY imap_uid`;
}

async function queueStatuses(messageId: string): Promise<string[]> {
  const rows = await ctx.pgSql<{ status: string }[]>`
    SELECT status FROM sync_queue WHERE message_id = ${messageId} AND action = 'move'`;
  return rows.map((r) => r.status);
}

describe("E2E: moving a message into a folder that already holds it", () => {
  test.each([
    ["the server names the existing UID", "existing-uid" as const],
    ["the server names no UID", null],
  ])("%s: the destination ends with one row for the message", async (_label, reply) => {
    const l = await seedLabelled();
    await consumerMoves(l);

    const restore = answerMoveAsLabel(l, reply);
    try {
      await makeProcessor().drain(ctx.accountId);
    } finally {
      restore();
    }

    expect(await queueStatuses(l.movedId)).toEqual(["completed"]);
    const rows = await liveRowsIn(l.dstId);
    expect(rows.map((r) => Number(r.imap_uid))).toEqual([l.dstUid]);
    expect(rows[0].id).toBe(l.existingId);
    expect(await liveRowsIn(l.srcId)).toHaveLength(0);
  });

  test("a placeholder a failed move left behind is resolved on the next sync of its folder", async () => {
    const l = await seedLabelled();
    // The state production was left in: the moved row sits in the destination with no UID
    // and nothing queued that would ever give it one.
    await ctx.pgSql.begin(async (tx) => {
      await tx`SET LOCAL postimap.writer = 'sync'`;
      await tx`UPDATE messages SET folder_id = ${l.dstId}, imap_uid = NULL WHERE id = ${l.movedId}`;
    });
    expect(await liveRowsIn(l.dstId)).toHaveLength(2);

    const inbound = new InboundSync(
      ctx.imapClient,
      ctx.db,
      sealOf(ctx.accountId),
      testCapabilities,
    );
    await inbound.fullSync(l.dstId, l.dstName);
    let rows = await liveRowsIn(l.dstId);
    expect(rows.map((r) => r.id)).toEqual([l.existingId]);

    // The same placeholder when the server holds a copy no row mirrors yet: it takes that
    // UID instead of leaving the folder with a second row once the copy is fetched.
    const raw = Buffer.from(simplePlainEmail({ subject: "adopt", messageId: l.headerId }));
    const setup = await connectImap({ user: ctx.testEmail, password: ctx.testPassword });
    try {
      await setup.append(l.dstName, raw);
    } finally {
      await setup.logout();
    }
    await ctx.pgSql.begin(async (tx) => {
      await tx`SET LOCAL postimap.writer = 'sync'`;
      await tx`UPDATE messages SET expunged_at = NULL, imap_uid = NULL WHERE id = ${l.movedId}`;
    });
    await inbound.syncFolder(l.dstId, l.dstName);
    rows = await liveRowsIn(l.dstId);
    expect(rows).toHaveLength(2);
    expect(rows.every((r) => r.imap_uid !== null)).toBe(true);
  });
});
