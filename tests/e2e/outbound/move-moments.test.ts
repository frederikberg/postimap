import { afterEach, describe, expect, test } from "vitest";
import {
  countOnServer,
  type MomentContext,
  rawMail,
  setupMoment,
} from "../../setup/moment-context.js";
import { pauseAt } from "../../setup/pause-point.js";
import { testKeys } from "../../setup/test-keys.js";
import { waitFor } from "../../setup/wait-for.js";

let ctx: MomentContext;
afterEach(async () => {
  testKeys.unlock(ctx?.holderId);
  await ctx?.close();
});

let moved: string;
let work: string;

/** One mirrored mail in INBOX, and nothing yet on the consumer's journal. */
async function running(raw: Buffer, hide: string[] = []): Promise<void> {
  ctx = await setupMoment("move", ["Work"]);
  ctx.imapRelay.hide(...hide);
  await ctx.mua.append("INBOX", raw);
  await ctx.start();
  await ctx.reaches("active");
  await waitFor(async () => (await ctx.rows("messages")).length === 1);
  moved = (await ctx.rows("messages"))[0].id;
  work = (await ctx.rows("folders")).find((folder) => folder.imap_name === "Work").id;
  await ctx.pgSql`DELETE FROM journal`;
}

const move = () =>
  ctx.pgSql`UPDATE messages SET folder_id = ${work}, imap_uid = NULL WHERE id = ${moved}`;

/** One mail on the server, one row for it, the same as before, and nobody told of new mail. */
async function expectMovedOnce(): Promise<void> {
  await waitFor(
    async () =>
      (
        await ctx.pgSql`SELECT 1 FROM messages WHERE id = ${moved} AND imap_uid IS NOT NULL
                        AND NOT EXISTS (SELECT 1 FROM sync_queue WHERE status <> 'completed')`
      ).length > 0,
    { timeout: 30_000 },
  );
  // Both folders are compared with the server a few times more.
  await new Promise((resolve) => setTimeout(resolve, 2_500));
  expect(await countOnServer(ctx.mua, "INBOX")).toBe(0);
  expect(await countOnServer(ctx.mua, "Work")).toBe(1);
  const live = (await ctx.rows("messages")).filter((row) => row.expunged_at === null);
  expect(live.map((row) => [row.id, row.folder_id])).toEqual([[moved, work]]);
  expect(await ctx.pgSql`SELECT 1 FROM journal WHERE type = 'message' AND op = 'insert'`).toEqual(
    [],
  );
  expect(await ctx.pgSql`SELECT 1 FROM sync_notifications`).toHaveLength(0);
}

const attempts = async () => (await ctx.pgSql`SELECT attempts FROM sync_queue`)[0].attempts;

const withId = () => rawMail("moved");
const withoutId = () => rawMail("moved", { messageId: null });

describe("E2E: a move broken off in the middle ends as one move", () => {
  /** The server makes the move and its answer never arrives. */
  async function moveUnheard(): Promise<void> {
    let unheard = false;
    ctx.imapRelay.onCommand((command) => {
      if (!/UID MOVE/.test(command)) return "pass";
      unheard = true;
      return "swallow answer";
    });
    await move();
    await waitFor(() => unheard, { timeout: 15_000 });
    await waitFor(async () => (await countOnServer(ctx.mua, "Work")) === 1, { timeout: 15_000 });
    ctx.imapRelay.onCommand(null);
  }

  test.each([
    ["with a Message-ID", withId],
    ["without one", withoutId],
  ])("the answer is lost with the line, a mail %s", async (_name, raw) => {
    await running(raw());
    await moveUnheard();
    ctx.imapRelay.cut();
    await expectMovedOnce();
  });

  test.each([
    ["with a Message-ID", withId],
    ["without one", withoutId],
  ])("the account is locked before the answer, a mail %s", async (_name, raw) => {
    await running(raw());
    await moveUnheard();
    await ctx.lock();
    await ctx.reaches("locked");
    expect(await attempts()).toBe(0);
    ctx.unlock();
    await expectMovedOnce();
  });

  test("the process dies before the answer", async () => {
    await running(withId());
    await moveUnheard();
    await ctx.service.crash();
    await ctx.restart();
    await expectMovedOnce();
  });

  test("the account is locked while the new number is written down: no attempt spent", async () => {
    await running(withId());
    const pause = await pauseAt(ctx.pgSql, {
      table: "messages",
      event: "UPDATE",
      when: "NEW.imap_uid IS NOT NULL AND OLD.imap_uid IS NULL",
    });
    await move();
    await pause.reached();
    await ctx.lock();
    await pause.release();
    await ctx.reaches("locked");
    ctx.unlock();
    await expectMovedOnce();
    expect(await attempts()).toBe(0);
  });

  test("a server without MOVE: the line breaks after the copy, before the original goes", async () => {
    await running(withId(), ["MOVE"]);
    let broken = 0;
    ctx.imapRelay.onCommand((command) =>
      /UID STORE.*Deleted/i.test(command) && broken++ === 0 ? "cut" : "pass",
    );
    await move();
    await waitFor(() => broken > 0, { timeout: 15_000 });
    expect(await countOnServer(ctx.mua, "Work")).toBe(1);
    await expectMovedOnce();
  });
});
