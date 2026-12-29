import { afterEach, describe, expect, test } from "vitest";
import type { AccountConnection } from "../../../src/sync/account-sync.js";
import { type MomentContext, rawMail, setupMoment } from "../../setup/moment-context.js";
import { pauseAt } from "../../setup/pause-point.js";
import { insertAccount } from "../../setup/sealed-fixtures.js";
import { sealOf, testKeys } from "../../setup/test-keys.js";
import { waitFor } from "../../setup/wait-for.js";

let ctx: MomentContext;
afterEach(async () => {
  testKeys.unlock(ctx?.holderId);
  await ctx?.close();
});

const names = (count: number, prefix = "m") =>
  Array.from({ length: count }, (_, i) => `${prefix}${String(i).padStart(2, "0")}`);

const mails = new Map<string, Buffer>();
function mail(subject: string): Buffer {
  if (!mails.has(subject)) mails.set(subject, rawMail(subject));
  return mails.get(subject) as Buffer;
}

async function put(folder: string, subjects: string[], flags: string[] = []): Promise<void> {
  for (const subject of subjects) await ctx.mua.append(folder, mail(subject), flags);
}

/** The subjects mirrored right now, sorted: a hole or a double shows as a difference. */
async function mirrored(): Promise<string[]> {
  const rows = (await ctx.rows("messages")).filter((row) => row.expunged_at === null);
  return rows.map((row) => row.subject).sort();
}

async function mirrors(subjects: string[]): Promise<void> {
  const wanted = [...subjects].sort().join();
  await waitFor(async () => (await mirrored()).join() === wanted, { timeout: 25_000 }).catch(
    async () => expect(await mirrored()).toEqual([...subjects].sort()),
  );
}

/** Which mails a consumer is told of as new, by subject. */
async function announced(): Promise<string[]> {
  const byId = new Map((await ctx.rows("messages")).map((row) => [row.id, row.subject]));
  const lines = await ctx.pgSql`
    SELECT row_id FROM journal WHERE type = 'message' AND op = 'insert' AND NOT replay`;
  return lines.map((line) => byId.get(line.row_id) ?? "a row that is gone").sort();
}

const forget = () => ctx.pgSql`DELETE FROM journal`;
/** Several cycles of every loop. */
const aWhile = () => new Promise((resolve) => setTimeout(resolve, 2_500));

/** What can cut a copy short. Each returns once the service had to stop, and undoes itself. */
const interruptions: [string, (release: () => Promise<void>) => Promise<void>][] = [
  [
    "the person is locked",
    async (release) => {
      await ctx.lock();
      await release();
      await ctx.reaches("locked");
      await put("INBOX", ["zz"]);
      ctx.unlock();
    },
  ],
  [
    "the mail server's line breaks",
    async (release) => {
      ctx.imapRelay.cut();
      await put("INBOX", ["zz"]);
      await release();
    },
  ],
  [
    "the process dies",
    async (release) => {
      await ctx.service.crash();
      await release();
      await put("INBOX", ["zz"]);
      await ctx.restart();
    },
  ],
  [
    "the database fails over",
    async (release) => {
      const back = ctx.service.pg.outage(3_000);
      await release();
      await put("INBOX", ["zz"]);
      await back;
    },
  ],
];

describe("E2E: a copy cut short in the middle leaves no hole", () => {
  test.each(interruptions)(
    "first copy, %s: all of it arrives, announced as one",
    async (_n, cut) => {
      ctx = await setupMoment("copy-first");
      await put("INBOX", names(12));
      const pause = await pauseAt(ctx.pgSql, { table: "messages", event: "INSERT", after: 5 });
      await ctx.start();
      await pause.reached();
      await cut(() => pause.release());

      await mirrors([...names(12), "zz"]);
      await aWhile();
      // Mail that came while the first copy was open belongs to it or comes after it as new.
      expect((await announced()).filter((subject) => subject !== "zz")).toEqual([]);
      const done = await ctx.pgSql`
      SELECT 1 FROM journal WHERE type = 'folder' AND op = 'sync_complete' AND container_id = ${ctx.folderId}`;
      expect(done).toHaveLength(1);
    },
  );

  test.each(interruptions)("later mail, %s: each is announced exactly once", async (_n, cut) => {
    ctx = await setupMoment("copy-later");
    await put("INBOX", ["old"]);
    await ctx.start();
    await ctx.reaches("active");
    await mirrors(["old"]);
    await ctx.copied();
    const pause = await pauseAt(ctx.pgSql, { table: "messages", event: "INSERT", after: 5 });
    await put("INBOX", names(12));
    await pause.reached();
    await cut(() => pause.release());

    await mirrors(["old", ...names(12), "zz"]);
    await aWhile();
    expect(await announced()).toEqual([...names(12), "zz"]);
  });

  test.each([
    ["locked", async () => ctx.lock(), async () => ctx.unlock()],
    ["down", async () => ctx.service.stop(), async () => void (await ctx.start())],
  ])("marks changed while the account is %s arrive afterwards", async (_n, away, back) => {
    ctx = await setupMoment("marks-away");
    await put("INBOX", ["read", "starred", "gone"]);
    await ctx.start();
    await ctx.reaches("active");
    await mirrors(["read", "starred", "gone"]);
    await away();
    await ctx.mua.mailboxOpen("INBOX");
    await ctx.mua.messageFlagsAdd("1", ["\\Seen"]);
    await ctx.mua.messageFlagsAdd("2", ["\\Flagged", "Reise"]);
    await ctx.mua.messageDelete("3");
    await back();

    await mirrors(["read", "starred"]);
    await waitFor(
      async () => {
        const rows = await ctx.rows("messages");
        return (
          rows.find((row) => row.subject === "read")?.is_seen &&
          rows.find((row) => row.subject === "starred")?.is_flagged &&
          rows.find((row) => row.subject === "starred")?.keywords?.includes("Reise")
        );
      },
      { timeout: 15_000 },
    );
  });
});

describe("E2E: old mail copied again stays old", () => {
  /** The server renumbers a folder: the same name with other content behind it. */
  async function renumber(folder: string, subjects: string[]): Promise<void> {
    await ctx.mua.mailboxClose().catch(() => {});
    await ctx.mua.mailboxDelete(folder);
    await ctx.mua.mailboxCreate(folder);
    await put(folder, subjects);
  }

  async function runningWith(folder: string, subjects: string[]): Promise<void> {
    ctx = await setupMoment("renumbered", [folder]);
    await put(folder, subjects);
    await ctx.start();
    await ctx.reaches("active");
    await mirrors(subjects);
    await ctx.copied();
    await forget();
  }

  test("renumbered while the account is locked, with new mail in between", async () => {
    await runningWith("Work", names(6));
    await ctx.lock();
    await ctx.reaches("locked");
    await renumber("Work", [...names(6), "new"]);
    ctx.unlock();

    await mirrors([...names(6), "new"]);
    await aWhile();
    expect(await announced()).toEqual(["new"]);
    const removed = await ctx.pgSql`
      SELECT replay FROM journal WHERE type = 'message' AND op = 'delete'`;
    expect(removed.length).toBe(6);
    expect(removed.every((line) => line.replay)).toBe(true);
  });

  test("the folder vanishes and reappears while the service runs", async () => {
    await runningWith("Work", names(6));
    await ctx.mua.mailboxDelete("Work");
    await waitFor(
      async () => (await ctx.pgSql`SELECT 1 FROM folders WHERE deleted_at IS NOT NULL`).length > 0,
    );
    await ctx.mua.mailboxCreate("Work");
    await put("Work", [...names(6), "new"]);

    await mirrors([...names(6), "new"]);
    await aWhile();
    expect(await announced()).toEqual(["new"]);
  });

  test.each(interruptions)("the copy after a renumbering is cut short: %s", async (_n, cut) => {
    await runningWith("Work", names(12));
    await ctx.lock();
    await ctx.reaches("locked");
    await renumber("Work", [...names(12), "new"]);
    const pause = await pauseAt(ctx.pgSql, { table: "messages", event: "INSERT", after: 5 });
    ctx.unlock();
    await pause.reached();
    await cut(() => pause.release());

    await mirrors([...names(12), "new", "zz"]);
    await aWhile();
    expect(await announced()).toEqual(["new", "zz"]);
    expect(await ctx.pgSql`SELECT 1 FROM folder_replays`).toHaveLength(0);
  });

  test("writes queued across a renumbering: a move in still lands, a mark and a delete hit no other mail", async () => {
    await runningWith("Work", ["marked"]);
    await put("INBOX", ["moved"]);
    await mirrors(["marked", "moved"]);
    await ctx.lock();
    await ctx.reaches("locked");
    await renumber("Work", ["marked"]);
    await ctx.pgSql`UPDATE messages SET folder_id = (SELECT m.folder_id FROM messages m WHERE m.folder_id <> ${ctx.folderId} LIMIT 1), imap_uid = NULL
                    WHERE folder_id = ${ctx.folderId}`;
    await ctx.pgSql`UPDATE messages SET is_flagged = true WHERE folder_id <> ${ctx.folderId} AND imap_uid IS NOT NULL`;
    // Whoever takes the old number for the new folder acts on this one.
    const [{ id: marked }] = await ctx.pgSql`
      SELECT id FROM messages WHERE folder_id <> ${ctx.folderId} AND imap_uid IS NOT NULL`;
    await ctx.pgSql`UPDATE messages SET expunged_at = now() WHERE id = ${marked}`;
    ctx.unlock();

    await waitFor(
      async () => (await ctx.pgSql`SELECT 1 FROM messages WHERE imap_uid IS NOT NULL`).length === 2,
      { timeout: 20_000 },
    );
    await aWhile();
    await mirrors(["marked", "moved"]);
    expect((await ctx.mua.status("Work", { messages: true })).messages).toBe(2);
    // The delete says it for the mark as well when both were taken up together.
    const notices = await ctx.rows("sync_notifications");
    expect(notices.map((notice) => notice.action)).toContain("delete");
    for (const notice of notices) expect(notice.error_class).toBe("conflict");
  });

  test("writes already taken up when the renumbering is found: one lands, one hits no other mail", async () => {
    await runningWith("Work", ["marked"]);
    await put("INBOX", ["moved"]);
    await mirrors(["marked", "moved"]);
    await ctx.lock();
    await ctx.reaches("locked");
    await renumber("Work", ["marked"]);
    await forget();
    const rows = await ctx.rows("messages");
    const inWork = rows.find((row) => row.subject === "marked");
    const moved = rows.find((row) => row.subject === "moved");
    await ctx.pgSql`UPDATE messages SET folder_id = ${inWork.folder_id}, imap_uid = NULL WHERE id = ${moved.id}`;
    await ctx.pgSql`UPDATE messages SET expunged_at = now() WHERE id = ${inWork.id}`;
    // Taken up, but not begun before the sync has the folder open and wants to give them up.
    const taking = await pauseAt(ctx.pgSql, {
      table: "sync_queue",
      event: "UPDATE",
      when: "NEW.status = 'processing'",
    });
    ctx.unlock();
    await taking.reached();
    await waitFor(
      async () =>
        (
          await ctx.pgSql`SELECT 1 FROM pg_stat_activity
                          WHERE wait_event_type = 'Lock' AND query LIKE '%renumber%' OR
                                wait_event_type = 'Lock' AND query LIKE '%status = ''dead''%'`
        ).length > 0,
      { timeout: 20_000 },
    );
    await taking.release();

    await waitFor(async () => (await ctx.mua.status("Work", { messages: true })).messages === 2, {
      timeout: 20_000,
    });
    await aWhile();
    await mirrors(["marked", "moved"]);
    expect((await ctx.mua.status("Work", { messages: true })).messages).toBe(2);
    expect(await announced()).toEqual([]);
    expect(
      (await ctx.rows("messages")).find((row) => row.id === moved.id)?.imap_uid,
    ).not.toBeNull();
  });

  test("an account removed and added again: its mail is a first copy, not news", async () => {
    await runningWith("Work", names(4));
    const [row] = await ctx.pgSql`SELECT connection FROM accounts`;
    const connection = sealOf(ctx.accountId).openJson<AccountConnection>(
      "account.connection",
      row.connection,
    );
    await ctx.pgSql`DELETE FROM accounts`;
    const again = await insertAccount(ctx.pgSql, { connection });
    await waitFor(
      async () =>
        (await ctx.pgSql`SELECT 1 FROM messages WHERE account_id = ${again}`).length === 4,
      { timeout: 25_000 },
    );
    await aWhile();
    expect(await announced()).toEqual([]);
  });
});
