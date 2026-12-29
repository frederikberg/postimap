import { afterEach, describe, expect, test } from "vitest";
import {
  countOnServer,
  insertMail,
  type MomentContext,
  setupMoment,
} from "../../setup/moment-context.js";
import { pauseAt } from "../../setup/pause-point.js";
import { waitFor } from "../../setup/wait-for.js";

let ctx: MomentContext;
afterEach(async () => {
  await ctx?.close();
});

/** The row being handed over: its identity is written while the server waits for the last line. */
const HANDING_OVER = "NEW.sent_message_id IS NOT NULL AND OLD.sent_message_id IS NULL";
const ACCEPTED = "NEW.sent_at IS NOT NULL AND OLD.sent_at IS NULL";

async function settled(status: string) {
  await waitFor(
    async () => (await ctx.pgSql`SELECT 1 FROM outbox WHERE status = ${status}`).length > 0,
    { timeout: 30_000 },
  );
  return (await ctx.rows("outbox"))[0];
}

/** Long enough for every loop that could wrongly send once more. */
const aWhile = () => new Promise((resolve) => setTimeout(resolve, 3_000));

const taken = () => ctx.smtp.mails.filter((mail) => mail.complete).length;

async function expectUnconfirmed(row: Record<string, unknown>) {
  expect(row).toMatchObject({ status: "dead", error_class: "unconfirmed", sent_at: null });
  const [notice] = await ctx.rows("sync_notifications");
  expect(notice).toMatchObject({
    action: "send",
    error_class: "unconfirmed",
    detail: { subject: "moment", to: ["friend@elsewhere.test"] },
  });
}

describe("E2E: a mail is never sent twice and never lost, whatever breaks while it leaves", () => {
  test.each([
    ["no answer at all", ""],
    ["half an acceptance", "250 2.0.0 Ok: queu"],
    ["half a refusal", "45"],
    ["an answer that is none", "354 go ahead\r\n"],
  ])("the line breaks after the end of the message, with %s", async (_name, answer) => {
    ctx = await setupMoment("send-cut", ["Sent"]);
    ctx.smtp.onEnd((socket) => (answer ? socket.end(answer) : socket.destroy()));
    await insertMail(ctx, { subject: "moment" });
    await ctx.start();

    await expectUnconfirmed(await settled("dead"));
    await aWhile();
    expect(taken()).toBe(1);
    expect(await countOnServer(ctx.mua, "Sent")).toBe(0);
  });

  test("the line breaks after the end, and the server's own copy in Sent proves it left", async () => {
    ctx = await setupMoment("send-proof", ["Sent"]);
    ctx.smtp.onEnd((socket, mail) => {
      void ctx.mua.append("Sent", Buffer.from(mail.raw, "latin1")).then(() => socket.destroy());
    });
    await insertMail(ctx, { subject: "moment" });
    await ctx.start();

    expect((await settled("sent")).sent_at).not.toBeNull();
    await aWhile();
    expect(taken()).toBe(1);
    expect(await countOnServer(ctx.mua, "Sent")).toBe(1);
  });

  test("a refusal after the whole message means it did not leave: it is tried again", async () => {
    ctx = await setupMoment("send-refused", ["Sent"]);
    ctx.smtp.onEnd("451 4.3.0 try again later", "250 2.0.0 taken");
    await insertMail(ctx, { subject: "moment" });
    await ctx.start();

    expect(await settled("sent")).toMatchObject({ attempts: 1 });
    await aWhile();
    expect(taken()).toBe(2);
    expect(await countOnServer(ctx.mua, "Sent")).toBe(1);
  });

  test("a recipient the server refuses while it takes the mail for the others is told of", async () => {
    ctx = await setupMoment("send-partly", ["Sent"]);
    ctx.smtp.refuse("nobody@elsewhere.test", "550 5.1.1 no such user");
    await insertMail(ctx, {
      subject: "moment",
      to: ["friend@elsewhere.test", "nobody@elsewhere.test"],
    });
    await ctx.start();

    await settled("sent");
    await aWhile();
    expect(ctx.smtp.mails.map((mail) => mail.recipients)).toEqual([["friend@elsewhere.test"]]);
    const notices = await ctx.rows("sync_notifications");
    expect(notices).toMatchObject([
      {
        action: "recipients",
        error_class: "server_refused",
        detail: { subject: "moment", to: ["nobody@elsewhere.test"] },
      },
    ]);
    expect(notices[0].error).toContain("no such user");
  });

  test("the line breaks before the end: nothing left, and it is sent on the next attempt", async () => {
    ctx = await setupMoment("send-early", ["Sent"]);
    const pause = await pauseAt(ctx.pgSql, {
      table: "outbox",
      event: "UPDATE",
      when: HANDING_OVER,
    });
    await insertMail(ctx, { subject: "moment" });
    await ctx.start();
    await pause.reached();
    ctx.smtp.cut();
    // The service learns of the break while its own write is still under way.
    await new Promise((resolve) => setTimeout(resolve, 300));
    await pause.release();

    expect(await settled("sent")).toMatchObject({ attempts: 1 });
    expect(ctx.smtp.mails.map((mail) => mail.complete)).toEqual([false, true]);
  });

  test("the process dies before the end of the message: it is sent once after the restart", async () => {
    ctx = await setupMoment("send-die-early", ["Sent"]);
    const pause = await pauseAt(ctx.pgSql, {
      table: "outbox",
      event: "UPDATE",
      when: HANDING_OVER,
    });
    await insertMail(ctx, { subject: "moment" });
    const service = await ctx.start();
    await pause.reached();
    await service.crash();
    await pause.release();
    await ctx.restart();

    const row = await settled("sent").catch(() => settled("dead"));
    await aWhile();
    // The write can have reached the database although nobody heard so: then it is unsure.
    if (row.status === "dead") await expectUnconfirmed(row);
    expect(taken()).toBe(row.status === "sent" ? 1 : 0);
  });

  test("the process dies between the server's acceptance and the note of it", async () => {
    ctx = await setupMoment("send-die-late", ["Sent"]);
    const pause = await pauseAt(ctx.pgSql, { table: "outbox", event: "UPDATE", when: ACCEPTED });
    await insertMail(ctx, { subject: "moment" });
    const service = await ctx.start();
    await pause.reached();
    await service.crash();
    await ctx.pgSql`SELECT pg_terminate_backend(pid) FROM pg_locks WHERE locktype = 'advisory' AND NOT granted
                    AND database = (SELECT oid FROM pg_database WHERE datname = current_database())
                    AND pid IN (SELECT pid FROM pg_stat_activity WHERE query LIKE '%sent_at%' AND query NOT LIKE '%pg_locks%')`;
    await pause.release();
    await ctx.restart();

    await expectUnconfirmed(await settled("dead"));
    await aWhile();
    expect(taken()).toBe(1);
  });

  test("the process dies with the copy filed but the row not finished: one mail, one copy", async () => {
    ctx = await setupMoment("send-die-filed", ["Sent"]);
    const pause = await pauseAt(ctx.pgSql, {
      table: "outbox",
      event: "UPDATE",
      when: "NEW.status = 'sent'",
    });
    await insertMail(ctx, { subject: "moment" });
    const service = await ctx.start();
    await pause.reached();
    await service.crash();
    await pause.release();
    await ctx.restart();

    await settled("sent");
    await aWhile();
    expect(taken()).toBe(1);
    expect(await countOnServer(ctx.mua, "Sent")).toBe(1);
  });

  test("locked between the server's acceptance and the Sent copy: goes on with the copy", async () => {
    ctx = await setupMoment("send-lock-late", ["Sent"]);
    const pause = await pauseAt(ctx.pgSql, { table: "outbox", event: "UPDATE", when: ACCEPTED });
    await insertMail(ctx, { subject: "moment" });
    await ctx.start();
    await pause.reached();
    await ctx.lock();
    await ctx.reaches("locked");
    await pause.release();
    await aWhile();
    const [waiting] = await ctx.rows("outbox");
    expect(waiting).toMatchObject({ attempts: 0, error: null });
    expect(waiting.sent_at).not.toBeNull();

    ctx.unlock();
    expect(await settled("sent")).toMatchObject({ attempts: 0 });
    await aWhile();
    expect(taken()).toBe(1);
    expect(await countOnServer(ctx.mua, "Sent")).toBe(1);
  });

  test("locked while the message is being handed over: it leaves once, with no attempt spent", async () => {
    ctx = await setupMoment("send-lock-handover", ["Sent"]);
    const pause = await pauseAt(ctx.pgSql, {
      table: "outbox",
      event: "UPDATE",
      when: HANDING_OVER,
    });
    await insertMail(ctx, { subject: "moment" });
    await ctx.start();
    await pause.reached();
    await ctx.lock();
    await pause.release();
    await ctx.reaches("locked");
    ctx.unlock();

    expect(await settled("sent")).toMatchObject({ attempts: 0 });
    await aWhile();
    expect(taken()).toBe(1);
    expect(await countOnServer(ctx.mua, "Sent")).toBe(1);
  });

  test("a draft whose saving is cut off after the server has it is saved once", async () => {
    ctx = await setupMoment("draft-die", ["Drafts"]);
    const pause = await pauseAt(ctx.pgSql, {
      table: "outbox",
      event: "UPDATE",
      when: "NEW.status = 'sent'",
    });
    await insertMail(ctx, { kind: "draft", subject: "moment" });
    const service = await ctx.start();
    await pause.reached();
    await service.crash();
    await pause.release();
    await ctx.restart();

    await settled("sent");
    expect(await countOnServer(ctx.mua, "Drafts")).toBe(1);
  });

  test.each([
    ["before the end of the message", HANDING_OVER],
    ["while its acceptance is noted", ACCEPTED],
    ["while it is marked as done", "NEW.status = 'sent'"],
  ])("the database goes away %s: the row is finished without a restart", async (_name, when) => {
    ctx = await setupMoment("send-pg-cut", ["Sent"]);
    const pause = await pauseAt(ctx.pgSql, { table: "outbox", event: "UPDATE", when });
    await insertMail(ctx, { subject: "moment" });
    const service = await ctx.start({ config: { BATCH_STALL_SECONDS: 6 } });
    await pause.reached();
    const back = service.pg.outage(5_000);
    await pause.release();
    await back;

    await settled("sent");
    await aWhile();
    expect(taken()).toBe(1);
    expect(await countOnServer(ctx.mua, "Sent")).toBe(1);
  });
});
