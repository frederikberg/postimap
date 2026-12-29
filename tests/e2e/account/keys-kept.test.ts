import { afterEach, describe, expect, test } from "vitest";
import {
  insertMail,
  type MomentContext,
  rawMail,
  setupMoment,
} from "../../setup/moment-context.js";
import { changeSealKey, raiseGeneration, testKeys } from "../../setup/test-keys.js";
import { waitFor } from "../../setup/wait-for.js";

let ctx: MomentContext;
afterEach(async () => {
  testKeys.unlock(ctx?.holderId);
  testKeys.down = false;
  await ctx?.close();
});

async function arrives(subject: string): Promise<void> {
  await ctx.mua.append("INBOX", rawMail(subject));
  await waitFor(async () => (await ctx.rows("messages")).some((row) => row.subject === subject), {
    timeout: 15_000,
  });
}

const holds = () => ctx.service.vault.ring(ctx.accountId) !== null;
/** Several rounds of comparing the held keys with the keeper. */
const rounds = () => new Promise((resolve) => setTimeout(resolve, 1_500));

async function running(): Promise<void> {
  ctx = await setupMoment("keys-kept", ["Sent"]);
  await ctx.start();
  await ctx.reaches("active");
}

describe("E2E: a keeper that has or says nothing stops no mail", () => {
  test.each([
    ["holds no keys, all its copies restarted", () => testKeys.lock(ctx.holderId)],
    [
      "cannot be reached",
      () => {
        testKeys.down = true;
      },
    ],
  ])("the keeper %s: mail comes and goes", async (_name, lose) => {
    await running();
    lose();
    // Something about keys did change, only not the person's key.
    await ctx.pgSql`UPDATE key_holders SET updated_at = now()`;
    await rounds();
    expect(holds()).toBe(true);
    await arrives("meanwhile");
    await insertMail(ctx, { subject: "out" });
    await waitFor(() => ctx.smtp.mails.some((mail) => mail.complete), { timeout: 10_000 });
  });

  test("the person's key changes while the keeper is away: kept until it says locked", async () => {
    await running();
    testKeys.down = true;
    testKeys.lock(ctx.holderId);
    await raiseGeneration(ctx.pgSql, ctx.holderId);
    await rounds();
    expect(holds()).toBe(true);
    await arrives("meanwhile");

    testKeys.down = false;
    await ctx.reaches("locked");
    expect(holds()).toBe(false);
  });

  test("the account goes: so do its keys", async () => {
    await running();
    await ctx.pgSql`DELETE FROM accounts`;
    await waitFor(() => !holds());
  });

  test("a new account key the keeper cannot hand over yet: its mail waits, no attempt spent", async () => {
    await running();
    testKeys.lock(ctx.holderId);
    await changeSealKey(ctx.pgSql, ctx.accountId);
    await insertMail(ctx, { subject: "sealed with the new key" });
    await rounds();
    await arrives("still sealed with the old one");
    expect((await ctx.rows("outbox"))[0]).toMatchObject({
      status: "pending",
      attempts: 0,
      error: null,
    });
    expect(ctx.smtp.mails).toHaveLength(0);

    testKeys.unlock(ctx.holderId);
    await waitFor(async () => (await ctx.rows("outbox"))[0].status === "sent", { timeout: 25_000 });
    expect(ctx.smtp.mails).toHaveLength(1);
  });
});
