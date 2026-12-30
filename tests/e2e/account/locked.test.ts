import { randomUUID } from "node:crypto";
import { afterEach, describe, expect, test } from "vitest";
import { KeyVault } from "../../../src/keys/vault.js";
import { Orchestrator } from "../../../src/sync/orchestrator.js";
import {
  connectImap,
  deliverAndWait,
  type E2EContext,
  env,
  getDatabaseUrl,
  openRows,
  raiseGeneration,
  setupE2EContext,
  teardownE2EContext,
  testKeys,
  waitFor,
} from "../../setup/e2e-helpers.js";

const config = {
  SYNC_INTERVAL_SECONDS: 1,
  IDLE_RESTART_SECONDS: 300,
  OUTBOUND_POLL_SECONDS: 1,
  BATCH_STALL_SECONDS: 60,
  SENT_COPY_WAIT_SECONDS: 0,
  OUTBOUND_BATCH_SIZE: 500,
  MAX_RETRY_ATTEMPTS: 5,
  IMAP_TLS_REJECT_UNAUTHORIZED: false,
  SMTP_TLS_REJECT_UNAUTHORIZED: false,
  IDLE_FOLDERS: [],
  FULL_TIER_MAX_SKIP_SECONDS: 0,
  RETENTION: {
    purgeExpungedAfterDays: 30,
    purgeFoldersAfterDays: 7,
    auditDays: 90,
    notificationsDays: 90,
    journalDays: 30,
    clearOutboxAfterDays: 14,
  },
  RETENTION_INTERVAL_HOURS: 24,
};

let ctx: E2EContext;
let holderId: string;
let vault: KeyVault;
let orchestrator: Orchestrator;

afterEach(async () => {
  await orchestrator?.stop();
  await vault?.stop();
  await teardownE2EContext(ctx);
});

async function startService(): Promise<void> {
  vault = new KeyVault(ctx.db, testKeys);
  await vault.start(getDatabaseUrl(ctx.schema), 200);
  orchestrator = new Orchestrator(ctx.db, config, getDatabaseUrl(ctx.schema), vault);
  await orchestrator.start();
}

async function setup(prefix: string): Promise<void> {
  ctx = await setupE2EContext({ emailPrefix: prefix, skipImap: true });
  const [row] = await ctx.pgSql`SELECT key_holder_id FROM accounts WHERE id = ${ctx.accountId}`;
  holderId = row.key_holder_id;
}

async function account() {
  return (await openRows("accounts", ctx.pgSql`SELECT * FROM accounts`))[0];
}

const reaches = (state: string) =>
  waitFor(async () => (await account()).state === state, { timeout: 20_000 });

async function deliver(subject: string): Promise<void> {
  const client = await connectImap({ user: ctx.testEmail, password: env.MAIL_PASSWORD });
  try {
    await deliverAndWait({
      from: ctx.testEmail,
      to: ctx.testEmail,
      subject,
      text: "x",
      imapClient: client,
    });
  } finally {
    await client.logout();
  }
}

async function subjects(): Promise<string[]> {
  return (await openRows("messages", ctx.pgSql`SELECT * FROM messages`)).map((m) => m.subject);
}

describe("E2E: an account without its keys", () => {
  test("waits as locked from the start, without an error or a retry, and starts by itself", async () => {
    await setup("e2e-locked-start");
    testKeys.lock(holderId);
    await startService();
    await reaches("locked");
    expect(await account()).toMatchObject({ state_error: null, state_error_class: null });
    expect(await ctx.pgSql`SELECT 1 FROM sync_state`).toHaveLength(0);

    testKeys.unlock(holderId);
    await reaches("active");
  });

  test("locked while running: writes wait with no attempt spent, and mail of the gap is new mail", async () => {
    await setup("e2e-locked-running");
    const before = `before ${randomUUID()}`;
    await deliver(before);
    await startService();
    await reaches("active");
    await waitFor(async () => (await subjects()).includes(before));

    // A changed key makes the service ask again; the person is locked by then.
    testKeys.lock(holderId);
    await raiseGeneration(ctx.pgSql, holderId);
    await reaches("locked");

    const during = `during ${randomUUID()}`;
    await deliver(during);
    await ctx.pgSql`UPDATE messages SET is_flagged = true`;
    // Several polls of every loop that could wrongly pick the work up.
    await new Promise((resolve) => setTimeout(resolve, 2_500));
    expect(await subjects()).toEqual([before]);
    const [queued] = await ctx.pgSql`SELECT status, attempts FROM sync_queue`;
    expect(queued).toMatchObject({ status: "pending", attempts: 0 });

    testKeys.unlock(holderId);
    await reaches("active");
    await waitFor(async () => (await subjects()).includes(during), { timeout: 10_000 });
    await waitFor(
      async () => (await ctx.pgSql`SELECT 1 FROM sync_queue WHERE status = 'completed'`).length > 0,
      { timeout: 10_000 },
    );
    const [row] = await openRows(
      "messages",
      ctx.pgSql`SELECT * FROM messages ORDER BY created_at DESC`,
    );
    const lines = await ctx.pgSql`
      SELECT op, replay FROM journal WHERE type = 'message' AND row_id = ${row.id} AND op = 'insert'`;
    expect(lines.map((l) => ({ ...l }))).toEqual([{ op: "insert", replay: false }]);
  });
});
