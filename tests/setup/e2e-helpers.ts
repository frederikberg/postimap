import { randomUUID } from "node:crypto";
import type { Kysely } from "kysely";
import type postgres from "postgres";
import type { Database } from "../../src/db/schema.js";
import { ImapClient } from "../../src/imap/pool.js";
import type { AccountSeal } from "../../src/keys/account-seal.js";
import type { KeyVault } from "../../src/keys/vault.js";
import { env, getDatabaseUrl, testTls } from "./env.js";
import { MailServerAdmin } from "./mailserver-admin.js";
import { connectPg, createTestDb, createTestSchema, dropTestSchema } from "./pg-helpers.js";
import { insertAccount, sealRow } from "./sealed-fixtures.js";
import { openVault } from "./test-keys.js";

export interface E2EContext {
  pgSql: postgres.Sql;
  schema: string;
  db: Kysely<Database>;
  /** The service's keys, those of the context's account held. */
  vault: KeyVault;
  seal: AccountSeal;
  imapClient: ImapClient;
  admin: MailServerAdmin;
  testEmail: string;
  testPassword: string;
  accountId: string;
  folderId: string;
  folderImapName: string;
}

export interface SetupE2EOptions {
  /** Skip IMAP client creation (for tests that manage their own connections) */
  skipImap?: boolean;
  /** Custom email prefix (defaults to "e2e") */
  emailPrefix?: string;
  /** Custom folder IMAP name (defaults to "INBOX") */
  folderImapName?: string;
  /**
   * Give the account the test Mailpit instance to send through. Mailpit accepts any SMTP
   * AUTH credentials.
   */
  smtp?: boolean;
}

/**
 * Creates a fully isolated E2E test context:
 * PG schema with migrations, test mailbox, PG account row (UUID), folder row, IMAP connection.
 */
export async function setupE2EContext(opts?: SetupE2EOptions): Promise<E2EContext> {
  const prefix = opts?.emailPrefix ?? "e2e";
  const folderImapName = opts?.folderImapName ?? "INBOX";

  const admin = new MailServerAdmin();
  const suffix = randomUUID().slice(0, 8);
  const testEmail = `${prefix}-${suffix}@${env.TEST_DOMAIN}`;
  const testPassword = env.MAIL_PASSWORD;
  const accountId = randomUUID();
  const folderId = randomUUID();

  await admin.createAccount(testEmail);

  const bootstrapSql = connectPg();
  const schema = await createTestSchema(bootstrapSql);
  await bootstrapSql.end();
  const pgSql = connectPg(schema);
  const db = createTestDb(getDatabaseUrl(schema));

  await insertAccount(pgSql, {
    id: accountId,
    name: testEmail,
    connection: {
      imap: {
        host: env.IMAP_HOST,
        port: env.IMAP_PORT,
        user: testEmail,
        password: testPassword,
      },
      smtp: opts?.smtp
        ? {
            host: env.MAILPIT_HOST,
            port: env.MAILPIT_SMTP_PORT,
            user: testEmail,
            password: testPassword,
          }
        : null,
    },
    state: "active",
  });
  const vault = await openVault(db, accountId);

  const folder = sealRow("folders", {
    id: folderId,
    account_id: accountId,
    imap_name: folderImapName,
    display_name: folderImapName === "INBOX" ? "Inbox" : folderImapName,
    special_use: folderImapName === "INBOX" ? "inbox" : null,
  });
  await pgSql.begin(async (tx) => {
    await tx`SET LOCAL postimap.writer = 'sync'`;
    await tx`INSERT INTO folders ${tx(folder)}`;
  });

  let imapClient: ImapClient;
  if (opts?.skipImap) {
    // Provide a placeholder that tests can replace
    imapClient = null as unknown as ImapClient;
  } else {
    imapClient = new ImapClient({
      host: env.IMAP_HOST,
      port: env.IMAP_PORT,
      user: testEmail,
      password: testPassword,
      tls: testTls,
      retry: { maxRetries: 0, baseDelay: 100 },
    });
    await imapClient.connect();
  }

  return {
    pgSql,
    schema,
    db,
    vault,
    seal: vault.seal(accountId),
    imapClient,
    admin,
    testEmail,
    testPassword,
    accountId,
    folderId,
    folderImapName,
  };
}

/**
 * Tears down an E2E context: drops PG schema, wipes the test mailbox, disconnects IMAP.
 */
export async function teardownE2EContext(ctx: E2EContext): Promise<void> {
  if (ctx.imapClient?.isConnected?.()) {
    await ctx.imapClient.disconnect();
  }
  await ctx.vault?.stop();
  if (ctx.db) {
    await ctx.db.destroy();
  }
  if (ctx.pgSql && ctx.schema) {
    await dropTestSchema(ctx.pgSql, ctx.schema);
    await ctx.pgSql.end();
  }
  await ctx.admin.deleteAccount(ctx.testEmail);
}

export {
  type ChaosContext,
  createImapProxy,
  createToxiproxyClient,
  type ToxiProxy,
} from "./chaos-helpers.js";
export { deliverAndWait, deliverTestEmail } from "./delivery-helpers.js";
export { env, getDatabaseUrl, testCapabilities, testTls } from "./env.js";
export { appendBulkMessages, connectImap } from "./imap-helpers.js";
export {
  clearMailpitMessages,
  getMailpitMessage,
  listMailpitMessages,
  type MailpitMessage,
  waitForMailpitMessage,
} from "./mailpit-helpers.js";
export { MailServerAdmin } from "./mailserver-admin.js";
export { connectPg, createTestDb, createTestSchema, dropTestSchema } from "./pg-helpers.js";
export * from "./sealed-fixtures.js";
export * from "./test-keys.js";
export { waitFor, waitForNotify } from "./wait-for.js";
