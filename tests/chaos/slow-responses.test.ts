import { randomUUID } from "node:crypto";
import type { Kysely } from "kysely";
import type postgres from "postgres";
import type { ICreateToxicBody } from "toxiproxy-node-client";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, test } from "vitest";
import type { Database } from "../../src/db/schema.js";
import { ImapClient } from "../../src/imap/pool.js";
import { InboundSync } from "../../src/sync/inbound.js";
import type { ToxiProxy } from "../setup/chaos-helpers.js";
import {
  appendBulkMessages,
  connectImap,
  connectPg,
  createImapProxy,
  createTestDb,
  createTestSchema,
  createToxiproxyClient,
  dropTestSchema,
  env,
  getDatabaseUrl,
  testCapabilities,
  testTls,
} from "../setup/e2e-helpers.js";
import { MailServerAdmin } from "../setup/mailserver-admin.js";
import { insertAccount, sealRow } from "../setup/sealed-fixtures.js";
import { sealOf } from "../setup/test-keys.js";

// Container-internal listen port (toxiproxy binds to this inside the container)
const PROXY_LISTEN_PORT = 23001;
// Host-mapped port (may differ in testcontainers mode)
const PROXY_HOST_PORT = env.TOXIPROXY_SLOW_PORT;

const toxiCtx = await createToxiproxyClient();

const admin = new MailServerAdmin();
const suffix = randomUUID().slice(0, 8);
const testEmail = `chaos-slow-${suffix}@${env.TEST_DOMAIN}`;
const testPassword = env.MAIL_PASSWORD;
const accountId = randomUUID();

let pgSql: postgres.Sql;
let schema: string;
let db: Kysely<Database>;
let proxy: ToxiProxy;

const folderId = randomUUID();

beforeAll(async () => {
  await admin.createAccount(testEmail);

  const bootstrapSql = connectPg();
  schema = await createTestSchema(bootstrapSql);
  await bootstrapSql.end();
  pgSql = connectPg(schema);
  db = createTestDb(getDatabaseUrl(schema));

  await insertAccount(pgSql, {
    id: accountId,
    is_active: true,
    state: "active",
    connection: {
      imap: {
        host: env.IMAP_HOST,
        port: env.IMAP_PORT,
        user: testEmail,
        password: Buffer.from(testPassword),
      },
      smtp: null,
    },
  });

  await pgSql`INSERT INTO folders ${pgSql(sealRow("folders", { id: folderId, account_id: accountId, imap_name: "INBOX", display_name: "Inbox", special_use: "inbox" }))}`;

  const directClient = await connectImap({ user: testEmail, password: testPassword });
  await appendBulkMessages(directClient, "INBOX", 10, ["\\Seen"]);
  await directClient.logout();
});

beforeEach(async () => {
  proxy = await createImapProxy(
    toxiCtx.toxiproxy,
    `postimap-slow-${suffix}-${randomUUID().slice(0, 4)}`,
    PROXY_LISTEN_PORT,
  );
});

afterEach(async () => {
  if (!proxy) return;
  try {
    await proxy.remove();
  } catch {
    // Already removed
  }
});

afterAll(async () => {
  if (db) await db.destroy();
  if (pgSql && schema) {
    await dropTestSchema(pgSql, schema);
    await pgSql.end();
  }
  await admin.deleteAccount(testEmail);
});

describe("Chaos: slow IMAP responses", () => {
  test("sync completes without timeout errors under 500ms latency", async () => {
    await proxy.addToxic({
      type: "latency",
      name: "slow-downstream",
      toxicity: 1.0,
      attributes: { latency: 500, jitter: 50 },
      stream: "downstream",
    } as ICreateToxicBody<{ latency: number; jitter: number }>);

    const proxyClient = new ImapClient({
      host: env.TOXIPROXY_HOST,
      port: PROXY_HOST_PORT,
      user: testEmail,
      password: testPassword,
      tls: testTls,
      retry: { maxRetries: 0, baseDelay: 100 },
    });

    try {
      await proxyClient.connect();

      const inbound = new InboundSync(proxyClient, db, sealOf(accountId), testCapabilities);
      const result = await inbound.fullSync(folderId, "INBOX");

      expect(result.errors).toEqual([]);
      expect(result.newMessages).toBeGreaterThanOrEqual(10);
    } finally {
      try {
        await proxyClient.disconnect();
      } catch {
        // May already be disconnected
      }
    }
  });
});
