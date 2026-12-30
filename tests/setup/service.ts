import * as net from "node:net";
import type { Kysely } from "kysely";
import { DavOrchestrator } from "../../src/dav/orchestrator.js";
import type { Database } from "../../src/db/schema.js";
import { ResealJob } from "../../src/keys/reseal.js";
import { KeyVault } from "../../src/keys/vault.js";
import { Orchestrator } from "../../src/sync/orchestrator.js";
import { startupRecovery } from "../../src/sync/startup.js";
import { env } from "./env.js";
import { createTestDb } from "./pg-helpers.js";
import { testKeys } from "./test-keys.js";

export interface Relay {
  host: string;
  port: number;
  /** Close every connection, as a server restart or a dropped line does. New ones work. */
  cut(): void;
  /** Cut every connection and let nobody in for `ms`, as a failover does. */
  outage(ms: number): Promise<void>;
  /** Swallow everything the far side sends while it still receives what the client sends. */
  deafen(on: boolean): void;
  close(): Promise<void>;
}

/** A TCP relay to anything the service talks to. */
export async function startRelay(host: string, port: number): Promise<Relay> {
  const sockets = new Set<net.Socket>();
  let deaf = false;
  let away = false;
  const server = net.createServer((client) => {
    if (away) {
      client.destroy();
      return;
    }
    const upstream = net.connect(port, host);
    for (const socket of [client, upstream]) {
      sockets.add(socket);
      socket.on("error", () => {});
      socket.on("close", () => {
        sockets.delete(socket);
        client.destroy();
        upstream.destroy();
      });
    }
    client.on("data", (chunk) => upstream.write(chunk));
    upstream.on("data", (chunk) => {
      if (!deaf) client.write(chunk);
    });
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const cut = () => {
    for (const socket of [...sockets]) socket.destroy();
  };
  return {
    host: "127.0.0.1",
    port: (server.address() as net.AddressInfo).port,
    cut,
    outage: async (ms) => {
      away = true;
      cut();
      await new Promise((resolve) => setTimeout(resolve, ms));
      away = false;
    },
    deafen: (on) => {
      deaf = on;
    },
    close: () => {
      const closed = new Promise<void>((resolve) => server.close(() => resolve()));
      cut();
      return closed;
    },
  };
}

const RETENTION = {
  purgeExpungedAfterDays: 30,
  purgeFoldersAfterDays: 7,
  auditDays: 90,
  notificationsDays: 90,
  journalDays: 30,
  clearOutboxAfterDays: 14,
};

const MAIL_CONFIG = {
  SYNC_INTERVAL_SECONDS: 1,
  IDLE_RESTART_SECONDS: 300,
  OUTBOUND_POLL_SECONDS: 1,
  BATCH_STALL_SECONDS: 60,
  SENT_COPY_WAIT_SECONDS: 0,
  OUTBOUND_BATCH_SIZE: 500,
  MAX_RETRY_ATTEMPTS: 5,
  IMAP_TLS_REJECT_UNAUTHORIZED: false,
  SMTP_TLS_REJECT_UNAUTHORIZED: false,
  IDLE_FOLDERS: [] as string[],
  FULL_TIER_MAX_SKIP_SECONDS: 0,
  RETENTION,
  RETENTION_INTERVAL_HOURS: 24,
};

const DAV_CONFIG = {
  POLL_SECONDS: 1,
  FULL_RECONCILE_SECONDS: 3_600,
  TLS_REJECT_UNAUTHORIZED: false,
  REQUEST_TIMEOUT_SECONDS: 10,
  MULTIGET_CHUNK: 50,
  OUTBOUND_POLL_SECONDS: 1,
  RETENTION: {
    purgeDavObjectsAfterDays: 30,
    purgeDavCollectionsAfterDays: 7,
    auditDays: 90,
    notificationsDays: 90,
  },
  RETENTION_INTERVAL_HOURS: 24,
};

export interface Service {
  db: Kysely<Database>;
  vault: KeyVault;
  /** Between the service and the database. */
  pg: Relay;
  orchestrator: Orchestrator;
  stop(): Promise<void>;
  /**
   * The process vanishes: from this moment nothing it still does reaches the database or the
   * mail server. What it held in memory is gone with it.
   */
  crash(): Promise<void>;
}

/**
 * The whole service over a test's schema, started the way `src/index.ts` starts it. Everything
 * it says to the database goes through a relay, so `crash()` can cut it off in mid-sentence;
 * `relays` names the others to cut with it (an account's connection must point at them).
 */
export async function startService(
  schema: string,
  options: {
    relays?: Pick<Relay, "close">[];
    config?: Partial<typeof MAIL_CONFIG & { MAX_MESSAGE_BYTES: number }>;
    dav?: Partial<typeof DAV_CONFIG>;
    resealSettleMs?: number;
  } = {},
): Promise<Service> {
  const pg = await startRelay(env.PG_HOST, env.PG_PORT);
  const url = `postgresql://${env.PG_USER}:${env.PG_PASSWORD}@${pg.host}:${pg.port}/${env.PG_DATABASE}?search_path=${schema}`;
  const db = createTestDb(url);
  await startupRecovery(db);
  const vault = new KeyVault(db, testKeys);
  await vault.start(url, 200);
  const reseal = new ResealJob(db, vault, options.resealSettleMs ?? 200);
  reseal.start();
  const orchestrator = new Orchestrator(db, { ...MAIL_CONFIG, ...options.config }, url, vault);
  const dav = new DavOrchestrator(db, { ...DAV_CONFIG, ...options.dav }, url, vault);
  await orchestrator.start();
  await dav.start();

  let ended = false;
  const end = async () => {
    if (ended) return;
    ended = true;
    await Promise.all([orchestrator.stop(), dav.stop(), reseal.stop()]).catch(() => {});
    await vault.stop().catch(() => {});
    await db.destroy().catch(() => {});
    await pg.close();
  };
  return {
    db,
    vault,
    pg,
    orchestrator,
    stop: end,
    crash: async () => {
      await Promise.all([pg.close(), ...(options.relays ?? []).map((relay) => relay.close())]);
      // What is left of it in this process can only fail now.
      void end();
    },
  };
}
