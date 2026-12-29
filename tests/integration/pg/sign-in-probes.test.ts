import { randomBytes, randomUUID } from "node:crypto";
import * as net from "node:net";
import type { Kysely } from "kysely";
import type postgres from "postgres";
import { afterAll, beforeAll, beforeEach, describe, expect, test } from "vitest";
import type { Database } from "../../../src/db/schema.js";
import { type SignInProbeConfig, SignInProbeProcessor } from "../../../src/probe/processor.js";
import { open, type SealKey, seal, sealKeyFromSecrets } from "../../../src/seal/codec.js";
import {
  connectPg,
  createTestDb,
  createTestSchema,
  dropTestSchema,
  getDatabaseUrl,
} from "../../setup/pg-helpers.js";
import { insertKeyHolder, testKeys } from "../../setup/test-keys.js";
import { waitFor } from "../../setup/wait-for.js";

let admin: postgres.Sql;
let db: Kysely<Database>;
let schema: string;

beforeAll(async () => {
  const bootstrap = connectPg();
  schema = await createTestSchema(bootstrap);
  await bootstrap.end();
  admin = connectPg(schema);
  await admin`GRANT postimap_app TO CURRENT_USER`;
  db = createTestDb(getDatabaseUrl(schema));
});

afterAll(async () => {
  await db?.destroy();
  if (admin && schema) {
    await dropTestSchema(admin, schema);
    await admin.end();
  }
});

beforeEach(async () => {
  await admin`DELETE FROM sign_in_probes`;
  holderId = await insertKeyHolder(admin);
});

const config: SignInProbeConfig = {
  TIMEOUT_SECONDS: 5,
  CONCURRENCY: 4,
  PER_MINUTE: 30,
  RETENTION_SECONDS: 600,
  POLL_SECONDS: 60,
  IMAP_TLS_REJECT_UNAUTHORIZED: true,
  SMTP_TLS_REJECT_UNAUTHORIZED: true,
  DAV_TLS_REJECT_UNAUTHORIZED: true,
};

const SECRET = "marker-password";
const NOWHERE = { host: "imap.example.com", port: 993, user: "me@example.com", password: SECRET };

let holderId: string;
let key: SealKey;

/** What a consumer inserts: the request sealed with a key made for this one test. */
function probeRow(request: object) {
  const { secret, wrapped } = testKeys.wrap();
  const keyId = randomBytes(8);
  key = sealKeyFromSecrets(keyId, secret, secret);
  return {
    key_holder_id: holderId,
    key_id: keyId,
    wrap_id: randomUUID(),
    wrapped,
    request: seal(key, Buffer.from(JSON.stringify(request)), "probe.request"),
  };
}

/** Runs `fn` as postimap_app and commits, the way a consumer's own transaction would. */
async function asApp<T>(fn: (tx: postgres.TransactionSql) => Promise<T>): Promise<T> {
  return admin.begin(async (tx) => {
    await tx`SET LOCAL ROLE postimap_app`;
    return fn(tx);
  }) as Promise<T>;
}

/** A port on this host that nothing listens on, so a probe of it finishes at once. */
async function closedPort(): Promise<number> {
  const server = net.createServer();
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const { port } = server.address() as net.AddressInfo;
  await new Promise<void>((resolve) => server.close(() => resolve()));
  return port;
}

describe("sign_in_probes: what a consumer may do", () => {
  test("inserts a probe, reads the result columns and deletes the row", async () => {
    const id = await asApp(async (tx) => {
      const [row] = await tx`
        INSERT INTO sign_in_probes ${tx(probeRow({ imap: NOWHERE }))} RETURNING id`;
      return row.id as string;
    });
    await asApp(async (tx) => {
      const [row] = await tx`
        SELECT status, imap_result, imap_error FROM sign_in_probes WHERE id = ${id}
      `;
      expect(row.status).toBe("pending");
      await tx`DELETE FROM sign_in_probes WHERE id = ${id}`;
    });
    expect(await admin`SELECT 1 FROM sign_in_probes WHERE id = ${id}`).toHaveLength(0);
  });

  test("cannot read the request back, or write a status or a result", async () => {
    await admin`INSERT INTO sign_in_probes ${admin(probeRow({ imap: NOWHERE }))}`;
    for (const attempt of [
      (tx: postgres.TransactionSql) => tx`SELECT request FROM sign_in_probes`,
      (tx: postgres.TransactionSql) => tx`UPDATE sign_in_probes SET imap_result = 'ok'`,
      (tx: postgres.TransactionSql) =>
        tx`INSERT INTO sign_in_probes ${tx({ ...probeRow({}), status: "done" })}`,
    ]) {
      await expect(asApp(attempt)).rejects.toThrow(/permission denied/);
    }
  });
});

describe("sign_in_probes: lifetime and bounds", () => {
  async function withProcessor(
    overrides: Partial<SignInProbeConfig>,
    fn: () => Promise<void>,
  ): Promise<void> {
    const processor = new SignInProbeProcessor(
      db,
      getDatabaseUrl(schema),
      { ...config, ...overrides },
      testKeys,
    );
    await processor.start();
    try {
      await fn();
    } finally {
      await processor.stop();
    }
  }

  test("a row older than retention is deleted unrun, whatever its state", async () => {
    const created_at = new Date(Date.now() - 3_600_000);
    await admin`
      INSERT INTO sign_in_probes ${admin({ ...probeRow({ imap: NOWHERE }), created_at })}`;
    await withProcessor({}, async () => {
      expect(await admin`SELECT 1 FROM sign_in_probes`).toHaveLength(0);
    });
  });

  test("a probe left running by a previous process is finished as interrupted", async () => {
    const { request: _gone, ...row } = probeRow({});
    await admin`INSERT INTO sign_in_probes ${admin({
      ...row,
      status: "running",
      imap_result: "interrupted",
      smtp_result: "ok",
    })}`;
    await withProcessor({}, async () => {
      const [after] = await admin`SELECT * FROM sign_in_probes`;
      expect(after).toMatchObject({
        status: "done",
        imap_result: "interrupted",
        smtp_result: "ok",
        dav_result: null,
      });
    });
  });

  test("the request is gone while a probe runs, and its failure is sealed with the probe's key", async () => {
    // A listener that never answers keeps the probe running for as long as it is watched.
    const silent = net.createServer(() => {});
    await new Promise<void>((resolve) => silent.listen(0, "127.0.0.1", resolve));
    const { port } = silent.address() as net.AddressInfo;
    await admin`INSERT INTO sign_in_probes ${admin(
      probeRow({ imap: { ...NOWHERE, host: "127.0.0.1", port } }),
    )}`;
    await withProcessor({ TIMEOUT_SECONDS: 1 }, async () => {
      const running = await waitFor(
        async () => (await admin`SELECT * FROM sign_in_probes WHERE status = 'running'`)[0],
      );
      expect(running).toMatchObject({ request: null, imap_result: "interrupted" });
      const done = await waitFor(
        async () => (await admin`SELECT * FROM sign_in_probes WHERE status = 'done'`)[0],
      );
      expect(done).toMatchObject({ imap_result: "failed", imap_error_class: "timeout" });
      expect(open(key, done.imap_error, "probe.error").toString()).not.toBe("");
    });
    silent.close();
  });

  test("a locked person's probe waits as it is, does not hold up others, and runs after the unlock", async () => {
    const port = await closedPort();
    const request = { imap: { ...NOWHERE, host: "127.0.0.1", port } };
    const waiting = holderId;
    testKeys.lock(waiting);
    await admin`INSERT INTO sign_in_probes ${admin(probeRow(request))}`;
    holderId = await insertKeyHolder(admin);
    await admin`INSERT INTO sign_in_probes ${admin(probeRow(request))}`;

    const statusOf = async (id: string) =>
      (await admin`SELECT status, request FROM sign_in_probes WHERE key_holder_id = ${id}`)[0];
    await withProcessor({ POLL_SECONDS: 1 }, async () => {
      await waitFor(async () => (await statusOf(holderId)).status === "done");
      const row = await statusOf(waiting);
      expect(row.status).toBe("pending");
      expect(row.request).not.toBeNull();

      testKeys.unlock(waiting);
      await waitFor(async () => (await statusOf(waiting)).status === "done");
    });
  });

  test("probes past the per-minute rate wait, still pending", async () => {
    const port = await closedPort();
    await withProcessor({ PER_MINUTE: 2 }, async () => {
      for (let i = 0; i < 3; i++) {
        const imap = { ...NOWHERE, host: "127.0.0.1", port, user: `user${i}` };
        await asApp((tx) => tx`INSERT INTO sign_in_probes ${tx(probeRow({ imap }))}`);
      }
      await waitFor(
        async () => (await admin`SELECT 1 FROM sign_in_probes WHERE status = 'done'`).length === 2,
      );
      // Long enough for a third claim to have happened had the rate allowed it.
      await new Promise((r) => setTimeout(r, 500));
      const states = await admin`SELECT status FROM sign_in_probes ORDER BY created_at`;
      expect(states.map((s) => s.status)).toEqual(["done", "done", "pending"]);
    });
  });
});
