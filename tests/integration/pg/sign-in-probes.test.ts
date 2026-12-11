import * as net from "node:net";
import type { Kysely } from "kysely";
import type postgres from "postgres";
import { afterAll, beforeAll, beforeEach, describe, expect, test } from "vitest";
import type { Database } from "../../../src/db/schema.js";
import { type SignInProbeConfig, SignInProbeProcessor } from "../../../src/probe/processor.js";
import {
  connectPg,
  createTestDb,
  createTestSchema,
  dropTestSchema,
  getDatabaseUrl,
} from "../../setup/pg-helpers.js";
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
  ENCRYPTION_KEY: undefined,
};

const password = Buffer.concat([Buffer.from([0x00]), Buffer.from("secret", "utf-8")]);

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
        INSERT INTO sign_in_probes (imap_host, imap_port, imap_user, imap_password)
        VALUES ('imap.example.com', 993, 'me@example.com', ${password})
        RETURNING id
      `;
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

  test("never reads a password back", async () => {
    await admin`
      INSERT INTO sign_in_probes (imap_host, imap_port, imap_user, imap_password)
      VALUES ('imap.example.com', 993, 'me@example.com', ${password})
    `;
    for (const column of ["imap_password", "smtp_password", "dav_password"]) {
      await expect(
        asApp((tx) => tx.unsafe(`SELECT ${column} FROM sign_in_probes`)),
      ).rejects.toThrow(/permission denied/);
    }
  });

  test("cannot write the status or a result", async () => {
    await expect(
      asApp(
        (tx) => tx`
          INSERT INTO sign_in_probes (imap_host, imap_port, imap_user, imap_password, status)
          VALUES ('imap.example.com', 993, 'me@example.com', ${password}, 'done')
        `,
      ),
    ).rejects.toThrow(/permission denied/);
    await admin`
      INSERT INTO sign_in_probes (imap_host, imap_port, imap_user, imap_password)
      VALUES ('imap.example.com', 993, 'me@example.com', ${password})
    `;
    await expect(
      asApp((tx) => tx`UPDATE sign_in_probes SET imap_result = 'signed_in'`),
    ).rejects.toThrow(/permission denied/);
  });

  test("a half without its password, or a probe with nothing to test, is refused at insert", async () => {
    await expect(
      asApp(
        (tx) => tx`
          INSERT INTO sign_in_probes (smtp_host, smtp_port, smtp_user)
          VALUES ('smtp.example.com', 587, 'me@example.com')
        `,
      ),
    ).rejects.toThrow(/sign_in_probes_smtp_complete/);
    await expect(
      asApp((tx) => tx`INSERT INTO sign_in_probes (id) VALUES (gen_random_uuid())`),
    ).rejects.toThrow(/sign_in_probes_something_to_test/);
  });
});

describe("sign_in_probes: lifetime and bounds", () => {
  test("a row older than retention is deleted unrun, whatever its state", async () => {
    await admin`
      INSERT INTO sign_in_probes (imap_host, imap_port, imap_user, imap_password, created_at)
      VALUES ('imap.example.com', 993, 'me@example.com', ${password}, now() - interval '1 hour')
    `;
    const processor = new SignInProbeProcessor(db, getDatabaseUrl(schema), config);
    await processor.start();
    try {
      expect(await admin`SELECT 1 FROM sign_in_probes`).toHaveLength(0);
    } finally {
      await processor.stop();
    }
  });

  test("a probe left running by a previous process is finished as interrupted", async () => {
    const [row] = await admin`
      INSERT INTO sign_in_probes (status, imap_host, imap_port, imap_user,
                                  smtp_host, smtp_port, smtp_user)
      VALUES ('running', 'imap.example.com', 993, 'me@example.com',
              'smtp.example.com', 465, 'me@example.com')
      RETURNING id
    `;
    const processor = new SignInProbeProcessor(db, getDatabaseUrl(schema), config);
    await processor.start();
    try {
      const [after] = await admin`SELECT * FROM sign_in_probes WHERE id = ${row.id}`;
      expect(after).toMatchObject({
        status: "done",
        imap_result: "failed",
        smtp_result: "failed",
        dav_result: null,
      });
      expect(after.imap_error).toMatch(/restart/);
    } finally {
      await processor.stop();
    }
  });

  test("probes past the per-minute rate wait, still pending", async () => {
    const port = await closedPort();
    const processor = new SignInProbeProcessor(db, getDatabaseUrl(schema), {
      ...config,
      PER_MINUTE: 2,
    });
    await processor.start();
    try {
      for (let i = 0; i < 3; i++) {
        await asApp(
          (tx) => tx`
            INSERT INTO sign_in_probes (imap_host, imap_port, imap_user, imap_password)
            VALUES ('127.0.0.1', ${port}, ${`user${i}`}, ${password})
          `,
        );
      }
      await waitFor(
        async () => (await admin`SELECT 1 FROM sign_in_probes WHERE status = 'done'`).length === 2,
      );
      // Long enough for a third claim to have happened had the rate allowed it.
      await new Promise((r) => setTimeout(r, 500));
      const states = await admin`SELECT status FROM sign_in_probes ORDER BY created_at`;
      expect(states.map((s) => s.status)).toEqual(["done", "done", "pending"]);
    } finally {
      await processor.stop();
    }
  });
});
