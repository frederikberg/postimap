import { randomUUID } from "node:crypto";
import * as net from "node:net";
import type { Kysely } from "kysely";
import type postgres from "postgres";
import { afterAll, beforeAll, describe, expect, test } from "vitest";
import type { Database } from "../../../src/db/schema.js";
import { type SignInProbeConfig, SignInProbeProcessor } from "../../../src/probe/processor.js";
import { probeImap, probeSmtp } from "../../../src/probe/sign-in.js";
import { open, type SealKey } from "../../../src/seal/codec.js";
import { env, getRadicaleUrl } from "../../setup/env.js";
import {
  connectPg,
  createTestDb,
  createTestSchema,
  dropTestSchema,
  getDatabaseUrl,
} from "../../setup/pg-helpers.js";
import { sealProbe } from "../../setup/sealed-fixtures.js";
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
  // Lets the test connection SET ROLE into the consumer role, as a deployment grants it.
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

const baseConfig: SignInProbeConfig = {
  TIMEOUT_SECONDS: 10,
  CONCURRENCY: 4,
  PER_MINUTE: 30,
  RETENTION_SECONDS: 600,
  POLL_SECONDS: 60,
  // The test mail server's certificate is self-signed.
  IMAP_TLS_REJECT_UNAUTHORIZED: false,
  SMTP_TLS_REJECT_UNAUTHORIZED: false,
  DAV_TLS_REJECT_UNAUTHORIZED: true,
};

async function withProcessor<T>(
  overrides: Partial<SignInProbeConfig>,
  fn: () => Promise<T>,
): Promise<T> {
  const processor = new SignInProbeProcessor(
    db,
    getDatabaseUrl(schema),
    { ...baseConfig, ...overrides },
    testKeys,
  );
  await processor.start();
  try {
    return await fn();
  } finally {
    await processor.stop();
  }
}

const keys = new Map<string, SealKey>();

/** Inserts as the consumer role, which is what wakes the processor. */
async function requestProbe(request: object): Promise<string> {
  const { row, key } = sealProbe(await insertKeyHolder(admin), request);
  return admin.begin(async (tx) => {
    await tx`SET LOCAL ROLE postimap_app`;
    const [{ id }] = await tx`INSERT INTO sign_in_probes ${tx(row)} RETURNING id`;
    keys.set(id, key);
    return id as string;
  }) as Promise<string>;
}

// biome-ignore lint/suspicious/noExplicitAny: as loose as the driver's own rows
type ProbeRow = Record<string, any>;

/** The finished row, its errors opened with the probe's own key. */
async function finished(id: string, timeout = 30_000): Promise<ProbeRow> {
  const row: ProbeRow = await waitFor(
    async () => (await admin`SELECT * FROM sign_in_probes WHERE id = ${id} AND status = 'done'`)[0],
    { timeout, interval: 100 },
  );
  const key = keys.get(id) as SealKey;
  for (const column of ["imap_error", "smtp_error", "dav_error"]) {
    if (row[column]) row[column] = open(key, row[column], "probe.error").toString("utf8");
  }
  return row;
}

/** A port on this host that nothing listens on. */
async function closedPort(): Promise<number> {
  const server = net.createServer();
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const { port } = server.address() as net.AddressInfo;
  await new Promise<void>((resolve) => server.close(() => resolve()));
  return port;
}

/** A server that accepts connections and never says a word. */
async function silentServer(): Promise<{ port: number; close: () => Promise<void> }> {
  const sockets = new Set<net.Socket>();
  const server = net.createServer((socket) => {
    sockets.add(socket);
    socket.on("error", () => {});
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const { port } = server.address() as net.AddressInfo;
  return {
    port,
    close: async () => {
      for (const s of sockets) s.destroy();
      await new Promise<void>((resolve) => server.close(() => resolve()));
    },
  };
}

function mailbox(): string {
  return `probe-${randomUUID().slice(0, 8)}@${env.TEST_DOMAIN}`;
}

describe("sign-in probe against real servers", () => {
  test("working credentials sign in on every half, and the request is gone", async () => {
    const user = mailbox();
    const row = await withProcessor({}, async () => {
      const id = await requestProbe({
        imap: { host: env.IMAP_HOST, port: env.IMAP_PORT, user: user, password: env.MAIL_PASSWORD },
        smtp: { host: env.MAILPIT_HOST, port: env.MAILPIT_SMTP_PORT, user: user, password: "any" },
        dav: { url: getRadicaleUrl(), username: env.DAV_USER, password: env.DAV_PASSWORD },
      });
      return finished(id);
    });

    expect(row).toMatchObject({
      imap_result: "ok",
      imap_error: null,
      smtp_result: "ok",
      smtp_error: null,
      dav_result: "ok",
      dav_error: null,
      request: null,
    });
  });

  test("a wrong password is refused in the server's words, and appears nowhere afterwards", async () => {
    const wrong = `wrong-${randomUUID()}`;
    const user = mailbox();
    const payloads: string[] = [];
    const subscription = await admin.listen("postimap_probes", (payload) => {
      payloads.push(payload);
    });

    try {
      const row = await withProcessor({}, async () => {
        const id = await requestProbe({
          imap: { host: env.IMAP_HOST, port: env.IMAP_PORT, user: user, password: wrong },
          smtp: { host: env.IMAP_HOST, port: env.SUBMISSION_PORT, user: user, password: wrong },
        });
        return finished(id);
      });

      expect(row).toMatchObject({ imap_result: "failed", imap_error_class: "sign_in_refused" });
      expect(row.imap_error).toMatch(/authentication failed/i);
      expect(row).toMatchObject({ smtp_result: "failed", smtp_error_class: "sign_in_refused" });
      expect(row.smtp_error).toMatch(/^535 /);
      expect(row.dav_result).toBeNull();

      await waitFor(() => payloads.some((p) => p.includes('"done"')));
      const everything = await admin`
        SELECT coalesce(string_agg(row_to_json(p)::text, ''), '') AS text FROM sign_in_probes p
      `;
      const hex = Buffer.from(wrong, "utf-8").toString("hex");
      for (const text of [everything[0].text as string, ...payloads]) {
        expect(text).not.toContain(wrong);
        expect(text).not.toContain(hex);
      }
    } finally {
      await subscription.unlisten();
    }
  });

  test("nothing listening is host_unreachable, a silent server is a timeout", async () => {
    const closed = await closedPort();
    const silent = await silentServer();
    try {
      const [unreachable, quiet] = await withProcessor({ TIMEOUT_SECONDS: 2 }, async () => {
        const a = await requestProbe({
          imap: { host: "127.0.0.1", port: closed, user: "u", password: "p" },
          smtp: { host: "127.0.0.1", port: closed, user: "u", password: "p" },
          dav: { url: `http://127.0.0.1:${closed}/`, username: "u", password: "p" },
        });
        const b = await requestProbe({
          imap: { host: "127.0.0.1", port: silent.port, user: "u", password: "p" },
          smtp: { host: "127.0.0.1", port: silent.port, user: "u", password: "p" },
        });
        return Promise.all([finished(a), finished(b)]);
      });

      expect(unreachable).toMatchObject({
        imap_error_class: "host_unreachable",
        smtp_error_class: "host_unreachable",
        dav_error_class: "host_unreachable",
      });
      expect(quiet).toMatchObject({ imap_error_class: "timeout", smtp_error_class: "timeout" });
    } finally {
      await silent.close();
    }
  });

  test("an address that answers HTTP but is no DAV server is not_found", async () => {
    const row = await withProcessor({}, async () => {
      const id = await requestProbe({
        dav: {
          url: `http://${env.MAILPIT_HOST}:${env.MAILPIT_HTTP_PORT}/`,
          username: "u",
          password: "p",
        },
      });
      return finished(id);
    });
    expect(row.dav_error_class).toBe("not_found");
    expect(row.dav_error).toBeTruthy();
  });
});

describe("certificate checks follow the account's own settings", () => {
  test("a self-signed certificate is a TLS failure when certificates are verified", async () => {
    const user = mailbox();
    const imap = await probeImap({
      host: env.IMAP_HOST,
      port: env.IMAP_PORT,
      user,
      password: env.MAIL_PASSWORD,
      tlsRejectUnauthorized: true,
      timeoutMs: 10_000,
    });
    const smtp = await probeSmtp({
      host: env.IMAP_HOST,
      port: env.SUBMISSION_PORT,
      user,
      password: env.MAIL_PASSWORD,
      tlsRejectUnauthorized: true,
      timeoutMs: 10_000,
    });
    expect(imap?.errorClass).toBe("tls_failed");
    expect(smtp?.errorClass).toBe("tls_failed");
  });
});
