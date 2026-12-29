import { type ChildProcess, spawn } from "node:child_process";
import { randomUUID } from "node:crypto";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import postgres from "postgres";
import { env } from "./env.js";
import { type FakeKeeper, startFakeKeeper } from "./fake-keeper.js";
import { waitFor } from "./wait-for.js";

export interface ServiceProcess {
  /** The database it migrated and works on. */
  sql: postgres.Sql;
  /** What it proves itself to the keeper with: a shared secret, or a pod's token. */
  secretFile: string;
  start(): Promise<void>;
  /** End it without a word, as a power cut does. */
  kill(): Promise<void>;
  /** Everything it has said to its log since the first start. */
  output(): string;
  /** What it answers to anybody on its health port. */
  health(): Promise<string>;
  close(): Promise<void>;
}

async function freePort(): Promise<number> {
  const server = createServer();
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const { port } = server.address() as { port: number };
  await new Promise((resolve) => server.close(resolve));
  return port;
}

/** `src/index.ts` as a process of its own, on a database of its own. */
export async function serviceProcess(
  keeper: { port: number; secret: string; close(): Promise<void> } | null = null,
  settings: Record<string, string> = {},
): Promise<ServiceProcess> {
  const own: FakeKeeper | null = keeper ? null : await startFakeKeeper();
  const { port: keeperPort, secret } = (keeper ?? own) as FakeKeeper;
  const folder = mkdtempSync(join(tmpdir(), "service-process-"));
  writeFileSync(join(folder, "sync"), secret);
  const database = `process_${randomUUID().replaceAll("-", "")}`;
  const login = { host: env.PG_HOST, port: env.PG_PORT, user: env.PG_USER, pass: env.PG_PASSWORD };
  const admin = postgres({ ...login, database: env.PG_DATABASE, max: 1, onnotice: () => {} });
  await admin.unsafe(`CREATE DATABASE ${database}`);
  const sql = postgres({ ...login, database, onnotice: () => {} });
  const healthPort = await freePort();

  let child: ChildProcess | null = null;
  const said: Buffer[] = [];
  const ended = (process: ChildProcess) =>
    new Promise<void>((resolve) => {
      if (process.exitCode !== null || process.signalCode !== null) resolve();
      else process.once("exit", () => resolve());
    });

  const end = async (signal: NodeJS.Signals) => {
    if (!child) return;
    const ending = child;
    child = null;
    ending.kill(signal);
    await ended(ending);
  };
  return {
    sql,
    secretFile: join(folder, "sync"),
    start: async () => {
      child = spawn(process.execPath, ["--import", "tsx", "src/index.ts"], {
        env: {
          PATH: process.env.PATH,
          HOME: process.env.HOME,
          LOG_LEVEL: "trace",
          DB_PASSWORD: env.PG_PASSWORD,
          POSTIMAP_DATABASE_HOST: env.PG_HOST,
          POSTIMAP_DATABASE_PORT: String(env.PG_PORT),
          POSTIMAP_DATABASE_NAME: database,
          POSTIMAP_DATABASE_USER: env.PG_USER,
          POSTIMAP_KEEPER_HOST: "127.0.0.1",
          POSTIMAP_KEEPER_PORT: String(keeperPort),
          POSTIMAP_KEEPER_SECRET_FILE: join(folder, "sync"),
          POSTIMAP_KEEPER_TOKEN_FILE: join(folder, "sync"),
          POSTIMAP_KEEPER_POLL_SECONDS: "1",
          POSTIMAP_IMAP_TLS_REJECT_UNAUTHORIZED: "false",
          POSTIMAP_SMTP_TLS_REJECT_UNAUTHORIZED: "false",
          POSTIMAP_SYNC_INTERVAL_SECONDS: "1",
          POSTIMAP_SYNC_OUTBOUND_POLL_SECONDS: "1",
          POSTIMAP_SYNC_SENT_COPY_WAIT_SECONDS: "0",
          POSTIMAP_DAV_POLL_SECONDS: "1",
          POSTIMAP_HEALTH_PORT: String(healthPort),
          ...settings,
        },
        stdio: ["ignore", "pipe", "pipe"],
      });
      child.stdout?.on("data", (chunk) => said.push(chunk));
      child.stderr?.on("data", (chunk) => said.push(chunk));
      const starting = child;
      await waitFor(
        async () => {
          if (starting.exitCode !== null) {
            throw new Error(`the service ended: ${Buffer.concat(said).toString().slice(-2_000)}`);
          }
          return fetch(`http://127.0.0.1:${healthPort}/healthz`).then(
            () => Buffer.concat(said).includes("PostIMAP started"),
            () => false,
          );
        },
        { timeout: 40_000 },
      );
    },
    kill: () => end("SIGKILL"),
    output: () => Buffer.concat(said).toString("latin1"),
    health: async () => {
      const answers = await Promise.all(
        ["/healthz", "/readyz"].map((path) => fetch(`http://127.0.0.1:${healthPort}${path}`)),
      );
      return (await Promise.all(answers.map((answer) => answer.text()))).join("\n");
    },
    close: async () => {
      await end("SIGTERM");
      await own?.close();
      await sql.end();
      await admin.unsafe(`DROP DATABASE IF EXISTS ${database} WITH (FORCE)`);
      await admin.end();
      rmSync(folder, { recursive: true });
    },
  };
}
