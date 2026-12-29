import { randomUUID } from "node:crypto";
import type { ImapFlow } from "imapflow";
import { type E2EContext, setupE2EContext, teardownE2EContext } from "./e2e-helpers.js";
import { env } from "./env.js";
import { connectImap } from "./imap-helpers.js";
import { type ImapRelay, startImapRelay } from "./imap-relay.js";
import { type ScriptedSmtp, startScriptedSmtp } from "./scripted-smtp.js";
import { openRows, sealRow } from "./sealed-fixtures.js";
import { type Service, startService } from "./service.js";
import { raiseGeneration, sealOf, testKeys } from "./test-keys.js";
import { waitFor } from "./wait-for.js";

export interface MomentContext extends E2EContext {
  holderId: string;
  /** Between the service and the mail server. */
  imapRelay: ImapRelay;
  smtp: ScriptedSmtp;
  /** The person's own mail program. */
  mua: ImapFlow;
  service: Service;
  start(config?: Parameters<typeof startService>[1]): Promise<Service>;
  /** A new service with a new way to the mail server, after `service.crash()`. */
  restart(): Promise<Service>;
  /** Take the keys away and wait until the service holds none. */
  lock(): Promise<void>;
  unlock(): void;
  reaches(state: string): Promise<void>;
  /** Every folder has had its first copy: whatever arrives from here on is new mail. */
  copied(): Promise<void>;
  /** All rows of a table, opened. */
  // biome-ignore lint/suspicious/noExplicitAny: rows of any table
  rows(table: Parameters<typeof openRows>[0]): Promise<any[]>;
  close(): Promise<void>;
}

/** An account with its own way to a scripted SMTP server and a relayed one to the mail server. */
export async function setupMoment(prefix: string, folders: string[] = []): Promise<MomentContext> {
  const base = await setupE2EContext({ emailPrefix: prefix, skipImap: true });
  const smtp = await startScriptedSmtp();
  const mua = await connectImap({ user: base.testEmail, password: env.MAIL_PASSWORD });
  for (const folder of folders) await mua.mailboxCreate(folder);
  const [{ key_holder_id: holderId }] = await base.pgSql`SELECT key_holder_id FROM accounts`;

  const ctx = { ...base, holderId, smtp, mua } as MomentContext;
  const connectThrough = async () => {
    ctx.imapRelay = await startImapRelay();
    const login = { user: base.testEmail, password: env.MAIL_PASSWORD };
    const connection = {
      imap: { host: ctx.imapRelay.host, port: ctx.imapRelay.port, ...login },
      smtp: { host: smtp.host, port: smtp.port, ...login },
    };
    await base.pgSql`
      UPDATE accounts
      SET connection = ${sealOf(base.accountId).sealJson("account.connection", connection)}`;
  };
  await connectThrough();

  let last: Parameters<typeof startService>[1];
  ctx.start = async (config = {}) => {
    last = config;
    ctx.service = await startService(base.schema, { ...config, relays: [ctx.imapRelay] });
    return ctx.service;
  };
  ctx.restart = async () => {
    await connectThrough();
    return ctx.start(last);
  };
  ctx.lock = async () => {
    testKeys.lock(holderId);
    await raiseGeneration(base.pgSql, holderId);
    await waitFor(() => ctx.service.vault.ring(base.accountId) === null, { timeout: 10_000 });
  };
  ctx.unlock = () => testKeys.unlock(holderId);
  ctx.reaches = async (state) => {
    await waitFor(
      async () => (await base.pgSql`SELECT 1 FROM accounts WHERE state = ${state}`).length > 0,
      { timeout: 30_000 },
    );
  };
  ctx.copied = async () => {
    await waitFor(
      async () => {
        const folders = await base.pgSql`
          SELECT initial_sync_done FROM folders WHERE deleted_at IS NULL`;
        return folders.length > 0 && folders.every((folder) => folder.initial_sync_done);
      },
      { timeout: 30_000 },
    );
  };
  ctx.rows = async (table) =>
    openRows(table, base.pgSql`SELECT * FROM ${base.pgSql(table)}` as never);
  ctx.close = async () => {
    await ctx.service?.stop();
    await mua.logout().catch(() => {});
    await smtp.close();
    await ctx.imapRelay.close();
    await teardownE2EContext(base);
  };
  return ctx;
}

/** What a consumer inserts to send, or to save as a draft. */
export async function insertMail(
  ctx: MomentContext,
  mail: { kind?: "send" | "draft"; subject: string; to?: string[]; max_attempts?: number },
): Promise<string> {
  const row = sealRow("outbox", {
    account_id: ctx.accountId,
    kind: mail.kind ?? "send",
    subject: mail.subject,
    from_addr: ctx.testEmail,
    to_addrs: mail.to ?? ["friend@elsewhere.test"],
    body_text: "text",
    ...(mail.max_attempts ? { max_attempts: mail.max_attempts } : {}),
  });
  const [{ id }] = await ctx.pgSql`INSERT INTO outbox ${ctx.pgSql(row as never)} RETURNING id`;
  return id;
}

/** How many messages a folder on the server holds. */
export async function countOnServer(mua: ImapFlow, folder: string): Promise<number> {
  return (await mua.status(folder, { messages: true })).messages ?? 0;
}

/** A message as another mail program or the server's delivery would put it there. */
export function rawMail(
  subject: string,
  options: { messageId?: string | null; extra?: string[] } = {},
): Buffer {
  const id =
    options.messageId === undefined ? `<${randomUUID()}@elsewhere.test>` : options.messageId;
  return Buffer.from(
    [
      "From: Friend <friend@elsewhere.test>",
      "To: me@test.local",
      `Subject: ${subject}`,
      "Date: Tue, 01 Dec 2026 10:00:00 +0000",
      ...(id ? [`Message-ID: ${id}`] : []),
      ...(options.extra ?? []),
      "MIME-Version: 1.0",
      "Content-Type: text/plain; charset=utf-8",
      "",
      `Body of ${subject}`,
      "",
    ].join("\r\n"),
  );
}
