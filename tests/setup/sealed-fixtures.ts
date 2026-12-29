import { randomBytes, randomUUID } from "node:crypto";
import type postgres from "postgres";
import { SEALED_PAYLOADS } from "../../src/db/sealed-tables.js";
import { type SealKey, seal, sealKeyFromSecrets } from "../../src/seal/codec.js";
import type { AccountConnection } from "../../src/sync/account-sync.js";
import { insertKeyHolder, makeAccountKeys, sealOf, testKeys } from "./test-keys.js";

type Sql = postgres.Sql | postgres.TransactionSql;
type Row = Record<string, unknown>;

/**
 * The one place where tests turn content into sealed columns and back. A test names content
 * the way a person would (`subject`, `imap_name`, `to_addrs`); `sealRow` makes the columns
 * the tables have, `openRow` gives the names back.
 */

const ENVELOPE: Record<string, string> = {
  subject: "subject",
  from_addr: "from",
  to_addrs: "to",
  cc_addrs: "cc",
  bcc_addrs: "bcc",
  reply_to: "reply_to",
};
const DRAFT: Record<string, string> = {
  from_addr: "from",
  to_addrs: "to",
  cc_addrs: "cc",
  bcc_addrs: "bcc",
  subject: "subject",
  body_text: "body_text",
  body_html: "body_html",
  in_reply_to: "in_reply_to",
  references: "references",
  flags: "flags",
};

/** Takes the named members out of `row` and returns them under their names in the JSON value. */
function take(row: Row, names: Record<string, string>): Row {
  const taken: Row = {};
  for (const [column, name] of Object.entries(names)) {
    if (column in row) taken[name] = row[column];
    delete row[column];
  }
  return taken;
}

function text(row: Row, name: string): string | null {
  return (row[name] as string | null | undefined) ?? null;
}

const SEALERS: Record<string, (row: Row) => Row> = {
  folders(row) {
    const seal = sealOf(row.account_id as string);
    const name = row.imap_name as string;
    return {
      ...row,
      imap_name: seal.sealText("folder.imap_name", name),
      imap_name_hash: seal.hash("folder.imap_name", name),
      ...("display_name" in row
        ? { display_name: seal.sealText("folder.display_name", text(row, "display_name")) }
        : {}),
    };
  },

  messages(row) {
    const seal = sealOf(row.account_id as string);
    const envelope = { subject: null, from: null, ...take(row, ENVELOPE) } as {
      subject: string | null;
      from: string | null;
    };
    const { message_id, keywords, body_text, body_html, raw_source, ...rest } = row;
    const messageId = (message_id as string | undefined) ?? null;
    const words = (keywords as string[] | undefined) ?? [];
    const source = raw_source as Buffer | undefined;
    return {
      ...rest,
      msg_key: seal.msgKey({
        messageId,
        from: envelope.from,
        // A row a test gave no identity at all is still a message of its own.
        subject: envelope.subject ?? `row ${String(row.id ?? randomUUID())}`,
        receivedAt: null,
        sizeBytes: null,
      }),
      message_id: seal.sealText("message.message_id", messageId),
      message_id_hash: messageId === null ? null : seal.hash("message.message_id", messageId),
      envelope: seal.sealJson("message.envelope", envelope),
      body_text: seal.sealText("message.body_text", body_text as string | undefined),
      body_html: seal.sealText("message.body_html", body_html as string | undefined),
      raw_source: source ? seal.seal("message.raw_source", source) : null,
      raw_source_digest: source ? seal.digest("message.raw_source", source) : null,
      ...(words.length > 0
        ? {
            keywords: seal.sealList("message.keywords", words),
            keywords_hashes: seal.keywordHashes(words),
          }
        : {}),
    };
  },

  outbox(row) {
    const seal = sealOf(row.account_id as string);
    const draft = take(row, DRAFT);
    const { raw_source, sent_message_id, ...rest } = row;
    const sentId = (sent_message_id as string | undefined) ?? null;
    return {
      ...rest,
      draft: seal.sealJson("outbox.draft", draft),
      raw_source: raw_source ? seal.seal("message.raw_source", raw_source as Buffer) : null,
      sent_message_id: seal.sealText("message.message_id", sentId),
      sent_msg_key:
        sentId &&
        seal.msgKey({
          messageId: sentId,
          from: (draft.from as string | null | undefined) ?? null,
          subject: null,
          receivedAt: null,
          sizeBytes: null,
        }),
    };
  },

  sync_notifications(row) {
    const seal = sealOf(row.account_id as string);
    return {
      ...row,
      error: seal.sealText("sync_notification.error", text(row, "error")),
      error_class: row.error ? (row.error_class ?? "internal") : null,
      detail: row.detail ? seal.sealJson("sync_notification.detail", row.detail) : null,
    };
  },

  dav_collections(row) {
    const seal = sealOf(row.account_id as string);
    const href = text(row, "href");
    return {
      ...row,
      href: seal.sealText("dav_collection.href", href),
      href_hash: href && seal.hash("dav_collection.href", href),
      slug: seal.sealText("dav_collection.slug", text(row, "slug")),
      display_name: seal.sealText("dav_collection.display_name", text(row, "display_name")),
      description: seal.sealText("dav_collection.description", text(row, "description")),
    };
  },

  dav_notifications(row) {
    const seal = sealOf(row.account_id as string);
    return {
      ...row,
      error: seal.sealText("dav_notification.error", text(row, "error")),
      error_class: row.error ? (row.error_class ?? "internal") : null,
      detail: row.detail ? seal.sealJson("dav_notification.detail", row.detail) : null,
    };
  },

  dav_objects(row) {
    const seal = sealOf(row.account_id as string);
    const href = text(row, "href");
    const data = row.data as string;
    return {
      ...row,
      ...(href === null
        ? {}
        : {
            href: seal.sealText("dav_object.href", href),
            href_hash: seal.hash("dav_object.href", href),
          }),
      data: seal.sealText("dav_object.data", data),
      data_digest: seal.digest("dav_object.data", data),
    };
  },
};

/** The columns of a row, its content sealed, ready for `INSERT INTO table ${sql(sealRow(...))}`. */
export function sealRow(table: keyof typeof SEALERS, content: Row): Row {
  const sealed = SEALERS[table]({ ...content });
  // A consumer may insert the columns it is granted and no others, so nothing is named that
  // the test did not ask for.
  return Object.fromEntries(Object.entries(sealed).filter(([, value]) => value != null));
}

/** Several rows for one INSERT, which needs the same columns of each. */
export function sealRows(table: keyof typeof SEALERS, contents: Row[]): Row[] {
  const rows = contents.map((content) => sealRow(table, content));
  const columns = new Set(rows.flatMap((row) => Object.keys(row)));
  return rows.map((row) =>
    Object.fromEntries([...columns].map((name) => [name, row[name] ?? null])),
  );
}

const OPENERS: Record<string, (row: Row) => Row> = {
  folders(row) {
    const seal = sealOf(row.account_id as string);
    return {
      ...row,
      imap_name: seal.openText("folder.imap_name", row.imap_name as Buffer),
      display_name: seal.openText("folder.display_name", row.display_name as Buffer | null),
      sync_error: seal.openText("folder.sync_error", row.sync_error as Buffer | null),
    };
  },
  messages(row) {
    const seal = sealOf(row.account_id as string);
    const envelope = seal.openJson<Row>("message.envelope", row.envelope as Buffer);
    return {
      ...row,
      envelope,
      ...Object.fromEntries(
        Object.entries(ENVELOPE).map(([column, name]) => [column, envelope[name] ?? null]),
      ),
      message_id: seal.openText("message.message_id", row.message_id as Buffer | null),
      in_reply_to: seal.openText("message.in_reply_to", row.in_reply_to as Buffer | null),
      references: seal.openJson("message.references", row.references as Buffer | null),
      body_text: seal.openText("message.body_text", row.body_text as Buffer | null),
      body_html: seal.openText("message.body_html", row.body_html as Buffer | null),
      raw_headers: seal.openJson("message.raw_headers", row.raw_headers as Buffer | null),
      raw_source: row.raw_source && seal.open("message.raw_source", row.raw_source as Buffer),
      keywords: seal.openJson("message.keywords", row.keywords as Buffer | null) ?? [],
    };
  },
  accounts(row) {
    const seal = sealOf(row.id as string);
    return {
      ...row,
      name: seal.openText("account.name", row.name as Buffer),
      state_error: seal.openText("account.state_error", row.state_error as Buffer | null),
      capabilities: seal.openJson("account.capabilities", row.capabilities as Buffer | null),
    };
  },
  sync_state(row) {
    const seal = sealOf(row.account_id as string);
    return {
      ...row,
      last_error: seal.openText("sync_state.last_error", row.last_error as Buffer | null),
    };
  },
  sync_queue(row) {
    const seal = sealOf(row.account_id as string);
    return { ...row, error: seal.openText("sync_queue.error", row.error as Buffer | null) };
  },
  sync_audit(row) {
    const seal = sealOf(row.account_id as string);
    return { ...row, detail: seal.openJson("sync_audit.detail", row.detail as Buffer | null) };
  },
  outbox(row) {
    const seal = sealOf(row.account_id as string);
    const draft = seal.openJson<Row>("outbox.draft", row.draft as Buffer | null) ?? {};
    return {
      ...row,
      ...Object.fromEntries(
        Object.entries(DRAFT).map(([column, name]) => [column, draft[name] ?? null]),
      ),
      error: seal.openText("outbox.error", row.error as Buffer | null),
      sent_message_id: seal.openText("message.message_id", row.sent_message_id as Buffer | null),
    };
  },
  sync_notifications(row) {
    const seal = sealOf(row.account_id as string);
    return {
      ...row,
      error: seal.openText("sync_notification.error", row.error as Buffer | null),
      detail: seal.openJson("sync_notification.detail", row.detail as Buffer | null),
    };
  },
  dav_accounts(row) {
    const seal = sealOf(row.id as string);
    return {
      ...row,
      ...seal.openJson<Row>("dav_account.discovered", row.discovered as Buffer | null),
      state_error: seal.openText("dav_account.state_error", row.state_error as Buffer | null),
    };
  },
  dav_collections(row) {
    const seal = sealOf(row.account_id as string);
    return {
      ...row,
      href: seal.openText("dav_collection.href", row.href as Buffer | null),
      slug: seal.openText("dav_collection.slug", row.slug as Buffer),
      display_name: seal.openText("dav_collection.display_name", row.display_name as Buffer | null),
      description: seal.openText("dav_collection.description", row.description as Buffer | null),
      sync_error: seal.openText("dav_collection.sync_error", row.sync_error as Buffer | null),
    };
  },
  dav_objects(row) {
    const seal = sealOf(row.account_id as string);
    return {
      ...row,
      ...seal.openJson<Row>("dav_object.envelope", row.envelope as Buffer | null),
      href: seal.openText("dav_object.href", row.href as Buffer | null),
      data: seal.openText("dav_object.data", row.data as Buffer),
    };
  },
  dav_notifications(row) {
    const seal = sealOf(row.account_id as string);
    return {
      ...row,
      error: seal.openText("dav_notification.error", row.error as Buffer | null),
      detail: seal.openJson("dav_notification.detail", row.detail as Buffer | null),
    };
  },
  dav_sync_queue(row) {
    const seal = sealOf(row.account_id as string);
    return { ...row, error: seal.openText("dav_sync_queue.error", row.error as Buffer | null) };
  },
};

/** Whole rows (`SELECT *`) of one table with their content opened. */
export async function openRows(
  table: keyof typeof OPENERS,
  query: PromiseLike<Iterable<postgres.Row>>,
  // biome-ignore lint/suspicious/noExplicitAny: as loose as the driver's own rows
): Promise<any[]> {
  return [...(await query)].map((row) => OPENERS[table](row));
}

/** A queue entry's payload with the values it carries in hex opened. */
export function openPayload(
  queue: keyof typeof SEALED_PAYLOADS,
  accountId: string,
  entry: { action: string; payload: Row },
): Row {
  const domains = SEALED_PAYLOADS[queue](entry.action);
  return Object.fromEntries(
    Object.entries(entry.payload).map(([name, value]) => [
      name,
      name in domains ? sealOf(accountId).openHex(domains[name], value) : value,
    ]),
  );
}

/** The columns a consumer writes to change an object's content. */
export function objectContent(accountId: string, data: string): Row {
  const seal = sealOf(accountId);
  return {
    data: seal.sealText("dav_object.data", data),
    data_digest: seal.digest("dav_object.data", data),
  };
}

/** The ids of an account's messages with this subject, for `id = ANY(...)`. */
export async function withSubject(sql: Sql, accountId: string, subject: string): Promise<string[]> {
  const rows = await openRows(
    "messages",
    sql`SELECT * FROM messages WHERE account_id = ${accountId}`,
  );
  return rows.filter((row) => row.subject === subject).map((row) => row.id);
}

/** What `folders.imap_name_hash` holds for a name. */
export function nameHash(accountId: string, name: string): Buffer {
  return sealOf(accountId).hash("folder.imap_name", name);
}

/** An outbox attachment as a consumer inserts it: meta and data sealed with the account's key. */
export function sealOutboxAttachment(
  accountId: string,
  content: { filename: string; content_type: string; content_id?: string; data: Buffer },
): Row {
  const seal = sealOf(accountId);
  return {
    meta: seal.sealJson("outbox_attachment.meta", {
      filename: content.filename,
      content_type: content.content_type,
      ...(content.content_id ? { content_id: content.content_id } : {}),
    }),
    data: seal.seal("attachment.data", content.data),
  };
}

/** Runs `fn` in the transaction it is given, or in one of its own. */
async function together(
  sql: Sql,
  fn: (tx: postgres.TransactionSql) => Promise<unknown>,
): Promise<void> {
  if ("begin" in sql) await (sql as postgres.Sql).begin(fn);
  else await fn(sql);
}

export interface AccountFixture {
  id?: string;
  holderId?: string;
  name?: string;
  connection?: AccountConnection;
  is_active?: boolean;
  state?: string;
}

/** An account with its person and its two keys, written in one transaction as a consumer does. */
export async function insertAccount(sql: Sql, account: AccountFixture = {}): Promise<string> {
  const id = account.id ?? randomUUID();
  const holderId = await insertKeyHolder(sql, account.holderId);
  const insertKeys = makeAccountKeys(id);
  const seal = sealOf(id);
  const nowhere = { host: "127.0.0.1", port: 11143, user: "test@test.local", password: "pass" };
  await together(sql, async (tx) => {
    await tx`INSERT INTO accounts ${tx({
      id,
      key_holder_id: holderId,
      name: seal.sealText("account.name", account.name ?? "test"),
      connection: seal.sealJson(
        "account.connection",
        account.connection ?? { imap: nowhere, smtp: null },
      ),
      is_active: account.is_active ?? true,
      ...(account.state ? { state: account.state } : {}),
    })}`;
    await insertKeys(tx);
  });
  return id;
}

export async function insertDavAccount(
  sql: Sql,
  account: {
    id?: string;
    holderId?: string;
    connection?: { url: string; username: string; password: string };
    is_active?: boolean;
    state?: string;
  } = {},
): Promise<string> {
  const id = account.id ?? randomUUID();
  const holderId = await insertKeyHolder(sql, account.holderId);
  const insertKeys = makeAccountKeys(id, "dav_accounts");
  const seal = sealOf(id);
  const nowhere = { url: "http://127.0.0.1:1/", username: "test", password: "pass" };
  await together(sql, async (tx) => {
    await tx`INSERT INTO dav_accounts ${tx({
      id,
      key_holder_id: holderId,
      name: seal.sealText("dav_account.name", "test"),
      connection: seal.sealJson("dav_account.connection", account.connection ?? nowhere),
      is_active: account.is_active ?? true,
      ...(account.state ? { state: account.state } : {}),
    })}`;
    await insertKeys(tx);
  });
  return id;
}

/** A sign-in test as a consumer inserts it: the request sealed with a key made for it alone. */
export function sealProbe(holderId: string, request: object): { row: Row; key: SealKey } {
  const { secret, wrapped } = testKeys.wrap();
  const keyId = randomBytes(8);
  const key = sealKeyFromSecrets(keyId, secret, secret);
  const row = {
    key_holder_id: holderId,
    key_id: keyId,
    wrap_id: randomUUID(),
    wrapped,
    request: seal(key, Buffer.from(JSON.stringify(request)), "probe.request"),
  };
  return { row, key };
}

export interface MailFixture {
  holderId: string;
  accountId: string;
  folderId: string;
  otherFolderId: string;
}

/** An account with an inbox and an archive folder as the sync service mirrors them. */
export async function seedMailAccount(sql: postgres.Sql): Promise<MailFixture> {
  const fixture = {
    holderId: randomUUID(),
    accountId: randomUUID(),
    folderId: randomUUID(),
    otherFolderId: randomUUID(),
  };
  const { accountId } = fixture;
  await insertAccount(sql, { id: accountId, holderId: fixture.holderId });
  await sql.begin(async (tx) => {
    await tx`SET LOCAL postimap.writer = 'sync'`;
    await tx`INSERT INTO folders ${tx([
      sealRow("folders", {
        id: fixture.folderId,
        account_id: accountId,
        imap_name: "INBOX",
        special_use: "inbox",
      }),
      sealRow("folders", {
        id: fixture.otherFolderId,
        account_id: accountId,
        imap_name: "Archive",
        special_use: "archive",
      }),
    ])}`;
  });
  return fixture;
}

/** One message as the sync service mirrors it, outside a first backfill. */
export async function seedMessage(
  sql: postgres.Sql,
  fixture: MailFixture,
  uid: number,
  content: Row = {},
): Promise<string> {
  const id = randomUUID();
  const row = sealRow("messages", {
    id,
    account_id: fixture.accountId,
    folder_id: fixture.folderId,
    imap_uid: uid,
    subject: `message ${uid}`,
    ...content,
  });
  await sql.begin(async (tx) => {
    await tx`SET LOCAL postimap.writer = 'sync'`;
    await tx`INSERT INTO messages ${tx(row)}`;
  });
  return id;
}
