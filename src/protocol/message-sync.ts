import type { ImapFlow } from "imapflow";
import { type Kysely, sql, type Transaction } from "kysely";
import type { Database } from "../db/schema.js";
import { hashArray, withSyncWriter } from "../db/writer.js";
import { type AccountSeal, LockedError } from "../keys/account-seal.js";
import type { FlagChange } from "../sync/change-detector.js";
import { throwIfAborted } from "../util/abort.js";
import { createLogger } from "../util/logger.js";
import { sanitizeNulBytesDeep } from "../util/sanitize.js";
import { formatUidSet } from "../util/uid-set.js";
import { markColumns, sealKeywords } from "./flags.js";
import { namesByAddress, type ParsedAttachment, parseMessage } from "./mime-parser.js";
import { settleMovedUids } from "./moved-uid.js";
import { resolveThreadId } from "./threading.js";

const log = createLogger("message-sync");

export interface FetchAndStoreOptions {
  batchSize?: number;
  /** Marks these inserts as the initial full sync of a folder (see withSyncWriter). */
  backfill?: boolean;
  /** The folder is being mirrored again after its UIDVALIDITY changed. */
  replaying?: boolean;
  /**
   * Checked between every stored message. A large folder's fetch can run for tens of
   * seconds; without this, shutdown has nothing to interrupt until it finishes entirely.
   * Each message is stored in its own transaction, so stopping between them never leaves
   * a half-written message -- only the remaining UIDs are left for the next sync.
   */
  signal?: AbortSignal;
  /**
   * Messages larger than this are stored as envelope + flags only (`is_truncated = true`)
   * -- their body, headers and attachments are never fetched, so they're never buffered
   * in memory. Undefined means no limit; callers should pass the configured
   * `storage.max_message_bytes` (this stays optional so a direct unit/integration test of
   * this function doesn't need to invent one).
   */
  maxMessageBytes?: number;
}

const FULL_FETCH_QUERY = {
  envelope: true,
  flags: true,
  source: true,
  bodyStructure: true,
  uid: true,
  size: true,
  internalDate: true,
} as const;

const ENVELOPE_ONLY_FETCH_QUERY = {
  envelope: true,
  flags: true,
  uid: true,
  size: true,
  internalDate: true,
} as const;

/**
 * Fetch messages from IMAP by UID and store them in PG.
 * UIDs are processed in batches to avoid memory pressure.
 * Returns count of stored messages.
 */
export async function fetchAndStoreMessages(
  client: ImapFlow,
  db: Kysely<Database>,
  seal: AccountSeal,
  folderId: string,
  uids: number[],
  options: FetchAndStoreOptions = {},
): Promise<number> {
  if (uids.length === 0) return 0;

  const batchSize = options.batchSize ?? 100;
  const maxMessageBytes = options.maxMessageBytes;
  let storedCount = 0;

  for (let i = 0; i < uids.length; i += batchSize) {
    throwIfAborted(options.signal);

    const batch = uids.slice(i, i + batchSize);
    const uidRange = formatUidSet(batch);

    log.info(
      { folderId, batch: `${i + 1}-${Math.min(i + batchSize, uids.length)}/${uids.length}` },
      "Fetching message batch",
    );

    // Two-phase fetch when a size limit is configured: a message's size arrives in the
    // SAME FETCH response as its source, so there is no way to inspect it before the
    // literal is already downloaded and buffered -- a cheap size-only FETCH has to run
    // first to decide, per UID, whether the full content fetch below is safe to issue.
    let fullUids = batch;
    const oversizedUids: number[] = [];

    if (maxMessageBytes !== undefined) {
      const sizes = new Map<number, number>();
      for await (const msg of client.fetch(uidRange, { uid: true, size: true }, { uid: true })) {
        sizes.set(msg.uid, msg.size ?? 0);
      }
      fullUids = [];
      for (const uid of batch) {
        const size = sizes.get(uid);
        // A UID missing from the size probe (expunged between it and now) is dropped --
        // the next cycle's diff reports it as deleted rather than storing it twice.
        if (size === undefined) continue;
        if (size > maxMessageBytes) {
          oversizedUids.push(uid);
        } else {
          fullUids.push(uid);
        }
      }
    }

    if (fullUids.length > 0) {
      for await (const msg of client.fetch(formatUidSet(fullUids), FULL_FETCH_QUERY, {
        uid: true,
      })) {
        throwIfAborted(options.signal);
        try {
          await storeMessage(db, seal, folderId, msg, {
            backfill: options.backfill,
            replaying: options.replaying,
            truncated: false,
          });
          storedCount++;
        } catch (err) {
          skipOnlyThisMessage(err);
          log.error({ err, uid: msg.uid, folderId }, "Failed to store message");
        }
      }
    }

    if (oversizedUids.length > 0) {
      log.warn(
        { folderId, uids: oversizedUids, maxMessageBytes },
        "Message(s) exceed the size limit, storing envelope and flags only",
      );
      for await (const msg of client.fetch(formatUidSet(oversizedUids), ENVELOPE_ONLY_FETCH_QUERY, {
        uid: true,
      })) {
        throwIfAborted(options.signal);
        try {
          await storeMessage(db, seal, folderId, msg, {
            backfill: options.backfill,
            replaying: options.replaying,
            truncated: true,
          });
          storedCount++;
        } catch (err) {
          skipOnlyThisMessage(err);
          log.error({ err, uid: msg.uid, folderId }, "Failed to store message");
        }
      }
    }
  }

  log.info({ folderId, storedCount, totalUids: uids.length }, "Message fetch complete");
  return storedCount;
}

/**
 * A message the database refuses for what is in it is skipped, or it would hold up all mail
 * behind it. Any other failure (no keys, no database) would hit every message alike: going on
 * and recording the folder as caught up would leave a hole nothing looks for again.
 */
function skipOnlyThisMessage(err: unknown): void {
  if (err instanceof LockedError) throw err;
  const { code } = err as { code?: unknown };
  // Data exceptions, constraint violations and program limits; errors of our own have no code
  // or one of Node's.
  if (typeof code === "string" && !/^(22|23|54)...$|^ERR_/.test(code)) throw err;
}

/** The first words a list shows under the subject. */
const SNIPPET_LENGTH = 200;

/** Lines a mail client or a newsletter puts before what somebody wrote. */
const NOT_WRITTEN = [
  /^[_\-=]{3,}$/,
  // "-----Original Message-----", "---------- Forwarded message ---------"
  /^[_\-=]{3,}.{0,60}[_\-=]{3,}$/,
  // The header block of a forwarded or quoted message.
  /^\*?(?:Von|From|Gesendet|Sent|Date|Datum|An|To|Cc|Kopie|Betreff|Subject|Reply-To|Antwort an)\s*:/i,
  /view (?:this |it )?(?:email |post |message )?(?:in|on) (?:your |the )?(?:browser|web)/i,
  /im browser (?:lesen|ansehen|anzeigen|öffnen)/i,
  /^[(<]?https?:\/\/\S+[)>]?$/i,
];

/**
 * The first words somebody wrote. A text of nothing but such lines keeps them: a forwarded
 * header says more than an empty row.
 */
export function snippetOf(text: string | null): string {
  if (!text) return "";
  // Bounded before the white space is folded: a body can be megabytes, and what is cut off
  // here is far behind the part that is kept unless the text is nothing but white space.
  const beginning = text.trimStart().slice(0, 20_000);
  const written = beginning
    .split(/\r\n|[\r\n]/)
    .filter((line) => !NOT_WRITTEN.some((pattern) => pattern.test(line.trim().slice(0, 500))))
    .join(" ");
  const folded = (written.trim() || beginning).replace(/\s+/g, " ").trim();
  return [...folded.slice(0, SNIPPET_LENGTH * 2)].slice(0, SNIPPET_LENGTH).join("");
}

/** Types whose files are compressed already, where another pass only costs time. */
const COMPRESSED_TYPES =
  /^(image\/(?!svg|bmp|tiff)|video\/|audio\/|application\/(zip|gzip|pdf|x-7z|x-rar|vnd\.openxmlformats))/i;

type Fetched = import("imapflow").FetchMessageObject;

/**
 * When the message arrived. The server's own date, unless a program copied an old message here
 * without its date: the server then files it as of now, and its `Received` header still tells.
 */
function arrivalOf(msg: Fetched, takenAt: Date | null): Date {
  const filed = msg.internalDate ? new Date(msg.internalDate) : new Date();
  return takenAt !== null && takenAt < filed ? takenAt : filed;
}

/** A message with every column's content worked out, before anything is sealed. */
async function readMessage(msg: Fetched) {
  let parsed: Awaited<ReturnType<typeof parseMessage>> | null = null;
  if (msg.source) {
    try {
      parsed = await parseMessage(msg.source);
    } catch (err) {
      log.warn({ err, uid: msg.uid }, "MIME parse failed, storing with envelope data only");
    }
  }

  // Prefer MIME-parsed data, fall back to the server's envelope. NUL bytes go from every
  // text: a consumer that puts one of them into a text column could not store it.
  const texts = sanitizeNulBytesDeep({
    messageId: parsed?.messageId ?? msg.envelope?.messageId ?? null,
    inReplyTo: parsed?.inReplyTo ?? msg.envelope?.inReplyTo ?? null,
    references: parsed?.references ?? null,
    envelope: {
      subject: parsed?.subject ?? msg.envelope?.subject ?? null,
      from: parsed?.from ?? msg.envelope?.from?.[0]?.address ?? null,
      to: parsed?.to ?? extractEnvelopeAddrs(msg.envelope?.to),
      cc: parsed?.cc ?? extractEnvelopeAddrs(msg.envelope?.cc),
      bcc: parsed?.bcc ?? extractEnvelopeAddrs(msg.envelope?.bcc),
      reply_to: parsed?.replyTo ?? msg.envelope?.replyTo?.[0]?.address ?? null,
      names:
        parsed?.names ??
        namesByAddress([
          ...(msg.envelope?.to ?? []),
          ...(msg.envelope?.cc ?? []),
          ...(msg.envelope?.bcc ?? []),
        ]),
      snippet: snippetOf(parsed?.bodyText ?? null),
    },
    bodyText: parsed?.bodyText ?? null,
    bodyHtml: parsed?.bodyHtml ?? null,
    rawHeaders: parsed?.rawHeaders ?? null,
  });
  return {
    ...texts,
    receivedAt: parsed?.receivedAt ?? (msg.internalDate ? new Date(msg.internalDate) : null),
    arrivedAt: arrivalOf(msg, parsed?.takenAt ?? null),
    attachments: parsed?.attachments ?? [],
  };
}

/** The content columns of a message, sealed, with their hashes and digest. */
function sealContent(
  seal: AccountSeal,
  msg: Fetched,
  content: Awaited<ReturnType<typeof readMessage>>,
  truncated: boolean,
) {
  const source = msg.source ?? null;
  return {
    message_id: seal.sealText("message.message_id", content.messageId),
    message_id_hash:
      content.messageId === null ? null : seal.hash("message.message_id", content.messageId),
    in_reply_to: seal.sealText("message.in_reply_to", content.inReplyTo),
    references: seal.sealList("message.references", content.references),
    envelope: seal.sealJson("message.envelope", content.envelope),
    body_text: seal.sealText("message.body_text", content.bodyText),
    body_html: seal.sealText("message.body_html", content.bodyHtml),
    raw_headers: content.rawHeaders
      ? seal.sealJson("message.raw_headers", content.rawHeaders)
      : null,
    raw_source: source ? seal.seal("message.raw_source", source) : null,
    raw_source_digest: source ? seal.digest("message.raw_source", source) : null,
    received_at: content.receivedAt,
    arrived_at: content.arrivedAt,
    size_bytes: msg.size ?? null,
    is_truncated: truncated,
  };
}

function sealAttachment(seal: AccountSeal, att: ParsedAttachment) {
  return {
    filename: seal.sealText("attachment.filename", att.filename),
    content_type: att.contentType,
    content_id: seal.sealText("attachment.content_id", att.contentId),
    is_inline: att.isInline,
    size_bytes: att.size,
    data: seal.seal("attachment.data", att.data, !COMPRESSED_TYPES.test(att.contentType)),
    data_digest: seal.digest("attachment.data", att.data),
  };
}

/**
 * Store a single fetched message with parsed MIME content.
 *
 * `options.truncated` messages were fetched with {@link ENVELOPE_ONLY_FETCH_QUERY} --
 * `msg.source` is never present, so there is no raw source and nothing to parse.
 * `is_truncated` records the reason (oversized), rather than looking indistinguishable from
 * a MIME parse failure.
 *
 * Everything is sealed before the transaction opens, so that none stays open while a large
 * message is encrypted.
 *
 * A row the app has a write queued for keeps its marks, as in {@link updateFlags}.
 */
async function storeMessage(
  db: Kysely<Database>,
  seal: AccountSeal,
  folderId: string,
  msg: Fetched,
  options: { backfill?: boolean; replaying?: boolean; truncated: boolean },
): Promise<void> {
  const flags = msg.flags ?? new Set<string>();
  const content = await readMessage(msg);
  const msgKey = seal.msgKey({
    messageId: content.messageId,
    from: content.envelope.from,
    subject: content.envelope.subject,
    receivedAt: content.receivedAt,
    sizeBytes: msg.size ?? null,
  });

  const existing = await db
    .selectFrom("messages")
    .select(["id", "msg_key", "raw_source_digest", "is_truncated"])
    .where("folder_id", "=", folderId)
    .where("imap_uid", "=", String(msg.uid))
    .executeTakeFirst();

  // The bytes a UID names never change, so a row that has them needs its marks only. What
  // can differ is how much was copied: the size limit moved since.
  const mirrored =
    existing !== undefined &&
    existing.is_truncated === options.truncated &&
    existing.msg_key.equals(msgKey) &&
    (existing.raw_source_digest === null) === !msg.source;

  const { keywords, hashes } = sealKeywords(seal, flags);
  const marks = {
    ...markColumns(flags),
    modseq: msg.modseq ? String(msg.modseq) : null,
    expunged_at: null,
    // Sealed again these are other bytes, and the row would count as changed.
    keywords: sql<Buffer | null>`CASE WHEN messages.keywords_hashes = ${hashArray(hashes)}
      THEN messages.keywords ELSE ${keywords}::bytea END`,
    keywords_hashes: hashArray(hashes),
  };
  if (mirrored) {
    await withSyncWriter(
      db,
      async (trx) => {
        if (await isQueued(trx, folderId, msg.uid)) return;
        await trx.updateTable("messages").set(marks).where("id", "=", existing.id).execute();
      },
      { backfill: options.backfill },
    );
    return;
  }

  if (!existing && (await adoptMoved(db, folderId, msgKey, msg.uid))) return;

  const columns = {
    ...sealContent(seal, msg, content, options.truncated),
    msg_key: msgKey,
  };
  const ancestors = [...(content.references ?? [])].reverse();
  if (content.inReplyTo) ancestors.push(content.inReplyTo);
  const ancestorHashes = ancestors.map((id) => seal.hash("message.message_id", id));
  const attachments = content.attachments.map((att) => sealAttachment(seal, att));

  const replay = options.replaying === true && (await wasHeld(db, folderId, msgKey));
  await withSyncWriter(
    db,
    async (trx) => {
      const inserted = await trx
        .insertInto("messages")
        .values({
          ...columns,
          ...marks,
          account_id: seal.accountId,
          folder_id: folderId,
          imap_uid: String(msg.uid),
          // A re-synced message keeps its thread_id; only a new row gets one resolved.
          thread_id: await resolveThreadId(trx, seal.accountId, ancestorHashes),
          keywords,
        })
        .onConflict((oc) => oc.columns(["folder_id", "imap_uid"]).doNothing())
        .returning("id")
        .executeTakeFirst();

      let stored = inserted;
      if (!stored) {
        const queued = await isQueued(trx, folderId, msg.uid);
        stored = await trx
          .selectFrom("messages")
          .select("id")
          .where("folder_id", "=", folderId)
          .where("imap_uid", "=", String(msg.uid))
          .forUpdate()
          .executeTakeFirstOrThrow();
        await trx
          .updateTable("messages")
          .set(queued ? columns : { ...columns, ...marks })
          .where("id", "=", stored.id)
          .execute();
      }

      // A message re-synced into truncated form drops whatever attachments an earlier,
      // untruncated sync stored: they would dangle off a row that claims to carry none.
      if (!inserted) {
        await trx.deleteFrom("attachments").where("message_id", "=", stored.id).execute();
      }
      for (const attachment of attachments) {
        await trx
          .insertInto("attachments")
          .values({ ...attachment, message_id: stored.id })
          .execute();
      }
    },
    { backfill: options.backfill, replay },
  );
}

/**
 * A consumer's move puts the row into its new folder at once, without a UID until the server
 * has made it. When the server has and its answer was lost, the message is met here first: it
 * is that row's, not new mail.
 */
async function adoptMoved(
  db: Kysely<Database>,
  folderId: string,
  msgKey: Buffer,
  uid: number,
): Promise<boolean> {
  const waiting = await db
    .selectFrom("messages")
    .select("id")
    .where("folder_id", "=", folderId)
    .where("msg_key", "=", msgKey)
    .where("imap_uid", "is", null)
    .where("expunged_at", "is", null)
    .orderBy("created_at")
    .limit(1)
    .executeTakeFirst();
  if (!waiting) return false;
  await settleMovedUids(db, [{ messageId: waiting.id, uid }]);
  return true;
}

/** Whether the folder held this message before the server renumbered it. */
async function wasHeld(db: Kysely<Database>, folderId: string, msgKey: Buffer): Promise<boolean> {
  const row = await db
    .selectFrom("folder_replays")
    .select("folder_id")
    .where("folder_id", "=", folderId)
    .where("msg_key", "=", msgKey)
    .executeTakeFirst();
  return row !== undefined;
}

/** Extract address strings from ImapFlow envelope address objects */
function extractEnvelopeAddrs(
  addrs: Array<{ name?: string; address?: string }> | undefined,
): string[] | null {
  if (!addrs || addrs.length === 0) return null;
  const result = addrs.filter((a) => a.address).map((a) => a.address as string);
  return result.length > 0 ? result : null;
}

/**
 * Update flags for messages that changed on the IMAP server.
 * Runs as a single sync-writer transaction so the outbound-enqueue triggers skip these
 * writes (they originate on IMAP, not from the app). Returns how many rows changed.
 *
 * With `yieldToQueued`, a message the app has written to since the server was asked keeps
 * what the app wrote: the answer is older than that write, which is still on its way to the
 * server, and the server reports the message again once it has it.
 */
export async function updateFlags(
  db: Kysely<Database>,
  seal: AccountSeal,
  folderId: string,
  flagChanges: FlagChange[],
  options: { yieldToQueued?: boolean } = {},
): Promise<number> {
  if (flagChanges.length === 0) return 0;

  return withSyncWriter(db, async (trx) => {
    let changed = 0;
    const queued = options.yieldToQueued
      ? await lockAndFindQueued(
          trx,
          folderId,
          flagChanges.map((change) => change.uid),
        )
      : new Set<number>();
    for (const change of flagChanges) {
      if (queued.has(change.uid)) continue;
      const marks = markColumns(change.flags);
      const { keywords, hashes } = sealKeywords(seal, change.flags);
      const modseq = change.modseq ? String(change.modseq) : undefined;

      const { numUpdatedRows } = await trx
        .updateTable("messages")
        .set({
          ...marks,
          keywords: sql<Buffer | null>`CASE WHEN keywords_hashes = ${hashArray(hashes)}
            THEN keywords ELSE ${keywords}::bytea END`,
          keywords_hashes: hashArray(hashes),
          modseq,
        })
        .where("folder_id", "=", folderId)
        .where("imap_uid", "=", String(change.uid))
        // A redelivered "change" the stored row already reflects costs no write -- a stale
        // CHANGEDSINCE baseline (see change-detector.ts) can redeliver the exact same batch
        // every cycle. A modseq that genuinely advanced still writes even with flags
        // unchanged: a flag this table doesn't track (e.g. \Recent) can bump it, and a later
        // delta is read against it.
        .where((eb) =>
          eb.or([
            eb("is_seen", "is distinct from", marks.is_seen),
            eb("is_flagged", "is distinct from", marks.is_flagged),
            eb("is_answered", "is distinct from", marks.is_answered),
            eb("is_draft", "is distinct from", marks.is_draft),
            eb("is_deleted", "is distinct from", marks.is_deleted),
            eb("keywords_hashes", "is distinct from", hashArray(hashes)),
            ...(modseq !== undefined ? [eb("modseq", "is distinct from", modseq)] : []),
          ]),
        )
        .executeTakeFirst();
      changed += Number(numUpdatedRows);
    }
    return changed;
  });
}

/**
 * Which of these messages have an outbound write that is not settled. Their rows are locked
 * first and the queue is read by a statement of its own: an app write in flight is waited
 * for and then seen, and a later one waits for this transaction.
 */
async function lockAndFindQueued(
  trx: Kysely<Database>,
  folderId: string,
  uids: number[],
): Promise<Set<number>> {
  const rows = await trx
    .selectFrom("messages")
    .select(["id", "imap_uid"])
    .where("folder_id", "=", folderId)
    .where("imap_uid", "in", uids.map(String))
    .orderBy("id")
    .forUpdate()
    .execute();
  if (rows.length === 0) return new Set();
  const unsettled = await trx
    .selectFrom("sync_queue")
    .select("message_id")
    .where(
      "message_id",
      "in",
      rows.map((row) => row.id),
    )
    .where("status", "in", ["pending", "processing", "failed"])
    .execute();
  const ids = new Set(unsettled.map((entry) => entry.message_id));
  return new Set(rows.filter((row) => ids.has(row.id)).map((row) => Number(row.imap_uid)));
}

/** Whether one message has an outbound write that is not settled. Locks its row. */
async function isQueued(trx: Kysely<Database>, folderId: string, uid: number): Promise<boolean> {
  return (await lockAndFindQueued(trx, folderId, [uid])).has(uid);
}

/**
 * Mark messages as expunged (gone from the IMAP server).
 * Runs as a single sync-writer transaction, same reasoning as {@link updateFlags}.
 */
export async function expungeMessages(
  db: Kysely<Database>,
  folderId: string,
  expungedUids: number[],
): Promise<void> {
  if (expungedUids.length === 0) return;

  const uidStrings = expungedUids.map(String);

  await withSyncWriter(db, (trx) =>
    trx
      .updateTable("messages")
      .set({ expunged_at: new Date() })
      .where("folder_id", "=", folderId)
      .where("imap_uid", "in", uidStrings)
      .where("expunged_at", "is", null)
      .execute(),
  );
}

/**
 * Start a folder over after its UIDVALIDITY changed: the server has renumbered UIDs, so an
 * existing row's imap_uid no longer identifies the same message. Continuing to upsert by
 * (folder_id, imap_uid) would silently rewrite an unrelated row's content -- and its id,
 * which a consumer may hold on to -- onto a completely different email.
 *
 * One transaction removes the rows, remembers which messages they were, and records the new
 * numbering. Whatever interrupts the copy that follows, the next one still knows which of
 * the folder's mail is old and which arrived in the meantime.
 *
 * A row without a UID is on its way in from another folder and was never numbered here.
 */
export async function resetFolderMessages(
  db: Kysely<Database>,
  folderId: string,
  uidValidity: bigint,
  highestModseq: bigint | null,
): Promise<void> {
  await withSyncWriter(
    db,
    async (trx) => {
      await sql`
        INSERT INTO folder_replays (folder_id, msg_key)
        SELECT DISTINCT folder_id, msg_key FROM messages
        WHERE folder_id = ${folderId} AND imap_uid IS NOT NULL
        ON CONFLICT DO NOTHING
      `.execute(trx);
      await trx
        .deleteFrom("messages")
        .where("folder_id", "=", folderId)
        .where("imap_uid", "is not", null)
        .execute();
      await trx
        .updateTable("folders")
        .set({
          uidvalidity: String(uidValidity),
          uidnext: null,
          highestmodseq: highestModseq === null ? null : String(highestModseq),
        })
        .where("id", "=", folderId)
        .execute();
    },
    { replay: true },
  );
}
