import type { Kysely } from "kysely";
import { sql } from "kysely";
import addressparser from "nodemailer/lib/addressparser/index.js";
import MailComposer from "nodemailer/lib/mail-composer/index.js";
import type Mail from "nodemailer/lib/mailer/index.js";
import type { Subscriber } from "pg-listen";
import { createPgListener } from "../db/listener.js";
import type { Database } from "../db/schema.js";
import { withSyncWriter } from "../db/writer.js";
import type { ImapClient } from "../imap/pool.js";
import { type AccountSeal, LockedError, type SealOf, stoppedByLock } from "../keys/account-seal.js";
import { parseHeaders } from "../protocol/mime-parser.js";
import { smtpTransportOptions, transmit } from "../smtp.js";
import { type Failure, failureOf, type LibraryError, OperationError } from "../util/failure.js";
import { createLogger } from "../util/logger.js";
import { computeDelay, inAMoment, retryWithBackoff } from "../util/retry.js";
import type { AccountConnection } from "./account-sync.js";
import { BatchRun, BatchWatchdog, type OverdueAccount } from "./batch-watchdog.js";

const log = createLogger("outbox");

/** Batch size for outbox processing */
const BATCH_SIZE = 5;

/** How often Sent is searched while the server is given time to file its own copy. */
const SENT_COPY_POLL_MS = 500;

/** What `outbox.draft` holds. */
interface Draft {
  from?: string | null;
  to?: string[] | null;
  cc?: string[] | null;
  bcc?: string[] | null;
  subject?: string | null;
  body_text?: string | null;
  body_html?: string | null;
  in_reply_to?: string | null;
  references?: string[] | null;
  /** IMAP flags and keywords of an `append`. */
  flags?: string[] | null;
}

type Notice = ReturnType<OutboxProcessor["notice"]>;

/** What `outbox_attachments.meta` holds. */
interface AttachmentMeta {
  filename?: string | null;
  content_type?: string | null;
  content_id?: string | null;
}

interface OutboxRow {
  id: string;
  account_id: string;
  kind: string;
  draft: Buffer | null;
  raw_source: Buffer | null;
  attempts: number;
  max_attempts: number;
  /**
   * Set just before the mail server is given the end of the message, with the Message-ID it
   * carries. Until `sent_at` is set as well, whether the server took it is not known.
   */
  sent_message_id: Buffer | null;
  /** When the SMTP server accepted a `send`. */
  sent_at: Date | null;
  replaces_message_id: string | null;
  target_folder_id: string | null;
  internal_date: Date | null;
}

/** The identity a message is found again by, sealed ahead: recording it must not need keys. */
interface HandOver {
  messageId: string;
  sent_message_id: Buffer;
  sent_msg_key: Buffer;
}

const NOT_CONFIRMED: Failure = {
  text:
    "The connection ended before the mail server said whether it took the message. " +
    "It may have been sent. It was not sent a second time.",
  errorClass: "unconfirmed",
};

/**
 * The recipients nodemailer reads no single mailbox from. It leaves those out of the envelope
 * without a word, so the mail would go to everyone else and count as sent.
 */
function unreadableRecipients(addresses: string[]): string[] {
  return addresses.flatMap((address) =>
    addressparser(address, { flatten: true })
      .filter((parsed) => !parsed.address)
      .map((parsed) => parsed.name || address),
  );
}

/**
 * Outbox processor: consumes `outbox` rows and turns them into a sent email or an
 * appended draft.
 *
 * The message is composed exactly once via nodemailer's MailComposer, producing both the
 * raw RFC822 bytes and the SMTP envelope (which -- unlike the raw headers -- includes Bcc
 * recipients). For `kind = 'send'` those same raw bytes are what's transmitted over SMTP
 * and what's appended to the Sent folder afterwards: single composition, no risk of the
 * sent copy drifting from what was actually delivered. `kind = 'draft'` skips the SMTP
 * step and appends straight to Drafts.
 *
 * Wakeup via PG LISTEN/NOTIFY per account (`outbox_{account_id}`), with polling
 * fallback, mirroring OutboundProcessor.
 *
 * Stalled batches and rows no wakeup reaches are the `BatchWatchdog`'s. An entry taken by a
 * batch the watchdog gave up on is never started a second time, since that could deliver
 * the mail twice.
 */
export class OutboxProcessor {
  private subscriber: Subscriber | null = null;
  private pollTimers = new Map<string, ReturnType<typeof setInterval>>();
  private running = false;
  private subscribedChannels = new Set<string>();
  private watchdog: BatchWatchdog;
  /** Rows already reported as stuck in `processing`. */
  private reportedStuck = new Set<string>();
  /** Per account, whether its server was last seen filing its own copy of a sent message. */
  private serverFilesSent = new Map<string, boolean>();

  constructor(
    private db: Kysely<Database>,
    private databaseUrl: string,
    private getImapClient: (accountId: string) => ImapClient,
    private pollIntervalMs: number,
    private stallMs: number,
    private sentCopyWaitMs: number,
    private smtpTlsRejectUnauthorized: boolean,
    private seal: SealOf,
  ) {
    this.watchdog = new BatchWatchdog({
      label: "Outbox",
      stallMs,
      log,
      isReady: (accountId) => this.isReady(accountId),
      release: (ids) => this.releaseClaims(ids),
      schedule: (accountId) => this.scheduleBatch(accountId),
      overdue: (stallSeconds) => this.overdueAccounts(stallSeconds),
      processing: () => this.processing(),
      sweepExtra: (stallSeconds) => this.reportStuck(stallSeconds),
    });
  }

  async start(): Promise<void> {
    if (this.running) return;
    this.running = true;

    this.subscriber = await createPgListener(this.databaseUrl);
    await this.subscriber.connect();

    // Accounts are subscribed by their AccountSync once its IMAP connection is up, not
    // here: nothing can be appended before then, and an attempt made anyway spends one of
    // the row's retries on an error nobody caused.
    this.watchdog.start();

    log.info({ stallMs: this.stallMs }, "Outbox processor started");
  }

  async stop(): Promise<void> {
    if (!this.running) return;
    this.running = false;

    for (const [, timer] of this.pollTimers) {
      clearInterval(timer);
    }
    this.pollTimers.clear();
    this.watchdog.stop();

    if (this.subscriber) {
      const sub = this.subscriber;
      this.subscriber = null;
      try {
        await Promise.race([
          (async () => {
            try {
              await sub.unlistenAll();
            } catch {}
            await sub.close();
          })(),
          new Promise<void>((r) => setTimeout(r, 5_000)),
        ]);
      } catch {
        // Ignore errors during shutdown
      }
    }

    this.subscribedChannels.clear();
    log.info("Outbox processor stopped");
  }

  async subscribeAccount(accountId: string): Promise<void> {
    const channel = `outbox_${accountId}`;

    if (!this.subscribedChannels.has(channel) && this.subscriber) {
      this.subscriber.notifications.on(channel, () => {
        this.scheduleBatch(accountId);
      });
      await this.subscriber.listenTo(channel);
      this.subscribedChannels.add(channel);
    }

    if (!this.pollTimers.has(accountId)) {
      const timer = setInterval(() => {
        this.scheduleBatch(accountId);
      }, this.pollIntervalMs);
      this.pollTimers.set(accountId, timer);
    }

    this.scheduleBatch(accountId);
  }

  async unsubscribeAccount(accountId: string): Promise<void> {
    const channel = `outbox_${accountId}`;

    if (this.subscribedChannels.has(channel) && this.subscriber) {
      await this.subscriber.unlisten(channel);
      this.subscribedChannels.delete(channel);
    }

    const timer = this.pollTimers.get(accountId);
    if (timer) {
      clearInterval(timer);
      this.pollTimers.delete(accountId);
    }
  }

  private scheduleBatch(accountId: string): void {
    if (!this.running) return;

    const run = this.watchdog.begin(accountId);
    if (!run) return;
    this.processBatch(accountId, run)
      .catch((err) => {
        log.error({ err, accountId }, "Outbox batch processing failed");
      })
      .finally(() => this.watchdog.end(accountId, run));
  }

  /** An append attempted without a usable connection fails -- or, from ImapFlow, silently does nothing. */
  private isReady(accountId: string): boolean {
    try {
      return this.seal(accountId).available && this.getImapClient(accountId).isConnected();
    } catch {
      return false;
    }
  }

  /**
   * Put claimed rows back in the queue. `later` is for a row that needs a key which is not
   * here yet although others are: asked again at once, it would turn in circles.
   */
  private async releaseClaims(ids: string[], later = false): Promise<void> {
    await withSyncWriter(this.db, (trx) =>
      trx
        .updateTable("outbox")
        .set({ status: "pending", ...(later ? { next_retry_at: inAMoment() } : {}) })
        .where("id", "in", ids)
        .where("status", "=", "processing")
        .execute(),
    );
  }

  private processing(): Promise<{ id: string; accountId: string }[]> {
    return this.db
      .selectFrom("outbox")
      .select(["id", "account_id as accountId"])
      .where("status", "=", "processing")
      .execute();
  }

  private async overdueAccounts(stallSeconds: number): Promise<OverdueAccount[]> {
    const overdue = await sql<{ account_id: string; waiting: number; due_since: Date }>`
      SELECT o.account_id, count(*)::int AS waiting, min(o.next_retry_at) AS due_since
      FROM outbox o
      JOIN accounts a ON a.id = o.account_id
      WHERE a.is_active AND a.state <> 'locked'
        AND o.status IN ('pending', 'failed')
        AND o.next_retry_at <= now() - make_interval(secs => ${stallSeconds})
      GROUP BY o.account_id
    `.execute(this.db);
    return overdue.rows.map((r) => ({
      accountId: r.account_id,
      waiting: r.waiting,
      dueSince: r.due_since,
    }));
  }

  /**
   * A row left in `processing` past the stall bound belongs to an attempt that stalled.
   * It is reported, not reclaimed, because that attempt may still complete.
   */
  private async reportStuck(stallSeconds: number): Promise<void> {
    const stuck = await sql<{ id: string; account_id: string; kind: string; updated_at: Date }>`
      SELECT id, account_id, kind, updated_at
      FROM outbox
      WHERE status = 'processing'
        AND updated_at <= now() - make_interval(secs => ${stallSeconds})
    `.execute(this.db);

    const stuckIds = new Set<string>();
    for (const row of stuck.rows) {
      stuckIds.add(row.id);
      if (this.reportedStuck.has(row.id)) continue;
      log.error(
        {
          entryId: row.id,
          accountId: row.account_id,
          kind: row.kind,
          processingSince: row.updated_at,
        },
        "Outbox entry stuck in processing",
      );
    }
    this.reportedStuck = stuckIds;
  }

  /**
   * Synchronously process ALL pending outbox rows for an account until the queue is
   * empty. Does not require start() -- works directly against the database, SMTP and
   * IMAP. Returns the total number of rows processed.
   */
  async drain(accountId: string): Promise<number> {
    const wasRunning = this.running;
    this.running = true;
    try {
      let total = 0;
      while (this.seal(accountId).available) {
        const processed = await this.processBatch(accountId, new BatchRun());
        if (processed === 0) break;
        total += processed;
      }
      return total;
    } finally {
      this.running = wasRunning;
    }
  }

  private async processBatch(accountId: string, run: BatchRun): Promise<number> {
    // Same claim pattern as OutboundProcessor: SELECT ... FOR UPDATE SKIP LOCKED and the
    // status='processing' mark run in one transaction so the row lock covers both. It's
    // a sync-engine write (PostIMAP claiming its own queue), so it's tagged accordingly
    // for the postimap_events origin field.
    const claimed = await withSyncWriter(this.db, async (trx) => {
      const rows = await sql<OutboxRow>`
        SELECT id, account_id, kind, draft, raw_source, attempts, max_attempts, sent_message_id,
               sent_at, replaces_message_id, target_folder_id, internal_date
        FROM outbox
        WHERE account_id = ${accountId}
          AND status IN ('pending', 'failed')
          AND next_retry_at <= now()
        ORDER BY created_at
        FOR UPDATE SKIP LOCKED
        LIMIT ${sql.lit(BATCH_SIZE)}
      `.execute(trx);

      if (rows.rows.length === 0) return [];

      await trx
        .updateTable("outbox")
        .set({ status: "processing" })
        .where(
          "id",
          "in",
          rows.rows.map((r) => r.id),
        )
        .execute();

      return rows.rows;
    });

    if (claimed.length === 0) return 0;

    const ids = claimed.map((r) => r.id);
    if (!run.claimed(ids)) {
      await this.releaseClaims(ids);
      return 0;
    }

    log.debug({ accountId, count: claimed.length }, "Processing outbox batch");

    for (const entry of claimed) {
      if (!this.running || !this.seal(accountId).available || !run.take([entry.id])) break;
      await this.processEntry(entry);
      run.done();
    }
    if (!run.abandoned && run.unstarted.size > 0) await this.releaseClaims([...run.unstarted]);

    return claimed.length;
  }

  /**
   * Keys that went away under an entry are no failure: it goes back with no attempt spent,
   * and what the row records by then says where to go on.
   */
  private async processEntry(entry: OutboxRow): Promise<void> {
    const seal = this.seal(entry.account_id);
    const epoch = seal.epoch;
    try {
      if (entry.kind === "append") await this.processAppend(seal, entry);
      else await this.processMessage(seal, entry);
    } catch (err) {
      if (stoppedByLock(err, seal, epoch)) {
        log.info({ entryId: entry.id }, "Account locked, outbox entry put back");
        await this.releaseClaims([entry.id], seal.available);
        return;
      }
      log.error({ err, entryId: entry.id }, "Outbox entry failed");
      await this.markFailed(seal, entry, failureOf(err));
    }
  }

  private async processMessage(seal: AccountSeal, entry: OutboxRow): Promise<void> {
    const draft = seal.openJson<Draft>("outbox.draft", entry.draft as Buffer);
    const account = await this.db
      .selectFrom("accounts")
      .select("connection")
      .where("id", "=", entry.account_id)
      .executeTakeFirstOrThrow();
    const { imap, smtp } = seal.openJson<AccountConnection>(
      "account.connection",
      account.connection,
    );

    if (entry.kind === "send" && entry.sent_message_id === null) {
      const refusal = this.refusalBeforeSending(smtp, draft);
      if (refusal) {
        await this.markDead(seal, entry, draft, refusal);
        return;
      }
    }

    // Resolved before the SMTP step, not after it: once the message leaves over SMTP it
    // cannot be un-sent, so a missing Sent/Drafts folder has to dead-letter the entry
    // before that point rather than after -- the alternative is a mail the recipient has
    // and a user told the send failed.
    const role = entry.kind === "draft" ? "drafts" : "sent";
    const target = await this.db
      .selectFrom("folders")
      .select("imap_name")
      .where("account_id", "=", entry.account_id)
      .where("special_use", "=", role)
      .where("deleted_at", "is", null)
      .executeTakeFirst();
    const folder = target && seal.openText("folder.imap_name", target.imap_name);
    const earlierId = seal.openText("message.message_id", entry.sent_message_id);

    // An earlier attempt gave the server the whole message and did not hear back: a restart
    // or a broken connection in that moment. Sending again could deliver it twice.
    if (entry.kind === "send" && earlierId !== null && !entry.sent_at) {
      await this.settleUnconfirmed(seal, entry, draft, folder, earlierId);
      return;
    }

    if (!folder) {
      const failure: Failure = {
        text: `No ${role} folder known for this account`,
        errorClass: "not_found",
      };
      // The message already left over SMTP on an earlier attempt; that cannot be undone by
      // dead-lettering the entry now. The send itself succeeded, so say so, distinctly from
      // a failed send.
      if (entry.sent_at) await this.markSentWithoutCopy(seal, entry, draft, failure);
      else await this.markDead(seal, entry, draft, failure);
      return;
    }

    const composed = await this.compose(seal, entry, draft, imap.user, earlierId);
    if ("text" in composed) {
      await this.markDead(seal, entry, draft, composed);
      return;
    }
    const { raw, envelope } = composed;
    const handOver = await this.handOverOf(seal, raw, composed.messageId);

    let justSent = false;
    if (entry.kind === "send" && !entry.sent_at) {
      const { host, port, user, password } = smtp as NonNullable<typeof smtp>;
      const options = smtpTransportOptions({
        host,
        port,
        user,
        password,
        tlsRejectUnauthorized: this.smtpTlsRejectUnauthorized,
      });
      const sent = await transmit(options, { envelope, messageId: handOver.messageId, raw }, () =>
        this.recordHandOver(entry, handOver),
      );
      if (sent.outcome === "unconfirmed") {
        log.warn(
          { err: sent.err, entryId: entry.id },
          "The server did not confirm a message it was given",
        );
        await this.settleUnconfirmed(seal, entry, draft, folder, handOver.messageId);
        return;
      }
      if (sent.outcome === "not sent") {
        // The next attempt starts from the beginning, not from "may have been sent".
        if (entry.sent_message_id !== null) await this.recordHandOver(entry, null);
        throw sent.err;
      }
      justSent = true;
      await this.recordAccepted(entry, this.refusedNotice(seal, entry, draft, sent.refused));
    }

    const client = this.getImapClient(entry.account_id);
    if (entry.kind === "send") {
      // A failed look counts as no copy: a duplicate can be cleaned up, a missing Sent copy
      // cannot.
      const copy = await this.findCopy(
        client,
        entry.account_id,
        folder,
        handOver.messageId,
        justSent ? "just sent" : "earlier",
      );
      if (copy === "found") {
        log.info(
          { entryId: entry.id },
          "Sent folder already holds this message, not appending another copy",
        );
        await this.markSent(entry, handOver);
        return;
      }
      await this.append(client, folder, raw, ["\\Seen"]);
    } else {
      await this.appendOnce(entry, client, folder, handOver, raw, ["\\Seen", "\\Draft"]);
    }
    await this.markSent(entry, handOver);
  }

  /** The message as it goes out, or why it cannot be composed. */
  private async compose(
    seal: AccountSeal,
    entry: OutboxRow,
    draft: Draft,
    login: string,
    earlierId: string | null,
  ): Promise<
    { raw: Buffer; envelope: { from: string | false; to: string[] }; messageId: string } | Failure
  > {
    const attachments = await this.db
      .selectFrom("outbox_attachments")
      .select(["meta", "data"])
      .where("outbox_id", "=", entry.id)
      .execute();

    const mailOptions: Mail.Options = {
      from: draft.from ?? login,
      to: emptyToUndefined(draft.to),
      cc: emptyToUndefined(draft.cc),
      bcc: emptyToUndefined(draft.bcc),
      subject: draft.subject ?? undefined,
      text: draft.body_text ?? undefined,
      html: draft.body_html ?? undefined,
      inReplyTo: draft.in_reply_to ?? undefined,
      references: draft.references ?? undefined,
      // The Message-ID of an earlier attempt makes a retry after a failed APPEND the same
      // message as the one already delivered.
      messageId: earlierId ?? undefined,
      attachments: attachments.map((row) => {
        const meta = seal.openJson<AttachmentMeta>("outbox_attachment.meta", row.meta);
        return {
          filename: meta.filename ?? undefined,
          contentType: meta.content_type ?? undefined,
          content: seal.open("attachment.data", row.data),
          // cid set moves the attachment into a multipart/related node with
          // Content-Disposition: inline, so a body_html reference to "cid:<content_id>"
          // resolves to it. Without one it composes as an ordinary attachment.
          cid: meta.content_id ?? undefined,
        };
      }),
    };
    try {
      const composed = new MailComposer(mailOptions).compile();
      const raw = await composed.build();
      return { raw, envelope: composed.getEnvelope(), messageId: composed.messageId() };
    } catch (err) {
      return {
        text: `Failed to compose message: ${err instanceof Error ? err.message : String(err)}`,
        errorClass: "internal",
      };
    }
  }

  /** Why a `send` cannot go out at all, however often it is tried. */
  private refusalBeforeSending(smtp: AccountConnection["smtp"], draft: Draft): Failure | null {
    if (!smtp?.host || !smtp.port) {
      return { text: "No SMTP settings configured for this account", errorClass: "not_found" };
    }
    const unreadable = unreadableRecipients(
      [draft.to, draft.cc, draft.bcc].flatMap((list) => list ?? []),
    );
    if (unreadable.length > 0) {
      return {
        text: `Not a valid recipient address: ${unreadable.join(", ")}`,
        errorClass: "server_refused",
      };
    }
    return null;
  }

  /**
   * What the message will be recognised by once it is mirrored: the same key its row gets
   * then, worked out from the bytes by the same parser.
   */
  private async handOverOf(seal: AccountSeal, raw: Buffer, messageId: string): Promise<HandOver> {
    const parsed = await parseHeaders(raw);
    return {
      messageId,
      sent_message_id: seal.sealText("message.message_id", messageId),
      sent_msg_key: seal.msgKey({
        messageId,
        from: parsed.from,
        subject: parsed.subject,
        receivedAt: parsed.receivedAt,
        sizeBytes: raw.length,
      }),
    };
  }

  /**
   * Note on the row that the server is about to have the whole message, or that it has not.
   * `entry` says so from the start: a write nobody confirmed may have been made.
   */
  private async recordHandOver(entry: OutboxRow, handOver: HandOver | null): Promise<void> {
    const columns = {
      sent_message_id: handOver?.sent_message_id ?? null,
      sent_msg_key: handOver?.sent_msg_key ?? null,
    };
    if (handOver) entry.sent_message_id = columns.sent_message_id;
    await withSyncWriter(this.db, (trx) =>
      trx.updateTable("outbox").set(columns).where("id", "=", entry.id).execute(),
    );
    entry.sent_message_id = columns.sent_message_id;
  }

  /**
   * The server took the message. This is the one write that must not be lost, so a database
   * that is failing over is asked again for a while; it needs no key.
   */
  private async recordAccepted(entry: OutboxRow, refused: Notice | null = null): Promise<void> {
    const sentAt = new Date();
    await retryWithBackoff(
      () =>
        withSyncWriter(this.db, async (trx) => {
          await trx
            .updateTable("outbox")
            .set({ sent_at: sentAt })
            .where("id", "=", entry.id)
            .execute();
          if (refused) {
            await trx
              .insertInto("sync_notifications")
              .values({ ...refused, action: "recipients" })
              .execute();
          }
        }),
      { maxRetries: 20, baseDelay: 500, maxDelay: 15_000, jitter: false },
    );
    entry.sent_at = sentAt;
  }

  /**
   * Find out whether a message the server never confirmed was sent. Many servers file what
   * they accept in Sent, and a copy there is proof. Without one nobody can know: the entry
   * ends as `unconfirmed`, which tells the person, and is never sent again by itself.
   */
  private async settleUnconfirmed(
    seal: AccountSeal,
    entry: OutboxRow,
    draft: Draft,
    folder: string | undefined,
    messageId: string,
  ): Promise<void> {
    if (folder) {
      const client = this.getImapClient(entry.account_id);
      const copy = await this.findCopy(client, entry.account_id, folder, messageId, "unconfirmed");
      if (copy === "unknown" && entry.attempts + 1 < entry.max_attempts) {
        throw new OperationError("Could not search the Sent folder", "host_unreachable");
      }
      if (copy === "found") {
        await this.recordAccepted(entry);
        await this.markSent(entry, null);
        return;
      }
    }
    await this.markDead(seal, entry, draft, NOT_CONFIRMED);
  }

  private async append(
    client: ImapClient,
    folder: string,
    raw: Buffer,
    flags?: string[],
    internalDate?: Date,
  ): Promise<void> {
    const appended = await client.client.append(folder, raw, flags, internalDate);
    // ImapFlow resolves rather than rejects when the connection is in no state to append --
    // mid-reconnect, say -- and then nothing reached the server.
    if (!appended) {
      throw new OperationError(
        "IMAP connection not ready, message was not appended",
        "host_unreachable",
      );
    }
  }

  /**
   * Append a message that has no SMTP step before it. The row notes the message first, so an
   * attempt after a restart looks whether the server has it before putting it there twice.
   */
  private async appendOnce(
    entry: OutboxRow,
    client: ImapClient,
    folder: string,
    handOver: HandOver | null,
    raw: Buffer,
    flags?: string[],
    internalDate?: Date,
  ): Promise<void> {
    if (handOver && entry.sent_message_id !== null) {
      const copy = await this.findCopy(
        client,
        entry.account_id,
        folder,
        handOver.messageId,
        "earlier",
      );
      if (copy === "found") return;
      if (copy === "unknown") {
        throw new OperationError("Could not search the target folder", "host_unreachable");
      }
    } else if (handOver) {
      await this.recordHandOver(entry, handOver);
    }
    await this.append(client, folder, raw, flags, internalDate);
  }

  /**
   * `kind = 'append'`: the row already carries the exact bytes to put on the server, so
   * there is nothing to compose and nothing to send. A missing folder fails the same visible
   * way a missing Sent/Drafts folder does for `send`/`draft`.
   */
  private async processAppend(seal: AccountSeal, entry: OutboxRow): Promise<void> {
    const draft = seal.openJson<Draft>("outbox.draft", entry.draft) ?? {};
    const target = await this.db
      .selectFrom("folders")
      .select("imap_name")
      .where("id", "=", entry.target_folder_id)
      .where("account_id", "=", entry.account_id)
      .where("deleted_at", "is", null)
      .executeTakeFirst();
    if (!target) {
      const failure: Failure = { text: "Target folder no longer exists", errorClass: "not_found" };
      await this.markDead(seal, entry, draft, failure);
      return;
    }

    const raw = seal.open("message.raw_source", entry.raw_source as Buffer);
    const { messageId } = await parseHeaders(raw);
    const handOver = messageId ? await this.handOverOf(seal, raw, messageId) : null;
    await this.appendOnce(
      entry,
      this.getImapClient(entry.account_id),
      seal.openText("folder.imap_name", target.imap_name),
      handOver,
      raw,
      draft.flags ?? undefined,
      entry.internal_date ?? undefined,
    );
    await this.markSent(entry, handOver);
  }

  /**
   * Whether `folder` already holds a message with this Message-ID. Many providers file a
   * copy of everything submitted over SMTP in Sent themselves, and appending another leaves
   * two. Right after a send the server gets up to `sentCopyWaitMs` to file its copy, unless
   * it was last seen not to; otherwise the folder is checked once.
   */
  private async findCopy(
    client: ImapClient,
    accountId: string,
    folder: string,
    messageId: string,
    when: "just sent" | "unconfirmed" | "earlier",
  ): Promise<"found" | "absent" | "unknown"> {
    const justSent = when === "just sent";
    const wait =
      when === "unconfirmed" || (justSent && this.serverFilesSent.get(accountId) !== false);
    const deadline = Date.now() + (wait ? this.sentCopyWaitMs : 0);

    while (true) {
      let found: boolean;
      try {
        const lock = await client.getMailboxLock(folder);
        try {
          // A folder this connection already has open does not show what another session
          // added -- the server's own copy, say -- until the server reports it, and a NOOP is
          // what makes it do so. Without one a single check misses a copy filed moments ago.
          await client.client.noop();
          const uids = await client.client.search(
            { header: { "message-id": messageId } },
            { uid: true },
          );
          if (uids === undefined) return "unknown";
          found = Array.isArray(uids) && uids.length > 0;
        } finally {
          lock.release();
        }
      } catch (err) {
        log.warn({ err, accountId }, "Could not search a folder for a filed copy");
        return "unknown";
      }

      if (found) {
        if (justSent) this.serverFilesSent.set(accountId, true);
        return "found";
      }
      if (Date.now() >= deadline) break;
      await new Promise((resolve) => setTimeout(resolve, SENT_COPY_POLL_MS));
    }

    if (justSent) this.serverFilesSent.set(accountId, false);
    return "absent";
  }

  private async markSent(entry: OutboxRow, handOver: HandOver | null): Promise<void> {
    await withSyncWriter(this.db, async (trx) => {
      await trx
        .updateTable("outbox")
        .set({
          status: "sent",
          error: null,
          error_class: null,
          ...(handOver && entry.sent_message_id === null
            ? { sent_message_id: handOver.sent_message_id, sent_msg_key: handOver.sent_msg_key }
            : {}),
        })
        .where("id", "=", entry.id)
        .execute();

      // Same transaction as the completion mark, so the two halves of an edit cannot
      // disagree: either this row is done and the message it supersedes is on its way
      // out, or neither happened and the entry is retried.
      await this.supersede(trx, entry);
    });
  }

  /**
   * What to tell the person when the server took the message and refused some of its
   * recipients: they are not going to get it, and the row alone says `sent`.
   */
  private refusedNotice(
    seal: AccountSeal,
    entry: OutboxRow,
    draft: Draft,
    refused: LibraryError[],
  ): Notice | null {
    if (refused.length === 0) return null;
    const to = refused.flatMap((err) => err.recipient ?? []);
    const text = refused.map((err) => failureOf(err).text).join("\n");
    try {
      return this.notice(seal, entry, { ...draft, to }, { text, errorClass: "server_refused" });
    } catch (err) {
      if (!(err instanceof LockedError)) throw err;
      log.error({ entryId: entry.id }, "Locked before refused recipients could be reported");
      return null;
    }
  }

  /** What a notification about this entry says, sealed. */
  private notice(seal: AccountSeal, entry: OutboxRow, draft: Draft, failure: Failure) {
    return {
      account_id: entry.account_id,
      outbox_id: entry.id,
      error: seal.sealText("sync_notification.error", failure.text),
      error_class: failure.errorClass,
      detail: seal.sealJson("sync_notification.detail", {
        attempted: entry.kind,
        attempts: entry.attempts + 1,
        subject: draft.subject ?? null,
        to: draft.to ?? null,
        message_id: seal.openText("message.message_id", entry.sent_message_id),
      }),
    };
  }

  private errorColumns(seal: AccountSeal, failure: Failure) {
    return {
      error: seal.sealText("outbox.error", failure.text),
      error_class: failure.errorClass,
    };
  }

  /**
   * Terminal state for a `send` whose SMTP delivery already succeeded but whose Sent
   * copy did not -- a folder that went missing, or an APPEND that never recovers before
   * retries run out. The mail already reached the recipient, so resending it would
   * duplicate it: the row is done, marked `sent` rather than `dead`, and the
   * notification says exactly what is missing rather than reading as a failed send.
   */
  private async markSentWithoutCopy(
    seal: AccountSeal,
    entry: OutboxRow,
    draft: Draft,
    failure: Failure,
  ): Promise<void> {
    const columns = this.errorColumns(seal, failure);
    const notice = this.notice(seal, entry, draft, failure);
    await withSyncWriter(this.db, async (trx) => {
      await trx
        .updateTable("outbox")
        .set({ status: "sent", ...columns })
        .where("id", "=", entry.id)
        .execute();
      await trx
        .insertInto("sync_notifications")
        .values({ ...notice, action: "sent_copy" })
        .execute();

      // The send genuinely reached the server, so anything this entry was meant to
      // replace is superseded either way.
      await this.supersede(trx, entry);
    });

    log.error(
      { entryId: entry.id, class: failure.errorClass },
      "Outbox entry sent over SMTP but its Sent-folder copy could not be saved",
    );
  }

  /**
   * Remove the message this entry replaces, now that its replacement exists on the server.
   *
   * The removal is enqueued rather than performed here: `sync_queue` already carries the
   * retry, the dead-lettering and the `sync_notifications` row a server refusal deserves,
   * and it is the same `delete` a consumer's own `expunged_at` write produces. The insert
   * is explicit because the enclosing transaction is a sync-engine write, so the trigger
   * that would otherwise enqueue it correctly skips -- writing it by hand is what keeps
   * the resulting event honest about who asked for the deletion.
   */
  private async supersede(trx: Kysely<Database>, entry: OutboxRow): Promise<void> {
    if (!entry.replaces_message_id) return;

    const superseded = await trx
      .selectFrom("messages")
      .innerJoin("folders", "folders.id", "messages.folder_id")
      .select([
        "messages.id",
        "messages.folder_id",
        "messages.imap_uid",
        "messages.expunged_at",
        "messages.is_draft",
        "folders.special_use",
      ])
      .where("messages.id", "=", entry.replaces_message_id)
      // Scoped to the entry's own account: `replaces_message_id` is consumer-written and
      // the foreign key alone does not stop it naming another account's message.
      .where("messages.account_id", "=", entry.account_id)
      .executeTakeFirst();

    if (!superseded || superseded.expunged_at) return;

    // The contract restricts this to a message the app could plausibly have composed as
    // a draft. Naming an ordinary message here -- the outbox insert carries no auth of
    // any kind -- has to be ignored rather than honoured, or it is a one-row DELETE of
    // any message in the account.
    if (!superseded.is_draft && superseded.special_use !== "drafts") {
      log.warn(
        { entryId: entry.id, supersededId: superseded.id },
        "replaces_message_id names a message that is not a draft, ignoring",
      );
      return;
    }

    await trx
      .updateTable("messages")
      .set({ expunged_at: new Date() })
      .where("id", "=", superseded.id)
      .execute();

    await trx
      .insertInto("sync_queue")
      .values({
        account_id: entry.account_id,
        message_id: superseded.id,
        action: "delete",
        payload: sql`jsonb_build_object('imap_uid', ${superseded.imap_uid}::text, 'folder_id', ${superseded.folder_id}::uuid)`,
      })
      .execute();

    log.info(
      { entryId: entry.id, supersededId: superseded.id },
      "Draft superseded, expunge enqueued",
    );
  }

  private async markFailed(seal: AccountSeal, entry: OutboxRow, failure: Failure): Promise<void> {
    if (!seal.available) return this.releaseClaims([entry.id]);
    const attempts = entry.attempts + 1;

    if (attempts >= entry.max_attempts) {
      const draft = seal.openJson<Draft>("outbox.draft", entry.draft) ?? {};
      // A `send` the SMTP server accepted cannot be retried into `dead`: the mail already
      // left, and dead-lettering it here reads as a failure it wasn't.
      if (entry.sent_at) await this.markSentWithoutCopy(seal, entry, draft, failure);
      else await this.markDead(seal, entry, draft, failure);
      return;
    }

    const delayMs = computeDelay(attempts, {
      maxRetries: entry.max_attempts,
      baseDelay: 1_000,
      maxDelay: 300_000,
      jitter: true,
    });
    const columns = this.errorColumns(seal, failure);

    await withSyncWriter(this.db, (trx) =>
      trx
        .updateTable("outbox")
        .set({
          status: "failed",
          attempts,
          ...columns,
          next_retry_at: new Date(Date.now() + delayMs),
        })
        .where("id", "=", entry.id)
        .execute(),
    );

    log.warn(
      { entryId: entry.id, attempts, class: failure.errorClass },
      "Outbox entry failed, will retry",
    );
  }

  /**
   * Given up on for good. The notification is written with it: a send that never left is the
   * failure a user most wants told about, and the outbox row alone only says so to whoever
   * thinks to look at it.
   */
  private async markDead(
    seal: AccountSeal,
    entry: OutboxRow,
    draft: Draft,
    failure: Failure,
  ): Promise<void> {
    const columns = this.errorColumns(seal, failure);
    const notice = this.notice(seal, entry, draft, failure);
    await withSyncWriter(this.db, async (trx) => {
      await trx
        .updateTable("outbox")
        .set({ status: "dead", attempts: entry.attempts + 1, ...columns })
        .where("id", "=", entry.id)
        .execute();
      await trx
        .insertInto("sync_notifications")
        .values({ ...notice, action: entry.kind })
        .execute();
    });

    log.error(
      { entryId: entry.id, kind: entry.kind, class: failure.errorClass },
      "Outbox entry dead-lettered",
    );
  }
}

function emptyToUndefined(addrs: string[] | null | undefined): string[] | undefined {
  return addrs && addrs.length > 0 ? addrs : undefined;
}
