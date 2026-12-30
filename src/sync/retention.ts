import type { Kysely } from "kysely";
import { sql } from "kysely";
import type { Database } from "../db/schema.js";
import { withSyncWriter } from "../db/writer.js";
import { SyncAbortedError, throwIfAborted } from "../util/abort.js";
import { createLogger } from "../util/logger.js";

const log = createLogger("retention");

/** Rows are deleted in bounded batches so a single purge stays interruptible mid-run. */
const BATCH_SIZE = 500;

export interface RetentionConfig {
  purgeExpungedAfterDays: number;
  purgeFoldersAfterDays: number;
  auditDays: number;
  notificationsDays: number;
  journalDays: number;
  clearOutboxAfterDays: number;
}

export interface PurgeResult {
  messagesDeleted: number;
  foldersDeleted: number;
  queueDeleted: number;
  auditDeleted: number;
  notificationsDeleted: number;
  journalDeleted: number;
  outboxCleared: number;
}

function daysAgo(days: number): Date {
  return new Date(Date.now() - days * 24 * 60 * 60 * 1_000);
}

/**
 * Deletes rows matching `selectIds` in batches of {@link BATCH_SIZE}, checking `signal`
 * between batches. Used for tables with no natural per-row cost bound (an account that
 * has accumulated years of expunged mail can have far more rows than fit comfortably in
 * one transaction) and for the two tables (`messages`, `folders`) whose triggers need the
 * `postimap.writer` GUC set so their `postimap_events` deletes report `origin: "sync"`.
 */
async function purgeBatched(
  db: Kysely<Database>,
  table: "messages" | "folders",
  selectIds: (conn: Kysely<Database>) => Promise<{ id: string }[]>,
  deleteByIds: (trx: Kysely<Database>, ids: string[]) => Promise<void>,
  signal?: AbortSignal,
): Promise<number> {
  let total = 0;
  while (true) {
    throwIfAborted(signal);
    const rows = await selectIds(db);
    if (rows.length === 0) break;

    const ids = rows.map((r) => r.id);
    await withSyncWriter(db, (trx) => deleteByIds(trx, ids));
    total += ids.length;

    log.debug({ table, batch: ids.length, total }, "Purge batch complete");
    if (rows.length < BATCH_SIZE) break;
  }
  return total;
}

/**
 * Hard-deletes expunged messages, long-tombstoned folders, and old operational log rows
 * (`sync_queue`, `sync_audit`) that have accumulated past their configured retention
 * window -- none of these are ever purged anywhere else, so without this job the mirror
 * grows forever. Interruptible between batches via `signal`, same contract as
 * `fetchAndStoreMessages` in message-sync.ts.
 */
export async function purgeExpired(
  db: Kysely<Database>,
  config: RetentionConfig,
  signal?: AbortSignal,
): Promise<PurgeResult> {
  const expungedCutoff = daysAgo(config.purgeExpungedAfterDays);
  const messagesDeleted = await purgeBatched(
    db,
    "messages",
    (conn) =>
      conn
        .selectFrom("messages")
        .select("id")
        .where("expunged_at", "is not", null)
        .where("expunged_at", "<", expungedCutoff)
        .limit(BATCH_SIZE)
        .execute(),
    (trx, ids) =>
      trx
        .deleteFrom("messages")
        .where("id", "in", ids)
        .execute()
        .then(() => undefined),
    signal,
  );

  throwIfAborted(signal);

  // Only folders absent from the server long enough that a flaky/partial LIST reappearing
  // them is no longer a plausible explanation -- folder-sync.ts un-tombstones a folder
  // that reappears at any point before this.
  const folderCutoff = daysAgo(config.purgeFoldersAfterDays);
  // Messages still attached to a folder about to be hard-deleted go with it via the FK
  // cascade, without passing through the messages purge above. Counting them here is what
  // keeps the returned total a count of rows actually destroyed rather than of rows this
  // function deleted by id.
  const cascaded = await db
    .selectFrom("messages")
    .innerJoin("folders", "folders.id", "messages.folder_id")
    .select((eb) => eb.fn.countAll<string>().as("n"))
    .where("folders.deleted_at", "is not", null)
    .where("folders.deleted_at", "<", folderCutoff)
    .executeTakeFirst();
  const cascadedMessages = Number(cascaded?.n ?? 0);

  const foldersDeleted = await purgeBatched(
    db,
    "folders",
    (conn) =>
      conn
        .selectFrom("folders")
        .select("id")
        .where("deleted_at", "is not", null)
        .where("deleted_at", "<", folderCutoff)
        .limit(BATCH_SIZE)
        .execute(),
    (trx, ids) =>
      trx
        .deleteFrom("folders")
        .where("id", "in", ids)
        .execute()
        .then(() => undefined),
    signal,
  );

  throwIfAborted(signal);

  // sync_queue/sync_audit are internal bookkeeping, not part of the consumer contract --
  // no postimap_events trigger reacts to their deletion, so a plain (non-writer) delete
  // is enough.
  const auditCutoff = daysAgo(config.auditDays);
  let queueDeleted = 0;
  while (true) {
    throwIfAborted(signal);
    const result = await db
      .deleteFrom("sync_queue")
      .where("id", "in", (eb) =>
        eb
          .selectFrom("sync_queue")
          .select("id")
          .where("status", "in", ["completed", "dead"])
          .where("processed_at", "<", auditCutoff)
          .limit(BATCH_SIZE),
      )
      .executeTakeFirst();
    const count = Number(result.numDeletedRows ?? 0);
    queueDeleted += count;
    if (count < BATCH_SIZE) break;
  }

  throwIfAborted(signal);

  let auditDeleted = 0;
  while (true) {
    throwIfAborted(signal);
    const result = await db
      .deleteFrom("sync_audit")
      .where("id", "in", (eb) =>
        eb
          .selectFrom("sync_audit")
          .select("id")
          .where("created_at", "<", auditCutoff)
          .limit(BATCH_SIZE),
      )
      .executeTakeFirst();
    const count = Number(result.numDeletedRows ?? 0);
    auditDeleted += count;
    if (count < BATCH_SIZE) break;
  }

  throwIfAborted(signal);

  // Keyed on acknowledged_at, never created_at. An unacknowledged notification is the only
  // record a consumer has that one of its writes never landed, so age alone must not be
  // able to destroy it -- however long it sits there. Growth stays bounded because a row is
  // written once per operation that reaches a terminal failure, not once per retry.
  const notificationCutoff = daysAgo(config.notificationsDays);
  let notificationsDeleted = 0;
  while (true) {
    throwIfAborted(signal);
    const result = await db
      .deleteFrom("sync_notifications")
      .where("id", "in", (eb) =>
        eb
          .selectFrom("sync_notifications")
          .select("id")
          .where("acknowledged_at", "is not", null)
          .where("acknowledged_at", "<", notificationCutoff)
          .limit(BATCH_SIZE),
      )
      .executeTakeFirst();
    const count = Number(result.numDeletedRows ?? 0);
    notificationsDeleted += count;
    if (count < BATCH_SIZE) break;
  }

  throwIfAborted(signal);

  const outboxCleared = await clearOutbox(db, daysAgo(config.clearOutboxAfterDays), signal);

  throwIfAborted(signal);

  // The function remembers, per account, how far it cleared, which is how a reader that
  // stopped before that point learns that it missed lines.
  const purged = await sql<{ removed: string }>`
    SELECT journal_purge(${daysAgo(config.journalDays)}) AS removed
  `.execute(db);
  const journalDeleted = Number(purged.rows[0].removed);

  const result: PurgeResult = {
    messagesDeleted: messagesDeleted + cascadedMessages,
    foldersDeleted,
    queueDeleted,
    auditDeleted,
    notificationsDeleted,
    journalDeleted,
    outboxCleared,
  };
  if (Object.values(result).some((n) => n > 0)) {
    log.info(result, "Retention purge complete");
  }
  return result;
}

/** Each of these can hold tens of megabytes of files. */
const CLEAR_BATCH_SIZE = 20;

/**
 * Empties outbox rows finished before `cutoff`: a sent mail is in the Sent folder, and what was
 * put back is in its folder. The row itself stays with its status, since a consumer asks it
 * whether something was sent long after that. One with a notification nobody acknowledged keeps
 * its content, however old: a mail that was not sent, or not filed, is in no other place.
 */
async function clearOutbox(
  db: Kysely<Database>,
  cutoff: Date,
  signal?: AbortSignal,
): Promise<number> {
  let total = 0;
  while (true) {
    throwIfAborted(signal);
    const count = await withSyncWriter(db, async (trx) => {
      const rows = await sql<{ id: string }>`
        SELECT o.id FROM outbox o
        WHERE o.cleared_at IS NULL AND o.status IN ('sent', 'dead') AND o.updated_at < ${cutoff}
          AND NOT EXISTS (
            SELECT 1 FROM sync_notifications n
            WHERE n.outbox_id = o.id
              AND (n.acknowledged_at IS NULL OR n.acknowledged_at >= ${cutoff})
          )
        ORDER BY o.updated_at
        LIMIT ${sql.lit(CLEAR_BATCH_SIZE)}
        FOR UPDATE OF o SKIP LOCKED
      `.execute(trx);
      const ids = rows.rows.map((row) => row.id);
      if (ids.length === 0) return 0;
      await trx.deleteFrom("outbox_attachments").where("outbox_id", "in", ids).execute();
      await trx
        .updateTable("outbox")
        .set({ draft: null, raw_source: null, cleared_at: new Date() })
        .where("id", "in", ids)
        .execute();
      return ids.length;
    });
    total += count;
    if (count < CLEAR_BATCH_SIZE) return total;
  }
}

/**
 * Runs {@link purgeExpired} on a fixed interval, once immediately on start(). A single
 * global job, not per-account -- retention windows apply mirror-wide.
 */
export class RetentionJob {
  private timer: ReturnType<typeof setInterval> | null = null;
  private running = false;
  private abortController = new AbortController();
  private currentRun: Promise<void> | null = null;

  constructor(
    private db: Kysely<Database>,
    private config: RetentionConfig,
    private intervalMs: number,
  ) {}

  start(): void {
    if (this.running) return;
    this.running = true;
    this.abortController = new AbortController();
    this.scheduleRun();
    this.timer = setInterval(() => this.scheduleRun(), this.intervalMs);
  }

  async stop(): Promise<void> {
    if (!this.running) return;
    this.running = false;

    if (this.timer) {
      clearInterval(this.timer);
      this.timer = null;
    }

    this.abortController.abort();
    if (this.currentRun) {
      await this.currentRun.catch(() => {});
    }
  }

  private scheduleRun(): void {
    if (!this.running || this.currentRun) return;

    this.currentRun = purgeExpired(this.db, this.config, this.abortController.signal)
      .then(() => undefined)
      .catch((err) => {
        if (err instanceof SyncAbortedError) return;
        log.error({ err }, "Retention purge failed");
      })
      .finally(() => {
        this.currentRun = null;
      });
  }
}
