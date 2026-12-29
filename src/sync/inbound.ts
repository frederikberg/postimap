import type { ExpungeEvent, FlagsEvent, MailboxObject, MailboxOpenOptions } from "imapflow";
import type { Kysely } from "kysely";
import { sql } from "kysely";
import type { Database } from "../db/schema.js";
import { withSyncWriter } from "../db/writer.js";
import type { ServerCapabilities, SyncTier } from "../imap/capabilities.js";
import {
  cacheCapabilities,
  markCondstoreUnreliable,
  selectSyncTier,
} from "../imap/capabilities.js";
import type { ImapClient } from "../imap/pool.js";
import { type AccountSeal, LockedError } from "../keys/account-seal.js";
import {
  expungeMessages,
  fetchAndStoreMessages,
  resetFolderMessages,
  updateFlags,
} from "../protocol/message-sync.js";
import { settleMovedUids } from "../protocol/moved-uid.js";
import { SyncAbortedError, throwIfAborted } from "../util/abort.js";
import { type Failure, failureOf, OperationError } from "../util/failure.js";
import { createLogger } from "../util/logger.js";
import {
  detectChanges,
  type FlagChange,
  type FolderPins,
  type FolderState,
  type QresyncSelectEvents,
} from "./change-detector.js";
import { getPendingOutboundUids, getQueuedFolderUids } from "./loop-guard.js";
import { invalidateFolderQueue } from "./queue-resolution.js";

const log = createLogger("inbound-sync");

/**
 * ImapFlow's public `MailboxOpenOptions` doesn't declare `changedSince`/`uidValidity` --
 * they're QRESYNC-only SELECT parameters read directly by the underlying SELECT command
 * (imapflow's commands/select.js), not part of its documented API surface.
 */
interface QresyncSelectOptions extends MailboxOpenOptions {
  changedSince?: string;
  uidValidity?: bigint;
}

export interface SyncResult {
  newMessages: number;
  updatedFlags: number;
  deletedMessages: number;
  errors: Failure[];
  /**
   * True when the failure in `errors` came from a dead IMAP connection rather than
   * something scoped to this folder. Every remaining folder in the caller's cycle would
   * fail identically, so a multi-folder loop should abort on this instead of continuing.
   */
  connectionLost: boolean;
}

const EMPTY_RESULT: SyncResult = {
  newMessages: 0,
  updatedFlags: 0,
  deletedMessages: 0,
  errors: [],
  connectionLost: false,
};

/**
 * Orchestrates inbound sync (IMAP -> PG) for a single account.
 * Wires together change detection, message fetching, flag updates,
 * and folder state management.
 */
export class InboundSync {
  constructor(
    private client: ImapClient,
    private db: Kysely<Database>,
    private seal: AccountSeal,
    private capabilities: ServerCapabilities,
    /** Above this size a message is stored as envelope+flags only; see message-sync.ts. */
    private maxMessageBytes?: number,
    /** How long the full-diff tier may skip a cycle whose mailbox counters have not moved. */
    private fullTierMaxSkipMs = 0,
  ) {}

  private get accountId(): string {
    return this.seal.accountId;
  }

  /**
   * Incremental sync for a single folder.
   * Uses three-tier change detection to identify what changed since last sync.
   */
  async syncFolder(
    folderId: string,
    folderImapName: string,
    signal?: AbortSignal,
  ): Promise<SyncResult> {
    const result: SyncResult = { ...EMPTY_RESULT, errors: [] };

    try {
      throwIfAborted(signal);

      await this.resolveStrandedMoves(folderId, folderImapName);

      // 1. Get folder state from PG
      const pins = await this.getFolderPins(folderId);

      // A copy that was cut short is finished as what it is. The incremental path would take
      // what is missing for mail that has just arrived.
      if (!pins.copied || (await this.isReplaying(folderId))) {
        return this.fullSync(folderId, folderImapName, !pins.copied, signal);
      }

      // 2. Get pending outbound UIDs (loop guard)
      const pendingUids = await getPendingOutboundUids(this.db, this.accountId, folderId);

      const tier = selectSyncTier(this.capabilities);

      // 3. Select folder on IMAP via mailbox lock
      const lock = await this.client.getMailboxLock(folderImapName);
      // A lock handle only checks whether *a* lock is held, not whether it is *this* one --
      // releasing it twice (once here on an early-return path, once in the enclosing
      // finally) can release a lock a nested fullSync() call just acquired for itself.
      // Guard with a flag so release only ever happens once.
      let lockReleased = false;
      const releaseLock = (): void => {
        if (!lockReleased) {
          lockReleased = true;
          lock.release();
        }
      };

      try {
        let mailbox = this.client.client.mailbox;
        if (!mailbox) {
          result.errors.push({ text: "Failed to open mailbox", errorClass: "server_refused" });
          return result;
        }

        // 3b. Real QRESYNC: force a second, parameterized SELECT so the server actually
        // sends VANISHED and changed-FETCH responses inline. getMailboxLock() above may
        // have taken its own fast path (folder already selected, no reselect at all) or a
        // plain reselect (no QRESYNC params) -- either way this is the SELECT that
        // matters for this tier, and it only runs once we have prior UIDVALIDITY and
        // HIGHESTMODSEQ to pin it to.
        let qresyncEvents: QresyncSelectEvents | undefined;
        if (tier === "qresync" && pins.uidvalidity !== null && pins.highestmodseq !== null) {
          const reselected = await this.reselectForQresync(folderImapName, pins);
          mailbox = reselected.mailbox;
          qresyncEvents = reselected.events;
        }

        // 4. Check UIDVALIDITY. The server renumbered UIDs -- an existing row's imap_uid
        // no longer identifies the same message, so the folder's messages are wiped
        // before refetching rather than upserted onto (and silently corrupting) old rows.
        if (pins.uidvalidity !== null && mailbox.uidValidity !== pins.uidvalidity) {
          // fullSync() makes the same comparison and starts the folder over.
          releaseLock();
          return this.fullSync(folderId, folderImapName, false, signal);
        }

        // 5. Load only the mirrored state this tier will actually consult, then detect
        // changes (three-tier)
        const folderState = await this.loadFolderState(pins, tier, qresyncEvents);
        const changes = await detectChanges(
          this.client.client,
          folderState,
          tier,
          pendingUids,
          qresyncEvents,
          this.fullTierMaxSkipMs,
        );

        if (changes.uidValidityChanged) {
          releaseLock();
          return this.fullSync(folderId, folderImapName, false, signal);
        }

        // A server that advertises and enables CONDSTORE but doesn't actually honor
        // CHANGEDSINCE (see ChangeSet.changedSinceUnsupported) can't be trusted for
        // anything this cycle detected via it -- downgrade the account off
        // CONDSTORE/QRESYNC for good and redo this folder under the full-diff tier, which
        // compares real flag content instead of trusting the server's filtering.
        if (changes.changedSinceUnsupported) {
          await this.downgradeOffCondstore(folderId);
          releaseLock();
          return this.syncFolder(folderId, folderImapName, signal);
        }

        // 6. Fetch new messages (batched)
        if (changes.newUids.length > 0) {
          result.newMessages = await fetchAndStoreMessages(
            this.client.client,
            this.db,
            this.seal,
            folderId,
            changes.newUids,
            { signal, maxMessageBytes: this.maxMessageBytes },
          );
        }

        // 7. Update changed flags
        if (changes.flagChanged.length > 0) {
          result.updatedFlags = await updateFlags(
            this.db,
            this.seal,
            folderId,
            changes.flagChanged,
            { yieldToQueued: true },
          );
        }

        // 8. Mark removed messages as expunged
        if (changes.deletedUids.length > 0) {
          await expungeMessages(this.db, folderId, changes.deletedUids);
          result.deletedMessages = changes.deletedUids.length;
        }

        // 9. Update folder state. Deliberately skipped when the cycle was skipped: it is
        // last_synced_at ageing that eventually forces the full diff to run anyway.
        //
        // highestModseq prefers the tier's own tracked value (see ChangeSet.newHighestModseq)
        // over the mailbox object's cached one: getMailboxLock() above can take its fast
        // path and skip the SELECT that would otherwise refresh it, leaving `mailbox`
        // stale for exactly the tiers that drive their own CHANGEDSINCE fetch rather than
        // a fresh, parameterized reselect. The full-diff tier never persists one at all --
        // it never reads it back, and a server whose CONDSTORE is enabled-but-unreliable
        // (downgradeOffCondstore above) still reports a mailbox-level HIGHESTMODSEQ on
        // SELECT, which would otherwise keep looking like a live baseline forever.
        if (!changes.skipped) {
          const highestModseq =
            tier === "full" ? null : (changes.newHighestModseq ?? mailbox.highestModseq ?? null);
          await this.updateFolderState(folderId, mailbox, highestModseq);
        }
      } finally {
        releaseLock();
      }

      log.info(
        {
          folderId,
          newMessages: result.newMessages,
          updatedFlags: result.updatedFlags,
          deletedMessages: result.deletedMessages,
        },
        "Folder sync complete",
      );
    } catch (err) {
      if (err instanceof SyncAbortedError || err instanceof LockedError) {
        // Shutdown in progress or the account's keys are gone, not a sync failure --
        // propagate so the caller's folder loop stops instead of moving on to the next
        // folder.
        throw err;
      }

      const failure = failureOf(err);
      // A connection-level error will fail identically for every remaining folder in
      // this cycle; the caller checks this flag to abort rather than keep looping.
      const connectionLost = !this.client.isConnected();
      result.errors.push(failure);
      result.connectionLost = connectionLost;
      log.error({ err, folderId, connectionLost }, "Folder sync failed");

      if (connectionLost) {
        return result;
      }

      // Update folder error state (folder-scoped only -- a dead connection isn't this
      // folder's problem, and every other folder would race to write the same message).
      await this.db
        .updateTable("folders")
        .set({
          sync_error: this.seal.sealText("folder.sync_error", failure.text),
          sync_error_class: failure.errorClass,
        })
        .where("id", "=", folderId)
        .execute()
        .catch((dbErr) => {
          log.error({ err: dbErr }, "Failed to update folder sync_error");
        });
    }

    return result;
  }

  /**
   * Full resync: fetch ALL messages for a folder.
   * Used on first sync (backfill=true) or when UIDVALIDITY changes (backfill=false --
   * the folder already had its initial sync, this is a resync, not backfill).
   *
   * When backfill=true, per-message postimap_events are suppressed for the duration and
   * a single folder sync_complete event fires once the folder is fully synced.
   */
  async fullSync(
    folderId: string,
    folderImapName: string,
    backfill = false,
    signal?: AbortSignal,
  ): Promise<SyncResult> {
    const result: SyncResult = { ...EMPTY_RESULT, errors: [] };

    try {
      throwIfAborted(signal);

      await this.resolveStrandedMoves(folderId, folderImapName);

      const lock = await this.client.getMailboxLock(folderImapName);

      try {
        const mailbox = this.client.client.mailbox;
        if (!mailbox) {
          result.errors.push({ text: "Failed to open mailbox", errorClass: "server_refused" });
          return result;
        }

        const { replaying, highestModseq } = await this.startOverIfRenumbered(folderId, mailbox);

        // Search all UIDs
        const allUids = await this.client.client.search({ all: true }, { uid: true });
        if (allUids === undefined) {
          throw new OperationError("UID SEARCH ran with no mailbox selected", "internal");
        }

        // The denominator, written before a single body is fetched. `total_count` is the
        // numerator and already advances per message; together with initial_sync_done
        // they also say which folder is in flight right now, which nothing else does --
        // per-message events are suppressed for the whole backfill.
        if (backfill) {
          await this.setBackfillTotal(folderId, allUids === false ? 0 : allUids.length);
        }

        if (allUids === false || allUids.length === 0) {
          log.info({ folderId }, "Folder is empty");
          await this.updateFolderState(folderId, mailbox, highestModseq);
        } else {
          // Diff first, in both directions. What the server has and PG lacks is fetched;
          // what PG has and the server lacks is expunged. Fetching only the difference is
          // what makes this affordable to run on every account start -- an already-mirrored
          // folder costs one SEARCH and no bodies at all, where re-fetching everything cost
          // as much as the folder is big, every deploy, every crash, every folder.
          //
          // It is also the only thing that would ever notice a *hole*: a UID missing from
          // the middle of a folder, which the incremental path cannot see because it only
          // looks forward from the last known UIDNEXT. A failed store leaves no row at all
          // (fetchAndStoreMessages logs and moves on), so a missing row is exactly what
          // this diff finds.
          const existingUids = await this.getKnownUids(folderId);
          const missingUids = allUids.filter((uid) => !existingUids.has(uid));

          // If cancelled partway through, fetchAndStoreMessages throws SyncAbortedError --
          // everything below (expunge diff, folder state, initial_sync_done) is then
          // correctly skipped: the folder is left exactly as "not fully synced yet", which
          // is what it is, and the next sync picks up where this one left off rather than
          // being told the folder is caught up.
          if (missingUids.length > 0) {
            result.newMessages = await fetchAndStoreMessages(
              this.client.client,
              this.db,
              this.seal,
              folderId,
              missingUids,
              { backfill, replaying, signal, maxMessageBytes: this.maxMessageBytes },
            );
          }

          // Mark any messages in PG that are not on the server as expunged
          const remoteUidSet = new Set(allUids);
          const toExpunge = [...existingUids].filter((uid) => !remoteUidSet.has(uid));
          if (toExpunge.length > 0) {
            await expungeMessages(this.db, folderId, toExpunge);
            result.deletedMessages = toExpunge.length;
          }

          // Update folder state
          await this.updateFolderState(folderId, mailbox, highestModseq);
        }
        if (replaying) {
          await this.db.deleteFrom("folder_replays").where("folder_id", "=", folderId).execute();
        }
      } finally {
        lock.release();
      }

      if (backfill) {
        await withSyncWriter(this.db, (trx) =>
          trx
            .updateTable("folders")
            .set({ initial_sync_done: true })
            .where("id", "=", folderId)
            .execute(),
        );
      }

      log.info(
        {
          folderId,
          newMessages: result.newMessages,
          deletedMessages: result.deletedMessages,
        },
        "Full sync complete",
      );
    } catch (err) {
      if (err instanceof SyncAbortedError || err instanceof LockedError) {
        log.info({ folderId }, "Full sync cut short");
        throw err;
      }

      const failure = failureOf(err);
      const connectionLost = !this.client.isConnected();
      result.errors.push(failure);
      result.connectionLost = connectionLost;
      log.error({ err, folderId, connectionLost }, "Full sync failed");
    }

    return result;
  }

  /**
   * Compare the folder's numbering with the one its rows were mirrored under and, if the
   * server has renumbered it, remove the rows before anything is compared by UID. Every
   * start and every resumption after a lock comes through here, since a folder can be
   * renumbered while nobody watches.
   *
   * Returns whether the folder is being mirrored again (now, or since an earlier run that did
   * not get to the end) and the change counter its rows are known to be up to. A full sync
   * compares which messages there are and not their marks, so it leaves the counter where it
   * was: the next incremental cycle then reports every mark changed since, also while nobody
   * was looking.
   */
  private async startOverIfRenumbered(
    folderId: string,
    mailbox: MailboxObject,
  ): Promise<{ replaying: boolean; highestModseq: bigint | null }> {
    const { uidvalidity, highestmodseq } = await this.getFolderPins(folderId);
    const uidValidity = mailbox.uidValidity;
    const current = mailbox.highestModseq ?? null;
    if (uidvalidity !== null && uidvalidity !== uidValidity) {
      log.warn({ folderId }, "UIDVALIDITY changed, mirroring the folder again");
      // Before the rows go: a queued operation is a UID captured under the old numbering,
      // and applying one after a renumbering can act on a different message entirely.
      // Dead-lettering them tells the consumer its write never landed rather than letting
      // it hit the wrong mail.
      await invalidateFolderQueue(this.db, this.seal, folderId);
      await resetFolderMessages(this.db, folderId, uidValidity, current);
      return { replaying: true, highestModseq: current };
    }
    if (uidvalidity === null) {
      // Recorded before the first row, not after the last one: a first copy that is cut
      // short and resumed much later has to notice a renumbering too.
      await this.db
        .updateTable("folders")
        .set({
          uidvalidity: String(uidValidity),
          highestmodseq: current === null ? null : String(current),
        })
        .where("id", "=", folderId)
        .execute();
    }
    return { replaying: await this.isReplaying(folderId), highestModseq: highestmodseq ?? current };
  }

  private async isReplaying(folderId: string): Promise<boolean> {
    const pending = await this.db
      .selectFrom("folder_replays")
      .select("folder_id")
      .where("folder_id", "=", folderId)
      .limit(1)
      .executeTakeFirst();
    return pending !== undefined;
  }

  /** The `folders` row's own sync bookkeeping. One row, no message-table read. */
  private async getFolderPins(folderId: string): Promise<FolderPins & { copied: boolean }> {
    const folder = await this.db
      .selectFrom("folders")
      .select([
        "id",
        "uidvalidity",
        "highestmodseq",
        "uidnext",
        "last_synced_at",
        "initial_sync_done",
      ])
      .where("id", "=", folderId)
      .executeTakeFirstOrThrow();

    return {
      folderId,
      uidvalidity: folder.uidvalidity ? BigInt(folder.uidvalidity) : null,
      highestmodseq: folder.highestmodseq ? BigInt(folder.highestmodseq) : null,
      uidnext: folder.uidnext ? BigInt(folder.uidnext) : null,
      lastSyncedAt: folder.last_synced_at,
      copied: folder.initial_sync_done,
    };
  }

  /**
   * Read as much of the mirrored folder as the chosen tier will actually consult.
   *
   * The three tiers ask very different questions. The full diff has to compare every UID
   * and every flag set, because the server tells it nothing. QRESYNC driven by the SELECT's
   * own VANISHED/FETCH responses already knows exactly which UIDs are in play, so it needs
   * membership for those and nothing else -- and asking for those by name keeps the read
   * proportional to what changed rather than to how big the folder is, which is the whole
   * claim the tier is there to make.
   */
  private async loadFolderState(
    pins: FolderPins,
    tier: SyncTier,
    qresyncEvents?: QresyncSelectEvents,
  ): Promise<FolderState> {
    // The full diff is the only tier that compares flag sets -- and the legacy QRESYNC
    // path falls back to it when its CHANGEDSINCE fetch throws, so that one needs them
    // too. Everywhere else the server has already said what changed.
    const needsFlags = tier === "full" || (tier === "qresync" && !qresyncEvents);

    let query = this.db
      .selectFrom("messages")
      .select(
        needsFlags
          ? ([
              "imap_uid",
              "is_seen",
              "is_flagged",
              "is_answered",
              "is_draft",
              "is_deleted",
              "keywords",
            ] as const)
          : (["imap_uid"] as const),
      )
      .where("folder_id", "=", pins.folderId)
      .where("expunged_at", "is", null)
      // A pending optimistic move has no imap_uid yet -- it isn't authoritative IMAP
      // state until PostIMAP completes the move and writes the real UID back.
      .where("imap_uid", "is not", null);

    if (qresyncEvents) {
      const candidates = [
        ...qresyncEvents.vanishedUids,
        ...qresyncEvents.flagUpdates.map((u) => u.uid),
      ].map(String);
      // The UID-range fetch further on looks at everything from the recorded UIDNEXT
      // upward, so those rows have to be here too. Normally there are none: PG holding a
      // UID at or above the stored UIDNEXT means a sync fetched messages and died before
      // recording the new value.
      query = query.where((eb) => {
        const clauses = candidates.length > 0 ? [eb("imap_uid", "in", candidates)] : [];
        if (pins.uidnext !== null) clauses.push(eb("imap_uid", ">=", String(pins.uidnext)));
        return clauses.length > 0 ? eb.or(clauses) : eb.val(false);
      });
    }

    const messages = await query.execute();

    const knownUids = new Set<number>();
    const knownFlags = new Map<number, Set<string>>();

    for (const msg of messages) {
      const uid = Number(msg.imap_uid);
      knownUids.add(uid);
      if (!("is_seen" in msg)) continue;

      const flags = new Set<string>();
      if (msg.is_seen) flags.add("\\Seen");
      if (msg.is_flagged) flags.add("\\Flagged");
      if (msg.is_answered) flags.add("\\Answered");
      if (msg.is_draft) flags.add("\\Draft");
      if (msg.is_deleted) flags.add("\\Deleted");
      for (const kw of this.seal.openJson<string[]>("message.keywords", msg.keywords) ?? []) {
        flags.add(kw);
      }
      knownFlags.set(uid, flags);
    }

    // A UID this folder's own rows no longer mention -- an app-expunged message whose
    // delete is still queued, or the source of an optimistic move still pending -- is
    // still on the server under that UID for as long as the queue entry sits unresolved.
    // Missing it here reads as new to every tier's diff: a resurrected expunge, or a
    // duplicate insert of a message that already moved on in PG.
    const queued = await getQueuedFolderUids(this.db, this.accountId, pins.folderId);
    for (const uid of queued) knownUids.add(uid);

    return { ...pins, knownUids, knownFlags };
  }

  /**
   * Forces a genuine QRESYNC-parameterized SELECT of an already-locked folder, collecting
   * the VANISHED and changed-FETCH responses the server sends inline as a result.
   *
   * getMailboxLock() has its own fast path that skips SELECT entirely when the folder is
   * already open on this connection (e.g. cycling back to a folder visited last cycle),
   * so it cannot be relied on to request QRESYNC's delta -- this issues a second, explicit
   * SELECT while still holding the lock, which always runs for real.
   *
   * ImapFlow's public MailboxOpenOptions type doesn't declare `changedSince`/`uidValidity`,
   * but the underlying SELECT command reads them directly (imapflow's commands/select.js)
   * -- this is what actually requests the server's QRESYNC delta instead of a plain SELECT.
   */
  private async reselectForQresync(
    folderImapName: string,
    pins: FolderPins,
  ): Promise<{ mailbox: MailboxObject; events: QresyncSelectEvents }> {
    const client = this.client.client;
    const vanishedUids: number[] = [];
    const flagUpdates: FlagChange[] = [];

    const onExpunge = (evt: ExpungeEvent): void => {
      if (evt.vanished && evt.uid !== undefined) vanishedUids.push(evt.uid);
    };
    const onFlags = (evt: FlagsEvent): void => {
      if (evt.uid !== undefined) {
        flagUpdates.push({ uid: evt.uid, flags: evt.flags, modseq: evt.modseq });
      }
    };

    client.on("expunge", onExpunge);
    client.on("flags", onFlags);

    let mailbox: MailboxObject;
    try {
      const options: QresyncSelectOptions = {
        changedSince: pins.highestmodseq?.toString(),
        uidValidity: pins.uidvalidity ?? undefined,
      };
      mailbox = await client.mailboxOpen(folderImapName, options);
    } finally {
      client.off("expunge", onExpunge);
      client.off("flags", onFlags);
    }

    return { mailbox, events: { vanishedUids, flagUpdates } };
  }

  /**
   * Settle rows a move left in this folder without a UID and nothing queued to give them one
   * -- the move's write-back failed for good, or the entry was dead-lettered. Such a row is
   * invisible to every diff, which only reads rows that have a UID, so it would stay forever.
   *
   * Each is looked up by Message-ID in the folder. A UID no row holds is adopted, so the next
   * diff does not fetch the message a second time; a UID a row already holds means the folder
   * mirrors the message twice, and the placeholder is folded into the existing row. A message
   * the folder does not hold is left alone: nothing here proves it is gone.
   */
  private async resolveStrandedMoves(folderId: string, folderImapName: string): Promise<void> {
    const stranded = await sql<{ id: string; message_id: Buffer }>`
      SELECT m.id, m.message_id FROM messages m
      WHERE m.folder_id = ${folderId}
        AND m.imap_uid IS NULL
        AND m.expunged_at IS NULL
        AND m.message_id IS NOT NULL
        AND NOT EXISTS (
          SELECT 1 FROM sync_queue sq
          WHERE sq.message_id = m.id AND sq.status IN ('pending', 'processing', 'failed')
        )
    `.execute(this.db);
    if (stranded.rows.length === 0) return;

    const held = new Set(
      (
        await this.db
          .selectFrom("messages")
          .select("imap_uid")
          .where("folder_id", "=", folderId)
          .where("imap_uid", "is not", null)
          .execute()
      ).map((r) => Number(r.imap_uid)),
    );

    const settled: { messageId: string; uid: number }[] = [];
    const lock = await this.client.getMailboxLock(folderImapName);
    try {
      for (const row of stranded.rows) {
        const uids = await this.client.client.search(
          { header: { "message-id": this.seal.openText("message.message_id", row.message_id) } },
          { uid: true },
        );
        if (!uids || uids.length === 0) continue;
        const free = uids.filter((u) => !held.has(u));
        const uid = free.length > 0 ? Math.max(...free) : Math.max(...uids);
        held.add(uid);
        settled.push({ messageId: row.id, uid });
      }
    } finally {
      lock.release();
    }

    const folded = await settleMovedUids(this.db, settled);
    log.info(
      { folderId, adopted: settled.length - folded.length, folded: folded.length },
      "Resolved moved messages left without a UID",
    );
  }

  /**
   * Get set of known UIDs for a folder (live messages with a confirmed IMAP UID), plus
   * any UID this folder should still be treated as holding because an outbound delete or
   * move for it is still queued -- see getQueuedFolderUids.
   */
  private async getKnownUids(folderId: string): Promise<Set<number>> {
    const rows = await this.db
      .selectFrom("messages")
      .select("imap_uid")
      .where("folder_id", "=", folderId)
      .where("expunged_at", "is", null)
      .where("imap_uid", "is not", null)
      .execute();

    const known = new Set(rows.map((r) => Number(r.imap_uid)));
    const queued = await getQueuedFolderUids(this.db, this.accountId, folderId);
    for (const uid of queued) known.add(uid);
    return known;
  }

  /** Update folder metadata after sync */
  /**
   * Records how many messages the folder holds at the start of its backfill. Written
   * through the sync writer so the resulting folder event reports origin 'sync' -- this
   * is PostIMAP's own bookkeeping, not something a consumer asked for.
   */
  private async setBackfillTotal(folderId: string, total: number): Promise<void> {
    await withSyncWriter(this.db, (trx) =>
      trx
        .updateTable("folders")
        .set({ backfill_total: total })
        .where("id", "=", folderId)
        .execute(),
    );
  }

  /**
   * Downgrades this account off CONDSTORE/QRESYNC for good, in reaction to
   * ChangeSet.changedSinceUnsupported. Mutates `this.capabilities` in place -- the same
   * object reference the caller (AccountSync) holds and reuses to construct every later
   * InboundSync this process makes for this account, periodic and IDLE-triggered alike, so
   * the very next `selectSyncTier()` call anywhere picks "full" without needing to be told
   * again. Persisted via `cacheCapabilities` so a restart doesn't have to rediscover it
   * from a single bad cycle; `AccountSync.runStart()` re-applies it onto every freshly
   * `detectCapabilities()`-derived object, since the server's advertised CAPABILITY list
   * will keep claiming CONDSTORE support regardless.
   *
   * Guarded on `condstoreUnreliable` already being set so this only ever logs and writes
   * once per account -- not a redundant safety check, since once set, `selectSyncTier`
   * never selects "condstore"/"qresync" again for this account, so `changedSinceUnsupported`
   * can only ever be produced here a single time in the first place.
   */
  private async downgradeOffCondstore(folderId: string): Promise<void> {
    if (this.capabilities.condstoreUnreliable) return;

    log.warn(
      { accountId: this.accountId, folderId },
      "CONDSTORE/QRESYNC enabled but CHANGEDSINCE is not actually filtering (no MODSEQ on any response) -- downgrading this account to the full-diff tier",
    );
    markCondstoreUnreliable(this.capabilities);
    await cacheCapabilities(this.db, this.seal, this.capabilities);
  }

  /**
   * `highestModseq` is taken as an explicit parameter rather than read off `mailbox` here --
   * see the call site in `syncFolder()` for why the two can legitimately differ.
   */
  private async updateFolderState(
    folderId: string,
    mailbox: import("imapflow").MailboxObject,
    highestModseq: bigint | null,
  ): Promise<void> {
    await this.db
      .updateTable("folders")
      .set({
        uidvalidity: String(mailbox.uidValidity),
        uidnext: String(mailbox.uidNext),
        highestmodseq: highestModseq !== null ? String(highestModseq) : null,
        last_synced_at: new Date(),
        sync_error: null,
        sync_error_class: null,
      })
      .where("id", "=", folderId)
      .execute();
  }
}
