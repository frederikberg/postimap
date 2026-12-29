import type { Kysely } from "kysely";
import type { Database } from "../db/schema.js";
import { withSyncWriter } from "../db/writer.js";
import {
  cacheCapabilities,
  detectCapabilities,
  getCachedCapabilities,
  markCondstoreUnreliable,
  type ServerCapabilities,
  selectSyncTier,
} from "../imap/capabilities.js";
import { ImapClient } from "../imap/pool.js";
import { type AccountSeal, LockedError } from "../keys/account-seal.js";
import type { KeyVault } from "../keys/vault.js";
import { discoverFolders, type FolderInfo, syncFoldersToPg } from "../protocol/folder-sync.js";
import { SyncAbortedError, throwIfAborted } from "../util/abort.js";
import { type Failure, failureOf, OperationError } from "../util/failure.js";
import { createLogger } from "../util/logger.js";
import { computeDelay } from "../util/retry.js";
import { IdleWatcher, type IdleWatcherConfig } from "./idle-watcher.js";
import { InboundSync } from "./inbound.js";
import type { OutboundProcessor } from "./outbound.js";
import type { OutboxProcessor } from "./outbox.js";
import { updateSyncState } from "./sync-state.js";

const log = createLogger("account-sync");

export type AccountState = "created" | "syncing" | "active" | "error" | "locked" | "disabled";

const MAX_BACKOFF_MS = 300_000;
const BASE_BACKOFF_MS = 2_000;
/** How long an aborted run may take to return before its connection is closed. */
const RUN_END_MS = 5_000;

/** One server's part of `accounts.connection`. */
export interface ServerLogin {
  host: string;
  port: number;
  user: string;
  password: string;
}

/** What `accounts.connection` holds. */
export interface AccountConnection {
  imap: ServerLogin;
  smtp: ServerLogin | null;
}

export class AccountSync {
  private state: AccountState = "created";
  private imapClient: ImapClient | null = null;
  private capabilities: ServerCapabilities | null = null;
  private idleWatcher: IdleWatcher | null = null;
  private periodicTimer: ReturnType<typeof setInterval> | null = null;
  private retryTimer: ReturnType<typeof setTimeout> | null = null;
  private retryAttempt = 0;
  private stopped = false;
  private syncing = false;
  /** Locked, and already waiting for the keys. */
  private waiting = false;
  private readonly seal: AccountSeal;
  /**
   * Cancels an in-flight start() or periodicSync() so stop() and lock() can return promptly
   * instead of waiting out a full-folder sync that can run tens of seconds. Aborted only by
   * them; lock() puts a fresh one in its place for the run that follows the unlock.
   */
  private abortController = new AbortController();
  /**
   * The currently in-flight start() or periodicSync() call, if any. stop() awaits this
   * after aborting so the IMAP connection is only torn down once the aborted run has
   * actually observed the signal and returned -- disconnecting underneath a still-running
   * fetch loop would race the socket close against whatever command is in flight.
   */
  private currentRun: Promise<void> | null = null;

  constructor(
    private accountId: string,
    private db: Kysely<Database>,
    private config: {
      SYNC_INTERVAL_SECONDS: number;
      IDLE_RESTART_SECONDS: number;
      IMAP_TLS_REJECT_UNAUTHORIZED: boolean;
      /**
       * Folder names watched via IDLE. Each one opens its own dedicated IMAP connection
       * (a protocol limitation -- IDLE occupies the whole connection), so this is what
       * keeps a many-folder account from opening one connection per folder against a
       * server that caps concurrent connections per account.
       */
      IDLE_FOLDERS: string[];
      /** Above this size a message is stored as envelope+flags only; see message-sync.ts. */
      MAX_MESSAGE_BYTES?: number;
      FULL_TIER_MAX_SKIP_SECONDS: number;
    },
    private vault: KeyVault,
    private outboundProcessor: OutboundProcessor,
    private outboxProcessor: OutboxProcessor,
  ) {
    this.seal = vault.seal(accountId);
    vault.onLoss(accountId, () => {
      this.lock().catch((err) => log.error({ err, accountId }, "Pausing a locked account failed"));
    });
  }

  async start(): Promise<void> {
    if (this.stopped) return;

    const run = this.runStart();
    this.currentRun = run;
    try {
      await run;
    } finally {
      if (this.currentRun === run) this.currentRun = null;
    }
  }

  private async runStart(): Promise<void> {
    const signal = this.abortController.signal;

    try {
      const account = await this.db
        .selectFrom("accounts")
        .select(["is_active", "connection"])
        .where("id", "=", this.accountId)
        .executeTakeFirst();
      if (!account?.is_active) {
        await this.transitionState("disabled");
        return;
      }

      // First of all: without keys there is nothing to connect with and nothing to write.
      await this.vault.acquire(this.accountId);
      throwIfAborted(signal);
      await this.transitionState("syncing");

      const { imap } = this.seal.openJson<AccountConnection>(
        "account.connection",
        account.connection,
      );
      this.imapClient = new ImapClient({
        ...imap,
        tls: { rejectUnauthorized: this.config.IMAP_TLS_REJECT_UNAUTHORIZED },
      });

      await this.imapClient.connect();
      throwIfAborted(signal);

      // Detect and cache capabilities. A previously-discovered condstoreUnreliable finding
      // (see InboundSync.downgradeOffCondstore) has to be re-applied onto this fresh
      // detection every start -- the server's advertised CAPABILITY list will keep
      // claiming CONDSTORE support regardless of what an earlier run learned the hard way.
      this.capabilities = detectCapabilities(this.imapClient.client);
      const cachedCapabilities = await getCachedCapabilities(this.db, this.seal);
      if (cachedCapabilities?.condstoreUnreliable) {
        markCondstoreUnreliable(this.capabilities);
      }
      await cacheCapabilities(this.db, this.seal, this.capabilities);

      // Discover and sync folders
      const remoteFolders = await this.discoverAndSyncFolders();
      throwIfAborted(signal);

      // Both processors need only the connection, its capabilities and the folder rows just
      // reconciled, so a queued write or send is not held back behind a first backfill that
      // can run for hours.
      await this.outboundProcessor.subscribeAccount(this.accountId);
      await this.outboxProcessor.subscribeAccount(this.accountId);

      // Full sync all folders. Each folder is checked against the abort signal both
      // here and inside fullSync itself, so a shutdown mid-folder or between folders
      // stops promptly instead of running the whole backlog to completion.
      const inbound = new InboundSync(
        this.imapClient,
        this.db,
        this.seal,
        this.capabilities,
        this.config.MAX_MESSAGE_BYTES,
        this.config.FULL_TIER_MAX_SKIP_SECONDS * 1_000,
      );

      const folders = await this.getDbFolders();
      const tier = selectSyncTier(this.capabilities);
      let totalMessages = 0;
      let totalErrors = 0;
      let foldersSynced = 0;

      for (const folder of folders) {
        throwIfAborted(signal);
        // Only a folder that has never completed its first sync gets backfill mode.
        // Running every folder through it unconditionally on every start suppresses
        // per-message insert events for mail already mirrored -- backfill is what
        // silences those events, and initial_sync_done is already true so no
        // sync_complete fires either, so a restart would mirror whatever arrived while
        // PostIMAP was down with no event of any kind reaching the consumer.
        const result = await inbound.fullSync(
          folder.id,
          folder.imap_name,
          !folder.initial_sync_done,
          signal,
        );
        totalMessages += result.newMessages;
        totalErrors += result.errors.length;
        foldersSynced++;
        if (result.connectionLost) {
          throw new OperationError(
            `IMAP connection lost during initial sync of folder ${folder.imap_name}`,
            "host_unreachable",
          );
        }
        // Per folder, not once at the end. An initial backfill can run for hours, and
        // sync_state is the SQL-native way an operator watches it -- updated only after the
        // whole loop, it shows nothing moving at all for the entire run.
        await updateSyncState(this.db, this.seal, {
          syncTier: tier,
          foldersSynced,
          foldersTotal: folders.length,
          messagesSynced: BigInt(totalMessages),
          errorCount: totalErrors,
          lastError: null,
          isIncremental: false,
        });
      }

      // Start IDLE watcher for folders with IDLE support
      if (this.capabilities.idle && remoteFolders.length > 0) {
        await this.startIdleWatcher(imap);
      }
      // Unconditional: a server without IDLE still owes every folder a seeded preference
      // and an honest status. Gating this on the watcher existing left `idle_folders`
      // silently ignored forever on such an account, and every folder stuck on 'off' --
      // indistinguishable from a consumer who turned everything off deliberately.
      await this.refreshIdleFolders(remoteFolders);

      // Start periodic incremental sync
      this.startPeriodicSync();

      // Reset retry counter on success
      this.retryAttempt = 0;
      await this.transitionState("active");

      log.info(
        {
          accountId: this.accountId,
          folders: folders.length,
          messages: totalMessages,
          tier,
        },
        "Account sync started successfully",
      );
    } catch (err) {
      if (err instanceof SyncAbortedError || signal.aborted) {
        // stop() or lock() is already in progress and owns what happens next -- a cancelled
        // start is not a failure worth an error state or a retry.
        log.info({ accountId: this.accountId }, "Account sync start cut short");
        return;
      }
      await this.fail(err, "Account sync startup failed");
    }
  }

  /**
   * A run ended early. Without keys that is no failure: nothing is counted or written, and
   * the account goes on when they arrive. Anything else is retried with backoff.
   */
  private async fail(err: unknown, message: string): Promise<void> {
    if (err instanceof LockedError && this.seal.available) {
      // A value names a key that is not here yet: the set of keys is being changed.
      log.warn({ accountId: this.accountId }, "The account's newest key is not here yet");
      await this.cleanupForRetry();
      this.scheduleRetry();
      return;
    }
    if (err instanceof LockedError || !this.seal.available) {
      if (err instanceof LockedError && err.reason === "unreachable") {
        log.warn({ accountId: this.accountId }, "The keeper cannot be reached, waiting for it");
      }
      await this.waitForKeys();
      return;
    }

    const failure = failureOf(err);
    log.error({ err, accountId: this.accountId }, message);
    try {
      await updateSyncState(this.db, this.seal, {
        errorCount: this.retryAttempt + 1,
        lastError: failure,
      });
      await this.transitionState("error", failure);
    } catch (lateErr) {
      if (!(lateErr instanceof LockedError)) throw lateErr;
      await this.waitForKeys();
      return;
    }
    // The retry builds a new connection, so one left open here would never be used again
    // while still holding a server slot and reconnecting on its own for as long as the
    // process lives.
    await this.cleanupForRetry();
    this.scheduleRetry();
  }

  /**
   * The keys of a running account were dropped: end what is under way and hold nothing open.
   * Whatever a run had not finished is found again by the next one, since a folder's state
   * is recorded only behind its last message.
   */
  private async lock(): Promise<void> {
    if (this.stopped || this.waiting) return;
    this.abortController.abort();
    await this.endRun();
    if (this.stopped) return;
    if (this.retryTimer) {
      clearTimeout(this.retryTimer);
      this.retryTimer = null;
    }
    await this.waitForKeys();
  }

  /**
   * Wait for the aborted run to observe the signal and return, before anything it uses is
   * taken away: bounded by the IMAP round trip it is in, not by the size of the folder. One
   * that waits for a server which has stopped answering is ended with its connection.
   */
  private async endRun(): Promise<void> {
    if (!this.currentRun) return;
    const ended = this.currentRun.then(
      () => true,
      () => true,
    );
    let timer: ReturnType<typeof setTimeout> | undefined;
    const patience = new Promise<false>((resolve) => {
      timer = setTimeout(() => resolve(false), RUN_END_MS);
    });
    const inTime = await Promise.race([ended, patience]);
    clearTimeout(timer);
    if (inTime) return;
    log.warn({ accountId: this.accountId }, "The mail server does not answer, closing");
    await this.imapClient?.disconnect().catch(() => {});
    await ended;
  }

  /** Close everything, say `locked`, and start over once the keys are held. */
  private async waitForKeys(): Promise<void> {
    if (this.waiting) return;
    this.waiting = true;
    await this.cleanupForRetry();
    if (this.stopped) return;
    await this.transitionState("locked");
    void this.vault.whenHeld(this.accountId).then(() => {
      this.waiting = false;
      if (this.stopped) return;
      this.abortController = new AbortController();
      this.start().catch((err) => {
        log.error({ err, accountId: this.accountId }, "Resuming an unlocked account failed");
      });
    });
  }

  async stop(): Promise<void> {
    this.stopped = true;
    // Cancel any in-flight start()/periodicSync() first, before the cleanup below --
    // otherwise a large folder's fetch loop keeps running for as long as it takes to
    // fetch everything, and stop() can't return until it does.
    this.abortController.abort();

    await this.endRun();

    // Clear retry timer
    if (this.retryTimer) {
      clearTimeout(this.retryTimer);
      this.retryTimer = null;
    }

    // Stop periodic sync
    if (this.periodicTimer) {
      clearInterval(this.periodicTimer);
      this.periodicTimer = null;
    }

    // Stop IDLE watcher
    if (this.idleWatcher) {
      await this.idleWatcher.stop().catch((err) => {
        log.warn({ err, accountId: this.accountId }, "Error stopping IDLE watcher");
      });
      this.idleWatcher = null;
    }

    // Unsubscribe outbound and outbox processors
    await this.outboundProcessor.unsubscribeAccount(this.accountId).catch((err) => {
      log.warn({ err, accountId: this.accountId }, "Error unsubscribing outbound");
    });
    await this.outboxProcessor.unsubscribeAccount(this.accountId).catch((err) => {
      log.warn({ err, accountId: this.accountId }, "Error unsubscribing outbox");
    });

    // Disconnect IMAP
    if (this.imapClient) {
      await this.imapClient.disconnect().catch((err) => {
        log.warn({ err, accountId: this.accountId }, "Error disconnecting IMAP");
      });
      this.imapClient = null;
    }

    this.capabilities = null;
    this.vault.release(this.accountId);

    // Only transition to disabled if we were explicitly stopped
    if (this.state !== "error") {
      await this.transitionState("disabled");
    }

    log.info({ accountId: this.accountId }, "Account sync stopped");
  }

  getState(): AccountState {
    return this.state;
  }

  getAccountId(): string {
    return this.accountId;
  }

  /** Provide the ImapClient for this account (used by orchestrator for outbound routing) */
  getImapClient(): ImapClient | null {
    return this.imapClient;
  }

  /** Provide capabilities for this account */
  getCapabilities(): ServerCapabilities | null {
    return this.capabilities;
  }

  /** Number of IDLE-dedicated IMAP connections currently open, bounded by sync.idle_folders. */
  getIdleFolderCount(): number {
    return this.idleWatcher?.watchedFolderCount ?? 0;
  }

  /** Trigger an immediate sync. Called by periodic timer and external commands. */
  async requestSync(): Promise<void> {
    return this.periodicSync();
  }

  private async periodicSync(): Promise<void> {
    if (this.stopped || this.syncing || this.state !== "active") return;

    const run = this.runPeriodicSync();
    this.currentRun = run;
    try {
      await run;
    } finally {
      if (this.currentRun === run) this.currentRun = null;
    }
  }

  private async runPeriodicSync(): Promise<void> {
    const signal = this.abortController.signal;
    this.syncing = true;
    try {
      if (!this.imapClient || !this.capabilities) return;

      const inbound = new InboundSync(
        this.imapClient,
        this.db,
        this.seal,
        this.capabilities,
        this.config.MAX_MESSAGE_BYTES,
        this.config.FULL_TIER_MAX_SKIP_SECONDS * 1_000,
      );

      // Reconcile the folder list every cycle: a folder created in another mail client
      // is only visible once the server is asked what exists, and the cycle below reads
      // its folders from PG.
      const remoteFolders = await this.discoverAndSyncFolders();
      throwIfAborted(signal);

      // A consumer's push request is an ordinary column write, so it takes effect on the
      // next cycle rather than needing a restart -- and a folder that has since gone from
      // the server stops being watched the same way.
      await this.refreshIdleFolders(remoteFolders);
      throwIfAborted(signal);

      const folders = await this.getDbFolders();
      let totalNew = 0;
      let totalUpdated = 0;
      let totalDeleted = 0;
      let totalErrors = 0;
      let lastErrorClass: Failure["errorClass"] = "internal";
      let foldersSynced = 0;

      for (const folder of folders) {
        throwIfAborted(signal);
        const result = await inbound.syncFolder(folder.id, folder.imap_name, signal);
        totalNew += result.newMessages;
        totalUpdated += result.updatedFlags;
        totalDeleted += result.deletedMessages;
        totalErrors += result.errors.length;
        lastErrorClass = result.errors.at(-1)?.errorClass ?? lastErrorClass;
        foldersSynced++;
        if (result.connectionLost) {
          throw new OperationError(
            `IMAP connection lost during sync of folder ${folder.imap_name}`,
            "host_unreachable",
          );
        }
        await updateSyncState(this.db, this.seal, {
          foldersSynced,
          foldersTotal: folders.length,
          messagesSynced: BigInt(totalNew),
          errorCount: totalErrors,
          lastError:
            totalErrors > 0
              ? { text: "Some folders had sync errors", errorClass: lastErrorClass }
              : null,
          isIncremental: true,
        });
      }

      if (totalNew > 0 || totalUpdated > 0 || totalDeleted > 0) {
        log.info(
          {
            accountId: this.accountId,
            newMessages: totalNew,
            updatedFlags: totalUpdated,
            deletedMessages: totalDeleted,
          },
          "Periodic sync complete",
        );
      }
    } catch (err) {
      if (err instanceof SyncAbortedError || signal.aborted) {
        log.info({ accountId: this.accountId }, "Periodic sync cut short");
        return;
      }
      await this.fail(err, "Periodic sync failed");
    } finally {
      this.syncing = false;
    }
  }

  private startPeriodicSync(): void {
    if (this.periodicTimer) {
      clearInterval(this.periodicTimer);
    }

    this.periodicTimer = setInterval(() => {
      this.periodicSync().catch((err) => {
        log.error({ err, accountId: this.accountId }, "Periodic sync scheduling error");
      });
    }, this.config.SYNC_INTERVAL_SECONDS * 1_000);
  }

  private async startIdleWatcher(imap: ServerLogin): Promise<void> {
    const idleConfig: IdleWatcherConfig = {
      ...imap,
      tls: { rejectUnauthorized: this.config.IMAP_TLS_REJECT_UNAUTHORIZED },
    };

    // Each watched folder holds open its own dedicated IMAP connection -- IDLE occupies the
    // whole connection, so there is no way to share one across folders -- and providers cap
    // concurrent connections per account well below the number of folders a real account
    // has. Which folders are worth that budget is a per-account choice, so it lives on the
    // rows rather than in config, and refreshIdleFolders() fills the set in.
    this.idleWatcher = new IdleWatcher(
      idleConfig,
      [],
      async (folder) => {
        // On IDLE notification, trigger an incremental sync for the folder
        if (this.stopped || !this.imapClient || !this.capabilities) return;
        if (this.syncing) return;

        try {
          const dbFolder = await this.db
            .selectFrom("folders")
            .select("id")
            .where("account_id", "=", this.accountId)
            .where("imap_name_hash", "=", this.seal.hash("folder.imap_name", folder))
            .where("deleted_at", "is", null)
            .executeTakeFirst();

          if (!dbFolder) return;

          const inbound = new InboundSync(
            this.imapClient,
            this.db,
            this.seal,
            this.capabilities,
            this.config.MAX_MESSAGE_BYTES,
            this.config.FULL_TIER_MAX_SKIP_SECONDS * 1_000,
          );

          await inbound.syncFolder(dbFolder.id, folder, this.abortController.signal);
        } catch (err) {
          // A lost connection is the periodic sync's to notice, missing keys lock()'s.
          if (err instanceof SyncAbortedError || err instanceof LockedError) return;
          log.error({ err, accountId: this.accountId }, "IDLE-triggered sync failed");
        }
      },
      this.config.IDLE_RESTART_SECONDS * 1_000,
      (folder, error) => this.reportAbandonedIdle(folder, error),
    );

    await this.idleWatcher.start();
  }

  /**
   * Which folders to watch, and the one moment `sync.idle_folders` still has a say.
   *
   * A folder whose `idle_status` is NULL has never been considered, so the configured
   * default seeds its `idle_requested` -- once. After that the column is the answer, which
   * is what keeps a consumer switching every folder off from being read as "expressed no
   * preference" and silently re-seeded from config on the next start.
   */
  private async resolveIdleFolders(remoteFolders: FolderInfo[]): Promise<string[]> {
    const defaults = this.config.IDLE_FOLDERS;
    if (defaults.length > 0) {
      await withSyncWriter(this.db, (trx) =>
        trx
          .updateTable("folders")
          .set({ idle_requested: true })
          .where("account_id", "=", this.accountId)
          .where("idle_status", "is", null)
          .where(
            "imap_name_hash",
            "in",
            defaults.map((name) => this.seal.hash("folder.imap_name", name)),
          )
          .execute(),
      );
    }

    const requested = await this.db
      .selectFrom("folders")
      .select("imap_name")
      .where("account_id", "=", this.accountId)
      .where("deleted_at", "is", null)
      .where("idle_requested", "=", true)
      .execute();

    const remoteNames = new Set(remoteFolders.map((f) => f.imapName));
    return requested
      .map((r) => this.seal.openText("folder.imap_name", r.imap_name))
      .filter((name) => remoteNames.has(name));
  }

  /**
   * Record what actually happened to each folder's request.
   *
   * `idle_status` is never left NULL after this runs: a folder nobody asked to watch says
   * 'off', so "not considered yet" stays distinguishable from "considered and declined".
   */
  private async writeIdleStatus(): Promise<void> {
    const watching = new Set(this.idleWatcher?.watchedFolders ?? []);
    const supported = this.capabilities?.idle ?? false;

    const folders = await this.db
      .selectFrom("folders")
      .select(["id", "imap_name", "idle_requested", "idle_status"])
      .where("account_id", "=", this.accountId)
      .where("deleted_at", "is", null)
      .execute();

    for (const folder of folders) {
      let status: string;
      if (!folder.idle_requested) {
        status = "off";
      } else if (!supported) {
        status = "unsupported";
      } else {
        status = watching.has(this.seal.openText("folder.imap_name", folder.imap_name))
          ? "watching"
          : "failed";
      }
      if (folder.idle_status === status) continue;

      await withSyncWriter(this.db, (trx) =>
        trx
          .updateTable("folders")
          .set({ idle_status: status })
          .where("id", "=", folder.id)
          .execute(),
      );
    }
  }

  /** Bring the watched set in line with what the rows now ask for. */
  private async refreshIdleFolders(remoteFolders: FolderInfo[]): Promise<void> {
    // Seeding and status both run whether or not a watcher exists, so a server without
    // IDLE reports 'unsupported' for what was asked for rather than a blanket 'off'.
    const wanted = await this.resolveIdleFolders(remoteFolders);
    if (this.idleWatcher) {
      await this.idleWatcher.setFolders(wanted);
    }
    await this.writeIdleStatus();
  }

  /** A watch that has stopped for good: say so on the row, and tell the consumer. */
  private async reportAbandonedIdle(folderImapName: string, error: string): Promise<void> {
    const folder = await this.db
      .selectFrom("folders")
      .select("id")
      .where("account_id", "=", this.accountId)
      .where("imap_name_hash", "=", this.seal.hash("folder.imap_name", folderImapName))
      .executeTakeFirst();
    if (!folder) return;

    await withSyncWriter(this.db, (trx) =>
      trx
        .updateTable("folders")
        .set({ idle_status: "failed" })
        .where("id", "=", folder.id)
        .execute(),
    );
    // Through the sync writer like the idle_status update just above -- this is
    // PostIMAP's own report of a watch it gave up on, not a consumer's write, and the
    // resulting notification event should say so.
    await withSyncWriter(this.db, (trx) =>
      trx
        .insertInto("sync_notifications")
        .values({
          account_id: this.accountId,
          action: "idle",
          folder_id: folder.id,
          error: this.seal.sealText("sync_notification.error", error),
          error_class: "host_unreachable",
          detail: this.seal.sealJson("sync_notification.detail", { folder: folderImapName }),
        })
        .execute(),
    );
  }

  private scheduleRetry(): void {
    if (this.stopped) return;

    const delay = computeDelay(this.retryAttempt, {
      maxRetries: Number.MAX_SAFE_INTEGER,
      baseDelay: BASE_BACKOFF_MS,
      maxDelay: MAX_BACKOFF_MS,
      jitter: true,
    });

    this.retryAttempt++;

    log.info(
      { accountId: this.accountId, attempt: this.retryAttempt, delayMs: Math.round(delay) },
      "Scheduling retry",
    );

    this.retryTimer = setTimeout(() => {
      this.retryTimer = null;
      if (this.stopped) return;
      this.start().catch((err) => {
        log.error({ err, accountId: this.accountId }, "Retry failed");
      });
    }, delay);
  }

  private async cleanupForRetry(): Promise<void> {
    // Stop periodic sync
    if (this.periodicTimer) {
      clearInterval(this.periodicTimer);
      this.periodicTimer = null;
    }

    // Stop IDLE watcher
    if (this.idleWatcher) {
      await this.idleWatcher.stop().catch(() => {});
      this.idleWatcher = null;
    }

    // Unsubscribe outbound and outbox
    await this.outboundProcessor.unsubscribeAccount(this.accountId).catch(() => {});
    await this.outboxProcessor.unsubscribeAccount(this.accountId).catch(() => {});

    // Disconnect IMAP
    if (this.imapClient) {
      await this.imapClient.disconnect().catch(() => {});
      this.imapClient = null;
    }

    this.capabilities = null;
  }

  private async transitionState(newState: AccountState, failure?: Failure): Promise<void> {
    const errorColumns = {
      state_error: this.seal.sealText("account.state_error", failure?.text),
      state_error_class: failure?.errorClass ?? null,
    };
    const oldState = this.state;
    this.state = newState;

    log.info(
      { accountId: this.accountId, from: oldState, to: newState },
      "Account state transition",
    );

    try {
      await withSyncWriter(this.db, (trx) =>
        trx
          .updateTable("accounts")
          .set({ state: newState, ...errorColumns })
          .where("id", "=", this.accountId)
          .execute(),
      );
    } catch (err) {
      log.error({ err, accountId: this.accountId }, "Failed to persist state transition");
    }
  }

  private async getDbFolders(): Promise<
    { id: string; imap_name: string; initial_sync_done: boolean }[]
  > {
    const rows = await this.db
      .selectFrom("folders")
      .select(["id", "imap_name", "initial_sync_done"])
      .where("account_id", "=", this.accountId)
      .where("deleted_at", "is", null)
      .execute();
    return rows.map((row) => ({
      ...row,
      imap_name: this.seal.openText("folder.imap_name", row.imap_name),
    }));
  }

  /**
   * LIST the server and reconcile the folder list into PG, returning what the server
   * reported. Folders whose MAILBOXID is already stored are excluded from the per-folder
   * open that reads it, so a repeated discovery costs one LIST.
   */
  private async discoverAndSyncFolders(): Promise<FolderInfo[]> {
    if (!this.imapClient || !this.capabilities) return [];

    const resolved = await this.db
      .selectFrom("folders")
      .select("imap_name")
      .where("account_id", "=", this.accountId)
      .where("deleted_at", "is", null)
      .where("mailbox_id", "is not", null)
      .execute();

    const remoteFolders = await discoverFolders(
      this.imapClient.client,
      new Set(resolved.map((r) => this.seal.openText("folder.imap_name", r.imap_name))),
    );
    await syncFoldersToPg(this.db, this.seal, remoteFolders, this.capabilities);
    return remoteFolders;
  }
}
