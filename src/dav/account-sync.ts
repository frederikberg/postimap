import { isDeepStrictEqual } from "node:util";
import type { Kysely } from "kysely";
import { sql } from "kysely";
import type { Database } from "../db/schema.js";
import { withSyncWriter } from "../db/writer.js";
import { type AccountSeal, LockedError } from "../keys/account-seal.js";
import type { KeyVault } from "../keys/vault.js";
import { SyncAbortedError, throwIfAborted } from "../util/abort.js";
import { type Failure, failureOf, OperationError } from "../util/failure.js";
import { createLogger } from "../util/logger.js";
import { computeDelay } from "../util/retry.js";
import { DavClient } from "./client.js";
import type { CollectionRow } from "./collection-sync.js";
import { backfillCollection, fullReconcile, syncCollectionIncremental } from "./collection-sync.js";
import {
  discoverCollections,
  discoverHomes,
  reconcileCollections,
  type ServerCollectionState,
} from "./discovery.js";
import type { DavOutboundProcessor } from "./outbound.js";
import { collectionUnchanged } from "./tier.js";

const log = createLogger("dav-account-sync");

export type DavAccountState = "created" | "syncing" | "active" | "error" | "locked" | "disabled";

const MAX_BACKOFF_MS = 300_000;
const BASE_BACKOFF_MS = 2_000;

export interface DavAccountSyncConfig {
  POLL_SECONDS: number;
  FULL_RECONCILE_SECONDS: number;
  TLS_REJECT_UNAUTHORIZED: boolean;
  REQUEST_TIMEOUT_SECONDS: number;
  MULTIGET_CHUNK: number;
}

/** What `dav_accounts.connection` holds. */
interface DavConnection {
  url: string;
  username: string;
  password: string;
}

/** What `dav_accounts.discovered` holds. */
export interface DiscoveredHomes {
  principal_url: string | null;
  calendar_home_url: string | null;
  addressbook_home_url: string | null;
}

interface DbCollectionRow extends CollectionRow {
  sync_token: string | null;
  ctag: string | null;
  initial_sync_done: boolean;
  last_full_reconcile_at: Date | null;
}

const UNKNOWN_STATE: ServerCollectionState = { syncToken: null, ctag: null };

/**
 * Per-account DAV sync lifecycle. Shaped like `sync/account-sync.ts` -- state machine,
 * abort-and-await-current-run shutdown, retry backoff -- without reusing that class, since
 * there is no IMAP connection, IDLE watcher, or QRESYNC/CONDSTORE tier to carry.
 */
export class DavAccountSync {
  private state: DavAccountState = "created";
  /** Null while the server does not answer for this account: nothing is sent then. */
  private client: DavClient | null = null;
  private periodicTimer: ReturnType<typeof setInterval> | null = null;
  private retryTimer: ReturnType<typeof setTimeout> | null = null;
  private retryAttempt = 0;
  private stopped = false;
  private syncing = false;
  /** Locked, and already waiting for the keys. */
  private waiting = false;
  private readonly seal: AccountSeal;
  private abortController = new AbortController();
  private currentRun: Promise<void> | null = null;

  constructor(
    private accountId: string,
    private db: Kysely<Database>,
    private config: DavAccountSyncConfig,
    private vault: KeyVault,
    private outboundProcessor: DavOutboundProcessor,
  ) {
    this.seal = vault.seal(accountId);
    vault.onLoss(accountId, () => {
      this.lock().catch((err) =>
        log.error({ err, accountId }, "Pausing a locked DAV account failed"),
      );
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
        .selectFrom("dav_accounts")
        .select(["is_active", "connection", "discovered"])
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

      const { url, username, password } = this.seal.openJson<DavConnection>(
        "dav_account.connection",
        account.connection,
      );
      const client = new DavClient({
        baseUrl: url,
        username,
        password,
        tlsRejectUnauthorized: this.config.TLS_REJECT_UNAUTHORIZED,
        requestTimeoutMs: this.config.REQUEST_TIMEOUT_SECONDS * 1_000,
      });

      const homes = await discoverHomes(client);
      throwIfAborted(signal);
      if (!homes.principalUrl) {
        throw new OperationError("Could not discover current-user-principal", "not_found");
      }
      this.client = client;
      const discovered: DiscoveredHomes = {
        principal_url: homes.principalUrl,
        calendar_home_url: homes.calendarHomeUrl,
        addressbook_home_url: homes.addressbookHomeUrl,
      };
      const known = this.seal.openJson("dav_account.discovered", account.discovered);
      if (!isDeepStrictEqual(known, discovered)) {
        const columns = {
          discovered: this.seal.sealJson("dav_account.discovered", discovered),
          has_calendars: homes.calendarHomeUrl !== null,
          has_addressbooks: homes.addressbookHomeUrl !== null,
        };
        await withSyncWriter(this.db, (trx) =>
          trx.updateTable("dav_accounts").set(columns).where("id", "=", this.accountId).execute(),
        );
      }

      const serverState = await this.discoverAndReconcile(
        client,
        homes.calendarHomeUrl,
        homes.addressbookHomeUrl,
      );
      throwIfAborted(signal);

      const collections = await this.getDbCollections();
      for (const collection of collections) {
        throwIfAborted(signal);
        if (collection.initial_sync_done) continue;
        const state = serverState.get(collection.id) ?? UNKNOWN_STATE;
        await this.runCollection(collection, () =>
          backfillCollection(
            this.db,
            this.seal,
            client,
            collection,
            this.config.MULTIGET_CHUNK,
            state.ctag,
          ),
        );
      }
      await this.markPolled();

      await this.outboundProcessor.subscribeAccount(this.accountId);

      this.startPeriodicSync();
      this.retryAttempt = 0;
      await this.transitionState("active");

      log.info(
        { accountId: this.accountId, collections: collections.length },
        "DAV account sync started",
      );
    } catch (err) {
      if (err instanceof SyncAbortedError) {
        log.info({ accountId: this.accountId }, "DAV account sync start cut short");
        return;
      }
      await this.fail(err, "DAV account sync startup failed");
    }
  }

  /** As in `sync/account-sync.ts`: missing keys are waited for, anything else is retried. */
  private async fail(err: unknown, message: string): Promise<void> {
    if (!(err instanceof LockedError) && this.seal.available) {
      log.error({ err, accountId: this.accountId }, message);
      this.client = null;
      await this.transitionState("error", failureOf(err));
      this.scheduleRetry();
      return;
    }
    if (this.seal.available) {
      // A value names a key that is not here yet: the set of keys is being changed.
      log.warn({ accountId: this.accountId }, "The account's newest key is not here yet");
      this.scheduleRetry();
      return;
    }
    if (err instanceof LockedError && err.reason === "unreachable") {
      log.warn({ accountId: this.accountId }, "The keeper cannot be reached, waiting for it");
    }
    await this.waitForKeys();
  }

  /**
   * A write found that the server does not answer for the account. From here on it is retried
   * as after any failed sync, and what is queued waits for that. During a sync there is
   * nothing to do: it meets the same server and fails by itself.
   */
  serverAway(reason: unknown): void {
    if (this.stopped || this.syncing || this.state !== "active" || reason === null) return;
    this.fail(reason, "The DAV server does not answer").catch((err) =>
      log.error({ err, accountId: this.accountId }, "Pausing a DAV account failed"),
    );
  }

  /** The keys of a running account were dropped: end what is under way. */
  private async lock(): Promise<void> {
    if (this.stopped || this.waiting) return;
    this.abortController.abort();
    if (this.currentRun) await this.currentRun.catch(() => {});
    if (this.stopped) return;
    await this.waitForKeys();
  }

  private async waitForKeys(): Promise<void> {
    if (this.waiting) return;
    this.waiting = true;
    this.clearTimers();
    await this.outboundProcessor.unsubscribeAccount(this.accountId).catch(() => {});
    this.client = null;
    if (this.stopped) return;
    await this.transitionState("locked");
    void this.vault.whenHeld(this.accountId).then(() => {
      this.waiting = false;
      if (this.stopped) return;
      this.abortController = new AbortController();
      this.start().catch((err) => {
        log.error({ err, accountId: this.accountId }, "Resuming an unlocked DAV account failed");
      });
    });
  }

  private clearTimers(): void {
    if (this.retryTimer) {
      clearTimeout(this.retryTimer);
      this.retryTimer = null;
    }
    if (this.periodicTimer) {
      clearInterval(this.periodicTimer);
      this.periodicTimer = null;
    }
  }

  async stop(): Promise<void> {
    this.stopped = true;
    this.abortController.abort();
    if (this.currentRun) {
      await this.currentRun.catch(() => {});
    }

    this.clearTimers();

    await this.outboundProcessor.unsubscribeAccount(this.accountId).catch((err) => {
      log.warn({ err, accountId: this.accountId }, "Error unsubscribing DAV outbound");
    });

    this.client = null;
    this.vault.release(this.accountId);

    if (this.state !== "error") {
      await this.transitionState("disabled");
    }
    log.info({ accountId: this.accountId }, "DAV account sync stopped");
  }

  getState(): DavAccountState {
    return this.state;
  }

  /** Provide the DavClient for this account (used by the orchestrator for outbound routing). */
  getClient(): DavClient | null {
    return this.client;
  }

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

  /**
   * One poll: two PROPFINDs (the homes) to reconcile the collection list and read every
   * collection's current token/ctag, then work only on the collections that need it -- a
   * backfill not yet done, a full reconcile that is due, or a token/ctag that moved.
   */
  private async runPeriodicSync(): Promise<void> {
    const signal = this.abortController.signal;
    this.syncing = true;
    try {
      const client = this.client;
      if (!client) return;

      const stored = await this.db
        .selectFrom("dav_accounts")
        .select("discovered")
        .where("id", "=", this.accountId)
        .executeTakeFirst();
      const homes = this.seal.openJson<DiscoveredHomes>(
        "dav_account.discovered",
        stored?.discovered ?? null,
      );
      if (!homes) return;

      const serverState = await this.discoverAndReconcile(
        client,
        homes.calendar_home_url,
        homes.addressbook_home_url,
      );
      throwIfAborted(signal);

      const now = Date.now();
      const reconcileAgeMs = this.config.FULL_RECONCILE_SECONDS * 1_000;
      const collections = await this.getDbCollections();

      for (const collection of collections) {
        throwIfAborted(signal);
        const state = serverState.get(collection.id) ?? UNKNOWN_STATE;

        if (!collection.initial_sync_done) {
          await this.runCollection(collection, () =>
            backfillCollection(
              this.db,
              this.seal,
              client,
              collection,
              this.config.MULTIGET_CHUNK,
              state.ctag,
            ),
          );
          continue;
        }

        const dueForFullReconcile =
          !collection.last_full_reconcile_at ||
          now - collection.last_full_reconcile_at.getTime() >= reconcileAgeMs;
        if (dueForFullReconcile) {
          await this.runCollection(collection, () =>
            fullReconcile(this.db, this.seal, client, collection, state.ctag),
          );
          continue;
        }

        const storedState = { syncToken: collection.sync_token, ctag: collection.ctag };
        if (collectionUnchanged(collection.sync_tier, storedState, state)) continue;

        await this.runCollection(collection, () =>
          syncCollectionIncremental(this.db, this.seal, client, collection, state.ctag),
        );
      }
      await this.markPolled();
    } catch (err) {
      if (err instanceof SyncAbortedError) {
        log.info({ accountId: this.accountId }, "Periodic DAV sync cut short");
        return;
      }
      await this.fail(err, "Periodic DAV sync failed");
    } finally {
      this.syncing = false;
    }
  }

  private async runCollection(
    collection: DbCollectionRow,
    fn: () => Promise<{ upserted: number; tombstoned: number; errors: number }>,
  ): Promise<void> {
    try {
      const result = await fn();
      if (result.errors > 0 || result.upserted > 0 || result.tombstoned > 0) {
        log.info({ collectionId: collection.id, ...result }, "DAV collection sync cycle complete");
      }
    } catch (err) {
      if (err instanceof LockedError) throw err;
      const failure = failureOf(err);
      log.error({ err, collectionId: collection.id }, "DAV collection sync failed");
      const columns = {
        sync_error: this.seal.sealText("dav_collection.sync_error", failure.text),
        sync_error_class: failure.errorClass,
      };
      await withSyncWriter(this.db, (trx) =>
        trx.updateTable("dav_collections").set(columns).where("id", "=", collection.id).execute(),
      );
    }
  }

  private async discoverAndReconcile(
    client: DavClient,
    calendarHomeUrl: string | null,
    addressbookHomeUrl: string | null,
  ): Promise<Map<string, ServerCollectionState>> {
    const discovered = [];
    if (calendarHomeUrl) {
      discovered.push(...(await discoverCollections(client, calendarHomeUrl, "calendar")));
    }
    if (addressbookHomeUrl) {
      discovered.push(...(await discoverCollections(client, addressbookHomeUrl, "addressbook")));
    }
    return reconcileCollections(this.db, this.seal, discovered);
  }

  private async markPolled(): Promise<void> {
    await withSyncWriter(this.db, (trx) =>
      trx
        .updateTable("dav_accounts")
        .set({ last_polled_at: new Date() })
        .where("id", "=", this.accountId)
        .execute(),
    );
  }

  private startPeriodicSync(): void {
    if (this.periodicTimer) clearInterval(this.periodicTimer);
    this.periodicTimer = setInterval(() => {
      this.periodicSync().catch((err) => {
        log.error({ err, accountId: this.accountId }, "Periodic DAV sync scheduling error");
      });
    }, this.config.POLL_SECONDS * 1_000);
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
      "Scheduling DAV retry",
    );
    if (this.retryTimer) clearTimeout(this.retryTimer);
    this.retryTimer = setTimeout(() => {
      this.retryTimer = null;
      if (this.stopped) return;
      this.start().catch((err) => {
        log.error({ err, accountId: this.accountId }, "DAV retry failed");
      });
    }, delay);
  }

  /**
   * `error_count` climbs with every failure and resets when the account is active again.
   * `waiting_since` says since when something entered here has not reached the server.
   */
  private async transitionState(newState: DavAccountState, failure?: Failure): Promise<void> {
    const errorColumns = {
      state_error: this.seal.sealText("dav_account.state_error", failure?.text),
      state_error_class: failure?.errorClass ?? null,
    };
    this.state = newState;
    try {
      await withSyncWriter(this.db, (trx) =>
        trx
          .updateTable("dav_accounts")
          .set({
            state: newState,
            ...errorColumns,
            ...(newState === "error"
              ? {
                  error_count: sql<number>`error_count + 1`,
                  waiting_since: sql<Date | null>`(
                    SELECT min(created_at) FROM dav_sync_queue
                    WHERE account_id = ${this.accountId}
                      AND status IN ('pending', 'processing', 'failed'))`,
                }
              : newState === "active"
                ? { error_count: 0, waiting_since: null }
                : newState === "disabled"
                  ? { waiting_since: null }
                  : {}),
          })
          .where("id", "=", this.accountId)
          .execute(),
      );
    } catch (err) {
      log.error(
        { err, accountId: this.accountId },
        "Failed to persist DAV account state transition",
      );
    }
  }

  private async getDbCollections(): Promise<DbCollectionRow[]> {
    const rows = await this.db
      .selectFrom("dav_collections")
      .select([
        "id",
        "href",
        "kind",
        "sync_tier",
        "sync_token",
        "ctag",
        "initial_sync_done",
        "last_full_reconcile_at",
      ])
      .where("account_id", "=", this.accountId)
      .where("deleted_at", "is", null)
      .where("href", "is not", null)
      .execute();
    return rows.map((row) => ({
      ...row,
      href: this.seal.openText("dav_collection.href", row.href),
    }));
  }
}
