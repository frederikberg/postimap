import type { Kysely, Updateable } from "kysely";
import { sql } from "kysely";
import type { Subscriber } from "pg-listen";
import { createPgListener } from "../db/listener.js";
import type { Database } from "../db/schema.js";
import { SEALED_PAYLOADS } from "../db/sealed-tables.js";
import { withSyncWriter } from "../db/writer.js";
import {
  type AccountSeal,
  type Domain,
  LockedError,
  type SealOf,
  stoppedByLock,
} from "../keys/account-seal.js";
import { type Failure, failureOf, OperationError } from "../util/failure.js";
import { createLogger } from "../util/logger.js";
import { computeDelay, inAMoment } from "../util/retry.js";
import type { DiscoveredHomes } from "./account-sync.js";
import { type CollectionKind, type DavClient, refusal } from "./client.js";
import { parseObject, sameResource, suggestFilename } from "./codec.js";
import { contentColumns, hrefColumns, parsedColumns } from "./collection-sync.js";
import { discoverHomes } from "./discovery.js";

const log = createLogger("dav-outbound");

const BATCH_SIZE = 10;

interface QueueEntry {
  id: string;
  account_id: string;
  collection_id: string | null;
  object_id: string | null;
  action: string;
  payload: Record<string, unknown>;
  status: string;
  attempts: number;
  max_attempts: number;
}

function contentTypeFor(kind: string): string {
  return kind === "calendar" ? "text/calendar; charset=utf-8" : "text/vcard; charset=utf-8";
}

/** Answers that ask to come back later rather than refuse. */
const BUSY = new Set([408, 423, 425, 429]);

const NO_COLLECTION: Failure = {
  text: "The calendar or address book could not be created on the server",
  errorClass: "not_found",
};

/** The server does not answer for the account now: nothing the entry at hand can help. */
class ServerAway extends Error {
  constructor(readonly reason: unknown) {
    super("The server does not answer for the account");
  }
}

function joinHref(collectionHref: string, name: string): string {
  return new URL(
    name,
    collectionHref.endsWith("/") ? collectionHref : `${collectionHref}/`,
  ).toString();
}

/**
 * DAV outbound queue processor: consumes `dav_sync_queue` and applies each entry to the
 * server. Mirrors `sync/outbound.ts` -- LISTEN/NOTIFY wakeup per account with a polling
 * fallback, `FOR UPDATE SKIP LOCKED` claim, server-wins conflict handling on `412`.
 *
 * An attempt counts against an entry only while the server answers for the account. When it
 * does not (away, in maintenance, refusing the password), the entry goes back untouched and
 * `onAway` is told; nothing is tried until the account has a client again, for days if need be.
 */
export class DavOutboundProcessor {
  private subscriber: Subscriber | null = null;
  private pollTimers = new Map<string, ReturnType<typeof setInterval>>();
  private running = false;
  private subscribedChannels = new Set<string>();
  private processing = new Set<string>();

  constructor(
    private db: Kysely<Database>,
    private databaseUrl: string,
    /** Null while the account is not connected. */
    private getClient: (accountId: string) => DavClient | null,
    private pollIntervalMs: number,
    private seal: SealOf,
    private onAway: (accountId: string, reason: unknown) => void,
  ) {}

  async start(): Promise<void> {
    if (this.running) return;
    this.running = true;

    this.subscriber = await createPgListener(this.databaseUrl);
    await this.subscriber.connect();

    const accounts = await this.db
      .selectFrom("dav_accounts")
      .select("id")
      .where("is_active", "=", true)
      .execute();
    for (const account of accounts) {
      await this.subscribeAccount(account.id);
    }
    log.info(
      { accountCount: accounts.length, pollIntervalMs: this.pollIntervalMs },
      "DAV outbound processor started",
    );
  }

  async stop(): Promise<void> {
    if (!this.running) return;
    this.running = false;

    for (const [, timer] of this.pollTimers) clearInterval(timer);
    this.pollTimers.clear();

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
      } catch {}
    }
    this.subscribedChannels.clear();
    this.processing.clear();
    log.info("DAV outbound processor stopped");
  }

  async subscribeAccount(accountId: string): Promise<void> {
    const channel = `dav_sync_queue_${accountId}`;
    if (!this.subscribedChannels.has(channel) && this.subscriber) {
      this.subscriber.notifications.on(channel, () => this.scheduleBatch(accountId));
      await this.subscriber.listenTo(channel);
      this.subscribedChannels.add(channel);
    }
    if (!this.pollTimers.has(accountId)) {
      const timer = setInterval(() => this.scheduleBatch(accountId), this.pollIntervalMs);
      this.pollTimers.set(accountId, timer);
    }
    this.scheduleBatch(accountId);
  }

  async unsubscribeAccount(accountId: string): Promise<void> {
    const channel = `dav_sync_queue_${accountId}`;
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
    if (this.processing.has(accountId) || !this.isReady(accountId)) return;
    this.processing.add(accountId);
    this.processBatch(accountId)
      .catch((err) => log.error({ err, accountId }, "DAV batch processing failed"))
      .finally(() => this.processing.delete(accountId));
  }

  /** Without a client or keys an attempt would only spend a retry on an error nobody caused. */
  private isReady(accountId: string): boolean {
    try {
      return this.seal(accountId).available && this.getClient(accountId) !== null;
    } catch {
      return false;
    }
  }

  /** `later`: the entry needs a key that is not here yet although others are. */
  private async releaseClaims(ids: string[], later = false): Promise<void> {
    if (ids.length === 0) return;
    await this.db
      .updateTable("dav_sync_queue")
      .set({ status: "pending", ...(later ? { next_retry_at: inAMoment() } : {}) })
      .where("id", "in", ids)
      .where("status", "=", "processing")
      .execute();
  }

  /** Drains everything pending for an account, for tests and manual triggers. */
  async drain(accountId: string): Promise<number> {
    const wasRunning = this.running;
    this.running = true;
    try {
      let total = 0;
      while (this.seal(accountId).available) {
        const n = await this.processBatch(accountId);
        if (n === 0) break;
        total += n;
      }
      return total;
    } finally {
      this.running = wasRunning;
    }
  }

  /**
   * One batch at a time per account, so an entry marked as being worked on here was left by
   * one whose outcome could not be written down, the database having gone away. It is taken
   * up again: each operation recognises what an earlier attempt has already done.
   */
  private async processBatch(accountId: string): Promise<number> {
    const claimed = await this.db.transaction().execute(async (trx) => {
      const rows = await sql<QueueEntry>`
        SELECT id, account_id, collection_id, object_id, action, payload, status, attempts, max_attempts
        FROM dav_sync_queue
        WHERE account_id = ${accountId}
          AND status IN ('pending', 'failed', 'processing')
          AND next_retry_at <= now()
        ORDER BY created_at, id
        FOR UPDATE SKIP LOCKED
        LIMIT ${sql.lit(BATCH_SIZE)}
      `.execute(trx);
      if (rows.rows.length === 0) return [];
      const ids = rows.rows.map((r) => r.id);
      await trx
        .updateTable("dav_sync_queue")
        .set({ status: "processing" })
        .where("id", "in", ids)
        .execute();
      return rows.rows;
    });

    if (claimed.length === 0) return 0;

    const left = claimed.map((entry) => entry.id);
    for (const entry of claimed) {
      if (!this.running || !this.seal(accountId).available) break;
      try {
        await this.processEntry(accountId, entry);
      } catch (err) {
        if (!(err instanceof ServerAway)) throw err;
        await this.releaseClaims(left);
        this.onAway(accountId, err.reason);
        return 0;
      }
      left.shift();
    }
    await this.releaseClaims(left);
    return claimed.length;
  }

  private async processEntry(accountId: string, entry: QueueEntry): Promise<void> {
    const seal = this.seal(accountId);
    const epoch = seal.epoch;
    try {
      const client = this.getClient(accountId);
      if (!client) throw new ServerAway(null);
      switch (entry.action) {
        case "put":
          await this.processPut(client, seal, entry);
          break;
        case "move":
          await this.processMove(client, seal, entry);
          break;
        case "delete":
          await this.processDelete(client, seal, entry);
          break;
        case "mkcol":
          await this.processMkcol(client, seal, entry);
          break;
        case "proppatch":
          await this.processProppatch(client, seal, entry);
          break;
        case "rmcol":
          await this.processRmcol(client, seal, entry);
          break;
        default:
          await this.markDead(entry, {
            text: `Unknown action: ${entry.action}`,
            errorClass: "internal",
          });
      }
    } catch (err) {
      if (err instanceof ServerAway) throw err;
      // Keys that went away under an entry are no failure: it goes back with no attempt
      // spent. Doing it again is safe, since each operation recognises its own result.
      if (stoppedByLock(err, seal, epoch)) {
        await this.releaseClaims([entry.id], seal.available);
        return;
      }
      log.error({ err, entryId: entry.id, action: entry.action }, "DAV outbound operation failed");
      await this.markFailed(entry, failureOf(err));
    }
  }

  private async processPut(client: DavClient, seal: AccountSeal, entry: QueueEntry): Promise<void> {
    if (!entry.object_id) {
      await this.markDead(entry, {
        text: "put entry carries no object_id",
        errorClass: "internal",
      });
      return;
    }
    const object = await this.db
      .selectFrom("dav_objects")
      .select(["id", "collection_id", "href", "etag", "data", "kind", "deleted_at"])
      .where("id", "=", entry.object_id)
      .executeTakeFirst();
    if (!object) {
      await this.markDead(entry, { text: "Object row is gone", errorClass: "not_found" });
      return;
    }
    if (object.deleted_at) {
      await this.markCompleted(entry);
      return;
    }

    const collection = await this.getCollection(seal, object.collection_id);
    if (!collection?.href) {
      await this.awaitCollection(entry);
      return;
    }

    const kind = object.kind as CollectionKind;
    const data = seal.openText("dav_object.data", object.data);
    const parsed = parseObject(data, kind);
    const creating = !object.href;
    const targetUrl =
      seal.openText("dav_object.href", object.href) ??
      joinHref(collection.href, suggestFilename(parsed.uid, kind));
    // Sealed before the request: once the server has the object, recording so must not
    // depend on the keys still being held.
    const landed = {
      ...(object.href ? {} : hrefColumns(seal, targetUrl)),
      ...parsedColumns(seal, data, parsed),
    };
    const targetHash = seal.hash("dav_object.href", targetUrl);
    const recordLanded = async (etag: string | null) => {
      await withSyncWriter(this.db, async (trx) => {
        await claimHref(trx, object.id, object.collection_id, targetHash);
        await trx
          .updateTable("dav_objects")
          .set({ etag, ...landed })
          .where("id", "=", object.id)
          .execute();
        await this.markCompleted(entry, trx);
      });
    };

    const result = await client.put(targetUrl, data, contentTypeFor(kind), {
      ifMatch: creating ? undefined : (object.etag ?? undefined),
      create: creating,
    });

    if (result.status === 412) {
      // An earlier attempt may have put exactly this there and been cut off before it was
      // recorded. That is success, not a conflict.
      const there = await this.readObject(client, targetUrl, kind);
      if (there && sameResource(there.data, data)) {
        await recordLanded(there.etag);
        return;
      }
      if (creating) {
        // If-None-Match: * refused -- the server already holds a resource at the href this
        // UID maps to. Nothing of the consumer's exists on the server to revert to.
        await this.markDead(
          entry,
          { text: `An object already exists at ${targetUrl}`, errorClass: "conflict" },
          { superseded: true },
        );
        return;
      }
      const notification = await this.notification(entry, {
        text: "The server had a newer version; your changes were discarded",
        errorClass: "conflict",
      });
      const copy = await this.serverCopy(client, seal, targetUrl, kind);
      await this.settleConflict(entry, notification, object.id, copy);
      return;
    }
    if (!result.ok) {
      const failure = refusal(creating ? "Creating the object" : "PUT", result.status);
      const final = result.status >= 400 && result.status < 500 && !BUSY.has(result.status);
      if (creating && final) {
        await this.requireServer(entry);
        await this.markDead(entry, failure);
        return;
      }
      await this.markFailed(entry, failure);
      return;
    }

    // sabre omits the ETag on a PUT whose body it rewrote -- re-read it rather than
    // leaving the row believing nothing changed.
    await recordLanded(result.etag ?? (await client.getEtag(targetUrl)));
  }

  /** The server's copy of an object, or null when it cannot be read. */
  private async readObject(
    client: DavClient,
    href: string,
    kind: CollectionKind,
  ): Promise<{ data: string; etag: string | null } | null> {
    const [fresh] = await client.multiget(new URL(".", href).toString(), [href], kind);
    if (!fresh?.data) return null;
    return { data: fresh.data, etag: fresh.etag ?? (await client.getEtag(href)) };
  }

  /** The columns that put the server's copy of `href` over a row; null when it cannot be read. */
  private async serverCopy(
    client: DavClient,
    seal: AccountSeal,
    href: string,
    kind: CollectionKind,
  ) {
    try {
      const fresh = await this.readObject(client, href, kind);
      if (!fresh) return null;
      return { etag: fresh.etag, deleted_at: null, ...contentColumns(seal, fresh.data, kind) };
    } catch (err) {
      if (err instanceof LockedError) throw err;
      log.warn({ err }, "Could not re-read the server's copy after a conflict");
      return null;
    }
  }

  /**
   * Server wins: `columns` go over the row, the consumer is told that its write was discarded,
   * and the entry is done. One transaction, or a break in between would discard the write
   * without a word. Without `columns` the consumer's value stays and the notification says so.
   */
  private async settleConflict(
    entry: QueueEntry,
    notification: Awaited<ReturnType<DavOutboundProcessor["notification"]>>,
    objectId: string | null,
    columns: Updateable<Database["dav_objects"]> | null,
  ): Promise<void> {
    await withSyncWriter(this.db, async (trx) => {
      if (columns && objectId) {
        await trx.updateTable("dav_objects").set(columns).where("id", "=", objectId).execute();
      }
      await trx
        .insertInto("dav_notifications")
        .values({ ...notification, reverted_at: columns ? new Date() : null })
        .execute();
      await this.markCompleted(entry, trx);
    });
  }

  private async processMove(
    client: DavClient,
    seal: AccountSeal,
    entry: QueueEntry,
  ): Promise<void> {
    if (!entry.object_id) {
      await this.markDead(entry, {
        text: "move entry carries no object_id",
        errorClass: "internal",
      });
      return;
    }
    const object = await this.db
      .selectFrom("dav_objects")
      .select(["id", "collection_id", "href", "kind", "deleted_at"])
      .where("id", "=", entry.object_id)
      .executeTakeFirst();
    if (!object) {
      await this.markDead(entry, { text: "Object row is gone", errorClass: "not_found" });
      return;
    }
    const oldHref = seal.openHex("dav_object.href", entry.payload.old_href);
    if (!oldHref || object.deleted_at) {
      // Never on the server at the source: the queued put creates it wherever the row
      // points now. A tombstoned row has its delete queued behind this entry.
      await this.markCompleted(entry);
      return;
    }
    const collection = await this.getCollection(seal, object.collection_id);
    if (!collection?.href) {
      await this.awaitCollection(entry);
      return;
    }

    const kind = object.kind as CollectionKind;
    const filename = oldHref.split("/").filter(Boolean).pop() ?? "";
    const destUrl = joinHref(collection.href, filename);
    const destination = hrefColumns(seal, destUrl);

    const moveResult = await client.move(oldHref, destUrl);
    if (moveResult.status === 405 || moveResult.status === 501) {
      // Fallback for a server without MOVE: fetch, PUT at the destination, DELETE the source.
      // Each step takes what an attempt cut short after it has left behind for its own.
      const source = await this.readObject(client, oldHref, kind);
      if (source) {
        const put = await client.put(destUrl, source.data, contentTypeFor(kind), { create: true });
        const there = put.status === 412 ? await this.readObject(client, destUrl, kind) : null;
        if (!put.ok && !(there && sameResource(there.data, source.data))) {
          await this.markFailed(entry, refusal("Fallback PUT at destination", put.status));
          return;
        }
        const removed = await client.delete(oldHref);
        if (!removed.ok && removed.status !== 404) {
          await this.markFailed(entry, refusal("Fallback DELETE of the source", removed.status));
          return;
        }
      } else if ((await client.getEtag(destUrl)) === null) {
        await this.markFailed(entry, {
          text: "MOVE unsupported and the source object could not be re-read",
          errorClass: "server_refused",
        });
        return;
      }
    } else if (moveResult.status === 404) {
      // The source is gone. Either an earlier move in the same batch already carried the
      // object here (A->B->C captures A as the source twice), or the server removed it --
      // in which case the server wins and the row is tombstoned.
      await this.requireServer(entry);
      const there = await client.getEtag(destUrl);
      if (there === null) {
        const notification = await this.notification(entry, {
          text: "The object no longer exists on the server",
          errorClass: "not_found",
        });
        await this.settleConflict(entry, notification, object.id, { deleted_at: new Date() });
        return;
      }
    } else if (!moveResult.ok) {
      await this.markFailed(entry, refusal("MOVE", moveResult.status));
      return;
    }

    const etag = await client.getEtag(destUrl);
    await withSyncWriter(this.db, async (trx) => {
      await claimHref(trx, object.id, object.collection_id, destination.href_hash);
      await trx
        .updateTable("dav_objects")
        .set({ ...destination, etag })
        .where("id", "=", object.id)
        .execute();
      await this.markCompleted(entry, trx);
    });
  }

  private async processDelete(
    client: DavClient,
    seal: AccountSeal,
    entry: QueueEntry,
  ): Promise<void> {
    const href = seal.openHex("dav_object.href", entry.payload.href);
    if (!href) {
      // Nothing was ever created on the server for this row -- deleting locally is enough.
      await this.markCompleted(entry);
      return;
    }
    const etag = entry.payload.etag as string | undefined;
    const result = await client.delete(href, etag);
    if (result.status === 412 && entry.object_id) {
      // Changed on the server since the consumer last saw it: the server's version comes
      // back into the row, un-tombstoned, and the consumer is told its delete did not land.
      const notification = await this.notification(entry, {
        text: "The server had a newer version; the delete was discarded",
        errorClass: "conflict",
      });
      const object = await this.db
        .selectFrom("dav_objects")
        .select("kind")
        .where("id", "=", entry.object_id)
        .executeTakeFirst();
      const copy =
        object && (await this.serverCopy(client, seal, href, object.kind as CollectionKind));
      await this.settleConflict(entry, notification, entry.object_id, copy ?? null);
      return;
    }
    if (!result.ok && result.status !== 404) {
      await this.markFailed(entry, refusal("DELETE", result.status));
      return;
    }
    if (result.status === 404) await this.requireServer(entry);
    await this.markCompleted(entry);
  }

  private async processMkcol(
    client: DavClient,
    seal: AccountSeal,
    entry: QueueEntry,
  ): Promise<void> {
    if (!entry.collection_id) {
      await this.markDead(entry, {
        text: "mkcol entry carries no collection_id",
        errorClass: "internal",
      });
      return;
    }
    const collection = await this.db
      .selectFrom("dav_collections")
      .select(["id", "account_id", "kind", "slug", "display_name", "href"])
      .where("id", "=", entry.collection_id)
      .executeTakeFirst();
    if (!collection) {
      await this.markDead(entry, { text: "Collection row is gone", errorClass: "not_found" });
      return;
    }
    if (collection.href) {
      await this.markCompleted(entry);
      return;
    }

    const account = await this.db
      .selectFrom("dav_accounts")
      .select("discovered")
      .where("id", "=", collection.account_id)
      .executeTakeFirst();
    const homes = seal.openJson<DiscoveredHomes>(
      "dav_account.discovered",
      account?.discovered ?? null,
    );
    const home =
      collection.kind === "calendar" ? homes?.calendar_home_url : homes?.addressbook_home_url;
    if (!home) {
      await this.markFailed(entry, {
        text: "No home collection URL discovered yet for this account",
        errorClass: "not_found",
      });
      return;
    }

    const slug = seal.openText("dav_collection.slug", collection.slug);
    const url = joinHref(home, `${slug}/`);
    const displayName =
      seal.openText("dav_collection.display_name", collection.display_name) ?? slug;
    const landed = {
      href: seal.sealText("dav_collection.href", url),
      href_hash: seal.hash("dav_collection.href", url),
    };
    const result =
      collection.kind === "calendar"
        ? await client.mkcalendar(url, displayName)
        : await client.mkAddressbook(url, displayName);

    if (!result.ok) {
      // 405 (sabre) or 409 (Radicale) is what "already exists" looks like, but 409 is also
      // "parent missing" -- only adopt what is actually there.
      const exists = (result.status === 405 || result.status === 409) && (await client.exists(url));
      if (!exists) {
        await this.markFailed(entry, refusal("Collection create", result.status));
        return;
      }
    }

    await withSyncWriter(this.db, async (trx) => {
      // Discovery may have mirrored this href as its own row between the server accepting
      // the MKCOL and this write; fold that row into the consumer's rather than keeping two.
      const duplicate = await trx
        .selectFrom("dav_collections")
        .select("id")
        .where("account_id", "=", collection.account_id)
        .where("href_hash", "=", landed.href_hash)
        .where("deleted_at", "is", null)
        .where("id", "!=", collection.id)
        .executeTakeFirst();
      if (duplicate) {
        await trx
          .updateTable("dav_objects")
          .set({ collection_id: collection.id })
          .where("collection_id", "=", duplicate.id)
          .execute();
        await trx.deleteFrom("dav_collections").where("id", "=", duplicate.id).execute();
      }
      await trx
        .updateTable("dav_collections")
        .set(landed)
        .where("id", "=", collection.id)
        .execute();
    });
    await this.markCompleted(entry);
  }

  private async processProppatch(
    client: DavClient,
    seal: AccountSeal,
    entry: QueueEntry,
  ): Promise<void> {
    if (!entry.collection_id) {
      await this.markDead(entry, {
        text: "proppatch entry carries no collection_id",
        errorClass: "internal",
      });
      return;
    }
    const collection = await this.db
      .selectFrom("dav_collections")
      .select(["href", "kind"])
      .where("id", "=", entry.collection_id)
      .executeTakeFirst();
    const href = seal.openText("dav_collection.href", collection?.href ?? null);
    if (!collection || !href) {
      await this.awaitCollection(entry);
      return;
    }
    // The payload holds what the consumer wrote at the time; the row may since have been
    // refreshed from the server by reconciliation.
    const result = await client.proppatch(href, collection.kind as CollectionKind, {
      displayName: seal.openHex("dav_collection.display_name", entry.payload.display_name),
      color: entry.payload.color as string | null | undefined,
      description: seal.openHex("dav_collection.description", entry.payload.description),
    });
    if (!result.ok) {
      await this.markFailed(entry, refusal("PROPPATCH", result.status));
      return;
    }
    await this.markCompleted(entry);
  }

  private async processRmcol(
    client: DavClient,
    seal: AccountSeal,
    entry: QueueEntry,
  ): Promise<void> {
    const href = seal.openHex("dav_collection.href", entry.payload.href);
    if (!href) {
      await this.markCompleted(entry);
      return;
    }
    const result = await client.removeCollection(href);
    if (!result.ok && result.status !== 404) {
      await this.markFailed(entry, refusal("Collection delete", result.status));
      return;
    }
    if (result.status === 404) await this.requireServer(entry);
    if (entry.collection_id) {
      await withSyncWriter(
        this.db,
        (trx) =>
          trx
            .updateTable("dav_objects")
            .set({ deleted_at: new Date() })
            .where("collection_id", "=", entry.collection_id as string)
            .where("deleted_at", "is", null)
            .execute(),
        { backfill: true },
      );
    }
    await this.markCompleted(entry);
  }

  private async getCollection(
    seal: AccountSeal,
    collectionId: string,
  ): Promise<{ href: string | null } | null> {
    const row = await this.db
      .selectFrom("dav_collections")
      .select("href")
      .where("id", "=", collectionId)
      .executeTakeFirst();
    return row ? { href: seal.openText("dav_collection.href", row.href) } : null;
  }

  private async markCompleted(entry: QueueEntry, db: Kysely<Database> = this.db): Promise<void> {
    await db
      .updateTable("dav_sync_queue")
      .set({ status: "completed", processed_at: new Date(), error: null, error_class: null })
      .where("id", "=", entry.id)
      .execute();
  }

  private errorColumns(entry: QueueEntry, failure: Failure) {
    return {
      error: this.seal(entry.account_id).sealText("dav_sync_queue.error", failure.text),
      error_class: failure.errorClass,
    };
  }

  /**
   * Throws {@link ServerAway} unless the server answers for the account at this moment. Asked
   * before a refusal counts, and before a 404 is believed: a proxy whose server is gone gives
   * the same answer for everything.
   */
  private async requireServer(entry: QueueEntry): Promise<void> {
    const client = this.getClient(entry.account_id);
    if (!client) throw new ServerAway(null);
    try {
      const { principalUrl } = await discoverHomes(client);
      if (principalUrl) return;
    } catch (err) {
      throw new ServerAway(err);
    }
    throw new ServerAway(
      new OperationError("Could not discover current-user-principal", "not_found"),
    );
  }

  /** The entry's calendar or address book is not on the server: it waits for that one's own entry. */
  private async awaitCollection(entry: QueueEntry): Promise<void> {
    const creating = await this.db
      .selectFrom("dav_sync_queue")
      .select("id")
      .where("collection_id", "=", entry.collection_id)
      .where("action", "=", "mkcol")
      .where("status", "in", ["pending", "processing", "failed"])
      .limit(1)
      .executeTakeFirst();
    if (creating) await this.releaseClaims([entry.id], true);
    else await this.markDead(entry, NO_COLLECTION);
  }

  private async markFailed(entry: QueueEntry, failure: Failure): Promise<void> {
    await this.requireServer(entry);
    const errorColumns = this.errorColumns(entry, failure);
    const attempts = entry.attempts + 1;
    if (attempts >= entry.max_attempts) {
      await this.markDead(entry, failure);
      return;
    }
    const delay = computeDelay(attempts, {
      maxRetries: entry.max_attempts,
      baseDelay: 1_000,
      maxDelay: 300_000,
      jitter: true,
    });
    await this.db
      .updateTable("dav_sync_queue")
      .set({
        status: "failed",
        attempts,
        ...errorColumns,
        next_retry_at: new Date(Date.now() + delay),
      })
      .where("id", "=", entry.id)
      .execute();
  }

  /**
   * Entry and notification are one transaction. The row stays as the person left it, also one
   * that never reached the server: changing it queues a new attempt, removing it is enough to
   * be rid of it. Only a `superseded` one goes, because the server's own version of the same
   * entry is mirrored beside it.
   */
  private async markDead(
    entry: QueueEntry,
    failure: Failure,
    { superseded = false } = {},
  ): Promise<void> {
    const errorColumns = this.errorColumns(entry, failure);
    const notification = await this.notification(entry, failure);
    await withSyncWriter(this.db, async (trx) => {
      await trx
        .updateTable("dav_sync_queue")
        .set({
          status: "dead",
          attempts: entry.attempts + 1,
          ...errorColumns,
          processed_at: new Date(),
        })
        .where("id", "=", entry.id)
        .execute();

      if (superseded && entry.object_id) {
        await trx
          .updateTable("dav_objects")
          .set({ deleted_at: new Date() })
          .where("id", "=", entry.object_id)
          .where("href", "is", null)
          .execute();
      }
      await trx.insertInto("dav_notifications").values(notification).execute();
    });
    log.error(
      { entryId: entry.id, action: entry.action, class: failure.errorClass },
      "DAV outbound entry dead-lettered",
    );
  }

  /** Sealed before what it reports is done, so that the keys going away cannot swallow it. */
  private async notification(entry: QueueEntry, failure: Failure) {
    const seal = this.seal(entry.account_id);
    const summary = await this.nameOf(seal, entry);
    return {
      account_id: entry.account_id,
      action: entry.action,
      collection_id: sql<string>`(SELECT id FROM dav_collections WHERE id = ${entry.collection_id}::uuid)`,
      object_id: sql<string>`(SELECT id FROM dav_objects WHERE id = ${entry.object_id}::uuid)`,
      error: seal.sealText("dav_notification.error", failure.text),
      error_class: failure.errorClass,
      detail: seal.sealJson("dav_notification.detail", {
        attempted: attempted(seal, entry),
        attempts: entry.attempts + 1,
        summary,
      }),
    };
  }

  /** What the person calls the thing an entry is about: an event's title, a contact's name. */
  private async nameOf(seal: AccountSeal, entry: QueueEntry): Promise<string | null> {
    if (entry.object_id) {
      const object = await this.db
        .selectFrom("dav_objects")
        .select(["data", "kind"])
        .where("id", "=", entry.object_id)
        .executeTakeFirst();
      if (!object) return null;
      const data = seal.openText("dav_object.data", object.data);
      return parseObject(data, object.kind as CollectionKind).summary;
    }
    const collection = await this.db
      .selectFrom("dav_collections")
      .select("display_name")
      .where("id", "=", entry.collection_id)
      .executeTakeFirst();
    return seal.openText("dav_collection.display_name", collection?.display_name ?? null);
  }
}

/** An entry's payload with its sealed parts opened. */
function attempted(seal: AccountSeal, entry: QueueEntry): Record<string, unknown> {
  const domains: Record<string, Domain> = SEALED_PAYLOADS.dav_sync_queue(entry.action);
  return Object.fromEntries(
    Object.entries(entry.payload).map(([name, value]) => [
      name,
      name in domains ? seal.openHex(domains[name], value) : value,
    ]),
  );
}

/**
 * Remove any other row already holding `(collection_id, href_hash)` -- an inbound sync that ran
 * between the server accepting a write and this write-back mirrors the same resource as a
 * second row, and the partial unique index would otherwise refuse the write-back forever.
 */
async function claimHref(
  trx: Kysely<Database>,
  objectId: string,
  collectionId: string,
  hrefHash: Buffer,
): Promise<void> {
  await trx
    .deleteFrom("dav_objects")
    .where("collection_id", "=", collectionId)
    .where("href_hash", "=", hrefHash)
    .where("id", "!=", objectId)
    .execute();
}
