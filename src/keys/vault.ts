import type { Kysely } from "kysely";
import { sql } from "kysely";
import type { Subscriber } from "pg-listen";
import { createPgListener } from "../db/listener.js";
import type { Database } from "../db/schema.js";
import { type SealKey, sealKeyFromSecrets } from "../seal/codec.js";
import { createLogger } from "../util/logger.js";
import { AccountSeal, type KeyRing, LockedError, type RingSource } from "./account-seal.js";
import { type HolderVersion, type KeyService, OutdatedError } from "./keeper-client.js";
import { forgetSecret, keepSecret } from "./secret-memory.js";

const log = createLogger("key-vault");

/** How often a version is read again when the keeper calls it outdated. */
const OUTDATED_RETRIES = 3;

interface StoredKey {
  purpose: "seal" | "lookup";
  key_id: Buffer | null;
  wrap_id: string;
  wrapped: Buffer;
  retired_at: Date | null;
}

/** One account's key rows with the version they are wrapped under, read in one statement. */
interface StoredRing extends HolderVersion {
  keys: StoredKey[];
}

interface HeldRing extends KeyRing {
  fingerprint: string;
  version: string;
}

function versionOf({ holderId, generation, keyId }: HolderVersion): string {
  return JSON.stringify([holderId, generation, keyId]);
}

/** Changes with everything a held ring was made from. */
function fingerprintOf(stored: StoredRing): string {
  const keys = stored.keys.map((k) => `${k.wrap_id}${k.retired_at ? "-" : "+"}`).sort();
  return JSON.stringify([versionOf(stored), keys]);
}

function wipe(ring: KeyRing): void {
  forgetSecret(ring.current.blindKey);
  for (const key of ring.byId.values()) forgetSecret(key.valueKey);
}

/**
 * The account keys this process holds, in memory only.
 *
 * An account's keys are fetched when its sync starts, and again whenever the version of its
 * person's key or its own set of keys changes in the database. They are dropped in two cases
 * only: the version changed and the keeper says that nobody is unlocked under the new one, or
 * the account or its person is gone. A person who is locked is asked about again on every
 * tick; whoever waits for them goes on by itself.
 *
 * A keeper that lost its keys or cannot be reached therefore stops nothing: mail keeps
 * arriving with nobody online.
 */
export class KeyVault implements RingSource {
  /** Accounts whose sync runs or waits. Keys arriving for any other are not kept. */
  private readonly inUse = new Set<string>();
  private readonly held = new Map<string, HeldRing>();
  private readonly epochs = new Map<string, number>();
  /** Accounts somebody waits for, with what to call once their keys are here. */
  private readonly waiting = new Map<string, Set<() => void>>();
  private readonly lost = new Map<string, () => void>();
  private readonly listeners: ((accountId: string) => void)[] = [];
  private subscriber: Subscriber | null = null;
  private timer: ReturnType<typeof setInterval> | null = null;
  private ticking: Promise<void> | null = null;
  private tickAgain = false;
  private stopped = false;

  constructor(
    private readonly db: Kysely<Database>,
    private readonly service: KeyService,
  ) {}

  /** Watch the database for changed keys and ask the keeper for locked people every `pollMs`. */
  async start(databaseUrl: string, pollMs: number): Promise<void> {
    this.subscriber = await createPgListener(databaseUrl);
    await this.subscriber.connect();
    this.subscriber.notifications.on("postimap_keys", () => void this.tick());
    await this.subscriber.listenTo("postimap_keys");
    this.timer = setInterval(() => void this.tick(), pollMs);
  }

  async stop(): Promise<void> {
    this.stopped = true;
    if (this.timer) clearInterval(this.timer);
    this.timer = null;
    const subscriber = this.subscriber;
    this.subscriber = null;
    await subscriber?.close().catch(() => {});
    await this.ticking;
    for (const ring of this.held.values()) wipe(ring);
    this.held.clear();
    this.waiting.clear();
  }

  ring(accountId: string): KeyRing | null {
    return this.held.get(accountId) ?? null;
  }

  epoch(accountId: string): number {
    return this.epochs.get(accountId) ?? 0;
  }

  readonly seal = (accountId: string): AccountSeal => new AccountSeal(accountId, this);

  /** How many accounts wait for their person to unlock. */
  get waitingCount(): number {
    return this.waiting.size;
  }

  /** Called with an account's id each time a set of keys for it arrives. */
  onArrival(listener: (accountId: string) => void): void {
    this.listeners.push(listener);
  }

  /** Called when the keys of an account in use are dropped. One listener per account. */
  onLoss(accountId: string, listener: () => void): void {
    this.lost.set(accountId, listener);
  }

  /** The account is no longer in use: forget its keys. */
  release(accountId: string): void {
    this.inUse.delete(accountId);
    this.lost.delete(accountId);
    this.waiting.delete(accountId);
    this.drop(accountId);
  }

  /** Fetch an account's keys unless they are held. @throws LockedError */
  async acquire(accountId: string): Promise<AccountSeal> {
    this.inUse.add(accountId);
    if (!this.held.has(accountId)) await this.fetch(accountId);
    return this.seal(accountId);
  }

  /** Resolves once the account's keys are held; never when it is released before. */
  whenHeld(accountId: string): Promise<void> {
    if (this.held.has(accountId)) return Promise.resolve();
    return new Promise((resolve) => {
      const waiters = this.waiting.get(accountId) ?? new Set();
      waiters.add(resolve);
      this.waiting.set(accountId, waiters);
    });
  }

  /** Compare what is held with the database and look for people who have unlocked. */
  tick(): Promise<void> {
    if (this.ticking) {
      this.tickAgain = true;
      return this.ticking;
    }
    this.ticking = (async () => {
      do {
        this.tickAgain = false;
        try {
          await this.refreshChanged();
          await this.fetchUnlocked();
        } catch (err) {
          log.error({ err }, "Could not compare the held keys with the database");
        }
      } while (this.tickAgain && !this.stopped);
    })().finally(() => {
      this.ticking = null;
    });
    return this.ticking;
  }

  private async refreshChanged(): Promise<void> {
    if (this.held.size === 0) return;
    const stored = await this.read([...this.held.keys()]);
    const changed: [string, HeldRing, StoredRing][] = [];
    for (const [accountId, ring] of [...this.held]) {
      const now = stored.get(accountId);
      if (!now) this.lose(accountId, "The account's keys are gone from the database");
      else if (fingerprintOf(now) !== ring.fingerprint) changed.push([accountId, ring, now]);
    }
    if (changed.length === 0 || this.stopped) return;

    const { open, known } = await this.service.unlocked(changed.map(([, , now]) => now));
    for (const [accountId, ring, now] of changed) {
      if (this.stopped) return;
      if (open.has(now.holderId)) {
        if (await this.tryFetch(accountId)) {
          log.info({ accountId }, "The account's keys changed and were fetched again");
        }
      } else if (known && ring.version !== versionOf(now)) {
        this.lose(accountId, "The person's key changed and nobody is unlocked under the new one");
      }
    }
  }

  /** Drop the keys of an account in use and tell it. */
  private lose(accountId: string, why: string): void {
    log.warn({ accountId }, why);
    this.drop(accountId);
    this.lost.get(accountId)?.();
  }

  private async fetchUnlocked(): Promise<void> {
    if (this.waiting.size === 0 || this.stopped) return;
    const stored = await this.read([...this.waiting.keys()]);
    if (stored.size === 0) return;
    const holders = new Map([...stored.values()].map((ring) => [ring.holderId, ring]));
    const { open } = await this.service.unlocked([...holders.values()]);
    for (const [accountId, ring] of stored) {
      if (this.stopped || !open.has(ring.holderId)) continue;
      await this.tryFetch(accountId);
    }
  }

  /** What is held stays held when it fails; the next tick asks again. */
  private async tryFetch(accountId: string): Promise<boolean> {
    try {
      await this.fetch(accountId);
      return true;
    } catch (err) {
      if (!(err instanceof LockedError)) log.error({ err, accountId }, "Fetching keys failed");
      return false;
    }
  }

  private async fetch(accountId: string): Promise<void> {
    for (let attempt = 0; ; attempt++) {
      const stored = (await this.read([accountId])).get(accountId);
      if (!stored) throw new LockedError("incomplete");
      try {
        const secrets = await this.service.keys(
          stored,
          stored.keys.map((key) => ({ id: key.wrap_id, wrapped: key.wrapped })),
        );
        this.hold(accountId, stored, secrets);
        return;
      } catch (err) {
        if (!(err instanceof OutdatedError)) throw err;
        if (attempt >= OUTDATED_RETRIES) throw new LockedError("unreachable");
      }
    }
  }

  private hold(accountId: string, stored: StoredRing, secrets: Buffer[]): void {
    if (this.stopped || !this.inUse.has(accountId)) {
      for (const secret of secrets) secret.fill(0);
      throw new LockedError();
    }
    const lookup = secrets[stored.keys.findIndex((key) => key.purpose === "lookup")];
    let current: SealKey | undefined;
    let blindKey: Buffer | undefined;
    const byId = new Map<string, SealKey>();
    stored.keys.forEach((row, index) => {
      if (row.purpose !== "seal" || !row.key_id) return;
      const derived = sealKeyFromSecrets(row.key_id, secrets[index], lookup);
      blindKey ??= keepSecret(Buffer.from(derived.blindKey));
      derived.blindKey.fill(0);
      const key = { keyId: row.key_id, valueKey: keepSecret(derived.valueKey), blindKey };
      byId.set(row.key_id.toString("hex"), key);
      if (!row.retired_at) current = key;
    });
    for (const secret of secrets) secret.fill(0);

    const before = this.held.get(accountId);
    this.held.set(accountId, {
      current: current as SealKey,
      byId,
      fingerprint: fingerprintOf(stored),
      version: versionOf(stored),
    });
    if (before) wipe(before);

    const waiters = this.waiting.get(accountId);
    this.waiting.delete(accountId);
    for (const resolve of waiters ?? []) resolve();
    for (const listener of this.listeners) listener(accountId);
  }

  private drop(accountId: string): void {
    const ring = this.held.get(accountId);
    if (!ring) return;
    this.held.delete(accountId);
    this.epochs.set(accountId, this.epoch(accountId) + 1);
    wipe(ring);
  }

  /** The key rows of accounts that have both of their keys. */
  private async read(accountIds: string[]): Promise<Map<string, StoredRing>> {
    const { rows } = await sql<
      StoredKey & { account_id: string; holder_id: string; generation: string; holder_key: string }
    >`
      SELECT a.id AS account_id, h.id AS holder_id, h.generation, h.key_id AS holder_key,
             k.purpose, k.key_id, k.wrap_id, k.wrapped, k.retired_at
      FROM (SELECT id, key_holder_id FROM accounts UNION ALL
            SELECT id, key_holder_id FROM dav_accounts) a
      JOIN key_holders h ON h.id = a.key_holder_id
      JOIN account_keys k ON COALESCE(k.account_id, k.dav_account_id) = a.id
      WHERE a.id IN (${sql.join(accountIds.map((id) => sql`${id}::uuid`))})
      ORDER BY k.created_at, k.wrap_id
    `.execute(this.db);

    const rings = new Map<string, StoredRing>();
    for (const row of rows) {
      let ring = rings.get(row.account_id);
      if (!ring) {
        ring = {
          holderId: row.holder_id,
          generation: Number(row.generation),
          keyId: row.holder_key,
          keys: [],
        };
        rings.set(row.account_id, ring);
      }
      ring.keys.push(row);
    }
    for (const [accountId, ring] of rings) {
      const complete =
        ring.keys.some((k) => k.purpose === "seal" && !k.retired_at) &&
        ring.keys.some((k) => k.purpose === "lookup");
      if (complete) continue;
      rings.delete(accountId);
      log.error({ accountId }, "The account lacks its seal key or its lookup key");
    }
    return rings;
  }
}
