import { randomBytes, randomUUID } from "node:crypto";
import type { Kysely } from "kysely";
import type postgres from "postgres";
import type { Database } from "../../src/db/schema.js";
import { AccountSeal, type KeyRing, LockedError } from "../../src/keys/account-seal.js";
import {
  type HolderVersion,
  type KeyService,
  OutdatedError,
  type Unlocked,
  type WrappedKey,
} from "../../src/keys/keeper-client.js";
import { KeyVault } from "../../src/keys/vault.js";
import { type SealKey, sealKeyFromSecrets } from "../../src/seal/codec.js";

type Sql = postgres.Sql | postgres.TransactionSql;

/**
 * A key service in this process. "Wrapped" keys are random names for the secrets it
 * remembers, so the vault, the database rows and the version rule under test are the real
 * ones and only the cryptography between keeper and service is left out
 * (`tests/unit/keeper-client.test.ts` has that).
 */
export class TestKeyService implements KeyService {
  private readonly secrets = new Map<string, Buffer>();
  private readonly locked = new Set<string>();
  private readonly newest = new Map<string, number>();
  /** Nobody answers. */
  down = false;
  requests = 0;

  /** A new secret and what the database holds of it. */
  wrap(secret: Buffer = randomBytes(32)): { secret: Buffer; wrapped: Buffer } {
    const wrapped = randomBytes(48);
    this.secrets.set(wrapped.toString("hex"), Buffer.from(secret));
    return { secret, wrapped };
  }

  lock(holderId: string): void {
    this.locked.add(holderId);
  }

  unlock(holderId: string): void {
    this.locked.delete(holderId);
  }

  async keys(version: HolderVersion, wrapped: WrappedKey[]): Promise<Buffer[]> {
    this.requests++;
    if (this.down) throw new LockedError("unreachable");
    if (version.generation < (this.newest.get(version.holderId) ?? 0)) throw new OutdatedError();
    this.newest.set(version.holderId, version.generation);
    if (this.locked.has(version.holderId)) throw new LockedError();
    return wrapped.map(({ wrapped: bytes }) =>
      Buffer.from(this.secrets.get(bytes.toString("hex")) as Buffer),
    );
  }

  async unlocked(versions: HolderVersion[]): Promise<Unlocked> {
    if (this.down) return { open: new Set(), known: false };
    const open = new Set(versions.map((v) => v.holderId).filter((id) => !this.locked.has(id)));
    return { open, known: true };
  }
}

export const testKeys = new TestKeyService();

/** An account's keys as a test holds them, whatever the service under test may hold. */
class TestRing implements KeyRing {
  current!: SealKey;
  byId = new Map<string, SealKey>();

  constructor(readonly lookup: Buffer) {}

  add(keyId: Buffer, secret: Buffer): void {
    this.current = sealKeyFromSecrets(keyId, secret, this.lookup);
    this.byId.set(keyId.toString("hex"), this.current);
  }
}

const rings = new Map<string, TestRing>();

/** The consumer's side of an account's encryption, for writing and reading test rows. */
export function sealOf(accountId: string): AccountSeal {
  return new AccountSeal(accountId, { ring: (id) => rings.get(id) ?? null, epoch: () => 0 });
}

export async function insertKeyHolder(sql: Sql, holderId: string = randomUUID()): Promise<string> {
  await sql`
    INSERT INTO key_holders (id, generation, key_id) VALUES (${holderId}, 1, 'key-1')
    ON CONFLICT DO NOTHING`;
  return holderId;
}

type AccountTable = "accounts" | "dav_accounts";

function ownerColumn(table: AccountTable): string {
  return table === "accounts" ? "account_id" : "dav_account_id";
}

/** A new seal key of an account and its row. */
function newSealKey(accountId: string, table: AccountTable, ring: TestRing) {
  const { secret, wrapped } = testKeys.wrap();
  const keyId = randomBytes(8);
  ring.add(keyId, secret);
  return {
    [ownerColumn(table)]: accountId,
    purpose: "seal",
    key_id: keyId,
    wrap_id: `${accountId}/${keyId.toString("hex")}`,
    wrapped,
  };
}

/**
 * The keys of a new account. `sealOf` works from here on; the rows go in after the account's,
 * in the same transaction.
 */
export function makeAccountKeys(accountId: string, table: AccountTable = "accounts") {
  const ring = new TestRing(randomBytes(32));
  rings.set(accountId, ring);
  const seal = newSealKey(accountId, table, ring);
  const lookup = {
    [ownerColumn(table)]: accountId,
    purpose: "lookup",
    wrap_id: `${accountId}/lookup`,
    wrapped: testKeys.wrap(ring.lookup).wrapped,
  };
  return async (sql: Sql): Promise<void> => {
    await sql`INSERT INTO account_keys ${sql(seal)}`;
    await sql`INSERT INTO account_keys ${sql(lookup)}`;
  };
}

/** What a consumer does for "change all locks": retire the seal key and add a new one. */
export async function changeSealKey(
  sql: postgres.Sql,
  accountId: string,
  table: AccountTable = "accounts",
): Promise<void> {
  await sql.begin(async (tx) => {
    await tx`UPDATE account_keys SET retired_at = now()
             WHERE ${tx(ownerColumn(table))} = ${accountId} AND purpose = 'seal' AND retired_at IS NULL`;
    const ring = rings.get(accountId) as TestRing;
    await tx`INSERT INTO account_keys ${tx(newSealKey(accountId, table, ring))}`;
  });
}

/** What a consumer does when a person's key changes: a higher version, keys wrapped anew. */
export async function raiseGeneration(sql: postgres.Sql, holderId: string): Promise<void> {
  await sql`
    UPDATE key_holders SET generation = generation + 1, key_id = 'key-' || (generation + 1)
    WHERE id = ${holderId}`;
}

/** The service's own vault over the test's key service, with the account's keys held. */
export async function openVault(db: Kysely<Database>, ...accountIds: string[]): Promise<KeyVault> {
  const vault = new KeyVault(db, testKeys);
  for (const accountId of accountIds) await vault.acquire(accountId);
  return vault;
}
