import type { Kysely, QueryResult, RawBuilder } from "kysely";
import { sql } from "kysely";
import type { Database } from "../db/schema.js";
import { SEALED_PAYLOADS, SEALED_TABLES, type SealedTable } from "../db/sealed-tables.js";
import { withSyncWriter } from "../db/writer.js";
import { createLogger } from "../util/logger.js";
import { type AccountSeal, type Domain, LockedError } from "./account-seal.js";
import type { KeyVault } from "./vault.js";

const log = createLogger("reseal");

const PAGE = 200;
/** How often accounts with a retired key are looked at again. */
const RECHECK_MS = 10 * 60_000;
/** Between two clean passes: a value sealed just before the change is written by then. */
const SETTLE_MS = 30_000;

/** A sealed value's bytes before its key id, in hex as queue payloads carry it. */
const PREFIX_HEX = "a55e01";

interface RetiredKey {
  id: string;
  key_id: Buffer;
  resealed_at: Date | null;
}

/**
 * Moves an account's stored values from a retired seal key to the current one ("change all
 * locks"), then says so in `account_keys.resealed_at`.
 *
 * Runs in the background beside the sync. Each row is moved in a transaction of its own that
 * locks it, so a write by anybody else comes before or after and is never overwritten. The
 * job keeps no position: what still names a retired key is what is left to do, so it goes on
 * where it was after a restart, a lock, or another change of keys.
 */
export class ResealJob {
  private readonly queue = new Set<string>();
  private running: Promise<void> | null = null;
  private timer: ReturnType<typeof setInterval> | null = null;
  private stopped = false;
  private wakeSettling: (() => void) | null = null;

  constructor(
    private readonly db: Kysely<Database>,
    private readonly vault: KeyVault,
    private readonly settleMs = SETTLE_MS,
  ) {}

  start(): void {
    this.vault.onArrival((accountId) => this.enqueue(accountId));
    this.timer = setInterval(() => {
      this.recheck().catch((err) => log.error({ err }, "Looking for retired keys failed"));
    }, RECHECK_MS);
  }

  async stop(): Promise<void> {
    this.stopped = true;
    if (this.timer) clearInterval(this.timer);
    this.wakeSettling?.();
    await this.running;
  }

  private async recheck(): Promise<void> {
    const rows = await this.db
      .selectFrom("account_keys")
      .select(["account_id", "dav_account_id"])
      .where("retired_at", "is not", null)
      .execute();
    for (const row of rows) this.enqueue((row.account_id ?? row.dav_account_id) as string);
  }

  private enqueue(accountId: string): void {
    this.queue.add(accountId);
    this.running ??= this.drain().finally(() => {
      this.running = null;
    });
  }

  private async drain(): Promise<void> {
    for (const accountId of this.queue) {
      this.queue.delete(accountId);
      if (this.stopped) return;
      try {
        await this.run(accountId);
      } catch (err) {
        // Goes on by itself when the keys are back: their arrival enqueues the account.
        if (err instanceof LockedError) continue;
        log.error({ err, accountId }, "Moving values to a new key failed, trying again later");
      }
    }
  }

  /** One account, to the end. */
  async run(accountId: string): Promise<void> {
    const seal = this.vault.seal(accountId);
    const retired = await this.retiredKeys(accountId);
    if (retired.length === 0 || !seal.available) return;

    let moved = await this.pass(seal, retired);
    if (retired.some((key) => !key.resealed_at)) {
      await this.settle();
      moved += await this.pass(seal, retired);
    }
    if (this.stopped) return;

    const done = await sql<{ id: string }>`
      UPDATE account_keys SET resealed_at = now()
      WHERE id IN (${sql.join(retired.map((key) => sql`${key.id}::uuid`))})
        AND resealed_at IS NULL
        AND NOT seal_key_in_use(${accountId}::uuid, key_id)
      RETURNING id
    `.execute(this.db);
    log.info({ accountId, moved, keysFinished: done.rows.length }, "Values moved to the new key");
  }

  private async settle(): Promise<void> {
    if (this.stopped) return;
    await new Promise<void>((resolve) => {
      const timer = setTimeout(resolve, this.settleMs);
      this.wakeSettling = () => {
        clearTimeout(timer);
        resolve();
      };
    });
    this.wakeSettling = null;
  }

  private async retiredKeys(accountId: string): Promise<RetiredKey[]> {
    const { rows } = await sql<RetiredKey>`
      SELECT id, key_id, resealed_at FROM account_keys
      WHERE COALESCE(account_id, dav_account_id) = ${accountId}::uuid AND retired_at IS NOT NULL
    `.execute(this.db);
    return rows;
  }

  /** Every value naming one of `retired`, table by table. Returns how many rows were moved. */
  private async pass(seal: AccountSeal, retired: RetiredKey[]): Promise<number> {
    const ids = retired.map((key) => key.key_id);
    let moved = 0;
    for (const table of SEALED_TABLES) {
      const columns = Object.keys(table.columns);
      const names = sql.join(
        columns.map((column) => sql`substring(t.${sql.ref(column)} FROM 4 FOR 8)`),
      );
      const names_retired = sql.join(
        ids.map((id) => sql`${id}::bytea IN (${names})`),
        sql` OR `,
      );
      moved += await this.walk(seal, table, names_retired, (row, trx) =>
        this.moveRow(seal, table, columns, ids, row, trx),
      );
    }
    for (const table of ["sync_queue", "dav_sync_queue"] as const) {
      const named = sql.join(
        ids.map((id) => sql`position(${PREFIX_HEX + id.toString("hex")} IN t.payload::text) > 0`),
        sql` OR `,
      );
      const source = { table, key: "id", owner: (id: string) => `t.account_id = ${id}` };
      moved += await this.walk(seal, source, named, (row, trx) =>
        this.movePayload(seal, table, ids, row, trx),
      );
    }
    return moved;
  }

  /** Calls `move` for each matching row in the order of the primary key, one transaction each. */
  private async walk(
    seal: AccountSeal,
    { table, key, owner }: Pick<SealedTable, "table" | "key" | "owner">,
    predicate: ReturnType<typeof sql.join>,
    move: (key: string, trx: Kysely<Database>) => Promise<void>,
  ): Promise<number> {
    let moved = 0;
    let last: string | null = null;
    while (!this.stopped) {
      const after: RawBuilder<unknown> =
        last === null ? sql`true` : sql`t.${sql.ref(key)} > ${last}`;
      const { rows }: QueryResult<{ key: string }> = await sql<{ key: string }>`
        SELECT t.${sql.ref(key)} AS key FROM ${sql.table(table)} t
        WHERE ${sql.raw(owner(`'${seal.accountId}'::uuid`))} AND (${predicate}) AND ${after}
        ORDER BY t.${sql.ref(key)} LIMIT ${sql.lit(PAGE)}
      `.execute(this.db);
      for (const row of rows) {
        if (this.stopped) return moved;
        await withSyncWriter(this.db, (trx) => move(row.key, trx), { rekey: true });
        moved++;
      }
      if (rows.length < PAGE) return moved;
      last = rows[rows.length - 1].key;
    }
    return moved;
  }

  private async moveRow(
    seal: AccountSeal,
    { table, key, columns: domains }: SealedTable,
    columns: string[],
    retired: Buffer[],
    row: string,
    trx: Kysely<Database>,
  ): Promise<void> {
    const { rows } = await sql<Record<string, Buffer | null>>`
      SELECT ${sql.join(columns.map((column) => sql.ref(column)))} FROM ${sql.table(table)}
      WHERE ${sql.ref(key)} = ${row} FOR UPDATE
    `.execute(trx);
    if (rows.length === 0) return;
    const changes = columns.flatMap((column) => {
      const value = rows[0][column];
      if (!value || !retired.some((id) => id.equals(value.subarray(3, 11)))) return [];
      const domain = domains[column];
      return [sql`${sql.ref(column)} = ${seal.seal(domain, seal.open(domain, value))}`];
    });
    if (changes.length === 0) return;
    await sql`
      UPDATE ${sql.table(table)} SET ${sql.join(changes)} WHERE ${sql.ref(key)} = ${row}
    `.execute(trx);
  }

  private async movePayload(
    seal: AccountSeal,
    table: "sync_queue" | "dav_sync_queue",
    retired: Buffer[],
    row: string,
    trx: Kysely<Database>,
  ): Promise<void> {
    const { rows } = await sql<{ action: string; payload: Record<string, unknown> }>`
      SELECT action, payload FROM ${sql.table(table)} WHERE id = ${row} FOR UPDATE
    `.execute(trx);
    if (rows.length === 0) return;
    const domains: Record<string, Domain> = SEALED_PAYLOADS[table](rows[0].action);
    const payload = Object.fromEntries(
      Object.entries(rows[0].payload).map(([name, value]) => {
        const domain = domains[name];
        if (!domain || typeof value !== "string") return [name, value];
        const sealed = Buffer.from(value, "hex");
        if (!retired.some((id) => id.equals(sealed.subarray(3, 11)))) return [name, value];
        return [name, seal.seal(domain, seal.open(domain, sealed)).toString("hex")];
      }),
    );
    await sql`
      UPDATE ${sql.table(table)} SET payload = ${JSON.stringify(payload)}::text::jsonb WHERE id = ${row}
    `.execute(trx);
  }
}
