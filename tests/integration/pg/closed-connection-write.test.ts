import { sql } from "kysely";
import { afterEach, describe, expect, test } from "vitest";
import { createDatabase, type DatabaseBounds } from "../../../src/db/connection.js";
import { type PgRelay, startPgRelay } from "../../setup/tcp-relay.js";

const BOUNDS: DatabaseBounds = {
  connectTimeoutSeconds: 2,
  acquireTimeoutSeconds: 5,
  idleTimeoutSeconds: 1,
  maxLifetimeSeconds: 600,
  queryTimeoutSeconds: 2,
};

function resolveAfter<T>(ms: number, value: T): Promise<T> {
  return new Promise((resolve) => setTimeout(() => resolve(value), ms));
}

let relay: PgRelay | undefined;

afterEach(async () => {
  process.setUncaughtExceptionCaptureCallback(null);
  await relay?.close();
  relay = undefined;
});

describe("a transaction's connection closing between two of its statements", () => {
  test("the next statement rejects, nothing is thrown outside a promise, and the pool recovers", async () => {
    relay = await startPgRelay();
    const db = createDatabase(relay.url, undefined, BOUNDS);
    const uncaught: unknown[] = [];
    process.setUncaughtExceptionCaptureCallback((err) => uncaught.push(err));

    const cut = relay.cut;
    const transaction = db.transaction().execute(async (trx) => {
      await sql`SELECT 1`.execute(trx);
      cut();
      await resolveAfter(300, undefined);
      await sql`SELECT 1`.execute(trx);
    });

    const outcome = await Promise.race([
      transaction.then(
        () => "committed",
        () => "rejected",
      ),
      resolveAfter(10_000, "hung"),
    ]);
    expect(outcome).toBe("rejected");
    expect(uncaught).toEqual([]);

    const { rows } = await sql<{ one: number }>`SELECT 1 AS one`.execute(db);
    expect(rows).toEqual([{ one: 1 }]);

    await Promise.race([db.destroy(), resolveAfter(5_000, undefined)]);
  }, 30_000);
});
