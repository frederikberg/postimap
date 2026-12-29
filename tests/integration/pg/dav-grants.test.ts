import { randomUUID } from "node:crypto";
import type postgres from "postgres";
import { afterAll, beforeAll, beforeEach, describe, expect, test } from "vitest";
import {
  connectPg,
  createTestSchema,
  dropTestSchema,
  truncateAll,
} from "../../setup/pg-helpers.js";
import { insertDavAccount, sealRow } from "../../setup/sealed-fixtures.js";
import { sealOf } from "../../setup/test-keys.js";

let pgSql: postgres.Sql;
let schema: string;
let davAccountId: string;
let davCollectionId: string;
let davObjectId: string;

beforeAll(async () => {
  const bootstrapSql = connectPg();
  schema = await createTestSchema(bootstrapSql);
  await bootstrapSql.end();
  pgSql = connectPg(schema);
  await pgSql`GRANT postimap_app TO CURRENT_USER`;
});

afterAll(async () => {
  if (pgSql && schema) {
    await dropTestSchema(pgSql, schema);
    await pgSql.end();
  }
});

beforeEach(async () => {
  await truncateAll(pgSql);

  davAccountId = randomUUID();
  davCollectionId = randomUUID();
  davObjectId = randomUUID();

  await insertDavAccount(pgSql, { id: davAccountId, is_active: true, state: "active" });
  await pgSql`INSERT INTO dav_collections ${pgSql(sealRow("dav_collections", { id: davCollectionId, account_id: davAccountId, kind: "calendar", href: "https://dav.example.org/u/cal/", slug: "cal", display_name: "Cal" }))}`;
  await pgSql`INSERT INTO dav_objects ${pgSql(sealRow("dav_objects", { id: davObjectId, account_id: davAccountId, collection_id: davCollectionId, href: "https://dav.example.org/u/cal/evt-1.ics", etag: '"etag1"', kind: "calendar", data: "BEGIN:VCALENDAR\r\nEND:VCALENDAR\r\n", uid: "evt-1" }))}`;
});

/** Runs `fn` as postimap_app; always rolls back so attempts never persist. */
async function asAppRole<T>(fn: (tx: postgres.TransactionSql) => Promise<T>): Promise<T> {
  let captured: T;
  await pgSql
    .begin(async (tx) => {
      await tx`SET LOCAL ROLE postimap_app`;
      captured = await fn(tx);
      throw new Error("rollback-after-probe");
    })
    .catch((err) => {
      if (!(err instanceof Error) || err.message !== "rollback-after-probe") throw err;
    });
  // biome-ignore lint/style/noNonNullAssertion: always assigned before the sentinel throw
  return captured!;
}

describe("postimap_app grants: DAV allowed writes", () => {
  test("can SELECT every DAV table except dav_sync_queue", async () => {
    await asAppRole(async (tx) => {
      await expect(tx`SELECT * FROM dav_accounts`).resolves.toBeDefined();
      await expect(tx`SELECT * FROM dav_collections`).resolves.toBeDefined();
      await expect(tx`SELECT * FROM dav_objects`).resolves.toBeDefined();
      await expect(tx`SELECT * FROM dav_notifications`).resolves.toBeDefined();
    });
  });

  test("can INSERT a new DAV account with the documented insert surface", async () => {
    await asAppRole(async (tx) => {
      await expect(insertDavAccount(tx, { is_active: true })).resolves.toBeDefined();
    });
  });

  test("can UPDATE the granted dav_accounts columns", async () => {
    await asAppRole(async (tx) => {
      await expect(
        tx`UPDATE dav_accounts SET name = ${sealOf(davAccountId).sealText("dav_account.name", "renamed")}, is_active = false WHERE id = ${davAccountId}`,
      ).resolves.toBeDefined();
    });
  });

  test("can DELETE a DAV account, and the cascade takes its collections/objects with it", async () => {
    await asAppRole(async (tx) => {
      await expect(tx`DELETE FROM dav_accounts WHERE id = ${davAccountId}`).resolves.toBeDefined();
      const [collections] =
        await tx`SELECT count(*)::int AS n FROM dav_collections WHERE id = ${davCollectionId}`;
      const [objects] =
        await tx`SELECT count(*)::int AS n FROM dav_objects WHERE id = ${davObjectId}`;
      expect(collections.n).toBe(0);
      expect(objects.n).toBe(0);
    });
  });

  test("can INSERT a new collection with the documented insert surface", async () => {
    await asAppRole(async (tx) => {
      await expect(
        tx`INSERT INTO dav_collections ${tx(sealRow("dav_collections", { id: randomUUID(), account_id: davAccountId, kind: "calendar", slug: "work", display_name: "Work", color: "#ff0000", description: "desc" }))}`,
      ).resolves.toBeDefined();
    });
  });

  test("can UPDATE the granted dav_collections columns", async () => {
    await asAppRole(async (tx) => {
      await expect(
        tx`UPDATE dav_collections SET display_name = ${sealOf(davAccountId).sealText("dav_collection.display_name", "renamed")}, color = '#000', description = ${sealOf(davAccountId).sealText("dav_collection.description", "renamed")}, deleted_at = now() WHERE id = ${davCollectionId}`,
      ).resolves.toBeDefined();
    });
  });

  test("can INSERT a new object with only account_id/collection_id/data", async () => {
    await asAppRole(async (tx) => {
      await expect(
        tx`INSERT INTO dav_objects ${tx(sealRow("dav_objects", { id: randomUUID(), account_id: davAccountId, collection_id: davCollectionId, data: "BEGIN:VCALENDAR\r\nEND:VCALENDAR\r\n" }))}`,
      ).resolves.toBeDefined();
    });
  });

  test("can UPDATE the granted dav_objects columns (data, collection_id, deleted_at)", async () => {
    await asAppRole(async (tx) => {
      await expect(
        tx`
          UPDATE dav_objects SET data = ${sealOf(davAccountId).sealText("dav_object.data", "x")},
            data_digest = ${sealOf(davAccountId).digest("dav_object.data", "x")},
            collection_id = ${davCollectionId}, deleted_at = now()
          WHERE id = ${davObjectId}
        `,
      ).resolves.toBeDefined();
    });
  });

  test("can acknowledge a DAV notification", async () => {
    const [row] = await pgSql`
      INSERT INTO dav_notifications ${pgSql(sealRow("dav_notifications", { account_id: davAccountId, action: "put", collection_id: davCollectionId, object_id: davObjectId, error: "boom" }))} RETURNING id
    `;
    await asAppRole(async (tx) => {
      await expect(
        tx`UPDATE dav_notifications SET acknowledged_at = now() WHERE id = ${row.id}`,
      ).resolves.toBeDefined();
    });
  });
});

describe("postimap_app grants: DAV forbidden writes", () => {
  test("cannot INSERT the PostIMAP-managed href/etag/state columns of a dav_account", async () => {
    await expect(asAppRole((tx) => insertDavAccount(tx, { state: "active" }))).rejects.toThrow(
      /permission denied/i,
    );
  });

  test("cannot UPDATE a dav_account column outside the grant list (e.g. state, discovered)", async () => {
    await expect(
      asAppRole((tx) => tx`UPDATE dav_accounts SET state = 'active' WHERE id = ${davAccountId}`),
    ).rejects.toThrow(/permission denied/i);
    await expect(
      asAppRole((tx) => tx`UPDATE dav_accounts SET discovered = NULL WHERE id = ${davAccountId}`),
    ).rejects.toThrow(/permission denied/i);
  });

  test("cannot INSERT the PostIMAP-managed href of a dav_collection", async () => {
    await expect(
      asAppRole(
        (tx) =>
          tx`INSERT INTO dav_collections ${tx(sealRow("dav_collections", { account_id: davAccountId, kind: "calendar", slug: "sneaky", href: "https://x/sneaky/" }))}`,
      ),
    ).rejects.toThrow(/permission denied/i);
  });

  test("cannot UPDATE a dav_collection column outside the create/props surface", async () => {
    await expect(
      asAppRole((tx) => tx`UPDATE dav_collections SET href = NULL WHERE id = ${davCollectionId}`),
    ).rejects.toThrow(/permission denied/i);
    await expect(
      asAppRole(
        (tx) => tx`UPDATE dav_collections SET sync_token = 'hacked' WHERE id = ${davCollectionId}`,
      ),
    ).rejects.toThrow(/permission denied/i);
  });

  test("cannot INSERT the parsed columns of a dav_object -- they are PostIMAP's reading of data", async () => {
    await expect(
      asAppRole(
        (tx) =>
          tx`INSERT INTO dav_objects ${tx(sealRow("dav_objects", { account_id: davAccountId, collection_id: davCollectionId, data: "BEGIN:VCALENDAR\r\nEND:VCALENDAR\r\n", all_day: true }))}`,
      ),
    ).rejects.toThrow(/permission denied/i);
    await expect(
      asAppRole(
        (tx) =>
          tx`INSERT INTO dav_objects ${tx(sealRow("dav_objects", { account_id: davAccountId, collection_id: davCollectionId, data: "BEGIN:VCALENDAR\r\nEND:VCALENDAR\r\n", etag: '"sneaky"' }))}`,
      ),
    ).rejects.toThrow(/permission denied/i);
  });

  test("cannot UPDATE a dav_object's parsed columns directly (e.g. envelope, dtstart)", async () => {
    await expect(
      asAppRole((tx) => tx`UPDATE dav_objects SET envelope = NULL WHERE id = ${davObjectId}`),
    ).rejects.toThrow(/permission denied/i);
    await expect(
      asAppRole((tx) => tx`UPDATE dav_objects SET etag = '"hacked"' WHERE id = ${davObjectId}`),
    ).rejects.toThrow(/permission denied/i);
  });

  test("cannot touch dav_sync_queue at all", async () => {
    await expect(asAppRole((tx) => tx`SELECT * FROM dav_sync_queue`)).rejects.toThrow(
      /permission denied/i,
    );
  });

  test("cannot DELETE a collection or object -- only cascade from the account does that", async () => {
    await expect(
      asAppRole((tx) => tx`DELETE FROM dav_collections WHERE id = ${davCollectionId}`),
    ).rejects.toThrow(/permission denied/i);
    await expect(
      asAppRole((tx) => tx`DELETE FROM dav_objects WHERE id = ${davObjectId}`),
    ).rejects.toThrow(/permission denied/i);
  });

  test("cannot write anything on dav_notifications except acknowledged_at", async () => {
    await expect(
      asAppRole(
        (tx) => tx`
          INSERT INTO dav_notifications (account_id, action, error)
          VALUES (${davAccountId}, 'put', NULL)
        `,
      ),
    ).rejects.toThrow(/permission denied/i);
  });
});
