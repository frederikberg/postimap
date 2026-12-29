import type { Kysely } from "kysely";
import type postgres from "postgres";
import { afterAll, beforeAll, expect, test } from "vitest";
import type { DavClient } from "../../../src/dav/client.js";
import { syncCollectionIncremental } from "../../../src/dav/collection-sync.js";
import type { Database } from "../../../src/db/schema.js";
import { sampleEvent } from "../../setup/dav-helpers.js";
import {
  connectPg,
  createTestDb,
  createTestSchema,
  dropTestSchema,
  getDatabaseUrl,
} from "../../setup/pg-helpers.js";
import { insertDavAccount, openRows, sealRow } from "../../setup/sealed-fixtures.js";
import { sealOf } from "../../setup/test-keys.js";

let sql: postgres.Sql;
let db: Kysely<Database>;
let schema: string;

beforeAll(async () => {
  const bootstrap = connectPg();
  schema = await createTestSchema(bootstrap);
  await bootstrap.end();
  sql = connectPg(schema);
  db = createTestDb(getDatabaseUrl(schema));
});

afterAll(async () => {
  await db.destroy();
  await dropTestSchema(sql, schema);
  await sql.end();
});

test("an entry the database refuses takes none of the others with it", async () => {
  const account = await insertDavAccount(sql, { state: "active" });
  const href = "http://dav.test/work/";
  const [{ id }] = await sql.begin(async (tx) => {
    await tx`SET LOCAL postimap.writer = 'sync'`;
    return tx`INSERT INTO dav_collections ${tx(
      sealRow("dav_collections", {
        account_id: account,
        kind: "calendar",
        slug: "work",
        href,
        sync_tier: "sync",
      }) as never,
    )} RETURNING id`;
  });
  // Two resources with one UID: a server may hold that, a calendar here holds it once.
  const entries = ["a", "a", "b", "c"].map((uid, index) => ({
    href: `${href}${index}.ics`,
    status: 200,
    etag: `"${index}"`,
    data: sampleEvent(uid, `${uid}${index}`),
  }));
  const client = {
    syncCollectionReport: async () => ({ syncToken: "next", tokenInvalid: false, entries }),
  } as unknown as DavClient;

  const collection = { id, href, kind: "calendar", sync_tier: "sync" };
  const result = await syncCollectionIncremental(db, sealOf(account), client, collection, null);
  expect(result).toMatchObject({ upserted: 3, errors: 1 });
  const rows = await openRows("dav_objects", sql`SELECT * FROM dav_objects`);
  expect(rows.map((row) => row.summary).sort()).toEqual(["a0", "b2", "c3"]);
});
