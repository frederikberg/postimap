import { randomUUID } from "node:crypto";
import type { Kysely } from "kysely";
import type postgres from "postgres";
import { afterEach, beforeEach, describe, expect, test } from "vitest";
import type { Database } from "../../../src/db/schema.js";
import { SEALED_PAYLOADS, SEALED_TABLES } from "../../../src/db/sealed-tables.js";
import type { Domain } from "../../../src/keys/account-seal.js";
import { ResealJob } from "../../../src/keys/reseal.js";
import type { KeyVault } from "../../../src/keys/vault.js";
import { pauseAt } from "../../setup/pause-point.js";
import {
  connectPg,
  createTestDb,
  createTestSchema,
  dropTestSchema,
  getDatabaseUrl,
} from "../../setup/pg-helpers.js";
import { insertAccount, insertDavAccount, nameHash } from "../../setup/sealed-fixtures.js";
import { changeSealKey, openVault, sealOf } from "../../setup/test-keys.js";
import { waitFor } from "../../setup/wait-for.js";

let sql: postgres.Sql;
let db: Kysely<Database>;
let schema: string;
let vault: KeyVault;
let mail: string;
let dav: string;

beforeEach(async () => {
  const bootstrap = connectPg();
  schema = await createTestSchema(bootstrap);
  await bootstrap.end();
  sql = connectPg(schema);
  db = createTestDb(getDatabaseUrl(schema));
  mail = await insertAccount(sql, { state: "active" });
  dav = await insertDavAccount(sql, { state: "active" });
  await fill();
  vault = await openVault(db, mail, dav);
});

afterEach(async () => {
  await vault?.stop();
  await db.destroy();
  await dropTestSchema(sql, schema);
  await sql.end();
});

const isDav = (table: string) => table.startsWith("dav_");
const ownerOf = (table: string) => (isDav(table) ? dav : mail);
const content = (table: string, column: string) => `${table}.${column} of a person`;

/** One row in every table with something sealed in every sealed column. */
async function fill(): Promise<void> {
  const ids = { folder: randomUUID(), message: randomUUID(), outbox: randomUUID() };
  const collection = randomUUID();
  const some = (account: string) => ({
    key: sealOf(account).hash("message.msg_key", "x"),
    digest: sealOf(account).digest("attachment.data", "x"),
  });
  const rows: Record<string, Record<string, unknown> | null> = {
    accounts: null,
    folders: {
      id: ids.folder,
      account_id: mail,
      imap_name_hash: nameHash(mail, "x"),
      sync_error_class: "internal",
    },
    messages: {
      id: ids.message,
      account_id: mail,
      folder_id: ids.folder,
      imap_uid: 1,
      msg_key: some(mail).key,
      raw_source_digest: some(mail).digest,
      message_id_hash: some(mail).key,
      keywords_hashes: sealOf(mail).keywordHashes(["a"]),
    },
    attachments: { message_id: ids.message, content_type: "x/y", data_digest: some(mail).digest },
    sync_state: { account_id: mail, last_error_class: "internal" },
    sync_queue: { account_id: mail, action: "delete", status: "failed", error_class: "internal" },
    sync_audit: { account_id: mail, direction: "outbound", action: "delete" },
    outbox: {
      id: ids.outbox,
      account_id: mail,
      kind: "append",
      target_folder_id: ids.folder,
      status: "failed",
      error_class: "internal",
      sent_msg_key: some(mail).key,
    },
    outbox_attachments: { outbox_id: ids.outbox },
    sync_notifications: { account_id: mail, action: "send", error_class: "internal" },
    dav_accounts: null,
    dav_collections: {
      id: collection,
      account_id: dav,
      kind: "calendar",
      href_hash: some(dav).key,
      sync_error_class: "internal",
    },
    dav_objects: {
      account_id: dav,
      collection_id: collection,
      href_hash: some(dav).key,
      data_digest: some(dav).digest,
    },
    dav_sync_queue: { account_id: dav, action: "put", status: "failed", error_class: "internal" },
    dav_notifications: { account_id: dav, action: "put", error_class: "internal" },
  };
  await sql.begin(async (tx) => {
    await tx`SET LOCAL postimap.writer = 'sync'`;
    for (const { table, columns } of SEALED_TABLES) {
      const seal = sealOf(ownerOf(table));
      const sealed = Object.fromEntries(
        Object.entries(columns).map(([column, domain]) => [
          column,
          seal.sealText(domain, content(table, column)),
        ]),
      );
      const row = rows[table];
      if (row) await tx`INSERT INTO ${tx(table)} ${tx({ ...row, ...sealed } as never)}`;
      else {
        const readable = { state_error_class: "internal" };
        await tx`UPDATE ${tx(table)} SET ${tx({ ...readable, ...sealed } as never)}`;
      }
    }
  });
  // What a consumer's writes put into the queues, sealed values in hex and all.
  const s = sealOf(mail);
  const d = sealOf(dav);
  await sql`UPDATE messages SET keywords = ${s.sealList("message.keywords", ["b"])},
                                keywords_hashes = ${s.keywordHashes(["b"])}::bytea[]`;
  await sql`UPDATE messages SET keywords = ${s.sealText("message.keywords", content("messages", "keywords"))}`;
  const [{ id: folder }] = await sql`
    INSERT INTO folders (account_id, imap_name, imap_name_hash)
    VALUES (${mail}, ${s.sealText("folder.imap_name", content("folders", "imap_name"))}, ${nameHash(mail, "y")})
    RETURNING id`;
  await sql`UPDATE folders SET deleted_at = now() WHERE id = ${folder}`;
  const slug = d.sealText("dav_collection.slug", content("dav_collections", "slug"));
  const name = d.sealText(
    "dav_collection.display_name",
    content("dav_collections", "display_name"),
  );
  const text = d.sealText("dav_collection.description", content("dav_collections", "description"));
  const [{ id: other }] = await sql`
    INSERT INTO dav_collections (account_id, kind, slug, display_name, description)
    VALUES (${dav}, 'calendar', ${slug}, ${name}, ${text}) RETURNING id`;
  await sql`UPDATE dav_collections SET display_name = ${name}, description = ${text}, color = '#123456'
            WHERE id = ${collection}`;
  await sql`UPDATE dav_objects SET collection_id = ${other}`;
  await sql`UPDATE dav_objects SET deleted_at = now()`;
  await sql`UPDATE dav_collections SET deleted_at = now()`;
}

/** Every sealed value, opened, with the key it names; by table, row and column. */
async function values(): Promise<Map<string, { key: string; text: string }>> {
  const found = new Map<string, { key: string; text: string }>();
  const note = (name: string, account: string, domain: Domain, value: Buffer) =>
    found.set(name, {
      key: value.subarray(3, 11).toString("hex"),
      text: sealOf(account).open(domain, value).toString(),
    });
  for (const { table, key, columns } of SEALED_TABLES) {
    for (const row of await sql`SELECT * FROM ${sql(table)}`) {
      for (const [column, domain] of Object.entries(columns)) {
        if (row[column])
          note(`${table}.${row[key]}.${column}`, ownerOf(table), domain, row[column]);
      }
    }
  }
  for (const table of ["sync_queue", "dav_sync_queue"] as const) {
    for (const row of await sql`SELECT id, action, payload FROM ${sql(table)}`) {
      const domains = SEALED_PAYLOADS[table](row.action);
      for (const [name, value] of Object.entries(row.payload)) {
        // By what the bytes are, not by the list under test.
        if (typeof value !== "string" || !value.startsWith("a55e01")) continue;
        note(
          `${table}.${row.id}.${name}`,
          ownerOf(table),
          domains[name],
          Buffer.from(value, "hex"),
        );
      }
    }
  }
  return found;
}

/** Everything of a row that a new key must leave as it is. */
async function rest() {
  const all: Record<string, unknown> = {};
  for (const { table, key, columns } of SEALED_TABLES) {
    const rows = await sql`SELECT * FROM ${sql(table)} ORDER BY ${sql(key)}`;
    all[table] = rows.map((row) =>
      Object.fromEntries(
        Object.entries(row).filter(([name]) => !(name in columns) && name !== "payload"),
      ),
    );
  }
  return all;
}

const currentKeys = async () =>
  (
    await sql`SELECT encode(key_id, 'hex') AS id FROM account_keys
             WHERE purpose = 'seal' AND retired_at IS NULL`
  ).map((row) => row.id);
const retired = () => sql`SELECT id, resealed_at FROM account_keys WHERE retired_at IS NOT NULL`;
const deleteRetired = () => sql`DELETE FROM account_keys WHERE retired_at IS NOT NULL`;

async function changeLocks(): Promise<ResealJob> {
  await changeSealKey(sql, mail);
  await changeSealKey(sql, dav, "dav_accounts");
  await vault.tick();
  return new ResealJob(db, vault, 0);
}

describe("moving everything to a new key", () => {
  test("every value moves, the rest stays, nobody is told, and only then the old key may go", async () => {
    const before = await values();
    // Each column of each table and each kind of payload is there to be moved.
    const columns = new Set([...before.keys()].map((name) => name.replace(/\..*\./, ".")));
    for (const { table, columns: sealed } of SEALED_TABLES) {
      for (const column of Object.keys(sealed)) expect(columns).toContain(`${table}.${column}`);
    }
    for (const name of ["imap_name", "keywords"]) expect(columns).toContain(`sync_queue.${name}`);
    for (const name of ["slug", "display_name", "description", "href", "old_href"]) {
      expect(columns).toContain(`dav_sync_queue.${name}`);
    }
    const untouched = await rest();
    await sql`DELETE FROM journal`;

    const job = await changeLocks();
    await expect(deleteRetired()).rejects.toThrow(/still in use/);
    // Said to be moved by mistake: the values themselves still speak against it.
    await sql`UPDATE account_keys SET resealed_at = now() WHERE retired_at IS NOT NULL`;
    await expect(deleteRetired()).rejects.toThrow(/remain/);
    await sql`UPDATE account_keys SET resealed_at = NULL`;

    await job.run(mail);
    await job.run(dav);

    const after = await values();
    const texts = (map: typeof after) =>
      [...map].map(([name, { text }]) => `${name}: ${text}`).sort();
    expect(texts(after)).toEqual(texts(before));
    const keys = await currentKeys();
    expect([...after.values()].filter(({ key }) => !keys.includes(key))).toEqual([]);
    expect(await rest()).toEqual(untouched);
    expect(await sql`SELECT * FROM journal`).toHaveLength(0);
    expect((await retired()).every((row) => row.resealed_at !== null)).toBe(true);

    await deleteRetired();
    expect(await retired()).toHaveLength(0);
  });

  test("writes under the old key while the job runs: kept, and moved", async () => {
    const pause = await pauseAt(sql, { table: "messages", event: "UPDATE" });
    const old = sealOf(mail);
    const late = old.sealText("folder.display_name", "written late");
    const marked = old.sealText("message.keywords", '["written during the move"]');
    const queued = old.sealText("outbox.draft", '{"subject":"queued during the move"}');
    const job = await changeLocks();
    const running = job.run(mail);
    await pause.reached();
    // Folders are done, the message is being moved, the outbox comes later.
    await sql`UPDATE folders SET display_name = ${late}`;
    await sql`INSERT INTO outbox (account_id, kind, draft) VALUES (${mail}, 'send', ${queued})`;
    const waiting = sql`UPDATE messages SET keywords = ${marked}, is_flagged = true`.execute();
    await waitFor(
      async () =>
        (await sql`SELECT 1 FROM pg_locks WHERE NOT granted AND locktype <> 'advisory'`).length > 0,
    );
    await pause.release();
    await waiting;
    await running;

    const texts = [...(await values()).values()].map(({ text }) => text);
    expect(texts).toContain("written late");
    expect(texts).toContain('["written during the move"]');
    expect(texts).toContain('{"subject":"queued during the move"}');
    const [{ is_flagged }] = await sql`SELECT is_flagged FROM messages`;
    expect(is_flagged).toBe(true);
    await sql`DELETE FROM account_keys WHERE retired_at IS NOT NULL AND account_id = ${mail}`;
  });

  test("a write that is being committed when the job comes to its row is not undone", async () => {
    const marked = sealOf(mail).sealText("message.keywords", '["committed last"]');
    const job = await changeLocks();
    let running: Promise<void> | undefined;
    await sql.begin(async (tx) => {
      await tx`UPDATE messages SET keywords = ${marked}`;
      running = job.run(mail);
      await waitFor(async () => (await sql`SELECT 1 FROM pg_locks WHERE NOT granted`).length > 0, {
        timeout: 10_000,
      });
    });
    await running;
    expect([...(await values()).values()].map(({ text }) => text)).toContain('["committed last"]');
  });

  test("a write under the old key after the job: the key stays until that is moved too", async () => {
    const late = sealOf(mail).sealText("folder.display_name", "written much later");
    const job = await changeLocks();
    await job.run(mail);
    await sql`UPDATE folders SET display_name = ${late}`;
    const deletion = () =>
      sql`DELETE FROM account_keys WHERE retired_at IS NOT NULL AND account_id = ${mail}`;
    await expect(deletion()).rejects.toThrow(/remain/);
    await job.run(mail);
    await deletion();
    expect([...(await values()).values()].map(({ text }) => text)).toContain("written much later");
  });

  test("locked in the middle: nothing is said to be done, and it goes on where it was", async () => {
    const pause = await pauseAt(sql, { table: "messages", event: "UPDATE" });
    const job = await changeLocks();
    const running = job.run(mail).catch((err) => err.name);
    await pause.reached();
    vault.release(mail);
    await pause.release();
    expect(await running).toBe("LockedError");
    expect((await retired()).every((row) => row.resealed_at === null)).toBe(true);

    await vault.acquire(mail);
    await job.run(mail);
    await sql`DELETE FROM account_keys WHERE retired_at IS NOT NULL AND account_id = ${mail}`;
  });
});
