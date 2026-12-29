import type postgres from "postgres";
import { afterAll, beforeAll, beforeEach, describe, expect, test } from "vitest";
import { createDatabase } from "../../../src/db/connection.js";
import { restartForeignJournal } from "../../../src/db/journal-origin.js";
import { getDatabaseUrl } from "../../setup/env.js";
import {
  connectPg,
  createTestSchema,
  dropTestSchema,
  truncateAll,
} from "../../setup/pg-helpers.js";
import { type MailFixture, seedMailAccount, seedMessage } from "../../setup/sealed-fixtures.js";
import { sealOf } from "../../setup/test-keys.js";

let pgSql: postgres.Sql;
let schema: string;
let mail: MailFixture;

interface Line {
  seq: string;
  xid: string;
  tag: number;
  type: string;
  op: string;
  row_id: string;
  changed: string[] | null;
  origin: string;
}

beforeAll(async () => {
  const bootstrapSql = connectPg();
  schema = await createTestSchema(bootstrapSql);
  await bootstrapSql.end();
  pgSql = connectPg(schema);
});

afterAll(async () => {
  if (pgSql && schema) {
    await dropTestSchema(pgSql, schema);
    await pgSql.end();
  }
});

beforeEach(async () => {
  await truncateAll(pgSql);
  mail = await seedMailAccount(pgSql);
});

function linesAfter(xid: string | number, seq: string | number): Promise<Line[]> {
  return pgSql<Line[]>`SELECT * FROM journal_after(${mail.accountId}, ${xid}, ${seq}, 100)`;
}

describe("journal", () => {
  test("a change writes one line that says what changed and nothing of the content", async () => {
    const id = await seedMessage(pgSql, mail, 1);
    await pgSql`UPDATE messages SET is_seen = true WHERE id = ${id}`;

    const lines = (await linesAfter(0, 0)).filter((line) => line.type === "message");
    expect(lines.map((line) => [line.op, line.row_id, line.changed, line.origin])).toEqual([
      ["insert", id, null, "sync"],
      ["update", id, ["is_seen"], "app"],
    ]);
  });

  test("a line of a transaction still open hides every later line until it has ended", async () => {
    const [first, second] = [await seedMessage(pgSql, mail, 1), await seedMessage(pgSql, mail, 2)];
    const [{ xid, seq }] = await pgSql<{ xid: string; seq: string }[]>`SELECT * FROM journal_now()`;

    // The slow transaction takes its number first and writes its line last.
    const slow = await pgSql.reserve();
    await slow`BEGIN`;
    await slow`UPDATE messages SET is_flagged = true WHERE id = ${first}`;
    await pgSql`UPDATE messages SET is_seen = true WHERE id = ${second}`;

    expect(await linesAfter(xid, seq)).toEqual([]);

    await slow`UPDATE messages SET is_answered = true WHERE id = ${first}`;
    await slow`COMMIT`;
    slow.release();

    const lines = await linesAfter(xid, seq);
    expect(lines.map((line) => [line.row_id, line.changed])).toEqual([
      [first, ["is_flagged"]],
      [first, ["is_answered"]],
      [second, ["is_seen"]],
    ]);
    // In the order of the numbers alone, the reader that stopped at the committed line
    // would have passed the two written around it.
    expect(lines.map((line) => Number(line.seq))).not.toEqual(
      lines.map((line) => Number(line.seq)).sort((a, b) => a - b),
    );
    const last = lines[lines.length - 1];
    expect(await linesAfter(last.xid, last.seq)).toEqual([]);
  });

  test("a first backfill and a re-seal write no lines", async () => {
    await pgSql.begin(async (tx) => {
      await tx`SET LOCAL postimap.writer = 'sync'`;
      await tx`SET LOCAL postimap.backfill = 'on'`;
      await tx`
        INSERT INTO messages (account_id, folder_id, imap_uid, msg_key, envelope)
        VALUES (${mail.accountId}, ${mail.folderId}, 7, ${Buffer.alloc(16, 7)}, ${sealOf(mail.accountId).sealJson("message.envelope", { subject: "old mail" })})
      `;
    });
    const id = await seedMessage(pgSql, mail, 8);
    const [before] = await pgSql`SELECT updated_at FROM messages WHERE id = ${id}`;
    await pgSql.begin(async (tx) => {
      await tx`SET LOCAL postimap.writer = 'sync'`;
      await tx`SET LOCAL postimap.rekey = 'on'`;
      await tx`UPDATE messages SET envelope = ${sealOf(mail.accountId).sealJson("message.envelope", { subject: "8" })} WHERE id = ${id}`;
    });

    const lines = (await linesAfter(0, 0)).filter((line) => line.type === "message");
    expect(lines.map((line) => [line.op, line.row_id])).toEqual([["insert", id]]);
    const [now] = await pgSql`SELECT updated_at FROM messages WHERE id = ${id}`;
    expect(now.updated_at).toEqual(before.updated_at);
  });

  test("a cursor knows whether lines after it were purged or it belongs to another database", async () => {
    await seedMessage(pgSql, mail, 1);
    const [line] = await linesAfter(0, 0);
    const state = async (xid: string | number, seq: string | number, tag: number | null) =>
      (
        await pgSql`SELECT journal_cursor_state(${mail.accountId}, ${xid}, ${seq}, ${tag}) AS state`
      )[0].state;

    expect(await state(line.xid, line.seq, line.tag)).toBe("current");
    expect(await state(line.xid, line.seq, line.tag + 1)).toBe("stale");
    expect(await state("9000000000000", 1, 1)).toBe("stale");

    await pgSql`SELECT journal_purge(now() + interval '1 hour')`;
    expect(await state(line.xid, line.seq, line.tag)).toBe("gap");
    const [floor] =
      await pgSql`SELECT xid, seq FROM journal_floors WHERE account_id = ${mail.accountId}`;
    expect(await state(floor.xid, floor.seq, 1)).toBe("current");
  });

  test("a journal loaded from another server's dump starts afresh and readers go on", async () => {
    const db = createDatabase(getDatabaseUrl(schema));
    try {
      const id = await seedMessage(pgSql, mail, 1);
      expect(await restartForeignJournal(db), "this server's own lines stay").toBe(false);
      expect((await linesAfter(0, 0)).length).toBeGreaterThan(0);

      // The other server had given out far more numbers, and purged lines under them.
      await pgSql`UPDATE journal SET xid = xid + 5000000000`;
      await pgSql`INSERT INTO journal_floors (account_id, xid, seq) VALUES (${mail.accountId}, 4000000000, 7)`;
      const state = async (xid: string | number, seq: string | number, tag: number | null) =>
        (
          await pgSql`SELECT journal_cursor_state(${mail.accountId}, ${xid}, ${seq}, ${tag}) AS state`
        )[0].state;
      const [{ xid, seq }] = await pgSql`SELECT * FROM journal_now()`;
      expect(await state(xid, seq, null), "a reader could never go on").toBe("gap");

      expect(await restartForeignJournal(db)).toBe(true);

      expect(await state(5000000100, 3, 42), "a position of the other server").toBe("stale");
      expect(await state(12, 3, 42), "an early one of the other server").toBe("gap");
      const [now] = await pgSql`SELECT * FROM journal_now()`;
      expect(await state(now.xid, now.seq, null)).toBe("current");
      await pgSql`UPDATE messages SET is_seen = true WHERE id = ${id}`;
      expect((await linesAfter(now.xid, now.seq)).map((line) => line.row_id)).toEqual([id]);
      expect(await restartForeignJournal(db), "once").toBe(false);
    } finally {
      await db.destroy();
    }
  });

  test("deleting an account leaves one line and none of the rows under it", async () => {
    await seedMessage(pgSql, mail, 1);
    await pgSql`DELETE FROM accounts WHERE id = ${mail.accountId}`;

    const lines = await linesAfter(0, 0);
    expect(lines.map((line) => [line.type, line.op])).toEqual([["account", "delete"]]);
    const [{ count }] = await pgSql`SELECT count(*)::int AS count FROM account_keys`;
    expect(count).toBe(0);
  });

  test("the consumer role reads the journal and cannot write it", async () => {
    await pgSql`GRANT postimap_app TO CURRENT_USER`;
    await pgSql.begin(async (tx) => {
      await tx`SET LOCAL ROLE postimap_app`;
      expect(
        (await tx`SELECT * FROM journal_after(${mail.accountId}, 0, 0, 10)`).length,
      ).toBeGreaterThan(0);
    });
    await expect(
      pgSql.begin(async (tx) => {
        await tx`SET LOCAL ROLE postimap_app`;
        await tx`SELECT journal_emit(${mail.accountId}, 'message', 'insert', 'forged')`;
      }),
    ).rejects.toThrow(/permission denied/);
  });
});
