import { randomUUID } from "node:crypto";
import type postgres from "postgres";
import { afterAll, beforeAll, beforeEach, describe, expect, test } from "vitest";
import {
  connectPg,
  createTestSchema,
  dropTestSchema,
  truncateAll,
} from "../../setup/pg-helpers.js";
import { insertAccount, sealRow, sealRows } from "../../setup/sealed-fixtures.js";
import { sealOf } from "../../setup/test-keys.js";

let pgSql: postgres.Sql;
let schema: string;
let accountId: string;
let folderId: string;
let messageId: string;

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

  accountId = randomUUID();
  folderId = randomUUID();
  messageId = randomUUID();

  await insertAccount(pgSql, { id: accountId, is_active: true, state: "active" });

  await pgSql`INSERT INTO folders ${pgSql(sealRow("folders", { id: folderId, account_id: accountId, imap_name: "INBOX", display_name: "Inbox", special_use: "inbox" }))}`;

  await pgSql`INSERT INTO messages ${pgSql(sealRow("messages", { id: messageId, account_id: accountId, folder_id: folderId, imap_uid: "100", subject: "Test Subject", from_addr: "from@test.local" }))}`;
});

/** Runs `fn` inside a transaction tagged as a sync-engine write, mirroring withSyncWriter. */
async function asSyncWriter(fn: (tx: postgres.TransactionSql) => Promise<void>): Promise<void> {
  await pgSql.begin(async (tx) => {
    await tx`SET LOCAL postimap.writer = 'sync'`;
    await fn(tx);
  });
}

/** The two columns a consumer writes together to set a message's keywords. */
function tagged(...words: string[]) {
  const seal = sealOf(accountId);
  return pgSql({
    keywords: seal.sealList("message.keywords", words),
    keywords_hashes: seal.keywordHashes(words),
  });
}

/** The keyword a queue entry is about: the one of its sealed list that has its hash. */
function keywordIn(payload: { keyword_hash: string; keywords: string }): string | undefined {
  const seal = sealOf(accountId);
  const words = seal.openJson<string[]>("message.keywords", Buffer.from(payload.keywords, "hex"));
  return words.find(
    (word) => seal.keywordHashes([word])[0].toString("hex") === payload.keyword_hash,
  );
}

describe("PG trigger: flag changes -> sync_queue", () => {
  test("UPDATE is_seen=true creates sync_queue entry with action=flag_add, flag=\\Seen", async () => {
    await pgSql`UPDATE messages SET is_seen = true WHERE id = ${messageId}`;

    const rows = await pgSql`
      SELECT action, payload, account_id, message_id
      FROM sync_queue WHERE message_id = ${messageId}
    `;

    expect(rows).toHaveLength(1);
    expect(rows[0].action).toBe("flag_add");
    expect(rows[0].payload).toEqual({ flag: "\\Seen" });
    expect(rows[0].account_id).toBe(accountId);
    expect(rows[0].message_id).toBe(messageId);
  });

  test("UPDATE is_seen=false creates flag_remove entry", async () => {
    // Set to true as the sync engine so it doesn't enqueue, then flip it as the app.
    await asSyncWriter(async (tx) => {
      await tx`UPDATE messages SET is_seen = true WHERE id = ${messageId}`;
    });

    await pgSql`UPDATE messages SET is_seen = false WHERE id = ${messageId}`;

    const rows = await pgSql`
      SELECT action, payload FROM sync_queue WHERE message_id = ${messageId}
    `;

    expect(rows).toHaveLength(1);
    expect(rows[0].action).toBe("flag_remove");
    expect(rows[0].payload).toEqual({ flag: "\\Seen" });
  });

  test("UPDATE is_flagged=true creates flag_add entry", async () => {
    await pgSql`UPDATE messages SET is_flagged = true WHERE id = ${messageId}`;

    const rows = await pgSql`
      SELECT action, payload FROM sync_queue WHERE message_id = ${messageId}
    `;

    expect(rows).toHaveLength(1);
    expect(rows[0].action).toBe("flag_add");
    expect(rows[0].payload).toEqual({ flag: "\\Flagged" });
  });

  test("multiple flags changed in one UPDATE creates one entry per flag", async () => {
    await pgSql`UPDATE messages SET is_seen = true, is_flagged = true WHERE id = ${messageId}`;

    const rows = await pgSql`
      SELECT action, payload FROM sync_queue WHERE message_id = ${messageId}
      ORDER BY created_at
    `;

    expect(rows).toHaveLength(2);
    const actions = rows.map((r: { action: string; payload: { flag: string } }) => ({
      action: r.action,
      flag: r.payload.flag,
    }));
    expect(actions).toContainEqual({ action: "flag_add", flag: "\\Seen" });
    expect(actions).toContainEqual({ action: "flag_add", flag: "\\Flagged" });
  });
});

describe("PG trigger: custom keyword changes -> per-keyword sync_queue entries", () => {
  test("adding a keyword enqueues flag_add with the keyword", async () => {
    await pgSql`UPDATE messages SET ${tagged("$Important")} WHERE id = ${messageId}`;

    const rows = await pgSql`
      SELECT action, payload FROM sync_queue WHERE message_id = ${messageId}
    `;
    expect(rows).toHaveLength(1);
    expect(rows[0].action).toBe("flag_add");
    expect(keywordIn(rows[0].payload)).toBe("$Important");
  });

  test("removing a keyword enqueues flag_remove with the keyword", async () => {
    await asSyncWriter(async (tx) => {
      await tx`UPDATE messages SET ${tagged("$Important", "custom-label")} WHERE id = ${messageId}`;
    });

    await pgSql`UPDATE messages SET ${tagged("custom-label")} WHERE id = ${messageId}`;

    const rows = await pgSql`
      SELECT action, payload FROM sync_queue WHERE message_id = ${messageId}
    `;
    expect(rows).toHaveLength(1);
    expect(rows[0].action).toBe("flag_remove");
    expect(keywordIn(rows[0].payload)).toBe("$Important");
  });

  test("adding and removing keywords in one UPDATE enqueues one entry per changed keyword, unchanged ones untouched", async () => {
    await asSyncWriter(async (tx) => {
      await tx`UPDATE messages SET ${tagged("keep", "drop-me")} WHERE id = ${messageId}`;
    });

    await pgSql`UPDATE messages SET ${tagged("keep", "add-me")} WHERE id = ${messageId}`;

    const rows = await pgSql`
      SELECT action, payload FROM sync_queue WHERE message_id = ${messageId} ORDER BY created_at
    `;
    expect(rows).toHaveLength(2);
    const byFlag = Object.fromEntries(rows.map((r) => [keywordIn(r.payload), r.action]));
    expect(byFlag["add-me"]).toBe("flag_add");
    expect(byFlag["drop-me"]).toBe("flag_remove");
    expect(byFlag.keep).toBeUndefined();
  });

  test("keyword change inside a sync-writer transaction does NOT enqueue", async () => {
    await asSyncWriter(async (tx) => {
      await tx`UPDATE messages SET ${tagged("$Label")} WHERE id = ${messageId}`;
    });

    const rows = await pgSql`SELECT * FROM sync_queue WHERE message_id = ${messageId}`;
    expect(rows).toHaveLength(0);
  });
});

describe("PG trigger: writer GUC loop guard", () => {
  test("a write inside a transaction with postimap.writer='sync' does NOT enqueue", async () => {
    await asSyncWriter(async (tx) => {
      await tx`UPDATE messages SET is_seen = true WHERE id = ${messageId}`;
    });

    const rows = await pgSql`SELECT * FROM sync_queue WHERE message_id = ${messageId}`;
    expect(rows).toHaveLength(0);
  });

  test("a plain UPDATE with no marker DOES enqueue", async () => {
    await pgSql`UPDATE messages SET is_seen = true WHERE id = ${messageId}`;

    const rows = await pgSql`SELECT * FROM sync_queue WHERE message_id = ${messageId}`;
    expect(rows).toHaveLength(1);
  });

  test("SET LOCAL resets at COMMIT -- the next app write on the same connection still enqueues", async () => {
    await asSyncWriter(async (tx) => {
      await tx`UPDATE messages SET is_seen = true WHERE id = ${messageId}`;
    });
    // Same pgSql connection (or pool), no marker this time.
    await pgSql`UPDATE messages SET is_seen = false WHERE id = ${messageId}`;

    const rows = await pgSql`SELECT action FROM sync_queue WHERE message_id = ${messageId}`;
    expect(rows).toHaveLength(1);
    expect(rows[0].action).toBe("flag_remove");
  });

  test("a rolled-back sync-writer transaction leaves no residue on the connection", async () => {
    await pgSql
      .begin(async (tx) => {
        await tx`SET LOCAL postimap.writer = 'sync'`;
        await tx`UPDATE messages SET is_seen = true WHERE id = ${messageId}`;
        throw new Error("rollback");
      })
      .catch(() => {});

    // is_seen should still be false (rolled back); a plain write flipping it must still
    // enqueue -- if the marker had leaked past the rollback, this would be silently lost.
    await pgSql`UPDATE messages SET is_seen = true WHERE id = ${messageId}`;
    const rows = await pgSql`SELECT * FROM sync_queue WHERE message_id = ${messageId}`;
    expect(rows).toHaveLength(1);
  });

  test("forgetting the marker on a sync-engine write fails safe (echo, not data loss)", async () => {
    // A sync write that forgot SET LOCAL still enqueues an outbound echo instead of
    // silently discarding the app's intent -- inbound reconciliation absorbs it.
    await pgSql`UPDATE messages SET is_seen = true WHERE id = ${messageId}`;
    const rows = await pgSql`SELECT * FROM sync_queue WHERE message_id = ${messageId}`;
    expect(rows).toHaveLength(1);
  });
});

describe("PG trigger: folder_id change -> sync_queue MOVE", () => {
  test("UPDATE folder_id creates a MOVE entry carrying the old folder and old imap_uid", async () => {
    const newFolderId = randomUUID();
    await pgSql`INSERT INTO folders ${pgSql(sealRow("folders", { id: newFolderId, account_id: accountId, imap_name: "Archive", display_name: "Archive" }))}`;

    await pgSql`UPDATE messages SET folder_id = ${newFolderId} WHERE id = ${messageId}`;

    const rows = await pgSql`
      SELECT action, payload FROM sync_queue WHERE message_id = ${messageId}
    `;

    expect(rows).toHaveLength(1);
    expect(rows[0].action).toBe("move");
    expect(rows[0].payload).toEqual({
      from_folder_id: folderId,
      to_folder_id: newFolderId,
      old_imap_uid: "100",
    });
  });

  test("optimistic move: app sets imap_uid NULL alongside folder_id, old_imap_uid is still captured", async () => {
    const newFolderId = randomUUID();
    await pgSql`INSERT INTO folders ${pgSql(sealRow("folders", { id: newFolderId, account_id: accountId, imap_name: "Archive", display_name: "Archive" }))}`;

    await pgSql`
      UPDATE messages SET folder_id = ${newFolderId}, imap_uid = NULL WHERE id = ${messageId}
    `;

    const rows = await pgSql`
      SELECT payload FROM sync_queue WHERE message_id = ${messageId} AND action = 'move'
    `;
    expect(rows).toHaveLength(1);
    expect(rows[0].payload.old_imap_uid).toBe("100");

    // NULL never collides under the unique constraint -- a second pending move into the
    // same folder must not violate (folder_id, imap_uid) uniqueness.
    const messageId2 = randomUUID();
    await pgSql`INSERT INTO messages ${pgSql(sealRow("messages", { id: messageId2, account_id: accountId, folder_id: folderId, imap_uid: "101" }))}`;
    await expect(
      pgSql`UPDATE messages SET folder_id = ${newFolderId}, imap_uid = NULL WHERE id = ${messageId2}`,
    ).resolves.toBeDefined();
  });

  test("folder_id change inside a sync-writer transaction does NOT enqueue", async () => {
    const newFolderId = randomUUID();
    await pgSql`INSERT INTO folders ${pgSql(sealRow("folders", { id: newFolderId, account_id: accountId, imap_name: "Sent", display_name: "Sent" }))}`;

    await asSyncWriter(async (tx) => {
      await tx`UPDATE messages SET folder_id = ${newFolderId} WHERE id = ${messageId}`;
    });

    const rows = await pgSql`SELECT * FROM sync_queue WHERE message_id = ${messageId}`;
    expect(rows).toHaveLength(0);
  });
});

describe("PG trigger: expunge -> sync_queue DELETE", () => {
  test("UPDATE expunged_at creates a DELETE entry with imap_uid and folder_id", async () => {
    await pgSql`UPDATE messages SET expunged_at = now() WHERE id = ${messageId}`;

    const rows = await pgSql`
      SELECT action, payload FROM sync_queue WHERE message_id = ${messageId}
    `;

    expect(rows).toHaveLength(1);
    expect(rows[0].action).toBe("delete");
    expect(rows[0].payload).toEqual({
      imap_uid: "100",
      folder_id: folderId,
    });
  });

  test("expunge inside a sync-writer transaction does NOT enqueue", async () => {
    await asSyncWriter(async (tx) => {
      await tx`UPDATE messages SET expunged_at = now() WHERE id = ${messageId}`;
    });

    const rows = await pgSql`SELECT * FROM sync_queue WHERE message_id = ${messageId}`;
    expect(rows).toHaveLength(0);
  });
});

interface FolderCounts {
  total_count: number;
  unread_count: number;
}

async function folderCounts(id: string): Promise<FolderCounts> {
  const rows = await pgSql<
    FolderCounts[]
  >`SELECT total_count, unread_count FROM folders WHERE id = ${id}`;
  return rows[0];
}

async function realCounts(id: string): Promise<FolderCounts> {
  const rows = await pgSql<{ total_count: number; unread_count: number }[]>`
    SELECT
      count(*) FILTER (WHERE expunged_at IS NULL)::int AS total_count,
      count(*) FILTER (WHERE expunged_at IS NULL AND NOT is_seen)::int AS unread_count
    FROM messages WHERE folder_id = ${id}
  `;
  return rows[0];
}

async function expectCountsMatch(id: string): Promise<void> {
  expect(await folderCounts(id)).toEqual(await realCounts(id));
}

describe("PG trigger: folder counters (delta formulation)", () => {
  let folderA: string;
  let folderB: string;
  let m1: string;
  let m2: string;
  let m3: string;

  beforeEach(async () => {
    folderA = randomUUID();
    folderB = randomUUID();
    await pgSql`INSERT INTO folders ${pgSql(
      sealRows("folders", [
        { id: folderA, account_id: accountId, imap_name: "A" },
        { id: folderB, account_id: accountId, imap_name: "B" },
      ]),
    )}`;

    m1 = randomUUID();
    m2 = randomUUID();
    m3 = randomUUID();
    await pgSql`INSERT INTO messages ${pgSql(
      sealRows("messages", [
        { id: m1, account_id: accountId, folder_id: folderA, imap_uid: "1", is_seen: false },
        { id: m2, account_id: accountId, folder_id: folderA, imap_uid: "2", is_seen: false },
        { id: m3, account_id: accountId, folder_id: folderA, imap_uid: "3", is_seen: true },
      ]),
    )}`;
    await expectCountsMatch(folderA);
  });

  test("insert: total=3, unread=2", async () => {
    const counts = await folderCounts(folderA);
    expect(counts).toEqual({ total_count: 3, unread_count: 2 });
  });

  test("move + mark-seen in a single UPDATE", async () => {
    await pgSql`UPDATE messages SET folder_id = ${folderB}, is_seen = true WHERE id = ${m1}`;
    await expectCountsMatch(folderA);
    await expectCountsMatch(folderB);
  });

  test("expunge", async () => {
    await pgSql`UPDATE messages SET expunged_at = now() WHERE id = ${m2}`;
    await expectCountsMatch(folderA);
  });

  test("un-expunge (the case the ELSIF-chain trigger got wrong)", async () => {
    await pgSql`UPDATE messages SET expunged_at = now() WHERE id = ${m2}`;
    await pgSql`UPDATE messages SET expunged_at = NULL WHERE id = ${m2}`;
    await expectCountsMatch(folderA);
  });

  test("expunge + move + mark-seen in a single UPDATE", async () => {
    await pgSql`
      UPDATE messages SET expunged_at = now(), folder_id = ${folderB}, is_seen = true
      WHERE id = ${m2}
    `;
    await expectCountsMatch(folderA);
    await expectCountsMatch(folderB);
  });

  test("un-expunge back into a different folder while flipping unseen", async () => {
    await pgSql`UPDATE messages SET expunged_at = now() WHERE id = ${m2}`;
    await pgSql`
      UPDATE messages SET expunged_at = NULL, folder_id = ${folderB}, is_seen = false
      WHERE id = ${m2}
    `;
    await expectCountsMatch(folderA);
    await expectCountsMatch(folderB);
  });

  test("hard DELETE of a visible row", async () => {
    await pgSql`DELETE FROM messages WHERE id = ${m3}`;
    await expectCountsMatch(folderA);
  });

  test("hard DELETE of an already-expunged row must not double-decrement", async () => {
    await pgSql`UPDATE messages SET expunged_at = now() WHERE id = ${m1}`;
    await expectCountsMatch(folderA);
    await pgSql`DELETE FROM messages WHERE id = ${m1}`;
    await expectCountsMatch(folderA);
  });
});
