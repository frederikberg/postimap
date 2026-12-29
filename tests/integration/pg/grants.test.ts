import { randomUUID } from "node:crypto";
import type postgres from "postgres";
import { afterAll, beforeAll, beforeEach, describe, expect, test } from "vitest";
import {
  connectPg,
  createTestSchema,
  dropTestSchema,
  truncateAll,
} from "../../setup/pg-helpers.js";
import { insertAccount, nameHash, sealRow } from "../../setup/sealed-fixtures.js";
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

  // Test connection is a superuser (POSTGRES_USER bootstrap role), so it can grant the
  // NOLOGIN postimap_app role to itself regardless of ADMIN OPTION -- this is how a real
  // deployment grants postimap_app to a consumer's login role, just applied to the same
  // connection so tests can SET ROLE into it.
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

  accountId = randomUUID();
  folderId = randomUUID();
  messageId = randomUUID();

  await insertAccount(pgSql, { id: accountId, is_active: true, state: "active" });

  await pgSql`INSERT INTO folders ${pgSql(sealRow("folders", { id: folderId, account_id: accountId, imap_name: "INBOX", display_name: "Inbox", special_use: "inbox" }))}`;

  await pgSql`INSERT INTO messages ${pgSql(sealRow("messages", { id: messageId, account_id: accountId, folder_id: folderId, imap_uid: "1", subject: "Grants Test" }))}`;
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

describe("postimap_app grants: allowed writes", () => {
  test("can SELECT accounts, folders, messages, attachments", async () => {
    await asAppRole(async (tx) => {
      await expect(tx`SELECT * FROM accounts`).resolves.toBeDefined();
      await expect(tx`SELECT * FROM folders`).resolves.toBeDefined();
      await expect(tx`SELECT * FROM messages`).resolves.toBeDefined();
      await expect(tx`SELECT * FROM attachments`).resolves.toBeDefined();
      await expect(tx`SELECT * FROM postimap_info`).resolves.toBeDefined();
    });
  });

  test("can INSERT a new account", async () => {
    await asAppRole(async (tx) => {
      await expect(insertAccount(tx, {})).resolves.toBeDefined();
    });
  });

  test("can UPDATE the granted account columns", async () => {
    await asAppRole(async (tx) => {
      await expect(
        tx`UPDATE accounts SET is_active = false, name = ${sealOf(accountId).sealText("account.name", "renamed")} WHERE id = ${accountId}`,
      ).resolves.toBeDefined();
    });
  });

  test("can UPDATE accounts.connection", async () => {
    await asAppRole(async (tx) => {
      const connection = sealOf(accountId).sealJson("account.connection", {});
      await expect(
        tx`UPDATE accounts SET connection = ${connection} WHERE id = ${accountId}`,
      ).resolves.toBeDefined();
    });
  });

  test("can UPDATE the granted message columns", async () => {
    await asAppRole(async (tx) => {
      await expect(
        tx`
          UPDATE messages SET is_seen = true, is_flagged = true, folder_id = ${folderId},
            expunged_at = now()
          WHERE id = ${messageId}
        `,
      ).resolves.toBeDefined();
    });
  });

  test("can DELETE an account, and the cascade takes its folders and messages with it", async () => {
    await asAppRole(async (tx) => {
      await expect(tx`DELETE FROM accounts WHERE id = ${accountId}`).resolves.toBeDefined();

      // No delete grant on folders or messages -- the FK cascades do this, which is why
      // the grant is on accounts alone.
      const [folders] = await tx`SELECT count(*)::int AS n FROM folders WHERE id = ${folderId}`;
      const [messages] = await tx`SELECT count(*)::int AS n FROM messages WHERE id = ${messageId}`;
      expect(folders.n).toBe(0);
      expect(messages.n).toBe(0);
    });
  });

  test("can INSERT into outbox and outbox_attachments", async () => {
    await asAppRole(async (tx) => {
      const outboxId = randomUUID();
      // id and max_attempts stay insertable: a consumer picking its own primary key can
      // attach a file before the row is claimed, and a row may need a tighter retry cap.
      await expect(
        tx`INSERT INTO outbox ${tx(sealRow("outbox", { id: outboxId, account_id: accountId, kind: "draft", max_attempts: 2 }))}`,
      ).resolves.toBeDefined();
      const seal = sealOf(accountId);
      const file = {
        outbox_id: outboxId,
        meta: seal.sealJson("outbox_attachment.meta", { filename: "a.txt" }),
        data: seal.seal("attachment.data", Buffer.from("a")),
      };
      await expect(tx`INSERT INTO outbox_attachments ${tx(file)}`).resolves.toBeDefined();
    });
  });

  test("can INSERT an outbox row naming replaces_message_id", async () => {
    await asAppRole(async (tx) => {
      await expect(
        tx`INSERT INTO outbox ${tx(sealRow("outbox", { account_id: accountId, kind: "draft", replaces_message_id: messageId }))}`,
      ).resolves.toBeDefined();
    });
  });

  test("can INSERT an outbox row of kind = 'append' naming raw_source, target_folder_id, flags, internal_date", async () => {
    await asAppRole(async (tx) => {
      await expect(
        tx`INSERT INTO outbox ${tx(sealRow("outbox", { account_id: accountId, kind: "append", raw_source: Buffer.from("Subject: x\r\n\r\nBody"), target_folder_id: folderId, flags: ["\\Seen", "Archived"], internal_date: "2024-01-01T00:00:00Z" }))}`,
      ).resolves.toBeDefined();
    });
  });

  test("can INSERT a new folder (create)", async () => {
    await asAppRole(async (tx) => {
      await expect(
        tx`INSERT INTO folders ${tx(sealRow("folders", { account_id: accountId, imap_name: "Custom", display_name: "My folder" }))}`,
      ).resolves.toBeDefined();
    });
  });

  test("can UPDATE folders.display_name and folders.deleted_at", async () => {
    await asAppRole(async (tx) => {
      await expect(
        tx`UPDATE folders SET display_name = ${sealOf(accountId).sealText("folder.display_name", "renamed")} WHERE id = ${folderId}`,
      ).resolves.toBeDefined();
      await expect(
        tx`UPDATE folders SET deleted_at = now() WHERE id = ${folderId}`,
      ).resolves.toBeDefined();
    });
  });

  test("can SELECT and acknowledge a sync_notifications row", async () => {
    const notificationId = (
      await pgSql`INSERT INTO sync_notifications ${pgSql(sealRow("sync_notifications", { account_id: accountId, action: "send", folder_id: folderId, error: "SMTP refused" }))} RETURNING id`
    )[0].id;

    await asAppRole(async (tx) => {
      const rows = await tx`SELECT * FROM sync_notifications WHERE id = ${notificationId}`;
      expect(rows).toHaveLength(1);

      await expect(
        tx`UPDATE sync_notifications SET acknowledged_at = now() WHERE id = ${notificationId}`,
      ).resolves.toBeDefined();
    });
  });
});

describe("postimap_app grants: forbidden writes", () => {
  test("cannot UPDATE a message column outside the grant list (e.g. envelope)", async () => {
    await expect(
      asAppRole((tx) => tx`UPDATE messages SET envelope = envelope WHERE id = ${messageId}`),
    ).rejects.toThrow(/permission denied/i);
  });

  test("cannot INSERT a message directly (only PostIMAP's sync engine does)", async () => {
    await expect(
      asAppRole(
        (tx) =>
          tx`INSERT INTO messages ${tx(sealRow("messages", { account_id: accountId, folder_id: folderId, imap_uid: "2" }))}`,
      ),
    ).rejects.toThrow(/permission denied/i);
  });

  test("cannot UPDATE an account column outside the grant list (e.g. capabilities, state)", async () => {
    await expect(
      asAppRole((tx) => tx`UPDATE accounts SET state = 'active' WHERE id = ${accountId}`),
    ).rejects.toThrow(/permission denied/i);
  });

  test("cannot INSERT the PostIMAP-managed columns of an outbox row", async () => {
    // The reason this is enforced in the database rather than described in a doc: an ORM
    // sending a model default on every INSERT writes `status` without the calling code
    // ever mentioning it, and the row is then never claimed -- the mail silently never
    // leaves and nothing reports an error.
    await expect(
      asAppRole(
        (tx) =>
          tx`INSERT INTO outbox ${tx(sealRow("outbox", { account_id: accountId, kind: "draft", status: "sent" }))}`,
      ),
    ).rejects.toThrow(/permission denied/i);
    await expect(
      asAppRole(
        (tx) =>
          tx`INSERT INTO outbox ${tx(sealRow("outbox", { account_id: accountId, kind: "draft", attempts: 3 }))}`,
      ),
    ).rejects.toThrow(/permission denied/i);
    await expect(
      asAppRole(
        (tx) =>
          tx`INSERT INTO outbox ${tx(sealRow("outbox", { account_id: accountId, kind: "draft", sent_at: tx`now()` }))}`,
      ),
    ).rejects.toThrow(/permission denied/i);
  });

  test("cannot UPDATE any of the append columns once the row exists", async () => {
    const outboxId = (
      await pgSql`INSERT INTO outbox ${pgSql(sealRow("outbox", { account_id: accountId, kind: "append", raw_source: Buffer.from("Subject: x\r\n\r\nBody"), target_folder_id: folderId }))} RETURNING id`
    )[0].id;

    await expect(
      asAppRole((tx) => tx`UPDATE outbox SET raw_source = NULL WHERE id = ${outboxId}`),
    ).rejects.toThrow(/permission denied/i);
    await expect(
      asAppRole(
        (tx) => tx`UPDATE outbox SET target_folder_id = ${folderId} WHERE id = ${outboxId}`,
      ),
    ).rejects.toThrow(/permission denied/i);
    await expect(
      asAppRole((tx) => tx`UPDATE outbox SET draft = NULL WHERE id = ${outboxId}`),
    ).rejects.toThrow(/permission denied/i);
    await expect(
      asAppRole((tx) => tx`UPDATE outbox SET internal_date = now() WHERE id = ${outboxId}`),
    ).rejects.toThrow(/permission denied/i);
  });

  test("cannot INSERT the PostIMAP-managed columns of an account", async () => {
    await expect(asAppRole((tx) => insertAccount(tx, { state: "active" }))).rejects.toThrow(
      /permission denied/i,
    );
  });

  test("cannot touch sync_queue at all", async () => {
    await expect(asAppRole((tx) => tx`SELECT * FROM sync_queue`)).rejects.toThrow(
      /permission denied/i,
    );
  });

  test("cannot DELETE anything but an account -- children go only via the cascade", async () => {
    await expect(
      asAppRole((tx) => tx`DELETE FROM messages WHERE id = ${messageId}`),
    ).rejects.toThrow(/permission denied/i);
    await expect(asAppRole((tx) => tx`DELETE FROM folders WHERE id = ${folderId}`)).rejects.toThrow(
      /permission denied/i,
    );
    await expect(asAppRole((tx) => tx`DELETE FROM outbox`)).rejects.toThrow(/permission denied/i);
  });

  test("cannot UPDATE a folder column outside the create/delete surface", async () => {
    // deleted_at and display_name are writable (folder deletion, and a label for the
    // consumer's own UI). Everything else on the row is IMAP state or bookkeeping --
    // imap_name most of all, since a rename cascades to every child folder.
    await expect(
      asAppRole(
        (tx) =>
          tx`UPDATE folders SET imap_name_hash = ${nameHash(accountId, "hacked")} WHERE id = ${folderId}`,
      ),
    ).rejects.toThrow(/permission denied/i);
    await expect(
      asAppRole((tx) => tx`UPDATE folders SET uidnext = 42 WHERE id = ${folderId}`),
    ).rejects.toThrow(/permission denied/i);
  });

  test("can request IMAP push for a folder, and cannot write the status of that request", async () => {
    await asAppRole(async (tx) => {
      await expect(
        tx`UPDATE folders SET idle_requested = true WHERE id = ${folderId}`,
      ).resolves.toBeDefined();
    });

    // idle_status is PostIMAP's answer -- a consumer writing it could claim a folder is
    // being watched when no connection is open.
    await expect(
      asAppRole((tx) => tx`UPDATE folders SET idle_status = 'watching' WHERE id = ${folderId}`),
    ).rejects.toThrow(/permission denied/i);
  });

  test("cannot INSERT into sync_notifications, and cannot UPDATE a column other than acknowledged_at", async () => {
    await expect(
      asAppRole(
        (tx) =>
          tx`INSERT INTO sync_notifications ${tx(sealRow("sync_notifications", { account_id: accountId, action: "send" }))}`,
      ),
    ).rejects.toThrow(/permission denied/i);

    const notificationId = (
      await pgSql`INSERT INTO sync_notifications ${pgSql(sealRow("sync_notifications", { account_id: accountId, action: "send", folder_id: folderId, error: "SMTP refused" }))} RETURNING id`
    )[0].id;

    // The row still renders the server's message after the fact -- a consumer marking a
    // notification "not actually an error" would defeat the point of it.
    await expect(
      asAppRole(
        (tx) => tx`UPDATE sync_notifications SET error = NULL WHERE id = ${notificationId}`,
      ),
    ).rejects.toThrow(/permission denied/i);
  });
});
