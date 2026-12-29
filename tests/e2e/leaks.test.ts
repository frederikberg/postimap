import { randomBytes, randomUUID } from "node:crypto";
import type { ImapFlow } from "imapflow";
import { afterAll, beforeAll, describe, expect, test } from "vitest";
import { SEALED_TABLES } from "../../src/db/sealed-tables.js";
import { sampleContact, sampleEvent, testDavClient } from "../setup/dav-helpers.js";
import { env, getRadicaleUrl } from "../setup/env.js";
import { type HttpRelay, startDavRelay } from "../setup/http-relay.js";
import { connectImap } from "../setup/imap-helpers.js";
import { type Find, search, searchTables } from "../setup/marker-search.js";
import { type ScriptedSmtp, startScriptedSmtp } from "../setup/scripted-smtp.js";
import {
  insertAccount,
  insertDavAccount,
  nameHash,
  objectContent,
  openRows,
  sealProbe,
  sealRow,
} from "../setup/sealed-fixtures.js";
import { type ServiceProcess, serviceProcess } from "../setup/service-process.js";
import {
  changeSealKey,
  insertKeyHolder,
  raiseGeneration,
  sealOf,
  testKeys,
} from "../setup/test-keys.js";
import { waitFor } from "../setup/wait-for.js";

/**
 * One marker per place where content of a person comes in, each a word that occurs nowhere
 * else, so that what is found says where it came from.
 */
const run = randomBytes(5).toString("hex");
const marker = <const T extends string>(...names: T[]) =>
  Object.fromEntries(names.map((name) => [name, `Mk${name}${run}`])) as Record<T, string>;
const m = marker(
  ...["Subject", "Body", "Html", "Header", "MsgId", "Sender", "SenderName", "FileName"],
  ...["FileData", "Keyword", "OwnKeyword", "Folder", "NewFolder", "RefusedFolder"],
  ...["Login", "SmtpPassword", "AccountName", "IdlePassword", "WrongPassword", "NoHost"],
  ...["SentSubject", "SentBody", "SentFile", "SentFileData", "Recipient", "RefusedRecipient"],
  ...["ServerWords", "UnsureSubject", "DraftSubject", "PutBack"],
  ...["DavLogin", "DavPassword", "Calendar", "Slug", "Description", "Event", "Place", "Guest"],
  ...["Contact", "ContactMail", "OwnEvent", "LostEvent", "RefusedEvent", "NewCalendar"],
  ...["ProbePassword", "ProbeHost", "ProbeLogin"],
);
/** Every mailbox of the test mail server has this one. */
const markers: Record<string, string> = { ...m, MailPassword: env.MAIL_PASSWORD };

const heard: string[] = [];
let service: ServiceProcess;
let smtp: ScriptedSmtp;
let dav: HttpRelay;
let mua: ImapFlow;
let accountId: string;
let davId: string;

const pause = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

beforeAll(async () => {
  service = await serviceProcess(null, { POSTIMAP_SMTP_TLS_REJECT_UNAUTHORIZED: "false" });
  smtp = await startScriptedSmtp();
  dav = await startDavRelay();
  await service.start();
  const { sql } = service;
  // Give up at the first failure instead of after minutes.
  for (const table of ["sync_queue", "dav_sync_queue", "outbox"]) {
    await sql.unsafe(`ALTER TABLE ${table} ALTER max_attempts SET DEFAULT 1`);
  }
  for (const channel of ["postimap_events", "postimap_keys", "postimap_probes"]) {
    await sql.listen(channel, (payload) => heard.push(payload));
  }

  await mailAccounts();
  await calendars();
  await probes();
  await pause(3_000);

  // The other ways through the code: locked and back, a new key, a sudden end and a restart.
  const [{ key_holder_id: holderId }] = await sql`
    SELECT key_holder_id FROM accounts WHERE id = ${accountId}`;
  testKeys.lock(holderId);
  await raiseGeneration(sql, holderId);
  await waitFor(async () => (await sql`SELECT 1 FROM accounts WHERE state = 'locked'`).length > 0, {
    timeout: 20_000,
  });
  testKeys.unlock(holderId);
  await changeSealKey(sql, accountId);
  await pause(3_000);
  await service.kill();
  await service.start();
  await pause(5_000);
}, 180_000);

afterAll(async () => {
  await mua?.logout().catch(() => {});
  await service?.close();
  await smtp?.close();
  await dav?.close();
});

async function listenTo(channel: string): Promise<void> {
  await service.sql.listen(channel, (payload) => heard.push(payload));
}

async function mailAccounts(): Promise<void> {
  const { sql } = service;
  const user = `${m.Login}@test.local`;
  const imap = { host: env.IMAP_HOST, port: env.IMAP_PORT, user, password: env.MAIL_PASSWORD };
  mua = await connectImap({ user, password: env.MAIL_PASSWORD });
  for (const folder of ["Sent", "Drafts", `Box ${m.Folder}`]) await mua.mailboxCreate(folder);
  const mail = [
    `From: "${m.SenderName}" <${m.Sender}@elsewhere.test>`,
    `To: ${user}`,
    `Subject: ${m.Subject}`,
    `Message-ID: <${m.MsgId}@elsewhere.test>`,
    `References: <${m.MsgId}-0@elsewhere.test>`,
    `X-Own: ${m.Header}`,
    "MIME-Version: 1.0",
    'Content-Type: multipart/mixed; boundary="b"',
    "",
    "--b",
    "Content-Type: text/plain",
    "",
    m.Body,
    "--b",
    "Content-Type: text/html",
    "",
    `<p>${m.Html}</p>`,
    "--b",
    `Content-Type: text/plain; name="${m.FileName}.txt"`,
    `Content-Disposition: attachment; filename="${m.FileName}.txt"`,
    "",
    m.FileData,
    "--b--",
    "",
  ].join("\r\n");
  await mua.append("INBOX", Buffer.from(mail), [m.Keyword]);
  await mua.append(`Box ${m.Folder}`, Buffer.from(mail.replaceAll(m.MsgId, `${m.MsgId}-2`)), [
    m.Keyword,
  ]);

  accountId = randomUUID();
  await listenTo(`sync_queue_${accountId}`);
  await listenTo(`outbox_${accountId}`);
  await insertAccount(sql, {
    id: accountId,
    name: m.AccountName,
    connection: {
      imap,
      smtp: { host: smtp.host, port: smtp.port, user, password: m.SmtpPassword },
    },
  });
  // One that is paused, one whose password is wrong, one whose server does not exist.
  await insertAccount(sql, {
    is_active: false,
    connection: { imap: { ...imap, password: m.IdlePassword }, smtp: null },
  });
  await insertAccount(sql, {
    connection: { imap: { ...imap, password: m.WrongPassword }, smtp: null },
  });
  await insertAccount(sql, {
    connection: { imap: { ...imap, host: `${m.NoHost}.invalid` }, smtp: null },
  });
  await waitFor(
    async () =>
      (await sql`SELECT 1 FROM accounts WHERE id = ${accountId} AND state = 'active'`).length > 0,
    { timeout: 30_000 },
  );

  const seal = sealOf(accountId);
  const message = await sql`
    SELECT m.id FROM messages m JOIN folders f ON f.id = m.folder_id
    WHERE f.special_use = 'inbox' AND m.account_id = ${accountId}`;
  await sql`
    UPDATE messages SET is_flagged = true, keywords = ${seal.sealList("message.keywords", [m.OwnKeyword])},
           keywords_hashes = ${seal.keywordHashes([m.OwnKeyword])}::bytea[]
    WHERE id = ${message[0].id}`;
  for (const name of [`Box ${m.NewFolder}`, `${m.RefusedFolder}${"/x".repeat(200)}`]) {
    await sql`INSERT INTO folders (account_id, imap_name, imap_name_hash)
              VALUES (${accountId}, ${seal.sealText("folder.imap_name", name)}, ${nameHash(accountId, name)})`;
  }
  await pause(2_000);
  // A move the server cannot make: the folder is gone there and not yet here.
  await mua.mailboxDelete(`Box ${m.NewFolder}`).catch(() => {});
  await sql`
    UPDATE messages SET imap_uid = NULL, folder_id =
      (SELECT id FROM folders WHERE imap_name_hash = ${nameHash(accountId, `Box ${m.NewFolder}`)})
    WHERE id = ${message[0].id}`;

  smtp.refuse(`${m.RefusedRecipient}@elsewhere.test`, `550 5.1.1 ${m.ServerWords} unknown here`);
  smtp.onEnd("250 ok", (socket) => socket.destroy());
  const send = async (kind: string, subject: string, to: string) => {
    const row = sealRow("outbox", {
      account_id: accountId,
      kind,
      subject,
      to_addrs: [`${to}@elsewhere.test`],
      body_text: m.SentBody,
    });
    const [{ id }] = await sql.begin(async (tx) => {
      const made = await tx`INSERT INTO outbox ${tx(row as never)} RETURNING id`;
      await tx`INSERT INTO outbox_attachments ${tx({
        outbox_id: made[0].id,
        meta: seal.sealJson("outbox_attachment.meta", { filename: `${m.SentFile}.txt` }),
        data: seal.seal("attachment.data", Buffer.from(m.SentFileData)),
      })}`;
      return made;
    });
    await waitFor(
      async () =>
        (await sql`SELECT 1 FROM outbox WHERE id = ${id} AND status IN ('sent', 'dead')`).length >
        0,
      { timeout: 20_000 },
    );
  };
  await send("send", m.SentSubject, m.Recipient);
  await send("send", m.UnsureSubject, m.Recipient);
  await send("send", m.SentSubject, m.RefusedRecipient);
  await send("draft", m.DraftSubject, m.Recipient);
  await sql`
    INSERT INTO outbox (account_id, kind, raw_source, target_folder_id, draft)
    SELECT ${accountId}, 'append', ${seal.seal("message.raw_source", Buffer.from(`Subject: ${m.PutBack}\r\n\r\nx`))},
           id, ${seal.sealJson("outbox.draft", { flags: ["\\Seen"] })}
    FROM folders WHERE special_use = 'inbox' AND account_id = ${accountId}`;
}

async function calendars(): Promise<void> {
  const { sql } = service;
  const client = testDavClient(m.DavLogin);
  const principal = (await client.currentUserPrincipal()) as string;
  const homes = await client.homeSets(principal);
  const calendar = new URL(`${m.Slug}/`, homes.calendarHome as string).toString();
  const book = new URL("book/", homes.addressbookHome as string).toString();
  await client.mkcalendar(calendar, m.Calendar);
  await client.proppatch(calendar, "calendar", {
    displayName: m.Calendar,
    description: m.Description,
  });
  await client.mkAddressbook(book, "Book");
  const event = sampleEvent("event", m.Event).replace(
    "END:VEVENT",
    `LOCATION:${m.Place}\r\nATTENDEE:mailto:${m.Guest}@elsewhere.test\r\nEND:VEVENT`,
  );
  await client.put(`${calendar}event.ics`, event, "text/calendar", { create: true });
  await client.put(
    `${book}contact.vcf`,
    sampleContact("contact", m.Contact, `${m.ContactMail}@elsewhere.test`),
    "text/vcard",
    { create: true },
  );

  davId = randomUUID();
  await listenTo(`dav_sync_queue_${davId}`);
  await insertDavAccount(sql, {
    id: davId,
    connection: { url: dav.url, username: m.DavLogin, password: m.DavPassword },
  });
  await insertDavAccount(sql, {
    connection: { url: `http://${m.NoHost}.invalid/`, username: "x", password: m.DavPassword },
  });
  await waitFor(async () => (await sql`SELECT 1 FROM dav_objects`).length === 2, {
    timeout: 30_000,
  });
  const [{ id, collection_id }] = await sql`
    SELECT id, collection_id FROM dav_objects WHERE kind = 'calendar'`;
  const create = (uid: string, summary: string) => sql`
    INSERT INTO dav_objects ${sql({
      account_id: davId,
      collection_id,
      ...objectContent(davId, sampleEvent(uid, summary)),
    })}`;
  await create("own", m.OwnEvent);
  await pause(2_000);
  // Refused, once with another version on the server and once outright.
  dav.onRequest((method, path) =>
    method === "PUT" ? (path.includes("event.ics") ? 412 : 403) : "pass",
  );
  await sql`UPDATE dav_objects SET ${sql(objectContent(davId, sampleEvent("event", m.LostEvent)))}
            WHERE id = ${id}`;
  await create("refused", m.RefusedEvent);
  await sql`INSERT INTO dav_collections ${sql(
    sealRow("dav_collections", {
      account_id: davId,
      kind: "calendar",
      slug: m.NewCalendar,
      display_name: m.NewCalendar,
    }) as never,
  )}`;
}

async function probes(): Promise<void> {
  const { sql } = service;
  const holderId = await insertKeyHolder(sql);
  const login = { host: env.IMAP_HOST, port: env.IMAP_PORT, user: `${m.ProbeLogin}@test.local` };
  const requests = [
    { imap: { ...login, password: env.MAIL_PASSWORD }, smtp: null, dav: null },
    {
      imap: { ...login, password: m.ProbePassword },
      smtp: { ...login, port: env.SUBMISSION_PORT, password: m.ProbePassword },
      dav: { url: getRadicaleUrl(), username: m.ProbeLogin, password: m.ProbePassword },
    },
    { imap: { ...login, host: `${m.ProbeHost}.invalid`, password: "x" }, smtp: null, dav: null },
  ];
  for (const request of requests) {
    const { row } = sealProbe(holderId, request);
    await sql`INSERT INTO sign_in_probes ${sql(row as never)}`;
  }
  await waitFor(
    async () => (await sql`SELECT 1 FROM sign_in_probes WHERE status = 'done'`).length === 3,
    { timeout: 40_000 },
  );
}

/** Everything the sealed columns hold, opened: what the search must not find elsewhere. */
async function opened(): Promise<string> {
  const { sql } = service;
  const parts: string[] = [];
  for (const { table, columns } of SEALED_TABLES) {
    const owner: Record<string, string> = {
      accounts: "id",
      dav_accounts: "id",
      attachments: "(SELECT account_id FROM messages WHERE id = t.message_id)",
      outbox_attachments: "(SELECT account_id FROM outbox WHERE id = t.outbox_id)",
    };
    const rows = await sql.unsafe(
      `SELECT ${owner[table] ?? "account_id"} AS owner, t.* FROM ${table} t`,
    );
    for (const row of rows) {
      for (const [column, domain] of Object.entries(columns)) {
        if (row[column]) parts.push(sealOf(row.owner).open(domain, row[column]).toString());
      }
    }
  }
  return parts.join("\n");
}

const listed = (finds: Find[]) =>
  finds.map(({ marker, form, where }) => `${marker} as ${form} in ${where}`);

describe("E2E: nothing a person would recognise lies outside a sealed value", () => {
  test("the run went where it was meant to go", async () => {
    // A marker that never reached the database would make the search below say nothing.
    const inside = (await opened()).toLowerCase();
    // The probes' own key opens theirs; a change the server's version replaced is kept nowhere.
    const only = ["ProbePassword", "ProbeHost", "ProbeLogin", "LostEvent"];
    const absent = Object.entries(markers)
      .filter(([name, value]) => !only.includes(name) && !inside.includes(value.toLowerCase()))
      .map(([name]) => name);
    expect(absent).toEqual([]);

    const { sql } = service;
    const kinds = async (table: string) =>
      (await openRows(table as never, sql`SELECT * FROM ${sql(table)}`)).map(
        (row) => `${row.action} ${row.error_class}`,
      );
    expect(await kinds("sync_notifications")).toEqual(
      expect.arrayContaining([
        "send unconfirmed",
        "send server_refused",
        "folder_create server_refused",
      ]),
    );
    expect(await kinds("dav_notifications")).toEqual(
      expect.arrayContaining(["put conflict", "put server_refused"]),
    );
    const classes =
      await sql`SELECT state_error_class FROM accounts UNION SELECT state_error_class FROM dav_accounts`;
    expect(classes.map((row) => row.state_error_class)).toEqual(
      expect.arrayContaining(["sign_in_refused", "host_unreachable"]),
    );
  });

  test("the tables", async () => {
    const { finds, tables } = await searchTables(service.sql, markers);
    expect(tables.length).toBeGreaterThan(20);
    expect(listed(finds)).toEqual([]);
  });

  test("the notifications, on every channel there is", async () => {
    const functions = await service.sql`
      SELECT prosrc FROM pg_proc WHERE pronamespace = 'public'::regnamespace`;
    const channels = new Set(
      functions.flatMap(({ prosrc }) =>
        [...(prosrc as string).matchAll(/pg_notify\(\s*'(\w+)'/g)].map((match) => match[1]),
      ),
    );
    expect([...channels].sort()).toEqual([
      "dav_sync_queue_",
      "outbox_",
      "postimap_events",
      "postimap_keys",
      "postimap_probes",
      "sync_queue_",
    ]);
    expect(heard.length).toBeGreaterThan(30);
    expect(listed(search(markers, "a notification", heard.join("\n")))).toEqual([]);
  });

  test("the log at its most talkative, and what the health port tells", async () => {
    const said = service.output();
    expect(said).toContain('"level":50');
    const lines = said.split("\n").filter((line) => search(markers, "", line).length > 0);
    expect(lines).toEqual([]);
    expect(search(markers, "health", await service.health())).toEqual([]);
  });

  test("the search itself finds a value that rests readable, in each form", async () => {
    const { sql } = service;
    const word = Buffer.from(`xx ${m.Subject}`);
    await sql`CREATE TABLE slip (a text, b bytea, c jsonb)`;
    await sql`INSERT INTO slip VALUES (${word.toString("base64")}, ${word}, ${sql.json({ x: [m.Subject] })})`;
    const { finds } = await searchTables(sql, markers);
    await sql`DROP TABLE slip`;
    expect(listed(finds).sort()).toEqual([
      "Subject as base64 in slip.a",
      "Subject as hex in slip.b",
      "Subject as text in slip.c",
    ]);
  });
});
