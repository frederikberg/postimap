import { randomUUID } from "node:crypto";
import { afterEach, describe, expect, test } from "vitest";
import type { DavClient } from "../../../src/dav/client.js";
import {
  type DavE2EContext,
  setupDavE2EContext,
  teardownDavE2EContext,
} from "../../setup/dav-e2e-helpers.js";
import {
  createTestAddressbook,
  createTestCalendar,
  sampleContact,
  sampleEvent,
  testDavClient,
} from "../../setup/dav-helpers.js";
import { env } from "../../setup/env.js";
import { type HttpRelay, startDavRelay } from "../../setup/http-relay.js";
import { objectContent, openRows, sealRow } from "../../setup/sealed-fixtures.js";
import { type Service, startService } from "../../setup/service.js";
import { sealOf } from "../../setup/test-keys.js";
import { waitFor } from "../../setup/wait-for.js";

let ctx: DavE2EContext;
let relay: HttpRelay;
let service: Service;
let other: DavClient;
let calendar: string;
let contacts: string;

afterEach(async () => {
  await service?.stop();
  await relay?.close();
  await teardownDavE2EContext(ctx);
});

/** A calendar with an event and an address book with a contact, mirrored. */
async function setup(): Promise<void> {
  ctx = await setupDavE2EContext("dav-away");
  // One attempt that counts gives an entry up, so an entry that gets through spent none.
  await ctx.pgSql`ALTER TABLE dav_sync_queue ALTER COLUMN max_attempts SET DEFAULT 1`;
  relay = await startDavRelay();
  other = testDavClient(ctx.davUsername);
  calendar = await createTestCalendar(other, "home");
  contacts = await createTestAddressbook(other, "people", "People");
  for (const uid of ["changed", "deleted"]) {
    await other.put(`${calendar}${uid}.ics`, sampleEvent(uid, "before"), "text/calendar", {
      create: true,
    });
    await other.put(`${contacts}${uid}.vcf`, sampleContact(uid, "Before"), "text/vcard", {
      create: true,
    });
  }
  const connection = { url: relay.url, username: ctx.davUsername, password: env.DAV_PASSWORD };
  const sealed = sealOf(ctx.davAccountId).sealJson("dav_account.connection", connection);
  await ctx.pgSql`UPDATE dav_accounts SET connection = ${sealed}, state = 'created'`;
  service = await startService(ctx.schema);
  await reaches("active");
  await waitFor(async () => (await live()).length === 4, { timeout: 15_000 });
}

const account = async () => (await ctx.pgSql`SELECT * FROM dav_accounts`)[0];
const reaches = (state: string) =>
  waitFor(async () => (await account()).state === state, { timeout: 30_000 });
const live = () =>
  openRows("dav_objects", ctx.pgSql`SELECT * FROM dav_objects WHERE deleted_at IS NULL`);
const queue = () => ctx.pgSql`SELECT action, status, attempts FROM dav_sync_queue ORDER BY id`;
const notices = () =>
  openRows("dav_notifications", ctx.pgSql`SELECT * FROM dav_notifications ORDER BY id`);

async function collection(part: string): Promise<string> {
  const rows = await openRows("dav_collections", ctx.pgSql`SELECT * FROM dav_collections`);
  return rows.find((row) => (row.href as string)?.includes(`/${part}/`))?.id as string;
}

async function objectOf(kind: string, uid: string): Promise<string> {
  return (await live()).find((row) => row.kind === kind && (row.href as string).includes(uid))
    ?.id as string;
}

const insert = async (id: string, part: string, data: string) =>
  ctx.pgSql`INSERT INTO dav_objects ${ctx.pgSql({
    id,
    account_id: ctx.davAccountId,
    collection_id: await collection(part),
    ...objectContent(ctx.davAccountId, data),
  })}`;
const change = (id: string, data: string) =>
  ctx.pgSql`UPDATE dav_objects SET ${ctx.pgSql(objectContent(ctx.davAccountId, data))}
            WHERE id = ${id}`;

async function onServer(url: string, kind: "calendar" | "addressbook"): Promise<string[]> {
  const hrefs = [...(await other.listEtags(url)).keys()];
  const entries = await other.multiget(url, hrefs, kind);
  return entries.map((e) => /(?:SUMMARY|FN):(.*)/.exec(e.data ?? "")?.[1].trim() ?? "").sort();
}

/** What a person does while the server is away: one of each, in the calendar and the contacts. */
async function enterEverything(): Promise<void> {
  const ids = {
    changedEvent: await objectOf("calendar", "changed"),
    deletedEvent: await objectOf("calendar", "deleted"),
    changedContact: await objectOf("addressbook", "changed"),
    deletedContact: await objectOf("addressbook", "deleted"),
  };
  await insert(randomUUID(), "home", sampleEvent("new", "Dentist"));
  await insert(randomUUID(), "people", sampleContact("new", "Ada"));
  await change(ids.changedEvent, sampleEvent("changed", "after"));
  await change(ids.changedContact, sampleContact("changed", "After"));
  await ctx.pgSql`UPDATE dav_objects SET deleted_at = now()
                  WHERE id IN (${ids.deletedEvent}, ${ids.deletedContact})`;
}

describe("E2E: what is entered while the calendar server is away arrives once it is back", () => {
  test.each([
    ["nobody answers", "cut" as const],
    ["it is in maintenance", 503],
    ["the proxy before it knows nothing of it", 404],
    ["it refuses the password", 401],
  ])("%s", async (_name, answer) => {
    await setup();
    relay.onRequest(() => answer);
    await enterEverything();

    await reaches("error");
    // Longer than the first pauses between two attempts at reaching the server.
    await new Promise((resolve) => setTimeout(resolve, 6_000));
    expect((await live()).length).toBe(4);
    expect(await notices()).toHaveLength(0);
    expect((await queue()).every((q) => q.attempts === 0 && q.status === "pending")).toBe(true);
    expect((await account()).waiting_since).not.toBeNull();

    relay.onRequest(null);
    await waitFor(async () => (await queue()).every((q) => q.status === "completed"), {
      timeout: 60_000,
    });
    expect(await onServer(calendar, "calendar")).toEqual(["Dentist", "after"]);
    expect(await onServer(contacts, "addressbook")).toEqual(["Ada", "After"]);
    expect(await notices()).toHaveLength(0);
    expect(await account()).toMatchObject({ state: "active", waiting_since: null });
  });

  test("a proxy's 404 is no answer about the one entry that was removed or moved", async () => {
    await setup();
    const work = await createTestCalendar(other, "work");
    await waitFor(async () => (await collection("work")) !== undefined, { timeout: 15_000 });
    let away = true;
    relay.onRequest(() => (away ? 404 : "pass"));
    await ctx.pgSql`UPDATE dav_objects SET deleted_at = now()
                    WHERE id = ${await objectOf("calendar", "deleted")}`;
    await reaches("error");
    const moved = await objectOf("calendar", "changed");
    await ctx.pgSql`UPDATE dav_objects SET collection_id = ${await collection("work")}
                    WHERE id = ${moved}`;
    away = false;

    await waitFor(async () => (await queue()).every((q) => q.status === "completed"), {
      timeout: 60_000,
    });
    expect(await onServer(calendar, "calendar")).toEqual([]);
    expect(await onServer(work, "calendar")).toEqual(["before"]);
    expect((await live()).map((row) => row.id)).toContain(moved);
    expect(await notices()).toHaveLength(0);
  });

  test("an event of a calendar that is not there yet waits for it", async () => {
    await setup();
    let refused = 0;
    await ctx.pgSql`ALTER TABLE dav_sync_queue ALTER COLUMN max_attempts SET DEFAULT 5`;
    relay.onRequest((method) => (method === "MKCALENDAR" && refused++ < 2 ? 500 : "pass"));
    const trips = randomUUID();
    await ctx.pgSql`INSERT INTO dav_collections ${ctx.pgSql(
      sealRow("dav_collections", {
        id: trips,
        account_id: ctx.davAccountId,
        kind: "calendar",
        slug: "trips",
        display_name: "Trips",
      }) as never,
    )}`;
    await ctx.pgSql`ALTER TABLE dav_sync_queue ALTER COLUMN max_attempts SET DEFAULT 1`;
    await ctx.pgSql`INSERT INTO dav_objects ${ctx.pgSql({
      id: randomUUID(),
      account_id: ctx.davAccountId,
      collection_id: trips,
      ...objectContent(ctx.davAccountId, sampleEvent("rome", "Rome")),
    })}`;

    await waitFor(async () => (await queue()).every((q) => q.status === "completed"), {
      timeout: 60_000,
    });
    expect((await live()).map((row) => row.summary)).toContain("Rome");
    expect(await notices()).toHaveLength(0);
  });
});

describe("E2E: what the calendar server refuses is told of and stays", () => {
  test("a new event stays where it was entered, with its name in the notice, and lands once it is changed", async () => {
    await setup();
    relay.onRequest((method) => (method === "PUT" ? 403 : "pass"));
    const id = randomUUID();
    await insert(id, "home", sampleEvent("new", "Dentist"));

    await waitFor(async () => (await notices()).length === 1, { timeout: 15_000 });
    const [notice] = await notices();
    expect(notice).toMatchObject({ object_id: id, action: "put", error_class: "server_refused" });
    expect(notice.detail).toMatchObject({ summary: "Dentist" });
    expect((await account()).state).toBe("active");
    // Two more polls: comparing with the server does not take it away either.
    await new Promise((resolve) => setTimeout(resolve, 2_500));
    expect((await live()).map((row) => row.id)).toContain(id);

    // Saved once more as it is: that is a person trying again.
    await change(id, sampleEvent("new", "Dentist"));
    await waitFor(async () => (await notices()).length === 2, { timeout: 15_000 });
    expect((await live()).map((row) => row.id)).toContain(id);

    relay.onRequest(null);
    await change(id, sampleEvent("new", "Dentist at five"));
    await waitFor(async () => (await onServer(calendar, "calendar")).includes("Dentist at five"), {
      timeout: 15_000,
    });
  });

  test("a removed event and a changed contact are named", async () => {
    await setup();
    relay.onRequest((method) => (["PUT", "DELETE"].includes(method) ? 403 : "pass"));
    await ctx.pgSql`UPDATE dav_objects SET deleted_at = now()
                    WHERE id = ${await objectOf("calendar", "deleted")}`;
    await change(await objectOf("addressbook", "changed"), sampleContact("changed", "After"));

    await waitFor(async () => (await notices()).length === 2, { timeout: 15_000 });
    const told = (await notices()).map((n) => [
      n.action,
      (n.detail as { summary: string }).summary,
    ]);
    expect(told.sort()).toEqual([
      ["delete", "before"],
      ["put", "After"],
    ]);
  });
});
