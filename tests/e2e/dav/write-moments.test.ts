import { randomUUID } from "node:crypto";
import { afterEach, describe, expect, test } from "vitest";
import type { DavClient } from "../../../src/dav/client.js";
import {
  type DavE2EContext,
  setupDavE2EContext,
  teardownDavE2EContext,
} from "../../setup/dav-e2e-helpers.js";
import { createTestCalendar, sampleEvent, testDavClient } from "../../setup/dav-helpers.js";
import { env } from "../../setup/env.js";
import { type HttpRelay, startDavRelay } from "../../setup/http-relay.js";
import { pauseAt } from "../../setup/pause-point.js";
import { objectContent, openRows, sealRow } from "../../setup/sealed-fixtures.js";
import { type Service, startService } from "../../setup/service.js";
import { raiseGeneration, sealOf, testKeys } from "../../setup/test-keys.js";
import { waitFor } from "../../setup/wait-for.js";

let ctx: DavE2EContext;
let relay: HttpRelay;
let service: Service;
/** Another calendar program of the same person. */
let other: DavClient;
let home: string;
let work: string;
let holderId: string;

afterEach(async () => {
  testKeys.unlock(holderId);
  await service?.stop();
  await relay?.close();
  await teardownDavE2EContext(ctx);
});

async function setup(): Promise<void> {
  ctx = await setupDavE2EContext("dav-moment");
  relay = await startDavRelay();
  other = testDavClient(ctx.davUsername);
  home = await createTestCalendar(other, "home");
  work = await createTestCalendar(other, "work");
  const connection = { url: relay.url, username: ctx.davUsername, password: env.DAV_PASSWORD };
  const sealed = sealOf(ctx.davAccountId).sealJson("dav_account.connection", connection);
  [{ key_holder_id: holderId }] = await ctx.pgSql`
    UPDATE dav_accounts SET connection = ${sealed}, state = 'created' RETURNING key_holder_id`;
}

async function start(): Promise<void> {
  service = await startService(ctx.schema);
  await reaches("active");
}

const reaches = (state: string) =>
  waitFor(
    async () => (await ctx.pgSql`SELECT 1 FROM dav_accounts WHERE state = ${state}`).length > 0,
    { timeout: 30_000 },
  );

const objects = () => openRows("dav_objects", ctx.pgSql`SELECT * FROM dav_objects`);
const live = async () => (await objects()).filter((row) => row.deleted_at === null);

async function collection(name: "home" | "work"): Promise<string> {
  const rows = await openRows("dav_collections", ctx.pgSql`SELECT * FROM dav_collections`);
  return rows.find((row) => (row.href as string).includes(`/${name}/`))?.id as string;
}

/** An event the server and the mirror both have. */
async function mirroredEvent(uid = "event-1"): Promise<string> {
  await other.put(`${home}${uid}.ics`, sampleEvent(uid, "before"), "text/calendar", {
    create: true,
  });
  await start();
  await waitFor(async () => (await live()).length === 1, { timeout: 15_000 });
  await ctx.pgSql`DELETE FROM journal`;
  return (await live())[0].id as string;
}

const change = (id: string, summary: string) =>
  ctx.pgSql`UPDATE dav_objects
            SET ${ctx.pgSql(objectContent(ctx.davAccountId, sampleEvent("event-1", summary)))}
            WHERE id = ${id}`;

async function allDone(): Promise<void> {
  await waitFor(
    async () =>
      (await ctx.pgSql`SELECT 1 FROM dav_sync_queue WHERE status <> 'completed'`).length === 0,
    { timeout: 30_000 },
  );
  // Some more polls over what both sides hold now.
  await new Promise((resolve) => setTimeout(resolve, 2_500));
}

const notices = () => ctx.pgSql`SELECT error_class, reverted_at FROM dav_notifications`;
const onServer = async (url: string) => (await other.listEtags(url)).size;
async function summaryOnServer(url: string): Promise<string | undefined> {
  const [href] = [...(await other.listEtags(url)).keys()];
  const [entry] = await other.multiget(url, [href], "calendar");
  return /SUMMARY:(.*)/.exec(entry.data ?? "")?.[1].trim();
}

/** Lose the answer to the first such request; the server has carried it out. */
function loseAnswerTo(method: string): { lost: () => boolean } {
  let lost = false;
  relay.onRequest((sent) => {
    if (lost || sent !== method) return "pass";
    lost = true;
    return "swallow answer";
  });
  return { lost: () => lost };
}

/** What happens right after an answer was lost. */
const aftermaths: [string, () => Promise<void>][] = [
  ["tried again", async () => {}],
  [
    "the person is locked",
    async () => {
      testKeys.lock(holderId);
      await raiseGeneration(ctx.pgSql, holderId);
      await reaches("locked");
      testKeys.unlock(holderId);
    },
  ],
  [
    "the process dies",
    async () => {
      await service.crash();
      service = await startService(ctx.schema);
    },
  ],
];

describe("E2E: a calendar write whose answer is lost is one write", () => {
  test.each(aftermaths)("a new event, %s", async (_name, then) => {
    await setup();
    await start();
    const id = randomUUID();
    const put = loseAnswerTo("PUT");
    await ctx.pgSql`INSERT INTO dav_objects ${ctx.pgSql({
      id,
      account_id: ctx.davAccountId,
      collection_id: await collection("home"),
      ...objectContent(ctx.davAccountId, sampleEvent("event-1", "mine")),
    })}`;
    await waitFor(put.lost, { timeout: 15_000 });
    // Reported by the server together with the unrecorded one.
    await other.put(`${home}other.ics`, sampleEvent("other", "theirs"), "text/calendar", {
      create: true,
    });
    await then();

    await allDone();
    await waitFor(async () => (await live()).length >= 2, { timeout: 15_000 });
    const rows = await live();
    expect(rows.map((row) => row.summary).sort()).toEqual(["mine", "theirs"]);
    expect(rows.find((row) => row.summary === "mine")?.id).toBe(id);
    expect(await onServer(home)).toBe(2);
    expect(await notices()).toHaveLength(0);
  });

  test.each(aftermaths)("a changed event, %s", async (_name, then) => {
    await setup();
    const id = await mirroredEvent();
    const put = loseAnswerTo("PUT");
    await change(id, "after");
    await waitFor(put.lost, { timeout: 15_000 });
    await then();

    await allDone();
    expect(await live()).toMatchObject([{ id, summary: "after" }]);
    expect(await summaryOnServer(home)).toBe("after");
    expect(await notices()).toHaveLength(0);
  });

  test.each(aftermaths)("a moved event, %s", async (_name, then) => {
    await setup();
    const id = await mirroredEvent();
    const moving = loseAnswerTo("MOVE");
    await ctx.pgSql`UPDATE dav_objects SET collection_id = ${await collection("work")} WHERE id = ${id}`;
    await waitFor(moving.lost, { timeout: 15_000 });
    await then();

    await allDone();
    expect(await live()).toMatchObject([{ id, collection_id: await collection("work") }]);
    expect([await onServer(home), await onServer(work)]).toEqual([0, 1]);
    expect(await notices()).toHaveLength(0);
  });

  test.each([["PUT"], ["DELETE"]])(
    "a moved event on a server without MOVE, the answer to %s lost",
    async (method) => {
      await setup();
      const id = await mirroredEvent();
      let lost = false;
      relay.onRequest((sent) => {
        if (sent === "MOVE") return 405;
        if (lost || sent !== method) return "pass";
        lost = true;
        return "swallow answer";
      });
      await ctx.pgSql`UPDATE dav_objects SET collection_id = ${await collection("work")} WHERE id = ${id}`;
      await waitFor(() => lost, { timeout: 15_000 });

      await allDone();
      expect(await live()).toMatchObject([{ id, collection_id: await collection("work") }]);
      expect([await onServer(home), await onServer(work)]).toEqual([0, 1]);
      expect(await notices()).toHaveLength(0);
    },
  );

  test.each(aftermaths)("a removed event, %s", async (_name, then) => {
    await setup();
    const id = await mirroredEvent();
    const removal = loseAnswerTo("DELETE");
    await ctx.pgSql`UPDATE dav_objects SET deleted_at = now() WHERE id = ${id}`;
    await waitFor(removal.lost, { timeout: 15_000 });
    await then();

    await allDone();
    expect(await live()).toHaveLength(0);
    expect(await onServer(home)).toBe(0);
    expect(await notices()).toHaveLength(0);
  });

  test("a new calendar, tried again", async () => {
    await setup();
    await start();
    const making = loseAnswerTo("MKCALENDAR");
    await ctx.pgSql`INSERT INTO dav_collections ${ctx.pgSql(
      sealRow("dav_collections", {
        account_id: ctx.davAccountId,
        kind: "calendar",
        slug: "trips",
        display_name: "Trips",
      }) as never,
    )}`;
    await waitFor(making.lost, { timeout: 15_000 });
    await allDone();
    const rows = await openRows(
      "dav_collections",
      ctx.pgSql`SELECT * FROM dav_collections WHERE deleted_at IS NULL`,
    );
    expect(rows.filter((row) => (row.href as string).includes("/trips/"))).toHaveLength(1);
  });
});

describe("E2E: a discarded calendar change is told of, whatever breaks", () => {
  test("the process dies between taking the server's version and saying so", async () => {
    await setup();
    const id = await mirroredEvent();
    // The other program saves first; the mirror has not seen it yet.
    let hold = true;
    relay.onRequest((sent) => (hold && sent !== "PUT" ? 503 : "pass"));
    await other.put(`${home}event-1.ics`, sampleEvent("event-1", "theirs"), "text/calendar", {});
    const pause = await pauseAt(ctx.pgSql, { table: "dav_notifications", event: "INSERT" });
    hold = false;
    await change(id, "mine");
    await pause.reached();
    await service.crash();
    await pause.release();
    service = await startService(ctx.schema);

    await allDone();
    expect(await live()).toMatchObject([{ id, summary: "theirs" }]);
    expect(await notices()).toMatchObject([{ error_class: "conflict" }]);
  });

  test("the database goes away while a landed change is recorded: done without a restart", async () => {
    await setup();
    const id = await mirroredEvent();
    const pause = await pauseAt(ctx.pgSql, {
      table: "dav_objects",
      event: "UPDATE",
      when: "NEW.etag IS DISTINCT FROM OLD.etag",
    });
    await change(id, "after");
    await pause.reached();
    const back = service.pg.outage(4_000);
    await pause.release();
    await back;

    await allDone();
    expect(await live()).toMatchObject([{ id, summary: "after" }]);
    expect(await notices()).toHaveLength(0);
  });
});
