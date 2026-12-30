import { randomUUID } from "node:crypto";
import { describe, expect, test } from "vitest";
import type { CollectionKind, DavClient } from "../../../src/dav/client.js";
import { discoverCollections, discoverHomes } from "../../../src/dav/discovery.js";
import {
  createTestAddressbook,
  createTestCalendar,
  testDavClient,
} from "../../setup/dav-helpers.js";

async function nameOf(client: DavClient, url: string, kind: CollectionKind) {
  const homes = await discoverHomes(client);
  const home = kind === "calendar" ? homes.calendarHomeUrl : homes.addressbookHomeUrl;
  const found = await discoverCollections(client, home as string, kind);
  return found.find((c) => c.href === url)?.displayName;
}

describe("DAV collections: the name a person gave", () => {
  test("a new calendar carries it", async () => {
    const client = testDavClient(`names-${randomUUID().slice(0, 8)}`);
    const url = await createTestCalendar(client, "cal-a", "Familie & Ferien");

    expect(await nameOf(client, url, "calendar")).toBe("Familie & Ferien");
  });

  test("a new address book carries it", async () => {
    const client = testDavClient(`names-${randomUUID().slice(0, 8)}`);
    const url = await createTestAddressbook(client, "ab-a", "Nachbarn");

    expect(await nameOf(client, url, "addressbook")).toBe("Nachbarn");
  });
});
