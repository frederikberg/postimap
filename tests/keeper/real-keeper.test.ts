import { randomBytes, randomUUID } from "node:crypto";
import { writeFileSync } from "node:fs";
import type { ImapFlow } from "imapflow";
import { afterEach, describe, expect, test } from "vitest";
import { AccountSeal } from "../../src/keys/account-seal.js";
import { sealKeyFromSecrets } from "../../src/seal/codec.js";
import { env } from "../setup/env.js";
import {
  type FakeKubernetes,
  type FakePod,
  podSpec,
  startFakeKubernetes,
} from "../setup/fake-kubernetes.js";
import { connectImap } from "../setup/imap-helpers.js";
import { rawMail } from "../setup/moment-context.js";
import { type Person, type RealKeeper, startRealKeeper } from "../setup/real-keeper.js";
import { type ServiceProcess, serviceProcess } from "../setup/service-process.js";
import { waitFor } from "../setup/wait-for.js";

let keeper: RealKeeper;
let service: ServiceProcess;
let api: FakeKubernetes | null = null;
let mua: ImapFlow;
let person: Person;
let accountId: string;
let seal: AccountSeal;
let stored: { id: string; wrapped: Buffer; secret: Buffer }[];

afterEach(async () => {
  await service?.close();
  await mua?.logout().catch(() => {});
  await keeper?.stop();
  await api?.close();
  api = null;
});

/** What the application does for a new account, with keys that only the real keeper could make. */
async function addAccount(): Promise<void> {
  accountId = randomUUID();
  const user = `keeper-${accountId.slice(0, 8)}@test.local`;
  mua = await connectImap({ user, password: env.MAIL_PASSWORD });
  person = await keeper.createPerson();
  stored = await keeper.newKeys(person, [`seal-${accountId}`, `lookup-${accountId}`]);
  const keyId = randomBytes(8);
  const key = sealKeyFromSecrets(keyId, stored[0].secret, stored[1].secret);
  const ring = { current: key, byId: new Map([[keyId.toString("hex"), key]]) };
  seal = new AccountSeal(accountId, { ring: () => ring, epoch: () => 0 });
  const imap = { host: env.IMAP_HOST, port: env.IMAP_PORT, user, password: env.MAIL_PASSWORD };
  await service.sql.begin(async (tx) => {
    await tx`INSERT INTO key_holders (id, generation, key_id)
             VALUES (${person.id}, ${person.generation}, ${person.keyId})`;
    await tx`INSERT INTO accounts (id, key_holder_id, name, connection)
             VALUES (${accountId}, ${person.id}, ${seal.sealText("account.name", "mine")},
                     ${seal.sealJson("account.connection", { imap, smtp: null })})`;
    await tx`INSERT INTO account_keys (account_id, purpose, key_id, wrap_id, wrapped)
             VALUES (${accountId}, 'seal', ${keyId}, ${stored[0].id}, ${stored[0].wrapped}),
                    (${accountId}, 'lookup', NULL, ${stored[1].id}, ${stored[1].wrapped})`;
  });
}

/** Mail comes in, and the application opens with its own copy of the key what the service sealed. */
async function mailArrives(subject: string): Promise<void> {
  await mua.append("INBOX", rawMail(subject));
  await waitFor(
    async () => {
      const rows = await service.sql`SELECT envelope FROM messages`;
      return rows.some(
        (row) =>
          seal.openJson<{ subject: string }>("message.envelope", row.envelope).subject === subject,
      );
    },
    { timeout: 20_000 },
  );
}

const state = async () => (await service.sql`SELECT state FROM accounts`)[0].state;
const reaches = (wanted: string) =>
  waitFor(async () => (await state()) === wanted, { timeout: 30_000 });

/** The database's half of a changed person key, committed as the application does. */
async function changePersonKey(): Promise<void> {
  const wrapped = await keeper.change(person, stored);
  stored = stored.map((key, index) => ({ ...key, wrapped: wrapped[index].wrapped }));
  await service.sql.begin(async (tx) => {
    await tx`UPDATE key_holders SET generation = ${person.generation}, key_id = ${person.keyId}
             WHERE id = ${person.id} AND generation = ${person.generation - 1}`;
    for (const { id, wrapped: key } of wrapped) {
      await tx`UPDATE account_keys SET wrapped = ${key} WHERE wrap_id = ${id}`;
    }
  });
}

/** What every gate has to carry: keys come, survive the keeper, change, and are waited for. */
async function lifeWithTheKeeper(): Promise<void> {
  await service.start();
  await addAccount();
  await mailArrives("first");

  await changePersonKey();
  await mailArrives("under the person's new key");

  // Every copy restarted: nobody is unlocked there, and mail goes on.
  await keeper.restart();
  await new Promise((resolve) => setTimeout(resolve, 3_000));
  await mailArrives("with an empty keeper");
  expect(await state()).toBe("active");

  // This process gone as well: now nobody has the keys, until a device unlocks.
  await service.kill();
  await service.start();
  await reaches("locked");
  await keeper.unlock(person);
  await reaches("active");
  await mailArrives("after the unlock");
}

describe("the real keeper behind the shared-secret gate", () => {
  test("hands over keys that open and seal what the application holds", async () => {
    keeper = await startRealKeeper();
    service = await serviceProcess({
      port: keeper.port,
      secret: keeper.syncSecret,
      close: async () => {},
    });
    await lifeWithTheKeeper();
  });

  test("a service with another secret gets nothing", async () => {
    keeper = await startRealKeeper();
    service = await serviceProcess({
      port: keeper.port,
      secret: "not the secret the keeper has for this service",
      close: async () => {},
    });
    await service.start();
    await addAccount();
    await reaches("locked");
    expect(await service.sql`SELECT 1 FROM messages`).toHaveLength(0);
  });
});

describe("the real keeper behind the Kubernetes gate, before a stand-in API server", () => {
  let sync: FakePod;
  let tokenFile: string;

  async function freePorts(): Promise<[number, number]> {
    const base = 20_000 + Math.floor(Math.random() * 10_000);
    return [base, base + 1];
  }

  async function setup(shownAt?: number): Promise<void> {
    api = await startFakeKubernetes();
    const [appPort, syncPort] = await freePorts();
    const pod = (role: string, port: number): FakePod => {
      const spec = podSpec(role, port);
      (api as FakeKubernetes).shapes[role] = { serviceAccount: role, ports: [port], pod: spec };
      const made = {
        name: `${role}-0`,
        uid: randomUUID(),
        token: randomUUID(),
        serviceAccount: role,
        spec: structuredClone(spec),
        ip: "127.0.0.1",
      };
      (api as FakeKubernetes).pods.set(made.name, made);
      return made;
    };
    const app = pod("app", appPort);
    sync = pod("sync", syncPort);
    keeper = await startRealKeeper({ api, appToken: () => app.token, appPort });
    service = await serviceProcess(
      { port: keeper.port, secret: sync.token, close: async () => {} },
      {
        POSTIMAP_KEEPER_GATE: "kubernetes",
        POSTIMAP_KEEPER_RECIPIENT_PORT: String(shownAt ?? syncPort),
      },
    );
    // The file `serviceProcess` writes its secret to is where the kubelet would put the token.
    tokenFile = service.secretFile;
  }

  test("keys come through token, pod shape and the key shown at the pod's own address", async () => {
    await setup();
    await lifeWithTheKeeper();
    expect(new Set((api as FakeKubernetes).requests)).toEqual(
      new Set([
        "POST /apis/authentication.k8s.io/v1/tokenreviews",
        "GET /api/v1/namespaces/mail/configmaps/pod-shapes",
        "GET /api/v1/namespaces/mail/pods/app-0",
        "GET /api/v1/namespaces/mail/pods/sync-0",
      ]),
    );

    // The kubelet replaces the token; the old one is worth nothing from then on.
    sync.token = randomUUID();
    writeFileSync(tokenFile, sync.token);
    await changePersonKey();
    await mailArrives("with the replaced token");
  });

  test("a pod with a container more than the chart's gets nothing", async () => {
    await setup();
    (sync.spec.containers as object[]).push({ name: "guest", image: "guest" });
    await service.start();
    await addAccount();
    await reaches("locked");
    expect(await keeper.log()).toContain("is not the chart's sync pod");
  });

  test("a service that shows its key at a port the chart does not list gets nothing", async () => {
    await setup(19_999);
    await service.start();
    await addAccount();
    await reaches("locked");
    expect(await service.sql`SELECT 1 FROM messages`).toHaveLength(0);
  });
});
