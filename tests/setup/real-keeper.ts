import { createHash, createHmac, randomBytes, randomUUID } from "node:crypto";
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import { GenericContainer, type StartedTestContainer } from "testcontainers";
import { contextString, Recipient } from "../../src/keys/hpke.js";
import { sealTo } from "./fake-keeper.js";
import { AUDIENCE, type FakeKubernetes, NAMESPACE, SHAPES } from "./fake-kubernetes.js";
import { waitFor } from "./wait-for.js";

/** The image under test. Its repository builds it: `docker build -t <name> <keeper folder>`. */
function image(): string {
  const name = process.env.POSTIMAP_TEST_KEEPER_IMAGE;
  if (!name) throw new Error("POSTIMAP_TEST_KEEPER_IMAGE must name an image of the real keeper");
  return name;
}

export interface Person {
  id: string;
  generation: number;
  keyId: string;
  opener: { id: string; secret: Buffer; entry: object };
}

export interface RealKeeper {
  port: number;
  /** The sync service's secret on the shared-secret gate. */
  syncSecret: string;
  /** A person with a key of their own, unlocked. */
  createPerson(): Promise<Person>;
  unlock(person: Person): Promise<void>;
  /** New keys, as rows would hold them, and what is in them. */
  newKeys(
    person: Person,
    ids: string[],
  ): Promise<{ id: string; wrapped: Buffer; secret: Buffer }[]>;
  /** A new key for the person, with the wrapped keys made again under it. */
  change(
    person: Person,
    wrapped: { id: string; wrapped: Buffer }[],
  ): Promise<{ id: string; wrapped: Buffer }[]>;
  /** End the copy and start it again: it comes back holding nothing. */
  restart(): Promise<void>;
  log(): Promise<string>;
  stop(): Promise<void>;
}

const b64 = (bytes: Buffer) => bytes.toString("base64");

/** The keeper's real image, and the application's side of its protocol. */
export async function startRealKeeper(kubernetes?: {
  api: FakeKubernetes;
  /** The application pod's current token. */
  appToken: () => string;
  /** Where the application pod shows its key. */
  appPort: number;
}): Promise<RealKeeper> {
  const port = await new Promise<number>((resolve) => {
    const probe = createServer().listen(0, "127.0.0.1", () => {
      const found = (probe.address() as AddressInfo).port;
      probe.close(() => resolve(found));
    });
  });
  const secrets = { keeper: secret(), app: secret(), sync: secret() };
  const account = "/var/run/secrets/kubernetes.io/serviceaccount";
  const file = (target: string, content: string) => ({ target, content, mode: 0o444 });
  // On the host's network: the keeper has to reach the address its callers show their keys at.
  const container: StartedTestContainer = await new GenericContainer(image())
    .withNetworkMode("host")
    .withEnvironment({
      KEEPER_PORT: String(port),
      KEEPER_COPIES: "1",
      KEEPER_PEERS: "",
      ...(kubernetes
        ? {
            KEEPER_GATE: "kubernetes",
            KEEPER_SHAPES: SHAPES,
            KEEPER_AUDIENCE: AUDIENCE,
            KEEPER_TOKEN: "/run/keeper/token",
            KUBERNETES_SERVICE_HOST: "127.0.0.1",
            KUBERNETES_SERVICE_PORT: String(kubernetes.api.port),
          }
        : { KEEPER_GATE: "secrets", KEEPER_SECRETS: "/run/keeper" }),
    })
    .withCopyContentToContainer(
      kubernetes
        ? [
            file("/run/keeper/token", "unused with one copy"),
            file(`${account}/token`, kubernetes.api.keeperToken),
            file(`${account}/ca.crt`, kubernetes.api.ca),
            file(`${account}/namespace`, NAMESPACE),
          ]
        : Object.entries(secrets).map(([role, value]) => file(`/run/keeper/${role}`, value)),
    )
    .start();
  const ready = () =>
    waitFor(
      () =>
        fetch(`http://127.0.0.1:${port}/ready`).then(
          (r) => r.ok,
          () => false,
        ),
      { timeout: 30_000, interval: 200 },
    );
  await ready();

  const recipient = new Recipient();
  const shown = kubernetes
    ? createServer((_req, res) => res.end(b64(recipient.publicHalf))).listen(kubernetes.appPort)
    : null;

  // biome-ignore lint/suspicious/noExplicitAny: the answers of six requests
  async function ask(path: string, body: object): Promise<any> {
    const text = JSON.stringify(body);
    const made = createHmac("sha256", secrets.app);
    for (const part of ["request", path, text]) {
      made.update(createHash("sha256").update(part).digest());
    }
    const headers: Record<string, string> = kubernetes
      ? { authorization: `Bearer ${kubernetes.appToken()}` }
      : { "x-keeper-role": "app", "x-keeper-mac": made.digest("hex") };
    const response = await fetch(`http://127.0.0.1:${port}${path}`, {
      method: "POST",
      headers: { "content-type": "application/json", ...headers },
      body: text,
    });
    const reply = await response.text();
    if (response.status !== 200) throw new Error(`${path}: ${response.status} ${reply}`);
    return JSON.parse(reply);
  }

  const about = (person: Person) => ({
    person: person.id,
    generation: person.generation,
    key_id: person.keyId,
  });

  async function sealedSecret(person: string, opener: string, value: Buffer) {
    const transport = await ask("/transport", {});
    const info = contextString("device secret", person, opener);
    const sealed = sealTo(Buffer.from(transport.hybrid, "base64"), info, value);
    return { copy: transport.copy, secret: b64(sealed), classic: false };
  }

  return {
    port,
    syncSecret: secrets.sync,
    createPerson: async () => {
      const id = randomUUID();
      const opener = { id: randomUUID(), secret: randomBytes(32) };
      const made = await ask("/create", {
        person: id,
        generation: 1,
        opener: opener.id,
        ...(await sealedSecret(id, opener.id, opener.secret)),
        tag: [],
      });
      return {
        id,
        generation: made.generation,
        keyId: made.key_id,
        opener: { ...opener, entry: made.opener },
      };
    },
    unlock: async (person) => {
      const { id, secret: value, entry } = person.opener;
      await ask("/unlock", {
        ...about(person),
        entry,
        ...(await sealedSecret(person.id, id, value)),
        tag: [],
      });
    },
    newKeys: async (person, ids) => {
      const items = ids.map((id) => ({ kind: "account", id }));
      const { wrapped } = await ask("/keys/new", { ...about(person), items });
      const handed = await ask("/keys", {
        ...about(person),
        public: b64(recipient.publicHalf),
        port: kubernetes?.appPort ?? 0,
        wrapped,
      });
      const digest = createHash("sha256").update(handed.keys).digest("hex");
      const plain = recipient.open(
        Buffer.from(handed.sealed, "base64"),
        contextString("hand-over", digest),
      );
      return ids.map((id, index) => ({
        id,
        wrapped: Buffer.from(wrapped[index].key, "base64"),
        secret: Buffer.from(plain.subarray(index * 32, index * 32 + 32)),
      }));
    },
    change: async (person, wrapped) => {
      const made = await ask("/change", {
        ...about(person),
        openers: [person.opener.entry],
        remove: [],
        wrapped: wrapped.map(({ id, wrapped: key }) => ({ kind: "account", id, key: b64(key) })),
        new: [],
        tagged: [],
      });
      person.generation = made.generation;
      person.keyId = made.key_id;
      person.opener.entry = made.openers[0];
      return made.wrapped.map((row: { id: string; key: string }) => ({
        id: row.id,
        wrapped: Buffer.from(row.key, "base64"),
      }));
    },
    restart: async () => {
      await container.restart();
      await ready();
    },
    log: async () => {
      const stream = await container.logs();
      const chunks: Buffer[] = [];
      stream.on("data", (chunk) => chunks.push(Buffer.from(chunk)));
      await new Promise((resolve) => setTimeout(resolve, 500));
      stream.destroy();
      return Buffer.concat(chunks).toString();
    },
    stop: async () => {
      shown?.close();
      await container.stop();
    },
  };
}

const secret = () => randomBytes(32).toString("hex");
