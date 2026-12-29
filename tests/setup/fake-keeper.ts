import {
  createHash,
  createHmac,
  createPublicKey,
  diffieHellman,
  encapsulate,
  generateKeyPairSync,
} from "node:crypto";
import { createServer, type IncomingMessage } from "node:http";
import type { AddressInfo } from "node:net";
import { LockedError } from "../../src/keys/account-seal.js";
import { combine, contextString, schedule, sealWith } from "../../src/keys/hpke.js";
import { OutdatedError } from "../../src/keys/keeper-client.js";
import { testKeys } from "./test-keys.js";

const SPKI_MLKEM768 = Buffer.from("308204b2300b0609608648016503040402038204a100", "hex");
const SPKI_X25519 = Buffer.from("302a300506032b656e032100", "hex");
const spki = (prefix: Buffer, raw: Buffer) =>
  createPublicKey({ key: Buffer.concat([prefix, raw]), format: "der", type: "spki" });

/** The sending half of what `src/keys/hpke.ts` opens. */
export function sealTo(publicHalf: Buffer, info: Buffer, plain: Buffer): Buffer {
  const own = publicHalf.subarray(1184);
  const { sharedKey, ciphertext } = encapsulate(spki(SPKI_MLKEM768, publicHalf.subarray(0, 1184)));
  const pair = generateKeyPairSync("x25519");
  const ephemeral = pair.publicKey.export({ format: "der", type: "spki" }).subarray(-32);
  const agreed = diffieHellman({
    privateKey: pair.privateKey,
    publicKey: spki(SPKI_X25519, own),
  });
  const { key, nonce } = schedule(combine(sharedKey, agreed, ephemeral, own), info);
  return Buffer.concat([ciphertext, ephemeral, sealWith(key, nonce, plain)]);
}

export interface FakeKeeper {
  port: number;
  secret: string;
  close(): Promise<void>;
}

/**
 * A keeper that speaks the real protocol over the shared-secret gate and hands out the keys
 * of `testKeys`, for running the service as a process of its own.
 */
export async function startFakeKeeper(): Promise<FakeKeeper> {
  const secret = "a secret shared by the keeper and the sync service of a test";
  const mac = (...parts: (string | Buffer)[]) => {
    const made = createHmac("sha256", secret);
    for (const part of parts) made.update(createHash("sha256").update(part).digest());
    return made.digest("hex");
  };
  const read = async (req: IncomingMessage) => {
    const chunks: Buffer[] = [];
    for await (const chunk of req) chunks.push(chunk as Buffer);
    return Buffer.concat(chunks);
  };

  async function answer(path: string, body: Buffer): Promise<[number, object]> {
    const asked = JSON.parse(body.toString());
    if (path === "/state") {
      const versions = Object.entries(asked.persons as Record<string, [number, string]>).map(
        ([holderId, [generation, keyId]]) => ({ holderId, generation, keyId }),
      );
      const { open, known } = await testKeys.unlocked(versions);
      if (!known) return [503, { state: "filling" }];
      const persons = versions.map((v) => [v.holderId, open.has(v.holderId) ? "open" : "locked"]);
      return [200, { copy: "one", filled: true, persons: Object.fromEntries(persons) }];
    }
    const wrapped = asked.wrapped as { id: string; key: string }[];
    try {
      const keys = await testKeys.keys(
        { holderId: asked.person, generation: asked.generation, keyId: asked.key_id },
        wrapped.map(({ id, key }) => ({ id, wrapped: Buffer.from(key, "base64") })),
      );
      const header = JSON.stringify([asked.person, wrapped.map(({ id }) => ["account", id])]);
      const info = contextString("hand-over", createHash("sha256").update(header).digest("hex"));
      const sealed = sealTo(Buffer.from(asked.public, "base64"), info, Buffer.concat(keys));
      return [200, { keys: header, sealed: sealed.toString("base64") }];
    } catch (err) {
      if (err instanceof OutdatedError) return [409, { state: "outdated" }];
      if (err instanceof LockedError) return [423, { state: "locked" }];
      throw err;
    }
  }

  const server = createServer(async (req, res) => {
    const body = await read(req);
    if (req.headers["x-keeper-mac"] !== mac("request", req.url as string, body)) {
      res.writeHead(401).end('{"state":"unproven"}');
      return;
    }
    const [status, reply] = await answer(req.url as string, body);
    const text = JSON.stringify(reply);
    res.writeHead(status, { "x-keeper-mac": mac("reply", body, status + text) }).end(text);
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  return {
    port: (server.address() as AddressInfo).port,
    secret,
    close: () => {
      server.closeAllConnections();
      return new Promise((resolve) => server.close(() => resolve()));
    },
  };
}
