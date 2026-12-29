import { createHash, createHmac, timingSafeEqual } from "node:crypto";
import { lookup } from "node:dns/promises";
import { readFileSync } from "node:fs";
import { createServer, type Server } from "node:http";
import { Agent, request } from "undici";
import { createLogger } from "../util/logger.js";
import { LockedError } from "./account-seal.js";
import { contextString, Recipient } from "./hpke.js";

const log = createLogger("keeper");

/** Which version of a person's key is current, as the database says. */
export interface HolderVersion {
  holderId: string;
  generation: number;
  keyId: string;
}

export interface WrappedKey {
  /** The name the key was wrapped under. */
  id: string;
  wrapped: Buffer;
}

export interface Unlocked {
  open: Set<string>;
  /**
   * Whether a copy that knows who is unlocked was among those that answered. Without one,
   * not being in `open` says nothing about a person.
   */
  known: boolean;
}

/** The key service as the vault sees it. */
export interface KeyService {
  /**
   * The keys behind `wrapped`, in that order.
   * @throws LockedError when the person is not unlocked or nobody could say
   * @throws OutdatedError when the version is not the current one
   */
  keys(version: HolderVersion, wrapped: WrappedKey[]): Promise<Buffer[]>;
  /** Which of these persons are unlocked under the version named. */
  unlocked(versions: HolderVersion[]): Promise<Unlocked>;
  close?(): Promise<void>;
}

/** The version named is older than the current one: read it again. */
export class OutdatedError extends Error {}

/** How a request proves who sent it. */
interface Gate {
  headers(path: string, body: string): Record<string, string>;
  /** Throws when the reply does not come from the keeper. */
  check(body: string, status: number, reply: Buffer, headers: Record<string, unknown>): void;
}

export interface KeeperClientConfig {
  host: string;
  port: number;
  gate: "secret" | "kubernetes";
  secretFile?: string;
  tokenFile?: string;
  recipientPort: number;
  requestTimeoutMs: number;
  /** How long to keep asking while a copy says "ask another, or again in a moment". */
  patienceMs: number;
}

const RETRY_PAUSE_MS = 250;
const MIN_SECRET_LENGTH = 32;

function mac(secret: string, ...parts: (string | Buffer)[]): string {
  const made = createHmac("sha256", secret);
  for (const part of parts) made.update(createHash("sha256").update(part).digest());
  return made.digest("hex");
}

/** A file both sides have: compose, a single host. */
export function secretGate(secretFile: string): Gate {
  const secret = readFileSync(secretFile, "utf8").trim();
  if (secret.length < MIN_SECRET_LENGTH) {
    throw new Error(`keeper.secret_file needs at least ${MIN_SECRET_LENGTH} characters`);
  }
  return {
    headers: (path, body) => ({
      "x-keeper-role": "sync",
      "x-keeper-mac": mac(secret, "request", path, body),
    }),
    check: (body, status, reply, headers) => {
      const wanted = Buffer.from(
        mac(secret, "reply", body, Buffer.concat([Buffer.from(String(status)), reply])),
      );
      const given = Buffer.from(String(headers["x-keeper-mac"] ?? ""));
      if (given.length !== wanted.length || !timingSafeEqual(given, wanted)) {
        throw new Error("a reply does not carry the keeper's proof");
      }
    },
  };
}

/** The pod's own service-account token, read for every request since the kubelet replaces it. */
function tokenGate(tokenFile: string): Gate {
  return {
    headers: () => ({ authorization: `Bearer ${readFileSync(tokenFile, "utf8").trim()}` }),
    check: () => {},
  };
}

type Answer = { status: number; body: Record<string, unknown> };

/**
 * Asks the keeper for account keys. Several copies may stand behind the name; they are asked
 * one after the other, and only what they say together decides whether somebody is locked.
 */
export class KeeperClient implements KeyService {
  private readonly gate: Gate;
  private readonly recipient = new Recipient();
  private readonly agent = new Agent();
  private listener: Server | null = null;
  /** The highest generation sent per person: a lower one means the database was set back. */
  private readonly highest = new Map<string, number>();

  constructor(private readonly config: KeeperClientConfig) {
    this.gate =
      config.gate === "secret"
        ? secretGate(config.secretFile as string)
        : tokenGate(config.tokenFile as string);
  }

  /** On Kubernetes the keeper seals only to the key this pod shows at its own address. */
  async listen(): Promise<void> {
    if (this.config.gate !== "kubernetes") return;
    const shown = this.recipient.publicHalf.toString("base64");
    const server = createServer((_req, res) => {
      res.writeHead(200, { "content-type": "text/plain" });
      res.end(shown);
    });
    await new Promise<void>((resolve, reject) => {
      server.once("error", reject);
      server.listen(this.config.recipientPort, resolve);
    });
    this.listener = server;
  }

  async close(): Promise<void> {
    this.listener?.close();
    this.listener = null;
    await this.agent.destroy();
  }

  async keys(version: HolderVersion, wrapped: WrappedKey[]): Promise<Buffer[]> {
    this.guardAgainstSetBack(version);
    const body = JSON.stringify({
      person: version.holderId,
      generation: version.generation,
      key_id: version.keyId,
      public: this.recipient.publicHalf.toString("base64"),
      port: this.config.gate === "kubernetes" ? this.config.recipientPort : 0,
      wrapped: wrapped.map((key) => ({
        kind: "account",
        id: key.id,
        key: key.wrapped.toString("base64"),
      })),
    });
    const answer = await this.askUntilAnswered("/keys", body);
    return this.openKeys(answer, version.holderId, wrapped);
  }

  async unlocked(versions: HolderVersion[]): Promise<Unlocked> {
    const open = new Set<string>();
    let known = false;
    const persons = Object.fromEntries(
      versions
        .filter((v) => v.generation >= (this.highest.get(v.holderId) ?? 0))
        .map((v) => [v.holderId, [v.generation, v.keyId]]),
    );
    const body = JSON.stringify({ persons });
    // Each copy speaks for itself here, and one that holds the key is enough.
    for (const address of await this.copies()) {
      const answer = await this.ask(address, "/state", body);
      if (answer?.status !== 200) continue;
      if (answer.body.filled) known = true;
      for (const [person, state] of Object.entries(answer.body.persons as object)) {
        if (state === "open") open.add(person);
      }
    }
    return { open, known };
  }

  private guardAgainstSetBack(version: HolderVersion): void {
    const highest = this.highest.get(version.holderId) ?? 0;
    if (version.generation < highest) {
      log.error(
        { holderId: version.holderId, generation: version.generation, highest },
        "The database names an older key version than before: was it restored from a backup?",
      );
      throw new LockedError("unreachable");
    }
    this.highest.set(version.holderId, version.generation);
  }

  private openKeys(answer: Answer, holderId: string, wrapped: WrappedKey[]): Buffer[] {
    const header = String(answer.body.keys);
    const expected = JSON.stringify([holderId, wrapped.map((key) => ["account", key.id])]);
    if (JSON.stringify(JSON.parse(header)) !== expected) {
      throw new Error("the keeper answered for other keys than the ones asked for");
    }
    const info = contextString("hand-over", createHash("sha256").update(header).digest("hex"));
    const plain = this.recipient.open(Buffer.from(String(answer.body.sealed), "base64"), info);
    if (plain.length !== wrapped.length * 32) {
      throw new Error("the keeper handed over another number of keys");
    }
    const keys = wrapped.map((_, index) =>
      Buffer.from(plain.subarray(index * 32, index * 32 + 32)),
    );
    plain.fill(0);
    return keys;
  }

  /** Locked is what a copy says while no copy says "ask another". */
  private async askUntilAnswered(path: string, body: string): Promise<Answer> {
    const deadline = Date.now() + this.config.patienceMs;
    while (true) {
      let locked = false;
      let unsure = false;
      for (const address of await this.copies()) {
        const answer = await this.ask(address, path, body);
        if (!answer) continue;
        if (answer.status === 200) return answer;
        if (answer.status === 409) throw new OutdatedError("the keeper knows a newer version");
        if (answer.status === 423) locked = true;
        else if (answer.status === 503) unsure = true;
        else {
          log.error({ status: answer.status, state: answer.body.state }, "The keeper refused");
        }
      }
      if (locked && !unsure) throw new LockedError("locked");
      if (Date.now() >= deadline) throw new LockedError("unreachable");
      await new Promise((resolve) => setTimeout(resolve, RETRY_PAUSE_MS));
    }
  }

  private async copies(): Promise<string[]> {
    try {
      const found = await lookup(this.config.host, { all: true });
      return found.map(({ address, family }) => (family === 6 ? `[${address}]` : address));
    } catch (err) {
      log.warn({ err }, "The keeper's name does not resolve");
      return [];
    }
  }

  /** One request to one copy; null when it gave no answer that can be trusted. */
  private async ask(address: string, path: string, body: string): Promise<Answer | null> {
    try {
      const response = await request(`http://${address}:${this.config.port}${path}`, {
        method: "POST",
        headers: { "content-type": "application/json", ...this.gate.headers(path, body) },
        body,
        dispatcher: this.agent,
        headersTimeout: this.config.requestTimeoutMs,
        bodyTimeout: this.config.requestTimeoutMs,
        signal: AbortSignal.timeout(this.config.requestTimeoutMs),
      });
      const reply = Buffer.from(await response.body.arrayBuffer());
      if (response.statusCode !== 401) {
        this.gate.check(body, response.statusCode, reply, response.headers);
      }
      return { status: response.statusCode, body: JSON.parse(reply.toString("utf8")) };
    } catch (err) {
      log.warn({ err, copy: address }, "A copy of the keeper did not answer");
      return null;
    }
  }
}
