import { createCipheriv, createDecipheriv, createHmac, hkdfSync, randomBytes } from "node:crypto";
import { zstdCompressSync, zstdDecompressSync } from "node:zlib";

/**
 * The form of a sealed value, a blind hash and a digest, as `docs/consumer-contract.md`
 * (Sealed values) defines it. `tests/fixtures/seal-vectors.json` holds values this file
 * and the consumer's implementation both reproduce.
 *
 *     magic (2) | version (1) | key id (8) | nonce (12) | ciphertext | tag (16)
 */

const PREFIX = Buffer.from("a55e01", "hex");
const KEY_ID_LENGTH = 8;
const NONCE_LENGTH = 12;
const TAG_LENGTH = 16;
const HEADER_LENGTH = PREFIX.length + KEY_ID_LENGTH;
const RAW = 0;
const ZSTD = 1;
/** Below this a zstd frame costs about what it saves. */
const COMPRESS_FROM = 128;

export const BLIND_HASH_LENGTH = 16;
export const DIGEST_LENGTH = 32;

export class NotSealedError extends Error {}
export class SealBrokenError extends Error {}

/** The working keys of one account: one seals and is named by `keyId`, the other hashes. */
export interface SealKey {
  keyId: Buffer;
  valueKey: Buffer;
  blindKey: Buffer;
}

function derive(secret: Buffer, purpose: string): Buffer {
  return Buffer.from(
    hkdfSync("sha256", secret, Buffer.alloc(0), `mail-verdict/seal/v1/${purpose}`, 32),
  );
}

export function sealKeyFromSecrets(
  keyId: Buffer,
  sealSecret: Buffer,
  lookupSecret: Buffer,
): SealKey {
  if (keyId.length !== KEY_ID_LENGTH || sealSecret.length !== 32 || lookupSecret.length !== 32) {
    throw new Error("a seal key needs an 8-byte id and two 32-byte secrets");
  }
  return { keyId, valueKey: derive(sealSecret, "value"), blindKey: derive(lookupSecret, "blind") };
}

/** Which key a stored value names. */
export function keyIdOf(sealed: Buffer, domain: string): Buffer {
  if (
    sealed.length < HEADER_LENGTH + NONCE_LENGTH + 1 + TAG_LENGTH ||
    !sealed.subarray(0, PREFIX.length).equals(PREFIX)
  ) {
    throw new NotSealedError(`${domain} holds a value that is not sealed`);
  }
  return sealed.subarray(PREFIX.length, HEADER_LENGTH);
}

export function seal(
  key: SealKey,
  plaintext: Buffer,
  domain: string,
  options: { compress?: boolean; nonce?: Buffer } = {},
): Buffer {
  let body = Buffer.concat([Buffer.from([RAW]), plaintext]);
  if ((options.compress ?? true) && plaintext.length >= COMPRESS_FROM) {
    const packed = zstdCompressSync(plaintext);
    if (packed.length < plaintext.length) body = Buffer.concat([Buffer.from([ZSTD]), packed]);
  }
  const header = Buffer.concat([PREFIX, key.keyId]);
  const nonce = options.nonce ?? randomBytes(NONCE_LENGTH);
  const cipher = createCipheriv("aes-256-gcm", key.valueKey, nonce);
  cipher.setAAD(Buffer.concat([header, Buffer.from(domain)]));
  return Buffer.concat([header, nonce, cipher.update(body), cipher.final(), cipher.getAuthTag()]);
}

export function open(key: SealKey, sealed: Buffer, domain: string): Buffer {
  keyIdOf(sealed, domain);
  const header = sealed.subarray(0, HEADER_LENGTH);
  const nonce = sealed.subarray(HEADER_LENGTH, HEADER_LENGTH + NONCE_LENGTH);
  const decipher = createDecipheriv("aes-256-gcm", key.valueKey, nonce);
  decipher.setAAD(Buffer.concat([header, Buffer.from(domain)]));
  decipher.setAuthTag(sealed.subarray(sealed.length - TAG_LENGTH));
  let body: Buffer;
  try {
    body = Buffer.concat([
      decipher.update(sealed.subarray(HEADER_LENGTH + NONCE_LENGTH, sealed.length - TAG_LENGTH)),
      decipher.final(),
    ]);
  } catch {
    throw new SealBrokenError(`a value of ${domain} does not authenticate`);
  }
  return body[0] === ZSTD ? zstdDecompressSync(body.subarray(1)) : body.subarray(1);
}

/** The keyed hash a sealed column is looked up or compared by. */
export function blindHash(
  key: SealKey,
  content: Buffer | string,
  domain: string,
  length = BLIND_HASH_LENGTH,
): Buffer {
  return createHmac("sha256", key.blindKey)
    .update(Buffer.concat([Buffer.from(domain), Buffer.from([0])]))
    .update(content)
    .digest()
    .subarray(0, length);
}

/** What `messages.msg_key` is the blind hash of, in the domain `message.msg_key`. */
export function msgKeyContent(message: {
  messageId: string | null;
  from: string | null;
  subject: string | null;
  receivedAt: Date | null;
  sizeBytes: number | null;
}): Buffer {
  const fields = message.messageId
    ? [message.messageId, message.from ?? ""]
    : [
        "",
        message.from ?? "",
        message.subject ?? "",
        message.receivedAt ? `${message.receivedAt.toISOString().slice(0, 19)}Z` : "",
        message.sizeBytes === null ? "" : String(message.sizeBytes),
      ];
  return Buffer.from(fields.join("\x1f"));
}

/** `messages.keywords_hashes` for a list of keywords: one hash each, distinct, in byte order. */
export function keywordHashes(key: SealKey, keywords: string[]): Buffer[] {
  const hashes = new Map(
    keywords.map((keyword) => [blindHash(key, keyword, "message.keyword").toString("hex"), 0]),
  );
  return [...hashes.keys()].sort().map((hex) => Buffer.from(hex, "hex"));
}
