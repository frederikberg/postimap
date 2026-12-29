import {
  createCipheriv,
  createDecipheriv,
  createHash,
  createHmac,
  createPrivateKey,
  createPublicKey,
  decapsulate,
  diffieHellman,
  type KeyObject,
  randomBytes,
} from "node:crypto";

/**
 * Opening what the keeper seals to this process: HPKE (RFC 9180) in base mode with X-Wing
 * (ML-KEM-768 and X25519), HKDF-SHA256 and ChaCha20-Poly1305. The keeper's
 * `docs/protocol.md` is the authority; `tests/fixtures/keeper-protocol.json` holds its
 * recorded values.
 */

const MLKEM_CIPHERTEXT = 1088;
const MLKEM_PUBLIC = 1184;
const X25519_PUBLIC = 32;
const TAG = 16;
/** "HPKE", KEM 0x647a, KDF 1, AEAD 3. */
const SUITE = Buffer.from("48504b45647a00010003", "hex");
const XWING_LABEL = Buffer.from("\\.//^\\");
const NONE = Buffer.alloc(0);

const PKCS8_MLKEM_SEED = Buffer.from("3054020100300b060960864801650304040204428040", "hex");
const PKCS8_X25519 = Buffer.from("302e020100300506032b656e04220420", "hex");
const SPKI_X25519 = Buffer.from("302a300506032b656e032100", "hex");

function privateKey(prefix: Buffer, secret: Buffer): KeyObject {
  const der = Buffer.concat([prefix, secret]);
  const key = createPrivateKey({ key: der, format: "der", type: "pkcs8" });
  der.fill(0);
  secret.fill(0);
  return key;
}

function rawPublic(key: KeyObject, length: number): Buffer {
  return createPublicKey(key).export({ format: "der", type: "spki" }).subarray(-length);
}

function hmac(key: Buffer, data: Buffer): Buffer {
  return createHmac("sha256", key).update(data).digest();
}

function labeled(label: string, data: Buffer): Buffer {
  return Buffer.concat([Buffer.from("HPKE-v1"), SUITE, Buffer.from(label), data]);
}

function extract(salt: Buffer, label: string, input: Buffer): Buffer {
  return hmac(salt.length > 0 ? salt : Buffer.alloc(32), labeled(label, input));
}

function expand(key: Buffer, label: string, info: Buffer, length: number): Buffer {
  const size = Buffer.alloc(2);
  size.writeUInt16BE(length);
  const block = hmac(key, Buffer.concat([size, labeled(label, info), Buffer.from([1])]));
  return block.subarray(0, length);
}

/** The key and nonce both sides derive from the shared secret of one message. */
export function schedule(shared: Buffer, info: Buffer): { key: Buffer; nonce: Buffer } {
  const context = Buffer.concat([
    Buffer.from([0]),
    extract(NONE, "psk_id_hash", NONE),
    extract(NONE, "info_hash", info),
  ]);
  const secret = extract(shared, "secret", NONE);
  const result = {
    key: expand(secret, "key", context, 32),
    nonce: expand(secret, "base_nonce", context, 12),
  };
  secret.fill(0);
  return result;
}

/** X-Wing's combiner. */
export function combine(
  fromMlkem: Buffer,
  fromX25519: Buffer,
  ephemeral: Buffer,
  recipient: Buffer,
): Buffer {
  return createHash("sha3-256")
    .update(fromMlkem)
    .update(fromX25519)
    .update(ephemeral)
    .update(recipient)
    .update(XWING_LABEL)
    .digest();
}

export function sealWith(key: Buffer, nonce: Buffer, plain: Buffer): Buffer {
  const cipher = createCipheriv("chacha20-poly1305", key, nonce, { authTagLength: TAG });
  return Buffer.concat([cipher.update(plain), cipher.final(), cipher.getAuthTag()]);
}

/** This process's own key pair: made at start, its private half never leaves OpenSSL's memory. */
export class Recipient {
  /** ML-KEM encapsulation key and X25519 public key, as the keeper expects them. */
  readonly publicHalf: Buffer;
  private readonly mlkem: KeyObject;
  private readonly x25519: KeyObject;
  private readonly ownX25519: Buffer;

  constructor(seed = randomBytes(64), scalar = randomBytes(32)) {
    this.mlkem = privateKey(PKCS8_MLKEM_SEED, seed);
    this.x25519 = privateKey(PKCS8_X25519, scalar);
    this.ownX25519 = Buffer.from(rawPublic(this.x25519, X25519_PUBLIC));
    this.publicHalf = Buffer.concat([rawPublic(this.mlkem, MLKEM_PUBLIC), this.ownX25519]);
  }

  open(sealed: Buffer, info: Buffer): Buffer {
    const ephemeral = sealed.subarray(MLKEM_CIPHERTEXT, MLKEM_CIPHERTEXT + X25519_PUBLIC);
    const body = sealed.subarray(MLKEM_CIPHERTEXT + X25519_PUBLIC);
    if (body.length < TAG) throw new Error("a sealed message is too short");

    const fromMlkem = decapsulate(this.mlkem, sealed.subarray(0, MLKEM_CIPHERTEXT));
    const fromX25519 = diffieHellman({
      privateKey: this.x25519,
      publicKey: createPublicKey({
        key: Buffer.concat([SPKI_X25519, ephemeral]),
        format: "der",
        type: "spki",
      }),
    });
    const shared = combine(fromMlkem, fromX25519, ephemeral, this.ownX25519);
    const { key, nonce } = schedule(shared, info);
    try {
      const decipher = createDecipheriv("chacha20-poly1305", key, nonce, { authTagLength: TAG });
      decipher.setAuthTag(body.subarray(-TAG));
      const plain = decipher.update(body.subarray(0, -TAG));
      decipher.final();
      return plain;
    } finally {
      for (const secret of [fromMlkem, fromX25519, shared, key]) secret.fill(0);
    }
  }
}

/** The context strings the protocol binds messages to. */
export function contextString(...parts: string[]): Buffer {
  return Buffer.from(JSON.stringify(["mail-verdict", ...parts]));
}
