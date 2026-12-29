import { readFileSync } from "node:fs";
import * as path from "node:path";
import { describe, expect, test } from "vitest";
import {
  blindHash,
  DIGEST_LENGTH,
  keywordHashes,
  msgKeyContent,
  NotSealedError,
  open,
  SealBrokenError,
  seal,
  sealKeyFromSecrets,
} from "../../src/seal/codec.js";

const vectors = JSON.parse(
  readFileSync(path.resolve(import.meta.dirname, "../fixtures/seal-vectors.json"), "utf8"),
);
const hex = (value: string) => Buffer.from(value, "hex");
const key = sealKeyFromSecrets(
  hex(vectors.keys.key_id),
  hex(vectors.keys.seal_secret),
  hex(vectors.keys.lookup_secret),
);

describe("seal vectors", () => {
  test("the working keys are derived from the two secrets", () => {
    expect(key.valueKey.toString("hex")).toBe(vectors.keys.value_key);
    expect(key.blindKey.toString("hex")).toBe(vectors.keys.blind_key);
  });

  test.each(vectors.values)("value: $name", (vector: Record<string, string>) => {
    expect(open(key, hex(vector.sealed), vector.domain).toString("hex")).toBe(vector.plaintext);
    if (vector.nonce) {
      const again = seal(key, hex(vector.plaintext), vector.domain, {
        compress: false,
        nonce: hex(vector.nonce),
      });
      expect(again.toString("hex")).toBe(vector.sealed);
    } else {
      expect(vector.stored).toBe("zstd");
      expect(
        open(key, seal(key, hex(vector.plaintext), vector.domain), vector.domain).toString("hex"),
      ).toBe(vector.plaintext);
    }
  });

  test.each(vectors.json_values)(
    "JSON value: $name",
    (vector: { sealed: string; domain: string; json: unknown }) => {
      expect(JSON.parse(open(key, hex(vector.sealed), vector.domain).toString())).toEqual(
        vector.json,
      );
    },
  );

  test.each(vectors.refused)("refused: $name", (vector: Record<string, string>) => {
    const wanted = ["not sealed", "too short"].includes(vector.name)
      ? NotSealedError
      : SealBrokenError;
    expect(() => open(key, hex(vector.sealed), vector.domain)).toThrow(wanted);
  });

  test.each(vectors.hashes)("hash: $name", (vector: Record<string, string>) => {
    expect(blindHash(key, hex(vector.content), vector.domain).toString("hex")).toBe(vector.hash);
  });

  test.each(vectors.digests)("digest: $name", (vector: Record<string, string>) => {
    expect(blindHash(key, hex(vector.content), vector.domain, DIGEST_LENGTH).toString("hex")).toBe(
      vector.digest,
    );
  });

  test.each(vectors.msg_keys)(
    "msg_key: $name",
    (vector: Record<string, string | number | null>) => {
      const content = msgKeyContent({
        messageId: vector.message_id as string | null,
        from: vector.from as string | null,
        subject: vector.subject as string | null,
        receivedAt: vector.received_at ? new Date(vector.received_at as string) : null,
        sizeBytes: vector.size_bytes as number | null,
      });
      expect(content.toString("hex")).toBe(vector.content);
      expect(blindHash(key, content, "message.msg_key").toString("hex")).toBe(vector.msg_key);
    },
  );

  test("keyword hashes are distinct and in byte order", () => {
    const hashes = keywordHashes(key, vectors.keywords.keywords).map((hash) =>
      hash.toString("hex"),
    );
    expect(hashes).toEqual(vectors.keywords.hashes);
  });
});
