import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";
import * as path from "node:path";
import { expect, test } from "vitest";
import { contextString, Recipient } from "../../src/keys/hpke.js";

const vectors = JSON.parse(
  readFileSync(path.resolve(import.meta.dirname, "../fixtures/keeper-protocol.json"), "utf8"),
);

test("a hand-over the keeper recorded opens, and a changed one does not", () => {
  const { keys } = vectors;
  const recipient = new Recipient(
    Buffer.from(keys.recipient.mlkem_seed, "hex"),
    Buffer.from(keys.recipient.x25519_private, "hex"),
  );
  expect(recipient.publicHalf.toString("base64")).toBe(keys.recipient.public);

  const info = contextString("hand-over", createHash("sha256").update(keys.header).digest("hex"));
  const sealed = Buffer.from(keys.sealed, "base64");
  expect(recipient.open(sealed, info).toString("hex")).toBe(keys.keys.join(""));

  sealed[sealed.length - 1] ^= 1;
  expect(() => recipient.open(sealed, info)).toThrow();
});
