import { createLogger } from "../util/logger.js";
import { mapSecretPages } from "./native.js";

const log = createLogger("secret-memory");

const SLOT = 32;
const REGION = 16 * 4096;

const free: Buffer[] = [];
let ordinary = false;

function addRegion(): void {
  const region = mapSecretPages(REGION);
  if (!region && !ordinary) {
    ordinary = true;
    log.warn("No secret memory on this system: keys lie in this process's ordinary memory");
  }
  const memory = region ?? Buffer.allocUnsafeSlow(REGION).fill(0);
  for (let at = 0; at < REGION; at += SLOT) free.push(memory.subarray(at, at + SLOT));
}

/** Moves 32 bytes into secret memory and wipes where they came from. */
export function keepSecret(bytes: Buffer): Buffer {
  if (bytes.length !== SLOT) throw new Error("a kept secret has 32 bytes");
  if (free.length === 0) addRegion();
  const slot = free.pop() as Buffer;
  bytes.copy(slot);
  bytes.fill(0);
  return slot;
}

/** Wipes a kept secret and gives its place back. Using the buffer afterwards is a bug. */
export function forgetSecret(slot: Buffer): void {
  slot.fill(0);
  free.push(slot);
}

/** Whether kept secrets lie in memory only this process can read. */
export function secretMemoryAvailable(): boolean {
  if (free.length === 0) addRegion();
  return !ordinary;
}
