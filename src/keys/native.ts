import { createLogger } from "../util/logger.js";

const log = createLogger("process");

/**
 * The few system calls Node has no API for, made through its foreign-function interface.
 * `null` where that is missing: everything built on them then falls back and says so.
 */
interface Native {
  prctl(option: number, a: bigint, b: bigint, c: bigint, d: bigint): number;
  setrlimit(resource: number, limit: Buffer): number;
  syscall(number: bigint, a: bigint): bigint;
  ftruncate(fd: number, length: bigint): number;
  mmap(
    address: bigint,
    length: bigint,
    protection: number,
    flags: number,
    fd: number,
    offset: bigint,
  ): bigint;
  getrandom(buffer: bigint, length: bigint, flags: number): bigint;
  close(fd: number): number;
}

interface Ffi {
  dlopen(path: null, signatures: Record<string, object>): { functions: unknown };
  toBuffer(pointer: bigint, length: number, copy: boolean): Buffer;
}

async function load(): Promise<{ native: Native; ffi: Ffi } | null> {
  if (process.platform !== "linux") return null;
  try {
    const ffi = (await import("node:ffi" as string)) as unknown as Ffi;
    const { functions } = ffi.dlopen(null, {
      prctl: { return: "i32", arguments: ["i32", "u64", "u64", "u64", "u64"] },
      setrlimit: { return: "i32", arguments: ["i32", "pointer"] },
      syscall: { return: "i64", arguments: ["i64", "u64"] },
      ftruncate: { return: "i32", arguments: ["i32", "i64"] },
      mmap: { return: "pointer", arguments: ["pointer", "u64", "i32", "i32", "i32", "i64"] },
      getrandom: { return: "i64", arguments: ["pointer", "u64", "i32"] },
      close: { return: "i32", arguments: ["i32"] },
    });
    return { native: functions as Native, ffi };
  } catch {
    return null;
  }
}

const loaded = await load();

const PR_GET_DUMPABLE = 3;
const PR_SET_DUMPABLE = 4;
const RLIMIT_CORE = 4;
/** The same number on x86-64 and arm64. */
const SYS_MEMFD_SECRET = 447n;
const PROT_READ_WRITE = 3;
const MAP_SHARED = 1;

/**
 * No core dump of this process, and no other process of its user may read its memory or
 * attach to it. An administrator of the machine still can.
 */
export function hardenProcess(): boolean {
  const done =
    loaded !== null &&
    loaded.native.setrlimit(RLIMIT_CORE, Buffer.alloc(16)) === 0 &&
    loaded.native.prctl(PR_SET_DUMPABLE, 0n, 0n, 0n, 0n) === 0 &&
    loaded.native.prctl(PR_GET_DUMPABLE, 0n, 0n, 0n, 0n) === 0;
  if (!done) {
    log.warn("This process can be read by others of its user: no way to forbid it was found");
  }
  return done;
}

/**
 * Pages of `memfd_secret`: mapped in this process only, never swapped, absent from core
 * dumps, unreadable through /proc and by the kernel itself. `null` where the kernel or the
 * locked-memory limit does not allow them.
 */
export function mapSecretPages(length: number): Buffer | null {
  if (!loaded) return null;
  const { native, ffi } = loaded;
  const fd = Number(native.syscall(SYS_MEMFD_SECRET, 0n));
  if (fd < 0) return null;
  try {
    if (native.ftruncate(fd, BigInt(length)) !== 0) return null;
    const pointer = native.mmap(0n, BigInt(length), PROT_READ_WRITE, MAP_SHARED, fd, 0n);
    if (BigInt.asIntN(64, pointer) === -1n) return null;
    // A page over the limit kills whoever touches it first. The kernel touching it on our
    // behalf reports the failure instead.
    if (native.getrandom(pointer, BigInt(length), 0) !== BigInt(length)) return null;
    return ffi.toBuffer(pointer, length, false).fill(0);
  } finally {
    native.close(fd);
  }
}
