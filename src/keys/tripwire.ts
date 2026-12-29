import { readdirSync, readFileSync } from "node:fs";
import { createLogger } from "../util/logger.js";

const log = createLogger("tripwire");

const LOOK_EVERY_MS = 1_000;

/** The newest process or thread id given out in this container. */
function newestId(): number {
  return Number(readFileSync("/proc/loadavg", "utf8").trim().split(" ").at(-1));
}

function ownThreads(): number[] {
  return readdirSync("/proc/self/task").map(Number);
}

/**
 * Notices processes this one did not start: somebody with a shell in the container. The
 * kernel gives out ids in order, so ids this process's own new threads do not explain went
 * to somebody else, however briefly they lived. It is counted and logged; the sync goes on.
 *
 * Works only where this process is the container's first, which is how the image starts it.
 */
export class Tripwire {
  private timer: ReturnType<typeof setInterval> | null = null;
  private last = 0;
  strangers = 0;

  start(): void {
    if (process.platform !== "linux" || process.pid !== 1) return;
    this.last = newestId();
    this.timer = setInterval(() => this.look(), LOOK_EVERY_MS);
    this.timer.unref();
  }

  stop(): void {
    if (this.timer) clearInterval(this.timer);
  }

  private look(): void {
    const newest = newestId();
    const own = ownThreads().filter((id) => id > this.last && id <= newest).length;
    const strangers = newest - this.last - own;
    this.last = newest;
    if (strangers <= 0) return;
    this.strangers += strangers;
    log.warn(
      { seen: strangers, total: this.strangers },
      "A process this service did not start ran in its container",
    );
  }
}
