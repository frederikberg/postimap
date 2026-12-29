import pino from "pino";
import { errorClassOf, type LibraryError } from "./failure.js";

/** Only the frames of a stack: its first lines repeat the message. */
function framesOf(err: Error): string | undefined {
  // The message can span lines of its own that look like frames.
  const frames = err.stack
    ?.replace(err.message, "")
    .split("\n")
    .filter((line) => /^\s+at /.test(line));
  return frames?.length ? frames.join("\n") : undefined;
}

/**
 * An error as it may be logged: what kind it is and where it arose, never its message. A
 * message carries whatever a server, a parser or the database chose to quote: a folder name,
 * an address, a line of mail. The full text goes into the sealed column beside the class.
 */
export function describeError(err: unknown): Record<string, unknown> {
  if (!(err instanceof Error)) return { type: typeof err };
  const e = err as Error &
    LibraryError & { constraint_name?: string; table_name?: string; severity?: string };
  return {
    type: err.name,
    class: errorClassOf(err),
    code: e.code,
    original_code: e.originalCode,
    response_code: e.serverResponseCode ?? e.responseCode,
    constraint: e.constraint_name,
    table: e.table_name,
    stack: framesOf(err),
    cause: err.cause instanceof Error ? describeError(err.cause) : undefined,
  };
}

const rootLogger = pino({
  level: process.env.LOG_LEVEL ?? "info",
  serializers: { err: describeError },
});

/**
 * Sets the running log level. Modules create their child logger at import time, before
 * config has loaded, so the level configured in config.yaml is applied by calling this
 * once at startup rather than by reading it into the pino() constructor above.
 */
export function setLogLevel(level: string): void {
  rootLogger.level = level;
}

/**
 * Log lines name rows by their ids and failures by their class. Nothing a person would
 * recognise belongs in one: no folder or calendar name, no address, no server's own words.
 */
export function createLogger(name: string): pino.Logger {
  return rootLogger.child({ module: name });
}

export { rootLogger as logger };
