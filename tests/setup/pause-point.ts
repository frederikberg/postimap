import { randomInt } from "node:crypto";
import type postgres from "postgres";
import { waitFor } from "./wait-for.js";

export interface PausePoint {
  /** Resolves once the service is standing at the point, its write not yet committed. */
  reached(): Promise<void>;
  /** Let the write through; the point stops nobody after this. */
  release(): Promise<void>;
}

/**
 * Stop the service at one exact write, so that a test can take something away in that moment
 * instead of hoping to hit it. The write waits inside its own transaction until released.
 *
 * `when` is an SQL condition over NEW and OLD; `after` lets that many matching writes pass.
 */
export async function pauseAt(
  sql: postgres.Sql,
  options: { table: string; event: "INSERT" | "UPDATE"; when?: string; after?: number },
): Promise<PausePoint> {
  const key = randomInt(1, 2 ** 31 - 1);
  const name = `pause_${key}`;
  const holder = await sql.reserve();
  await holder`SELECT pg_advisory_lock(${key})`;
  await sql.unsafe(`
    CREATE SEQUENCE ${name}_seen;
    CREATE FUNCTION ${name}() RETURNS trigger LANGUAGE plpgsql AS $$
    BEGIN
      IF nextval('${name}_seen') > ${options.after ?? 0} THEN
        PERFORM pg_advisory_xact_lock(${key});
      END IF;
      RETURN NEW;
    END $$;
    CREATE TRIGGER ${name} BEFORE ${options.event} ON ${options.table}
      FOR EACH ROW WHEN (${options.when ?? "true"}) EXECUTE FUNCTION ${name}();
  `);
  let released = false;
  return {
    reached: async () => {
      await waitFor(
        async () =>
          (
            await sql`SELECT 1 FROM pg_locks
                      WHERE locktype = 'advisory' AND NOT granted AND objid = ${key}`
          ).length > 0,
        { timeout: 20_000, interval: 20 },
      );
    },
    release: async () => {
      if (released) return;
      released = true;
      await holder`SELECT pg_advisory_unlock(${key})`;
      holder.release();
    },
  };
}
