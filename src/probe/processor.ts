import { type Kysely, sql } from "kysely";
import type { Subscriber } from "pg-listen";
import { decryptPassword } from "../crypto.js";
import { createPgListener } from "../db/listener.js";
import type { Database } from "../db/schema.js";
import { createLogger } from "../util/logger.js";
import { type ProbeOutcome, probeDav, probeImap, probeSmtp } from "./sign-in.js";

const log = createLogger("sign-in-probe");

/** The NOTIFY channel an insert wakes PostIMAP on and a finished probe is announced on. */
const CHANNEL = "postimap_probes";

const RATE_WINDOW_MS = 60_000;

export interface SignInProbeConfig {
  TIMEOUT_SECONDS: number;
  CONCURRENCY: number;
  PER_MINUTE: number;
  RETENTION_SECONDS: number;
  POLL_SECONDS: number;
  IMAP_TLS_REJECT_UNAUTHORIZED: boolean;
  SMTP_TLS_REJECT_UNAUTHORIZED: boolean;
  DAV_TLS_REJECT_UNAUTHORIZED: boolean;
  ENCRYPTION_KEY?: string;
}

/** A claimed row: the passwords are the ones read by the claim, already gone from the table. */
interface ClaimedProbe {
  id: string;
  imap_host: string | null;
  imap_port: number | null;
  imap_user: string | null;
  imap_password: Buffer | null;
  smtp_host: string | null;
  smtp_port: number | null;
  smtp_user: string | null;
  smtp_password: Buffer | null;
  dav_url: string | null;
  dav_username: string | null;
  dav_password: Buffer | null;
}

/**
 * Runs `sign_in_probes` rows: claims pending ones, tests each requested half against the
 * server it names, writes the result, and deletes every row once it is older than the
 * retention period.
 *
 * Bounded three ways because a consumer chooses the hosts: each half has a hard deadline,
 * at most CONCURRENCY probes run at once, and at most PER_MINUTE start in any sliding
 * minute. Rows beyond either limit stay pending until there is room, or until retention
 * removes them unrun.
 *
 * Woken by the insert's NOTIFY, with a poll as the fallback for a notification missed
 * while the listener was reconnecting; the same timer runs the retention sweep.
 */
export class SignInProbeProcessor {
  private subscriber: Subscriber | null = null;
  private timer: ReturnType<typeof setInterval> | null = null;
  private rateTimer: ReturnType<typeof setTimeout> | null = null;
  private stopped = true;
  private draining = false;
  private drainAgain = false;
  private running = 0;
  private starts: number[] = [];
  private inFlight = new Set<Promise<void>>();

  constructor(
    private db: Kysely<Database>,
    private databaseUrl: string,
    private config: SignInProbeConfig,
  ) {}

  async start(): Promise<void> {
    if (!this.stopped) return;
    this.stopped = false;

    await this.finishInterrupted();
    await this.sweep();

    this.subscriber = await createPgListener(this.databaseUrl);
    await this.subscriber.connect();
    this.subscriber.notifications.on(CHANNEL, (payload) => {
      if ((payload as { status?: string } | null)?.status === "pending") this.wake();
    });
    await this.subscriber.listenTo(CHANNEL);

    this.timer = setInterval(() => {
      this.sweep()
        .catch((err) => log.error({ err }, "Sign-in probe retention sweep failed"))
        .finally(() => this.wake());
    }, this.config.POLL_SECONDS * 1_000);

    this.wake();
  }

  async stop(): Promise<void> {
    if (this.stopped) return;
    this.stopped = true;
    if (this.timer) clearInterval(this.timer);
    if (this.rateTimer) clearTimeout(this.rateTimer);
    this.timer = null;
    this.rateTimer = null;
    if (this.subscriber) {
      const sub = this.subscriber;
      this.subscriber = null;
      await sub.unlistenAll().catch(() => {});
      await sub.close().catch(() => {});
    }
    // Every probe is bounded by its deadline, so this wait is too.
    await Promise.allSettled([...this.inFlight]);
  }

  private wake(): void {
    this.drain().catch((err) => log.error({ err }, "Sign-in probe drain failed"));
  }

  /** Claim and start pending probes until the queue, the concurrency or the rate runs out. */
  async drain(): Promise<void> {
    if (this.draining) {
      this.drainAgain = true;
      return;
    }
    this.draining = true;
    try {
      do {
        this.drainAgain = false;
        while (!this.stopped) {
          const free = this.config.CONCURRENCY - this.running;
          const allowance = this.rateAllowance();
          if (free <= 0 || allowance <= 0) break;
          const claimed = await this.claim(Math.min(free, allowance));
          if (claimed.length === 0) break;
          for (const probe of claimed) this.launch(probe);
        }
      } while (this.drainAgain && !this.stopped);
    } finally {
      this.draining = false;
    }
  }

  /** Starts left in the sliding minute; arms a wake for when the oldest start leaves it. */
  private rateAllowance(): number {
    const now = Date.now();
    this.starts = this.starts.filter((t) => now - t < RATE_WINDOW_MS);
    const allowance = this.config.PER_MINUTE - this.starts.length;
    if (allowance <= 0 && !this.rateTimer && !this.stopped) {
      this.rateTimer = setTimeout(
        () => {
          this.rateTimer = null;
          this.wake();
        },
        RATE_WINDOW_MS - (now - this.starts[0]),
      );
    }
    return allowance;
  }

  private launch(probe: ClaimedProbe): void {
    this.starts.push(Date.now());
    this.running++;
    const run = this.run(probe)
      .catch((err) => log.error({ err, probeId: probe.id }, "Sign-in probe failed to finish"))
      .finally(() => {
        this.running--;
        this.inFlight.delete(run);
        if (!this.stopped) this.wake();
      });
    this.inFlight.add(run);
  }

  /**
   * Marks up to `limit` pending rows running and clears their passwords in the same
   * statement that reads them, so a password is never on a row PostIMAP is working on.
   * A row older than the retention period is left for the sweep: whoever asked has given up.
   */
  private async claim(limit: number): Promise<ClaimedProbe[]> {
    const result = await sql<ClaimedProbe>`
      WITH claimed AS (
        SELECT id, imap_password, smtp_password, dav_password
        FROM sign_in_probes
        WHERE status = 'pending'
          AND created_at > now() - make_interval(secs => ${this.config.RETENTION_SECONDS})
        ORDER BY created_at
        LIMIT ${limit}
        FOR UPDATE SKIP LOCKED
      )
      UPDATE sign_in_probes p
      SET status = 'running', started_at = now(),
          imap_password = NULL, smtp_password = NULL, dav_password = NULL
      FROM claimed
      WHERE p.id = claimed.id
      RETURNING p.id,
        p.imap_host, p.imap_port, p.imap_user, claimed.imap_password,
        p.smtp_host, p.smtp_port, p.smtp_user, claimed.smtp_password,
        p.dav_url, p.dav_username, claimed.dav_password
    `.execute(this.db);
    return result.rows;
  }

  private async run(probe: ClaimedProbe): Promise<void> {
    const timeoutMs = this.config.TIMEOUT_SECONDS * 1_000;
    const [imap, smtp, dav] = await Promise.all([
      probe.imap_host && probe.imap_port && probe.imap_user
        ? this.half(probe.imap_password, (password) =>
            probeImap({
              host: probe.imap_host as string,
              port: probe.imap_port as number,
              user: probe.imap_user as string,
              password,
              tlsRejectUnauthorized: this.config.IMAP_TLS_REJECT_UNAUTHORIZED,
              timeoutMs,
            }),
          )
        : null,
      probe.smtp_host && probe.smtp_port && probe.smtp_user
        ? this.half(probe.smtp_password, (password) =>
            probeSmtp({
              host: probe.smtp_host as string,
              port: probe.smtp_port as number,
              user: probe.smtp_user as string,
              password,
              tlsRejectUnauthorized: this.config.SMTP_TLS_REJECT_UNAUTHORIZED,
              timeoutMs,
            }),
          )
        : null,
      probe.dav_url && probe.dav_username
        ? this.half(probe.dav_password, (password) =>
            probeDav({
              url: probe.dav_url as string,
              username: probe.dav_username as string,
              password,
              tlsRejectUnauthorized: this.config.DAV_TLS_REJECT_UNAUTHORIZED,
              timeoutMs,
            }),
          )
        : null,
    ]);

    await this.db
      .updateTable("sign_in_probes")
      .set({
        status: "done",
        finished_at: new Date(),
        imap_result: imap?.result ?? null,
        imap_error: imap?.error ?? null,
        smtp_result: smtp?.result ?? null,
        smtp_error: smtp?.error ?? null,
        dav_result: dav?.result ?? null,
        dav_error: dav?.error ?? null,
      })
      .where("id", "=", probe.id)
      .execute();

    log.info(
      { probeId: probe.id, imap: imap?.result, smtp: smtp?.result, dav: dav?.result },
      "Sign-in probe finished",
    );
  }

  /** Decrypts the claimed password and runs one half; a failure of either is that half's result. */
  private async half(
    stored: Buffer | null,
    probe: (password: string) => Promise<ProbeOutcome>,
  ): Promise<ProbeOutcome> {
    let password: string;
    try {
      password = decryptPassword(stored ?? Buffer.alloc(0), this.config.ENCRYPTION_KEY);
    } catch (err) {
      // decryptPassword's messages name the format problem, never the bytes.
      return { result: "failed", error: err instanceof Error ? err.message : String(err) };
    }
    try {
      return await probe(password);
    } catch (err) {
      return { result: "failed", error: err instanceof Error ? err.message : String(err) };
    }
  }

  /**
   * A row left running by a previous process: its passwords are already gone, so it cannot
   * be retried, and every half it never finished says why.
   */
  private async finishInterrupted(): Promise<void> {
    const interrupted = "Interrupted by a restart of the service; run the probe again";
    await sql`
      UPDATE sign_in_probes
      SET status = 'done', finished_at = now(),
          imap_result = CASE WHEN imap_host IS NOT NULL AND imap_result IS NULL
                             THEN 'failed' ELSE imap_result END,
          imap_error  = CASE WHEN imap_host IS NOT NULL AND imap_result IS NULL
                             THEN ${interrupted} ELSE imap_error END,
          smtp_result = CASE WHEN smtp_host IS NOT NULL AND smtp_result IS NULL
                             THEN 'failed' ELSE smtp_result END,
          smtp_error  = CASE WHEN smtp_host IS NOT NULL AND smtp_result IS NULL
                             THEN ${interrupted} ELSE smtp_error END,
          dav_result  = CASE WHEN dav_url IS NOT NULL AND dav_result IS NULL
                             THEN 'failed' ELSE dav_result END,
          dav_error   = CASE WHEN dav_url IS NOT NULL AND dav_result IS NULL
                             THEN ${interrupted} ELSE dav_error END
      WHERE status = 'running'
    `.execute(this.db);
  }

  /** Deletes every row older than the retention period, finished or not. */
  async sweep(): Promise<void> {
    await sql`
      DELETE FROM sign_in_probes
      WHERE created_at < now() - make_interval(secs => ${this.config.RETENTION_SECONDS})
    `.execute(this.db);
  }
}
