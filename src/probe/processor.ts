import { type Kysely, sql } from "kysely";
import type { Subscriber } from "pg-listen";
import { createPgListener } from "../db/listener.js";
import type { Database } from "../db/schema.js";
import { LockedError } from "../keys/account-seal.js";
import { type KeyService, OutdatedError } from "../keys/keeper-client.js";
import { open, type SealKey, seal, sealKeyFromSecrets } from "../seal/codec.js";
import type { ServerLogin } from "../sync/account-sync.js";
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
}

/** What `request` holds. */
interface ProbeRequest {
  imap?: ServerLogin | null;
  smtp?: ServerLogin | null;
  dav?: { url: string; username: string; password: string } | null;
}

/** A claimed row, opened; the request is gone from the table by then. */
interface ClaimedProbe {
  id: string;
  key: SealKey;
  request: ProbeRequest;
}

interface PendingProbe {
  id: string;
  key_holder_id: string;
  generation: string;
  holder_key: string;
  key_id: Buffer;
  wrap_id: string;
  wrapped: Buffer;
  request: Buffer;
}

/**
 * Runs `sign_in_probes` rows: claims pending ones, tests each requested half against the
 * server it names, writes the result, and deletes every row once it is older than the
 * retention period. A row whose person is locked stays as it is until they unlock or the
 * retention period ends.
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
  /** Rows whose key was not to be had, with the time to ask again. */
  private locked = new Map<string, number>();

  constructor(
    private db: Kysely<Database>,
    private databaseUrl: string,
    private config: SignInProbeConfig,
    private keys: KeyService,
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
   * Open and claim up to `limit` pending rows. The claim removes the request in the same
   * statement that marks the row running, so no login is on a row PostIMAP is working on.
   * Each requested part reads `interrupted` from then on until its result replaces it.
   * A row older than the retention period is left for the sweep: whoever asked has given up.
   */
  private async claim(limit: number): Promise<ClaimedProbe[]> {
    const now = Date.now();
    for (const [id, until] of this.locked) if (until <= now) this.locked.delete(id);

    const pending = await sql<PendingProbe>`
      SELECT p.id, p.key_holder_id, h.generation, h.key_id AS holder_key,
             p.key_id, p.wrap_id, p.wrapped, p.request
      FROM sign_in_probes p JOIN key_holders h ON h.id = p.key_holder_id
      WHERE p.status = 'pending'
        AND p.created_at > now() - make_interval(secs => ${this.config.RETENTION_SECONDS})
        AND p.id::text <> ALL (${sql.val([...this.locked.keys()])}::text[])
      ORDER BY p.created_at
      LIMIT ${limit}
    `.execute(this.db);

    const claimed: ClaimedProbe[] = [];
    for (const row of pending.rows) {
      let key: SealKey;
      let request: ProbeRequest;
      try {
        key = await this.keyOf(row);
        request = JSON.parse(open(key, row.request, "probe.request").toString("utf8"));
      } catch (err) {
        if (!(err instanceof LockedError || err instanceof OutdatedError)) {
          log.error({ err, probeId: row.id }, "A sign-in probe does not open");
        }
        this.locked.set(row.id, now + this.config.POLL_SECONDS * 1_000);
        this.drainAgain = true;
        continue;
      }
      const asked = (part: unknown) => (part ? "interrupted" : null);
      const mine = await this.db
        .updateTable("sign_in_probes")
        .set({
          status: "running",
          started_at: new Date(),
          request: null,
          imap_result: asked(request.imap),
          smtp_result: asked(request.smtp),
          dav_result: asked(request.dav),
        })
        .where("id", "=", row.id)
        .where("status", "=", "pending")
        .returning("id")
        .executeTakeFirst();
      if (mine) claimed.push({ id: row.id, key, request });
    }
    return claimed;
  }

  private async keyOf(row: PendingProbe): Promise<SealKey> {
    const [secret] = await this.keys.keys(
      {
        holderId: row.key_holder_id,
        generation: Number(row.generation),
        keyId: row.holder_key,
      },
      [{ id: row.wrap_id, wrapped: row.wrapped }],
    );
    const key = sealKeyFromSecrets(row.key_id, secret, secret);
    secret.fill(0);
    return key;
  }

  private async run({ id, key, request }: ClaimedProbe): Promise<void> {
    const timeoutMs = this.config.TIMEOUT_SECONDS * 1_000;
    const { imap, smtp, dav } = request;
    const [imapOutcome, smtpOutcome, davOutcome] = await Promise.all([
      imap &&
        probeImap({
          ...imap,
          tlsRejectUnauthorized: this.config.IMAP_TLS_REJECT_UNAUTHORIZED,
          timeoutMs,
        }),
      smtp &&
        probeSmtp({
          ...smtp,
          tlsRejectUnauthorized: this.config.SMTP_TLS_REJECT_UNAUTHORIZED,
          timeoutMs,
        }),
      dav &&
        probeDav({
          ...dav,
          tlsRejectUnauthorized: this.config.DAV_TLS_REJECT_UNAUTHORIZED,
          timeoutMs,
        }),
    ]);

    const result = (part: unknown, outcome: ProbeOutcome | undefined) =>
      part ? (outcome ? "failed" : "ok") : null;
    const error = (outcome: ProbeOutcome | undefined) =>
      outcome ? seal(key, Buffer.from(outcome.text), "probe.error") : null;
    await this.db
      .updateTable("sign_in_probes")
      .set({
        status: "done",
        finished_at: new Date(),
        imap_result: result(imap, imapOutcome),
        imap_error: error(imapOutcome),
        imap_error_class: imapOutcome?.errorClass ?? null,
        smtp_result: result(smtp, smtpOutcome),
        smtp_error: error(smtpOutcome),
        smtp_error_class: smtpOutcome?.errorClass ?? null,
        dav_result: result(dav, davOutcome),
        dav_error: error(davOutcome),
        dav_error_class: davOutcome?.errorClass ?? null,
      })
      .where("id", "=", id)
      .execute();
    key.valueKey.fill(0);

    log.info(
      {
        probeId: id,
        imap: imapOutcome?.errorClass,
        smtp: smtpOutcome?.errorClass,
        dav: davOutcome?.errorClass,
      },
      "Sign-in probe finished",
    );
  }

  /**
   * A row left running by a previous process: its request is gone, so it cannot be run
   * again. The parts that never finished still read `interrupted`, which needs no key.
   */
  private async finishInterrupted(): Promise<void> {
    await this.db
      .updateTable("sign_in_probes")
      .set({ status: "done", finished_at: new Date() })
      .where("status", "=", "running")
      .execute();
  }

  /** Deletes every row older than the retention period, finished or not. */
  async sweep(): Promise<void> {
    await sql`
      DELETE FROM sign_in_probes
      WHERE created_at < now() - make_interval(secs => ${this.config.RETENTION_SECONDS})
    `.execute(this.db);
  }
}
