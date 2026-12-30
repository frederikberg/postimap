import { readFileSync } from "node:fs";
import * as path from "node:path";
import {
  getDatabaseBounds,
  getDatabaseSsl,
  getDatabaseUrl,
  loadConfig,
  type PostImapConfig,
} from "./config.js";
import { DavOrchestrator } from "./dav/orchestrator.js";
import { createDatabase } from "./db/connection.js";
import { restartForeignJournal } from "./db/journal-origin.js";
import { migrateUp } from "./db/migrate.js";
import { createHealthServer } from "./health.js";
import { KeeperClient } from "./keys/keeper-client.js";
import { hardenProcess } from "./keys/native.js";
import { ResealJob } from "./keys/reseal.js";
import { secretMemoryAvailable } from "./keys/secret-memory.js";
import { Tripwire } from "./keys/tripwire.js";
import { KeyVault } from "./keys/vault.js";
import { SignInProbeProcessor } from "./probe/processor.js";
import { Orchestrator } from "./sync/orchestrator.js";
import { startupRecovery } from "./sync/startup.js";
import { createLogger, setLogLevel } from "./util/logger.js";
import { installProcessGuards } from "./util/process-guard.js";

/** package.json is the single source of truth for the service version. */
function readServiceVersion(): string {
  const pkgPath = path.join(import.meta.dirname, "..", "package.json");
  const pkg = JSON.parse(readFileSync(pkgPath, "utf-8")) as { version: string };
  return pkg.version;
}

const log = createLogger("main");

/**
 * Backstop for shutdown, not the primary fix -- AccountSync cancellation (see
 * account-sync.ts) is what makes orchestrator.stop() return promptly in the normal case.
 * This only guards the pathological case where a single IMAP command hangs with no
 * response at all (nothing to cancel into), so the process still exits well inside a
 * typical Kubernetes terminationGracePeriodSeconds instead of waiting for SIGKILL.
 */
const SHUTDOWN_TIMEOUT_MS = 25_000;

/** A mistake in the configuration is the operator's own text, so it may be told in full. */
function readConfig(): PostImapConfig {
  try {
    return loadConfig();
  } catch (err) {
    log.fatal(
      { reason: err instanceof Error ? err.message : String(err) },
      "Invalid configuration",
    );
    process.exit(1);
  }
}

async function main(): Promise<void> {
  installProcessGuards();

  // Before anything secret is in memory.
  const hardened = hardenProcess();
  const config = readConfig();

  // config.yaml is the default; LOG_LEVEL stays available as an emergency override, and
  // since it already seeded the logger's initial level at import time, only apply
  // config's level when no override was set.
  if (!process.env.LOG_LEVEL) {
    setLogLevel(config.logging.level);
  }

  log.info(
    { hardened, secretMemory: secretMemoryAvailable() },
    "Keys are held in this process's memory only",
  );
  const tripwire = new Tripwire();
  tripwire.start();

  const databaseUrl = getDatabaseUrl(config);
  const ssl = getDatabaseSsl(config);
  const db = createDatabase(databaseUrl, ssl, getDatabaseBounds(config));

  // Run migrations
  await migrateUp(databaseUrl, ssl);
  await restartForeignJournal(db);

  // Publish the running service version through the contract-version handshake table
  await db
    .updateTable("postimap_info")
    .set({ service_version: readServiceVersion(), updated_at: new Date() })
    .where("singleton", "=", true)
    .execute();

  // Recover any sync_queue entries left in processing state from a previous crash
  await startupRecovery(db);

  const keeper = new KeeperClient({
    host: config.keeper.host,
    port: config.keeper.port,
    gate: config.keeper.gate,
    secretFile: config.keeper.secret_file,
    tokenFile: config.keeper.token_file,
    recipientPort: config.keeper.recipient_port,
    requestTimeoutMs: config.keeper.request_timeout_seconds * 1_000,
    patienceMs: config.keeper.patience_seconds * 1_000,
  });
  await keeper.listen();
  const vault = new KeyVault(db, keeper);
  await vault.start(databaseUrl, config.keeper.poll_seconds * 1_000);
  const resealJob = new ResealJob(db, vault);
  resealJob.start();

  // Create and start orchestrator
  const orchestrator = new Orchestrator(
    db,
    {
      SYNC_INTERVAL_SECONDS: config.sync.interval_seconds,
      IDLE_RESTART_SECONDS: config.sync.idle_restart_seconds,
      OUTBOUND_POLL_SECONDS: config.sync.outbound_poll_seconds,
      BATCH_STALL_SECONDS: config.sync.batch_stall_seconds,
      SENT_COPY_WAIT_SECONDS: config.sync.sent_copy_wait_seconds,
      OUTBOUND_BATCH_SIZE: config.sync.outbound_batch_size,
      MAX_RETRY_ATTEMPTS: config.sync.max_retry_attempts,
      IMAP_TLS_REJECT_UNAUTHORIZED: config.imap.tls_reject_unauthorized,
      SMTP_TLS_REJECT_UNAUTHORIZED: config.smtp.tls_reject_unauthorized,
      IDLE_FOLDERS: config.sync.idle_folders,
      MAX_MESSAGE_BYTES: config.storage.max_message_bytes,
      FULL_TIER_MAX_SKIP_SECONDS: config.sync.full_tier_max_skip_seconds,
      RETENTION: {
        purgeExpungedAfterDays: config.retention.purge_expunged_after_days,
        purgeFoldersAfterDays: config.retention.purge_folders_after_days,
        auditDays: config.retention.audit_days,
        notificationsDays: config.retention.notifications_days,
        journalDays: config.retention.journal_days,
        clearOutboxAfterDays: config.retention.clear_outbox_after_days,
      },
      RETENTION_INTERVAL_HOURS: config.retention.interval_hours,
    },
    databaseUrl,
    vault,
  );

  const davOrchestrator = new DavOrchestrator(
    db,
    {
      POLL_SECONDS: config.dav.poll_seconds,
      FULL_RECONCILE_SECONDS: config.dav.full_reconcile_seconds,
      TLS_REJECT_UNAUTHORIZED: config.dav.tls_reject_unauthorized,
      REQUEST_TIMEOUT_SECONDS: config.dav.request_timeout_seconds,
      MULTIGET_CHUNK: config.dav.multiget_chunk,
      OUTBOUND_POLL_SECONDS: config.sync.outbound_poll_seconds,
      RETENTION: {
        purgeDavObjectsAfterDays: config.retention.purge_dav_objects_after_days,
        purgeDavCollectionsAfterDays: config.retention.purge_dav_collections_after_days,
        auditDays: config.retention.audit_days,
        notificationsDays: config.retention.notifications_days,
      },
      RETENTION_INTERVAL_HOURS: config.retention.interval_hours,
    },
    databaseUrl,
    vault,
  );

  const probeConfig = {
    TIMEOUT_SECONDS: config.probe.timeout_seconds,
    CONCURRENCY: config.probe.concurrency,
    PER_MINUTE: config.probe.per_minute,
    RETENTION_SECONDS: config.probe.retention_seconds,
    POLL_SECONDS: config.sync.outbound_poll_seconds,
    IMAP_TLS_REJECT_UNAUTHORIZED: config.imap.tls_reject_unauthorized,
    SMTP_TLS_REJECT_UNAUTHORIZED: config.smtp.tls_reject_unauthorized,
    DAV_TLS_REJECT_UNAUTHORIZED: config.dav.tls_reject_unauthorized,
  };
  const probeProcessor = new SignInProbeProcessor(db, databaseUrl, probeConfig, keeper);

  // Start health server
  const healthServer = createHealthServer(
    orchestrator,
    db,
    config.health.port,
    davOrchestrator,
    tripwire,
  );

  // Start sync
  await orchestrator.start();
  await davOrchestrator.start();
  await probeProcessor.start();

  log.info("PostIMAP started");

  // Graceful shutdown
  const shutdown = async (signal: string): Promise<void> => {
    log.info({ signal }, "Shutting down");

    const stopped = await Promise.race([
      Promise.all([
        orchestrator.stop(),
        davOrchestrator.stop(),
        probeProcessor.stop(),
        resealJob.stop(),
      ]).then(() => true),
      new Promise<boolean>((resolve) => setTimeout(() => resolve(false), SHUTDOWN_TIMEOUT_MS)),
    ]);
    if (!stopped) {
      log.warn(
        { timeoutMs: SHUTDOWN_TIMEOUT_MS },
        "Orchestrator did not stop within the shutdown timeout, exiting anyway",
      );
    }

    healthServer.close();
    tripwire.stop();
    await vault.stop();
    await keeper.close();
    await db.destroy();
    process.exit(0);
  };

  process.on("SIGTERM", () => {
    shutdown("SIGTERM").catch((err) => {
      log.fatal({ err }, "Shutdown error");
      process.exit(1);
    });
  });

  process.on("SIGINT", () => {
    shutdown("SIGINT").catch((err) => {
      log.fatal({ err }, "Shutdown error");
      process.exit(1);
    });
  });
}

main().catch((err) => {
  const log = createLogger("main");
  log.fatal({ err }, "Fatal startup error");
  process.exit(1);
});
