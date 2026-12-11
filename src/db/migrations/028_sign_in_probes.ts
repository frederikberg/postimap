import type { Kysely } from "kysely";
import { sql } from "kysely";

/**
 * Sign-in probes: a consumer asks whether a set of IMAP, SMTP and DAV credentials works
 * before it creates an account with them.
 *
 * A table rather than a `postimap_commands` action, for three reasons. A NOTIFY payload is
 * delivered to every session listening on the channel, so a password inside one reaches
 * every listener; a row reaches only PostIMAP, and the consumer cannot read the password
 * back. A NOTIFY carries nothing back either, and a result has to be readable after the
 * fact by whichever process asked. And a row that is never picked up (PostIMAP down) is
 * still there to be found and expired, where a missed NOTIFY is gone without trace.
 *
 * The password columns live only between the INSERT and the claim: the statement that
 * claims a row sets them NULL in the same UPDATE that reads them. Nothing on the row ever
 * holds them again, and retention deletes every row a few minutes after it was inserted,
 * whatever its state.
 *
 * Each half is optional and all-or-nothing: a half whose host is set must carry every
 * other field it needs, which the CHECKs refuse at insert time rather than PostIMAP
 * discovering later.
 */
export async function up(db: Kysely<unknown>): Promise<void> {
  await sql`
    CREATE TABLE sign_in_probes (
      id             UUID PRIMARY KEY DEFAULT gen_random_uuid(),
      status         TEXT NOT NULL DEFAULT 'pending'
                     CHECK (status IN ('pending', 'running', 'done')),

      imap_host      TEXT,
      imap_port      INTEGER CHECK (imap_port BETWEEN 1 AND 65535),
      imap_user      TEXT,
      imap_password  BYTEA,
      imap_result    TEXT,
      imap_error     TEXT,

      smtp_host      TEXT,
      smtp_port      INTEGER CHECK (smtp_port BETWEEN 1 AND 65535),
      smtp_user      TEXT,
      smtp_password  BYTEA,
      smtp_result    TEXT,
      smtp_error     TEXT,

      dav_url        TEXT,
      dav_username   TEXT,
      dav_password   BYTEA,
      dav_result     TEXT,
      dav_error      TEXT,

      created_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
      started_at     TIMESTAMPTZ,
      finished_at    TIMESTAMPTZ,

      CONSTRAINT sign_in_probes_something_to_test
        CHECK (imap_host IS NOT NULL OR smtp_host IS NOT NULL OR dav_url IS NOT NULL),
      -- The password is required only while the row is pending: the claim clears it.
      CONSTRAINT sign_in_probes_imap_complete
        CHECK (imap_host IS NULL OR (imap_port IS NOT NULL AND imap_user IS NOT NULL
               AND (imap_password IS NOT NULL OR status <> 'pending'))),
      CONSTRAINT sign_in_probes_smtp_complete
        CHECK (smtp_host IS NULL OR (smtp_port IS NOT NULL AND smtp_user IS NOT NULL
               AND (smtp_password IS NOT NULL OR status <> 'pending'))),
      CONSTRAINT sign_in_probes_dav_complete
        CHECK (dav_url IS NULL OR (dav_username IS NOT NULL
               AND (dav_password IS NOT NULL OR status <> 'pending')))
    )
  `.execute(db);

  await sql`CREATE INDEX idx_sign_in_probes_pending ON sign_in_probes(created_at)
            WHERE status = 'pending'`.execute(db);

  // One channel, both directions: an insert wakes PostIMAP, the move to 'done' tells the
  // consumer its result is readable. The payload names the row and nothing else.
  await sql`
    CREATE OR REPLACE FUNCTION notify_sign_in_probe() RETURNS trigger AS $$
    BEGIN
      PERFORM pg_notify('postimap_probes', jsonb_build_object(
        'v', 1, 'id', NEW.id, 'status', NEW.status
      )::text);
      RETURN NEW;
    END;
    $$ LANGUAGE plpgsql
  `.execute(db);

  await sql`
    CREATE TRIGGER sign_in_probes_notify
      AFTER INSERT OR UPDATE OF status ON sign_in_probes
      FOR EACH ROW
      WHEN (NEW.status IN ('pending', 'done'))
      EXECUTE FUNCTION notify_sign_in_probe()
  `.execute(db);

  await sql`
    GRANT INSERT (
      id,
      imap_host, imap_port, imap_user, imap_password,
      smtp_host, smtp_port, smtp_user, smtp_password,
      dav_url, dav_username, dav_password
    ) ON sign_in_probes TO postimap_app
  `.execute(db);
  // Every column but the three passwords: what was asked and what came of it.
  await sql`
    GRANT SELECT (
      id, status,
      imap_host, imap_port, imap_user, imap_result, imap_error,
      smtp_host, smtp_port, smtp_user, smtp_result, smtp_error,
      dav_url, dav_username, dav_result, dav_error,
      created_at, started_at, finished_at
    ) ON sign_in_probes TO postimap_app
  `.execute(db);
  await sql`GRANT DELETE ON sign_in_probes TO postimap_app`.execute(db);
}

export async function down(db: Kysely<unknown>): Promise<void> {
  await sql`REVOKE ALL ON sign_in_probes FROM postimap_app`.execute(db);
  await sql`DROP TABLE IF EXISTS sign_in_probes`.execute(db);
  await sql`DROP FUNCTION IF EXISTS notify_sign_in_probe()`.execute(db);
}
