import type { Kysely } from "kysely";
import { sql } from "kysely";

/**
 * `UPDATE (imap_user)` on `accounts` for `postimap_app`, and account events for a
 * changed IMAP login or password.
 *
 * A provider can rename the login of a mailbox while the mailbox itself stays the same.
 * With `imap_user` insert-only the only way to follow that was to delete and re-add the
 * account, which destroys the mirror. `imap_host` and `imap_port` stay insert-only: a
 * different server is a different mailbox, and the mirrored UIDs and folder state mean
 * nothing against it.
 *
 * The sync engine learns about a changed login through `postimap_events`: an account
 * update reports `imap_user` and `imap_password` in `changed` (names only, never values)
 * when a consumer wrote them. The engine's own rewrite of a plaintext password to the
 * encrypted format is origin `sync` and is not reported, so it does not restart the
 * account it just prepared.
 */
export async function up(db: Kysely<unknown>): Promise<void> {
  await sql`GRANT UPDATE (imap_user) ON accounts TO postimap_app`.execute(db);

  await replaceAccountEvents(db, true);
}

export async function down(db: Kysely<unknown>): Promise<void> {
  await replaceAccountEvents(db, false);

  await sql`REVOKE UPDATE (imap_user) ON accounts FROM postimap_app`.execute(db);
}

async function replaceAccountEvents(db: Kysely<unknown>, withCredentials: boolean): Promise<void> {
  const credentialChecks = withCredentials
    ? sql`
      IF origin = 'app' THEN
        IF OLD.imap_user IS DISTINCT FROM NEW.imap_user THEN changed := array_append(changed, 'imap_user'); END IF;
        IF OLD.imap_password IS DISTINCT FROM NEW.imap_password THEN changed := array_append(changed, 'imap_password'); END IF;
      END IF;
    `
    : sql``;

  await sql`
    CREATE OR REPLACE FUNCTION notify_account_event() RETURNS trigger AS $$
    DECLARE
      writer text := COALESCE(current_setting('postimap.writer', true), '');
      origin text := CASE WHEN writer = 'sync' THEN 'sync' ELSE 'app' END;
      changed text[] := '{}';
    BEGIN
      IF TG_OP = 'DELETE' THEN
        PERFORM pg_notify('postimap_events', jsonb_build_object(
          'v', 1, 'type', 'account', 'op', 'delete', 'id', OLD.id,
          'account_id', OLD.id, 'origin', origin
        )::text);
        RETURN OLD;
      END IF;

      IF TG_OP = 'INSERT' THEN
        PERFORM pg_notify('postimap_events', jsonb_build_object(
          'v', 1, 'type', 'account', 'op', 'insert', 'id', NEW.id,
          'account_id', NEW.id, 'origin', origin
        )::text);
        RETURN NEW;
      END IF;

      IF OLD.is_active IS DISTINCT FROM NEW.is_active THEN changed := array_append(changed, 'is_active'); END IF;
      IF OLD.state IS DISTINCT FROM NEW.state THEN changed := array_append(changed, 'state'); END IF;
      IF OLD.name IS DISTINCT FROM NEW.name THEN changed := array_append(changed, 'name'); END IF;
      ${credentialChecks}
      IF array_length(changed, 1) IS NULL THEN
        RETURN NEW;
      END IF;

      PERFORM pg_notify('postimap_events', jsonb_build_object(
        'v', 1, 'type', 'account', 'op', 'update', 'id', NEW.id,
        'account_id', NEW.id, 'origin', origin, 'changed', to_jsonb(changed)
      )::text);
      RETURN NEW;
    END;
    $$ LANGUAGE plpgsql
  `.execute(db);

  await sql`DROP TRIGGER accounts_events ON accounts`.execute(db);
  const columns = withCredentials
    ? sql`is_active, state, name, imap_user, imap_password`
    : sql`is_active, state, name`;
  await sql`
    CREATE TRIGGER accounts_events
      AFTER INSERT OR DELETE OR UPDATE OF ${columns}
      ON accounts
      FOR EACH ROW
      EXECUTE FUNCTION notify_account_event()
  `.execute(db);
}
