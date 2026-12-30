import type { Kysely } from "kysely";
import { sql } from "kysely";

/**
 * The whole schema: tables, the journal, triggers and the consumer role's grants.
 *
 * `docs/consumer-contract.md` describes every table for a consumer, and
 * `docs/classification.json` says for every column whether the database can read it.
 * A column of the domain `sealed` holds a value encrypted by a service before it was
 * written; `blind_hash` and `digest` hold keyed hashes of such a value.
 *
 * The statements are raw strings, so a backslash below is a backslash in SQL.
 */

const CONTRACT_VERSION = 2;

const TYPES = [
  // What the application encrypted: magic, version, key id, nonce, at least a tag.
  String.raw`
    CREATE DOMAIN sealed AS bytea
      CHECK (VALUE IS NULL OR (octet_length(VALUE) >= 40 AND substring(VALUE FROM 1 FOR 2) = '\xa55e'))`,
  `CREATE DOMAIN blind_hash AS bytea CHECK (VALUE IS NULL OR octet_length(VALUE) = 16)`,
  `CREATE DOMAIN digest AS bytea CHECK (VALUE IS NULL OR octet_length(VALUE) = 32)`,
  // What kind of failure a sealed error text describes, for somebody who cannot read it.
  `
    CREATE DOMAIN error_class AS text
      CHECK (VALUE IN ('sign_in_refused', 'host_unreachable', 'tls_failed', 'timeout',
                       'server_refused', 'not_found', 'conflict', 'too_large', 'unconfirmed',
                       'internal'))`,
];

const TABLES = [
  `
    CREATE TABLE postimap_info (
      singleton         BOOLEAN PRIMARY KEY DEFAULT true CHECK (singleton),
      contract_version  INTEGER NOT NULL,
      service_version   TEXT NOT NULL DEFAULT 'unknown',
      updated_at        TIMESTAMPTZ NOT NULL DEFAULT now()
    )`,
  `INSERT INTO postimap_info (contract_version) VALUES (${CONTRACT_VERSION})`,

  // --- keys ---------------------------------------------------------------------------

  `
    CREATE TABLE key_holders (
      id          UUID PRIMARY KEY,
      generation  BIGINT NOT NULL CHECK (generation > 0),
      key_id      TEXT NOT NULL,
      updated_at  TIMESTAMPTZ NOT NULL DEFAULT now()
    )`,

  // --- mail ---------------------------------------------------------------------------

  `
    CREATE TABLE accounts (
      id                 UUID PRIMARY KEY DEFAULT gen_random_uuid(),
      key_holder_id      UUID NOT NULL REFERENCES key_holders(id),
      name               sealed NOT NULL,
      connection         sealed NOT NULL,
      is_active          BOOLEAN NOT NULL DEFAULT true,
      state              TEXT NOT NULL DEFAULT 'created'
                         CHECK (state IN ('created', 'syncing', 'active', 'error', 'locked', 'disabled')),
      state_error        sealed,
      state_error_class  error_class,
      capabilities       sealed,
      created_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
      updated_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
      CHECK ((state_error IS NULL) = (state_error_class IS NULL))
    )`,
  `CREATE INDEX idx_accounts_key_holder ON accounts(key_holder_id)`,

  `
    CREATE TABLE folders (
      id                 UUID PRIMARY KEY DEFAULT gen_random_uuid(),
      account_id         UUID NOT NULL REFERENCES accounts(id) ON DELETE CASCADE,
      imap_name          sealed NOT NULL,
      imap_name_hash     blind_hash NOT NULL,
      display_name       sealed,
      separator          CHAR(1),
      mailbox_id         TEXT,
      special_use        TEXT CHECK (special_use IN
                           ('inbox', 'sent', 'drafts', 'trash', 'junk', 'archive', 'all', 'flagged')),
      uidvalidity        BIGINT,
      uidnext            BIGINT,
      highestmodseq      BIGINT,
      total_count        INTEGER NOT NULL DEFAULT 0,
      unread_count       INTEGER NOT NULL DEFAULT 0,
      subscribed         BOOLEAN NOT NULL DEFAULT true,
      idle_requested     BOOLEAN NOT NULL DEFAULT false,
      idle_status        TEXT CHECK (idle_status IN ('off', 'watching', 'unsupported', 'failed')),
      initial_sync_done  BOOLEAN NOT NULL DEFAULT false,
      backfill_total     INTEGER,
      last_synced_at     TIMESTAMPTZ,
      sync_error         sealed,
      sync_error_class   error_class,
      deleted_at         TIMESTAMPTZ,
      created_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
      updated_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
      CHECK ((sync_error IS NULL) = (sync_error_class IS NULL))
    )`,
  `CREATE UNIQUE INDEX folders_account_id_imap_name_unique
     ON folders(account_id, imap_name_hash) WHERE deleted_at IS NULL`,
  `CREATE INDEX idx_folders_account ON folders(account_id)`,
  `CREATE INDEX idx_folders_mailbox_id ON folders(account_id, mailbox_id) WHERE mailbox_id IS NOT NULL`,

  `
    CREATE TABLE messages (
      id                 UUID PRIMARY KEY DEFAULT gen_random_uuid(),
      account_id         UUID NOT NULL REFERENCES accounts(id) ON DELETE CASCADE,
      folder_id          UUID NOT NULL REFERENCES folders(id) ON DELETE CASCADE,
      imap_uid           BIGINT,
      thread_id          UUID NOT NULL DEFAULT gen_random_uuid(),
      msg_key            blind_hash NOT NULL,
      message_id         sealed,
      message_id_hash    blind_hash,
      in_reply_to        sealed,
      "references"       sealed,
      envelope           sealed NOT NULL,
      body_text          sealed,
      body_html          sealed,
      raw_headers        sealed,
      raw_source         sealed,
      raw_source_digest  digest,
      received_at        TIMESTAMPTZ,
      arrived_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
      size_bytes         INTEGER,
      modseq             BIGINT,
      is_truncated       BOOLEAN NOT NULL DEFAULT false,
      is_seen            BOOLEAN NOT NULL DEFAULT false,
      is_flagged         BOOLEAN NOT NULL DEFAULT false,
      is_answered        BOOLEAN NOT NULL DEFAULT false,
      is_draft           BOOLEAN NOT NULL DEFAULT false,
      is_deleted         BOOLEAN NOT NULL DEFAULT false,
      keywords           sealed,
      keywords_hashes    BYTEA[] NOT NULL DEFAULT '{}',
      expunged_at        TIMESTAMPTZ,
      removed_at         TIMESTAMPTZ,
      created_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
      updated_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
      CONSTRAINT messages_folder_id_imap_uid_unique UNIQUE (folder_id, imap_uid),
      CHECK ((message_id IS NULL) = (message_id_hash IS NULL)),
      CHECK ((raw_source IS NULL) = (raw_source_digest IS NULL)),
      CHECK ((keywords IS NULL) = (cardinality(keywords_hashes) = 0))
    )`,
  `CREATE INDEX idx_msg_account ON messages(account_id)`,
  `CREATE INDEX idx_msg_folder_received_live ON messages(folder_id, received_at DESC) WHERE expunged_at IS NULL`,
  `CREATE INDEX idx_msg_folder_uid_live ON messages(folder_id, imap_uid) WHERE expunged_at IS NULL`,
  `CREATE INDEX idx_msg_key ON messages(account_id, msg_key)`,
  `CREATE INDEX idx_msg_message_id ON messages(account_id, message_id_hash) WHERE message_id_hash IS NOT NULL`,
  `CREATE INDEX idx_msg_thread ON messages(account_id, thread_id)`,

  // The messages a renumbered folder held, by fingerprint, until it is mirrored again: what
  // tells mail copied once more from mail that arrived in the meantime.
  `
    CREATE TABLE folder_replays (
      folder_id  UUID NOT NULL REFERENCES folders(id) ON DELETE CASCADE,
      msg_key    blind_hash NOT NULL,
      PRIMARY KEY (folder_id, msg_key)
    )`,

  `
    CREATE TABLE attachments (
      id            UUID PRIMARY KEY DEFAULT gen_random_uuid(),
      message_id    UUID NOT NULL REFERENCES messages(id) ON DELETE CASCADE,
      filename      sealed,
      content_type  TEXT CHECK (
        content_type ~ '^[a-z0-9][a-z0-9!#$&^_.+-]*/[a-z0-9][a-z0-9!#$&^_.+-]*$'
      ),
      content_id    sealed,
      is_inline     BOOLEAN NOT NULL DEFAULT false,
      size_bytes    INTEGER,
      data          sealed,
      data_digest   digest,
      CHECK ((data IS NULL) = (data_digest IS NULL))
    )`,
  `CREATE INDEX idx_att_message ON attachments(message_id)`,

  `
    CREATE TABLE sync_state (
      account_id        UUID PRIMARY KEY REFERENCES accounts(id) ON DELETE CASCADE,
      last_full_sync    TIMESTAMPTZ,
      last_incr_sync    TIMESTAMPTZ,
      sync_tier         TEXT CHECK (sync_tier IN ('qresync', 'condstore', 'full')),
      folders_synced    INTEGER NOT NULL DEFAULT 0,
      folders_total     INTEGER NOT NULL DEFAULT 0,
      messages_synced   BIGINT NOT NULL DEFAULT 0,
      error_count       INTEGER NOT NULL DEFAULT 0,
      last_error        sealed,
      last_error_class  error_class,
      updated_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
      CHECK ((last_error IS NULL) = (last_error_class IS NULL))
    )`,

  `
    CREATE TABLE sync_queue (
      id             BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
      account_id     UUID NOT NULL REFERENCES accounts(id) ON DELETE CASCADE,
      message_id     UUID REFERENCES messages(id) ON DELETE SET NULL,
      folder_id      UUID REFERENCES folders(id) ON DELETE SET NULL,
      action         TEXT NOT NULL CHECK (action IN
                       ('flag_add', 'flag_remove', 'move', 'delete', 'folder_create', 'folder_delete')),
      payload        JSONB NOT NULL DEFAULT '{}',
      status         TEXT NOT NULL DEFAULT 'pending'
                     CHECK (status IN ('pending', 'processing', 'completed', 'failed', 'dead')),
      attempts       INTEGER NOT NULL DEFAULT 0,
      max_attempts   INTEGER NOT NULL DEFAULT 5,
      error          sealed,
      error_class    error_class,
      created_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
      processed_at   TIMESTAMPTZ,
      next_retry_at  TIMESTAMPTZ DEFAULT now(),
      CHECK ((error IS NULL) = (error_class IS NULL))
    )`,
  `CREATE INDEX idx_sq_message_status ON sync_queue(message_id, status)`,
  `CREATE INDEX idx_sq_pending ON sync_queue(account_id, status, next_retry_at)
     WHERE status IN ('pending', 'failed')`,

  `
    CREATE TABLE sync_audit (
      id          BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
      account_id  UUID NOT NULL REFERENCES accounts(id) ON DELETE CASCADE,
      direction   TEXT NOT NULL CHECK (direction IN ('inbound', 'outbound', 'conflict')),
      action      TEXT NOT NULL,
      message_id  UUID,
      folder_id   UUID,
      detail      sealed,
      created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
    )`,
  `CREATE INDEX idx_audit_account ON sync_audit(account_id, created_at DESC)`,

  `
    CREATE TABLE outbox (
      id                   UUID PRIMARY KEY DEFAULT gen_random_uuid(),
      account_id           UUID NOT NULL REFERENCES accounts(id) ON DELETE CASCADE,
      kind                 TEXT NOT NULL CHECK (kind IN ('send', 'draft', 'append')),
      draft                sealed,
      raw_source           sealed,
      target_folder_id     UUID REFERENCES folders(id) ON DELETE SET NULL,
      internal_date        TIMESTAMPTZ,
      replaces_message_id  UUID REFERENCES messages(id) ON DELETE SET NULL,
      status               TEXT NOT NULL DEFAULT 'pending'
                           CHECK (status IN ('pending', 'processing', 'sent', 'failed', 'dead')),
      error                sealed,
      error_class          error_class,
      attempts             INTEGER NOT NULL DEFAULT 0,
      max_attempts         INTEGER NOT NULL DEFAULT 5,
      next_retry_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
      sent_message_id      sealed,
      sent_msg_key         blind_hash,
      sent_at              TIMESTAMPTZ,
      cleared_at           TIMESTAMPTZ,
      created_at           TIMESTAMPTZ NOT NULL DEFAULT now(),
      updated_at           TIMESTAMPTZ NOT NULL DEFAULT now(),
      CHECK ((error IS NULL) = (error_class IS NULL)),
      CHECK ((sent_message_id IS NULL) = (sent_msg_key IS NULL)),
      CONSTRAINT outbox_content_for_kind
        CHECK (CASE WHEN cleared_at IS NOT NULL
                      THEN draft IS NULL AND raw_source IS NULL AND status IN ('sent', 'dead')
                    WHEN kind = 'append' THEN raw_source IS NOT NULL
                    ELSE draft IS NOT NULL END)
    )`,
  `CREATE INDEX idx_outbox_to_clear ON outbox(updated_at)
     WHERE cleared_at IS NULL AND status IN ('sent', 'dead')`,
  `CREATE INDEX idx_outbox_pending ON outbox(account_id, status, next_retry_at)
     WHERE status IN ('pending', 'failed')`,

  `
    CREATE TABLE outbox_attachments (
      id         UUID PRIMARY KEY DEFAULT gen_random_uuid(),
      outbox_id  UUID NOT NULL REFERENCES outbox(id) ON DELETE CASCADE,
      meta       sealed NOT NULL,
      data       sealed NOT NULL
    )`,
  `CREATE INDEX idx_outbox_att_outbox ON outbox_attachments(outbox_id)`,

  `
    CREATE TABLE sync_notifications (
      id               BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
      account_id       UUID NOT NULL REFERENCES accounts(id) ON DELETE CASCADE,
      action           TEXT NOT NULL,
      message_id       UUID REFERENCES messages(id) ON DELETE SET NULL,
      folder_id        UUID REFERENCES folders(id) ON DELETE SET NULL,
      outbox_id        UUID REFERENCES outbox(id) ON DELETE SET NULL,
      error            sealed,
      error_class      error_class,
      detail           sealed,
      acknowledged_at  TIMESTAMPTZ,
      reverted_at      TIMESTAMPTZ,
      created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
      CHECK ((error IS NULL) = (error_class IS NULL))
    )`,
  `CREATE INDEX idx_notifications_unacknowledged ON sync_notifications(account_id, created_at DESC)
     WHERE acknowledged_at IS NULL`,

  // --- calendars and contacts -----------------------------------------------------------

  `
    CREATE TABLE dav_accounts (
      id                 UUID PRIMARY KEY DEFAULT gen_random_uuid(),
      key_holder_id      UUID NOT NULL REFERENCES key_holders(id),
      name               sealed NOT NULL,
      connection         sealed NOT NULL,
      is_active          BOOLEAN NOT NULL DEFAULT true,
      state              TEXT NOT NULL DEFAULT 'created'
                         CHECK (state IN ('created', 'syncing', 'active', 'error', 'locked', 'disabled')),
      state_error        sealed,
      state_error_class  error_class,
      error_count        INTEGER NOT NULL DEFAULT 0,
      discovered         sealed,
      has_calendars      BOOLEAN NOT NULL DEFAULT false,
      has_addressbooks   BOOLEAN NOT NULL DEFAULT false,
      last_polled_at     TIMESTAMPTZ,
      waiting_since      TIMESTAMPTZ,
      created_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
      updated_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
      CHECK ((state_error IS NULL) = (state_error_class IS NULL))
    )`,
  `CREATE INDEX idx_dav_accounts_key_holder ON dav_accounts(key_holder_id)`,

  `
    CREATE TABLE dav_collections (
      id                      UUID PRIMARY KEY DEFAULT gen_random_uuid(),
      account_id              UUID NOT NULL REFERENCES dav_accounts(id) ON DELETE CASCADE,
      kind                    TEXT NOT NULL CHECK (kind IN ('calendar', 'addressbook')),
      href                    sealed,
      href_hash               blind_hash,
      slug                    sealed NOT NULL,
      display_name            sealed,
      color                   TEXT CHECK (color ~ '^#[0-9A-Fa-f]{3,8}$'),
      description             sealed,
      supported_components    TEXT[] CHECK (
        supported_components <@
          '{VEVENT,VTODO,VJOURNAL,VFREEBUSY,VAVAILABILITY,VPOLL,VALARM,VTIMEZONE}'
      ),
      read_only               BOOLEAN NOT NULL DEFAULT false,
      sync_tier               TEXT CHECK (sync_tier IN ('sync', 'ctag', 'full')),
      sync_token              TEXT,
      ctag                    TEXT,
      initial_sync_done       BOOLEAN NOT NULL DEFAULT false,
      backfill_total          INTEGER,
      total_count             INTEGER NOT NULL DEFAULT 0,
      last_synced_at          TIMESTAMPTZ,
      last_full_reconcile_at  TIMESTAMPTZ,
      sync_error              sealed,
      sync_error_class        error_class,
      deleted_at              TIMESTAMPTZ,
      created_at              TIMESTAMPTZ NOT NULL DEFAULT now(),
      updated_at              TIMESTAMPTZ NOT NULL DEFAULT now(),
      CHECK ((href IS NULL) = (href_hash IS NULL)),
      CHECK ((sync_error IS NULL) = (sync_error_class IS NULL))
    )`,
  `CREATE UNIQUE INDEX dav_collections_account_id_href_unique
     ON dav_collections(account_id, href_hash) WHERE deleted_at IS NULL`,
  `CREATE INDEX idx_dav_collections_account ON dav_collections(account_id)`,

  `
    CREATE TABLE dav_objects (
      id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
      account_id      UUID NOT NULL REFERENCES dav_accounts(id) ON DELETE CASCADE,
      collection_id   UUID NOT NULL REFERENCES dav_collections(id) ON DELETE CASCADE,
      kind            TEXT NOT NULL CHECK (kind IN ('calendar', 'addressbook')),
      href            sealed,
      href_hash       blind_hash,
      etag            TEXT,
      data            sealed NOT NULL,
      data_digest     digest NOT NULL,
      uid_hash        blind_hash,
      envelope        sealed,
      component       TEXT CHECK (component IN ('VEVENT', 'VTODO', 'VJOURNAL', 'VCARD')),
      dtstart         TIMESTAMPTZ,
      dtend           TIMESTAMPTZ,
      all_day         BOOLEAN NOT NULL DEFAULT false,
      is_recurring    BOOLEAN NOT NULL DEFAULT false,
      has_exceptions  BOOLEAN NOT NULL DEFAULT false,
      is_group        BOOLEAN NOT NULL DEFAULT false,
      status          TEXT,
      sequence        INTEGER,
      last_modified   TIMESTAMPTZ,
      size_bytes      INTEGER,
      deleted_at      TIMESTAMPTZ,
      created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
      updated_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
      CHECK ((href IS NULL) = (href_hash IS NULL)),
      CHECK (status IS NULL OR status ~ '^[A-Z-]{1,20}$')
    )`,
  `CREATE UNIQUE INDEX dav_objects_collection_id_href_unique
     ON dav_objects(collection_id, href_hash) WHERE href_hash IS NOT NULL`,
  `CREATE UNIQUE INDEX dav_objects_collection_id_uid_unique
     ON dav_objects(collection_id, uid_hash) WHERE deleted_at IS NULL AND uid_hash IS NOT NULL`,
  `CREATE INDEX idx_dav_objects_account_uid
     ON dav_objects(account_id, uid_hash) WHERE deleted_at IS NULL AND uid_hash IS NOT NULL`,
  `CREATE INDEX idx_dav_objects_collection_dtstart
     ON dav_objects(collection_id, dtstart) WHERE deleted_at IS NULL AND kind = 'calendar'`,

  `
    CREATE TABLE dav_sync_queue (
      id             BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
      account_id     UUID NOT NULL REFERENCES dav_accounts(id) ON DELETE CASCADE,
      collection_id  UUID REFERENCES dav_collections(id) ON DELETE SET NULL,
      object_id      UUID REFERENCES dav_objects(id) ON DELETE SET NULL,
      action         TEXT NOT NULL CHECK (action IN ('put', 'move', 'delete', 'mkcol', 'proppatch', 'rmcol')),
      payload        JSONB NOT NULL DEFAULT '{}',
      status         TEXT NOT NULL DEFAULT 'pending'
                     CHECK (status IN ('pending', 'processing', 'completed', 'failed', 'dead')),
      attempts       INTEGER NOT NULL DEFAULT 0,
      max_attempts   INTEGER NOT NULL DEFAULT 5,
      error          sealed,
      error_class    error_class,
      created_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
      processed_at   TIMESTAMPTZ,
      next_retry_at  TIMESTAMPTZ DEFAULT now(),
      CHECK ((error IS NULL) = (error_class IS NULL))
    )`,
  `CREATE INDEX idx_dsq_object_status ON dav_sync_queue(object_id, status)`,
  `CREATE INDEX idx_dsq_pending ON dav_sync_queue(account_id, status, next_retry_at)
     WHERE status IN ('pending', 'failed')`,

  `
    CREATE TABLE dav_notifications (
      id               BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
      account_id       UUID NOT NULL REFERENCES dav_accounts(id) ON DELETE CASCADE,
      action           TEXT NOT NULL,
      collection_id    UUID REFERENCES dav_collections(id) ON DELETE SET NULL,
      object_id        UUID REFERENCES dav_objects(id) ON DELETE SET NULL,
      error            sealed,
      error_class      error_class,
      detail           sealed,
      acknowledged_at  TIMESTAMPTZ,
      reverted_at      TIMESTAMPTZ,
      created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
      CHECK ((error IS NULL) = (error_class IS NULL))
    )`,
  `CREATE INDEX idx_dav_notifications_unacknowledged ON dav_notifications(account_id, created_at DESC)
     WHERE acknowledged_at IS NULL`,

  // --- keys of accounts, credential tests ------------------------------------------------

  `
    CREATE TABLE account_keys (
      id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
      account_id      UUID REFERENCES accounts(id) ON DELETE CASCADE,
      dav_account_id  UUID REFERENCES dav_accounts(id) ON DELETE CASCADE,
      purpose         TEXT NOT NULL CHECK (purpose IN ('seal', 'lookup')),
      key_id          BYTEA CHECK (octet_length(key_id) = 8),
      wrap_id         TEXT NOT NULL UNIQUE,
      wrapped         BYTEA NOT NULL,
      retired_at      TIMESTAMPTZ,
      resealed_at     TIMESTAMPTZ,
      created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
      CHECK ((account_id IS NULL) <> (dav_account_id IS NULL)),
      CHECK ((purpose = 'seal') = (key_id IS NOT NULL)),
      CHECK (purpose = 'seal' OR retired_at IS NULL),
      CHECK (resealed_at IS NULL OR retired_at IS NOT NULL)
    )`,
  `CREATE UNIQUE INDEX account_keys_current_unique
     ON account_keys(COALESCE(account_id, dav_account_id), purpose) WHERE retired_at IS NULL`,
  `CREATE UNIQUE INDEX account_keys_key_id_unique ON account_keys(key_id) WHERE key_id IS NOT NULL`,

  `
    CREATE TABLE sign_in_probes (
      id                UUID PRIMARY KEY DEFAULT gen_random_uuid(),
      key_holder_id     UUID NOT NULL REFERENCES key_holders(id) ON DELETE CASCADE,
      key_id            BYTEA NOT NULL CHECK (octet_length(key_id) = 8),
      wrap_id           TEXT NOT NULL,
      wrapped           BYTEA NOT NULL,
      request           sealed,
      status            TEXT NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'running', 'done')),
      imap_result       TEXT,
      imap_error        sealed,
      imap_error_class  error_class,
      smtp_result       TEXT,
      smtp_error        sealed,
      smtp_error_class  error_class,
      dav_result        TEXT,
      dav_error         sealed,
      dav_error_class   error_class,
      created_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
      started_at        TIMESTAMPTZ,
      finished_at       TIMESTAMPTZ,
      CONSTRAINT sign_in_probes_request_while_pending CHECK (request IS NOT NULL OR status <> 'pending'),
      CHECK (imap_result IS NULL OR imap_result ~ '^[a-z_]{1,40}$'),
      CHECK (smtp_result IS NULL OR smtp_result ~ '^[a-z_]{1,40}$'),
      CHECK (dav_result IS NULL OR dav_result ~ '^[a-z_]{1,40}$'),
      CHECK ((imap_error IS NULL) = (imap_error_class IS NULL)),
      CHECK ((smtp_error IS NULL) = (smtp_error_class IS NULL)),
      CHECK ((dav_error IS NULL) = (dav_error_class IS NULL))
    )`,
  `CREATE INDEX idx_sign_in_probes_pending ON sign_in_probes(created_at) WHERE status = 'pending'`,

  // --- journal --------------------------------------------------------------------------

  `
    CREATE TABLE journal (
      seq               BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
      xid               BIGINT NOT NULL DEFAULT (pg_current_xact_id()::text::bigint),
      tag               INTEGER NOT NULL DEFAULT (floor(random() * 2147483647)::integer),
      at                TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
      account_id        UUID NOT NULL,
      type              TEXT NOT NULL CHECK (type IN
                          ('account', 'folder', 'message', 'outbox', 'notification',
                           'dav_account', 'dav_collection', 'dav_object', 'dav_notification')),
      op                TEXT NOT NULL CHECK (op IN ('insert', 'update', 'delete', 'sync_complete')),
      row_id            TEXT NOT NULL,
      container_id      UUID,
      old_container_id  UUID,
      msg_key           blind_hash,
      changed           TEXT[],
      origin            TEXT NOT NULL CHECK (origin IN ('sync', 'app')),
      replay            BOOLEAN NOT NULL DEFAULT false
    )`,
  `CREATE INDEX idx_journal_account ON journal(account_id, xid, seq)`,
  `CREATE INDEX idx_journal_at ON journal(at)`,

  `
    CREATE TABLE journal_floors (
      account_id  UUID PRIMARY KEY,
      xid         BIGINT NOT NULL,
      seq         BIGINT NOT NULL
    )`,
];

const JOURNAL_FUNCTIONS = [
  // The next lines of one account, in the only order that never skips one. A line counts
  // once every transaction that could still commit a line before it has ended.
  `
    CREATE FUNCTION journal_after(of_account uuid, after_xid bigint, after_seq bigint, max_lines integer)
    RETURNS SETOF journal LANGUAGE sql STABLE AS $$
      SELECT * FROM journal
      WHERE account_id = of_account
        AND (xid, seq) > (after_xid, after_seq)
        AND xid < pg_snapshot_xmin(pg_current_snapshot())::text::bigint
      ORDER BY xid, seq
      LIMIT max_lines
    $$`,

  // A position after every line that can be read now and before every later one.
  `
    CREATE FUNCTION journal_now(OUT xid bigint, OUT seq bigint) LANGUAGE sql STABLE AS $$
      SELECT pg_snapshot_xmin(pg_current_snapshot())::text::bigint - 1, 9223372036854775807
    $$`,

  // Whether reading on from a stored position misses nothing: 'current', 'gap' (lines
  // after it were purged) or 'stale' (the position is not one of this database).
  `
    CREATE FUNCTION journal_cursor_state(of_account uuid, at_xid bigint, at_seq bigint, at_tag integer)
    RETURNS text LANGUAGE sql STABLE AS $$
      SELECT CASE
        WHEN at_xid >= pg_snapshot_xmin(pg_current_snapshot())::text::bigint THEN 'stale'
        WHEN (f.xid, f.seq) > (at_xid, at_seq) THEN 'gap'
        WHEN at_tag IS NULL OR (f.xid, f.seq) = (at_xid, at_seq) THEN 'current'
        WHEN EXISTS (SELECT 1 FROM journal j WHERE j.seq = at_seq AND j.xid = at_xid AND j.tag = at_tag
                       AND j.account_id = of_account) THEN 'current'
        ELSE 'stale'
      END
      FROM (SELECT of_account AS account_id) a LEFT JOIN journal_floors f USING (account_id)
    $$`,

  // Removes old lines and remembers, per account, the last position removed.
  `
    CREATE FUNCTION journal_purge(older_than timestamptz) RETURNS bigint LANGUAGE plpgsql AS $$
    DECLARE removed bigint;
    BEGIN
      WITH gone AS (
        DELETE FROM journal WHERE at < older_than RETURNING account_id, xid, seq
      ), last AS (
        SELECT DISTINCT ON (account_id) account_id, xid, seq FROM gone ORDER BY account_id, xid DESC, seq DESC
      ), kept AS (
        INSERT INTO journal_floors (account_id, xid, seq) SELECT account_id, xid, seq FROM last
        ON CONFLICT (account_id) DO UPDATE SET xid = EXCLUDED.xid, seq = EXCLUDED.seq
          WHERE (EXCLUDED.xid, EXCLUDED.seq) > (journal_floors.xid, journal_floors.seq)
      )
      SELECT count(*) INTO removed FROM gone;
      RETURN removed;
    END
    $$`,

  // One line and its NOTIFY, written by the triggers below and by nothing else.
  `
    CREATE FUNCTION journal_emit(
      of_account uuid, of_type text, of_op text, of_row text,
      container uuid DEFAULT NULL, old_container uuid DEFAULT NULL,
      changed_columns text[] DEFAULT NULL, key blind_hash DEFAULT NULL, extra jsonb DEFAULT '{}'
    ) RETURNS void LANGUAGE plpgsql SECURITY DEFINER AS $$
    DECLARE line journal;
    BEGIN
      INSERT INTO journal (account_id, type, op, row_id, container_id, old_container_id, msg_key,
                           changed, origin, replay)
      VALUES (of_account, of_type, of_op, of_row, container, old_container, key, changed_columns,
              CASE WHEN COALESCE(current_setting('postimap.writer', true), '') = 'sync' THEN 'sync' ELSE 'app' END,
              COALESCE(current_setting('postimap.replay', true), '') = 'on')
      RETURNING * INTO line;
      PERFORM pg_notify('postimap_events', (jsonb_strip_nulls(jsonb_build_object(
        'v', 2, 'seq', line.seq, 'xid', line.xid, 'type', line.type, 'op', line.op,
        'id', line.row_id, 'account_id', line.account_id, 'container_id', line.container_id,
        'old_container_id', line.old_container_id, 'changed', to_jsonb(line.changed),
        'origin', line.origin, 'replay', NULLIF(line.replay, false)
      )) || extra)::text);
    END
    $$`,
  `REVOKE ALL ON FUNCTION journal_emit(uuid, text, text, text, uuid, uuid, text[], blind_hash, jsonb) FROM PUBLIC`,
  `REVOKE ALL ON FUNCTION journal_purge(timestamptz) FROM PUBLIC`,
];

/** True while the sync service re-seals values under a new key: nothing about the row changed. */
const REKEY = `COALESCE(current_setting('postimap.rekey', true), '') = 'on'`;
const SYNC_WRITER = `COALESCE(current_setting('postimap.writer', true), '') = 'sync'`;
const BACKFILL = `COALESCE(current_setting('postimap.backfill', true), '') = 'on'`;

const TRIGGER_FUNCTIONS = [
  `
    CREATE FUNCTION set_updated_at() RETURNS trigger LANGUAGE plpgsql AS $$
    BEGIN
      IF NOT (${REKEY}) AND NEW IS DISTINCT FROM OLD THEN
        NEW.updated_at := now();
      END IF;
      RETURN NEW;
    END
    $$`,

  `
    CREATE FUNCTION key_holder_guard() RETURNS trigger LANGUAGE plpgsql AS $$
    BEGIN
      IF NEW.generation < OLD.generation THEN
        RAISE EXCEPTION 'the generation of key holder % only grows', OLD.id USING ERRCODE = 'check_violation';
      END IF;
      NEW.updated_at := now();
      RETURN NEW;
    END
    $$`,

  `
    CREATE FUNCTION notify_keys() RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER AS $$
    DECLARE holder uuid;
    BEGIN
      IF TG_TABLE_NAME = 'key_holders' THEN
        holder := COALESCE(NEW.id, OLD.id);
      ELSE
        SELECT COALESCE(a.key_holder_id, d.key_holder_id) INTO holder
        FROM (SELECT COALESCE(NEW.account_id, OLD.account_id) AS account_id,
                     COALESCE(NEW.dav_account_id, OLD.dav_account_id) AS dav_account_id) k
        LEFT JOIN accounts a ON a.id = k.account_id
        LEFT JOIN dav_accounts d ON d.id = k.dav_account_id;
      END IF;
      IF holder IS NOT NULL THEN
        PERFORM pg_notify('postimap_keys', jsonb_build_object('v', 2, 'key_holder_id', holder)::text);
      END IF;
      RETURN NULL;
    END
    $$`,

  // Whether anything in the mirror still names a seal key: every column of the type
  // `sealed`, whichever tables have one, and the queue entries, which carry sealed values in
  // hex. The key id lies in the first bytes of a value, so no value is read in full.
  `
    CREATE FUNCTION seal_key_in_use(of_account uuid, of_key bytea) RETURNS boolean
    LANGUAGE plpgsql STABLE SECURITY DEFINER AS $$
    DECLARE
      item record;
      found_one boolean;
    BEGIN
      FOR item IN
        SELECT a.attrelid::regclass AS name,
               string_agg(format('substring(%I FROM 4 FOR 8) = $2', a.attname), ' OR ') AS named,
               EXISTS (SELECT 1 FROM pg_attribute o
                       WHERE o.attrelid = a.attrelid AND o.attname = 'account_id') AS by_account
        FROM pg_attribute a
        JOIN pg_class c ON c.oid = a.attrelid AND c.relkind = 'r'
        WHERE a.atttypid = 'sealed'::regtype AND NOT a.attisdropped
        GROUP BY a.attrelid
      LOOP
        EXECUTE format('SELECT EXISTS (SELECT 1 FROM %s WHERE (%s)%s)', item.name, item.named,
                       CASE WHEN item.by_account THEN ' AND account_id = $1' ELSE ' AND $1 IS NOT NULL' END)
          INTO found_one USING of_account, of_key;
        IF found_one THEN RETURN true; END IF;
      END LOOP;
      RETURN EXISTS (SELECT 1 FROM sync_queue WHERE account_id = of_account
                       AND position('a55e01' || encode(of_key, 'hex') IN payload::text) > 0)
          OR EXISTS (SELECT 1 FROM dav_sync_queue WHERE account_id = of_account
                       AND position('a55e01' || encode(of_key, 'hex') IN payload::text) > 0);
    END
    $$`,

  // A retired key may go once no value names it. The sync service says it has moved its
  // tables (resealed_at); the check here is what keeps a late write under the old key from
  // becoming unreadable. Whoever deletes the row vouches for their own tables.
  `
    CREATE FUNCTION account_key_guard() RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER AS $$
    BEGIN
      IF EXISTS (SELECT 1 FROM accounts WHERE id = OLD.account_id)
         OR EXISTS (SELECT 1 FROM dav_accounts WHERE id = OLD.dav_account_id) THEN
        IF OLD.retired_at IS NULL OR OLD.resealed_at IS NULL THEN
          RAISE EXCEPTION 'key % is still in use', OLD.wrap_id USING ERRCODE = 'check_violation';
        END IF;
        IF seal_key_in_use(COALESCE(OLD.account_id, OLD.dav_account_id), OLD.key_id) THEN
          RAISE EXCEPTION 'values under key % remain', OLD.wrap_id USING ERRCODE = 'check_violation';
        END IF;
      END IF;
      RETURN OLD;
    END
    $$`,

  // --- mail: outbound work ------------------------------------------------------------

  String.raw`
    CREATE FUNCTION trg_message_flag_change() RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER AS $$
    DECLARE
      flag_name text;
      was boolean;
      now_is boolean;
      hash bytea;
    BEGIN
      IF ${SYNC_WRITER} THEN
        RETURN NEW;
      END IF;

      FOR flag_name, was, now_is IN VALUES
        ('\Seen', OLD.is_seen, NEW.is_seen), ('\Flagged', OLD.is_flagged, NEW.is_flagged),
        ('\Answered', OLD.is_answered, NEW.is_answered), ('\Draft', OLD.is_draft, NEW.is_draft),
        ('\Deleted', OLD.is_deleted, NEW.is_deleted)
      LOOP
        IF was IS DISTINCT FROM now_is THEN
          INSERT INTO sync_queue (account_id, message_id, action, payload)
          VALUES (NEW.account_id, NEW.id, CASE WHEN now_is THEN 'flag_add' ELSE 'flag_remove' END,
                  jsonb_build_object('flag', flag_name));
        END IF;
      END LOOP;

      -- A keyword is named by its hash; the sealed list it is read from travels along,
      -- since the row may hold another list by the time the entry is processed.
      IF OLD.keywords_hashes IS DISTINCT FROM NEW.keywords_hashes THEN
        FOREACH hash IN ARRAY NEW.keywords_hashes LOOP
          IF hash <> ALL (OLD.keywords_hashes) THEN
            INSERT INTO sync_queue (account_id, message_id, action, payload)
            VALUES (NEW.account_id, NEW.id, 'flag_add', jsonb_build_object(
              'keyword_hash', encode(hash, 'hex'), 'keywords', encode(NEW.keywords, 'hex')));
          END IF;
        END LOOP;
        FOREACH hash IN ARRAY OLD.keywords_hashes LOOP
          IF hash <> ALL (NEW.keywords_hashes) THEN
            INSERT INTO sync_queue (account_id, message_id, action, payload)
            VALUES (NEW.account_id, NEW.id, 'flag_remove', jsonb_build_object(
              'keyword_hash', encode(hash, 'hex'), 'keywords', encode(OLD.keywords, 'hex')));
          END IF;
        END LOOP;
      END IF;
      RETURN NEW;
    END
    $$`,

  `
    CREATE FUNCTION trg_message_move() RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER AS $$
    BEGIN
      IF NOT (${SYNC_WRITER}) AND OLD.folder_id IS DISTINCT FROM NEW.folder_id THEN
        INSERT INTO sync_queue (account_id, message_id, action, payload)
        VALUES (NEW.account_id, NEW.id, 'move', jsonb_build_object(
          'from_folder_id', OLD.folder_id, 'to_folder_id', NEW.folder_id,
          'old_imap_uid', OLD.imap_uid::text));
      END IF;
      RETURN NEW;
    END
    $$`,

  `
    CREATE FUNCTION trg_message_expunge() RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER AS $$
    BEGIN
      IF NOT (${SYNC_WRITER}) AND OLD.expunged_at IS NULL AND NEW.expunged_at IS NOT NULL THEN
        INSERT INTO sync_queue (account_id, message_id, action, payload)
        VALUES (NEW.account_id, NEW.id, 'delete',
                jsonb_build_object('imap_uid', NEW.imap_uid::text, 'folder_id', NEW.folder_id));
      END IF;
      RETURN NEW;
    END
    $$`,

  // The folder's name is sealed; the entry carries the stored bytes, since the row can
  // be gone by the time it is processed.
  `
    CREATE FUNCTION trg_folder_create() RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER AS $$
    BEGIN
      IF NOT (${SYNC_WRITER}) THEN
        INSERT INTO sync_queue (account_id, folder_id, action, payload)
        VALUES (NEW.account_id, NEW.id, 'folder_create',
                jsonb_build_object('imap_name', encode(NEW.imap_name, 'hex')));
      END IF;
      RETURN NEW;
    END
    $$`,

  `
    CREATE FUNCTION trg_folder_delete() RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER AS $$
    BEGIN
      IF NOT (${SYNC_WRITER}) AND OLD.deleted_at IS NULL AND NEW.deleted_at IS NOT NULL THEN
        INSERT INTO sync_queue (account_id, folder_id, action, payload)
        VALUES (NEW.account_id, NEW.id, 'folder_delete',
                jsonb_build_object('imap_name', encode(NEW.imap_name, 'hex')));
      END IF;
      RETURN NEW;
    END
    $$`,

  `
    CREATE FUNCTION trg_folder_counts() RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER AS $$
    DECLARE
      old_vis int := 0; old_unread int := 0;
      new_vis int := 0; new_unread int := 0;
    BEGIN
      IF TG_OP IN ('UPDATE', 'DELETE') AND OLD.expunged_at IS NULL THEN
        old_vis := 1; old_unread := CASE WHEN NOT OLD.is_seen THEN 1 ELSE 0 END;
      END IF;
      IF TG_OP IN ('UPDATE', 'INSERT') AND NEW.expunged_at IS NULL THEN
        new_vis := 1; new_unread := CASE WHEN NOT NEW.is_seen THEN 1 ELSE 0 END;
      END IF;

      IF TG_OP = 'UPDATE' AND OLD.folder_id IS DISTINCT FROM NEW.folder_id THEN
        UPDATE folders SET total_count = total_count - old_vis, unread_count = unread_count - old_unread
          WHERE id = OLD.folder_id;
        UPDATE folders SET total_count = total_count + new_vis, unread_count = unread_count + new_unread
          WHERE id = NEW.folder_id;
      ELSIF (new_vis - old_vis) <> 0 OR (new_unread - old_unread) <> 0 THEN
        UPDATE folders SET total_count = total_count + (new_vis - old_vis),
                           unread_count = unread_count + (new_unread - old_unread)
          WHERE id = COALESCE(NEW.folder_id, OLD.folder_id);
      END IF;
      RETURN NULL;
    END
    $$`,

  `
    CREATE FUNCTION notify_sync_queue_insert() RETURNS trigger LANGUAGE plpgsql AS $$
    BEGIN
      PERFORM pg_notify('sync_queue_' || NEW.account_id::text,
                        json_build_object('id', NEW.id, 'action', NEW.action)::text);
      RETURN NEW;
    END
    $$`,

  `
    CREATE FUNCTION notify_outbox_insert() RETURNS trigger LANGUAGE plpgsql AS $$
    BEGIN
      PERFORM pg_notify('outbox_' || NEW.account_id::text, json_build_object('id', NEW.id)::text);
      RETURN NEW;
    END
    $$`,

  `
    CREATE FUNCTION notify_sign_in_probe() RETURNS trigger LANGUAGE plpgsql AS $$
    BEGIN
      PERFORM pg_notify('postimap_probes', jsonb_build_object('v', 2, 'id', NEW.id, 'status', NEW.status)::text);
      RETURN NEW;
    END
    $$`,

  // --- mail: journal ------------------------------------------------------------------

  // Deleting an account removes its lines and leaves one saying so. The rows under it go
  // by cascade without lines of their own (their triggers find the account gone).
  `
    CREATE FUNCTION notify_account_event() RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER AS $$
    DECLARE
      kind text := TG_ARGV[0];
      changed text[] := '{}';
    BEGIN
      IF TG_OP = 'DELETE' THEN
        DELETE FROM journal WHERE account_id = OLD.id;
        DELETE FROM journal_floors WHERE account_id = OLD.id;
        PERFORM journal_emit(OLD.id, kind, 'delete', OLD.id::text);
        RETURN OLD;
      END IF;
      IF TG_OP = 'INSERT' THEN
        PERFORM journal_emit(NEW.id, kind, 'insert', NEW.id::text);
        RETURN NEW;
      END IF;
      IF ${REKEY} THEN
        RETURN NEW;
      END IF;

      IF OLD.is_active IS DISTINCT FROM NEW.is_active THEN changed := array_append(changed, 'is_active'); END IF;
      IF OLD.state IS DISTINCT FROM NEW.state THEN changed := array_append(changed, 'state'); END IF;
      IF OLD.name IS DISTINCT FROM NEW.name THEN changed := array_append(changed, 'name'); END IF;
      IF NOT (${SYNC_WRITER}) AND OLD.connection IS DISTINCT FROM NEW.connection THEN
        changed := array_append(changed, 'connection');
      END IF;
      IF cardinality(changed) > 0 THEN
        PERFORM journal_emit(NEW.id, kind, 'update', NEW.id::text, changed_columns => changed);
      END IF;
      RETURN NEW;
    END
    $$`,

  `
    CREATE FUNCTION notify_folder_event() RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER AS $$
    DECLARE changed text[] := '{}';
    BEGIN
      IF TG_OP = 'DELETE' THEN
        IF EXISTS (SELECT 1 FROM accounts WHERE id = OLD.account_id) THEN
          PERFORM journal_emit(OLD.account_id, 'folder', 'delete', OLD.id::text, OLD.id);
        END IF;
        RETURN OLD;
      END IF;
      IF TG_OP = 'INSERT' THEN
        PERFORM journal_emit(NEW.account_id, 'folder', 'insert', NEW.id::text, NEW.id);
        RETURN NEW;
      END IF;
      IF ${REKEY} THEN
        RETURN NEW;
      END IF;

      IF OLD.initial_sync_done IS DISTINCT FROM NEW.initial_sync_done AND NEW.initial_sync_done THEN
        PERFORM journal_emit(NEW.account_id, 'folder', 'sync_complete', NEW.id::text, NEW.id,
                             extra => jsonb_build_object('backfill', true));
        RETURN NEW;
      END IF;

      IF OLD.imap_name_hash IS DISTINCT FROM NEW.imap_name_hash THEN changed := array_append(changed, 'imap_name'); END IF;
      IF OLD.display_name IS DISTINCT FROM NEW.display_name THEN changed := array_append(changed, 'display_name'); END IF;
      IF OLD.special_use IS DISTINCT FROM NEW.special_use THEN changed := array_append(changed, 'special_use'); END IF;
      IF OLD.deleted_at IS DISTINCT FROM NEW.deleted_at THEN changed := array_append(changed, 'deleted_at'); END IF;
      IF OLD.backfill_total IS DISTINCT FROM NEW.backfill_total THEN changed := array_append(changed, 'backfill_total'); END IF;
      IF cardinality(changed) > 0 THEN
        PERFORM journal_emit(NEW.account_id, 'folder', 'update', NEW.id::text, NEW.id, changed_columns => changed);
      END IF;
      RETURN NEW;
    END
    $$`,

  `
    CREATE FUNCTION notify_message_event() RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER AS $$
    DECLARE changed text[] := '{}';
    BEGIN
      IF TG_OP = 'DELETE' THEN
        IF EXISTS (SELECT 1 FROM accounts WHERE id = OLD.account_id) THEN
          PERFORM journal_emit(OLD.account_id, 'message', 'delete', OLD.id::text, OLD.folder_id, key => OLD.msg_key);
        END IF;
        RETURN OLD;
      END IF;
      IF ${BACKFILL} OR ${REKEY} THEN
        RETURN NEW;
      END IF;
      IF TG_OP = 'INSERT' THEN
        PERFORM journal_emit(NEW.account_id, 'message', 'insert', NEW.id::text, NEW.folder_id, key => NEW.msg_key);
        RETURN NEW;
      END IF;

      IF OLD.is_seen IS DISTINCT FROM NEW.is_seen THEN changed := array_append(changed, 'is_seen'); END IF;
      IF OLD.is_flagged IS DISTINCT FROM NEW.is_flagged THEN changed := array_append(changed, 'is_flagged'); END IF;
      IF OLD.is_answered IS DISTINCT FROM NEW.is_answered THEN changed := array_append(changed, 'is_answered'); END IF;
      IF OLD.is_draft IS DISTINCT FROM NEW.is_draft THEN changed := array_append(changed, 'is_draft'); END IF;
      IF OLD.is_deleted IS DISTINCT FROM NEW.is_deleted THEN changed := array_append(changed, 'is_deleted'); END IF;
      IF OLD.keywords_hashes IS DISTINCT FROM NEW.keywords_hashes THEN changed := array_append(changed, 'keywords'); END IF;
      IF OLD.folder_id IS DISTINCT FROM NEW.folder_id THEN changed := array_append(changed, 'folder_id'); END IF;
      IF OLD.imap_uid IS DISTINCT FROM NEW.imap_uid THEN changed := array_append(changed, 'imap_uid'); END IF;
      IF OLD.expunged_at IS DISTINCT FROM NEW.expunged_at THEN changed := array_append(changed, 'expunged_at'); END IF;
      IF OLD.envelope IS DISTINCT FROM NEW.envelope THEN changed := array_append(changed, 'envelope'); END IF;
      IF OLD.received_at IS DISTINCT FROM NEW.received_at THEN changed := array_append(changed, 'received_at'); END IF;
      IF cardinality(changed) > 0 THEN
        PERFORM journal_emit(
          NEW.account_id, 'message', 'update', NEW.id::text, NEW.folder_id,
          CASE WHEN OLD.folder_id IS DISTINCT FROM NEW.folder_id THEN OLD.folder_id END,
          changed, NEW.msg_key);
      END IF;
      RETURN NEW;
    END
    $$`,

  `
    CREATE FUNCTION notify_outbox_event() RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER AS $$
    BEGIN
      IF TG_OP = 'DELETE' THEN
        IF EXISTS (SELECT 1 FROM accounts WHERE id = OLD.account_id) THEN
          PERFORM journal_emit(OLD.account_id, 'outbox', 'delete', OLD.id::text);
        END IF;
        RETURN OLD;
      END IF;
      IF TG_OP = 'INSERT' THEN
        PERFORM journal_emit(NEW.account_id, 'outbox', 'insert', NEW.id::text);
      ELSIF OLD.status IS DISTINCT FROM NEW.status THEN
        PERFORM journal_emit(NEW.account_id, 'outbox', 'update', NEW.id::text, changed_columns => ARRAY['status']);
      END IF;
      RETURN NEW;
    END
    $$`,

  `
    CREATE FUNCTION notify_notification_event() RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER AS $$
    BEGIN
      PERFORM journal_emit(NEW.account_id, 'notification', 'insert', NEW.id::text, NEW.folder_id,
                           extra => jsonb_strip_nulls(jsonb_build_object(
                             'action', NEW.action, 'message_id', NEW.message_id,
                             'error_class', NEW.error_class)));
      RETURN NEW;
    END
    $$`,

  // --- calendars and contacts ---------------------------------------------------------

  `
    CREATE FUNCTION trg_dav_collection_counts() RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER AS $$
    DECLARE
      old_vis int := 0;
      new_vis int := 0;
    BEGIN
      IF TG_OP IN ('UPDATE', 'DELETE') AND OLD.deleted_at IS NULL THEN
        old_vis := 1;
      END IF;
      IF TG_OP IN ('UPDATE', 'INSERT') AND NEW.deleted_at IS NULL THEN
        new_vis := 1;
      END IF;

      IF TG_OP = 'UPDATE' AND OLD.collection_id IS DISTINCT FROM NEW.collection_id THEN
        UPDATE dav_collections SET total_count = total_count - old_vis WHERE id = OLD.collection_id;
        UPDATE dav_collections SET total_count = total_count + new_vis WHERE id = NEW.collection_id;
      ELSIF (new_vis - old_vis) <> 0 THEN
        UPDATE dav_collections SET total_count = total_count + (new_vis - old_vis)
          WHERE id = COALESCE(NEW.collection_id, OLD.collection_id);
      END IF;
      RETURN NULL;
    END
    $$`,

  // Sealed values a queue entry needs travel as the stored bytes, in hex.
  `
    CREATE FUNCTION trg_dav_collection_create() RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER AS $$
    BEGIN
      IF NOT (${SYNC_WRITER}) THEN
        INSERT INTO dav_sync_queue (account_id, collection_id, action, payload)
        VALUES (NEW.account_id, NEW.id, 'mkcol', jsonb_build_object(
          'kind', NEW.kind, 'slug', encode(NEW.slug, 'hex'), 'display_name', encode(NEW.display_name, 'hex')));
      END IF;
      RETURN NEW;
    END
    $$`,

  `
    CREATE FUNCTION trg_dav_collection_delete() RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER AS $$
    BEGIN
      IF NOT (${SYNC_WRITER}) AND OLD.deleted_at IS NULL AND NEW.deleted_at IS NOT NULL THEN
        INSERT INTO dav_sync_queue (account_id, collection_id, action, payload)
        VALUES (NEW.account_id, NEW.id, 'rmcol', jsonb_build_object('href', encode(NEW.href, 'hex')));
      END IF;
      RETURN NEW;
    END
    $$`,

  `
    CREATE FUNCTION trg_dav_collection_props() RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER AS $$
    BEGIN
      IF NOT (${SYNC_WRITER}) AND NOT (${REKEY}) THEN
        INSERT INTO dav_sync_queue (account_id, collection_id, action, payload)
        VALUES (NEW.account_id, NEW.id, 'proppatch', jsonb_build_object(
          'display_name', encode(NEW.display_name, 'hex'), 'color', NEW.color,
          'description', encode(NEW.description, 'hex')));
      END IF;
      RETURN NEW;
    END
    $$`,

  `
    CREATE FUNCTION trg_dav_object_set_kind() RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER AS $$
    BEGIN
      SELECT kind INTO NEW.kind FROM dav_collections WHERE id = NEW.collection_id;
      RETURN NEW;
    END
    $$`,

  // The same content sealed again is other bytes. A write whose digest equals the stored
  // one keeps the stored bytes, so that it changes nothing and sets nothing off. Except for
  // content the server refused last: a consumer writing it once more is trying again.
  `
    CREATE FUNCTION trg_dav_object_same_data() RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER AS $$
    BEGIN
      IF NOT (${REKEY}) AND NEW.data_digest = OLD.data_digest THEN
        NEW.data := OLD.data;
        IF NOT (${SYNC_WRITER}) AND (
          SELECT status FROM dav_sync_queue WHERE object_id = NEW.id AND action = 'put'
          ORDER BY id DESC LIMIT 1
        ) = 'dead' THEN
          INSERT INTO dav_sync_queue (account_id, collection_id, object_id, action, payload)
          VALUES (NEW.account_id, NEW.collection_id, NEW.id, 'put',
                  jsonb_build_object('href', encode(NEW.href, 'hex'), 'etag', NEW.etag));
        END IF;
      END IF;
      RETURN NEW;
    END
    $$`,

  `
    CREATE FUNCTION trg_dav_object_put() RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER AS $$
    BEGIN
      IF ${SYNC_WRITER} THEN
        RETURN NEW;
      END IF;
      IF TG_OP = 'INSERT' OR OLD.data_digest IS DISTINCT FROM NEW.data_digest THEN
        INSERT INTO dav_sync_queue (account_id, collection_id, object_id, action, payload)
        VALUES (NEW.account_id, NEW.collection_id, NEW.id, 'put',
                jsonb_build_object('href', encode(NEW.href, 'hex'), 'etag', NEW.etag));
      END IF;
      RETURN NEW;
    END
    $$`,

  `
    CREATE FUNCTION trg_dav_object_move() RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER AS $$
    BEGIN
      IF NOT (${SYNC_WRITER}) AND OLD.collection_id IS DISTINCT FROM NEW.collection_id THEN
        INSERT INTO dav_sync_queue (account_id, collection_id, object_id, action, payload)
        VALUES (NEW.account_id, NEW.collection_id, NEW.id, 'move', jsonb_build_object(
          'from_collection_id', OLD.collection_id, 'old_href', encode(OLD.href, 'hex'), 'old_etag', OLD.etag));
        NEW.etag := NULL;
      END IF;
      RETURN NEW;
    END
    $$`,

  `
    CREATE FUNCTION trg_dav_object_delete() RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER AS $$
    BEGIN
      IF NOT (${SYNC_WRITER}) AND OLD.deleted_at IS NULL AND NEW.deleted_at IS NOT NULL THEN
        INSERT INTO dav_sync_queue (account_id, collection_id, object_id, action, payload)
        VALUES (NEW.account_id, NEW.collection_id, NEW.id, 'delete',
                jsonb_build_object('href', encode(NEW.href, 'hex'), 'etag', NEW.etag));
      END IF;
      RETURN NEW;
    END
    $$`,

  `
    CREATE FUNCTION notify_dav_sync_queue_insert() RETURNS trigger LANGUAGE plpgsql AS $$
    BEGIN
      PERFORM pg_notify('dav_sync_queue_' || NEW.account_id::text,
                        json_build_object('id', NEW.id, 'action', NEW.action)::text);
      RETURN NEW;
    END
    $$`,

  `
    CREATE FUNCTION notify_dav_collection_event() RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER AS $$
    DECLARE changed text[] := '{}';
    BEGIN
      IF TG_OP = 'DELETE' THEN
        IF EXISTS (SELECT 1 FROM dav_accounts WHERE id = OLD.account_id) THEN
          PERFORM journal_emit(OLD.account_id, 'dav_collection', 'delete', OLD.id::text, OLD.id);
        END IF;
        RETURN OLD;
      END IF;
      IF TG_OP = 'INSERT' THEN
        PERFORM journal_emit(NEW.account_id, 'dav_collection', 'insert', NEW.id::text, NEW.id);
        RETURN NEW;
      END IF;
      IF ${REKEY} THEN
        RETURN NEW;
      END IF;

      IF OLD.initial_sync_done IS DISTINCT FROM NEW.initial_sync_done AND NEW.initial_sync_done THEN
        PERFORM journal_emit(NEW.account_id, 'dav_collection', 'sync_complete', NEW.id::text, NEW.id,
                             extra => jsonb_build_object('backfill', true));
        RETURN NEW;
      END IF;

      IF OLD.display_name IS DISTINCT FROM NEW.display_name THEN changed := array_append(changed, 'display_name'); END IF;
      IF OLD.color IS DISTINCT FROM NEW.color THEN changed := array_append(changed, 'color'); END IF;
      IF OLD.deleted_at IS DISTINCT FROM NEW.deleted_at THEN changed := array_append(changed, 'deleted_at'); END IF;
      IF OLD.sync_error_class IS DISTINCT FROM NEW.sync_error_class THEN changed := array_append(changed, 'sync_error'); END IF;
      IF OLD.read_only IS DISTINCT FROM NEW.read_only THEN changed := array_append(changed, 'read_only'); END IF;
      IF OLD.backfill_total IS DISTINCT FROM NEW.backfill_total THEN changed := array_append(changed, 'backfill_total'); END IF;
      IF cardinality(changed) > 0 THEN
        PERFORM journal_emit(NEW.account_id, 'dav_collection', 'update', NEW.id::text, NEW.id,
                             changed_columns => changed);
      END IF;
      RETURN NEW;
    END
    $$`,

  `
    CREATE FUNCTION notify_dav_object_event() RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER AS $$
    DECLARE changed text[] := '{}';
    BEGIN
      IF TG_OP = 'DELETE' THEN
        IF EXISTS (SELECT 1 FROM dav_accounts WHERE id = OLD.account_id) THEN
          PERFORM journal_emit(OLD.account_id, 'dav_object', 'delete', OLD.id::text, OLD.collection_id);
        END IF;
        RETURN OLD;
      END IF;
      IF ${BACKFILL} OR ${REKEY} THEN
        RETURN NEW;
      END IF;
      IF TG_OP = 'INSERT' THEN
        PERFORM journal_emit(NEW.account_id, 'dav_object', 'insert', NEW.id::text, NEW.collection_id);
        RETURN NEW;
      END IF;

      IF OLD.data_digest IS DISTINCT FROM NEW.data_digest THEN changed := array_append(changed, 'data'); END IF;
      IF OLD.collection_id IS DISTINCT FROM NEW.collection_id THEN changed := array_append(changed, 'collection_id'); END IF;
      IF OLD.deleted_at IS DISTINCT FROM NEW.deleted_at THEN changed := array_append(changed, 'deleted_at'); END IF;
      IF OLD.etag IS DISTINCT FROM NEW.etag THEN changed := array_append(changed, 'etag'); END IF;
      IF OLD.envelope IS DISTINCT FROM NEW.envelope THEN changed := array_append(changed, 'envelope'); END IF;
      IF OLD.dtstart IS DISTINCT FROM NEW.dtstart THEN changed := array_append(changed, 'dtstart'); END IF;
      IF OLD.dtend IS DISTINCT FROM NEW.dtend THEN changed := array_append(changed, 'dtend'); END IF;
      IF OLD.status IS DISTINCT FROM NEW.status THEN changed := array_append(changed, 'status'); END IF;
      IF cardinality(changed) > 0 THEN
        PERFORM journal_emit(
          NEW.account_id, 'dav_object', 'update', NEW.id::text, NEW.collection_id,
          CASE WHEN OLD.collection_id IS DISTINCT FROM NEW.collection_id THEN OLD.collection_id END,
          changed);
      END IF;
      RETURN NEW;
    END
    $$`,

  `
    CREATE FUNCTION notify_dav_notification_event() RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER AS $$
    BEGIN
      PERFORM journal_emit(NEW.account_id, 'dav_notification', 'insert', NEW.id::text, NEW.collection_id,
                           extra => jsonb_strip_nulls(jsonb_build_object(
                             'action', NEW.action, 'object_id', NEW.object_id,
                             'error_class', NEW.error_class)));
      RETURN NEW;
    END
    $$`,
];

const UPDATED_AT_TABLES = [
  "accounts",
  "folders",
  "messages",
  "outbox",
  "dav_accounts",
  "dav_collections",
  "dav_objects",
];

const TRIGGERS = [
  ...UPDATED_AT_TABLES.flatMap((table) => [
    `CREATE TRIGGER ${table}_set_updated_at BEFORE UPDATE ON ${table}
       FOR EACH ROW EXECUTE FUNCTION set_updated_at()`,
    // Fires after every other BEFORE trigger: an UPDATE that leaves the row as it was
    // writes nothing and sets nothing off.
    `CREATE TRIGGER ${table}_unchanged BEFORE UPDATE ON ${table}
       FOR EACH ROW EXECUTE FUNCTION suppress_redundant_updates_trigger()`,
  ]),
  `CREATE TRIGGER attachments_unchanged BEFORE UPDATE ON attachments
     FOR EACH ROW EXECUTE FUNCTION suppress_redundant_updates_trigger()`,

  `CREATE TRIGGER key_holders_guard BEFORE UPDATE ON key_holders
     FOR EACH ROW EXECUTE FUNCTION key_holder_guard()`,
  `CREATE TRIGGER key_holders_notify AFTER INSERT OR UPDATE OR DELETE ON key_holders
     FOR EACH ROW EXECUTE FUNCTION notify_keys()`,
  `CREATE TRIGGER account_keys_guard BEFORE DELETE ON account_keys
     FOR EACH ROW EXECUTE FUNCTION account_key_guard()`,
  `CREATE TRIGGER account_keys_notify AFTER INSERT OR UPDATE OR DELETE ON account_keys
     FOR EACH ROW EXECUTE FUNCTION notify_keys()`,

  `CREATE TRIGGER accounts_events AFTER INSERT OR DELETE OR UPDATE OF is_active, state, name, connection
     ON accounts FOR EACH ROW EXECUTE FUNCTION notify_account_event('account')`,
  `CREATE TRIGGER folder_create_enqueue AFTER INSERT ON folders
     FOR EACH ROW EXECUTE FUNCTION trg_folder_create()`,
  `CREATE TRIGGER folder_delete_enqueue AFTER UPDATE OF deleted_at ON folders
     FOR EACH ROW EXECUTE FUNCTION trg_folder_delete()`,
  `CREATE TRIGGER folders_events AFTER INSERT OR DELETE OR UPDATE OF
       imap_name_hash, display_name, special_use, deleted_at, initial_sync_done, backfill_total
     ON folders FOR EACH ROW EXECUTE FUNCTION notify_folder_event()`,
  `CREATE TRIGGER message_expunge AFTER UPDATE OF expunged_at ON messages
     FOR EACH ROW EXECUTE FUNCTION trg_message_expunge()`,
  `CREATE TRIGGER message_flag_change AFTER UPDATE OF
       is_seen, is_flagged, is_answered, is_draft, is_deleted, keywords_hashes
     ON messages FOR EACH ROW EXECUTE FUNCTION trg_message_flag_change()`,
  `CREATE TRIGGER message_folder_counts AFTER INSERT OR DELETE OR UPDATE OF folder_id, is_seen, expunged_at
     ON messages FOR EACH ROW EXECUTE FUNCTION trg_folder_counts()`,
  `CREATE TRIGGER message_move AFTER UPDATE OF folder_id ON messages
     FOR EACH ROW EXECUTE FUNCTION trg_message_move()`,
  `CREATE TRIGGER messages_events AFTER INSERT OR DELETE OR UPDATE OF
       is_seen, is_flagged, is_answered, is_draft, is_deleted, keywords_hashes, folder_id, imap_uid,
       expunged_at, envelope, received_at
     ON messages FOR EACH ROW EXECUTE FUNCTION notify_message_event()`,
  `CREATE TRIGGER notifications_events AFTER INSERT ON sync_notifications
     FOR EACH ROW EXECUTE FUNCTION notify_notification_event()`,
  `CREATE TRIGGER outbox_events AFTER INSERT OR DELETE OR UPDATE OF status ON outbox
     FOR EACH ROW EXECUTE FUNCTION notify_outbox_event()`,
  `CREATE TRIGGER trg_outbox_notify AFTER INSERT ON outbox
     FOR EACH ROW EXECUTE FUNCTION notify_outbox_insert()`,
  `CREATE TRIGGER trg_sync_queue_notify AFTER INSERT ON sync_queue
     FOR EACH ROW EXECUTE FUNCTION notify_sync_queue_insert()`,
  `CREATE TRIGGER sign_in_probes_notify AFTER INSERT OR UPDATE OF status ON sign_in_probes
     FOR EACH ROW WHEN (NEW.status IN ('pending', 'done')) EXECUTE FUNCTION notify_sign_in_probe()`,

  `CREATE TRIGGER dav_accounts_events AFTER INSERT OR DELETE OR UPDATE OF is_active, state, name, connection
     ON dav_accounts FOR EACH ROW EXECUTE FUNCTION notify_account_event('dav_account')`,
  `CREATE TRIGGER dav_collection_create AFTER INSERT ON dav_collections
     FOR EACH ROW EXECUTE FUNCTION trg_dav_collection_create()`,
  `CREATE TRIGGER dav_collection_delete AFTER UPDATE OF deleted_at ON dav_collections
     FOR EACH ROW EXECUTE FUNCTION trg_dav_collection_delete()`,
  `CREATE TRIGGER dav_collection_props AFTER UPDATE OF display_name, color, description ON dav_collections
     FOR EACH ROW EXECUTE FUNCTION trg_dav_collection_props()`,
  `CREATE TRIGGER dav_collections_events AFTER INSERT OR DELETE OR UPDATE OF
       display_name, color, deleted_at, initial_sync_done, sync_error_class, read_only, backfill_total
     ON dav_collections FOR EACH ROW EXECUTE FUNCTION notify_dav_collection_event()`,
  `CREATE TRIGGER dav_notifications_events AFTER INSERT ON dav_notifications
     FOR EACH ROW EXECUTE FUNCTION notify_dav_notification_event()`,
  `CREATE TRIGGER dav_object_counts AFTER INSERT OR DELETE OR UPDATE OF collection_id, deleted_at
     ON dav_objects FOR EACH ROW EXECUTE FUNCTION trg_dav_collection_counts()`,
  `CREATE TRIGGER dav_object_delete AFTER UPDATE OF deleted_at ON dav_objects
     FOR EACH ROW EXECUTE FUNCTION trg_dav_object_delete()`,
  `CREATE TRIGGER dav_object_move BEFORE UPDATE OF collection_id ON dav_objects
     FOR EACH ROW EXECUTE FUNCTION trg_dav_object_move()`,
  `CREATE TRIGGER dav_object_put AFTER INSERT OR UPDATE OF data_digest ON dav_objects
     FOR EACH ROW EXECUTE FUNCTION trg_dav_object_put()`,
  `CREATE TRIGGER dav_object_same_data BEFORE UPDATE OF data ON dav_objects
     FOR EACH ROW EXECUTE FUNCTION trg_dav_object_same_data()`,
  `CREATE TRIGGER dav_object_set_kind BEFORE INSERT ON dav_objects
     FOR EACH ROW EXECUTE FUNCTION trg_dav_object_set_kind()`,
  `CREATE TRIGGER dav_objects_events AFTER INSERT OR DELETE OR UPDATE OF
       data_digest, collection_id, deleted_at, etag, envelope, dtstart, dtend, status
     ON dav_objects FOR EACH ROW EXECUTE FUNCTION notify_dav_object_event()`,
  `CREATE TRIGGER trg_dav_sync_queue_notify AFTER INSERT ON dav_sync_queue
     FOR EACH ROW EXECUTE FUNCTION notify_dav_sync_queue_insert()`,
];

/**
 * What the consumer role may do, column by column. A table missing here is internal.
 * `select: true` is the whole table; a list is those columns only.
 */
export const GRANTS: Record<
  string,
  { select?: true | string[]; insert?: string[]; update?: string[]; delete?: true }
> = {
  postimap_info: { select: true },
  key_holders: {
    select: true,
    insert: ["id", "generation", "key_id"],
    update: ["generation", "key_id"],
    delete: true,
  },
  account_keys: {
    select: true,
    insert: ["id", "account_id", "dav_account_id", "purpose", "key_id", "wrap_id", "wrapped"],
    update: ["wrapped", "retired_at"],
    delete: true,
  },
  accounts: {
    select: true,
    insert: ["id", "key_holder_id", "name", "connection", "is_active"],
    update: ["name", "connection", "is_active"],
    delete: true,
  },
  folders: {
    select: true,
    insert: ["account_id", "imap_name", "imap_name_hash", "display_name"],
    update: ["display_name", "idle_requested", "deleted_at"],
  },
  messages: {
    select: true,
    update: [
      "folder_id",
      "imap_uid",
      "is_seen",
      "is_flagged",
      "is_answered",
      "is_draft",
      "is_deleted",
      "keywords",
      "keywords_hashes",
      "expunged_at",
    ],
  },
  attachments: { select: true },
  sync_state: { select: true },
  sync_audit: { select: true },
  sync_notifications: { select: true, update: ["acknowledged_at"] },
  outbox: {
    select: true,
    insert: [
      "id",
      "account_id",
      "kind",
      "draft",
      "raw_source",
      "target_folder_id",
      "internal_date",
      "replaces_message_id",
      "max_attempts",
    ],
  },
  outbox_attachments: { select: true, insert: ["id", "outbox_id", "meta", "data"] },
  dav_accounts: {
    select: true,
    insert: ["id", "key_holder_id", "name", "connection", "is_active"],
    update: ["name", "connection", "is_active"],
    delete: true,
  },
  dav_collections: {
    select: true,
    insert: ["id", "account_id", "kind", "slug", "display_name", "color", "description"],
    update: ["display_name", "color", "description", "deleted_at"],
  },
  dav_objects: {
    select: true,
    insert: ["id", "account_id", "collection_id", "data", "data_digest"],
    update: ["collection_id", "data", "data_digest", "deleted_at"],
  },
  dav_notifications: { select: true, update: ["acknowledged_at"] },
  sign_in_probes: {
    select: [
      "id",
      "key_holder_id",
      "status",
      "imap_result",
      "imap_error",
      "imap_error_class",
      "smtp_result",
      "smtp_error",
      "smtp_error_class",
      "dav_result",
      "dav_error",
      "dav_error_class",
      "created_at",
      "started_at",
      "finished_at",
    ],
    insert: ["id", "key_holder_id", "key_id", "wrap_id", "wrapped", "request"],
    delete: true,
  },
  journal: { select: true },
  journal_floors: { select: true },
};

function grantStatements(): string[] {
  const statements: string[] = [];
  for (const [table, grant] of Object.entries(GRANTS)) {
    if (grant.select === true) statements.push(`GRANT SELECT ON ${table} TO postimap_app`);
    else if (grant.select)
      statements.push(`GRANT SELECT (${quoted(grant.select)}) ON ${table} TO postimap_app`);
    if (grant.insert)
      statements.push(`GRANT INSERT (${quoted(grant.insert)}) ON ${table} TO postimap_app`);
    if (grant.update)
      statements.push(`GRANT UPDATE (${quoted(grant.update)}) ON ${table} TO postimap_app`);
    if (grant.delete) statements.push(`GRANT DELETE ON ${table} TO postimap_app`);
  }
  return statements;
}

function quoted(columns: string[]): string {
  return columns.map((column) => `"${column}"`).join(", ");
}

const ROLE = [
  // An install that made the role beforehand needs no CREATEROLE for this service. Two
  // migrations at once can both pass the check.
  `
    DO $$
    BEGIN
      IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'postimap_app') THEN
        CREATE ROLE postimap_app NOLOGIN;
      END IF;
    EXCEPTION WHEN duplicate_object THEN
      NULL;
    END
    $$`,
  `
    DO $$
    BEGIN
      EXECUTE format('GRANT USAGE ON SCHEMA %I TO postimap_app', current_schema());
    END
    $$`,
  `GRANT EXECUTE ON FUNCTION journal_after(uuid, bigint, bigint, integer) TO postimap_app`,
  `GRANT EXECUTE ON FUNCTION journal_now() TO postimap_app`,
  `GRANT EXECUTE ON FUNCTION journal_cursor_state(uuid, bigint, bigint, integer) TO postimap_app`,
];

export async function up(db: Kysely<unknown>): Promise<void> {
  const statements = [
    ...TYPES,
    ...TABLES,
    ...JOURNAL_FUNCTIONS,
    ...TRIGGER_FUNCTIONS,
    ...TRIGGERS,
    ...ROLE,
    ...grantStatements(),
  ];
  for (const statement of statements) {
    await sql.raw(statement).execute(db);
  }
}

export async function down(db: Kysely<unknown>): Promise<void> {
  // Everything above hangs off the four domains or the tables using them. The role is
  // cluster-wide and outlives one schema's grants, so it stays.
  await sql`
    DO $$
    DECLARE item record;
    BEGIN
      FOR item IN SELECT tablename FROM pg_tables
                  WHERE schemaname = current_schema() AND tablename NOT LIKE 'kysely_%' LOOP
        EXECUTE format('DROP TABLE %I CASCADE', item.tablename);
      END LOOP;
      FOR item IN SELECT p.oid::regprocedure AS signature FROM pg_proc p
                  WHERE p.pronamespace = current_schema()::regnamespace
                    AND NOT EXISTS (SELECT 1 FROM pg_depend d WHERE d.objid = p.oid AND d.deptype = 'e') LOOP
        EXECUTE format('DROP FUNCTION %s CASCADE', item.signature);
      END LOOP;
      DROP DOMAIN sealed, blind_hash, digest, error_class;
    END
    $$
  `.execute(db);
}
