import type { Generated } from "kysely";

/**
 * The tables as `src/db/migrations/001_schema.ts` creates them. What each column holds and
 * whether the database can read it is in `docs/classification.json`.
 */

/** A value encrypted before it was written (`src/seal/codec.ts`). */
export type Sealed = Buffer;
/** A keyed hash of a sealed value, 16 bytes. */
export type BlindHash = Buffer;
/** A keyed hash of a sealed value at full length, 32 bytes. */
export type Digest = Buffer;
/** What kind of failure a sealed error text describes. */
export type ErrorClass =
  | "sign_in_refused"
  | "host_unreachable"
  | "tls_failed"
  | "timeout"
  | "server_refused"
  | "not_found"
  | "conflict"
  | "too_large"
  | "unconfirmed"
  | "internal";

/** One mailbox. */
export interface AccountTable {
  id: Generated<string>;
  key_holder_id: string;
  name: Sealed;
  connection: Sealed;
  is_active: Generated<boolean>;
  state: Generated<string>;
  state_error: Sealed | null;
  state_error_class: ErrorClass | null;
  capabilities: Sealed | null;
  created_at: Generated<Date>;
  updated_at: Generated<Date>;
}

/** One folder of a mailbox. */
export interface FolderTable {
  id: Generated<string>;
  account_id: string;
  imap_name: Sealed;
  imap_name_hash: BlindHash;
  display_name: Sealed | null;
  separator: string | null;
  mailbox_id: string | null;
  special_use: string | null;
  uidvalidity: string | null;
  uidnext: string | null;
  highestmodseq: string | null;
  total_count: Generated<number>;
  unread_count: Generated<number>;
  subscribed: Generated<boolean>;
  idle_requested: Generated<boolean>;
  idle_status: string | null;
  initial_sync_done: Generated<boolean>;
  backfill_total: number | null;
  last_synced_at: Date | null;
  sync_error: Sealed | null;
  sync_error_class: ErrorClass | null;
  deleted_at: Date | null;
  created_at: Generated<Date>;
  updated_at: Generated<Date>;
}

/** One message of a mailbox. */
export interface MessageTable {
  id: Generated<string>;
  account_id: string;
  folder_id: string;
  imap_uid: string | null;
  thread_id: Generated<string>;
  msg_key: BlindHash;
  message_id: Sealed | null;
  message_id_hash: BlindHash | null;
  in_reply_to: Sealed | null;
  references: Sealed | null;
  envelope: Sealed;
  body_text: Sealed | null;
  body_html: Sealed | null;
  raw_headers: Sealed | null;
  raw_source: Sealed | null;
  raw_source_digest: Digest | null;
  received_at: Date | null;
  arrived_at: Generated<Date>;
  size_bytes: number | null;
  modseq: string | null;
  is_truncated: Generated<boolean>;
  is_seen: Generated<boolean>;
  is_flagged: Generated<boolean>;
  is_answered: Generated<boolean>;
  is_draft: Generated<boolean>;
  is_deleted: Generated<boolean>;
  keywords: Sealed | null;
  keywords_hashes: Generated<Buffer[]>;
  expunged_at: Date | null;
  removed_at: Date | null;
  created_at: Generated<Date>;
  updated_at: Generated<Date>;
}

/** The messages a renumbered folder held, until it is mirrored again. */
export interface FolderReplayTable {
  folder_id: string;
  msg_key: BlindHash;
}

/** One attachment of a message. */
export interface AttachmentTable {
  id: Generated<string>;
  message_id: string;
  filename: Sealed | null;
  content_type: string | null;
  content_id: Sealed | null;
  is_inline: Generated<boolean>;
  size_bytes: number | null;
  data: Sealed | null;
  data_digest: Digest | null;
}

/** Changes waiting to be sent to the mail server. */
export interface SyncQueueTable {
  id: Generated<string>;
  account_id: string;
  message_id: string | null;
  folder_id: string | null;
  action: string;
  payload: Generated<unknown>;
  status: Generated<string>;
  attempts: Generated<number>;
  max_attempts: Generated<number>;
  error: Sealed | null;
  error_class: ErrorClass | null;
  created_at: Generated<Date>;
  processed_at: Date | null;
  next_retry_at: Generated<Date | null>;
}

/** How far the copy of one mailbox has come. */
export interface SyncStateTable {
  account_id: string;
  last_full_sync: Date | null;
  last_incr_sync: Date | null;
  sync_tier: string | null;
  folders_synced: Generated<number>;
  folders_total: Generated<number>;
  messages_synced: Generated<string>;
  error_count: Generated<number>;
  last_error: Sealed | null;
  last_error_class: ErrorClass | null;
  updated_at: Generated<Date>;
}

/** A log of changes sent to the mail server. */
export interface SyncAuditTable {
  id: Generated<string>;
  account_id: string;
  direction: string;
  action: string;
  message_id: string | null;
  folder_id: string | null;
  detail: Sealed | null;
  created_at: Generated<Date>;
}

/** Changes the mail server refused for good. */
export interface SyncNotificationTable {
  id: Generated<string>;
  account_id: string;
  action: string;
  message_id: string | null;
  folder_id: string | null;
  outbox_id: string | null;
  error: Sealed | null;
  error_class: ErrorClass | null;
  detail: Sealed | null;
  acknowledged_at: Date | null;
  reverted_at: Date | null;
  created_at: Generated<Date>;
}

/** Messages to send, drafts to save and messages to put back onto the server. */
export interface OutboxTable {
  id: Generated<string>;
  account_id: string;
  kind: string;
  draft: Sealed | null;
  raw_source: Sealed | null;
  target_folder_id: string | null;
  internal_date: Date | null;
  replaces_message_id: string | null;
  status: Generated<string>;
  error: Sealed | null;
  error_class: ErrorClass | null;
  attempts: Generated<number>;
  max_attempts: Generated<number>;
  next_retry_at: Generated<Date>;
  sent_message_id: Sealed | null;
  sent_msg_key: BlindHash | null;
  sent_at: Date | null;
  cleared_at: Date | null;
  created_at: Generated<Date>;
  updated_at: Generated<Date>;
}

/** Files of a message to send. */
export interface OutboxAttachmentTable {
  id: Generated<string>;
  outbox_id: string;
  meta: Sealed;
  data: Sealed;
}

/** The version of this schema and of the running service. */
export interface PostimapInfoTable {
  singleton: Generated<boolean>;
  contract_version: number;
  service_version: Generated<string>;
  updated_at: Generated<Date>;
}

/** One calendar and contacts account. */
export interface DavAccountTable {
  id: Generated<string>;
  key_holder_id: string;
  name: Sealed;
  connection: Sealed;
  is_active: Generated<boolean>;
  state: Generated<string>;
  state_error: Sealed | null;
  state_error_class: ErrorClass | null;
  error_count: Generated<number>;
  discovered: Sealed | null;
  has_calendars: Generated<boolean>;
  has_addressbooks: Generated<boolean>;
  last_polled_at: Date | null;
  waiting_since: Date | null;
  created_at: Generated<Date>;
  updated_at: Generated<Date>;
}

/** One calendar or address book. */
export interface DavCollectionTable {
  id: Generated<string>;
  account_id: string;
  kind: string;
  href: Sealed | null;
  href_hash: BlindHash | null;
  slug: Sealed;
  display_name: Sealed | null;
  color: string | null;
  description: Sealed | null;
  supported_components: string[] | null;
  read_only: Generated<boolean>;
  sync_tier: string | null;
  sync_token: string | null;
  ctag: string | null;
  initial_sync_done: Generated<boolean>;
  backfill_total: number | null;
  total_count: Generated<number>;
  last_synced_at: Date | null;
  last_full_reconcile_at: Date | null;
  sync_error: Sealed | null;
  sync_error_class: ErrorClass | null;
  deleted_at: Date | null;
  created_at: Generated<Date>;
  updated_at: Generated<Date>;
}

/** One event, task, journal entry or contact. */
export interface DavObjectTable {
  id: Generated<string>;
  account_id: string;
  collection_id: string;
  kind: string;
  href: Sealed | null;
  href_hash: BlindHash | null;
  etag: string | null;
  data: Sealed;
  data_digest: Digest;
  uid_hash: BlindHash | null;
  envelope: Sealed | null;
  component: string | null;
  dtstart: Date | null;
  dtend: Date | null;
  all_day: Generated<boolean>;
  is_recurring: Generated<boolean>;
  has_exceptions: Generated<boolean>;
  is_group: Generated<boolean>;
  status: string | null;
  sequence: number | null;
  last_modified: Date | null;
  size_bytes: number | null;
  deleted_at: Date | null;
  created_at: Generated<Date>;
  updated_at: Generated<Date>;
}

/** Changes waiting to be sent to the calendar and contacts server. */
export interface DavSyncQueueTable {
  id: Generated<string>;
  account_id: string;
  collection_id: string | null;
  object_id: string | null;
  action: string;
  payload: Generated<unknown>;
  status: Generated<string>;
  attempts: Generated<number>;
  max_attempts: Generated<number>;
  error: Sealed | null;
  error_class: ErrorClass | null;
  created_at: Generated<Date>;
  processed_at: Date | null;
  next_retry_at: Generated<Date | null>;
}

/** Changes the calendar and contacts server refused for good. */
export interface DavNotificationTable {
  id: Generated<string>;
  account_id: string;
  action: string;
  collection_id: string | null;
  object_id: string | null;
  error: Sealed | null;
  error_class: ErrorClass | null;
  detail: Sealed | null;
  acknowledged_at: Date | null;
  reverted_at: Date | null;
  created_at: Generated<Date>;
}

/** A test of a server address and password before an account is created. */
export interface SignInProbeTable {
  id: Generated<string>;
  key_holder_id: string;
  key_id: Buffer;
  wrap_id: string;
  wrapped: Buffer;
  request: Sealed | null;
  status: Generated<string>;
  imap_result: string | null;
  imap_error: Sealed | null;
  imap_error_class: ErrorClass | null;
  smtp_result: string | null;
  smtp_error: Sealed | null;
  smtp_error_class: ErrorClass | null;
  dav_result: string | null;
  dav_error: Sealed | null;
  dav_error_class: ErrorClass | null;
  created_at: Generated<Date>;
  started_at: Date | null;
  finished_at: Date | null;
}

/** One row per person whose keys open accounts: which version of their key is the current one. */
export interface KeyHolderTable {
  id: string;
  generation: string;
  key_id: string;
  updated_at: Generated<Date>;
}

/** The keys of one mail, calendar or contacts account, each locked with its person's key. */
export interface AccountKeyTable {
  id: Generated<string>;
  account_id: string | null;
  dav_account_id: string | null;
  purpose: string;
  key_id: Buffer | null;
  wrap_id: string;
  wrapped: Buffer;
  retired_at: Date | null;
  resealed_at: Date | null;
  created_at: Generated<Date>;
}

/** One line per change, saying that something changed and never what. */
export interface JournalTable {
  seq: Generated<string>;
  xid: Generated<string>;
  tag: Generated<number>;
  at: Generated<Date>;
  account_id: string;
  type: string;
  op: string;
  row_id: string;
  container_id: string | null;
  old_container_id: string | null;
  msg_key: BlindHash | null;
  changed: string[] | null;
  origin: string;
  replay: Generated<boolean>;
}

/** How far the journal of one account has been cleared of old lines. */
export interface JournalFloorTable {
  account_id: string;
  xid: string;
  seq: string;
}

export interface Database {
  accounts: AccountTable;
  folders: FolderTable;
  messages: MessageTable;
  attachments: AttachmentTable;
  folder_replays: FolderReplayTable;
  sync_queue: SyncQueueTable;
  sync_state: SyncStateTable;
  sync_audit: SyncAuditTable;
  sync_notifications: SyncNotificationTable;
  outbox: OutboxTable;
  outbox_attachments: OutboxAttachmentTable;
  postimap_info: PostimapInfoTable;
  dav_accounts: DavAccountTable;
  dav_collections: DavCollectionTable;
  dav_objects: DavObjectTable;
  dav_sync_queue: DavSyncQueueTable;
  dav_notifications: DavNotificationTable;
  sign_in_probes: SignInProbeTable;
  key_holders: KeyHolderTable;
  account_keys: AccountKeyTable;
  journal: JournalTable;
  journal_floors: JournalFloorTable;
}
