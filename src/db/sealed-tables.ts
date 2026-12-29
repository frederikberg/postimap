import type { Domain } from "../keys/account-seal.js";

/** How a table's rows belong to an account; `account` is an SQL expression for its id. */
type Owner = (account: string) => string;

const own: Owner = (account) => `t.account_id = ${account}`;
const itself: Owner = (account) => `t.id = ${account}`;

export interface SealedTable {
  table: string;
  /** The primary key. */
  key: string;
  owner: Owner;
  columns: Record<string, Domain>;
}

/**
 * Every column sealed with an account's key, for the job that moves values to a new one. A
 * test compares it with `docs/classification.json`.
 */
export const SEALED_TABLES: SealedTable[] = [
  {
    table: "accounts",
    key: "id",
    owner: itself,
    columns: {
      name: "account.name",
      connection: "account.connection",
      state_error: "account.state_error",
      capabilities: "account.capabilities",
    },
  },
  {
    table: "folders",
    key: "id",
    owner: own,
    columns: {
      imap_name: "folder.imap_name",
      display_name: "folder.display_name",
      sync_error: "folder.sync_error",
    },
  },
  {
    table: "messages",
    key: "id",
    owner: own,
    columns: {
      message_id: "message.message_id",
      in_reply_to: "message.in_reply_to",
      references: "message.references",
      envelope: "message.envelope",
      body_text: "message.body_text",
      body_html: "message.body_html",
      raw_headers: "message.raw_headers",
      raw_source: "message.raw_source",
      keywords: "message.keywords",
    },
  },
  {
    table: "attachments",
    key: "id",
    owner: (account) => `t.message_id IN (SELECT id FROM messages WHERE account_id = ${account})`,
    columns: {
      filename: "attachment.filename",
      content_id: "attachment.content_id",
      data: "attachment.data",
    },
  },
  {
    table: "sync_state",
    key: "account_id",
    owner: own,
    columns: { last_error: "sync_state.last_error" },
  },
  { table: "sync_queue", key: "id", owner: own, columns: { error: "sync_queue.error" } },
  { table: "sync_audit", key: "id", owner: own, columns: { detail: "sync_audit.detail" } },
  {
    table: "outbox",
    key: "id",
    owner: own,
    columns: {
      draft: "outbox.draft",
      raw_source: "message.raw_source",
      error: "outbox.error",
      sent_message_id: "message.message_id",
    },
  },
  {
    table: "outbox_attachments",
    key: "id",
    owner: (account) => `t.outbox_id IN (SELECT id FROM outbox WHERE account_id = ${account})`,
    columns: { meta: "outbox_attachment.meta", data: "attachment.data" },
  },
  {
    table: "sync_notifications",
    key: "id",
    owner: own,
    columns: { error: "sync_notification.error", detail: "sync_notification.detail" },
  },
  {
    table: "dav_accounts",
    key: "id",
    owner: itself,
    columns: {
      name: "dav_account.name",
      connection: "dav_account.connection",
      state_error: "dav_account.state_error",
      discovered: "dav_account.discovered",
    },
  },
  {
    table: "dav_collections",
    key: "id",
    owner: own,
    columns: {
      href: "dav_collection.href",
      slug: "dav_collection.slug",
      display_name: "dav_collection.display_name",
      description: "dav_collection.description",
      sync_error: "dav_collection.sync_error",
    },
  },
  {
    table: "dav_objects",
    key: "id",
    owner: own,
    columns: {
      href: "dav_object.href",
      data: "dav_object.data",
      envelope: "dav_object.envelope",
    },
  },
  { table: "dav_sync_queue", key: "id", owner: own, columns: { error: "dav_sync_queue.error" } },
  {
    table: "dav_notifications",
    key: "id",
    owner: own,
    columns: { error: "dav_notification.error", detail: "dav_notification.detail" },
  },
];

/** The sealed values queue entries carry in hex, by table and action. */
export const SEALED_PAYLOADS: Record<
  "sync_queue" | "dav_sync_queue",
  (action: string) => Record<string, Domain>
> = {
  sync_queue: () => ({ imap_name: "folder.imap_name", keywords: "message.keywords" }),
  dav_sync_queue: (action) => ({
    slug: "dav_collection.slug",
    display_name: "dav_collection.display_name",
    description: "dav_collection.description",
    href: action === "rmcol" ? "dav_collection.href" : "dav_object.href",
    old_href: "dav_object.href",
  }),
};
