# How it works

What PostIMAP does between the mail server and the database. What a consumer may read and write
is [consumer-contract.md](consumer-contract.md); this page is the machinery behind it.

```
App writes SQL ──► PG triggers ──► sync_queue ──► PostIMAP ──► IMAP server
                                                                    │
App reads SQL  ◄── PG tables  ◄── PostIMAP  ◄── IDLE/poll ◄────────┘
```

IMAP is authoritative: PostgreSQL is a cache of the server's state plus a queue of pending
outbound changes. When in doubt, the server's state wins.

## Encryption and keys

Content is encrypted with a key of its account before it is written (`src/seal/`), and opened when a
change or a mail goes out. The format, and which column is what, is the
[contract's](consumer-contract.md#sealed-values).

- **Keys come from the keeper** (`src/keys/`), a separate service, for every account whose person is
  unlocked. They are held in memory that is left out of core dumps and that other processes cannot
  read, where the system offers it; a warning at the start says when it does not.
- **`locked` is a state and not a failure.** An account without keys is not synced and not retried,
  its queues keep their entries without spending an attempt, and it goes on by itself once the keeper
  has the keys. PostIMAP asks every `keeper.poll_seconds`.
- **Keys stay when the keeper goes away.** They are dropped when the person's key version changed and
  no newer key can be had, or the person is gone.
- **Changing a key** seals every value again in the background, one row per transaction, and the old
  key can be deleted only when nothing names it.
- **A process PostIMAP did not start** in its container, a shell for one, is logged and counted. That
  is why the image has no health check of its own.
- **Errors are logged** as class, code and place. Names, addresses and hosts stay out of the log.

## Inbound: IMAP to PostgreSQL

- **Three-tier change detection**: QRESYNC, CONDSTORE, or a full UID diff, selected per server
  from its advertised capabilities. Each tier reads only the mirrored state it actually consults,
  so the fast paths cost as much as what *changed* rather than as much as the folder holds.
- The QRESYNC tier re-SELECTs pinned to the last known UIDVALIDITY/HIGHESTMODSEQ, so deletions
  arrive as VANISHED and new mail is found by a bounded UIDNEXT-range fetch — no UID SEARCH on
  that path.
- The full-diff tier skips a cycle whose mailbox counters have not moved, bounded by
  `sync.full_tier_max_skip_seconds`.
- **IDLE** gives near-real-time notification. It is requested per folder via
  `folders.idle_requested` and reported back in `folders.idle_status`. Each watched folder holds
  its own dedicated connection, and every provider caps how many an account may hold, so
  `sync.idle_folders` only seeds the default once. A watch that gives up reconnecting says so on
  the row and raises a notification instead of quietly ceasing to be real-time.
- A message over `storage.max_message_bytes` is stored as envelope and flags only
  (`is_truncated = true`) rather than buffered in full.
- **A full sync** fetches only the messages PostgreSQL is missing and expunges the ones the server
  no longer has, so an account restart costs one `SEARCH` per folder rather than a re-download of
  every body. It still repairs a message missing from the middle of a folder, which the
  incremental path cannot see.

## Folders

The folder list is reconciled from the server's `LIST` on every sync cycle, so a folder created or
removed in another mail client shows up without restarting anything. A server advertising
`OBJECTID` also gets rename detection via the stable `MAILBOXID`.

Only mailboxes that can be selected are mirrored. A name the server lists as `\Noselect` or
`\NonExistent` -- the parent of `a/b` when only `a/b` exists, Gmail's `[Gmail]` -- holds no
messages and cannot be opened, so it gets no row, is never synced, and cannot raise a sync error.
A row already mirrored for such a name is tombstoned like any folder absent from the server, and
comes back if the name later becomes a real mailbox.

A consumer creates a folder by inserting a `folders` row and deletes one by setting
`deleted_at` — the same idiom `messages` uses for moves and deletes. Renaming is deliberately not
offered: IMAP `RENAME` also renames every child folder, which no single-row `UPDATE` can express.

## Outbound: PostgreSQL to IMAP

- AFTER UPDATE triggers detect a consumer's changes, enqueue them to `sync_queue`, and a NOTIFY
  wakes the outbound processor. Flag changes, moves and deletes are supported.
- **Loop prevention:** sync-engine writes run inside a transaction with
  `SET LOCAL postimap.writer = 'sync'`, and the triggers skip enqueueing when it is set. There is
  no per-row column for an app to touch by accident.
- A move's new UID is written back by `settleMovedUids` (`src/protocol/moved-uid.ts`). When the
  destination already has a row for that UID -- a label-based server answering a move into a label
  the message carries -- the moved row is expunged instead, so the folder keeps one row. The same
  function settles a row left in a folder without a UID and without queued work, at the start of
  that folder's next sync (`InboundSync.resolveStrandedMoves`).
- An operation whose retries are exhausted writes a row into `sync_notifications`, announced like any
  other change: the only notice a consumer gets that its write never reached the server.

## Outbox: sending and drafts

- An `outbox` insert is composed once (nodemailer), sent over the account's SMTP settings for
  `kind = 'send'`, and appended to the `special_use = 'sent'` or `'drafts'` folder. The same
  mechanism covers both a real send and saving a draft.
- The end of a message is held back until its id is stored. When the connection breaks before the
  server answers, PostIMAP looks for the mail in Sent; not found there, the row ends as `unconfirmed`
  and is never sent again by itself.
- A row may name the message it replaces (`replaces_message_id`), which is how a draft is edited
  without accumulating a copy per save. The replacement is appended before the old message is
  removed, and the removal rides the ordinary outbound delete path, so it retries and reports
  failure like any other write.
- A third kind, `'append'`, composes and sends nothing. It APPENDs a row's own `raw_source` bytes
  to a chosen folder with given flags and an internal date, for putting a message a consumer kept
  only in its own storage back onto the server exactly as it was.

## Threading

`messages.thread_id` is resolved on insert: the ids in `references` and `in_reply_to` are hashed and
looked up among the account's messages, so a reply chain converges onto one `thread_id` however it arrives.

## Calendars and contacts

CalDAV and CardDAV get the same shape in `dav_accounts`, `dav_collections` and `dav_objects`:

- discovery from one URL;
- a per-collection change-detection tier: RFC 6578 `sync-collection`, `getctag`, or an etag diff;
- conditional writes, with the server winning a conflict;
- a periodic full etag reconcile that catches a server silently accepting a stale token;
- writes that wait while the server is away. Before a refusal counts against an entry, and before a
  404 is believed, the server has to answer for the account; otherwise the account goes into `error`,
  is retried, and the queue starts again where it stopped. An answer that is no DAV answer (503, a
  proxy's error page) is an error too, never an empty listing.

An object row is the whole iCalendar or vCard resource; recurrence is a consumer's to expand.

## The journal

Every change a consumer might care about writes one line without content into `journal`, in the
transaction that makes the change, and announces it on the `postimap_events` channel. How to read it
without missing a line is in [consumer-contract.md](consumer-contract.md#the-journal).

A line is ordered by the number of its transaction, which belongs to one database server. After a dump
was loaded into another one those numbers mean nothing, so PostIMAP begins the journal afresh when it
finds a line beyond the server's own count (`src/db/journal-origin.ts`). Every reader is then told once
that its position is not good, and compares its state with the tables.

## Sign-in probes

`src/probe/processor.ts` claims pending `sign_in_probes` rows (woken by the insert's NOTIFY on
`postimap_probes`, with the outbound poll interval as the fallback), runs each requested half in
`src/probe/sign-in.ts` with the same connection options an account uses (`imapFlowOptions` in
`src/imap/pool.ts`, `smtpTransportOptions` in `src/smtp.ts`, `DavClient`), and writes the result.
Concurrency, a per-minute start rate and a per-half deadline bound it (`probe.*` in
[`config/config.yaml`](../config/config.yaml)); the consumer-facing behaviour is in
[consumer-contract.md](consumer-contract.md#testing-a-sign-in).

## Retention

A periodic job hard-deletes expunged messages, long-tombstoned folders, and old `sync_queue` and
`sync_audit` rows past their configured windows (`retention.*` in
[`config/config.yaml`](../config/config.yaml)). Without it the mirror grows forever. The same job
empties finished `outbox` rows, whose mail is in the Sent folder by then; the rows stay, and those
with a notification nobody acknowledged keep their content.

## Tables

PostIMAP creates and manages these tables via Kysely migrations. Which columns a consumer may
write is in [consumer-contract.md](consumer-contract.md).

- **`key_holders`**, **`account_keys`**: whose keys are at which version, and each account's keys,
  encrypted with its person's
- **`accounts`**: the sealed connection, and the state of the sync
- **`folders`**: the folder list with its UIDVALIDITY and MODSEQ, soft-deleted (never cascaded) when
  absent from a LIST; `backfill_total` and `total_count` give a first sync a live progress reading
- **`messages`**: a sealed `envelope` for lists, sealed texts and source, readable marks and dates;
  `imap_uid` is empty during an optimistic move; `expunged_at` marks a removal; `thread_id` groups a
  conversation; `is_truncated` marks a message over `storage.max_message_bytes`, stored as envelope
  and flags only
- **`attachments`**: their bytes, sealed
- **`journal`**, **`journal_floors`**: what changed, and how far old lines were cleared
- **`outbox`**, **`outbox_attachments`**: mail to send, drafts, and a message's own bytes to put back
  on the server
- **`sync_notifications`**: writes that never reached the server
- **`postimap_info`**: the contract version
- **`dav_accounts`**, **`dav_collections`**, **`dav_objects`**, **`dav_notifications`**: the same for
  calendars and contacts
- **`sign_in_probes`**: a request to test IMAP, SMTP or DAV credentials without creating an account,
  and the result; the credentials are removed when PostIMAP claims the row, and every row is deleted
  `probe.retention_seconds` after it was inserted
- **`sync_queue`**, **`dav_sync_queue`**, **`sync_state`**, **`sync_audit`**, **`folder_replays`**:
  internal, no part of the contract
