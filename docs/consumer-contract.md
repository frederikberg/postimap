# Consumer contract

PostgreSQL is PostIMAP's only interface. There is no REST API, no SDK, no client library.
A consumer reads and writes the tables below with plain SQL, reads the journal for what
changed, and listens for wake-ups with `LISTEN`/`NOTIFY`.

Everything a person would recognise as theirs (a subject, an address, a folder name, a
password, an event) is encrypted by PostIMAP or by the consumer before it is written. The
database holds the shape of a mailbox: ids, folder membership, marks, dates, sizes, queue
states. This document says which column is which, how a value is encrypted, and what the
two services may rely on from each other.

- [`classification.json`](classification.json) is the same information for a program:
  every column with its form, the reason it is readable or the key and domain it is
  sealed with, and what the consumer role may do with it. A test compares it with the
  installed schema, and one compares the column tables of this document with it.
- `tests/fixtures/seal-vectors.json` holds values both services must reproduce
  ([Test vectors](#test-vectors)).

## Versioning

```sql
SELECT contract_version, service_version FROM postimap_info;
```

`contract_version` is `2`. A consumer asserts it at startup and refuses to run against
another one. `service_version` is the running release, for diagnostics.

| column | form | consumer | holds |
|---|---|---|---|
| `singleton` | readable | read | Always true; it keeps the table at one row. |
| `contract_version` | readable | read | Which version of the agreement between the two services this database follows. |
| `service_version` | readable | read | Which release of the sync service is running. |
| `updated_at` | readable | read | When the row last changed. |

## Forms of a column

| form | in the database | who can read it |
|---|---|---|
| readable | the value | whoever reads the database |
| sealed | type `sealed`: bytes encrypted with a key of the account | PostIMAP and the consumer, while the account's person is unlocked |
| hash | type `blind_hash`, 16 bytes | nobody; equal content of one account gives equal hashes |
| digest | type `digest`, 32 bytes | nobody; equal content of one account gives equal digests |
| wrapped | `bytea`: a key encrypted with its person's key | the key service, while the person is unlocked |

`sealed`, `blind_hash` and `digest` are domains over `bytea`. `sealed` refuses bytes that
do not start with the magic of a sealed value, so plain text written into such a column
fails at once instead of resting there readable. A driver sees `bytea`.

NULL is never sealed: a sealed column without content is NULL, and `IS NULL` is the one
test the database can make on it. An empty list is NULL as well.

## Sealed values

One value:

```
magic a5 5e | version 01 | key id (8 bytes) | nonce (12 bytes) | ciphertext | tag (16 bytes)
```

- **Cipher:** AES-256-GCM. The nonce is random per value.
- **Key:** `value key = HKDF-SHA256(seal secret, salt none, info "mail-verdict/seal/v1/value", 32 bytes)`.
  The seal secret is 32 random bytes; the key id is 8 random bytes naming it.
- **Associated data:** the first 11 bytes (magic, version, key id) followed by the
  column's *domain* in UTF-8. The domain is the name in the column tables below, such as
  `message.envelope`. A value copied into a column of another domain does not open. Two
  columns sharing a domain hold bytes that may be copied between them in SQL.
- **Plaintext:** one byte saying how the rest is stored, then the content: `00` as it is,
  `01` compressed with zstd. A writer compresses when that makes the value smaller and
  may skip it for content that is compressed already; a reader accepts both.
- **What a value holds:** `text` is UTF-8; `bytes` are the bytes; `json` is any JSON value
  in UTF-8, read with a JSON parser and never compared as text.

Sealing the same content twice gives different bytes. Whether two values hold the same
content is answered by a hash or a digest beside them, or by opening both.

**Hashes and digests**

```
blind key = HKDF-SHA256(lookup secret, salt none, info "mail-verdict/seal/v1/blind", 32 bytes)
hash      = HMAC-SHA256(blind key, domain || 00 || content)   cut to its first 16 bytes
digest    = the same, at its full 32 bytes
```

The lookup secret is a second 32 random bytes of the account. Text is hashed as its exact
UTF-8, with no trimming and no case folding. A digest stands for the content where being
the same decides something that cannot be undone, such as removing a message from the mail
server once its archived copy is verified.

**`msg_key`** is the hash, in the domain `message.msg_key`, of fields joined by the byte
`1f`:

- with a Message-ID header: the header as stored (angle brackets included), then the
  envelope's `from` (empty when there is none). The sender is part of it so that a forged
  mail reusing a known Message-ID is another message.
- without one: an empty field, `from`, `subject`, the arrival time as
  `YYYY-MM-DDTHH:MM:SSZ` in UTC, the size in bytes as a decimal number; each empty when
  unknown.

**`keywords_hashes`** holds one hash per keyword in the domain `message.keyword`, without
duplicates, sorted by byte value.

### Test vectors

`tests/fixtures/seal-vectors.json` (in the consumer's repository
`tests/fixtures/seal_vectors.json`, same content) is one JSON object. Byte strings are
lowercase hex.

| member | holds | an implementation must |
|---|---|---|
| `keys` | `key_id`, `seal_secret`, `lookup_secret`, and the derived `value_key`, `blind_key` | derive both keys from the secrets |
| `values[]` | `domain`, `plaintext`, `sealed`, `stored` (`raw` or `zstd`), `nonce` for the raw ones | open `sealed` to `plaintext`; for an entry with a `nonce`, produce exactly `sealed` when sealing uncompressed with that nonce |
| `json_values[]` | `domain`, `json`, `sealed` | open `sealed` and parse it to a value equal to `json` |
| `refused[]` | `domain`, `sealed`, `why` | refuse to open it with the key of the vectors |
| `hashes[]` | `domain`, `content`, `hash` | compute `hash` |
| `digests[]` | `domain`, `content`, `digest` | compute `digest` |
| `msg_keys[]` | `message_id`, `from`, `subject`, `received_at` (ISO 8601 with offset), `size_bytes`, the joined `content`, `msg_key` | build `content` and compute `msg_key` |
| `keywords` | `keywords`, `hashes` | compute `hashes`, distinct and sorted |

## Keys

An account's content is sealed with keys of that account, and those keys are stored
encrypted with the key of the person the account belongs to. PostIMAP knows a person only
as a *key holder*: an id, and which version of their key is current. A key service outside
the database holds a person's key while they are unlocked and turns a wrapped key into a
usable one for a service allowed to have it. PostIMAP never sees a person's key.

### `key_holders`

| column | form | consumer | holds |
|---|---|---|---|
| `id` | readable | insert | The person's id, as the mail server application knows it. |
| `generation` | readable | insert, update | A counter that goes up whenever the person's key is changed, so that an old key can never come back. |
| `key_id` | readable | insert, update | A public name of the person's current key. The key cannot be worked out from it. |
| `updated_at` | readable | read | When the row last changed. |

The consumer may delete rows.

The consumer writes the row. `generation` only grows; an UPDATE lowering it fails. A
consumer changing a person's key raises it conditionally
(`UPDATE ... SET generation = generation + 1, key_id = $new WHERE id = $1 AND generation = $read`)
and rewrites `account_keys.wrapped` of that person's accounts in the same transaction.

### `account_keys`

| column | form | consumer | holds |
|---|---|---|---|
| `id` | readable | insert | A random id. It names the row and says nothing about what is in it. |
| `account_id` | readable | insert | Which mail account the key belongs to. |
| `dav_account_id` | readable | insert | Which calendar and contacts account the key belongs to. |
| `purpose` | readable | insert | Whether the key encrypts content or makes the fingerprints used for look-ups. |
| `key_id` | readable | insert | A random name every encrypted value carries, saying which key opens it. |
| `wrap_id` | readable | insert | The name under which the key was locked; built from ids. |
| `wrapped` | wrapped | insert, update | The key itself, encrypted with the person's key. It opens only while that person is unlocked. |
| `retired_at` | readable | update | When a newer key took over for new content. |
| `resealed_at` | readable | read | When the sync service finished moving its content to the newer key. |
| `created_at` | readable | read | When the row was written. |

The consumer may delete rows.

- Every account has one `seal` row without `retired_at` and one `lookup` row. PostIMAP does
  not start an account that lacks either.
- `wrap_id` and `wrapped` are what the key service needs to hand out the key; PostIMAP
  passes them on unchanged, together with the holder's `generation` and `key_id`, read in
  the same statement.
- **Changing an account's seal key:** in one transaction the consumer sets `retired_at` on
  the current `seal` row and inserts a new one. From then on both services seal new values
  with the new key and open old ones with the key they name. PostIMAP re-seals what its
  tables hold under the retired key and then sets `resealed_at`. The consumer deletes the
  retired row once it holds no value of that key either. The delete fails before
  `resealed_at` is set, and also after it while any value in PostIMAP's tables still names
  the key: a write under the old key that came late is found by it, moved within ten
  minutes, and the delete succeeds then.
- **A row during such a change** holds some values naming the old key id and some naming
  the new one. Both open. Its hashes and digests do not change: the lookup secret is never
  replaced, since a hash names no key and every stored hash would have to be rewritten at
  once in both services.
- Any insert, update or delete here or on `key_holders` sends
  `{"v": 2, "key_holder_id": "..."}` on the channel `postimap_keys`.

### Locked

An account whose key holder is not unlocked has the state `locked`. It is neither an
error nor a retry:

- PostIMAP holds no connection for it and writes nothing to it. `error_count`,
  `state_error` and the retry backoff are untouched.
- Its rows in `sync_queue`, `outbox` and `dav_sync_queue` are not claimed. They stay
  `pending` with no attempt spent, however long it takes.
- **Keys PostIMAP holds stay in use** while the keeper holds none for the person (all its
  copies restarted) or cannot be reached: mail goes on. They are fetched again whenever the
  holder's `generation` or `key_id`, or the account's set of keys, changes. They are dropped
  only when `generation` or `key_id` changed and the keeper says that nobody is unlocked under
  the new one, or when the account or its key holder is gone. A consumer that keeps to the
  same rule stops and goes on together with PostIMAP.
- An account PostIMAP holds no keys for, after its own restart say, waits as `locked` also
  while the keeper cannot be reached: without keys nothing can be written about it, not even
  an error text.
- A value naming a key PostIMAP has not received yet is waited for, with no attempt spent.
- When the keys arrive the state moves on by itself, the queues drain, and mail that
  arrived in the meantime is mirrored as new mail, with journal lines.

## The write contract is enforced by the database

Migrations create a `NOLOGIN` role, `postimap_app`, and grant it exactly the columns marked
insert or update below. A deployment grants that role to the consumer's login role:

```sql
GRANT postimap_app TO your_app_role;
```

Writing outside the grants fails with `permission denied`. `INSERT` is scoped the same
way, which matters for an ORM: a model default is sent on every insert, whether or not
the calling code names the column. Compile an insert and read the column list it sends.

A consumer that writes a sealed column also writes the hash or digest beside it, from the
same content: `folders.imap_name_hash`, `messages.keywords_hashes`,
`dav_objects.data_digest`. The database checks that they are present, not that they match.

## Writing nothing when nothing changed

The same content sealed again is other bytes, and the database would take it for a change.
So:

- **Neither service writes a sealed column whose content is unchanged.** PostIMAP compares
  digests, or opens the stored value, before it writes. A consumer does the same for what
  it writes.
- `dav_objects.data` is guarded in the database as well: an update whose `data_digest`
  equals the stored one keeps the stored bytes.
- An UPDATE that leaves a row exactly as it was writes nothing at all: `updated_at` stays,
  no journal line, no outbound work.
- `updated_at` moves on every other update of `accounts`, `folders`, `messages`, `outbox`,
  `dav_accounts`, `dav_collections` and `dav_objects`, except while PostIMAP re-seals a
  value under a new key: that changes bytes and nothing else, and sets nothing off.

## Mail

### `accounts`

| column | form | consumer | holds |
|---|---|---|---|
| `id` | readable | insert | A random id. It names the row and says nothing about what is in it. |
| `key_holder_id` | readable | insert | Whose keys open this account. |
| `name` | sealed | insert, update | The name the person gave the account, usually the address. `account.name`, text |
| `connection` | sealed | insert, update | Mail server host, port, user name and password, for receiving and for sending. `account.connection`, json |
| `is_active` | readable | insert, update | Whether the account is being synced or was paused. |
| `state` | readable | read | Whether the account is syncing, waiting for its person to unlock, or failing. |
| `state_error` | sealed | read | The server's or the service's own error message, in full. `account.state_error`, text |
| `state_error_class` | readable | read | The kind of failure (sign-in refused, host unreachable, ...), so that whoever runs the server can see what is wrong without reading the server's message. |
| `capabilities` | sealed | read | What the mail server says it supports. `account.capabilities`, json |
| `created_at` | readable | read | When the row was written. |
| `updated_at` | readable | read | When the row last changed. |

The consumer may delete rows.

- `connection` is `{"imap": {"host", "port", "user", "password"}, "smtp": {"host", "port", "user", "password"} | null}`.
  Without `smtp`, sending dead-letters. An update of it by the consumer restarts the
  account.
- `state` is `created`, `syncing`, `active`, `error`, `locked` or `disabled`. `error` is
  retried without end, with backoff, and each attempt resolves the host again; only
  `disabled` means PostIMAP has stopped. `sync_state.last_full_sync` being NULL separates
  an account that never once connected from one that worked before.
- `state_error_class` (and every other `*_error_class`) is one of `sign_in_refused`,
  `host_unreachable`, `tls_failed`, `timeout`, `server_refused`, `not_found`, `conflict`,
  `too_large`, `unconfirmed`, `internal`. The text beside it is sealed.
- Inserting a row adds an account; its `account_keys` rows go into the same transaction.
- `DELETE FROM accounts WHERE id = $1` removes the mirror with everything under it,
  its keys and its journal lines. Nothing is removed from the mail server.

### `folders`

| column | form | consumer | holds |
|---|---|---|---|
| `id` | readable | read | A random id. It names the row and says nothing about what is in it. |
| `account_id` | readable | insert | Which mailbox the folder belongs to. |
| `imap_name` | sealed | insert | The folder's full name on the mail server. `folder.imap_name`, text |
| `imap_name_hash` | hash | insert | Of imap_name, `folder.imap_name`. Shows only whether two rows of one account hold the same folder name; the value itself cannot be worked out from it. |
| `display_name` | sealed | insert, update | A label the person chose for the folder. `folder.display_name`, text |
| `separator` | readable | read | The character the mail server puts between folder levels, usually a dot or a slash. |
| `mailbox_id` | readable | read | An id the mail server gives a folder, by which a renamed folder is recognised. Servers make it up; it is not the name. |
| `special_use` | readable | read | The folder's role: inbox, sent, drafts, trash, junk, archive. Lists and automatic filing ask the database for it. |
| `uidvalidity` | readable | read | A number of the mail server's that changes when it renumbers the folder. |
| `uidnext` | readable | read | The number the mail server will give the next message. |
| `highestmodseq` | readable | read | The mail server's change counter for the folder. |
| `total_count` | readable | read | How many messages the folder holds. |
| `unread_count` | readable | read | How many of them are unread. |
| `subscribed` | readable | read | Whether the folder is shown in mail programs, as the server reports it. |
| `idle_requested` | readable | update | Whether new mail in this folder should arrive at once. |
| `idle_status` | readable | read | Whether the server is being watched for that. |
| `initial_sync_done` | readable | read | Whether the folder's first full copy has finished. |
| `backfill_total` | readable | read | How many messages the folder held when its first copy started. |
| `last_synced_at` | readable | read | When the folder was last compared with the server. |
| `sync_error` | sealed | read | The server's or the service's own error message, in full. `folder.sync_error`, text |
| `sync_error_class` | readable | read | The kind of failure (sign-in refused, host unreachable, ...), so that whoever runs the server can see what is wrong without reading the server's message. |
| `deleted_at` | readable | update | When the folder was removed. |
| `created_at` | readable | read | When the row was written. |
| `updated_at` | readable | read | When the row last changed. |

- A consumer creates a folder by inserting `account_id`, `imap_name` and `imap_name_hash`;
  PostIMAP issues the `CREATE`. The hierarchy is in the name, joined by `separator`.
  Creating a name the server already has succeeds.
- Setting `deleted_at` deletes the folder on the server **with every message in it**; once
  the server confirms, its messages get `expunged_at` in one transaction, without a line
  per message. Clearing `deleted_at` does not bring it back.
- There is no rename and no row delete. `imap_name` carries no update grant: an IMAP
  rename renames every child folder too.
- `subscribed` is the server's answer and means *visible*; a server that tracks no
  subscriptions reports every folder subscribed.
- `idle_requested` asks for push on a folder; each watched folder costs one connection.
  `idle_status` is PostIMAP's answer: `off`, `watching`, `unsupported`, `failed`.
- `backfill_total`, `total_count` and `initial_sync_done` show a first sync: not started
  (`backfill_total IS NULL`), in flight, finished.

### `messages`

| column | form | consumer | holds |
|---|---|---|---|
| `id` | readable | read | A random id. It names the row and says nothing about what is in it. |
| `account_id` | readable | read | Which mailbox the message is in. |
| `folder_id` | readable | update | Which folder the message is in. Every list of mail asks the database for it. |
| `imap_uid` | readable | update | The number the mail server gave the message in its folder. |
| `thread_id` | readable | read | A random id shared by the messages of one conversation. |
| `msg_key` | hash | read | Of the Message-ID header and the sender, or sender, subject, date and size when there is no such header, `message.msg_key`. Shows only whether two rows of one account are the same message. It is how everything else (spam verdicts, orders, alerts) stays attached to a message when the mail server renumbers it. |
| `message_id` | sealed | read | The Message-ID header. `message.message_id`, text |
| `message_id_hash` | hash | read | Of message_id, `message.message_id`. Shows only whether two rows of one account carry the same Message-ID header; replies are put into their conversation by it. |
| `in_reply_to` | sealed | read | The In-Reply-To header. `message.in_reply_to`, text |
| `references` | sealed | read | The References header, as a list. `message.references`, json |
| `envelope` | sealed | read | What a list row shows: subject, sender, recipients and the first words of the text. `message.envelope`, json |
| `body_text` | sealed | read | The text of the message. `message.body_text`, text |
| `body_html` | sealed | read | The formatted version of the message. `message.body_html`, text |
| `raw_headers` | sealed | read | All headers. `message.raw_headers`, json |
| `raw_source` | sealed | read | The whole message as it arrived. `message.raw_source`, bytes |
| `raw_source_digest` | digest | read | Of raw_source, `message.raw_source`. Shows only whether two rows of one account hold the same message, byte for byte. Before an archived message is removed from the mail server, its copy is checked against this. |
| `received_at` | readable | read | The date the sender wrote into the message, or when it arrived if there is none. Lists are sorted by it. |
| `arrived_at` | readable | read | When the message arrived at the mail server. Whether mail is new or late is told by it. |
| `size_bytes` | readable | read | How large the message is. |
| `modseq` | readable | read | The mail server's change counter for the message. |
| `is_truncated` | readable | read | Whether the message was too large to be copied in full. |
| `is_seen` | readable | update | Read or unread. |
| `is_flagged` | readable | update | Starred or not. |
| `is_answered` | readable | update | Whether it was replied to. |
| `is_draft` | readable | update | Whether it is a draft. |
| `is_deleted` | readable | update | Whether it is marked for deletion. |
| `keywords` | sealed | update | The tags on the message, as a list. `message.keywords`, json |
| `keywords_hashes` | hash | update | Of each tag in keywords, `message.keyword`. Shows how many tags a message has and whether two messages of one account share one; the tags themselves cannot be read. The database compares them to see which tag was added or removed. |
| `expunged_at` | readable | update | When the message was removed. |
| `removed_at` | readable | read | When the mail server had carried out a removal asked for here. |
| `created_at` | readable | read | When the row was written. |
| `updated_at` | readable | read | When the row last changed. |

- `received_at` is what a sender wrote and can be hours or years off. `arrived_at` is the mail
  server's own date (`INTERNALDATE`), or the topmost `Received` header where that is earlier: a
  program that copies old mail into a folder without its date has it filed as of now.
- `envelope` is `{"subject", "from", "to", "cc", "bcc", "reply_to", "names", "snippet"}`: `subject`,
  `from` and `reply_to` are header text or null; `to`, `cc`, `bcc` are lists of addresses;
  `names` maps each address of those three that was written with a name to that name, and is
  empty when none was; `snippet` is the first 200 characters of the message's text with every run of
  white space turned into one space, empty when there is no text. A list of mail opens
  this one value per row and nothing else.
- `message_id`, `in_reply_to` and the entries of `references` keep their angle brackets.
- `keywords` is a list of strings; NULL means none. A consumer changing the keywords
  writes `keywords` and `keywords_hashes` together. The database works out from the hashes
  which keyword was added or removed.
- A message over `storage.max_message_bytes` has `is_truncated` set and no bodies, raw
  source or attachments; its envelope is filled from the server's envelope.
- A consumer may update the marks, `keywords`, `folder_id` with `imap_uid` (a move) and
  `expunged_at` (a delete). There is no insert: a message exists because the server holds
  it; [`outbox`](#outbox) creates one.
- A removal is asked for with `expunged_at` and done when `removed_at` is set. One the
  server refuses for good is a `sync_notifications` line instead, and the row comes back.
  While an account is `locked` or in `error` neither happens, for as long as that takes.
- **`id` is not durable.** A UIDVALIDITY change (the server renumbered the folder), or a folder renamed on a server without
  `OBJECTID`, replaces a folder's rows under new ids. `(account_id, msg_key)` is what a
  consumer stores its own state against.

### `folder_replays`

| column | form | consumer | holds |
|---|---|---|---|
| `folder_id` | readable | none | Which folder is being copied again. |
| `msg_key` | hash | none | Of the message, `message.msg_key`. Shows only which messages the folder held, so that mail copied once more is told from new mail. Cleared when the copy is complete. |

Internal: no grants. What sets `replay` on a [journal](#the-journal) line, across a restart or
a lock in the middle of the copy.

### `attachments`

| column | form | consumer | holds |
|---|---|---|---|
| `id` | readable | read | A random id. It names the row and says nothing about what is in it. |
| `message_id` | readable | read | Which message the attachment belongs to. |
| `filename` | sealed | read | The file's name. `attachment.filename`, text |
| `content_type` | readable | read | The kind of file (PDF, picture, calendar invitation), so that invitations and pictures are found without opening every attachment. A media type without parameters; `application/octet-stream` where the sender stated something else. |
| `content_id` | sealed | read | The name the message's formatted text uses for an embedded picture. `attachment.content_id`, text |
| `is_inline` | readable | read | Whether the file is a picture inside the text rather than an attachment to save. |
| `size_bytes` | readable | read | How large the file is. |
| `data` | sealed | read | The file. `attachment.data`, bytes |
| `data_digest` | digest | read | Of data, `attachment.data`. Shows only whether two attachments of one account are the same file. An archived copy is checked against it before the original is removed. |

### `sync_state`

| column | form | consumer | holds |
|---|---|---|---|
| `account_id` | readable | read | Which mailbox. |
| `last_full_sync` | readable | read | When the whole mailbox was last compared with the server. |
| `last_incr_sync` | readable | read | When changes were last fetched. |
| `sync_tier` | readable | read | Which of three methods the mail server allows for fetching changes. |
| `folders_synced` | readable | read | How many folders are copied. |
| `folders_total` | readable | read | How many folders there are. |
| `messages_synced` | readable | read | How many messages are copied. |
| `error_count` | readable | read | How many attempts in a row have failed. |
| `last_error` | sealed | read | The server's or the service's own error message, in full. `sync_state.last_error`, text |
| `last_error_class` | readable | read | The kind of failure (sign-in refused, host unreachable, ...), so that whoever runs the server can see what is wrong without reading the server's message. |
| `updated_at` | readable | read | When the row last changed. |

### `sync_notifications`

| column | form | consumer | holds |
|---|---|---|---|
| `id` | readable | read | A running number. |
| `account_id` | readable | read | Which mailbox. |
| `message_id` | readable | read | Which message. |
| `folder_id` | readable | read | Which folder. |
| `outbox_id` | readable | read | Which message to send. |
| `error` | sealed | read | The server's or the service's own error message, in full. `sync_notification.error`, text |
| `detail` | sealed | read | What was attempted, with the subject and recipients of the message at that time. `sync_notification.detail`, json |
| `action` | readable | read | What could not be done: mark, move, delete, send, save a draft. |
| `error_class` | readable | read | The kind of failure (sign-in refused, host unreachable, ...), so that whoever runs the server can see what is wrong without reading the server's message. |
| `acknowledged_at` | readable | update | When the person dismissed the notice. |
| `reverted_at` | readable | read | When the local copy was put back to what the server holds. |
| `created_at` | readable | read | When the row was written. |

One row per write that was given up for good, never one per retry. `detail` is
`{"attempted": ..., "subject", "to", "message_id"}` as far as known, so the row can be
shown after its message is gone. PostIMAP puts the mirror right for that one message and
then sets `reverted_at`. Retention removes acknowledged rows only.

### `sync_audit`

| column | form | consumer | holds |
|---|---|---|---|
| `id` | readable | read | A running number. |
| `account_id` | readable | read | Which mailbox. |
| `direction` | readable | read | Whether the change went to the server or came from it. |
| `action` | readable | read | What was done: mark, move, delete, send. |
| `message_id` | readable | read | Which message. |
| `folder_id` | readable | read | Which folder. |
| `detail` | sealed | read | What exactly was sent. `sync_audit.detail`, json |
| `created_at` | readable | read | When the row was written. |

Append-only, written on the outbound path, purged by age.

### `sync_queue`

| column | form | consumer | holds |
|---|---|---|---|
| `id` | readable | none | A running number. |
| `account_id` | readable | none | Which mailbox. |
| `message_id` | readable | none | Which message. |
| `folder_id` | readable | none | Which folder. |
| `action` | readable | none | What is to be done: set or clear a mark, move, delete, create or delete a folder. |
| `payload` | readable | none | What the action needs: folder ids, the mail server's message numbers, standard marks such as read or starred. A tag or a folder name is in it only in its encrypted form. |
| `error` | sealed | none | The server's or the service's own error message, in full. `sync_queue.error`, text |
| `status` | readable | none | Whether the work is waiting, running, done or given up. |
| `attempts` | readable | none | How often it was tried. |
| `max_attempts` | readable | none | How often it may be tried. |
| `error_class` | readable | none | The kind of failure (sign-in refused, host unreachable, ...), so that whoever runs the server can see what is wrong without reading the server's message. |
| `created_at` | readable | none | When the row was written. |
| `processed_at` | readable | none | When it was done. |
| `next_retry_at` | readable | none | When it is tried next. |

Internal: no grants, and its shape may change with any release. A consumer that wants to
know what changed reads the journal.

### `outbox`

| column | form | consumer | holds |
|---|---|---|---|
| `id` | readable | insert | A random id. It names the row and says nothing about what is in it. |
| `account_id` | readable | insert | Which mailbox it is sent from. |
| `kind` | readable | insert | Whether this is a message to send, a draft, or a message to put back. |
| `draft` | sealed | insert | Sender, recipients, subject, text and reply headers of the message. `outbox.draft`, json |
| `raw_source` | sealed | insert | A whole message to put back as it was. `message.raw_source`, bytes |
| `target_folder_id` | readable | insert | Which folder a message is put back into. |
| `internal_date` | readable | insert | The arrival date a message put back keeps. |
| `replaces_message_id` | readable | insert | Which earlier draft this one replaces. |
| `status` | readable | read | Whether it is waiting, being sent, sent or given up. |
| `error` | sealed | read | The server's or the service's own error message, in full. `outbox.error`, text |
| `error_class` | readable | read | The kind of failure (sign-in refused, host unreachable, ...), so that whoever runs the server can see what is wrong without reading the server's message. |
| `attempts` | readable | read | How often sending was tried. |
| `max_attempts` | readable | insert | How often it may be tried. |
| `next_retry_at` | readable | read | When it is tried next. |
| `sent_message_id` | sealed | read | The Message-ID header the message was sent with. `message.message_id`, text |
| `sent_msg_key` | hash | read | Of the sent message, `message.msg_key`. The fingerprint the sent message will have in the mailbox, so that it can be found there. |
| `sent_at` | readable | read | When it was sent. |
| `cleared_at` | readable | read | When the content of a finished entry was removed. The row stays, so that nothing is sent twice. |
| `created_at` | readable | read | When the row was written. |
| `updated_at` | readable | read | When the row last changed. |

- `draft` is `{"from", "to", "cc", "bcc", "subject", "body_text", "body_html", "in_reply_to", "references", "flags"}`,
  every member optional. For `send` and `draft` PostIMAP composes the message once, sends
  it (`send`), and appends the same bytes to the Sent or Drafts folder unless the server
  filed its own copy.
- `kind = 'append'` composes and sends nothing: `raw_source` is appended to
  `target_folder_id` with `draft.flags` (IMAP flags and keywords in one list) and
  `internal_date`.
- `status` goes `pending`, `processing`, then `sent`, `failed` (retried with backoff) or
  `dead`. `sent` means done for every kind. A row is not attempted while its account has
  no working connection or is locked.
- **A `send` never goes out twice.** `sent_message_id` and `sent_msg_key` are written just
  before the mail server is given the end of the message, `sent_at` when the server has
  accepted it. A row that has the first and lacks the second, after a restart or a broken
  connection in that moment, may have been sent: PostIMAP looks for the message in the Sent
  folder and, not finding it, ends the row as `dead` with the class `unconfirmed` and does
  not send it again. The notification carries the draft's subject and recipients; a person
  decides whether to send once more, as a new row.
- A `sent` row can have a notification too. `recipients`: the server took the message and
  refused some of its recipients, who will not get it; `detail.to` names them. `sent_copy`: the
  message went out and its copy could not be put into the Sent folder.
- `sent_msg_key` is the `msg_key` the message has in `messages` once it syncs back.
- `replaces_message_id` names a message this row supersedes; it is removed after the
  replacement is on the server.
- **A finished row is emptied and stays.** `retention.clear_outbox_after_days` after it ended as
  `sent` or `dead`, `draft`, `raw_source` and its attachments go and `cleared_at` is set. Its
  status, class and `sent_message_id` remain for good, so a consumer can always tell what became
  of something it asked for, and never has to send again to be sure. A row with a notification
  that is not acknowledged keeps everything, however old: its text may be in no other place.

### `outbox_attachments`

| column | form | consumer | holds |
|---|---|---|---|
| `id` | readable | insert | A random id. It names the row and says nothing about what is in it. |
| `outbox_id` | readable | insert | Which message the file goes with. |
| `meta` | sealed | insert | File name, kind of file and, for a picture inside the text, its name there. `outbox_attachment.meta`, json |
| `data` | sealed | insert | The file. `attachment.data`, bytes |

`meta` is `{"filename", "content_type", "content_id"}`. With a `content_id` the file is
embedded and `cid:<content_id>` in `body_html` refers to it.

### `sign_in_probes`

| column | form | consumer | holds |
|---|---|---|---|
| `id` | readable | insert | A random id. It names the row and says nothing about what is in it. |
| `key_holder_id` | readable | insert | Whose test it is. |
| `key_id` | readable | insert | A random name saying which key opens the request. |
| `wrap_id` | readable | insert | The name under which that key was locked; built from ids. |
| `wrapped` | wrapped | insert | The key the request is encrypted with, itself encrypted with the person's key. |
| `request` | sealed | insert | The addresses, user names and passwords to test. Removed as soon as the test starts. `probe.request`, json, probe key |
| `status` | readable | read | Whether the test is waiting, running or done. |
| `imap_result` | readable | read | Whether receiving mail worked. |
| `imap_error` | sealed | read | The server's or the service's own error message, in full. `probe.error`, text, probe key |
| `imap_error_class` | readable | read | The kind of failure (sign-in refused, host unreachable, ...), so that whoever runs the server can see what is wrong without reading the server's message. |
| `smtp_result` | readable | read | Whether sending mail worked. |
| `smtp_error` | sealed | read | The server's or the service's own error message, in full. `probe.error`, text, probe key |
| `smtp_error_class` | readable | read | The kind of failure (sign-in refused, host unreachable, ...), so that whoever runs the server can see what is wrong without reading the server's message. |
| `dav_result` | readable | read | Whether calendars and contacts worked. |
| `dav_error` | sealed | read | The server's or the service's own error message, in full. `probe.error`, text, probe key |
| `dav_error_class` | readable | read | The kind of failure (sign-in refused, host unreachable, ...), so that whoever runs the server can see what is wrong without reading the server's message. |
| `created_at` | readable | read | When the row was written. |
| `started_at` | readable | read | When the test started. |
| `finished_at` | readable | read | When it finished. |

The consumer may delete rows.

A test of credentials before an account exists. The consumer makes a one-off seal key,
stores it wrapped in the row, and seals `request` with it:
`{"imap": {"host", "port", "user", "password"} | null, "smtp": {...} | null, "dav": {"url", "username", "password"} | null}`.
PostIMAP removes `request` when it starts the test and writes a result per part: `ok`, or
`failed` with a sealed error and its class. From the start of a test until its result, and
for good when PostIMAP was restarted in between, a part reads `interrupted`, without an
error. While the person is locked the row stays `pending`; it is deleted unrun once it is
older than `probe.retention_seconds`. The channel `postimap_probes` carries
`{"v": 2, "id", "status"}` on insert and when the row is `done`.

## The journal

Every change a consumer might care about writes one line into `journal`, in the
transaction that makes the change, and sends the same line as JSON on the channel
`postimap_events`. A line says what changed and never what it changed to.

| column | form | consumer | holds |
|---|---|---|---|
| `seq` | readable | read | A running number. |
| `xid` | readable | read | The number of the database transaction that wrote the line; it is what lets readers miss none. |
| `tag` | readable | read | A random number by which a reader recognises its place after the database was restored. |
| `at` | readable | read | When the change happened. |
| `account_id` | readable | read | Which account changed. |
| `type` | readable | read | What kind of thing changed: message, folder, event, contact. |
| `op` | readable | read | Whether it was added, changed or removed. |
| `row_id` | readable | read | The id of what changed. |
| `container_id` | readable | read | The folder, calendar or address book it is in. |
| `old_container_id` | readable | read | Where it was before, when it was moved. |
| `msg_key` | hash | read | Of the message, `message.msg_key`. The message's fingerprint, the same as in the list of messages. |
| `changed` | readable | read | Which fields changed, by name: read mark, folder, tags. |
| `origin` | readable | read | Whether the change came from the mail server or from this application. |
| `replay` | readable | read | Whether the line is about mail that was copied again after the mail server renumbered a folder. |

```json
{"v": 2, "seq": 4117, "xid": 90233, "type": "message", "op": "update", "id": "9f2b...",
 "account_id": "1a3c...", "container_id": "77e1...", "origin": "app", "changed": ["is_seen"]}
```

| `type` | `op` | `container_id` | `changed` is a subset of |
|---|---|---|---|
| `account` | `insert`, `update`, `delete` | | `is_active`, `state`, `name`, `connection` |
| `folder` | `insert`, `update`, `delete`, `sync_complete` | the folder | `imap_name`, `display_name`, `special_use`, `deleted_at`, `backfill_total` |
| `message` | `insert`, `update`, `delete` | its folder; `old_container_id` on a move | `is_seen`, `is_flagged`, `is_answered`, `is_draft`, `is_deleted`, `keywords`, `folder_id`, `imap_uid`, `expunged_at`, `envelope`, `received_at` |
| `outbox` | `insert`, `update`, `delete` | | `status` |
| `notification` | `insert` | the folder | |
| `dav_account` | `insert`, `update`, `delete` | | `is_active`, `state`, `name`, `connection` |
| `dav_collection` | `insert`, `update`, `delete`, `sync_complete` | the collection | `display_name`, `color`, `deleted_at`, `sync_error`, `read_only`, `backfill_total` |
| `dav_object` | `insert`, `update`, `delete` | its collection; `old_container_id` on a move | `data`, `collection_id`, `deleted_at`, `etag`, `envelope`, `dtstart`, `dtend`, `status` |
| `dav_notification` | `insert` | the collection | |

- `account_id` is the mail account's id or the DAV account's id.
- `origin` is `sync` when PostIMAP made the write and `app` when a consumer did.
- The NOTIFY payload also carries `backfill: true` on `sync_complete`, and `action`,
  `error_class` and `message_id` or `object_id` on a notification. Internal bookkeeping
  (`uidnext`, counts, `last_synced_at`, sync tokens) writes no line.
- **A first sync is silent.** While a folder or collection is synced for the first time
  its rows write no lines; one `sync_complete` line follows. Deleting a folder expunges
  its messages without a line each.
- **`replay`** is true on lines about mail PostIMAP mirrors again after the server
  renumbered a folder, and on the lines removing its earlier rows. Such mail is not new: a
  consumer indexes it and does not announce it or act on it again. Mail that arrived in the
  meantime has `replay` false.
- Writes queued for a folder the server renumbered are given up on, each with its
  notification (class `conflict`): the number they name may be another message's now.
- **Deleting an account** removes its lines and leaves one `account`/`delete` line.

### Reading it

A consumer keeps a position `(xid, seq)` per account and per purpose, and reads:

```sql
SELECT * FROM journal_after($account, $xid, $seq, 200);
```

The lines come back in the order of `(xid, seq)`, and only those whose transaction number
is below every transaction still running. Both parts matter. `seq` alone is not an order
a reader can follow: a transaction that took its number earlier can commit its line later,
and a reader that had passed that number would never see it. Do not read the table with
`seq > $last`.

- The position to store is the `(xid, seq)` of the last line handled, with its `tag`.
- A line becomes readable when every transaction that started before it has ended. So a
  NOTIFY can arrive a moment before its line is readable: read again shortly after a
  wake-up that brought nothing, and on a timer.
- **No transaction that has written anything may stay open across a network call**, in
  either service: while it is open, nobody's journal moves.
- `SELECT * FROM journal_now()` is a position after every readable line, for a reader that
  starts with what comes next.
- `SELECT journal_cursor_state($account, $xid, $seq, $tag)` answers `current`, `gap` or
  `stale`. `gap`: lines after the position were removed by age (`retention.journal_days`).
  `stale`: the position is not one of this database, as after a restore from a backup. In
  both cases the reader compares its own state with the tables and starts from
  `journal_now()`. After a dump was loaded into another database server, PostIMAP begins
  the journal afresh at its next start, and every earlier position answers one of the two.

### `journal_floors`

| column | form | consumer | holds |
|---|---|---|---|
| `account_id` | readable | read | Which account. |
| `xid` | readable | read | Position of the last line cleared. |
| `seq` | readable | read | Position of the last line cleared. |

## Commands

```sql
SELECT pg_notify('postimap_commands', '{"v":2,"action":"sync","account_id":"1a3c..."}');
```

`sync` starts an incremental sync of that mail or DAV account at once.

## Threading

`messages.thread_id` is assigned at insert. PostIMAP hashes the message's `references`
(nearest first) and `in_reply_to` and looks each up against
`(account_id, message_id_hash)`; a match joins that thread, none starts a new one, and a
message connecting two threads moves the newer one onto the older. There is no fallback
by subject. A thread id can occur in two accounts.

## Worked examples

`$sealed(...)` and `$hash(...)` stand for a value the consumer sealed or hashed with the
account's keys in the domain of the column.

```sql
-- add an account
INSERT INTO accounts (id, key_holder_id, name, connection) VALUES ($1, $2, $sealed(name), $sealed(connection));
INSERT INTO account_keys (account_id, purpose, key_id, wrap_id, wrapped)
VALUES ($1, 'seal', $key_id, $wrap_id_seal, $wrapped_seal), ($1, 'lookup', NULL, $wrap_id_lookup, $wrapped_lookup);

-- mark read
UPDATE messages SET is_seen = true WHERE id = $1;

-- move; imap_uid IS NULL means the move has not landed yet
UPDATE messages SET folder_id = $2, imap_uid = NULL WHERE id = $1;

-- delete
UPDATE messages SET expunged_at = now() WHERE id = $1;

-- set the keywords
UPDATE messages SET keywords = $sealed(["Reise"]), keywords_hashes = ARRAY[$hash("Reise")] WHERE id = $1;

-- find a message by its Message-ID
SELECT id FROM messages WHERE account_id = $1 AND message_id_hash = $hash("<id@host>");

-- create a folder
INSERT INTO folders (account_id, imap_name, imap_name_hash) VALUES ($1, $sealed("Archive/2026"), $hash("Archive/2026"))
RETURNING id;

-- send
INSERT INTO outbox (id, account_id, kind, draft) VALUES ($1, $2, 'send', $sealed(draft));
INSERT INTO outbox_attachments (outbox_id, meta, data) VALUES ($1, $sealed(meta), $sealed(bytes));

-- put a message back onto the server as it was
INSERT INTO outbox (account_id, kind, raw_source, target_folder_id, internal_date, draft)
VALUES ($1, 'append', $sealed(bytes), $2, $3, $sealed({"flags": ["\\Seen"]}));
```

- Several writes to one message before the queue drains are applied in order and collapse
  to their net effect. A batch is not atomic: each operation succeeds or fails against the
  server by itself, and each failure gets its own `sync_notifications` row.
- A move made in another mail client arrives as an expunge in the source folder and an
  insert in the destination with the same `msg_key`.
- An outbound write that fails for good leaves the consumer's value in the row until
  PostIMAP has put the mirror right (`reverted_at`).

## Calendars and contacts

CalDAV calendars and CardDAV address books are mirrored the same way, in their own tables.
The unit is the whole resource: `dav_objects.data` is the iCalendar or vCard text the
server holds, read, edited and written back as a whole. Recurrence is not expanded.

### `dav_accounts`

| column | form | consumer | holds |
|---|---|---|---|
| `id` | readable | insert | A random id. It names the row and says nothing about what is in it. |
| `key_holder_id` | readable | insert | Whose keys open this account. |
| `name` | sealed | insert, update | The name the person gave the account. `dav_account.name`, text |
| `connection` | sealed | insert, update | Server address, user name and password. `dav_account.connection`, json |
| `is_active` | readable | insert, update | Whether the account is being synced or was paused. |
| `state` | readable | read | Whether the account is syncing, waiting for its person to unlock, or failing. |
| `state_error` | sealed | read | The server's or the service's own error message, in full. `dav_account.state_error`, text |
| `state_error_class` | readable | read | The kind of failure (sign-in refused, host unreachable, ...), so that whoever runs the server can see what is wrong without reading the server's message. |
| `error_count` | readable | read | How many attempts in a row have failed. |
| `discovered` | sealed | read | The addresses on the server where this person's calendars and address books are. `dav_account.discovered`, json |
| `has_calendars` | readable | read | Whether the server offers calendars. |
| `has_addressbooks` | readable | read | Whether the server offers address books. |
| `last_polled_at` | readable | read | When the server was last asked for changes. |
| `waiting_since` | readable | read | Since when something entered here has been waiting for the server. Empty while the server answers. |
| `created_at` | readable | read | When the row was written. |
| `updated_at` | readable | read | When the row last changed. |

The consumer may delete rows.

`connection` is `{"url", "username", "password"}`; `url` is where discovery starts.
`discovered` is `{"principal_url", "calendar_home_url", "addressbook_home_url"}`. Each
account polls every `dav.poll_seconds`; the `sync` command wakes it early.

While the server does not answer for an account (it is away, in maintenance, or refuses the
password), `state` is `error` and the connection is tried again with pauses that grow to five
minutes. What a consumer wrote waits for as long as that takes: it is neither tried nor given
up. `waiting_since` is when the oldest write that waits was made, brought up to date with each
try.

### `dav_collections`

| column | form | consumer | holds |
|---|---|---|---|
| `id` | readable | insert | A random id. It names the row and says nothing about what is in it. |
| `account_id` | readable | insert | Which account it belongs to. |
| `kind` | readable | insert | Calendar or address book. |
| `href` | sealed | read | Its address on the server. `dav_collection.href`, text |
| `href_hash` | hash | read | Of href, `dav_collection.href`. Shows only whether two rows of one account hold the same address on the server; the value itself cannot be worked out from it. |
| `slug` | sealed | insert | The last part of its address, chosen when it was created. `dav_collection.slug`, text |
| `display_name` | sealed | insert, update | Its name. `dav_collection.display_name`, text |
| `color` | readable | insert, update | The colour it is drawn in, `#` and 3 to 8 hex digits. A server's colour of another form is NULL. |
| `description` | sealed | insert, update | Its description. `dav_collection.description`, text |
| `supported_components` | readable | read | Whether it holds events, tasks or journal entries. |
| `read_only` | readable | read | Whether the server allows changes. |
| `sync_tier` | readable | read | Which of three methods the server allows for fetching changes. |
| `sync_token` | readable | read | A marker the server hands out to say what has changed since. Servers make it up. |
| `ctag` | readable | read | A marker the server changes whenever anything in the calendar or address book changes. |
| `initial_sync_done` | readable | read | Whether its first full copy has finished. |
| `backfill_total` | readable | read | How many entries it held when its first copy started. |
| `total_count` | readable | read | How many entries it holds. |
| `last_synced_at` | readable | read | When it was last compared with the server. |
| `last_full_reconcile_at` | readable | read | When it was last compared entry by entry. |
| `sync_error` | sealed | read | The server's or the service's own error message, in full. `dav_collection.sync_error`, text |
| `sync_error_class` | readable | read | The kind of failure (sign-in refused, host unreachable, ...), so that whoever runs the server can see what is wrong without reading the server's message. |
| `deleted_at` | readable | update | When it was removed. |
| `created_at` | readable | read | When the row was written. |
| `updated_at` | readable | read | When the row last changed. |

Inserting a row creates the calendar or address book at `<home>/<slug>/`; `href` is NULL
until it exists. `display_name`, `color` and `description` are the server's own
properties, sent with `PROPPATCH`. Setting `deleted_at` destroys the collection with every
object in it. No row delete, no re-parenting, no change of `slug`.

### `dav_objects`

| column | form | consumer | holds |
|---|---|---|---|
| `id` | readable | insert | A random id. It names the row and says nothing about what is in it. |
| `account_id` | readable | insert | Which account it belongs to. |
| `collection_id` | readable | insert, update | Which calendar or address book it is in. |
| `kind` | readable | read | Calendar entry or contact. |
| `href` | sealed | read | Its address on the server. `dav_object.href`, text |
| `href_hash` | hash | read | Of href, `dav_object.href`. Shows only whether two rows of one account hold the same address on the server; the value itself cannot be worked out from it. |
| `etag` | readable | read | A marker the server changes whenever the entry changes. Empty while a change is on its way to the server. |
| `data` | sealed | insert, update | The whole event or contact, as the server holds it. `dav_object.data`, text |
| `data_digest` | digest | insert, update | Of data, `dav_object.data`. Shows only whether an entry's content changed, so that saving the same content again does nothing. |
| `uid_hash` | hash | read | Of the UID inside data, `dav_object.uid`. Shows only whether two rows of one account are the same event or contact; an invitation is matched to its event by it. |
| `envelope` | sealed | read | What a list shows: title or name, time zone, organizer, guests, e-mail addresses. `dav_object.envelope`, json |
| `component` | readable | read | Event, task, journal entry or contact. |
| `dtstart` | readable | read | When an event starts. The calendar asks the database for a week or a month. |
| `dtend` | readable | read | When an event ends. |
| `all_day` | readable | read | Whether the event lasts whole days. |
| `is_recurring` | readable | read | Whether the event repeats. |
| `has_exceptions` | readable | read | Whether single dates of a repeating event were changed. |
| `is_group` | readable | read | Whether a contact is a group of contacts. |
| `status` | readable | read | Whether an event is confirmed, tentative or cancelled. |
| `sequence` | readable | read | How often the organizer has changed the event. |
| `last_modified` | readable | read | When the entry was last changed, as it says itself. |
| `size_bytes` | readable | read | How large the entry is. |
| `deleted_at` | readable | update | When it was removed. |
| `created_at` | readable | read | When the row was written. |
| `updated_at` | readable | read | When the row last changed. |

- `envelope` is `{"uid", "summary", "tz", "organizer", "attendees", "emails"}`: `summary` is an
  event's title or a contact's formatted name, `tz` the time zone name of `DTSTART`,
  `attendees` a list of `{"email", "cn", "partstat", "role", "rsvp"}`, `emails` a contact's
  addresses. PostIMAP writes it, with the readable columns beside it, when it mirrors the
  resource and again after a consumer's write has landed.
- A consumer inserts `data` with `data_digest`, updates them together, changes
  `collection_id` to move, and sets `deleted_at` to delete.
- **`etag IS NULL` means a create or a move is pending.**
- One resource per UID per collection. To find an event by its UID, hash the UID in the
  domain `dav_object.uid` and look up `(account_id, uid_hash)`.
- Every `PUT` and `DELETE` is conditional on the stored `etag`. If the server holds a newer
  version it wins: PostIMAP reads the server's copy over the row and writes a
  `dav_notifications` row with `reverted_at` set.
- Do not store `METHOD`. A consumer that sends its own invitations writes
  `SCHEDULE-AGENT=CLIENT` on the `ATTENDEE` lines, or a server with a scheduling engine
  mails the guests as well.

### `dav_notifications`

| column | form | consumer | holds |
|---|---|---|---|
| `id` | readable | read | A running number. |
| `account_id` | readable | read | Which account. |
| `collection_id` | readable | read | Which calendar or address book. |
| `object_id` | readable | read | Which entry. |
| `error` | sealed | read | The server's or the service's own error message, in full. `dav_notification.error`, text |
| `detail` | sealed | read | What was attempted. `dav_notification.detail`, json |
| `action` | readable | read | What could not be done: mark, move, delete, send, save a draft. |
| `error_class` | readable | read | The kind of failure (sign-in refused, host unreachable, ...), so that whoever runs the server can see what is wrong without reading the server's message. |
| `acknowledged_at` | readable | update | When the person dismissed the notice. |
| `reverted_at` | readable | read | When the local copy was put back to what the server holds. |
| `created_at` | readable | read | When the row was written. |

One row per write the server refused for good while it was answering otherwise. `detail` is
`{"attempted", "attempts", "summary"}`; `summary` is the event's title, the contact's name or
the collection's name as the consumer wrote it. A refused object stays in `dav_objects` with the
consumer's `data`, also one the server never had: writing `data` once more, changed or not,
queues a new attempt.
Two exceptions: with `reverted_at` set the server's version is in the row, and a new object
whose UID the server holds already is removed, the server's own being mirrored beside it.

### `dav_sync_queue`

| column | form | consumer | holds |
|---|---|---|---|
| `id` | readable | none | A running number. |
| `account_id` | readable | none | Which account. |
| `collection_id` | readable | none | Which calendar or address book. |
| `object_id` | readable | none | Which entry. |
| `action` | readable | none | What is to be done: save, move, delete, create or delete a calendar, rename it. |
| `payload` | readable | none | What the action needs: ids, the server's change markers, a colour. Names and addresses are in it only in their encrypted form. |
| `error` | sealed | none | The server's or the service's own error message, in full. `dav_sync_queue.error`, text |
| `status` | readable | none | Whether the work is waiting, running, done or given up. |
| `attempts` | readable | none | How often it was tried. |
| `max_attempts` | readable | none | How often it may be tried. |
| `error_class` | readable | none | The kind of failure (sign-in refused, host unreachable, ...), so that whoever runs the server can see what is wrong without reading the server's message. |
| `created_at` | readable | none | When the row was written. |
| `processed_at` | readable | none | When it was done. |
| `next_retry_at` | readable | none | When it is tried next. |

Internal, as [`sync_queue`](#sync_queue) is.

```sql
INSERT INTO dav_accounts (id, key_holder_id, name, connection) VALUES ($1, $2, $sealed(name), $sealed(connection));
INSERT INTO dav_collections (account_id, kind, slug, display_name, color)
VALUES ($1, 'calendar', $sealed("work"), $sealed("Work"), '#0082C9FF');
INSERT INTO dav_objects (account_id, collection_id, data, data_digest) VALUES ($1, $2, $sealed(ics), $digest(ics));
UPDATE dav_objects SET data = $sealed(ics), data_digest = $digest(ics) WHERE id = $1;
UPDATE dav_objects SET collection_id = $2 WHERE id = $1;
UPDATE dav_objects SET deleted_at = now() WHERE id = $1;
```

## Removing an account or a person

- An account: `DELETE FROM accounts` or `DELETE FROM dav_accounts`. Its folders, messages,
  attachments, queues, notifications, keys and journal lines go with it.
- A person: delete their accounts, then `DELETE FROM key_holders`. A key holder that still
  has an account cannot be deleted.
