<p align="center">
  <img src="docs/images/header.jpg" alt="A blue envelope and a teal database joined by two orange arrows, carrying letters, calendar pages and contact cards both ways" width="100%">
</p>

<table>
<tr>
<td width="100">
<img src="docs/logo.png" alt="PostIMAP" width="84">
</td>
<td>
<h1>PostIMAP</h1>
Your mailbox as PostgreSQL tables, in both directions, with its content encrypted.
</td>
</tr>
</table>

[![CI](https://github.com/frederikberg/postimap/actions/workflows/ci.yaml/badge.svg)](https://github.com/frederikberg/postimap/actions/workflows/ci.yaml)
[![Release](https://img.shields.io/github/v/release/frederikberg/postimap)](https://github.com/frederikberg/postimap/releases)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)

PostIMAP mirrors IMAP mailboxes, and CalDAV calendars and CardDAV address books, into PostgreSQL:
every message, body and attachment, kept in sync both ways. Your app reads and writes SQL. Mark a row
read and the mail server sees `\Seen`; new mail arrives and a row appears. PostIMAP handles the
protocols in the background.

What a person would recognise as theirs (subjects, addresses, texts, attachments, folder names,
passwords, events, contacts) is encrypted before it is written, with keys of that person, which open
only through something they hold, or through what the consumer keeps for them. The database shows the shape of a mailbox: how many messages, when, how large, read or not.

## Why

- **IMAP is slow and complex.** It is a 40-year-old protocol with inconsistent server
  implementations. PostIMAP absorbs that so your app doesn't have to.
- **PostgreSQL is the only interface.** No REST API, no SDK. Your app reads and writes SQL, and
  listens on one notification channel. The write contract is enforced with column-level grants,
  so a write outside it fails with `permission denied` instead of silently doing nothing.
- **Full replication.** PostgreSQL always has a complete copy. No on-demand fetching, no lookback
  window, no lazy loading.
- **The database is no place to read mail.** Its administrator, a copy of its disk and a backup see
  ids, dates, sizes and marks, and no content.
- **Bidirectional.** Flags, moves, deletes, new folders, sent mail and drafts go back to the server.
  Changes made in any other mail client come in.

## How it fits together

```
your app  ⇄  PostgreSQL (SQL + LISTEN/NOTIFY)  ⇄  PostIMAP  ⇄  IMAP, SMTP, CalDAV, CardDAV servers
    └──────────────→  keeper (keys, in memory)  ←──────┘
```

Your app and PostIMAP never talk to each other directly; they share a database. Triggers pick up
your app's writes and queue them for the server. PostIMAP writes what it learns from the
server, notes each change in a journal and announces it on the `postimap_events` channel. The server
is authoritative: when in doubt, its state wins. [docs/how-it-works.md](docs/how-it-works.md) has the
detail.

Both encrypt what they write and open what they read, with the same key per account. The
[keeper](https://github.com/frederikberg/mail-verdict/tree/main/keeper) is a small service that holds
people's unlocked keys in memory and hands each side the ones it may have. An account whose keys are
not there is `locked`: it waits, mail stays at the provider, and nothing is lost.

## Using it from your app

What needs no content is plain SQL:

```sql
-- How many unread messages the inbox has.
SELECT count(*) FROM messages m JOIN folders f ON f.id = m.folder_id
WHERE f.special_use = 'inbox' AND NOT m.is_seen AND m.expunged_at IS NULL;

-- Mark one read; PostIMAP tells the mail server.
UPDATE messages SET is_seen = true WHERE id = $1;

-- What changed since the last look, in an order that misses nothing.
SELECT * FROM journal_after($account, $xid, $seq, 200);
LISTEN postimap_events;
```

Content is one sealed value where a program would otherwise read several columns: `messages.envelope`
holds subject, sender, recipients and the first words, `accounts.connection` the servers and the
password, `outbox.draft` a mail to send. Your app seals and opens them, so it needs three things
PostIMAP does not provide:

- a **keeper**, and a way in for each person;
- the **format** of a sealed value and of the keyed hashes, with test vectors:
  [docs/consumer-contract.md](docs/consumer-contract.md#sealed-values);
- an account's **keys**, made when the account is added
  ([Keys](docs/consumer-contract.md#keys)).

The contract is the authoritative reference: every table, exactly which columns a consumer may write,
the journal, and worked SQL for moving, deleting, sending, drafts, folders, calendars and contacts,
and for testing a sign-in before adding an account.
[MailVerdict](https://github.com/frederikberg/mail-verdict) is a complete consumer in Python.

## Run it

### Kubernetes

A Helm chart ships in [`charts/postimap`](charts/postimap) and is published to GHCR as an OCI
artifact on every release:

```bash
helm install postimap oci://ghcr.io/frederikberg/charts/postimap \
  --version <version> -f my-values.yaml
```

PostgreSQL is external by design; the chart does not own a database lifecycle. The keeper comes with
the chart of [MailVerdict](https://github.com/frederikberg/mail-verdict/tree/main/charts/mail-verdict)
and has to run in the same namespace.
[`charts/postimap/examples/cnpg-cluster.yaml`](charts/postimap/examples/cnpg-cluster.yaml) shows a
CloudNativePG cluster with a separate application role, and
[`examples/values-production.yaml`](charts/postimap/examples/values-production.yaml) points the
chart at it. The [chart README](charts/postimap/README.md) covers the rest.

Chart values map onto the same override file the image already reads, so there is no second
configuration mechanism to learn. Run **one replica**: the service holds per-account orchestrator
state and long-lived IMAP IDLE connections, and the chart's schema refuses anything else.

### Containers without a cluster

```bash
cp .prod.env.example .prod.env   # a password for the database
docker compose --env-file .prod.env up -d
```

This starts PostIMAP, one copy of the keeper and PostgreSQL, and makes the secrets the services prove
themselves to the keeper with. Your app joins the same network, mounts the volume `app-secret` at
`/run/keeper` and speaks the
[keeper's protocol](https://github.com/frederikberg/mail-verdict/blob/main/keeper/docs/protocol.md).
To run MailVerdict, take its compose file instead: it has all of this in it.

Health checks: `GET /healthz` (liveness — the process is up) and `GET /readyz` (readiness — the
database is reachable and the orchestrator has started; a fresh deployment with no accounts yet,
one that is mid-retry, or one whose people are all locked, is correctly Ready). Ask from outside the
container: PostIMAP logs any process in it that it did not start.

## Configuration

All defaults and options are in [`config/config.yaml`](config/config.yaml), the single source of
truth for configuration. Three layers merge at startup, highest priority last:

- **`config/config.yaml`** — defaults, bundled in the image
- **`config-custom/config.override.yaml`** — sparse overrides per deployment, mounted at runtime
- **Environment variables** — `${VAR}` placeholder resolution, plus `POSTIMAP_SECTION_KEY`
  overrides (for example `POSTIMAP_DATABASE_HOST`)

Secrets use `${VAR}` placeholders in the YAML, resolved from environment variables at startup:

- `DB_PASSWORD` — PostgreSQL password

There is no key to configure and no setting that turns encryption off. The `keeper` section says
where the keeper is and how PostIMAP proves itself to it: a secret both have as a file, or on
Kubernetes the pod's own token.

## Backups

The database is all there is to back up. It opens with the keys of the people in it and with nothing
you hold, so check that each of them has a way in. A dump may be loaded into another server: PostIMAP
notices at its start that the journal came from elsewhere and begins it afresh, and readers compare
their state with the tables once. Stop every copy of the keeper before going back to an older
database: it refuses versions of a person's key older than the newest it has seen.

## Non-goals

Deliberately out of scope, to keep "dumb mirror plus outbox" the whole product:

- Quota enforcement
- Cross-folder message dedup — a `folder_id` + `imap_uid` row *is* the mirrored object; a server
  that duplicates a message across folders (Gmail's All Mail) gets mirrored faithfully, not
  collapsed
- Search — the database holds nothing it could search in, so an index is the consumer's, encrypted
  like the rest
- POP3, JMAP
- Recurrence expansion and scheduling (iTIP) — a `dav_objects` row is the resource as the server
  stores it, and invitations are the consumer's to send
- Subject-based thread fallback — `thread_id` resolves only via References/In-Reply-To; a consumer
  needing the edge cases that heuristic covers builds it on top of the raw headers, which stay
  available on every row

## Docs

- [docs/consumer-contract.md](docs/consumer-contract.md): the contract a consuming app works
  against — tables, writable columns, notifications, worked examples
- [docs/how-it-works.md](docs/how-it-works.md): change detection, IDLE, the outbound queue, the
  outbox, threading, DAV sync, retention, and the tables
- [docs/development.md](docs/development.md): running the tests, the test layers, the tech stack
- [charts/postimap/README.md](charts/postimap/README.md): the Helm chart

## Built on PostIMAP

[MailVerdict](https://github.com/frederikberg/mail-verdict) is a self-hosted mail client with an AI
layer, and the home of the keeper. It reads and writes mail, calendars and contacts through PostIMAP alone, without a single
IMAP or SMTP import of its own.

## License

[MIT](LICENSE) — Frederik Berg
