# Development

## Running the tests

```bash
npm install
npm run test:unit         # fast, no containers needed
npm test                  # full suite -- spins up PG, Dovecot, Mailpit, Radicale and Toxiproxy via testcontainers
POSTIMAP_TEST_KEEPER_IMAGE=<image> npm run test:keeper   # against the real keeper image, built separately
```

Tests need a container runtime reachable as Docker (Docker itself, or rootless Podman with
`systemctl --user enable --now podman.socket`) — nothing else to start by hand. `npm run lint`
and `npm run typecheck` cover the rest; each test layer has its own script in `package.json`.

### Containers, the network and reuse

Every container-backed layer shares one setup (`tests/setup/global-setup.ts`), which starts
PostgreSQL, Dovecot, Toxiproxy, Mailpit and Radicale through testcontainers. Outside CI the
containers are started with `.withReuse()` and left running, so a run after another starts in
seconds; reuse is keyed off the full container definition, so changing an image tag or an
environment value gets a fresh container.

All networked containers attach to one lasting network with the fixed name `postimap-test`,
created on first use. A run never creates a network of its own, so repeated runs — including
ones that failed or were interrupted — leave `docker network ls` unchanged, and no address
pool fills up. Containers reach each other by their address on that network (the Toxiproxy
upstream points at the mail server's address), not by alias, so a reused container and a
freshly created one find each other regardless of when each was created. The network and the
reused containers are removed together by `npm run test:infra:down`. In CI (`CI=true`) reuse
is off: each project's setup starts its own containers, tears them down when the run ends, and
removes the network when that setup created it.

## Test layers

Eight layers, fastest first:

- **Unit** — UID parsing, change detection (including the QRESYNC/CONDSTORE tiers, mocked), MIME
  parsing, coalescing. No containers.
- **PG Integration** — triggers, NOTIFY, loop guard, crash recovery
- **IMAP Integration** — connect, capabilities (asserts the test server genuinely advertises
  CONDSTORE/QRESYNC), folder discovery, IDLE
- **DAV Integration** — discovery, `sync-collection` with inline data, `MOVE`, conditional `PUT`
  against a real Radicale (hard assertions, never a skip)
- **E2E** — full bidirectional sync with real PG + Dovecot, and with real PG + Radicale for the DAV
  side
- **Chaos** — network partition and slow responses via Toxiproxy
- **Property** — fast-check convergence, idempotency, loop-bounded
- **Keeper** — the service against the real keeper, whose image is built from the `keeper/`
  folder of the public mail-verdict repository: `docker build` that folder, then
  `POSTIMAP_TEST_KEEPER_IMAGE=<image> npm run test:keeper`. Keys arrive through both gates
  (shared secret and Kubernetes token review) and survive an emptied keeper, a changed person
  key and a replaced token; a wrong secret, a foreign pod and an unlisted port get nothing.
  Not part of `npm test`, which runs without the image.

CI runs every layer on every pull request (`.github/workflows/ci.yaml`): the e2e files are
dealt round-robin in size order over four parallel jobs so no job runs longer than about ten
minutes, and a separate job builds the keeper image and runs the keeper suite. Another builds the
production image, starts it with the keeper from `compose.yaml` and waits until it is ready. Chaos and
Property run nightly and on release tags since they're slow and don't gate merges.

## Test helpers

In `tests/setup/`, for the tests that drive the service and interrupt it at exact moments:

- `moment-context.ts` — an account with an IMAP relay, a scripted SMTP server and the person's
  mail program around the service, plus `lock()`/`unlock()` of its keys and `restart()`
- `pause-point.ts` — stops the service at one exact database write until the test releases it
- `service.ts` — the service in-process, its database traffic going through relays so
  `crash()` can cut it off mid-write
- `service-process.ts` — the real service as its own process
- `imap-relay.ts` and `http-relay.ts` — proxies that lose one command or its answer on demand
- `scripted-smtp.ts` — an SMTP server whose replies a test scripts
- `marker-search.ts` — searches tables, notification channels and log output for plaintext
  that should have stayed sealed
- `fake-keeper.ts` — an in-process stand-in for the keeper service
- `fake-kubernetes.ts` — a stand-in Kubernetes API server for the token-review gate
- `real-keeper.ts` — starts the real keeper image and speaks the application's side of its
  protocol

## Tech stack

- **TypeScript** on Node.js 26+ LTS
- **ImapFlow** — production-proven IMAP client (powers EmailEngine)
- **postgres.js** + **pg-listen** — PG driver with LISTEN/NOTIFY
- **Kysely** — type-safe SQL query builder and migrations
- **mailparser** — RFC 2822/MIME parsing, and **nodemailer** to compose outgoing mail (same author
  as ImapFlow)
- **pino** — structured JSON logging
- **tsdav** — WebDAV/CalDAV/CardDAV requests and multistatus parsing, and **ical.js** to parse
  iCalendar and vCard
- **Dovecot** — test IMAP server, and an SMTP submission server that refuses a wrong password ·
  **Mailpit** — test SMTP server · **Radicale** — test CalDAV/CardDAV server
- **Toxiproxy** — network fault injection for chaos tests
