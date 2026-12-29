import { existsSync } from "node:fs";
import { PostgreSqlContainer } from "@testcontainers/postgresql";
import {
  type ContainerRuntimeClient,
  GenericContainer,
  getContainerRuntimeClient,
  type StartedTestContainer,
  Wait,
} from "testcontainers";
import { type ContainerConfig, setManagedContainers } from "./containers.js";
import { env } from "./env.js";

/**
 * One network with a fixed name, shared by every container-backed run on the machine.
 * Created on first use and left in place: the reused containers stay attached to it
 * between runs, so a run never adds a network of its own and none accumulate.
 * `npm run test:infra:down` removes it together with the reused containers.
 */
const SHARED_NETWORK = "postimap-test";

/**
 * Point testcontainers at the rootless podman socket when nothing else already does.
 * Left alone if DOCKER_HOST is set or a real Docker socket exists (e.g. the CI runner's
 * DinD sidecar) — this only fills the gap on a bare podman-only dev machine.
 */
function wirePodmanSocket(): void {
  if (process.env.DOCKER_HOST || existsSync("/var/run/docker.sock")) {
    return;
  }
  const runtimeDir = process.env.XDG_RUNTIME_DIR ?? `/run/user/${process.getuid?.() ?? 1000}`;
  const podmanSocket = `${runtimeDir}/podman/podman.sock`;
  if (!existsSync(podmanSocket)) {
    throw new Error(
      "No container runtime found: DOCKER_HOST is unset, /var/run/docker.sock is missing, and " +
        `no podman socket at ${podmanSocket}. Enable it with: ` +
        "systemctl --user enable --now podman.socket",
    );
  }
  process.env.DOCKER_HOST = `unix://${podmanSocket}`;
}

/**
 * The shared network, created when missing. Answers whether this run created it -- the
 * only case in which a run may remove it again.
 */
async function ensureSharedNetwork(client: ContainerRuntimeClient): Promise<boolean> {
  const handle = client.network.getById(SHARED_NETWORK);
  try {
    await handle.inspect();
    return false;
  } catch {
    // Not there yet -- create it below.
  }
  try {
    await client.network.create({
      Name: SHARED_NETWORK,
      CheckDuplicate: true,
      Driver: "bridge",
      // scripts/test-infra-down.sh removes networks carrying this label.
      Labels: { "org.testcontainers": "true" },
    });
    return true;
  } catch {
    // Another run created it between the inspect and the create.
    await handle.inspect();
    return false;
  }
}

/**
 * Put a started container on the shared network when it is not on it yet -- a reused
 * container keeps the attachments it was created with -- and answer its address there.
 * Containers reach each other by address on this network, not by alias, so a fresh
 * container and a reused one find each other regardless of when each was created.
 */
async function attachToSharedNetwork(
  client: ContainerRuntimeClient,
  container: StartedTestContainer,
): Promise<string> {
  const handle = client.container.getById(container.getId());
  const networks = (await client.container.inspect(handle)).NetworkSettings.Networks;
  if (!networks[SHARED_NETWORK]) {
    await client.container.connectToNetwork(handle, client.network.getById(SHARED_NETWORK), []);
  }
  const attached = (await client.container.inspect(handle)).NetworkSettings.Networks[
    SHARED_NETWORK
  ];
  if (!attached?.IPAddress) {
    throw new Error(`Container ${container.getId()} has no address on network ${SHARED_NETWORK}`);
  }
  return attached.IPAddress;
}

export default async function setup() {
  const isCI = process.env.CI === "true" || process.env.CI === "1";

  wirePodmanSocket();
  // Ryuk needs privileges rootless podman does not grant; reuse (below) keeps local
  // iteration fast without it, and CI runner pods are torn down between jobs anyway.
  process.env.TESTCONTAINERS_RYUK_DISABLED = "true";
  // The mail server's self-signed cert; tell the sync engine to accept it in tests
  process.env.POSTIMAP_IMAP_TLS_REJECT_UNAUTHORIZED = "false";

  const client = await getContainerRuntimeClient();
  const createdNetwork = await ensureSharedNetwork(client);

  let pgContainer = new PostgreSqlContainer("postgres:18-alpine")
    .withDatabase(env.PG_DATABASE)
    .withUsername(env.PG_USER)
    .withPassword(env.PG_PASSWORD);
  if (!isCI) pgContainer = pgContainer.withReuse();
  const startedPg = await pgContainer.start();

  // Any username authenticates with MAIL_PASSWORD and gets its mailbox auto-created on
  // first login — there is no admin API to provision accounts, see mailserver-admin.ts.
  // CONDSTORE and QRESYNC are on by default (verified in imap/capabilities.test.ts).
  let mailContainer = new GenericContainer("dovecot/dovecot:2.4.5")
    .withExposedPorts(31143, 31024, 31587)
    .withEnvironment({ USER_PASSWORD: env.MAIL_PASSWORD })
    .withNetworkMode(SHARED_NETWORK)
    .withWaitStrategy(Wait.forListeningPorts());
  if (!isCI) mailContainer = mailContainer.withReuse();
  const startedMail = await mailContainer.start();

  // No shell in this image, so an exec-based healthcheck can't probe HTTP readiness.
  // Callers poll the API directly instead (see createToxiproxyClient in chaos-helpers.ts).
  let toxiproxyContainer = new GenericContainer("ghcr.io/shopify/toxiproxy:2.12.0")
    .withExposedPorts(8474, 21001, 23001)
    .withNetworkMode(SHARED_NETWORK)
    .withWaitStrategy(Wait.forHttp("/version", 8474));
  if (!isCI) toxiproxyContainer = toxiproxyContainer.withReuse();
  const startedToxiproxy = await toxiproxyContainer.start();

  // SMTP sink for outbox tests: a real SMTP server to send to (proving PostIMAP actually
  // dispatched a message) with an HTTP API to assert on what it received. Accepts any
  // SMTP AUTH by default (MP_SMTP_AUTH_ACCEPT_ANY=1, MP_SMTP_AUTH_ALLOW_INSECURE=1) so
  // an account's smtp_user/smtp_password round-trip through a real AUTH exchange.
  let mailpitContainer = new GenericContainer("axllent/mailpit:v1.28.3")
    .withExposedPorts(1025, 8025)
    .withNetworkMode(SHARED_NETWORK)
    .withWaitStrategy(Wait.forHttp("/readyz", 8025));
  if (!isCI) mailpitContainer = mailpitContainer.withReuse();
  const startedMailpit = await mailpitContainer.start();

  // CalDAV/CardDAV server for DAV tests. Ready in ~3s, no provisioning -- any Basic auth
  // credentials are accepted and the principal is auto-created on first request. "/"
  // redirects to "/.web", which is what makes 302 the ready signal rather than 200.
  let radicaleContainer = new GenericContainer("tomsquest/docker-radicale:3.7.6.0")
    .withExposedPorts(5232)
    .withNetworkMode(SHARED_NETWORK)
    .withWaitStrategy(Wait.forHttp("/", 5232).forStatusCodeMatching((code) => code === 302));
  if (!isCI) radicaleContainer = radicaleContainer.withReuse();
  const startedRadicale = await radicaleContainer.start();

  // Reuse keeps a container on the networks it was created with; put every networked
  // container on the shared one so they reach each other there.
  const mailAddress = await attachToSharedNetwork(client, startedMail);
  await attachToSharedNetwork(client, startedToxiproxy);
  await attachToSharedNetwork(client, startedMailpit);
  await attachToSharedNetwork(client, startedRadicale);

  setManagedContainers({
    pg: startedPg,
    mail: startedMail,
    toxiproxy: startedToxiproxy,
    mailpit: startedMailpit,
    radicale: startedRadicale,
  });

  const config: ContainerConfig = {
    pgHost: startedPg.getHost(),
    pgPort: startedPg.getMappedPort(5432),
    imapHost: startedMail.getHost(),
    imapPort: startedMail.getMappedPort(31143),
    lmtpHost: startedMail.getHost(),
    lmtpPort: startedMail.getMappedPort(31024),
    submissionPort: startedMail.getMappedPort(31587),
    mailpitHost: startedMailpit.getHost(),
    mailpitSmtpPort: startedMailpit.getMappedPort(1025),
    mailpitHttpPort: startedMailpit.getMappedPort(8025),
    radicaleHost: startedRadicale.getHost(),
    radicalePort: startedRadicale.getMappedPort(5232),
  };

  process.env.POSTIMAP_TEST_PG_HOST = config.pgHost;
  process.env.POSTIMAP_TEST_PG_PORT = String(config.pgPort);
  process.env.POSTIMAP_TEST_IMAP_HOST = config.imapHost;
  process.env.POSTIMAP_TEST_IMAP_PORT = String(config.imapPort);
  process.env.POSTIMAP_TEST_LMTP_HOST = config.lmtpHost;
  process.env.POSTIMAP_TEST_LMTP_PORT = String(config.lmtpPort);
  process.env.POSTIMAP_TEST_SUBMISSION_PORT = String(config.submissionPort);
  process.env.POSTIMAP_TEST_MAILPIT_HOST = config.mailpitHost;
  process.env.POSTIMAP_TEST_MAILPIT_SMTP_PORT = String(config.mailpitSmtpPort);
  process.env.POSTIMAP_TEST_MAILPIT_HTTP_PORT = String(config.mailpitHttpPort);
  process.env.POSTIMAP_TEST_RADICALE_HOST = config.radicaleHost;
  process.env.POSTIMAP_TEST_RADICALE_PORT = String(config.radicalePort);
  process.env.POSTIMAP_TEST_TOXIPROXY_HOST = startedToxiproxy.getHost();
  process.env.POSTIMAP_TEST_TOXIPROXY_PORT = String(startedToxiproxy.getMappedPort(8474));
  process.env.POSTIMAP_TEST_TOXIPROXY_IMAP_PORT = String(startedToxiproxy.getMappedPort(21001));
  process.env.POSTIMAP_TEST_TOXIPROXY_SLOW_PORT = String(startedToxiproxy.getMappedPort(23001));
  // Toxiproxy reaches the mail server at its address on the shared container network.
  process.env.POSTIMAP_TEST_TOXIPROXY_IMAP_UPSTREAM = `${mailAddress}:31143`;

  // Reused containers and the shared network stay up for the next local run. In CI (no
  // reuse) Ryuk is disabled too, so tear the containers down explicitly instead of
  // leaking them past the job, and remove the network when this run created it.
  if (isCI) {
    return async () => {
      await startedRadicale.stop();
      await startedToxiproxy.stop();
      await startedMailpit.stop();
      await startedMail.stop();
      await startedPg.stop();
      if (createdNetwork) {
        // Another setup in the same process may still hold the network; the CI runner is
        // ephemeral, so leaving it behind is harmless.
        await client.network.remove(client.network.getById(SHARED_NETWORK)).catch(() => {});
      }
    };
  }
}
