# PostIMAP Helm Chart

Installs [PostIMAP](https://github.com/frederikberg/postimap), which keeps IMAP mailboxes, calendars
and address books in PostgreSQL, their content encrypted.

## Before you install

Everything in **one namespace**, `mail` here:

- **PostgreSQL**, any version 18, no extensions. The chart does not make it.
  [`examples/cnpg-cluster.yaml`](examples/cnpg-cluster.yaml) is a worked
  [CloudNativePG](https://cloudnative-pg.io/) setup with a role for PostIMAP and one for the consuming
  application.
- **A keeper**, the service that holds people's unlocked keys. The chart of
  [MailVerdict](https://github.com/frederikberg/mail-verdict/tree/main/charts/mail-verdict) installs
  one. To run the two together, take its examples: they fit this chart as they are.
- **A consuming application** that adds accounts and makes their keys. Until then PostIMAP is ready
  and does nothing.

Its migrations run by themselves at every start, before the health port answers.

```bash
helm install postimap oci://ghcr.io/frederikberg/charts/postimap --version <version> \
  --namespace mail -f values-production.yaml
```

[`examples/values-production.yaml`](examples/values-production.yaml) goes with the example database.

## The keeper

PostIMAP asks the keeper for the keys of the accounts it syncs. An account whose person is not
unlocked is `locked`: it waits, is not retried and loses nothing.

- **How it proves itself:** a service-account token mounted for the keeper alone (`keeper.audience`).
  The pod has no token for the Kubernetes API.
- **What the keeper checks:** that the pod is the one this chart made. The chart publishes its pod
  template in the ConfigMap `<fullname>-shape`, key `shapes.json`; the keeper has to be told that name
  (`keeper.syncShape` in the MailVerdict chart, `postimap-shape` by default, which fits a release
  called `postimap`). A sidecar, a variable or a volume added by something else in the cluster makes
  the keeper refuse the pod, and its log names the field.
- **Where the keys go:** the keeper seals them to the public key the pod shows at its own address, on
  `keeper.recipientPort`.

[The keeper on Kubernetes](https://github.com/frederikberg/mail-verdict/blob/main/keeper/docs/kubernetes.md)
explains the check and its limits.

## Why exactly one replica

Each account's connections and sync state live in one process, and two processes would race on the
same mailbox. The schema pins `replicaCount` to `1`, and a release stops the old pod before it starts
the new one: mail arrives a moment later, nothing is lost and nobody is locked.

## Configuration

`config:` is a sparse override of [`config/config.yaml`](../../config/config.yaml), whose comments are
the documentation. `config.database.host` is the one value you have to set. Anything can also be given
as `POSTIMAP_<SECTION>_<KEY>` through `extraEnv`. Every value of the chart, with its default and
reason, is in [`values.yaml`](values.yaml).

- **Database password:** `existingSecret` with the key named in `existingSecretKeys.dbPassword`, or
  `secret.create`, which puts it into Helm's release history. It is the only secret; account passwords
  are encrypted with the account's key, and there is no key to configure.
- **TLS to the database** is on, and a server without it is refused. `databaseTls.caSecret` names the
  CA to check the server with; without it the connection is encrypted and the server is not checked.
- **NetworkPolicy:** the health port is open, the recipient port only to the keeper.
  `networkPolicy.restrictEgress` limits what PostIMAP may reach to the keeper, DNS and
  `networkPolicy.egress`, where your database and mail servers belong.

## Probes

`/healthz` says the process is up, `/readyz` that syncing has started and the database answers.
Neither depends on there being an account or on anybody being unlocked. `startupProbe` allows a long
migration. No probe runs a command: PostIMAP logs every process in its container that it did not
start.

## The consuming application's role

`postimap_app` carries the grants a consumer has, column by column; nobody logs in as it. PostIMAP's
migration makes it if it is missing, which takes `CREATEROLE`; the example makes it beforehand, with
the application's role as a member, so that PostIMAP needs no such right and nothing is left to do
after the first start. [docs/consumer-contract.md](../../docs/consumer-contract.md) is what membership
permits.

## Rendering from the registry

`helm template` and `helm pull` write `Pulled:` and `Digest:` lines to stdout when the chart is an
OCI address, so piping straight into `kubectl apply -f -` fails with `apiVersion not set, kind not
set`. Pull it first, into a folder that exists:

```bash
helm pull oci://ghcr.io/frederikberg/charts/postimap --version <version> -d ./charts
helm template postimap ./charts/postimap-<version>.tgz -f values.yaml | kubectl apply -f -
```
