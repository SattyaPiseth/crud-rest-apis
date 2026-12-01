# Disposable PostgreSQL 18 acceptance database

## Stage A only

This is a non-deployed example for a fresh, isolated Phase 3 acceptance
database. Do not start it, apply migrations, provision roles, create fixtures,
or connect to a database during Stage A. Stage B requires separate explicit
authorization, a unique approved volume name, the inputs in
`docs/operations/kafka-acceptance.md`, and the exact approved application SHA.
Never reuse the root Compose PostgreSQL service/volume or the retained Phase 2
volume.

## Image, data path, network, and credentials

The official registry tag was checked on 2026-11-30. Compose pins the
multi-platform manifest for `postgres:18.7-trixie`:

```text
postgres:18.7-trixie@sha256:64c8b0d31e4ab6ea665e8426ea406a94bf52de3c05b3a4a8bf713704eefa9328
```

The registry reported `linux/amd64` manifest
`sha256:32f5fdbf4d27ebe0d4552313126a593400f40b21bff207e43617b2305838bce3`
and `linux/arm64` manifest
`sha256:a86f3436d25922261becd750696f3d8212ee14164b87793f408c85011cad3b5a`.
Re-verify the registry digest and approved host architecture before Stage B.

PostgreSQL 18's official image uses `PGDATA=/var/lib/postgresql/18/docker`
and declares the parent volume `/var/lib/postgresql`. Compose follows that
layout. The named volume name is a required operator input, not a hard-coded
shared default. Before deployment, verify it is a new acceptance-only volume;
if it already exists or contains data, stop and inspect it rather than
reinitializing, deleting, or reusing it. The data volume is persistent and
must not be removed by ordinary teardown.

The service uses a project-specific bridge network and publishes PostgreSQL
only on the operator-approved private host address and port. The host/cloud
firewall must allow that port only from the approved Spring runner, DBA/migration
source, and any explicitly approved monitoring path. No public address or
general-purpose runner subnet is allowed. `pg_hba.conf.example` rejects all
non-TLS TCP connections and allows TLS/SCRAM only for named roles and approved
source CIDRs. Compose enables TLS, requires TLS 1.2 or newer, and sets password
encryption to SCRAM-SHA-256. The runner must use JDBC `sslmode=verify-full` with
the approved CA and the database DNS name in the server certificate SAN.

The bootstrap administrator password, rendered `pg_hba.conf`, and server
key/certificate are supplied from an approved protected file directory mounted
read-only at `/run/postgres-protected`; Compose references file paths only and
no password, certificate, or private-key contents are tracked.
That directory contains `bootstrap-password`, `pg_hba.conf`, `server.crt`, and
`server.key`. The private key must be readable by the PostgreSQL process and
satisfy PostgreSQL's private-key permission requirements (normally mode
`0600`, owned by the container's `postgres` user). Verify UID/GID and ownership
before Stage B; do not make secret or data paths world-writable.
`POSTGRES_PASSWORD_FILE` keeps the
bootstrap password value out of Compose environment and source files.

`POSTGRES_DB=crud_rest_apis` is intentional: both existing least-privilege
provisioning scripts grant `CONNECT` to that fixed database name. This name is
used only inside the new disposable instance; it does not refer to or connect
to the existing root Compose database. The bootstrap user is a privileged
initialization identity, not an application runtime account.

## Stage B database preparation — gated procedure

No step below is authorized by this document. Only after explicit Stage B
approval and confirmation that the selected database and volume are isolated:

1. Render and review `pg_hba.conf.example` outside Git with the exact runner,
   migration, and DBA CIDRs and role names. Mount it read-only. Verify the TLS
   certificate chain, DNS SAN, server-key ownership, SCRAM auth, private bind
   address, and effective firewall rules.
2. Start this Compose project only on the approved dedicated PostgreSQL host.
   A healthy `pg_isready` result means only that the local server accepts a
   socket connection; it is not proof of TLS, remote authentication, database
   grants, migrations, RLS, or tenant isolation.
3. Use a separately approved migration owner/role and migration procedure to
   apply the repository migrations through V5 to `crud_rest_apis`. Application
   startup must not run migrations: `spring.flyway.enabled` remains false and
   `spring.sql.init.mode` remains `never`.
4. Only after V5, provision the worker role with
   `docker/postgres/provision-outbox-worker.sql` and the receipt role with
   `docker/postgres/provision-outbox-consumer.sql`, using the corresponding
   secret-manager-backed environment inputs (`OUTBOX_DB_PASSWORD` and
   `OUTBOX_CONSUMER_DB_PASSWORD`) for the authorized `psql` session. Do not put
   these values in command arguments, shell history, source files, or logs.
5. Use the existing `crud_outbox` and `crud_event_consumer` roles exactly as
   provisioned. The worker role has only reviewed outbox lifecycle access; the
   receipt consumer has `SELECT`/`INSERT` only on `app.processed_event`, no
   membership/inheritance/BYPASSRLS, and must not own that table. Do not grant
   either restricted role DDL, unrelated-table privileges, or broad role
   membership. The domain/application runtime identity and migration owner are
   separate operator-provisioned roles; their names and grants are not guessed
   here.
6. Verify migrations, forced RLS, role flags, table ownership, grants, tenant
   context, and pool-reuse isolation with synthetic tenant fixtures. The
   application's startup role checks are an additional fail-closed check, not
   a substitute for reviewed database evidence or negative cross-tenant tests.

Do not use the bootstrap superuser as the Spring datasource, `crud_outbox`, or
`crud_event_consumer` identity. Preserve the existing forced RLS policies and
do not alter migrations for this acceptance setup.

## Offline validation, teardown, and evidence

An operator can render Compose without starting a service:

```text
docker compose --env-file <APPROVED_POSTGRES_NODE_ENV_FILE> -f compose.yaml config
```

The external environment file may contain only approved resource limits,
private bind address/port, protected file paths, and a unique named-volume
identifier; no passwords or private-key contents. Confirm the image digest,
private-only published port, project-specific network, named persistent volume,
PostgreSQL 18 data path, read-only HBA/secret mounts, TLS settings, and bounded
logs. Do not run `up`, `run`, `pull`, `down`, migrations, `psql`, or any database
command during Stage A.

After authorized Stage B use, preserve sanitized test/evidence records first.
`docker compose down` without `-v` preserves the named volume, but no teardown
is authorized by this Stage A plan. Never use `down -v`, `docker volume rm`, or
any data deletion/reinitialization unless a separate explicit teardown approval
identifies that exact acceptance volume. Record its full name and owner in the
evidence/asset ledger.

Record the image digest, host/Compose versions, volume name, migration version,
TLS result, HBA rules, exact database roles/grants, RLS negative tests, synthetic
fixture identifiers (redacted), and the exact application SHA. Never record
passwords, server private keys, live tenant data, raw payloads, or sensitive
database error bodies.

## Stage A offline validation record

- The Docker Hub API returned the pinned `postgres:18.7-trixie` index digest
  and the amd64/arm64 manifests listed above; tag metadata was updated
  2026-11-26.
- `docker compose config` completed with Docker Compose 5.7.0 using temporary,
  non-secret resource/path values and a validation-only volume name. It did not
  contact a Docker daemon, create a volume/path, pull an image, or start a
  service. Output retained the digest, private-only bind address, project
  network, PG18 data path, read-only protected-files mount, TLS parameters, and
  healthcheck.
- The HBA rules and application property names were manually cross-checked
  against the existing provisioning SQL and source settings. The HBA example
  and Spring YAML contain unresolved placeholders and were not applied to or
  parsed by a PostgreSQL/Spring process. No migration, role, fixture, or
  database operation was performed.
- The Spring example sets `app.api.enabled`, `app.outbox.enabled`,
  `app.outbox.kafka.enabled`, and `app.outbox.consumer.enabled` to `false`;
  credentials, JDBC endpoints, tenant IDs, topics, and group IDs are external
  references or unresolved operator inputs.

## References

- [Official PostgreSQL Docker image documentation](https://hub.docker.com/_/postgres)
- [Docker Hub metadata for `postgres:18.7-trixie`](https://hub.docker.com/v2/repositories/library/postgres/tags/18.7-trixie)
- [PostgreSQL 18 authentication configuration](https://www.postgresql.org/docs/18/auth-pg-hba-conf.html)
- [PostgreSQL 18 SSL support](https://www.postgresql.org/docs/18/ssl-tcp.html)