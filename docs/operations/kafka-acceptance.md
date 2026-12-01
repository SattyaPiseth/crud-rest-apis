# Secured Kafka acceptance environment

## Stage A boundary and verified baseline

This document prepares an isolated Kafka 4.1.2 KRaft acceptance environment; it
does not authorize deployment. Stage A consists of repository review, non-secret
configuration preparation, and offline validation only. Do not start containers,
connect to a broker or database, create credentials/certificates/topics/roles/ACLs,
apply migrations, or run fault injection. Stage B requires separate explicit
authorization and a completed operator-input ledger.

At the original Stage A review, the inspected checkout was `main` at
`ee3613fce6b1fbfbba9e71cc99e774426db5a82f`, equal to `origin/main`; only
`.codex/` and `.junie/` were then observed as untracked. This is historical
context, not the current worktree inventory. See the [pre-Stage-B security
readiness report](phase3-pre-stage-b-security-readiness.md) for the latest
local verification revision and status. Keep `.codex/` and `.junie/` out of
application commits.

`application.yaml` keeps `app.outbox.enabled`, `app.outbox.kafka.enabled`, and
`app.outbox.consumer.enabled` false. The root `compose.yaml` owns an existing
PostgreSQL database and persistent volume and is not an acceptance environment.
Never reuse or modify it for this work.

The Phase 3 contract remains the existing outbox worker, Kafka publisher, and
receipt-only consumer: only a confirmed broker send can produce an acknowledged
publication outcome; the current fenced claim must still finalize successfully;
the consumer commits a tenant-scoped receipt before ordered offset progression.
Delivery is at least once, not end-to-end exactly once. Source routing is the
configured exact `(notification.created, 1)` mapping, and the quarantine topic
and receipt consumer group are separate operator inputs. The application does
not define their concrete names. OpenSpec tasks `1.5` and `2.4` remain unchecked;
local Testcontainers results do not prove secured-broker acceptance.

| Acceptance state | Stage A status |
|---|---|
| Configured | Stage A templates and the opt-in application security guard exist; no live broker or database configuration is verified. |
| Deployed | Not performed. |
| Tested | Local application regression and offline template checks are recorded in the [pre-Stage-B security readiness report](phase3-pre-stage-b-security-readiness.md); no secured broker operation was tested. |
| Passed / failed | Not applicable to broker operations; no secured broker was contacted. |
| Blocked | Stage B is blocked until every required operator input is approved and separate authorization is given. |
| Not verified | TLS/SASL handshakes, effective ACLs, replicated durability, broker acknowledgment, PostgreSQL RLS on the acceptance instance, and recovery. |

## Topology and failure model

Use three dedicated Ubuntu 24.04 VMs with host networking. Each VM runs one
broker container and one controller container as separate Kafka processes,
with distinct node IDs, configuration, and persistent data directories. Use
static KRaft voter membership with all three controller endpoints on every
node. Broker and controller roles must not be combined in one process. The
acceptance runner and a fresh disposable PostgreSQL 18 instance are separate
from all three Kafka VMs and from existing Compose data.

```mermaid
graph LR
  Runner["Spring acceptance runner"] -->|"TLS + SCRAM over private route"| B1["VM 1: broker"]
  Runner -->|"TLS + SCRAM over private route"| B2["VM 2: broker"]
  Runner -->|"TLS + SCRAM over private route"| B3["VM 3: broker"]
  B1 <-->|"broker TLS"| B2
  B2 <-->|"broker TLS"| B3
  B1 <-->|"broker TLS"| B3
  C1["VM 1: controller"] <-->|"controller TLS quorum"| C2["VM 2: controller"]
  C2 <-->|"controller TLS quorum"| C3["VM 3: controller"]
  C1 <-->|"controller TLS quorum"| C3
  B1 -. "controller TLS" .-> C1
  B2 -. "controller TLS" .-> C2
  B3 -. "controller TLS" .-> C3
  Runner -->|"private JDBC TLS"| DB["Disposable PostgreSQL 18"]
```

All links are private routed host endpoints, not a Compose bridge spanning VMs.
Each broker must reach every controller voter; the diagram shows the local
broker-to-controller path as well as the quorum and broker paths. Bind listeners
only to approved private interfaces/addresses and advertise operator-approved
private DNS names. Do not expose Kafka, PostgreSQL, JMX, or administration paths
to the public Internet.

The three VMs are separate machine failure domains, but each VM co-locates one
broker and one voter. Losing one VM therefore loses both a broker replica and a
controller voter. With RF=3 and `min.insync.replicas=2`, writes may continue after
one VM loss only if the remaining two replicas are in ISR and the remaining two
controllers retain quorum. A second VM loss leaves neither a controller
majority nor two broker replicas; the cluster is expected to stop accepting
writes under the proposed minimum-ISR policy. `acks=all` does not replace
replication, backups, storage monitoring, or protection against simultaneous
failures, operator error, or every storage fault. This disposable topology is
not production HA certification.

## Sizing hypothesis

These are starting estimates, not approved capacity. Validate JVM heap, host
headroom, controller memory/storage, event rate and size, retention, disk growth,
replication traffic, and measured acceptance workload before Stage B. Raise
resource allocations if measured headroom is insufficient.

| Role | Initial planning baseline | Placement and validation |
|---|---|---|
| Kafka VM 1–3 | Each: 4 vCPU, 8–12 GiB RAM, 100 GiB SSD | One broker and one controller per VM; reserve host/OS memory and validate combined broker/controller JVM needs. Separate persistent broker and controller data paths. |
| PostgreSQL 18 | 2–4 vCPU, 4–8 GiB RAM, 40–60 GiB SSD | A new, isolated host/container and volume; synthetic tenant fixtures only. Do not use the root Compose service or retained Phase 2 volume. |
| Spring acceptance runner | 2 vCPU, 4 GiB RAM | Separate runtime; exact approved application SHA, secret-backed configuration, and no reuse of production data or credentials. |

Require time synchronization on every VM and runner. Record actual OS, Docker
Engine/Compose, CPU, memory, storage, JVM heap, and Kafka image digest in the
evidence record. Do not treat the baseline figures as a substitute for load and
disk-retention calculations.

## Private firewall and listener flow matrix

The operator must approve all addresses, DNS names, interfaces, and numeric
ports. Listener ports must be unprivileged because the image runs as `appuser`
and the containers drop all Linux capabilities; do not add `CAP_NET_BIND_SERVICE`
to accommodate a privileged port. The symbolic listener names below are
placeholders, not assigned port numbers. Apply default-deny inbound and
outbound rules, then allow only the listed source-to-destination flows. Use
host/cloud security groups and host firewall policy, and verify advertised
addresses are reachable from every listed client.

| Source | Destination | Purpose / listener | Port input | Required restriction |
|---|---|---|---|---|
| Broker VM 1–3 | Other broker VMs | Inter-broker replication over TLS | `<APPROVED_BROKER_TLS_PORT>` | Only the three broker VM private addresses; mutual authentication and hostname validation per approved design. |
| Broker VM 1–3 | Controller VM 1–3 | KRaft control plane over TLS | `<APPROVED_CONTROLLER_TLS_PORT>` | Every broker must reach all three voter endpoints; no application access. |
| Controller VM 1–3 | Other controller VMs | Static-voter quorum traffic over TLS | `<APPROVED_CONTROLLER_TLS_PORT>` | Only the three controller VM private addresses. |
| Application runner | Broker VM 1–3 | Application client `SASL_SSL` listener | `<APPROVED_CLIENT_TLS_PORT>` | Only the runner and approved test clients; distinct producer, consumer, quarantine, and unauthorized-test identities. |
| Approved admin jump host | Broker VM 1–3 | Restricted Kafka administration/inspection over TLS | `<APPROVED_ADMIN_TLS_PORT>` | Source-restricted to approved jump hosts; short-lived admin identity; never an application credential. If the deployment uses the client listener for AdminClient operations, document that exact approved path instead of opening a second listener. |
| Approved monitoring collector | Kafka VM 1–3 | Broker/controller/quorum/host telemetry | `<APPROVED_MONITORING_PORTS>` | Only the named private collector; restrict JMX/management access and add no unreviewed exporter. |
| Application runner | Disposable PostgreSQL endpoint | JDBC over TLS | `<APPROVED_POSTGRES_TLS_PORT>` | Only the runner to the new acceptance database; database endpoint must not alias an existing Compose or production database. |
| Kafka VMs, PostgreSQL host, runner | Approved time service | NTP/chrony | `<APPROVED_TIME_SERVICE_PORT>` | Use the organization's approved time sources; do not allow arbitrary public egress. |

No other ingress is required by this design. Record firewall/security-group rule
IDs and a sanitized effective-rule export before Stage B. The broker host's
private interface and DNS SANs must agree with bind and advertised listener
configuration; TLS hostname verification must remain enabled.

## Operator input ledger — all required before Stage B

No values in this ledger are inferred from the repository. The operator must
provide and approve them through the organization's protected change process;
do not put passwords, private keys, live tenant data, or sensitive address
details in Git or evidence artifacts.

| Input | Required approved value / evidence | Status |
|---|---|---|
| Application revision | Exact reviewed and approved Git SHA for Stage B; original Stage A review baseline was `ee3613fce6b1fbfbba9e71cc99e774426db5a82f`. | Required; Stage B SHA not approved. |
| Kafka VM identities | Three VM labels, Ubuntu image/version, private IPs, private DNS names, NICs, and failure-domain confirmation. | Required; unknown. |
| PostgreSQL and runner | Separate approved host/container placement, private DNS/IP, TLS endpoint, and proof they do not reuse existing Compose or Phase 2 data. | Required; unknown. |
| Network policy | Approved subnets/routes, source/destination rules, TLS listener port assignments, admin and monitoring paths, default-deny evidence. | Required; unknown. |
| Image provenance | Registry-verified immutable digest for `apache/kafka:4.1.2` and approved PostgreSQL 18 image digest. | Kafka digest/platform metadata is documented; reverify both images and the approved VM platform before Stage B. |
| Kafka topics and group | Exact configured source topic for `(notification.created, 1)`, separate quarantine topic, logical consumer group ID, owners, approved partitions/retention/cleanup policy. | Required; names unavailable; do not invent. |
| Workload and durability | Expected event rate/size, retention, disk growth, partition/concurrency target, RF=3, `min.insync.replicas=2`, `acks=all`, offset-topic replication and failure budget approved by operator. | Required; workload and policy approval pending. |
| Certificates and identities | Approved CA/issuance process, SANs, rotation, mTLS internal/admin identity, separate SCRAM-SHA-512 producer/consumer/quarantine/negative-test principals. | Required; no certificates or credentials generated. |
| Secret delivery | Approved secret manager or protected runtime mount and references for Kafka clients, PostgreSQL roles, and migration-only credentials. | Required; unknown. |
| Database fixtures | Synthetic tenant fixture plan and allowlist; disposable database only; migration owner and runtime-role separation. | Required; no fixture or migration created. |
| Monitoring/evidence | Approved collector, retention/access controls, evidence location, redaction rules, operator and reviewer. | Required; unknown. |
| Kafka log storage | Distinct persistent broker/controller process-log paths and operator-approved retention/monitoring procedure; hourly rollover alone does not bound disk use. | Required; unknown. |

Stage B remains blocked until each required value is approved, the exact
application SHA is recorded, and the operator explicitly authorizes deployment
and acceptance. Preparation or offline validation does not close OpenSpec tasks
`1.5` or `2.4`.

## Artifact map and status vocabulary

- [Kafka node deployment examples](../../docker/kafka-acceptance/README.md)
  document the pinned Kafka image, file mounts, listener examples, and one-time
  static-quorum storage procedure.
- [PostgreSQL acceptance environment](../../docker/postgres-acceptance/README.md)
  documents its unique persistent volume, TLS-only HBA, migrations, and the two
  restricted database roles.
- [Spring acceptance configuration example](kafka-acceptance-app-config.example.yaml)
  selects the explicit `secured` profile and keeps API/outbox/Kafka activation
  flags disabled until approved runtime configuration enables them.
- [Standalone SCRAM provisioner guide](../../scripts/infra/kafka-acceptance/README.md)
  documents the isolated Kafka 4.1.2 tool; it is not an approved or executed
  broker-provisioning operation.
- [Pre-Stage-B security readiness report](phase3-pre-stage-b-security-readiness.md)
  distinguishes implemented application checks, offline evidence, and live
  infrastructure blockers.
- [Kafka application operations](kafka-outbox.md) remains authoritative for
  route stability, acknowledgments, consumer-group handling, quarantine, and
  metric names.
- [Redacted acceptance evidence template](kafka-acceptance-evidence-template.md)
  is the record of truth for an authorized Stage B run.

Every evidence item receives exactly one status:

| Status | Meaning |
|---|---|
| Configured | Reviewed settings exist; no claim that a service started. |
| Deployed | The identified artifact is running on the approved isolated endpoint. |
| Tested | The named procedure was actually executed; this does not imply it passed. |
| Passed | The stated acceptance predicate passed with retained evidence. |
| Failed | The procedure ran and the predicate did not pass. Preserve evidence and stop or follow the reviewed rollback. |
| Blocked | A required approval, input, identity, endpoint, or dependency is unavailable. |
| Not verified | No adequate observation exists; configuration, mocks, or a green build are insufficient evidence. |

Keep configured/deployed/tested/passed as separate observations when appropriate.
A Testcontainers result or injected fault must never be reported as a secured
broker observation.

## Stage B authorization gate

Stage B is outside this Stage A implementation. Do not start it from this guide
alone. Require a separate written authorization that names the exact approved
application SHA, three VM labels and private DNS/IPs, network/security-group
change, listener ports, Kafka and PostgreSQL image digests, secret-manager
references, exact source/quarantine topics and group ID, tenant fixture plan,
database/role approval, permitted fault tests, maintenance window, stop
conditions, evidence location, operator, and reviewer. Any missing or changed
input blocks deployment. Use only a fresh disposable PostgreSQL instance and
the isolated Kafka acceptance cluster; do not use production, root Compose, or
the retained Phase 2 volume.

Before enabling application features, verify that the accepted app SHA and
versioned settings match the reviewed artifacts; the existing root defaults
remain false. Enable `app.api.enabled` only for the authenticated ingestion
tests after its approved issuer/JWK and synthetic principal are verified.
Enable producer publication only with both `app.outbox.enabled=true` and
`app.outbox.kafka.enabled=true`; independently enable the receipt consumer only
with `app.outbox.consumer.enabled=true`. All three Kafka clients must use their
separate approved identities, TLS trust material, and external secret sources.
When the `secured` profile is active, startup validates each enabled Kafka
client for `SASL_SSL`, `SCRAM-SHA-512`, HTTPS hostname verification, TLS 1.2/1.3,
readable trust material, and a unique principal matching its supported JAAS
username. Active JDBC URLs require `sslmode=verify-full`, an absolute readable
`sslrootcert`, and no URL credentials or conflicting SSL options. These checks
do not establish a successful TLS handshake or prove the CA/hostname is valid;
the PostgreSQL JDBC driver must perform that verification on the secured
endpoint during Stage B.

## Certificate, SCRAM, and ACL lifecycle — Stage B only

No certificate, key, credential, or ACL is created in Stage A. During an
authorized Stage B change, the operator obtains certificates from the approved
CA and verifies every SAN against the private DNS name used by the relevant
listener. Use distinct internal broker/controller identities, the controlled
short-lived admin mTLS identity, and separate client server-trust material.
PostgreSQL receives its own server certificate/key and the runner receives the
approved CA trust material. Verify TLS 1.2/1.3, the expected CA chain, hostname
verification, and mutual-authentication result for listeners configured to
require client certificates. Store PKCS12/key material and passphrases only in
the approved secret manager/protected mounts; verify owner/mode and do not
archive them.

For certificate rotation, deploy an overlap trust set first, issue and install
the replacement leaf with correct SANs, restart/roll only the approved
acceptance processes, verify every peer/client path, and remove old trust only
after the new chain is observed everywhere. Keep a reviewed last-known-good
protected config for rollback; never change a listener to plaintext to work
around a certificate failure.

SCRAM-SHA-512 bootstrap is **not yet authorized or executed**. A standalone
Kafka 4.1.2 AdminClient utility now exists under
`scripts/infra/kafka-acceptance/`; its safe-use guide documents protected
owner-only inputs, an mTLS-only ADMIN connection, allowlisted operation aliases,
per-principal outcomes, and blue/green rotation. The utility has only mocked
Admin API tests; it must receive independent operator/security review and
approval before any use. Do not pass passwords to `kafka-configs.sh
--add-config`, shell arguments, process environments, history, or logs.
Provision distinct SCRAM-SHA-512 principals for producer, receipt consumer,
quarantine publisher, and the negative test client. Verify authentication over
`SASL_SSL` with hostname validation using each principal's own protected client
configuration.

For identity rotation, create a new principal, apply only the old principal's
reviewed least-privilege ACLs, update the protected runtime reference, verify
allowed and denied actions, then revoke the old principal's ACLs/credential.
Keep the admin mTLS identity separate from application identities and revoke or
rotate bootstrap material after provisioning. Never copy passwords or JAAS
strings into the evidence template.

The ACL matrix in the execution sequence is a target policy, not proof. An
authorized administrator must capture the full effective ACL list, inspect
literal/wildcard/prefix resource patterns, and execute permitted and denied
operations with the actual application principals. Any idempotent producer
cluster permission must have a written broker-specific justification; no
application principal receives `All`, wildcard, cluster-admin, or superuser
access.

## Stage B execution sequence

1. **Approve and render.** Recheck the approved SHA, image digests, VM
   architecture, DNS SANs, default-deny firewall rules, Compose environment
   values, six node IDs/voter sets, persistent paths, unrendered placeholders,
   and secret references. Render the Kafka and PostgreSQL Compose files with
   `docker compose config` only. Do not start either stack until the operator
   records the render result and approvals.
2. **Prepare the disposable database.** Follow the gated procedure in
   `docker/postgres-acceptance/README.md`: verify a new unique volume; start
   PostgreSQL on the private bind address with TLS/SCRAM; test server identity
   from the approved runner; apply migrations through V5 with the separate
   migration owner; then run the worker and receipt provisioning scripts only
   against `crud_rest_apis`. Verify forced RLS, ownership, role flags, and least
   privilege with the actual restricted identities. Keep Flyway and SQL init
   disabled in application startup.
3. **Issue and deliver Kafka identities.** Use only the approved CA and secret
   manager. Internal broker/controller links and the `ADMIN` listener use
   mutual TLS. Application `CLIENT` traffic uses verified TLS plus
   SCRAM-SHA-512 and has no client-certificate requirement. Create distinct
   producer, receipt-consumer, quarantine, and unauthorized-test identities.
   A04/A06 must use the actual approved outbox publisher identity; do not grant
   a second test publisher source-topic access. Only A05 uses the unauthorized
   test identity, which receives no source write ACL. Do not put secret values
   in commands, shell history, chat, source, logs, or evidence.
4. **Bootstrap the static KRaft cluster.** Follow the format-once procedure in
   `docker/kafka-acceptance/README.md` after confirming all six data directories
   are new and empty. Generate and record one cluster ID and use it for all
   nodes. Start the three controller services first, verify three-voter quorum
   and static feature level, then start brokers. Never use the stock image
   setup/format command for normal startup or a restart; never reformat an
   existing node.
5. **Create and verify topics.** Use only the route-derived source name and
   separately configured quarantine name from the approved ledger. An
   authorized Kafka administrator may use a protected client properties file
   (containing mTLS material, not command-line secret values) for inspection
   and provisioning. Example command shape for the source topic:

   ```text
   kafka-topics.sh --bootstrap-server "$ADMIN_BOOTSTRAP_ENDPOINT" --command-config "$PROTECTED_ADMIN_CLIENT_CONFIG" --create --topic "$APPROVED_SOURCE_TOPIC" --partitions "$APPROVED_PARTITION_COUNT" --replication-factor 3 --config min.insync.replicas=2 --config retention.ms="$APPROVED_RETENTION_MS" --config cleanup.policy="$APPROVED_CLEANUP_POLICY"
   ```

   Repeat for the quarantine topic with its separately approved partition,
   retention, cleanup, and record-size policy. Do not run these commands in
   Stage A. Verify effective topic configs, leader, replicas, ISR, record-size
   compatibility, internal `__consumer_offsets` RF=3, and broker
   `min.insync.replicas=2`; automatic topic creation remains disabled.
6. **Apply ACLs and prove principal separation.** Grant the outbox publisher
   `WRITE` and `DESCRIBE` only on exact mapped source topics; the receipt
   consumer `READ`/`DESCRIBE` only on those source topics and `READ` only on its
   exact group; the quarantine publisher `WRITE`/`DESCRIBE` only on the
   quarantine topic. Add a cluster-level idempotent-producer permission only
   if the broker’s effective ACL model requires it and the operator documents
   why. Keep internal broker/controller and short-lived admin privileges
   separate from application identities. Inspect the full effective ACL list
   and reject wildcard/prefix grants to application principals. Test both
   allowed and denied operations with each actual identity; an ACL document is
   not proof of enforcement.
7. **Verify startup and application flow.** Start the acceptance runner from
   the approved SHA with secret-backed properties. Require Kafka metadata
   verification, topic equality between producer route and consumer source,
   receipt DB role checks, forced RLS, consumer health/assignment, and private
   monitoring to pass before sending a fixture. Use a valid approved JWT only
   for the API path. Do not insert outbox rows directly for the end-to-end
   acceptance scenario.
8. **Run A01–A15 in the isolated environment.** Use synthetic tenants and
   recipients only. Run the A12/A13 broker-process/VM failure tests only after
   explicit fault-injection approval. Separate test-injected failures from
   broker-observed failures in the evidence table.
9. **Preserve and review evidence.** Complete one evidence template, archive
   only sanitized outputs to the approved access-controlled location, and have
   an operator and independent reviewer sign off. Do not change OpenSpec
   checkboxes on the basis of Stage A, Testcontainers, mocks, or assumed
   behavior. OpenSpec `1.5` and `2.4` stay unchecked until their secured
   broker/topic/ACL/provenance and database/RLS acceptance evidence is observed
   and reviewed.

## Application ingestion and envelope contract

The authenticated acceptance API is `POST /api/v1/notifications` with an
`Idempotency-Key` header and a synthetic request containing `type`, `category`,
`title`, `body`, optional `expiresAt`, and one or more approved synthetic
`recipientIds`. The JWT must contain the approved synthetic `tenant_id` and
registered `producer_id`; never put a real access token in logs or evidence.
The API is conditional on `app.api.enabled=true`, which is false in the
example. Use no direct database insertion for A02: `NotificationIngestionService`
must atomically persist notification, inbox/recipient rows, and outbox event.

The emitted record must preserve the stable UUID `eventId`, UUID `tenantId`,
UUID `aggregateId`, `eventType=notification.created`, and `schemaVersion=1`.
The Kafka key is the aggregate ID. The string payload is the exact v1 JSON
contract `notificationId`, `recipientCount`, `occurredAt`; `occurredAt` is
payload data, not a top-level envelope field. There is no v1 correlation ID.
The receipt consumer validates this envelope, stores only a tenant-scoped
receipt, and never creates notification/inbox/domain rows. A receipt means
validated durable consumer recording; it does not mean end-user notification
delivery.

## A01–A15 Stage B procedures

Before each case record the exact app SHA, synthetic fixture aliases, topic
configuration, group ID, and required principals. Use a unique acceptance event
identity per case except where a replay/conflict case explicitly reuses it.
Preserve offsets; never reset them to bypass poison or make lag look healthy.

| ID | Procedure | Pass predicate and evidence classification |
|---|---|---|
| A01 — Confirmed broker acknowledgment | Submit one valid synthetic ingestion through the approved path. Observe the actual Kafka produce result/metadata and inspect the corresponding fenced outbox row with the restricted worker view. | Broker-observed successful send, the current claim finalizes `PUBLISHED` only after that result, and no stale claim finalizes. Retain sanitized broker metadata, state/attempt/fence evidence, and ACK metric. |
| A02 — Full ingestion-to-receipt | Use `POST /api/v1/notifications` with an approved JWT, fresh idempotency key, and pre-approved synthetic recipient. Observe DB, source topic, consumer receipt, and committed group offset. | Transaction creates one notification, associated inbox/recipient rows, and outbox event atomically; real broker confirms key/envelope; outbox becomes `PUBLISHED`; one matching receipt exists before offset progresses; no consumer-side domain recreation. Retain row counts/IDs as redacted aliases, message metadata, and offset evidence. |
| A03 — Matching event replay | Through the approved acceptance replay driver, republish the exact same source key and immutable envelope bytes under the same trusted producer identity, creating a new record offset without resetting the group. | Receipt count remains one, fingerprint matches, duplicate metric increments, and the new offset is committed only after the no-op receipt check. Classify the original/replay broker records as observed; do not expose payload. |
| A04 — Conflicting event identity | With the authorized acceptance producer, submit a test record reusing tenant/producer/consumer/event ID but changing immutable payload or metadata; use only synthetic values. | Existing receipt is not treated as a match; no second receipt is created; conflict is classified and durably quarantined before source-offset progression. Record the observed quarantine acceptance and failure code. |
| A05 — Unauthorized producer rejection | Attempt source-topic produce using a separate authenticated test principal with no source write ACL. | Broker returns an authorization denial; no source record or receipt appears. Record the denied principal alias, operation/topic alias, broker error category, and before/after record/receipt counts; never use the admin identity. |
| A06 — Tenant allowlist rejection | Use the trusted test producer identity to publish an otherwise valid synthetic event whose tenant is permitted for the producer/outbox test but deliberately absent from the receipt consumer’s allowlist. | No receipt is created; consumer classifies `UNAUTHORIZED_TENANT`; source offset may advance only after confirmed quarantine acceptance. The source broker can acknowledge the produce—do not describe that as consumer success. Record broker and consumer outcomes separately. |
| A07 — Forced RLS and DB-role boundaries | Connect with the actual `crud_event_consumer` credentials and approved synthetic fixtures. Test allowed tenant, another tenant, absent/invalid transaction-local tenant context, UPDATE/DELETE attempts, unrelated-table access, and connection-pool reuse. Inspect role attributes/ownership/grants separately. | `processed_event` remains FORCE RLS protected; role is not owner, has no membership/inheritance or `BYPASSRLS`, and has only required SELECT/INSERT. Cross-tenant/invalid-context access and forbidden writes fail closed; prior tenant context does not leak. Retain redacted query results and SQLSTATEs, never bootstrap-superuser-only success as proof. |
| A08 — Principal isolation | For producer, receipt consumer, quarantine publisher, and unauthorized identity, exercise each allowed and denied topic/group operation. Inspect effective ACLs, including literal wildcard and prefixed grants. | Each principal performs only its approved actions; denied action yields broker authorization failure; no wildcard/prefix app grants. Retain per-identity outcome matrix and sanitized ACL export. |
| A09 — Active transaction rebalance | On the disposable DB only, use a reviewed acceptance harness to hold a receipt transaction at a controlled DB lock/trigger. Add a second member to the exact test group, observe `PREPARING_REBALANCE` and partition revocation, then release the transaction and allow assignment to stabilize. Use a dedicated test group and remove the temporary trigger/lock in `finally` cleanup. | Receipt is committed or rolled back deterministically; the group never commits past an uncommitted earlier record; after normal replay there is exactly one receipt and stable offset. Capture group-state/assignment, DB transaction, offset, and revocation metric. If the harness is not available, mark blocked—not inferred from ordinary rebalance. |
| A10 — Offset-commit uncertainty | First run the existing listener-acknowledgment fault test: persist a receipt, inject an exception at the acknowledgement boundary, restart the listener, and observe redelivery. Separately, only with approval, use a controlled network fault to test a broker-observed commit response loss after the commit request. | For the injected case, offset remains uncommitted at the injection point, receipt remains one, replay is counted duplicate, and offset later progresses safely. Label this injected. Only call the second case broker-observed if broker/network evidence shows the actual commit request/response ambiguity; do not conflate the two. |
| A11 — Quarantine failure | On the isolated cluster only, temporarily revoke or deny the quarantine principal’s write permission while leaving the source record readable. Deliver a deterministic poison envelope; restore the reviewed ACL and restart/recover the listener. | Quarantine failure is observable; no receipt or source offset progress occurs before confirmed quarantine acceptance. After ACL restoration, the source record is quarantined durably, then its offset progresses. Record the broker authorization error separately from any injected client failure, and restore the exact ACL snapshot. |
| A12 — One-VM broker/controller failure | After baseline quorum/ISR evidence, and explicit fault approval, stop or isolate exactly one approved VM (both its broker and controller). Observe three-voter quorum, broker membership, ISR, and one controlled write; restore the VM and wait for recovery. | Results match measured policy: two controllers retain majority; writes continue only if two replicas remain in ISR and the topic’s min-ISR is met. Record observed service outcomes and restore/re-replicate state before proceeding. No second VM or shared/production cluster may be touched. |
| A13 — Insufficient ISR | Keep all three controllers running, but stop broker processes on two separate acceptance VMs so one broker remains while quorum remains 3/3. Attempt one controlled source produce with `acks=all`; restore both brokers after evidence collection. | ISR falls below 2 and the broker rejects/does not durably acknowledge the write; outbox must not finalize `PUBLISHED` based on a failure/uncertain result. Record actual ISR and producer outcome. Do not stop two whole VMs here; that would conflate ISR with controller quorum loss. |
| A14 — Late Kafka acceptance | Use a reviewed test harness or approved network fault tool to let the actual Kafka broker accept a record while its usable result arrives after the worker deadline. Observe the first outbox outcome, late callback, retry, and receipt replay. | The original claim records `UNKNOWN` when acceptance is uncertain; a late result cannot finalize a stale claim; retry retains event ID/key/envelope; duplicate broker records still yield one receipt. Identify whether the delay was broker/network-observed or test-injected. The current Testcontainers test’s single-node plaintext broker is not secured-cluster evidence. |
| A15 — Observability and shutdown | Observe producer/consumer health, group assignment/lag, oldest outbox age, retries/UNKNOWNs, quarantine/offset failure metrics, sanitized logs, and dashboards. Begin a bounded in-flight receipt/send, then perform graceful application shutdown and restart. | No credentials, payloads, tenant IDs, or raw broker error bodies appear in logs; metrics remain bounded (no tenant/event labels); in-flight work is committed or replayable; group membership exits, outbox claim fencing remains intact, and lag/backlog recovers. Retain sanitized metrics, log review, and shutdown timing. |

### Existing integration-evidence limits

`KafkaNotificationIngestionIntegrationTests` exercises the service-to-outbox-to-
Kafka-to-receipt path against Testcontainers, but uses one `apache/kafka-native`
broker with PLAINTEXT and replication factor 1. `KafkaOutboxPostgresIntegrationTests`
also uses a single-node plaintext broker. Its offset-commit uncertainty test
throws a Mockito exception at the `Acknowledgment` boundary; this is injected,
not an observed broker-side lost commit response. Its rebalance test uses a
temporary PostgreSQL trigger/advisory lock and a peer group member. Its late
acknowledgment test obtains actual metadata from the test broker after a
controlled gate, but still does not establish TLS/SASL or replicated behavior.
These are useful local behavioral checks only; they do not complete secured
Stage B acceptance or tasks `1.5`/`2.4`.

## Monitoring, rollback, and teardown

Use the approved private monitoring collector only. Review Kafka controller
quorum and broker health, topic leader/replica/ISR, internal offsets-topic
replication, consumer-group membership/lag, and host disk/heap/CPU. For lag,
use the existing safe `kafka-consumer-groups.sh` procedure in `kafka-outbox.md`
with the approved bootstrap endpoint, protected admin config, and group ID;
never use offset reset as a recovery shortcut. Correlate metrics with the oldest
unresolved outbox event but do not add tenant/event labels.

Rollback sequence, only under the approved change/incident authority:

1. Disable new API acceptance or the relevant feature using a reviewed runtime
   configuration, then stop the acceptance runner gracefully. Do not edit
   database rows or manually advance offsets.
2. Let in-flight sends/receipt transactions finish within configured bounds;
   record outbox, receipt, source/quarantine offset, group membership, and ISR
   evidence before maintenance.
3. For an application configuration failure, restore the last reviewed
   protected config and keep features disabled. Never invoke storage formatting
   on an existing Kafka data path.
4. For a certificate/secret issue, preserve the current trust chain while
   rotating through the approved CA/secret manager; verify hostname validation
   and each principal independently. Do not paste credentials into rollback
   scripts or logs.
5. For ACL mistakes, restore the reviewed sanitized ACL snapshot using the
   controlled admin identity; verify effective permissions and wildcard/prefix
   absence before resuming the app. Do not delete topics to recover from an ACL
   or configuration error.
6. For PostgreSQL issues, keep V5 installed, stop the acceptance runner, and
   preserve the named volume. Do not use the bootstrap superuser as runtime,
   disable forced RLS, or drop roles/tables to bypass a failed check.
7. Preserve sanitized failure evidence before any authorized teardown. Stop
   brokers before controllers, stop PostgreSQL and the runner, and retain all
   data volumes unless a separate teardown approval identifies the exact
   acceptance volumes for removal. Never run `docker compose down -v`, KRaft
   reformat, consumer offset reset, or cleanup against existing infrastructure
   as routine rollback.

The application can be disabled or services stopped without deleting
acceptance data. Any full teardown, topic deletion, or volume removal requires
separate explicit authorization after evidence-retention and asset-owner review.