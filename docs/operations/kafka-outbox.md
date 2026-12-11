# Kafka outbox operations

[Outbox worker operations](outbox-publication.md) | [Database operations](database.md)

## Activation boundary

Kafka publication is independently opt-in and remains disabled by default. It is
activated only when both `app.outbox.enabled` and `app.outbox.kafka.enabled` are true.
The existing outbox worker remains responsible for claims, leases, bounded retries,
fencing, and state finalization. A Kafka result does not represent consumer processing.
Kafka broker acknowledgment, PostgreSQL receipt commit, and Kafka group-offset commit
are separate operations. The contract is at-least-once with idempotent receipt handling;
it does not claim atomic Kafka/PostgreSQL commits or end-to-end exactly-once delivery.

The adapter configures `acks=all` and producer idempotence. A successful send future
with broker metadata is the only publisher outcome that can be `ACKNOWLEDGED`; the
worker must still successfully finalize the current fenced claim before the event is
`PUBLISHED`. Topic replication and `min.insync.replicas` must be approved and verified
by the broker operator before activation; `acks=all` alone does not establish a
replication policy. No actual broker or topic is provisioned by this application.

## Configuration and secrets

Provide settings externally; do not commit credentials or environment-specific
broker endpoints. At minimum configure:

- `app.outbox.kafka.bootstrap-servers` and `app.outbox.kafka.security.protocol`.
- `app.outbox.kafka.routes` with an exact route for `notification.created`, schema
  version `1`; each route has `event-type`, `schema-version`, and `topic` fields.
- `app.outbox.kafka.max-record-bytes`, a conservative budget of serialized key bytes,
  serialized value bytes, and 512 bytes of Kafka protocol overhead. Keep it below the
  declared producer request, broker message, and consumer fetch limits; those declared
  limits must match the provisioned cluster and consumer deployment.
- A worker publication timeout greater than the Kafka delivery and maximum-block
  timeouts, while retaining the existing lease/finalization margin.
- The receipt consumer's approved tenant allowlist, fixed logical producer/consumer
  identities, separate `crud_event_consumer` JDBC URL, and `OUTBOX_CONSUMER_DB_PASSWORD`
  supplied only through the secret manager.
- `app.outbox.consumer.enabled`, independently disabled by default, plus its `group-id`,
  exact `source-topic`, `max-record-bytes`, and tenant allowlist. The source topic must
  match the producer's exact `notification.created` v1 route.
- `app.outbox.consumer.quarantine.topic`, a distinct pre-provisioned topic, its separate
  broker/security settings, and a quarantine record-byte limit that fits the approved
  broker and replay-consumer limits.
- For SASL, `security-properties` containing `sasl.mechanism` and a secret-backed
  `sasl.jaas.config` or approved login callback handler. For TLS, supply approved
  `ssl.*` settings and secret references through the deployment secret manager.

Security properties accept only `sasl.*` and `ssl.*` keys. Never place passwords,
JAAS strings, keystore passwords, or private-key material in source control or logs.
Use the outbox producer principal with write access only to the configured event topics.
The source consumer principal needs read/group access to its allowlisted source topic;
the distinct quarantine publisher principal needs write and describe access only to the
protected quarantine topic. The application verifies source and quarantine topic
metadata during consumer startup using the respective least-privilege identities.
Provision and test topic retention, replication, minimum ISR, message-size limits,
consumer fetch limits, TLS/SASL, and ACLs before activation.

An authorized administrator provisions the separate receipt role with
`docker/postgres/provision-outbox-consumer.sql` after migrations through V5. Review the
database name in its `CONNECT` grant before use. The application verifies the role,
grants, and forced RLS at startup; it does not create roles or alter PostgreSQL grants.

## Broker and topic provisioning

Before enabling either Kafka path, an authorized broker operator must:

1. Pre-create each exact `(eventType, schemaVersion)` source topic and the separate
   quarantine topic; keep automatic topic creation disabled.
2. Approve replication factor, `min.insync.replicas`, retention, partition count, and
   maximum record/fetch sizes. For production, use a replicated topic and an ISR policy
   that tolerates the approved broker-failure budget; `acks=all` on a single replica is
   not production durability evidence.
3. Grant the outbox producer write/describe access only to mapped source topics. Grant
   the receipt consumer read access only to its source topics and its dedicated group.
   Grant a distinct quarantine publisher write/describe access only to the quarantine
   topic; it must not write source topics. Add any narrowly required idempotent-producer
   cluster permission only when required by the broker’s ACL model.
4. Configure TLS/SASL using external secret references and verify each principal can
   perform only its assigned operations. Do not use shared administrator credentials
   for application clients.
5. Record the approved topic configuration and ACL review, then verify the application’s
   startup metadata checks using those same principals before activation.

The source consumer and quarantine publisher are separate clients. Their bootstrap
servers, security protocol, and `security-properties` must be supplied independently.
SASL JAAS values, certificates, private keys, and trust/key-store passwords belong in an
approved secret manager or mounted secret store, never in the repository, command-line
arguments, or diagnostic output.

## Consumer-group and offset operations

Use the dedicated configured group ID for this logical consumer; do not share it with
another application or change it casually, since a new group starts from its configured
offset-reset policy and may replay retained events. Use an approved Kafka client config
file outside the repository for TLS/SASL credentials:

```text
kafka-consumer-groups.sh --bootstrap-server "$BOOTSTRAP_SERVERS" \
  --command-config "$KAFKA_CLIENT_CONFIG" --describe --group "$GROUP_ID"
```

Review each source partition’s current offset, log-end offset, and lag, and correlate
the oldest unresolved outbox age with consumer health and database/quarantine metrics.
For membership or stuck assignment diagnosis, use the broker CLI’s group-members view
with verbose partition assignment. Treat a rising or non-draining lag as an incident
signal; verify broker reachability, group membership, tenant configuration, receipt
database availability, and quarantine health before restarting clients.

Do not use offset-reset commands to bypass a poison record or make lag appear healthy.
Offsets advance only after receipt commit or confirmed quarantine acceptance. Recovery
of a quarantined event must use the authorized replay procedure below, preserving its
original key/value bytes and source identity; replay receives a new Kafka offset and
re-enters normal validation and deduplication.

## Startup, shutdown, and alerts

Startup order:

1. Confirm migrations through V5 and verify the restricted `crud_outbox` and
   `crud_event_consumer` roles, forced RLS, and tenant allowlists.
2. Confirm topics, replication/ISR, ACLs, TLS/SASL, secrets, message limits, and route
   mapping are approved. Verify worker transport deadlines fit inside the claim lease.
3. Enable only the intended component. Producer publication requires both
   `app.outbox.enabled=true` and `app.outbox.kafka.enabled=true`; the receipt listener is
   independently controlled by `app.outbox.consumer.enabled=true` and remains disabled
   by default.
4. Require the application’s broker/topic metadata checks and the consumer/database
   health indicator to be healthy before accepting traffic that depends on consumption.

For graceful shutdown or broker maintenance, stop new application work as appropriate,
disable or quiesce outbox claims without editing event rows, and allow in-flight sends to
return within their bounded deadline. Stop the listener gracefully so it finishes only
committed receipt transactions and leaves incomplete records replayable; respect the
configured consumer shutdown timeout. Confirm group membership has left and record lag
and outbox states before maintenance. On restart, recheck readiness and confirm lag drains
and pending outbox work progresses; never clear claims or manually advance offsets as a
shutdown shortcut.

Monitor bounded metrics without tenant/event labels: `outbox.attempts` by outcome,
`outbox.consumer.receipts` by result, `outbox.consumer.offset.commit.failed`,
`outbox.consumer.database.retries`, `outbox.consumer.database.retry.exhausted`,
`outbox.consumer.quarantine.attempts`, `outbox.consumer.quarantine.accepted`,
`outbox.consumer.quarantine.failed`,
`outbox.consumer.records.quarantined` by bounded failure code, and
`outbox.consumer.partitions.revoked`. Alert on sustained `UNKNOWN`/retry outcomes, any
database-retry exhaustion or quarantine failure, repeated offset-commit failures,
degraded consumer health, and lag or oldest-outbox age exceeding service objectives.
Partition revocation is expected during rebalances; alert on repeated churn or failure to
regain a stable assignment rather than on a single revocation. Logs and dashboards must
not include payloads, credentials, tenant IDs, or raw broker error bodies.

## Route stability and cutover gate

An exact `(eventType, schemaVersion)` route is operationally immutable while matching
outbox records remain unresolved. Route configuration is not persisted on each outbox
row, so a deployment must not silently change a topic mapping during retries or
recovery. Keep the prior topic and route available until every matching event is
`PUBLISHED` or has an authorized, audited administrative disposition. An `UNKNOWN`
send is unresolved and must stay on the original route because Kafka may already have
accepted it.

For each approved tenant, inspect matching records through a restricted connection in
an explicit transaction. Bind the tenant and route values as parameters; never use an
untrusted event value as tenant authorization:

```sql
BEGIN;
SELECT set_config('app.tenant_id', :approved_tenant_uuid, true);
SELECT id, state, attempt_count, next_attempt_at, lease_until, failure_code,
       created_at, updated_at, version
FROM app.outbox_event
WHERE tenant_id = :approved_tenant_uuid
  AND event_type = :event_type
  AND schema_version = :schema_version
  AND state IN ('PENDING', 'PROCESSING', 'RETRY', 'FAILED')
ORDER BY created_at, id;
COMMIT;
```

The query must return no unresolved rows before a route is changed, except rows with
an explicit audited disposition approved under the incident/change process. `FAILED`
is not automatically disposable; record its event ID and disposition separately.
Repeat the check after quiescing claims and in-flight sends. If the drain cannot be
proven, keep the old mapping and topic. Do not reset claims or rewrite event state to
force a route cutover.

## Quarantine and operator replay

Quarantine is a recovery boundary, not successful notification delivery. Each record
contains the bounded failure code, consumer group, original source topic/partition/
offset, and Base64-encoded source key/value bytes. The stable quarantine key is derived
from consumer group plus source topic, partition, and offset; an uncertain quarantine
acknowledgment can therefore produce duplicate quarantine records without changing
their logical source identity.

There is no automatic replay path. An authorized operator must review the failure and
audit trail, then use an approved replay tool to restore the exact original key/value
bytes to the allowlisted source topic. Replay creates a new Kafka offset; the consumer
re-runs normal envelope, tenant, fingerprint, and receipt validation. Never fabricate a
receipt, alter a source group offset to skip poison, or treat quarantine acceptance as
successful processing. If the quarantine send is unavailable or uncertain after its
bounded retry policy, the listener stops and leaves the original source offset
recoverable.

## Evidence boundary

Unit tests and simulated publisher results verify adapter logic only. Functional
acceptance requires an approved isolated Kafka broker and disposable PostgreSQL,
including confirmed `acks=all` acceptance, uncertain send/republication, route drain,
and consumer receipt/offset recovery. Do not call a simulated acknowledgment broker
delivery evidence. Do not run these checks against the populated Compose database or
retained Phase 2 test volume without explicit approval.

### Local integration evidence (not production acceptance)

- Tested source state: `HEAD c8350320a462114f98ce33ebae4377e59e8a91b4` plus the current
  uncommitted Phase 3 working-tree changes. No commit was created; this is not a
  commit-level release or Jenkins/SonarQube result.
- The tests used disposable Testcontainers `apache/kafka-native:4.1.2` and PostgreSQL
  `18.7-trixie`, migrations through V5, and isolated `crud_outbox` and
  `crud_event_consumer` roles. Topics had one partition and replication factor 1 with
  producer `acks=all`; the broker used plaintext. Multi-broker replication,
  `min.insync.replicas`, production ACLs, TLS/SASL, and production credentials were not
  tested.
- `KafkaNotificationIngestionIntegrationTests` exercised `NotificationIngestionService`
  through PostgreSQL notification/inbox/outbox persistence, verified rollback when the
  outbox insert failed, then observed real broker acceptance, fenced `PUBLISHED`
  finalization, one matching receipt, and committed offset. An idempotent request replay
  created no second domain row or receipt; an unconfigured tenant remained unpublished
  and had no receipt.
- `KafkaOutboxPostgresIntegrationTests` verified an active receipt transaction while
  the broker group entered `PREPARING_REBALANCE`, subsequent partition revocation and
  safe replay. A simulated ambiguous acknowledgment exception after the receipt commit
  left the group offset unchanged; listener redelivery classified the receipt as a
  duplicate and advanced the offset. A separate Testcontainers case paused the producer
  callback after a real broker acknowledgment: the worker recorded `UNKNOWN`, recovery
  retried the same event ID, two broker records were observed, and one receipt remained.
- Existing isolated scenarios also cover durable receipt/RLS grants, duplicate and
  conflict handling, quarantine failure and replay, listener shutdown, and producer
  routing/outcome classification. The offset-failure metric and sanitized warning path
  are implemented; tests assert the failure metric, warning level/message, absence of an
  attached exception, and absence of event data in the warning.
- Full `test jacocoTestReport --rerun-tasks` passed: 234 tests, 0 failures, 0 skipped.
  `build/reports/jacoco/test/jacocoTestReport.xml` was regenerated (245,552 bytes).
  Build warnings included deprecated API use in `OutboxEventEnvelope`, the known JDK
  reflective final-field mutation warning from Spring Security, and a transient Hikari
  closed-connection validation warning; none failed the build.

These results close the local application-level Kafka acceptance scenarios, not
production operational acceptance. OpenSpec tasks 1.5 and 2.4 remain blocked on approved
topic/ACL/replication and source-provenance configuration evidence; do not enable a
production consumer or claim production durability until those prerequisites are
verified. No broker was deployed or provisioned outside Testcontainers.