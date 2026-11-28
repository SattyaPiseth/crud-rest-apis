## Context

The accepted Phase 2 implementation atomically stores a `notification.created` v1
outbox event with notification ingestion. `Publication` carries stable `eventId`,
`tenantId`, `aggregateId`, `eventType`, `schemaVersion`, and serialized `payload`.
`OutboxWorker` owns tenant-scoped claims, leases, fencing, retry budgets, and state
finalization through the existing `OutboxPublisher` and `PublicationOutcome` boundary.
Publication occurs outside database claim/finalization transactions. The worker is
disabled by default and requires exactly one explicit publisher when enabled.

The existing `NotificationEventConsumer` handles inbound
`NotificationRequestedEvent`; it is not the consumer for outbound
`notification.created`. The outbound listener must therefore be a distinct adapter
and receipt-only application operation.

## Goals and Non-Goals

Goals:
- Publish committed outbox events using a Kafka adapter without moving claim/retry
  ownership out of `OutboxWorker`.
- Require an explicit durable broker acknowledgment before the adapter reports success.
- Route events by an exact event-type/schema-version mapping with stable aggregate keys.
- Consume outbound events in the same application, persist one tenant-scoped receipt,
  and recover safely from duplicate delivery.
- Preserve trusted tenant authorization, forced RLS, restricted database identities,
  sanitized diagnostics, and at-least-once semantics.

Non-goals:
- Kafka transactions spanning PostgreSQL, exactly-once delivery, or strict global order.
- Reusing the inbound notification request consumer for outbound events.
- Performing a domain mutation from the receipt-only consumer.
- Enabling a broker or changing production infrastructure in this planning change.

## Decisions

### Preserve the outbox reliability boundary

Implement the Kafka adapter behind the existing `OutboxPublisher`. It sends only the
immutable `Publication` it receives and returns the existing bounded classifications;
the worker remains responsible for claims, lease/fencing predicates, retry scheduling,
attempt exhaustion, and finalization. No Kafka send may execute inside the ingestion,
claim, receipt, or outbox-finalization database transaction.

Only a completed send result proving broker acceptance under the configured durability
policy may return `ACKNOWLEDGED`. Configure the producer with `acks=all`; provision
replicated topics with an operator-approved `min.insync.replicas` and verify the topic
and broker policy, since producer settings alone do not establish durable storage.
Submitting to a local producer buffer is not an acknowledgment.

Map outcomes as follows:
- `ACKNOWLEDGED`: the send future completes successfully with broker metadata under
  the required acknowledgment policy.
- `RETRYABLE`: a failure is known to be transient and the event can be safely retried
  by the existing bounded worker policy.
- `PERMANENT`: an irrecoverable event-specific serialization or destination rejection
  is established; the worker records terminal failure using its existing policy.
- `UNKNOWN`: timeout, interruption, or a lost response leaves broker acceptance
  uncertain; never mark the event published on this result.

Invalid global broker/security configuration must fail activation closed rather than
silently install a test/no-op publisher. If the broker may have accepted a timed-out
send, a later attempt may duplicate it; every attempt must retain the same event ID.
Database finalization failure after broker acceptance has the same duplicate-publication
behavior. Kafka producer idempotence may reduce producer-session duplicates but does
not replace stable event IDs or downstream deduplication across worker restarts.

### Exact topic routing and record format

Configure an explicit map keyed by the exact pair `(eventType, schemaVersion)`; each
pair resolves to exactly one pre-provisioned topic. Validate configuration before the
worker starts: keys and topic names must be valid, duplicate/ambiguous keys are
rejected, and all event versions the application declares publishable must have a
route. An event with no exact route fails closed and is never sent to a derived or
fallback topic. A topic may intentionally serve more than one explicit pair.

Use the canonical `aggregateId` UUID string as the Kafka record key. Serialize the
existing envelope fields (`eventId`, `tenantId`, `aggregateId`, `eventType`,
`schemaVersion`, and `payload`) without substituting attempt-specific values or
deriving a topic from tenant or payload data. Partitioning by aggregate groups related
records but does not promise strict processing order across retries or partitions.

### Broker configuration and operations

Keep Kafka publication opt-in and retain the existing exactly-one-publisher check.
Provide bootstrap endpoints, TLS/SASL settings, and credentials through approved
external secret/configuration mechanisms; never commit or log secret values. Grant the
producer identity write access only to mapped topics and the consumer identity read
access only to its subscribed topics and consumer group. Do not rely on broker
auto-topic-creation.

Operators must pre-create topics with reviewed replication factor, `min.insync.replicas`,
retention, partition count, message-size limits, ACLs, and compatibility policy. Configure
bounded connection/send/delivery timeouts so worker leases exceed the transport timeout
plus the existing finalization margin. Quiesce or disable the worker safely for broker
maintenance; preserve the existing durable outbox for recovery.

### Separate receipt-only consumer

Use a distinct outbound Kafka listener and consumer group; do not route these records
through `NotificationEventConsumer` or interpret them as `NotificationRequestedEvent`.
For supported `notification.created` v1 records, validate the envelope and trusted
tenant authorization, establish transaction-local RLS context, and persist a receipt
without changing notification or other domain state. The receipt transaction must
commit before the Kafka offset is acknowledged. A matching redelivery is a successful
no-op; a reused event identity with a different immutable-envelope fingerprint is a
conflict and must not be recorded as successfully processed.

The schema audit confirms `processed_event` can represent outbound receipts without a
migration: its unique key is tenant/producer/consumer/event, `request_hash` holds a
64-character fingerprint, and its `(tenant_id, notification_id)` foreign key fits
because `NotificationIngestionService` sets the outbound event's `aggregateId` to the
notification ID. The outbound adapter uses a fixed producer identity and logical
consumer name, and stores `aggregateId` as `notification_id`.

Reuse the table and fingerprint/uniqueness semantics, but do not reuse the existing
`PostgresDeduplicationStore` wiring verbatim: it is bound to the broad API `EntityManager`
and supports ingestion reservation completion updates. Implement an outbound receipt
store on a dedicated consumer datasource/transaction that performs insert-if-absent and
fingerprint lookup only. Provision a non-owner, non-inheriting, non-`BYPASSRLS`
`crud_event_consumer` identity with only the required schema access and `SELECT`/`INSERT`
on `processed_event`; grant no update/delete or access to notification, outbox, or other
application tables. Keep forced RLS enabled, establish tenant context on the same
connection/transaction, and do not grant the outbox worker role access to receipts.

### Redelivery and offset behavior

Use explicit offset acknowledgment only after the receipt transaction has committed.
Failure before commit leaves the record eligible for redelivery. A crash after commit
but before offset acknowledgment causes a duplicate delivery that the receipt uniqueness
constraint and fingerprint check resolve idempotently. Transient database failures are
retried without acknowledging the source offset. Deterministic malformed/unsupported
records, unauthorized tenants, and fingerprint conflicts are not acknowledged as
success; after the configured bounded handling policy, preserve them on a protected
dead-letter/quarantine topic and acknowledge the source offset only after that
publication is confirmed. If quarantine acknowledgment is uncertain, do not acknowledge
the source offset. Protect quarantine data with restricted ACLs and retention, and never
log payloads. Kafka and PostgreSQL commits are not atomic.

Use a record listener with `enable.auto.commit=false`, `AckMode.MANUAL_IMMEDIATE`, and
`syncCommits=true`. Process records serially in partition order; do not enable
out-of-order asynchronous acknowledgments or commit a later offset past an earlier
record whose receipt transaction has not committed. Acknowledge only on the consumer
thread after the receipt transaction returns committed. If an offset commit fails or
its result is uncertain, do not skip the record or report offset progress as confirmed;
pause/stop that consumer path and allow replay. If Kafka accepted the offset commit but
the response was lost, the already-committed receipt still prevents event loss. During
partition revocation, stop dispatching work for the partition; a committed receipt whose
offset could not be committed is safely handled as a duplicate after reassignment.

### Producer deadline and late completion

The adapter must bound its wait by the `OutboxPublisher` timeout supplied by the worker;
Kafka request/delivery timeouts must fit within that deadline and the worker lease must
still exceed the transport deadline plus the existing finalization margin. Cancellation
of a submitted Kafka future is best-effort and cannot prove that the broker did not
accept the record. A timeout, interruption, disconnect, or lost response after a send
may have been submitted is `UNKNOWN`; only a failure proven to precede acceptance may be
`RETRYABLE`. An event-specific serialization/size error or definitive destination
rejection is `PERMANENT` only when non-acceptance is known. Exception class alone is not
proof of non-acceptance.

The adapter returns one outcome to the existing worker and must not create detached
per-send threads or let a future callback finalize an outbox claim. A send future that
completes after the deadline cannot change the already-returned `UNKNOWN` outcome or
bypass the worker's current claim fencing. Late broker acceptance may cause a duplicate
publication on recovery; the event ID remains unchanged and downstream receipt
deduplication handles it. Existing worker capacity and shutdown ownership remain in
force until the transport task exits.

### Route evolution and unresolved events

Do not persist a route snapshot in this change. Instead, treat the mapping for an exact
`(eventType, schemaVersion)` pair as operationally immutable while any matching outbox
event could still be retried or manually recovered, including `PENDING`, `PROCESSING`,
`RETRY`, and `FAILED` records. A route cutover requires an operator-controlled drain:
stop creation of events for the mapping when necessary, quiesce claims and in-flight
sends, resolve every matching event through confirmed publication or an audited
administrative disposition, and retain the old mapping/topic until that gate passes.
An `UNKNOWN` send is unresolved and must continue using the old route; changing it may
send the same stable event ID to a different topic. The rollout process must verify the
drain using authorized operational access before changing configuration. If the drain
cannot be proven, retain the mapping; do not silently migrate or reroute pending events.

### V1 envelope and payload contract

The Kafka value is a JSON object with exactly these v1 envelope fields and types:
`eventId` (UUID), `tenantId` (UUID), `aggregateId` (UUID), `eventType` (string),
`schemaVersion` (integer), and `payload` (the existing serialized JSON string). For
`notification.created` schema version 1, the payload JSON has `notificationId` (UUID),
`recipientCount` (integer), and `occurredAt` (ISO-8601 instant). `occurredAt` is payload
data, not a top-level envelope field; v1 has no correlation ID. Reject duplicate or
unknown envelope fields, malformed values, unsupported schema versions, and invalid
payloads rather than guessing or silently renaming the Phase 2 event.

Compute the receipt fingerprint from a versioned, deterministic binary encoding, not
Kafka headers, timestamps, offsets, or serializer-dependent envelope bytes. Version 1
uses the ASCII bytes `outbox-receipt-fingerprint-v1` followed by one zero byte, then in
fixed order the 16-byte UUID values for event ID, tenant ID, and aggregate ID; the
32-bit big-endian schema version; and for each of event type and exact payload string,
an unsigned 32-bit big-endian UTF-8 byte length followed by those bytes. UUID bytes use
canonical RFC 4122 network byte order. Hash this exact byte sequence with SHA-256 and
store lowercase 64-character hexadecimal; payload text is not parsed and reserialized
for hashing. Any future canonicalization change requires a new fingerprint version and
an explicit compatibility/migration policy.

Enforce a configured maximum on the complete serialized Kafka record's UTF-8 byte
length. Startup validation must ensure the application limit fits the provisioned
producer, topic/broker, and consumer limits. An oversized event is a permanent
event-specific failure before send; do not retry it indefinitely.

### Atomic receipt reservation and meaning

Within the tenant-scoped `READ COMMITTED` receipt transaction, insert using the unique
`(tenant, producer, logical consumer, event ID)` key with `ON CONFLICT DO NOTHING` and
`RETURNING`. A returned row is a new receipt. If the insert conflicts, read the existing
fingerprint under the same tenant context after the conflicting transaction resolves;
matching fingerprints are duplicates, while a mismatch is a conflict and never a
successful duplicate. Do not update or delete an existing receipt. Database unique-key
arbitration must decide concurrent deliveries; serialization/deadlock failures roll back
and follow the transient retry policy. The fingerprint version and encoding above are
part of this contract.

A committed receipt means only that this logical consumer validated and durably recorded
the event. It does not mean an end user received a notification or that any delivery
channel succeeded.

### Bounded retry and quarantine policy

Transient database errors use configured exponential backoff with a finite attempt or
elapsed-time bound. Do not acknowledge the source offset or send a transient database
failure to quarantine. At the bound, pause/stop the affected consumer path, mark health
degraded, emit a bounded alert/metric, and leave the record recoverable for operator or
service recovery; avoid a hot loop. Honor Kafka `max.poll.interval` while paused/backing
off so the consumer does not accidentally lose its assignment without a recovery path.

Deterministic invalid, unsupported, unauthorized, or conflicting records follow a
separate bounded quarantine retry policy. The quarantine record preserves the original
bytes and source topic/partition/offset with a bounded failure code, but is protected by
restricted ACLs and retention. Pre-provision the quarantine topic; grant only a dedicated
consumer-side quarantine publisher principal write access to it, and do not grant that
principal write access to source topics. Use a stable quarantine identity derived from
consumer group plus source topic, partition, and offset so retries/replays can recognize
duplicates.
Only a confirmed durable quarantine send permits acknowledging the source record. A
timeout or lost quarantine acknowledgment may create a duplicate quarantine record; do
not acknowledge the source until acceptance is confirmed. If quarantine remains
unavailable after bounded attempts, pause/stop and alert while retaining the source
offset for recovery. Operator replay must retain source identity and re-enter normal
validation/deduplication; quarantine acceptance is not successful domain processing.

### Independent consumer lifecycle

The receipt consumer is independently opt-in and disabled by default, regardless of
producer or outbox-worker activation. It has its own consumer group ID, concurrency,
consumer datasource/role, bounded processing resources, subscription allowlist, and
health state. Validate these settings, allowed source topics, tenant authorization,
database role/grants, and consumer prerequisites before listener activation. Graceful
shutdown stops new polls/dispatch, bounds the wait for in-flight receipt transactions,
commits offsets only for committed receipts, and leaves incomplete records replayable.
Verify broker connectivity and subscribed-topic metadata before activation. Consumer
readiness reports the listener and receipt database independently; a runtime outage
marks the consumer component degraded without disabling producer publication or falsely
acknowledging records. Consumer unavailability must not disable producer publication.

### Tenant security and observability

Treat the envelope tenant ID as untrusted input. Validate it against the consumer's
trusted configured tenant authorization before establishing transaction-local tenant
context; never discover allowed tenants from message contents or database rows. Perform
receipt access using a dedicated least-privilege database identity and retain forced RLS.
Preserve tenant isolation when pooled connections are reused.

Expose bounded counters/timers for send outcomes, consumer receipts, duplicate receipts,
conflicts, redeliveries, and processing failures. Do not use tenant, event, aggregate, or
payload values as metric labels. Logs must exclude payloads, credentials, tokens, and raw
broker error bodies; use bounded classifications. Keep actuator exposure unchanged.

## Failure and Recovery Scenarios

- A confirmed Kafka acknowledgment followed by successful fenced finalization makes the
  outbox event `PUBLISHED`.
- Unknown acknowledgment or failed finalization never marks the event published; retries
  preserve the original event ID and may produce duplicates.
- Unmapped or malformed event versions fail closed without a fallback route.
- A consumer failure before receipt commit permits processing on redelivery.
- A consumer failure after receipt commit but before offset acknowledgment yields a
  harmless duplicate receipt for a matching event ID/fingerprint.
- Tenant mismatch or same-ID/different-fingerprint delivery is not acknowledged as
  successful processing and must remain observable without exposing sensitive data.

## Verification and Operational Gates

Implementation acceptance must include unit tests for route validation and each outcome
classification, integration tests against Kafka for durable acknowledgment and retry
behavior, and consumer tests for tenant/RLS boundaries and both sides of the database/
offset commit boundary. Preserve all Phase 2 regression requirements for stable identity,
claim fencing, retry exhaustion, lease recovery, audit, and ingestion idempotency.

Operational acceptance requires a separately approved broker, restricted credentials,
pre-created topic durability policies, evidence of the exact application revision and
broker acknowledgment, consumer receipt/offset recovery evidence, and sanitized metrics
and logs. Simulated publisher outcomes alone are not broker-delivery evidence.

The acceptance suite must include late producer completion after timeout, route change
blocked by unresolved events, concurrent matching and conflicting duplicates, failed or
uncertain offset commits, rebalance during receipt processing, bounded database retry,
quarantine acknowledgment uncertainty/failure, operator replay, independent consumer
disablement, and an end-to-end ingestion-to-receipt flow. Use a real Kafka broker and
disposable PostgreSQL; mocks may supplement but cannot replace those integration cases.

### Requirement traceability

| Requirement | Scenario | Implementation task | Verification |
| --- | --- | --- | --- |
| `outbox-publication`: Kafka-backed outbox publication | `Kafka confirms durable acceptance`; `Failure certainty determines the outcome`; `Kafka reports a late result` | 1.1–1.2, 1.4–1.5 | `KafkaOutboxPostgresIntegrationTests.lateRealBrokerAcknowledgmentCannotFinalizeExpiredClaimAndRetryKeepsIdentity` verifies a real broker acknowledgment, worker `UNKNOWN`, late callback, stable-ID retry, and duplicate receipt; producer unit tests cover classification |
| `outbox-publication`: validated routing and v1 envelope | `Supported event uses its configured route`; `Route changes while matching events remain unresolved`; `V1 notification envelope is serialized` | 1.3–1.6 | Route validation, serialized-byte contract, and route-drain acceptance test |
| `outbox-consumer-deduplication`: durable event receipt deduplication | `First receipt is inserted`; `Two matching duplicates arrive concurrently`; `Conflicting duplicates race`; `Fingerprint encoding is stable` | 2.1–2.2, 2.5–2.6 | Isolated PostgreSQL transaction/concurrency tests with canonical digest vectors |
| `outbox-consumer-deduplication`: receipt commit precedes offset acknowledgment | `Processing fails before receipt commit`; `Offset commit fails or is uncertain`; `Partition is revoked during receipt processing` | 2.3, 2.5, 2.8, 3.1 | `KafkaOutboxPostgresIntegrationTests.uncertainOffsetCommitAfterReceiptPersistenceReplaysAsDuplicate` and `.rebalanceBeginsDuringActiveReceiptTransactionAndReplayRemainsIdempotent` use real broker groups and isolated PostgreSQL |
| `outbox-consumer-deduplication`: end-to-end ingestion and tenant isolation | `New outbound event is received`; `Tenant is authorized`; `Tenant is not authorized` | 2.3–2.5, 3.1 | `KafkaNotificationIngestionIntegrationTests.ingestionPublishesAndConsumesOneReceiptWithoutCrossTenantOrDuplicateEffects` verifies atomic notification/inbox/outbox persistence, real broker acceptance, fenced publication, one receipt, idempotent replay, and an excluded tenant |
| `outbox-tenant-security`: trusted Kafka source provenance and restricted receipt access | `Trusted application publisher writes an allowlisted topic`; `Tenant is not authorized`; `Forced RLS and restricted grants are verified` | 1.5, 2.1–2.2, 2.4, 2.6 | Isolated cross-tenant/forced-RLS negative tests pass; production source-topic ACL/provisioning evidence remains an external prerequisite and is not claimed |
| `outbox-consumer-deduplication`: poison handling and independent lifecycle | `Transient database retry bound is exhausted`; `Quarantine retry bound is exhausted`; `Quarantined record is replayed`; `Consumer is disabled` | 1.5, 2.7–2.8, 3.1 | Isolated Kafka/PostgreSQL DLT failure/replay, disabled-consumer, rebalance, bounded-shutdown, and health tests; production ACL evidence remains open |
| Cross-cutting Phase 2 compatibility and operational acceptance | Existing outbox retry, fencing, lease recovery, audit, and ingestion-idempotency scenarios | 3.2–3.5 | Full Gradle/JaCoCo regression plus recorded exact-revision Kafka/PostgreSQL evidence |

## Risks

- The broker may accept a record while its acknowledgment is lost, and finalization may
  fail after acceptance; duplicate publication is expected.
- Kafka offset acknowledgment and receipt commit cannot be made atomic by the selected
  application transaction; redelivery is required for recovery.
- The existing `PostgresDeduplicationStore` is API-datasource-bound; outbound receipt
  implementation must use the dedicated restricted identity and same-transaction RLS
  context rather than inheriting broad API privileges.
- Poorly provisioned replication/ISR settings can make an apparent producer success
  weaker than the required durability policy.
- A poison record can repeatedly fail; implementation must define retry limits and an
  operator-visible dead-letter/quarantine policy without silent loss.