## Phase

Phase 3: Kafka broker integration and idempotent outbound-event consumption.

## Why

Phase 2 provides durable, tenant-scoped outbox claims and retry ownership, but its
publisher acknowledgments have only been simulated. This change specifies the
transport contract needed to publish committed events to Kafka and to safely consume
them in the same application without weakening the accepted outbox guarantees.

## What Changes

- Add a Spring Kafka-backed implementation of the existing `OutboxPublisher` contract.
- Route each supported `(eventType, schemaVersion)` pair through an explicit,
  validated topic mapping and use `aggregateId` as the Kafka record key.
- Preserve the stable publication envelope and map confirmed, retryable, permanent,
  and uncertain send outcomes to the existing `PublicationOutcome` contract.
- Add a distinct same-application consumer for outbound `notification.created` v1
  records. Its effect is limited to a tenant-scoped receipt; it performs no additional
  domain mutation and commits the receipt before acknowledging the Kafka offset.
- Define atomic deduplication, trusted producer/tenant authorization, ordered offset
  progression, bounded retries/quarantine, and independently controlled consumer
  lifecycle without claiming atomic Kafka/PostgreSQL commits or exactly-once delivery.
- Freeze the v1 envelope and fingerprint contract, and define a drain gate before
  changing a topic route while matching outbox events remain unresolved.

## Capabilities

### New Capabilities

- `outbox-consumer-deduplication`: durable receipt-only consumption, duplicate
  detection, and redelivery recovery for outbound events.

### Modified Capabilities

- `outbox-publication`: specify Kafka acknowledgment, failure classification, and
  event-type/schema-version topic routing while retaining the existing worker contract.
- `outbox-tenant-security`: specify trusted tenant validation and transaction-local
  RLS context for the outbound consumer.

## Out of Scope

- Implementing or deploying Kafka adapters, brokers, listeners, migrations, or other
  Phase 3 application code as part of this planning change.
- Changing the Phase 2 outbox claim, lease, fencing, retry, audit, or tenant-allowlist
  ownership rules.
- Exactly-once delivery, an atomic Kafka/PostgreSQL transaction, strict global event
  ordering, or proof of broker delivery from simulated publishers.
- Modifying the Phase 2 operational acceptance record or retained PostgreSQL volume.

## Impact

The repository already includes Spring Kafka dependencies and a transport-independent
`OutboxPublisher`/`PublicationOutcome` boundary. Implementation is expected to add
Kafka producer and listener configuration, tests, and a receipt persistence decision;
any schema or role changes must preserve forced RLS and restricted worker privileges.
Broker provisioning, topic policy, ACLs, credentials, and runtime acceptance are
separate operational prerequisites.
Acceptance evidence must cover real Kafka and disposable PostgreSQL behavior, partition-
offset commit failures/rebalances, concurrent deduplication, late producer results, and
quarantine recovery; simulated acknowledgments are not broker evidence.