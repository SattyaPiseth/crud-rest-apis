## ADDED Requirements

### Requirement: Separate receipt-only outbound consumer

The system SHALL consume supported outbound `notification.created` v1 records through a
distinct same-application listener and SHALL persist a tenant-scoped receipt without
performing an additional domain mutation. A committed receipt means the logical event
was validated and durably recorded by this consumer; it does not mean an end user
received a notification.

#### Scenario: New outbound event is received

- **WHEN** an authorized listener receives a valid `notification.created` v1 envelope
- **THEN** it records one durable receipt for the logical consumer and event
- **AND** it does not create or update a notification, recipient, inbox item, or delivery.

#### Scenario: Inbound notification request is consumed

- **WHEN** an inbound `NotificationRequestedEvent` is received
- **THEN** the existing `NotificationEventConsumer` and ingestion/idempotency behavior
  remain unchanged
- **AND** the outbound receipt listener does not interpret it as a `notification.created`
  record.

### Requirement: Tenant-authorized receipt persistence

The outbound consumer SHALL validate tenant identity against trusted consumer
configuration before setting tenant context, and SHALL persist receipts using a
transaction-local RLS context and a least-privilege database identity.

#### Scenario: Tenant is authorized

- **WHEN** the event tenant is in the consumer's trusted allowlist
- **THEN** the consumer establishes that tenant in the same database transaction and
  connection used for receipt persistence
- **AND** PostgreSQL forced RLS applies to the receipt operation.

#### Scenario: Tenant is not authorized

- **WHEN** the envelope tenant is absent, malformed, or outside trusted configuration
- **THEN** no tenant context is derived from the message and no receipt is committed
- **AND** the record is not acknowledged as successfully processed.

#### Scenario: Database role is inspected

- **WHEN** the outbound receipt role is provisioned
- **THEN** it is non-owner, non-inheriting, and does not have `BYPASSRLS`
- **AND** it has only the required `SELECT` and `INSERT` access to `processed_event`
- **AND** it cannot write outbox or domain data and is distinct from `crud_outbox`.

### Requirement: Durable event receipt deduplication

The system SHALL identify a receipt by tenant, stable producer identity, logical
consumer name, and event ID, and SHALL compare a deterministic fingerprint of the full
immutable publication envelope when an identity already exists.

#### Scenario: First receipt is inserted

- **WHEN** no matching tenant/producer/consumer/event identity exists
- **THEN** the consumer inserts one receipt whose `notification_id` is the event's
  `aggregateId`
- **AND** the fingerprint covers event ID, tenant ID, aggregate ID, event type, schema
  version, and payload while excluding Kafka delivery metadata.

#### Scenario: Matching event is redelivered

- **WHEN** a receipt with the same identity and fingerprint already exists
- **THEN** the duplicate is treated as an idempotent no-op
- **AND** no second receipt or domain mutation is created.

#### Scenario: Event ID is reused with different content

- **WHEN** a receipt identity exists but the immutable-envelope fingerprint differs
- **THEN** the consumer reports a bounded conflict classification
- **AND** it does not acknowledge the record as successfully processed.

#### Scenario: Receipt references the wrong notification

- **WHEN** the event's tenant and aggregate ID do not identify the notification required
  by the receipt foreign key
- **THEN** the database rejects the receipt
- **AND** the record is not acknowledged as successfully processed.

#### Scenario: Two matching duplicates arrive concurrently

- **WHEN** concurrent deliveries attempt to reserve the same tenant/producer/consumer/
  event ID with the same fingerprint
- **THEN** the database unique key permits exactly one receipt insertion
- **AND** the losing transaction reads the committed receipt and treats the delivery as
  an idempotent no-op without repeating a domain effect.

#### Scenario: Conflicting duplicates race

- **WHEN** concurrent deliveries use the same receipt identity but different immutable
  envelope fingerprints
- **THEN** unique-key arbitration yields one stored receipt and the other delivery is
  classified as a conflict, never as a successful duplicate.

#### Scenario: Fingerprint encoding is stable

- **WHEN** the consumer fingerprints an envelope
- **THEN** it uses SHA-256 over the versioned `outbox-receipt-fingerprint-v1` canonical
  encoding: ASCII domain prefix plus zero byte; event, tenant, and aggregate UUID bytes;
  32-bit big-endian schema version; then unsigned 32-bit big-endian UTF-8 byte lengths
  and bytes for event type and exact payload string, in the documented order
- **AND** it stores lowercase 64-character hexadecimal and excludes Kafka delivery
  metadata and serializer-dependent envelope bytes.

### Requirement: Receipt commit precedes Kafka offset acknowledgment

The system SHALL disable Kafka auto-commit and acknowledge a source offset only after the
corresponding receipt transaction commits, using synchronous record-level commits on the
consumer thread. Processing and offset progression SHALL remain serial per partition,
with no out-of-order asynchronous acknowledgments, and SHALL rely on receipt
deduplication to recover a crash between database commit and offset acknowledgment.

#### Scenario: Processing fails before receipt commit

- **WHEN** receipt insertion or its transaction fails before commit
- **THEN** the source offset is not acknowledged
- **AND** Kafka may redeliver the record for processing.

#### Scenario: Process crashes after receipt commit

- **WHEN** the receipt transaction commits but the process crashes before acknowledging
  the source offset
- **THEN** redelivery finds the matching receipt and becomes an idempotent no-op
- **AND** the offset is acknowledged only after that successful duplicate check.

#### Scenario: Database is temporarily unavailable

- **WHEN** the receipt database operation fails transiently
- **THEN** the source record remains eligible for redelivery
- **AND** the listener does not acknowledge it before a receipt commit.

#### Scenario: Offset commits preserve partition order

- **WHEN** records from a partition are processed
- **THEN** the record listener processes and acknowledges them serially in offset order
- **AND** no later offset is committed past an earlier record whose receipt transaction
  has not committed.

#### Scenario: Offset commit fails or is uncertain

- **WHEN** the synchronous Kafka group-offset commit fails or its result is uncertain
  after a receipt committed
- **THEN** the consumer does not skip the record or claim confirmed offset progress
- **AND** a replay is safe because the receipt is already durable and deduplicated.

#### Scenario: Partition is revoked during receipt processing

- **WHEN** a rebalance revokes a partition after receipt commit but before its offset
  commit
- **THEN** no asynchronous work acknowledges the revoked partition later
- **AND** any redelivery after reassignment is handled as a matching receipt duplicate.

### Requirement: Govern poison records without silent loss

The system SHALL preserve malformed, unsupported, unauthorized, or conflicting records
through a bounded, operator-visible quarantine policy and SHALL NOT silently discard
them or acknowledge them as successfully processed.

#### Scenario: Poison record is quarantined

- **WHEN** a deterministic record error reaches the configured quarantine policy
- **THEN** the original record is written to the protected quarantine destination with a
  bounded failure classification
- **AND** the source offset is acknowledged only after quarantine publication is
  confirmed.

#### Scenario: Quarantine acknowledgment is uncertain

- **WHEN** quarantine publication times out or its acknowledgment is lost
- **THEN** the source offset remains unacknowledged
- **AND** a duplicate quarantine record is permitted on recovery.

#### Scenario: Quarantine destination is unavailable

- **WHEN** the quarantine destination cannot confirm acceptance
- **THEN** the source record remains recoverable and is not silently discarded.

#### Scenario: Transient database retry bound is exhausted

- **WHEN** a transient receipt-database failure reaches its configured attempt or
  elapsed-time bound
- **THEN** the consumer pauses or stops the affected processing path, reports degraded
  health and a bounded alert, and leaves the source offset unacknowledged
- **AND** it does not spin in a hot loop or misclassify the outage as poison.

#### Scenario: Quarantine retry bound is exhausted

- **WHEN** the quarantine destination cannot confirm acceptance within its bounded
  retry policy
- **THEN** the consumer pauses or stops and alerts without acknowledging the source
  offset
- **AND** recovery resumes from the original source record.

#### Scenario: Quarantine send is accepted but acknowledgment is lost

- **WHEN** the quarantine broker accepts a record but its acknowledgment is uncertain
- **THEN** the source offset remains unacknowledged
- **AND** retry uses a stable quarantine identity derived from consumer group and source
  topic/partition/offset, so duplicate quarantine records are recognizable.

#### Scenario: Quarantined record is replayed

- **WHEN** an operator replays a quarantined source record
- **THEN** it re-enters normal envelope, provenance, tenant, and receipt validation
- **AND** quarantine acceptance itself is not treated as successful receipt processing.

### Requirement: Independently controlled consumer lifecycle

The outbound receipt listener SHALL be independently configurable, disabled by default,
and isolated from producer/worker activation.

#### Scenario: Consumer is disabled

- **WHEN** the receipt consumer is not explicitly enabled
- **THEN** it does not subscribe, process records, or commit offsets
- **AND** producer/outbox-worker activation remains independently controlled.

#### Scenario: Consumer starts with invalid configuration

- **WHEN** the consumer is enabled without a valid group ID, allowed source topic,
  trusted tenant configuration, database role/grants, or bounded resources
- **THEN** listener activation fails closed with sanitized diagnostics.

#### Scenario: Consumer shuts down with in-flight work

- **WHEN** graceful shutdown begins while a record is being processed
- **THEN** the consumer stops new dispatch and bounds its wait for the receipt transaction
- **AND** it acknowledges only a committed receipt, leaving incomplete work replayable.