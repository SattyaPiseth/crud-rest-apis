## ADDED Requirements

### Requirement: Kafka-backed outbox publication

When Kafka publication is explicitly enabled, the system SHALL publish each claimed
outbox event through the existing `OutboxPublisher` boundary, outside database claim and
finalization transactions, and SHALL leave claim ownership, retry scheduling, and
fenced state transitions with `OutboxWorker`. Kafka success requires a successful send
result under `acks=all` and an operator-approved replicated-topic/minimum-ISR policy.

#### Scenario: Kafka confirms durable acceptance

- **WHEN** the Kafka send completes successfully under the configured broker
  acknowledgment policy
- **THEN** the adapter returns `ACKNOWLEDGED`
- **AND** the existing worker may mark the event `PUBLISHED` only after successful
  ownership-checked finalization.

#### Scenario: Kafka reports a late result after the publication deadline

- **WHEN** a send future completes after the worker deadline has returned `UNKNOWN`
- **THEN** the late result cannot change that outcome or finalize the outbox event
- **AND** recovery may republish the same event ID, including when Kafka accepted the
  original send after the caller timed out.

#### Scenario: Failure certainty determines the outcome

- **WHEN** a send failure occurs
- **THEN** `RETRYABLE` is used only when non-acceptance and transient failure are known
- **AND** `PERMANENT` is used only for a definitive event-specific rejection known not
  to have been accepted
- **AND** timeout, interruption, disconnect, or lost response after possible submission
  maps to `UNKNOWN`, regardless of exception class.

#### Scenario: Producer buffer accepts a send but broker has not acknowledged

- **WHEN** a record is only queued locally by the producer
- **THEN** the adapter does not report `ACKNOWLEDGED`.

#### Scenario: Known transient send failure

- **WHEN** the adapter establishes that a broker failure is transient and acceptance
  did not occur
- **THEN** it returns `RETRYABLE`
- **AND** the existing bounded worker retry policy controls the next attempt.

#### Scenario: Permanent event-specific rejection

- **WHEN** serialization or a destination rejection is known to be irrecoverable for
  that event
- **THEN** the adapter returns `PERMANENT`
- **AND** the existing worker records terminal failure without automatic retry.

#### Scenario: Send acknowledgment is uncertain

- **WHEN** a timeout, interruption, or lost response leaves broker acceptance unknown
- **THEN** the adapter returns `UNKNOWN`
- **AND** the event is not marked `PUBLISHED`
- **AND** any later attempt preserves the same event ID.

#### Scenario: Broker accepts but database finalization fails

- **WHEN** Kafka accepts a record but the worker cannot commit its fenced publication
  finalization
- **THEN** recovery may republish the same stable event ID
- **AND** the system does not claim exactly-once publication.

### Requirement: Validated event-type and schema-version routing

The system SHALL route Kafka records only by an exact configured `(eventType,
schemaVersion)` mapping, use `aggregateId` as the record key, and preserve the complete
stable publication envelope.

#### Scenario: Supported event uses its configured route

- **WHEN** a claimed event has exactly one validated route for its event type and
  schema version
- **THEN** the adapter sends it to that configured topic using its aggregate ID as key
- **AND** the serialized value preserves event ID, tenant ID, aggregate ID, event type,
  schema version, and payload across retries.

#### Scenario: Route configuration is invalid

- **WHEN** startup finds a missing required route, invalid topic, or ambiguous mapping
- **THEN** Kafka publisher activation fails closed before it claims events.

#### Scenario: Event has no exact route

- **WHEN** an event type or schema version has no exact configured mapping
- **THEN** the adapter does not derive a topic from tenant or payload data
- **AND** it does not publish to a fallback topic.

#### Scenario: Route changes while matching events remain unresolved

- **WHEN** an operator proposes to change the topic for an event-type/schema-version
  pair that has `PENDING`, `PROCESSING`, `RETRY`, or unresolved `FAILED` events
- **THEN** the route cutover is blocked until claims are quiesced and every matching
  event is published or receives an audited administrative disposition
- **AND** an `UNKNOWN` outcome continues to use the original route until resolved.

#### Scenario: Kafka partitioning by aggregate

- **WHEN** two records have the same aggregate ID
- **THEN** both use the same aggregate-ID record key
- **AND** this keying does not imply strict ordering across retries or partitions.

#### Scenario: V1 notification envelope is serialized

- **WHEN** `notification.created` schema version 1 is published
- **THEN** the JSON envelope contains exactly UUID `eventId`, `tenantId`, and
  `aggregateId`, string `eventType`, integer `schemaVersion`, and the existing serialized
  JSON string `payload`
- **AND** the payload contains `notificationId`, `recipientCount`, and `occurredAt`
- **AND** `occurredAt` remains payload data and v1 does not invent a correlation ID.

#### Scenario: Serialized record exceeds the configured byte limit

- **WHEN** the complete serialized record exceeds the validated UTF-8 byte limit
- **THEN** the adapter does not send it and reports a permanent event-specific failure
- **AND** the event is not retried indefinitely.

### Requirement: Secure and durable Kafka activation

The system SHALL keep Kafka publication disabled unless explicitly enabled with valid
broker, route, and security configuration, and SHALL require broker/topic durability
settings consistent with acknowledged publication.

#### Scenario: Kafka publisher is enabled with valid configuration

- **WHEN** the worker is enabled with exactly one Kafka publisher, valid broker security,
  and pre-provisioned mapped topics
- **THEN** the worker may publish using the configured acknowledgment policy
- **AND** credentials are obtained from approved external configuration, not source files.

#### Scenario: Broker or security configuration is invalid

- **WHEN** required broker connectivity or security configuration is missing or invalid
- **THEN** activation fails closed with sanitized diagnostics
- **AND** no success-reporting fallback publisher is installed.

#### Scenario: Topic durability prerequisites are not met

- **WHEN** topic replication or minimum in-sync replica policy does not meet the
  configured acceptance requirements
- **THEN** deployment/operational acceptance is blocked and the system does not claim
  durable broker acknowledgment.