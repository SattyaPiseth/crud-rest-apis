## 1. Kafka outbox publisher and routing

- [x] 1.1 Add an opt-in Spring Kafka `OutboxPublisher` adapter while preserving the
  exactly-one-adapter activation rule and the existing worker/store boundary.
- [x] 1.2 Configure confirmed broker acknowledgment and map acknowledged, known
  transient, permanent, and uncertain send outcomes to `PublicationOutcome`; enforce
  the worker-supplied deadline, best-effort cancellation, and late-result fencing.
- [x] 1.3 Implement and validate exact `(eventType, schemaVersion)` topic routes,
  aggregate-ID record keys, the exact v1 envelope/payload contract, and a configured
  UTF-8 record-size limit compatible with broker and consumer limits.
- [x] 1.4 Cover route validation, send outcome classification, timeout/lost-ack
  behavior, late completion, stable event identity, and route cutover blocked by
  unresolved matching outbox events.
- [ ] 1.5 Provision source and quarantine topics, ACLs, replication/minimum-ISR policy,
  distinct least-privilege producer/consumer/quarantine identities, and secret-backed
  broker security configuration outside application source.
- [x] 1.6 Document and verify the route-drain rollout gate; retain the old route and
  topic until all matching unresolved events have confirmed publication or audited
  administrative disposition.

## 2. Same-application receipt consumer

- [x] 2.1 Preserve the audited `processed_event` schema/FK and forced-RLS compatibility;
  verify the existing table suffices and add a migration only if an incompatibility is
  demonstrated (do not imply a migration is required).
- [x] 2.2 Reuse `processed_event` with a dedicated receipt store and restricted consumer
  role; use atomic insert-if-absent/read-on-conflict and a versioned canonical SHA-256
  envelope fingerprint with fixed digest test vectors; do not reuse API-bound wiring or
  grant worker access.
- [x] 2.3 Add a distinct outbound listener and receipt-only handler for supported
  `notification.created` events; commit the receipt before synchronous, in-order
  per-partition offset acknowledgment and handle uncertain commit results safely.
- [ ] 2.4 Validate tenant identity against trusted configuration before setting
  transaction-local RLS context; restrict source-topic write ACL to the trusted
  application publisher; keep inbound `NotificationEventConsumer` unchanged.
- [x] 2.5 Test first delivery, matching duplicate, conflicting fingerprint, unauthorized
  tenant, database failure before commit, and crash/redelivery after commit but before
  offset acknowledgment.
- [x] 2.6 Test concurrent same-fingerprint and conflicting-fingerprint deliveries in
  PostgreSQL, including unique-key arbitration, forced RLS, pool reuse, and restricted
  role grants.
- [x] 2.7 Define bounded transient database retry and deterministic poison quarantine;
  preserve source offsets on DLT uncertainty/failure, use stable quarantine identity,
  and verify operator replay.
- [x] 2.8 Make consumer activation independent and disabled by default; validate group,
  subscription, tenant, role, resource, broker/topic connectivity, health, rebalance,
  and bounded-shutdown behavior.

## 3. Verification and operational acceptance

- [x] 3.1 Run focused Kafka producer, routing, consumer, tenant-security, and redelivery
  tests against the approved test broker and isolated database, including late send,
  synchronous offset failure, rebalance, and quarantine failure/replay.
- [x] 3.2 Run the full Gradle regression suite and JaCoCo; verify existing outbox retry,
  fencing, lease recovery, audit, and ingestion-idempotency behavior remains intact.
- [x] 3.3 Record the exact tested revision, broker durability settings, acknowledgment
  evidence, receipt/offset recovery results, and sanitized metrics/log verification.
- [x] 3.4 Keep simulated publisher results distinct from real broker acceptance and do
  not claim exactly-once delivery or atomic Kafka/PostgreSQL commits.
- [x] 3.5 Maintain requirement-to-scenario-to-task-to-verification traceability and
  ensure every new operational or security requirement has an acceptance test/evidence
  item before implementation is considered complete.