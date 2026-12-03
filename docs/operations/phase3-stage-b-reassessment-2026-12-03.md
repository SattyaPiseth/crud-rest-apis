# Phase 3 Stage B readiness reassessment

Assessment date: **2026-12-03**. Reviewed application baseline:
`37301b650c34ce36e79c3bbb4424812e753ba0bc` (PR #11 merge).

**Decision: NO-GO for Stage B deployment and secured-broker acceptance.**
Application preparation is implemented and has regression evidence. The
remaining gate is approved infrastructure execution and observed security and
durability evidence. This assessment authorizes no deployment, connection,
credential generation, migration, fault injection, or task closure.

## Evidence and scope

- Source at the pinned main revision was inspected for the controls below. Application code,
  dependencies, security settings, and OpenSpec task states were not changed.
- The Jenkins build #187 console log supplied for review
  records checkout and scanner SCM revision equal to the baseline, 314 executed
  tests with zero skipped, successful test execution, validated JUnit/JaCoCo
  reports, import of one JaCoCo report, and pipeline SUCCESS.
- That build completed Sonar analysis
  `e3384445-dddc-4fe6-af2d-01051083d338` with Quality Gate OK. The December 2 MCP
  verification reported zero open/new issues, bugs, vulnerabilities, code smells,
  or hotspots awaiting review; coverage 99.3%, line coverage 99.9%, branch
  coverage 98.3%, duplication 0%. These are recorded results for the reviewed
  baseline, not a fresh December 3 scan or an infrastructure security audit.
- Phase 2 is archived. The active [Phase 3 task list](../../openspec/changes/add-kafka-broker-integration-and-idempotent-consumer/tasks.md)
  has 17/19 tasks checked. Tasks 1.5 and 2.4 remain open.
- Existing broker integration tests use a disposable single-node plaintext
  broker. They verify application behavior, not secured replicated operation.
  No completed Stage B evidence record or new operator approval was supplied
  for this reassessment. This is an evidence gap; it does not establish whether
  an external operator has independently provisioned infrastructure.

## Application hardening: implemented versus unverified

| Previously identified concern | Evidence in main | Remaining boundary |
|---|---|---|
| Secret-bearing configuration diagnostics | `KafkaOutboxSettings`, `KafkaReceiptConsumerSettings`, `KafkaQuarantineSettings`, `KafkaConfigurationSupport.SecuritySettings`, and `OutboxReceiptSettings` override `toString()` to omit/redact sensitive fields; sentinel tests exist. | Review sanitized runtime logs on the acceptance runner. Static review does not certify every library/agent log. |
| Weak Kafka client security | [`SecuredEnvironmentConfiguration`](../../src/main/java/sattya/piseth/crudrestapis/config/SecuredEnvironmentConfiguration.java) validates SASL_SSL, SCRAM-SHA-512, HTTPS hostname verification, TLS 1.2/1.3, distinct configured principals among enabled clients, matching JAAS usernames, and absolute readable nonempty truststore files. | Activate the opt-in `secured` profile; prove effective settings, actual TLS/SASL handshakes, certificates, ownership, and broker-side identities. File readability is not certificate validation. |
| Weak JDBC transport settings | The same guard requires active JDBC URLs to use `sslmode=verify-full` and an absolute readable nonempty `sslrootcert`; rejects URL credentials, duplicate TLS keys, and other SSL options. Ten focused configuration tests cover positive and rejection paths. | Prove actual CA/SAN validation, negative trust/hostname behavior, HBA policy, and restricted credentials on the isolated database. |
| Tenant context set before authorization | [`OutboxReceiptStore.recordReceipt()`](../../src/main/java/sattya/piseth/crudrestapis/outbox/consumer/OutboxReceiptStore.java) checks the trusted tenant allowlist before entering the receipt transaction and setting transaction-local `app.tenant_id`. | Task 2.4 also requires trusted-source write ACLs and tenant/RLS evidence using deployed restricted identities. Its open checkbox does not mean the application allowlist check is missing. |
| Unconfirmed publication or unsafe offset progress | Both publishers require non-null send results and metadata `hasOffset()`; producer settings use `acks=all` and idempotence. The listener persists a receipt or completes quarantine before acknowledging. Existing failure/recovery tests cover these boundaries. | Prove actual replicated acknowledgments, denied quarantine writes, replay, and offset recovery on the secured cluster. |
| SCRAM provisioning tool absent | The separate [SCRAM utility](../../scripts/infra/kafka-acceptance/README.md) and mock tests exist; it is outside the application runtime build. | Independent security/operator review, Linux owner/mode checks, and authorized execution remain unverified. It does not provision topics or ACLs. |

The previously documented application hardening is present; this focused review
does not identify a missing implementation of those controls. It is not an
exhaustive security audit. The profile is intentionally opt-in and integrations
remain disabled by default; deploy-time enforcement and actual handshakes are
still required.

## Confirmed acceptance blockers

The missing items below refer to approved inputs/evidence in the reviewed
materials. Use protected operator records for concrete addresses and secret
references; never place secrets or live tenant data in Git.

| Required input or evidence | Owner / minimum completion evidence |
|---|---|
| Stage B authority | Named operator/reviewer, approved change reference, exact application SHA, isolated asset inventory, execution window, stop/rollback conditions, and separate permissions for credential/role/topic/ACL changes, migrations, and fault tests. A successful CI run is not deployment authorization. |
| Infrastructure | Approved three-VM broker/controller placement, separate runner and fresh PostgreSQL instance/volume, private DNS/IP/NICs and ports, firewall rules, architecture/image digests, UID/GID and mount permissions, storage/log retention, resource headroom, time synchronization, and monitoring/evidence location. Validate rendered configurations and remove placeholders before authorized start. |
| TLS and secrets | Approved CA/SAN inventory and rotation/revocation process; internal broker/controller and admin mTLS; application SASL_SSL/SCRAM-SHA-512 with hostname verification; protected runtime mounts/secret references and ownership. Record successful and negative trust/authentication checks without secret values. |
| Principals and ACLs | Separate outbox-producer, receipt-consumer, quarantine-publisher, and unauthorized-test identities. Capture effective ACLs, including wildcard/prefix grants, and actual allowed/denied operations. Only the trusted publisher may write the source topic; the negative-test identity must not gain that permission. Follow the exact ACL matrix in the runbook. |
| Topics and durability | Approved source route, quarantine topic, consumer group, partition/retention/cleanup/size policies; RF=3, min.insync.replicas=2, compatible internal-topic replication, producer acks=all/idempotence, controller quorum and ISR observations, and authorized failure/recovery evidence. |
| PostgreSQL security | Unique isolated instance/volume, approved endpoint CA/SAN and HBA source policy, separate migration/application/worker/consumer roles and secret references, migrations through V5, synthetic tenant allowlist/fixtures, effective grants/ownership/role flags, FORCE RLS, cross-tenant and absent-context denials, forbidden writes, and pool-context isolation using actual restricted identities. |
| Acceptance record | Reviewed results for A01-A15 with exact revision/configuration references, sanitized metrics/logs and evidence timestamps. Distinguish broker-observed failures from injected acknowledgment/late-result failures. Blank templates and mocks are not acceptance records. |

## Minimal plan to close tasks 1.5 and 2.4

1. **Operator/reviewer: complete and approve the input ledger.** Use the existing
   [acceptance runbook](kafka-acceptance.md#operator-input-ledger--all-required-before-stage-b)
   and [evidence template](kafka-acceptance-evidence-template.md). Select the
   reviewed baseline explicitly. Confirm isolation from the existing Compose
   database and production assets. Review the SCRAM utility and required fault
   harnesses; record missing harnesses as blockers.
2. **Operator: after separate authorization, execute the existing Stage B
   sequence.** Validate images/rendered configuration and protected files,
   prepare the isolated TLS database and roles, provision reviewed identities,
   bootstrap the approved cluster, and configure topics/ACLs. Do not rebuild
   already implemented application controls or weaken checks for acceptance.
3. **Close 1.5 only after infrastructure evidence is reviewed.** Require real
   client authentication/hostname verification, effective topic/ACL/principal
   exports, secret-delivery evidence, quorum/ISR/topic settings, and observed
   acknowledgment/authorization/durability outcomes, including A01, A05, A08,
   A12 and A13. Configuration alone is insufficient.
4. **Close 2.4 only after provenance and tenant isolation pass.** Run A05-A08
   with the actual publisher, denied producer, receipt identity, and restricted
   database role. Prove source-write restriction, consumer allowlist rejection
   before receipt/RLS context, forced RLS and role denials, pool isolation, and
   quarantine-before-offset behavior for rejected records.
5. **Complete Phase 3 acceptance separately.** Finish A01-A15, including
   ingestion/replay/conflict, active-transaction rebalance, offset uncertainty,
   quarantine failure, late acknowledgment, and bounded shutdown. Obtain
   reviewer sign-off and traceability before updating task states or archiving.
   Any failed or unverified required predicate keeps the acceptance decision
   NO-GO. Retain approvals and completed evidence outside Git as instructed by
   the template; reference sanitized record IDs in the eventual task update.

## Outdated documentation and separate release gates

- The old README statements that no Kafka publisher/listener is shipped are
  superseded by the implementation. This review updates them.
- The [December 1 assessment](phase3-pre-stage-b-security-readiness.md) describes
  an uncommitted baseline, 304 tests, six configuration tests, and an earlier
  acknowledgment check. Preserve it as historical evidence. Current main has
  committed hardening, ten configuration tests, metadata-offset validation,
  and the 314-test Jenkins evidence above. Its operational NO-GO still applies
  because no new secured acceptance record is available.
- [Local identity integration](../development/identity-broker.md#local-validation-status)
  already has documented development evidence. Production identity provisioning
  and lifecycle operations remain a separate release gate, not missing local
  implementation.
- Production ingress/rate limiting, backup restoration, HA/capacity and load
  validation, long-term retention, and deployment operations are broader release
  gates. Email/push delivery, preference enforcement, templates/destinations,
  delivery history, and SSE are separate product scope.
- Jenkins #187 still resolves `shared-library@master`; the immutable library pin
  requested in `SECURITY-REVIEW.md` is not demonstrated. Its Java-27 analyzer
  compatibility warning remains a platform assurance item. The scanner log says
  dependency analysis was skipped, so zero Sonar vulnerabilities is not a claim
  of a completed dependency/SCA audit. These are separate release/CI assurance
  gates; they do not justify reopening completed Kafka implementation work.

No Stage B task was marked complete and no infrastructure was contacted in this
reassessment. Reassess GO only when approved inputs and observed evidence above
are available.
