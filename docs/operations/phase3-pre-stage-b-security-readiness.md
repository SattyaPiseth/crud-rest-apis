# Phase 3 pre-Stage-B security readiness

> Historical assessment from 2026-12-01. For the committed main baseline,
> completed application hardening, Jenkins/Sonar evidence, and remaining
> operator gates, use the [2026-12-03 reassessment](phase3-stage-b-reassessment-2026-12-03.md).
> The older uncommitted-revision, test-count, and acknowledgment descriptions
> below are retained as historical evidence, not current implementation status.

**Assessment date:** 2026-12-01

**Decision:** **NO-GO for Stage B deployment and secured-broker acceptance**

**Original Stage A baseline:** `ee3613fce6b1fbfbba9e71cc99e774426db5a82f` (`main`)

**Latest local verification:** `5f01169ec761a851e56e06d93146a133b47bf3ab` plus the uncommitted changes described below

This evidence retains the original Stage A baseline and records a fresh local
verification of the current `main` checkout plus its uncommitted changes. It is
not a release artifact or evidence for a committed application revision. At
evidence capture, no Stage B deployment, connection to an approved secured
endpoint, credential creation, commit, or push had been performed. Disposable
Testcontainers and migrations were exercised by the local regression suite; no
migration was run against non-disposable infrastructure. OpenSpec tasks `1.5`
and `2.4` remain unchecked.

## Summary

The application now has an opt-in `secured` profile that validates enabled
Kafka clients and active JDBC URLs before integration beans are created. The
settings records redact secret-bearing values. A separately built Kafka 4.1.2
SCRAM AdminClient utility and safe-use instructions are present, with mock-based
tests only. These are local implementation and test results, not proof of
secured infrastructure or production security acceptance.

The guard requires `SASL_SSL`, `SCRAM-SHA-512`, HTTPS hostname verification,
TLS 1.2/1.3, a non-empty readable absolute truststore file, and unique
configured principals matching the supported JAAS username form. JDBC URLs for
active paths require `sslmode=verify-full` and one non-empty readable absolute
`sslrootcert`; URL credentials and conflicting SSL options are rejected. The
Spring profile remains opt-in;
`application-secured.yaml` leaves integrations disabled by default.

## Verification evidence

| Area | Result | Evidence and limits |
|---|---|---|
| Application regression | **Passed** | `clean test jacocoTestReport --no-daemon --stacktrace --warning-mode all`: 304 tests, 0 failures, 0 skipped across 43 JUnit XML reports. The Gradle HTML summary and JUnit XML are local build outputs for `5f01169` plus the uncommitted changes. |
| JaCoCo | **Generated and validated** | `build/reports/jacoco/test/jacocoTestReport.xml`: 271,470 bytes; 21 packages and 2,699 counters. Structural validation passed. This report is for the application Gradle build, not the standalone utility. |
| Secured-profile policy | **Passed locally** | Six focused startup tests cover disabled defaults, unprofiled compatibility, valid three-client/JDBC configuration, weak Kafka values, identity mismatch/duplication, missing active URLs, URL credentials, duplicate/conflicting SSL options, and CA file checks. TLS handshakes were not performed. |
| Secret diagnostics | **Passed locally** | Sentinel tests cover Kafka JAAS, TLS-store passwords, database password, URL, and tenant ID redaction from all five affected settings/security records. |
| SCRAM utility | **Passed locally** | Separate standalone Gradle build/test: 6 tests, 0 failures, 0 skipped. Mocks verify SCRAM-SHA-512 upsert/delete, rerun behavior, per-alias partial failure, cleanup, and sanitized results. No AdminClient connected to Kafka. |
| Utility compiler | **Passed** | Separate build compiles Java 17 bytecode with `-Xlint:all -Werror` under the available JDK. The latest mock test run emitted Byte Buddy dynamic-agent warnings; an earlier run also emitted a `sun.misc.Unsafe` deprecation warning on Java 27. The experimental parser flag is scoped to this test task only. |
| Kafka Compose/config | **Partial, offline only** | The earlier Stage A Compose render succeeded with temporary non-secret values and no daemon/service start. Static templates show three broker IDs, three controller IDs, one static voter set, and the pinned Kafka image reference. Placeholders remain; Kafka has not parsed the rendered properties. |
| Kafka image | **Not verified locally** | The exact `apache/kafka:4.1.2@sha256:5cc2a2fd93fa2687b44015eee04fb2c3edd9e526bd64bf8bec5ff1e268772e0e` image is not cached. It was not pulled. Numeric UID/GID, executable behavior, mount permissions, and startup/shutdown behavior remain unverified. Registry/platform metadata documented in `docker/kafka-acceptance/README.md` must be rechecked before Stage B. |
| PostgreSQL | **Partial** | Existing disposable Testcontainers tests in the full suite cover migrations, restricted roles, forced RLS, tenant context, and pool reuse. The Stage A PostgreSQL configuration was not started; no new TLS-enabled server, CA/SAN handshake, migration, or role provisioning was performed. |
| Warnings | **Observed, non-failing** | The latest full application run printed the known Spring Security test-support reflective final-field warning. An earlier run also printed a Hikari connection-adder refusal against an ephemeral Testcontainers PostgreSQL port after the disposable container stopped; this did not recur in the latest output. No global JVM warning option or Hikari behavior was changed. |
| Git hygiene | **Passed** | `HEAD` is `5f01169`; `git diff --check` returned clean and no staged changes were present. The working tree includes the reviewed hardening changes, pre-existing Stage A files, and the unrelated `docs/operations/kafka-outbox.md` metric edit. Preserve the unrelated metric edit and tooling files outside any approved commit scope. |

The standalone provisioner’s owner-only file enforcement is strict in production.
Because this Windows sandbox gives its test process inherited shared-group ACL
access, functional mock tests use a test-only file-access adapter on Windows;
the strict checker is separately tested to reject the broad ACL. Positive
POSIX `0700` directory/`0600` file behavior should also be exercised on the
approved Linux runner before Stage B.

## Implemented changes

- Overrode `toString()` in `KafkaOutboxSettings`,
  `KafkaReceiptConsumerSettings`, `KafkaQuarantineSettings`,
  `KafkaConfigurationSupport.SecuritySettings`, and `OutboxReceiptSettings`.
  Security maps, database URLs/passwords, tenant identifiers, and sentinels are
  excluded; safe labels and non-secret settings remain useful.
- Added `SecuredEnvironmentConfiguration`, active only under Spring profile
  `secured`. It validates the effective Kafka clients: outbox producer when
  both outbox and Kafka publication are enabled; receipt and quarantine clients
  when the receipt consumer is enabled. It validates `spring.datasource.url`
  when configured or when the API is enabled, the worker URL when outbox is
  enabled, and the receipt URL when its consumer is enabled.
- Added strict JDBC query parsing, including percent-decoded credential keys,
  duplicate `sslmode`/`sslrootcert` rejection, and fail-closed file/path checks.
  The application guard checks for non-empty readable CA/truststore files; the
  PostgreSQL JDBC driver must still perform actual chain and hostname
  verification at connect time.
- Added `application-secured.yaml` with integration activation disabled and
  updated the non-secret acceptance example to select `secured` and carry
  separate non-secret principal placeholders.
- Added the independent utility under
  `scripts/infra/kafka-acceptance/`. It uses the Kafka 4.1.2 Admin API over
  mTLS/`SSL`, accepts only fixed action/role aliases and absolute protected
  paths, reads SCRAM material from files, and reports sanitized per-alias
  results. It does not configure ACLs or topics. Upserts/revocations are
  sequential and not atomic; ambiguous timeouts require broker-side
  reconciliation. Java/Kafka may copy secrets into immutable/internal objects,
  so heap/core dumps and debug logs must remain disabled.
- Updated `docs/operations/kafka-acceptance.md` and
  `docker/kafka-acceptance/README.md` to document the implemented-but-not-yet-
  approved utility and the secured-profile checks.

No `OutboxWorker` claim/retry/lease/fencing/finalization behavior, Kafka offset
ordering, receipt deduplication, tenant-RLS policy, migration, or role-
provisioning SQL was changed. A separate analyzer cleanup in
`KafkaOutboxQuarantinePublisher` now treats a completed non-null send result as
accepted; null results, send failures, and timeouts remain unsuccessful.

## Readiness matrix

| Requirement | Status | What remains |
|---|---|---|
| Secret-safe settings diagnostics | **Implemented and tested** | Recheck through the accepted CI analysis before merge/release. |
| Opt-in secured Kafka/JDBC startup policy | **Implemented and locally tested** | Run exact approved configuration through the profile on a secured endpoint; prove actual TLS/SASL handshakes and PostgreSQL `verify-full` CA/SAN validation. |
| SCRAM provisioner | **Implemented; not approved or run** | Independent security/operator review, verify Linux owner/mode enforcement, then approve a separate Stage B run. No secrets have been generated. |
| Kafka image/configuration | **Configured; runtime unverified** | Re-verify digest/platform, inspect the exact image UID/GID and paths, validate final rendered properties with Kafka 4.1.2, and prove mounts are readable/writable as intended. |
| PostgreSQL TLS/HBA/roles/RLS | **Template and existing disposable tests only** | Deploy only to a newly approved isolated database, verify client certificate/hostname behavior, role grants, forced RLS, and pool reuse with synthetic tenants. |
| Topics, durability, and ACLs | **Blocked** | Operator-provision exact source/quarantine topics and group; verify RF=3, `min.insync.replicas=2`, `acks=all`, internal-topic replication, effective least-privilege ACLs, and unauthorized producer rejection. |
| End-to-end secured acceptance | **Not performed** | Run A01–A15 only on approved isolated infrastructure and record broker-observed versus injected failures separately. |
| OpenSpec `1.5` and `2.4` | **Open** | Keep unchecked until the secured broker/topic, ACL/provenance, tenant allowlist, and database/RLS evidence is reviewed. |

## Operator inputs still required

Before any Stage B execution, obtain and approve:

- Three Ubuntu VM labels, architecture, private IP/DNS/NICs, failure domains,
  CPU/RAM/disk, Docker Engine/Compose versions, NTP, and firewall/security-group
  rules; plus the runner and database placement.
- Exact source topic for `(notification.created, 1)`, quarantine topic, receipt
  group ID, partitions, retention, cleanup policy, maximum record/fetch limits,
  event-rate/size assumptions, replication/ISR policy, and fault-test approval.
- CA/issuance and rotation process, approved SANs, node and admin mTLS
  identities, separate producer/consumer/quarantine/negative-test SCRAM
  principals, protected secret-manager references, and approved file ownership
  and modes.
- Fresh PostgreSQL endpoint and certificate SAN/CA, source CIDRs/HBA rules,
  migration owner and separate application/worker/consumer identities, role
  secret references, synthetic tenant allowlist/fixtures, and a unique
  disposable volume confirmation.
- Exact reviewed application SHA, API issuer/JWK and synthetic JWT inputs if
  API ingestion is enabled, monitoring/evidence location and retention,
  operator/reviewer sign-off, maintenance window, and stop conditions.

## Stage B gate

**Remain NO-GO.** No approved secured Kafka or PostgreSQL endpoint, certificates,
credentials, topics, ACLs, replicated durability evidence, unauthorized
producer denial, or secured endpoint test is available in this work. Local
Testcontainers and mocked utility results do not satisfy those acceptance
requirements. Do not start the Stage A Compose stack, connect to approved
infrastructure, run migrations, generate credentials, or check OpenSpec tasks
`1.5`/`2.4` complete without separate authorization and observed evidence.

## Change inventory

Application files changed for this hardening:

- `src/main/java/sattya/piseth/crudrestapis/config/SecuredEnvironmentConfiguration.java`
- `src/main/java/sattya/piseth/crudrestapis/outbox/kafka/KafkaOutboxSettings.java`
- `src/main/java/sattya/piseth/crudrestapis/outbox/kafka/KafkaConfigurationSupport.java`
- `src/main/java/sattya/piseth/crudrestapis/outbox/consumer/KafkaReceiptConsumerSettings.java`
- `src/main/java/sattya/piseth/crudrestapis/outbox/consumer/KafkaQuarantineSettings.java`
- `src/main/java/sattya/piseth/crudrestapis/outbox/consumer/OutboxReceiptSettings.java`
- `src/main/java/sattya/piseth/crudrestapis/outbox/consumer/KafkaOutboxQuarantinePublisher.java` (separate `java:S2589` cleanup)
- `src/main/resources/application-secured.yaml`
- Focused settings/configuration tests under `src/test/java/sattya/piseth/crudrestapis/`, including `KafkaOutboxQuarantinePublisherTests`.

The separately built tool, its tests and usage guide are under
`scripts/infra/kafka-acceptance/`. The proposed source-control package also
includes the non-runnable Stage A examples under `docker/kafka-acceptance/` and
`docker/postgres-acceptance/`, plus the acceptance YAML, evidence template, and
operations guides under `docs/operations/`; their inclusion does not authorize
deployment. The pre-existing metric edit in `docs/operations/kafka-outbox.md`,
`.codex/`, the internal `.junie/` plan, and generated build output remain
outside the proposed commit scope.
