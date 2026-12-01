# Secured Kafka acceptance evidence record

> Copy this template to the approved, access-controlled evidence location only
> after Stage B is separately authorized. Do not commit the completed record.
> Replace bracketed fields with approved, sanitized values. Do not record
> credentials, private keys, JAAS values, raw payloads, access tokens, live
> tenant data, or sensitive broker/database exception bodies.

## Record identity and decision

| Field | Value |
|---|---|
| Acceptance run ID | `[OPERATOR-ASSIGNED]` |
| Change / authorization reference | `[APPROVED CHANGE ID]` |
| Run start/end (UTC) | `[TIMESTAMPS]` |
| Application Git SHA | `[EXACT APPROVED SHA]` |
| Branch / build reference | `[BRANCH AND CI URL/BUILD]` |
| Reviewer / operator | `[ALIASES OR APPROVED IDENTITIES]` |
| Overall Stage B decision | `Not verified` |
| OpenSpec task 1.5 | `Not verified` — keep unchecked until secured topic, durability, principal, ACL, and secret-backed settings evidence is reviewed. |
| OpenSpec task 2.4 | `Not verified` — keep unchecked until trusted-source ACL, tenant allowlist, and forced-RLS negative tests pass on approved infrastructure. |
| Blockers / stop conditions | `[LIST OR NONE WITH EVIDENCE]` |

Use exactly one status for each item in the record: `Configured`, `Deployed`,
`Tested`, `Passed`, `Failed`, `Blocked`, or `Not verified`. `Tested` means only
that the procedure ran; use `Passed` or `Failed` when the predicate is known.
Never convert configuration or a local mock result into a deployed/pass result.

## Infrastructure inventory

| Component | Approved value / sanitized evidence | Status |
|---|---|---|
| Kafka image | `apache/kafka:4.1.2@sha256:[REGISTRY-VERIFIED INDEX DIGEST]` | Not verified |
| Kafka platform manifest / architecture | `[DIGEST AND APPROVED VM ARCH]` | Not verified |
| PostgreSQL image | `postgres:18.7-trixie@sha256:[REGISTRY-VERIFIED INDEX DIGEST]` | Not verified |
| Ubuntu / Docker Engine / Compose | `[EXACT VERSIONS]` | Not verified |
| Application runtime JDK | `[EXACT VERSION]` | Not verified |
| Kafka cluster ID | `[NON-SECRET UUID]` | Not verified |
| Broker/controller layout | `[REDACTED VM LABELS; 3 BROKERS + 3 CONTROLLERS]` | Not verified |
| Failure domains | `[ONE BROKER AND ONE CONTROLLER PER VM; LIMITATION ACKNOWLEDGED]` | Not verified |
| PostgreSQL instance and volume | `[DEDICATED HOST LABEL; UNIQUE VOLUME NAME; REDACTED IF REQUIRED]` | Not verified |
| Acceptance runner | `[HOST LABEL; EXACT APP SHA]` | Not verified |
| Firewall / routing review | `[CHANGE ID; RULE EXPORT EVIDENCE REF; PRIVATE PATHS ONLY]` | Not verified |
| Sizing / measured headroom | `[CPU, RAM, DISK, HEAP, EVENT RATE/SIZE, RETENTION, GROWTH]` | Not verified |

## Kafka security and durability evidence

| Control | Sanitized observation / evidence reference | Status |
|---|---|---|
| Internal broker TLS/mTLS | `[CA, SAN/hostname result, protocol floor, redacted handshake result]` | Not verified |
| Controller TLS/mTLS | `[QUORUM PEER IDENTITY / HANDSHAKE RESULT]` | Not verified |
| Application TLS/SASL | `[PRODUCER, RECEIPT, QUARANTINE AUTH RESULTS; NO CREDENTIAL VALUES]` | Not verified |
| Admin identity | `[SHORT-LIVED ID ALIAS; RESTRICTED PATH; ROTATION/DISPOSAL RESULT]` | Not verified |
| Effective ACLs | `[SANITIZED EXPORT REF; SOURCE/QUARANTINE/GROUP ALLOW/DENY; WILDCARD CHECK]` | Not verified |
| Unauthorized producer | `[PRINCIPAL ALIAS; BROKER DENIAL; NO SOURCE RECORD/RECEIPT]` | Not verified |
| Topic creation policy | `[AUTO-CREATE DISABLED; ADMIN OWNERSHIP]` | Not verified |
| Source topic policy | `[REDACTED NAME/ALIAS; PARTITIONS; RF; MIN ISR; RETENTION; CLEANUP; LIMITS]` | Not verified |
| Quarantine topic policy | `[REDACTED NAME/ALIAS; PARTITIONS; RF; MIN ISR; RETENTION; CLEANUP; LIMITS]` | Not verified |
| Internal offsets topic | `[REPLICATION FACTOR / ISR / CONFIG EVIDENCE]` | Not verified |
| Producer durability | `[ACKS=ALL, IDEMPOTENCE, REQUEST/DELIVERY LIMITS]` | Not verified |
| Broker quorum / ISR baseline | `[3/3 VOTERS; PER-TOPIC REPLICAS/LEADERS/ISR]` | Not verified |
| Observability access | `[APPROVED COLLECTOR; JMX/MANAGEMENT RESTRICTIONS]` | Not verified |

### Topic inventory

| Topic alias | Route / purpose | Partitions | RF | Min ISR | Retention / cleanup | Size compatibility | ACL evidence |
|---|---|---:|---:|---:|---|---|---|
| `[SOURCE ALIAS; notification.created v1]` | `[APPROVED ROUTE]` | `[N]` | `3` | `2` | `[APPROVED]` | `[PRODUCER/BROKER/CONSUMER]` | `[REF]` |
| `[QUARANTINE ALIAS]` | `[APPROVED QUARANTINE SETTING]` | `[N]` | `3` | `2` | `[APPROVED]` | `[PRODUCER/BROKER/REPLAY]` | `[REF]` |

## PostgreSQL and tenant-isolation evidence

| Control | Sanitized observation / evidence reference | Status |
|---|---|---|
| Database identity | `crud_rest_apis` on the dedicated instance only | Not verified |
| Migrations | `[V1–V5 VERSION / HISTORY / OWNER]` | Not verified |
| `crud_outbox` role | `[NON-OWNER; NO MEMBERSHIP/BYPASSRLS; EXACT LIFECYCLE GRANTS]` | Not verified |
| `crud_event_consumer` role | `[NON-OWNER; NO INHERITANCE/BYPASSRLS; SELECT/INSERT ONLY ON processed_event]` | Not verified |
| Application/migration identities | `[SEPARATE ROLE ALIASES AND REVIEWED GRANTS]` | Not verified |
| Forced RLS | `[PROTECTED TABLES; ENABLE/FORCE; POLICY EVIDENCE]` | Not verified |
| Missing/invalid tenant context | `[NEGATIVE TEST AND SQLSTATE/RESULT]` | Not verified |
| Cross-tenant access | `[SYNTHETIC TENANT ALIASES; DENIED RESULT]` | Not verified |
| UPDATE/DELETE/unrelated grants | `[NEGATIVE PRIVILEGE RESULTS]` | Not verified |
| Pool reuse | `[TENANT A THEN B ON REUSED CONNECTION; NO CONTEXT LEAK]` | Not verified |
| Synthetic fixtures | `[ALIASES/HASHES ONLY; NO LIVE TENANT IDENTIFIERS]` | Not verified |

## Event and offset ledger

| Case / event alias | Event ID alias | Aggregate alias | Outbox state/attempt | Broker record/offset | Receipt count/result | Group offset | Evidence ref |
|---|---|---|---|---|---:|---:|---|
| `[A01/A02...]` | `[REDACTED OR HASHED]` | `[SYNTHETIC ALIAS]` | `[OBSERVED TRANSITIONS]` | `[TOPIC ALIAS/PARTITION/OFFSET]` | `[COUNT/RESULT]` | `[BEFORE/AFTER]` | `[REF]` |

Do not include raw key/value bytes, serialized payloads, credentials, or live
tenant IDs here. Preserve only redacted metadata and the stable-identity
comparison result needed to demonstrate deduplication.

## A01–A15 result matrix

For `Fault source`, write `Broker observed`, `Database observed`, `Injected`,
`Mixed`, or `Not applicable`. Keep actual broker denial/ISR/metadata/commit
observations separate from mocked exceptions, test interceptors, or controlled
client-side failures.

| ID | Status | Fault source | Expected predicate / concise outcome | Evidence reference | Operator / reviewer |
|---|---|---|---|---|---|
| A01 confirmed broker acknowledgment | Not verified | Not applicable | `[PUBLISHED ONLY AFTER BROKER METADATA AND CURRENT FENCED FINALIZATION]` | `[REF]` | `[INITIALS]` |
| A02 full ingestion-to-receipt | Not verified | Not applicable | `[ATOMIC DOMAIN/OUTBOX; ONE RECEIPT; OFFSET AFTER RECEIPT]` | `[REF]` | `[INITIALS]` |
| A03 matching replay | Not verified | Not applicable | `[SAME FINGERPRINT; ONE RECEIPT; DUPLICATE NO-OP]` | `[REF]` | `[INITIALS]` |
| A04 conflicting identity | Not verified | Not applicable | `[CONFLICT, NOT SUCCESSFUL DUPLICATE; CONFIRMED QUARANTINE]` | `[REF]` | `[INITIALS]` |
| A05 unauthorized producer | Not verified | Not applicable | `[BROKER AUTHORIZATION DENIAL; NO SOURCE RECORD/RECEIPT]` | `[REF]` | `[INITIALS]` |
| A06 tenant allowlist rejection | Not verified | Not applicable | `[NO RECEIPT; QUARANTINE BEFORE OFFSET; BROKER ACK IS SEPARATE]` | `[REF]` | `[INITIALS]` |
| A07 forced RLS/role boundaries | Not verified | Not applicable | `[NO OWNER/BYPASS; TENANT AND PRIVILEGE DENIALS; POOL SAFE]` | `[REF]` | `[INITIALS]` |
| A08 principal isolation | Not verified | Not applicable | `[ALLOW/DENY MATRIX; NO APP WILDCARDS]` | `[REF]` | `[INITIALS]` |
| A09 active rebalance | Not verified | `[SOURCE]` | `[NO SKIP; COMMIT/ROLLBACK AND REDELIVERY DETERMINISTIC]` | `[REF]` | `[INITIALS]` |
| A10 offset uncertainty | Not verified | `[INJECTED VS BROKER OBSERVED]` | `[RECEIPT UNIQUE; SAFE REDELIVERY; OFFSET NOT UNSAFELY ADVANCED]` | `[REF]` | `[INITIALS]` |
| A11 quarantine failure | Not verified | `[SOURCE]` | `[SOURCE OFFSET HELD UNTIL QUARANTINE CONFIRMED]` | `[REF]` | `[INITIALS]` |
| A12 one-VM loss | Not verified | Broker observed | `[2/3 QUORUM; MEASURED ISR/WRITE OUTCOME; RECOVERY]` | `[REF]` | `[INITIALS]` |
| A13 insufficient ISR | Not verified | Broker observed | `[ISR BELOW 2; NO FALSE PUBLISHED; RECOVERY]` | `[REF]` | `[INITIALS]` |
| A14 late Kafka acceptance | Not verified | `[SOURCE]` | `[UNKNOWN/STALE FENCE; STABLE ID; DUPLICATE SAFE]` | `[REF]` | `[INITIALS]` |
| A15 observability/shutdown | Not verified | Not applicable | `[SANITIZED SIGNALS; BOUNDED STOP; RECOVERY]` | `[REF]` | `[INITIALS]` |

## Evidence review and sign-off

- Sanitization review completed by: `[IDENTITY / UTC]`
- Credential/secret scan result and scope: `[EVIDENCE REF; NO VALUES IN THIS RECORD]`
- Broker/operator review of effective topic settings, ACLs, TLS, and ISR: `[IDENTITY / REF]`
- Database/security review of migrations, grants, forced RLS, and negative tests: `[IDENTITY / REF]`
- Application owner review of exact SHA and state/receipt/offset evidence: `[IDENTITY / REF]`
- Unresolved risks / blocked tests: `[LIST; DO NOT OMIT]`
- Final decision: `[PASS / FAIL / BLOCKED / NOT VERIFIED; NEVER “PRODUCTION READY” FROM THIS ACCEPTANCE ALONE]`
- OpenSpec checkbox authorization/reference: `[REVIEW REFERENCE; TASKS 1.5/2.4 REMAIN OPEN UNTIL EVIDENCE IS APPROVED]`