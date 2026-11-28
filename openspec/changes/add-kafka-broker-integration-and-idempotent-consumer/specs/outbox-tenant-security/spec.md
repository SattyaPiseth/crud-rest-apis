## ADDED Requirements

### Requirement: Restricted outbound receipt access

The outbound receipt consumer SHALL use a database identity separate from the outbox
publisher and SHALL preserve forced tenant RLS on `processed_event`.

#### Scenario: Consumer role accesses a receipt

- **WHEN** the consumer runs a receipt transaction for an authorized tenant
- **THEN** its dedicated role can select or insert only the required
  `processed_event` rows under transaction-local tenant context
- **AND** it cannot update or delete receipts or access unrelated application tables.

#### Scenario: Outbox worker is inspected

- **WHEN** the `crud_outbox` role is used for publication
- **THEN** it retains no `SELECT`, `INSERT`, `UPDATE`, or `DELETE` access to
  `processed_event` or other domain tables.

#### Scenario: Pooled connection is reused

- **WHEN** a receipt database connection is reused for another tenant
- **THEN** prior transaction-local tenant context does not authorize the next operation.

### Requirement: Trusted Kafka source provenance

The outbound consumer SHALL accept tenant-bearing events only from an allowlisted
source topic whose write ACL is restricted to the trusted application publisher
principal. A tenant UUID or logical producer ID in the record is not proof of source
identity.

#### Scenario: Trusted application publisher writes an allowlisted topic

- **WHEN** a record is read from a configured outbound topic writable only by the
  trusted application publisher principal
- **THEN** the consumer may continue with envelope validation and its independent
  trusted tenant allowlist check.

#### Scenario: Untrusted producer can write or supplies an event

- **WHEN** an unauthorized principal can write an outbound topic, or a record arrives
  from a topic outside the consumer allowlist
- **THEN** consumer activation/configuration is rejected or the record is quarantined
  without creating a receipt
- **AND** the consumer does not trust a claimed producer ID or tenant ID as provenance.

If additional producers are ever required, their authentication and authorization must
be specified explicitly (for example, through a separately trusted signed envelope or
broker boundary); accepting arbitrary producers is outside this change.

The consumer's quarantine publisher identity SHALL be separate from the source-topic
publisher identity and SHALL have write access only to the protected quarantine topic;
the normal consumer identity SHALL retain only its required source-topic/group read
access.

#### Scenario: Forced RLS and restricted grants are verified

- **WHEN** the consumer role and receipt table are provisioned
- **THEN** `processed_event` remains FORCE ROW LEVEL SECURITY protected
- **AND** the role is non-owner, non-inheriting, and has no `BYPASSRLS`, UPDATE, DELETE,
  or unrelated-table privileges
- **AND** startup/operational verification fails closed if those properties are absent.