# Standalone SCRAM-SHA-512 credential provisioner

This utility is an independent Kafka 4.1.2 AdminClient program. It is not on
the Spring Boot application's runtime classpath and does not create topics,
ACLs, certificates, or credentials. It has not been run against a broker.

## Build and tests

From the repository root, build and run only this isolated utility's tests:

```powershell
.\gradlew.bat -p scripts/infra/kafka-acceptance test
```

On Linux or macOS:

```text
./gradlew -p scripts/infra/kafka-acceptance test
```

The utility targets Java 17 bytecode and pins `kafka-clients` to `4.1.2`.
It requires the repository's Gradle wrapper and does not add a dependency to
the application build.

## Protected inputs

The command accepts an operation, absolute paths, and an allowlisted role
alias. It never accepts a password, JAAS string, keystore password, or other
secret value as an argument and does not read secrets from environment
variables. The aliases are limited to `outbox-producer`,
`outbox-producer-blue`, `outbox-producer-green`, `receipt-consumer`,
`receipt-consumer-blue`, `receipt-consumer-green`, `quarantine-publisher`,
`quarantine-publisher-blue`, `quarantine-publisher-green`, and
`unauthorized-producer`.

Before use, an authorized operator must prepare owner-only directories (POSIX
mode `0700`) containing the AdminClient properties, keystore/truststore, and
SCRAM files, plus owner-only files (POSIX mode `0600`), all outside the
repository. The utility checks POSIX permissions or supported Windows
ACLs, requires absolute paths, rejects symlinks for input files, and limits
input sizes. On Windows, only the file owner, `SYSTEM`, and local
`Administrators` may have data access. If the platform's permissions cannot
be verified, the utility fails closed.

The protected AdminClient properties file is UTF-8 Java-properties format. It
must contain only the following settings; its values are supplied by the
approved secret manager or protected-file process, never committed here:

```properties
bootstrap.servers=<private ADMIN listener host:port list>
security.protocol=SSL
ssl.keystore.type=PKCS12
ssl.keystore.location=<absolute path to protected mTLS client keystore>
ssl.keystore.password=<protected-file value>
ssl.key.password=<protected-file value>
ssl.truststore.type=PKCS12
ssl.truststore.location=<absolute path to protected CA truststore>
ssl.truststore.password=<protected-file value>
ssl.endpoint.identification.algorithm=https
ssl.enabled.protocols=TLSv1.2,TLSv1.3
```

The tool rejects SASL settings, unexpected AdminClient options, weaker TLS,
non-PKCS12 stores, unreadable/unprotected stores, and missing mTLS material.
Use the administrator certificate and private ADMIN listener approved for the
isolated acceptance cluster; do not put bootstrap-admin credentials in the
SCRAM files. Hostname verification remains enabled.
If Windows paths are used in Java-properties values, escape backslashes or use
forward slashes so `Properties` parses the path correctly.

For `upsert`, create `<alias>.scram` in the protected directory with exactly
two lines. The password must be a secret-manager-generated base64url value of
32–256 characters (no padding):

```text
principal=<SCRAM username>
password=<secret-manager value>
```

For `revoke`, create `<alias>.principal` with only the principal line; the old
password is not needed to remove a credential. The username is read from this
protected file and is never included in the command output. Do not reuse the
same SCRAM password across producer, receipt-consumer, quarantine, or negative
test principals.

## Invocation and outcomes

Run the standalone application's main class from the separately built module
with this argument shape:

```text
<upsert|revoke> <absolute-admin-properties-path> <absolute-credential-directory> <approved-alias> [...]
```

The only operations are `upsert` and `revoke`. The utility processes aliases
one at a time and prints only aliases and sanitized completion states. It
returns a nonzero exit code for failed or unconfirmed operations and does not
print exception messages, usernames, SCRAM metadata, or input values.

Kafka Admin API timeouts can leave the broker-side result uncertain. A failed
or timed-out item means no success was confirmed; it does not prove that the
broker made no change. The report lists each completed and failed alias, but
multi-user operations are not atomic. Inspect the broker's credential state
using an approved administrative process before reconciling or rerunning a
partial operation. An upsert can safely be reissued for the same alias after
operator review. Revocation first describes the user's SCRAM credentials and
treats an already absent `SCRAM-SHA-512` credential as complete.

## Rotation and revocation procedure

Use blue/green identities; do not rotate a live principal in-place as the
normal rollout:

1. Generate a new SCRAM secret and protected files for the corresponding
   `-blue` or `-green` alias using the approved secret manager.
2. Upsert the new principal with this utility, then separately apply and review
   its least-privilege Kafka ACLs.
3. Validate TLS/SASL authentication and allowed/denied topic and group
   operations using the new identity.
4. Switch the application secret reference to the new identity and verify
   application health and event flow.
5. In a separate reviewed action, remove the old principal's ACLs, then invoke
   `revoke` for the old alias. The utility removes only its SCRAM-SHA-512
   credential; it never alters ACLs.
6. Confirm the old identity can no longer authenticate and retain only
   sanitized evidence.

Do not delete the old credential until the new identity and ACLs have been
validated and the application cutover is confirmed. Rerunning the utility
does not make the sequence atomic and does not undo successful prior users.

## Secret lifetime and limitations

Credential-file bytes and the SCRAM API password byte arrays are cleared on
completion. Java/Kafka may copy configuration values or request data into
internal objects; clearing arrays cannot guarantee immediate erasure from the
heap. Run this short-lived process with heap dumps and core dumps disabled,
debug logging off, restricted process access, and no shell tracing. Do not
archive raw input files, process diagnostics, JVM dumps, or unfiltered logs.
Only sanitized operation results and approved audit evidence may be retained.

This utility has unit tests with mocked Admin API results only. It has not
provisioned real credentials or connected to Kafka. A successful local test
does not prove an ADMIN listener, mTLS certificate, ACL, or secured cluster is
configured correctly.