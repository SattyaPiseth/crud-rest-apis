# Kafka 4.1.2 KRaft acceptance nodes

## Stage A only

These are reviewed deployment examples, not an authorization to deploy. Do not
run `docker compose up`, `docker compose run`, Kafka storage formatting, or any
broker command during Stage A. Stage B requires a separate explicit operator
authorization, approved inputs from `docs/operations/kafka-acceptance.md`, and
the exact approved application SHA. Never use the root `compose.yaml`, its
PostgreSQL database, or its named volume for acceptance.

## Image provenance and behavior

Use the official Apache JVM image, not `apache/kafka-native` (Apache documents
the native image as experimental and intended for local development/testing).
The Compose file pins both the version tag and the multi-platform registry
manifest digest:

```text
apache/kafka:4.1.2@sha256:5cc2a2fd93fa2687b44015eee04fb2c3edd9e526bd64bf8bec5ff1e268772e0e
```

The Docker Hub tag metadata was checked against the official registry on
2026-11-30. It reported the above OCI index digest, with platform manifests
`linux/amd64` `sha256:d50ab7b5df612b3c303f9d8afe8fee59626a5de798addfd626fe1924e3205965`
and `linux/arm64` `sha256:4a07b91bf81b35fcc2aaabf3ab6e72aba68d3bb782bce95baba826270c3648da`.
Re-verify the registry digest and approved VM architecture immediately before
Stage B; do not silently substitute a mutable tag or another architecture.

| Source | Verified behavior |
|---|---|
| [Apache Kafka 4.1 Docker guide](https://kafka.apache.org/41/getting-started/docker) | JVM image is `apache/kafka:4.1.2`; native image is not the production-like choice. |
| [Tagged Apache image usage guide](https://github.com/apache/kafka/blob/4.1.2/docker/examples/README.md) | File input is a host directory mounted at `/mnt/shared/config`; it replaces the packaged config. The documented secret mount is `/etc/kafka/secrets`. |
| [Tagged JVM Dockerfile](https://github.com/apache/kafka/blob/4.1.2/docker/jvm/Dockerfile) | Image user is `appuser`; declared volumes are `/etc/kafka/secrets`, `/var/lib/kafka/data`, and `/mnt/shared/config`; default command is `/etc/kafka/docker/run`. |
| [Registry image config for the pinned amd64 manifest](https://hub.docker.com/layers/apache/kafka/4.1.2/images/sha256-d50ab7b5df612b3c303f9d8afe8fee59626a5de798addfd626fe1924e3205965) | Config blob `sha256:69972c3ac7ce245bd7135c7fbe394ccfc7d9226ffa4009412da848748c3c9df6` confirms user `appuser`, entrypoint `/__cacert_entrypoint.sh`, command `/etc/kafka/docker/run`, and the three declared volumes above. |
| [Tagged Docker launch script](https://github.com/apache/kafka/blob/4.1.2/docker/jvm/launch) and [defaults](https://github.com/apache/kafka/blob/4.1.2/docker/resources/common-scripts/configureDefaults) | Default launch calls `KafkaDockerWrapper setup` for config/storage setup; `configureDefaults` supplies a development default cluster ID. Do not use that default for this cluster. |
| [Tagged Kafka JVM launcher](https://github.com/apache/kafka/blob/4.1.2/bin/kafka-run-class.sh) and [Log4j config](https://github.com/apache/kafka/blob/4.1.2/config/log4j2.yaml) | `KAFKA_HEAP_OPTS` and `LOG_DIR` are supported; default Log4j files use hourly rollover in `LOG_DIR`. |
| [Docker Hub tag metadata](https://hub.docker.com/layers/apache/kafka/4.1.2/images/sha256-5cc2a2fd93fa2687b44015eee04fb2c3edd9e526bd64bf8bec5ff1e268772e0e) | Registry tag/index digest and platform image manifests, checked 2026-11-30. |

Apache's tagged `launch` script invokes `KafkaDockerWrapper setup`, which
prepares property files and formats storage; it also tolerates the wrapper's
"already formatted" result. Therefore this Compose file explicitly overrides
the image command with `/opt/kafka/bin/kafka-server-start.sh` and the mounted
property file. A regular start or restart does not invoke that setup/format
wrapper. The inherited image entrypoint is not replaced; the command override
replaces the image's default command only.

The config and secret directories are read-only bind mounts. Data and Kafka
process-log directories are distinct writable bind mounts for the broker and
controller on each VM. The supported Kafka `LOG_DIR` launcher variable directs
Log4j files into the corresponding persistent log mount; Docker's bounded
`json-file` driver separately captures container stdout/stderr.
The upstream Log4j configuration rolls hourly but does not define a retention
period here; size the persistent log paths, monitor disk use, preserve evidence,
and use only an operator-approved retention procedure. Do not add automatic
deletion of logs during acceptance.
`create_host_path: false` is intentional: missing paths must fail closed
instead of silently creating empty or incorrectly located data paths.
The image runs as `appuser`; before Stage B, verify the pinned image's numeric
UID/GID and prepare host directory ownership accordingly. Do not override the
image user or make the directories world-writable. The Compose hardening drops
Linux capabilities and sets `no-new-privileges`; no privileged mode or public
port publishing is used.

All listener ports must be unprivileged because the process runs as `appuser`
with all capabilities dropped. Do not grant `CAP_NET_BIND_SERVICE` to use a
privileged port; select operator-approved unprivileged ports instead.

The Compose file deliberately has no Docker healthcheck. A container process
being alive is not proof of broker readiness, TLS/SASL, controller quorum,
topic policy, or ACL correctness. Stage B must use authenticated Kafka
administration/inspection tools from the approved private path and separately
record controller-quorum and broker/topic health.

## Per-VM configuration inputs

Copy the same Compose file to each approved Kafka VM. On each host, the
operator-provided, non-secret Compose environment file must set absolute paths
for that host's protected config directories, mounted secret directories, and
separate persistent data and process-log directories, plus approved CPU/memory
limits and JVM heap values for broker and controller. It must not contain
passwords or credential material. Required variable names are shown in
`compose.yaml`.

For each VM, render the corresponding pair of examples under
`config/node-1/`, `config/node-2/`, or `config/node-3/` into a protected external
directory. The mounted directory must contain a file named `server.properties`.
The tracked `.properties.example` files intentionally contain `<...>` markers
and are **not runnable**; never mount an unrendered example. Values that are
secrets (for example keystore passwords) must be injected into the protected
rendering process from the approved secret manager, not committed, placed in a
shell argument, printed, or archived. Do not create the external property,
secret, environment, or data directories in this Stage A task.

The six examples use broker node IDs `1`, `2`, `3` and controller node IDs `4`,
`5`, `6`. All six include the same static
`controller.quorum.voters=4@...,5@...,6@...` set. Brokers and controllers are
separate processes; no example sets `process.roles=broker,controller`. Each
node binds only its private interface and uses operator-approved private DNS
in advertised broker/client addresses. Topic names, the consumer group, and
tenant fixtures are not broker properties and remain operator-supplied.

The broker listener separation is:

- `BROKER`: TLS with mutual client-certificate authentication for broker
  replication.
- `CONTROLLER`: TLS with mutual client-certificate authentication for KRaft
  broker/controller and controller/controller communication.
- `CLIENT`: TLS plus SASL/SCRAM-SHA-512; client certificate authentication is
  not required on this listener. Server-certificate and hostname validation
  remain required. TLS 1.2 and 1.3 are the only enabled protocol versions in
  every broker and controller example.
- `ADMIN`: TLS with mutual client-certificate authentication and reachable
  only from the approved admin path. Advertise the admin endpoint for
  AdminClient metadata discovery; clients bootstrapped on `CLIENT` receive the
  endpoint for that listener, not the admin listener. Verify both paths and
  their firewall isolation with the pinned Kafka version before Stage B.

Controller-only examples bind and map only the `CONTROLLER` listener. Broker
examples set `inter.broker.listener.name=BROKER` for broker-to-broker traffic
and map `CONTROLLER:SSL` for their KRaft connections. This follows Kafka 4.1's
role-specific listener guidance; do not add a broker listener to a
controller-only process without a separately verified design. Broker
`advertised.listeners` includes the private ADMIN endpoint so an AdminClient
bootstrapped on that listener can discover all brokers; the listener is still
unreachable from application networks by firewall policy.

The `super.users` examples are exact explicit placeholders for the internal
broker/controller certificate principals and one short-lived admin principal;
they do not grant any application producer, consumer, quarantine, or negative
test identity superuser access. Before enabling the authorizer, the operator
must verify the actual principal strings and bootstrap/provisioning sequence.
The fail-closed setting `allow.everyone.if.no.acl.found=false` is explicit;
effective ACLs still require Stage B inspection.

The broker examples set RF=3 defaults, `min.insync.replicas=2`,
`acks=all` remains the application producer policy, disable automatic topic
creation and unclean leader election, and set replication for the consumer
offset and transaction state topics. Topic creation and effective topic-level
RF/ISR/retention/cleanup/message-size settings remain a separate approved
administrative operation.

The broker inter-node path is TLS, not SASL. SCRAM credentials are stored in
the KRaft metadata log; provision the application SCRAM identities through an
approved secured AdminClient procedure, not a static broker `KafkaServer` JAAS
user list. A separately built Java 4.1.2 AdminClient utility is prepared at
[`scripts/infra/kafka-acceptance`](../../scripts/infra/kafka-acceptance/README.md),
but it is not yet independently approved or used against a broker. Spring
Kafka clients receive their own JAAS configuration and credentials through the
approved protected runtime configuration. Do not mount an unused broker SASL
identity or put application SCRAM secrets in `KAFKA_OPTS`.

## One-time storage formatting — Stage B only

The following is a gated procedure, not an instruction to run now. The
operator must first verify the image digest, each rendered config, all six
unique node IDs, identical voter/cluster settings, secret mount contents,
host data paths, and that every target data directory is genuinely new and
empty. If any target contains `meta.properties` or Kafka data, stop; do not
format or delete it. Use one generated cluster ID for all six nodes and record
it in the redacted evidence record. It is an identifier, not a credential.

On each VM, after loading that VM's approved non-secret Compose environment
file, generate the cluster ID once from the pinned image using
`kafka-storage.sh random-uuid` and securely distribute/record that same ID for
the six explicit format operations. A single authorized operator can generate
it using one node's protected environment:

```text
docker compose --env-file <APPROVED_NODE_ENV_FILE> -f compose.yaml run --rm --no-deps --entrypoint /opt/kafka/bin/kafka-storage.sh broker random-uuid
```

With the rendered broker and controller config directories mounted by Compose,
format the broker and controller once on each VM:

```text
docker compose --env-file <APPROVED_NODE_ENV_FILE> -f compose.yaml run --rm --no-deps --entrypoint /opt/kafka/bin/kafka-storage.sh broker format --config /mnt/shared/config/server.properties --cluster-id <SAME_CLUSTER_ID>
docker compose --env-file <APPROVED_NODE_ENV_FILE> -f compose.yaml run --rm --no-deps --entrypoint /opt/kafka/bin/kafka-storage.sh controller format --config /mnt/shared/config/server.properties --cluster-id <SAME_CLUSTER_ID>
```

Run the matching broker/controller pair on each of the three VMs, using the
same cluster ID and each host's distinct node properties and data mounts. These
commands intentionally omit `--ignore-formatted`, `--standalone`,
`--initial-controllers`, and `--no-initial-controllers`: the `controller.quorum.voters`
property selects the static quorum format. A formatting error or indication
that storage is already formatted is a stop-and-review condition, never a
reason to delete metadata or retry with an override.

Kafka 4.1 identifies static quorum mode when the `kraft.version` feature level
is absent or `0`; level `1` or later uses dynamic quorum metadata and deprecates
`controller.quorum.voters`. This plan intentionally selects static membership.
After startup, verify the observed feature level remains absent/`0`; do not run
`kafka-features.sh upgrade --feature kraft.version=1` or otherwise migrate
quorum mode without a separately reviewed membership and formatting plan.

Only after all six formats are reviewed should the operator start all three
controllers, verify a three-voter quorum, then start brokers and verify broker
registration, listeners, and topic metadata from the approved private admin
path. Ordinary `docker compose up` and host restarts must continue to execute
only `kafka-server-start.sh`; never change the Compose command back to the
stock setup wrapper for already formatted storage.

## Offline validation and sensitive-data rules

Before any authorized deployment, the operator can render Compose without
creating or starting containers:

```text
docker compose --env-file <APPROVED_NODE_ENV_FILE> -f compose.yaml config
```

The environment file must contain only approved resource limits and protected
path references. Inspect the rendered service commands to confirm they invoke
`kafka-server-start.sh` directly, use host networking, have no `ports:` mapping,
mount config/secrets read-only, mount distinct persistent broker/controller
data and log paths, and retain the pinned image digest. Confirm the examples
have no unresolved placeholders in the protected rendered files and that the
six node IDs/voter sets are consistent. Do not run `up`, `run`, `pull`, format,
migration, or Kafka client commands as part of this offline render check.

Never commit `.env` files, rendered properties, JAAS configuration, passwords,
private keys, keystores, truststores, payloads, or live tenant fixtures. Store
sanitized configuration summaries and command outputs only in the approved
evidence location. Keep TLS hostname verification enabled. Keep monitoring and
JMX endpoints private and restricted; add no exporter without operator review.

## Stage A offline validation record

- The Docker Hub API was queried on 2026-11-30 and returned the pinned OCI
  index and `linux/amd64`/`linux/arm64` manifests listed above.
- `docker compose config` completed successfully with Docker Compose 5.7.0.
  Validation supplied only temporary, non-secret resource and path values; it
  did not create those paths, contact a Docker daemon, pull an image, or start a
  service. The rendered output retained the digest and direct startup command,
  host networking, no published ports, `cap_drop: ALL`, read-only config/secret
  mounts, and distinct data/log mounts.
- Static inspection found exactly six process examples, unique node IDs 1–6,
  three broker and three controller roles, and the same three-voter set in all
  six. Security and durability property names were cross-checked against the
  versioned Kafka 4.1 broker, listener, KRaft, and security documentation.
- No literal credential values or non-placeholder password assignments were
  found in the acceptance artifacts. Only `.example` files contain
  explicit secret-injection placeholders.
- The property examples remain non-runnable because host, port, principal,
  message-size, and secret values are intentionally unresolved. They were not
  parsed by a Kafka process; final rendered-config validation is a Stage B
  prerequisite. No Kafka or PostgreSQL command was run.

## References

- [Apache Kafka Docker guide, version 4.1](https://kafka.apache.org/41/getting-started/docker)
- [Apache Kafka KRaft operations, version 4.1](https://kafka.apache.org/41/operations/kraft)
- [Apache Kafka listener configuration, version 4.1](https://kafka.apache.org/41/security/listener-configuration)
- [Kafka 4.1 `KafkaApis`](https://github.com/apache/kafka/blob/4.1.2/core/src/main/scala/kafka/server/KafkaApis.scala) and [`MetadataCache`](https://github.com/apache/kafka/blob/4.1.2/metadata/src/main/java/org/apache/kafka/metadata/MetadataCache.java) pass the connection listener name to broker endpoint/metadata lookup; verify the `CLIENT` and `ADMIN` paths separately with the pinned image before Stage B.
- [Apache Kafka broker configuration, version 4.1](https://kafka.apache.org/41/configuration/broker-configs)
- [Apache Kafka SASL/SCRAM, version 4.1](https://kafka.apache.org/41/security/authentication-using-sasl)
- [Apache Kafka security overview, version 4.1](https://kafka.apache.org/41/security/security-overview)
- [Tagged Docker image usage guide](https://github.com/apache/kafka/blob/4.1.2/docker/examples/README.md)
- [Tagged JVM Dockerfile](https://github.com/apache/kafka/blob/4.1.2/docker/jvm/Dockerfile)
- [Tagged Docker launch script](https://github.com/apache/kafka/blob/4.1.2/docker/jvm/launch)
- [Docker Hub image tag metadata](https://hub.docker.com/v2/repositories/apache/kafka/tags/4.1.2)