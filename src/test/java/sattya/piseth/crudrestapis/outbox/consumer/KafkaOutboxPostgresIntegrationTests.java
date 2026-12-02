package sattya.piseth.crudrestapis.outbox.consumer;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.sql.DriverManager;
import java.time.Duration;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.admin.ConsumerGroupDescription;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.support.PropertySourcesPlaceholderConfigurer;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.utils.ContainerTestUtils;
import sattya.piseth.crudrestapis.outbox.kafka.KafkaOutboxConfiguration;
import sattya.piseth.crudrestapis.outbox.kafka.LateAcknowledgmentTestConfiguration;
import sattya.piseth.crudrestapis.outbox.publication.OutboxConfiguration;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;
import tools.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@Testcontainers
class KafkaOutboxPostgresIntegrationTests {
    private static final String RECEIPT_PASSWORD = "kafka-receipt-test-only";
    private static final String WORKER_PASSWORD = "kafka-worker-test-only";
    private static final String TENANT = "b8000000-0000-4000-8000-000000000001";
    private static final String NOTIFICATION = "b8000000-0000-4000-8000-000000000002";
    private static final String EVENT = "b8000000-0000-4000-8000-000000000003";
    private static final long REBALANCE_ADVISORY_LOCK = 881235987L;
    @Container
    static final KafkaContainer KAFKA = new KafkaContainer(DockerImageName.parse("apache/kafka-native:4.1.2"))
            .withEnv("KAFKA_AUTO_CREATE_TOPICS_ENABLE", "false");
    @Container
    static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer("postgres:18.7-trixie")
            .withDatabaseName("crud_rest_apis");
    static JdbcTemplate admin;

    @BeforeAll
    static void initializeDatabase() throws Exception {
        admin = new JdbcTemplate(new DriverManagerDataSource(
                POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword()));
        admin.execute("CREATE ROLE crud_owner NOLOGIN");
        admin.execute("CREATE ROLE crud_app NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS");
        admin.execute("CREATE SCHEMA app AUTHORIZATION crud_owner");
        Flyway.configure().dataSource(POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword())
                .schemas("app").defaultSchema("app").createSchemas(false).initSql("SET ROLE crud_owner")
                .locations("classpath:db/migration").load().migrate();
        POSTGRES.copyFileToContainer(org.testcontainers.utility.MountableFile.forHostPath(
                Path.of("docker/postgres/provision-outbox-consumer.sql")), "/tmp/provision-outbox-consumer.sql");
        var provision = POSTGRES.execInContainer("env", "OUTBOX_CONSUMER_DB_PASSWORD=" + RECEIPT_PASSWORD,
                "psql", "-U", POSTGRES.getUsername(), "-d", POSTGRES.getDatabaseName(),
                "-f", "/tmp/provision-outbox-consumer.sql");
        assertThat(provision.getExitCode()).as("restricted consumer role provisioning").isZero();
        POSTGRES.copyFileToContainer(org.testcontainers.utility.MountableFile.forHostPath(
                Path.of("docker/postgres/provision-outbox-worker.sql")), "/tmp/provision-outbox-worker.sql");
        var workerProvision = POSTGRES.execInContainer("env", "OUTBOX_DB_PASSWORD=" + WORKER_PASSWORD,
                "psql", "-U", POSTGRES.getUsername(), "-d", POSTGRES.getDatabaseName(),
                "-f", "/tmp/provision-outbox-worker.sql");
        assertThat(workerProvision.getExitCode()).as("restricted outbox worker role provisioning").isZero();
    }

    @BeforeEach
    void seedNotification() {
        admin.execute("DELETE FROM app.processed_event");
        admin.execute("DELETE FROM app.outbox_event");
        admin.execute("DELETE FROM app.notification");
        admin.update("""
                INSERT INTO app.notification
                    (id, tenant_id, version, created_at, updated_at, created_by, updated_by,
                     type, category, title, body)
                VALUES (?, ?, 0, clock_timestamp(), clock_timestamp(), 'test', 'test',
                        'TYPE', 'CATEGORY', 'Title', 'Body')
                """, UUID.fromString(NOTIFICATION), UUID.fromString(TENANT));
    }

    @Test
    void brokerAcknowledgmentFlowsToTenantScopedReceiptAndCommittedOffset() throws Exception {
        var sourceTopic = topicName("events");
        var quarantineTopic = topicName("quarantine");
        createTopics(sourceTopic, quarantineTopic);
        var groupId = groupName();

        try (var context = application(sourceTopic, quarantineTopic, groupId)) {
            insertOutboxEvent(publication());
            await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> {
                assertThat(outboxState()).isEqualTo("PUBLISHED");
                assertThat(receiptCount()).isEqualTo(1);
                assertThat(committedOffset(groupId, sourceTopic)).isEqualTo(1L);
            });
            assertThat(admin.queryForObject("SELECT request_hash FROM app.processed_event WHERE event_id=?",
                    String.class, UUID.fromString(EVENT))).hasSize(64);
            assertThat(context.getBean(MeterRegistry.class).get("outbox.attempts")
                    .tag("outcome", "ACKNOWLEDGED").counter().count()).isEqualTo(1.0);
        }
    }

    @Test
    void receiptReplayAfterOffsetResetIsAnIdempotentDuplicate() throws Exception {
        var sourceTopic = topicName("replay-events");
        var quarantineTopic = topicName("replay-quarantine");
        createTopics(sourceTopic, quarantineTopic);
        var groupId = groupName();
        try (var _ = application(sourceTopic, quarantineTopic, groupId)) {
            insertOutboxEvent(publication());
            await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> {
                assertThat(outboxState()).isEqualTo("PUBLISHED");
                assertThat(receiptCount()).isEqualTo(1);
                assertThat(committedOffset(groupId, sourceTopic)).isEqualTo(1L);
            });
        }

        try (var brokerAdmin = adminClient()) {
            brokerAdmin.alterConsumerGroupOffsets(groupId, Map.of(
                    new TopicPartition(sourceTopic, 0), new org.apache.kafka.clients.consumer.OffsetAndMetadata(0)))
                    .all().get(10, TimeUnit.SECONDS);
        }
        try (var replayContext = application(sourceTopic, quarantineTopic, groupId)) {
            waitForAssignment(replayContext);
            await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> {
                assertThat(receiptCount()).isEqualTo(1);
                assertThat(committedOffset(groupId, sourceTopic)).isEqualTo(1L);
            });
            var meters = replayContext.getBean(MeterRegistry.class);
            assertThat(meters.get("outbox.consumer.receipts").tag("result", "duplicate").counter().count())
                    .isEqualTo(1.0);
        }
    }

    @Test
    void uncertainOffsetCommitAfterReceiptPersistenceReplaysAsDuplicate() throws Exception {
        var sourceTopic = topicName("commit-failure-events");
        var quarantineTopic = topicName("commit-failure-quarantine");
        createTopics(sourceTopic, quarantineTopic);
        var groupId = groupName();

        try (var context = application(sourceTopic, quarantineTopic, groupId)) {
            waitForAssignment(context);
            var container = context.getBean(org.springframework.kafka.config.KafkaListenerEndpointRegistry.class)
                    .getListenerContainer("outboxReceiptListener");
            container.stop();
            await().atMost(Duration.ofSeconds(10)).until(() -> !container.isRunning());

            var event = publication();
            outboxTemplate(context).send(new ProducerRecord<>(sourceTopic, event.aggregateId().toString(),
                    envelope(event))).get(10, TimeUnit.SECONDS);

            try (var consumer = consumer(groupId)) {
                consumer.subscribe(List.of(sourceTopic));
                var sourceRecord = pollRecord(consumer);
                var acknowledgment = org.mockito.Mockito.mock(Acknowledgment.class);
                org.mockito.Mockito.doThrow(new org.apache.kafka.common.KafkaException("simulated ambiguous offset commit"))
                        .when(acknowledgment).acknowledge();

                org.assertj.core.api.Assertions.assertThatThrownBy(() -> context
                                .getBean(KafkaOutboxReceiptListener.class).receive(sourceRecord, acknowledgment))
                        .isInstanceOf(org.apache.kafka.common.KafkaException.class);
                assertThat(receiptCount()).isEqualTo(1);
                assertThat(committedOffset(groupId, sourceTopic)).isEqualTo(-1L);
                assertThat(context.getBean(MeterRegistry.class).get("outbox.consumer.offset.commit.failed")
                        .counter().count()).isEqualTo(1.0);
            }

            container.start();
            waitForAssignment(context);
            await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> {
                assertThat(receiptCount()).isEqualTo(1);
                assertThat(committedOffset(groupId, sourceTopic)).isEqualTo(1L);
            });
            assertThat(context.getBean(MeterRegistry.class).get("outbox.consumer.receipts")
                    .tag("result", "duplicate").counter().count()).isEqualTo(1.0);
        }
    }

    @Test
    void rebalanceBeginsDuringActiveReceiptTransactionAndReplayRemainsIdempotent() throws Exception {
        var sourceTopic = topicName("active-rebalance-events");
        var quarantineTopic = topicName("active-rebalance-quarantine");
        createTopics(sourceTopic, quarantineTopic);
        var groupId = groupName();

        try (var context = application(sourceTopic, quarantineTopic, groupId)) {
            waitForAssignment(context);
            var container = context.getBean(org.springframework.kafka.config.KafkaListenerEndpointRegistry.class)
                    .getListenerContainer("outboxReceiptListener");
            try (var lockConnection = DriverManager.getConnection(
                    POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword());
                 var lockStatement = lockConnection.createStatement()) {
                lockStatement.execute("SELECT pg_advisory_lock(" + REBALANCE_ADVISORY_LOCK + ")");
                installReceiptRebalanceTrigger();
                try {
                    var event = publication();
                    publishRaw(sourceTopic, event.aggregateId().toString().getBytes(StandardCharsets.UTF_8),
                            envelope(event).getBytes(StandardCharsets.UTF_8));
                    await().atMost(Duration.ofSeconds(3)).untilAsserted(() ->
                            assertThat(blockedReceiptTransactions()).isEqualTo(1L));

                    try (var peer = consumer(groupId, "rebalance-peer")) {
                        peer.subscribe(List.of(sourceTopic));
                        peer.poll(Duration.ofMillis(100));
                        await().atMost(Duration.ofSeconds(3)).untilAsserted(() -> {
                            assertThat(blockedReceiptTransactions()).isEqualTo(1L);
                            var description = consumerGroup(groupId);
                            assertThat(description.groupState().name()).isEqualTo("PREPARING_REBALANCE");
                            assertThat(description.members()).hasSize(2);
                        });

                        lockStatement.execute("SELECT pg_advisory_unlock(" + REBALANCE_ADVISORY_LOCK + ")");
                        await().atMost(Duration.ofSeconds(10)).untilAsserted(() ->
                                assertThat(receiptCount()).isEqualTo(1));
                        await().atMost(Duration.ofSeconds(10)).until(() -> {
                            peer.poll(Duration.ofMillis(100));
                            return consumerGroup(groupId).groupState().name().equals("STABLE");
                        });
                        await().atMost(Duration.ofSeconds(5)).until(() -> {
                            var counter = context.getBean(MeterRegistry.class)
                                    .find("outbox.consumer.partitions.revoked").counter();
                            return counter != null && counter.count() > 0;
                        });
                        assertThat(committedOffset(groupId, sourceTopic)).isLessThanOrEqualTo(1L);
                    }
                } finally {
                    lockStatement.execute("SELECT pg_advisory_unlock(" + REBALANCE_ADVISORY_LOCK + ")");
                    removeReceiptRebalanceTrigger();
                }
            }

            container.stop();
            await().atMost(Duration.ofSeconds(10)).until(() -> !container.isRunning());
            await().atMost(Duration.ofSeconds(10)).untilAsserted(() ->
                    assertThat(consumerGroup(groupId).members()).isEmpty());
            try (var brokerAdmin = adminClient()) {
                brokerAdmin.alterConsumerGroupOffsets(groupId, Map.of(
                        new TopicPartition(sourceTopic, 0), new org.apache.kafka.clients.consumer.OffsetAndMetadata(0)))
                        .all().get(10, TimeUnit.SECONDS);
            }
            container.start();
            waitForAssignment(context);
            await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> {
                assertThat(receiptCount()).isEqualTo(1);
                assertThat(committedOffset(groupId, sourceTopic)).isEqualTo(1L);
                assertThat(context.getBean(MeterRegistry.class).get("outbox.consumer.receipts")
                        .tag("result", "duplicate").counter().count()).isEqualTo(1.0);
            });
        }
    }

    @Test
    void lateRealBrokerAcknowledgmentCannotFinalizeExpiredClaimAndRetryKeepsIdentity() throws Exception {
        var sourceTopic = topicName("late-ack-events");
        var quarantineTopic = topicName("late-ack-quarantine");
        createTopics(sourceTopic, quarantineTopic);
        var groupId = groupName();
        LateAcknowledgmentTestConfiguration.LateAcknowledgmentGate.arm();

        try (var context = lateAcknowledgmentApplication(sourceTopic, quarantineTopic, groupId)) {
            try {
                insertOutboxEvent(publication());
                var metadata = LateAcknowledgmentTestConfiguration.LateAcknowledgmentGate
                        .awaitAcknowledgment(Duration.ofSeconds(15));
                assertThat(metadata).isNotNull();
                assertThat(metadata.topic()).isEqualTo(sourceTopic);
                assertThat(metadata.offset()).isZero();

                await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
                    assertThat(outboxState()).isEqualTo("RETRY");
                    var attempt = admin.queryForMap("SELECT attempt_count, failure_code, claim_token "
                            + "FROM app.outbox_event WHERE id=?", UUID.fromString(EVENT));
                    assertThat(attempt).containsEntry("attempt_count", 1)
                            .containsEntry("failure_code", "UNKNOWN")
                            .containsEntry("claim_token", null);
                    assertThat(context.getBean(MeterRegistry.class).get("outbox.attempts")
                            .tag("outcome", "UNKNOWN").counter().count()).isEqualTo(1.0);
                });
                assertThat(eventIds(sourceTopic, 1)).containsExactly(EVENT);
                assertThat(receiptCount()).isEqualTo(1);
                assertThat(committedOffset(groupId, sourceTopic)).isEqualTo(1L);
            } finally {
                LateAcknowledgmentTestConfiguration.LateAcknowledgmentGate.release();
            }

            await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
                assertThat(outboxState()).isEqualTo("PUBLISHED");
                assertThat(admin.queryForObject("SELECT attempt_count FROM app.outbox_event WHERE id=?",
                        Integer.class, UUID.fromString(EVENT))).isGreaterThanOrEqualTo(2);
                assertThat(context.getBean(MeterRegistry.class).get("outbox.attempts")
                        .tag("outcome", "ACKNOWLEDGED").counter().count()).isEqualTo(1.0);
            });
            assertThat(receiptCount()).isEqualTo(1);
            assertThat(context.getBean(MeterRegistry.class).get("outbox.consumer.receipts")
                    .tag("result", "duplicate").counter().count()).isEqualTo(1.0);
            assertThat(eventIds(sourceTopic, 2)).containsExactly(EVENT, EVENT);
        } finally {
            LateAcknowledgmentTestConfiguration.LateAcknowledgmentGate.release();
        }
    }

    @Test
    void poisonMessageIsDurablyQuarantinedBeforeSourceOffsetProgresses() throws Exception {
        var sourceTopic = topicName("poison-events");
        var quarantineTopic = topicName("poison-quarantine");
        createTopics(sourceTopic, quarantineTopic);
        var groupId = groupName();
        var poison = "{not-json".getBytes(StandardCharsets.UTF_8);

        try (var context = application(sourceTopic, quarantineTopic, groupId)) {
            waitForAssignment(context);
            var template = outboxTemplate(context);
            template.send(sourceTopic, "not-a-uuid", new String(poison, StandardCharsets.UTF_8))
                    .get(10, TimeUnit.SECONDS);

            var quarantined = readQuarantine(quarantineTopic);
            assertThat(quarantined.topic()).isEqualTo(quarantineTopic);
            var quarantineEnvelope = new ObjectMapper().readTree(
                    new String(quarantined.value(), StandardCharsets.UTF_8));
            assertThat(quarantineEnvelope.get("failureCode").asString()).isEqualTo("INVALID_ENVELOPE");
            assertThat(quarantineEnvelope.get("sourceTopic").asString()).isEqualTo(sourceTopic);
            assertThat(Base64.getDecoder().decode(quarantineEnvelope.get("sourceValueBase64").asString()))
                    .containsExactly(poison);
            await().atMost(Duration.ofSeconds(20))
                    .untilAsserted(() -> assertThat(committedOffset(groupId, sourceTopic)).isEqualTo(1L));
            assertThat(receiptCount()).isZero();
        }
    }

    @Test
    void authorizedOperatorReplayReentersNormalTenantValidationAndReceiptFlow() throws Exception {
        var sourceTopic = topicName("operator-replay-events");
        var quarantineTopic = topicName("operator-replay-quarantine");
        createTopics(sourceTopic, quarantineTopic);
        var groupId = groupName();
        byte[] sourceKey;
        byte[] sourceValue;

        try (var _ = application(sourceTopic, quarantineTopic, groupId,
                List.of(TENANT), List.of(UUID.randomUUID().toString()))) {
            insertOutboxEvent(publication());
            await().atMost(Duration.ofSeconds(20))
                    .untilAsserted(() -> assertThat(committedOffset(groupId, sourceTopic)).isEqualTo(1L));
            assertThat(outboxState()).isEqualTo("PUBLISHED");
            var quarantined = readQuarantine(quarantineTopic);
            var quarantineEnvelope = new ObjectMapper().readTree(
                    new String(quarantined.value(), StandardCharsets.UTF_8));
            assertThat(quarantineEnvelope.get("failureCode").asString()).isEqualTo("UNAUTHORIZED_TENANT");
            sourceKey = Base64.getDecoder().decode(quarantineEnvelope.get("sourceKeyBase64").asString());
            sourceValue = Base64.getDecoder().decode(quarantineEnvelope.get("sourceValueBase64").asString());
            assertThat(receiptCount()).isZero();
        }

        try (var replayContext = application(sourceTopic, quarantineTopic, groupId,
                List.of(TENANT), List.of(TENANT))) {
            waitForAssignment(replayContext);
            publishRaw(sourceTopic, sourceKey, sourceValue);
            await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> {
                assertThat(receiptCount()).isEqualTo(1);
                assertThat(committedOffset(groupId, sourceTopic)).isEqualTo(2L);
            });
        }
    }

    @Test
    void quarantineUnavailableStopsConsumerWithoutCommittingSourceOffset() throws Exception {
        var sourceTopic = topicName("quarantine-failure-events");
        var quarantineTopic = topicName("quarantine-failure-destination");
        createTopics(sourceTopic, quarantineTopic);
        var groupId = groupName();
        try (var context = application(sourceTopic, quarantineTopic, groupId)) {
            waitForAssignment(context);
            try (var brokerAdmin = adminClient()) {
                brokerAdmin.deleteTopics(List.of(quarantineTopic)).all().get(10, TimeUnit.SECONDS);
            }
            outboxTemplate(context).send(sourceTopic, "not-a-uuid", "{not-json")
                    .get(10, TimeUnit.SECONDS);
            var container = context.getBean(org.springframework.kafka.config.KafkaListenerEndpointRegistry.class)
                    .getListenerContainer("outboxReceiptListener");
            await().atMost(Duration.ofSeconds(20)).until(() -> !container.isRunning());

            assertThat(committedOffset(groupId, sourceTopic)).isEqualTo(-1L);
            assertThat(receiptCount()).isZero();
            assertThat(context.getBean(MeterRegistry.class).get("outbox.consumer.quarantine.failed")
                    .counter().count()).isEqualTo(1.0);
        }
    }

    @Test
    void consumerStopsGracefullyWhenApplicationContextCloses() throws Exception {
        var sourceTopic = topicName("shutdown-events");
        var quarantineTopic = topicName("shutdown-quarantine");
        createTopics(sourceTopic, quarantineTopic);
        var context = application(sourceTopic, quarantineTopic, groupName());
        waitForAssignment(context);
        var container = context.getBean(org.springframework.kafka.config.KafkaListenerEndpointRegistry.class)
                .getListenerContainer("outboxReceiptListener");

        context.close();

        assertThat(container.isRunning()).isFalse();
    }

    private static AnnotationConfigApplicationContext application(String sourceTopic, String quarantineTopic,
                                                                   String groupId) {
        return application(sourceTopic, quarantineTopic, groupId, List.of(TENANT), List.of(TENANT));
    }

    private static AnnotationConfigApplicationContext application(String sourceTopic, String quarantineTopic,
                                                                   String groupId, List<String> workerTenants,
                                                                   List<String> consumerTenants) {
        return application(sourceTopic, quarantineTopic, groupId, workerTenants, consumerTenants, "10s", false);
    }

    private static AnnotationConfigApplicationContext lateAcknowledgmentApplication(String sourceTopic,
                                                                                      String quarantineTopic,
                                                                                      String groupId) {
        return application(sourceTopic, quarantineTopic, groupId, List.of(TENANT), List.of(TENANT), "500ms", true);
    }

    private static AnnotationConfigApplicationContext application(String sourceTopic, String quarantineTopic,
                                                                   String groupId, List<String> workerTenants,
                                                                   List<String> consumerTenants,
                                                                   String publicationTimeout, boolean lateAck) {
        var properties = new HashMap<String, Object>();
        properties.put("app.outbox.enabled", "true");
        properties.put("app.outbox.kafka.enabled", Boolean.toString(!lateAck));
        properties.put("app.outbox.jdbc-url", POSTGRES.getJdbcUrl());
        properties.put("app.outbox.password", WORKER_PASSWORD);
        properties.put("app.outbox.batch-size", "1");
        properties.put("app.outbox.poll-interval", "100ms");
        properties.put("app.outbox.publication-timeout", publicationTimeout);
        properties.put("app.outbox.lease-duration", "30s");
        properties.put("app.outbox.tenants[0]", workerTenants.getFirst());
        properties.put("app.outbox.kafka.bootstrap-servers", KAFKA.getBootstrapServers());
        properties.put("app.outbox.kafka.security.protocol", "PLAINTEXT");
        properties.put("app.outbox.kafka.routes[0].event-type", "notification.created");
        properties.put("app.outbox.kafka.routes[0].schema-version", "1");
        properties.put("app.outbox.kafka.routes[0].topic", sourceTopic);
        properties.put("app.outbox.kafka.max-record-bytes", "262144");
        if (lateAck) {
            properties.put("app.outbox.kafka.request-timeout", "100ms");
            properties.put("app.outbox.kafka.delivery-timeout", "400ms");
            properties.put("app.outbox.kafka.max-block", "100ms");
        }
        properties.put("app.outbox.consumer.enabled", "true");
        for (int index = 0; index < consumerTenants.size(); index++)
            properties.put("app.outbox.consumer.tenants[" + index + "]", consumerTenants.get(index));
        properties.put("app.outbox.consumer.producer-id", "notification-service");
        properties.put("app.outbox.consumer.consumer-name", "notification-created-receipt-v1");
        properties.put("app.outbox.consumer.jdbc-url", POSTGRES.getJdbcUrl());
        properties.put("app.outbox.consumer.password", RECEIPT_PASSWORD);
        properties.put("app.outbox.consumer.source-topic", sourceTopic);
        properties.put("app.outbox.consumer.group-id", groupId);
        properties.put("app.outbox.consumer.kafka.bootstrap-servers", KAFKA.getBootstrapServers());
        properties.put("app.outbox.consumer.kafka.security.protocol", "PLAINTEXT");
        properties.put("app.outbox.consumer.quarantine.topic", quarantineTopic);
        properties.put("app.outbox.consumer.quarantine.kafka.bootstrap-servers", KAFKA.getBootstrapServers());
        properties.put("app.outbox.consumer.quarantine.kafka.security.protocol", "PLAINTEXT");
        var context = new AnnotationConfigApplicationContext();
        context.getEnvironment().getPropertySources().addFirst(new org.springframework.core.env.MapPropertySource(
                "isolated-kafka-postgres-test", properties));
        var producerConfiguration = lateAck ? LateAcknowledgmentTestConfiguration.class
                : KafkaOutboxConfiguration.class;
        context.register(IntegrationBeans.class, producerConfiguration, OutboxConfiguration.class,
                OutboxReceiptDatabaseConfiguration.class,
                KafkaReceiptConsumerConfiguration.class, KafkaOutboxReceiptListener.class,
                OutboxConsumerEnablementConfiguration.class);
        context.refresh();
        return context;
    }

    private static sattya.piseth.crudrestapis.outbox.publication.Publication publication() {
        return new sattya.piseth.crudrestapis.outbox.publication.Publication(UUID.fromString(EVENT),
                UUID.fromString(TENANT), UUID.fromString(NOTIFICATION), "notification.created", 1,
                payloadFor(NOTIFICATION));
    }

    private static void insertOutboxEvent(sattya.piseth.crudrestapis.outbox.publication.Publication publication) {
        admin.update("""
                INSERT INTO app.outbox_event
                    (id, tenant_id, version, created_at, updated_at, created_by, updated_by,
                     aggregate_id, event_type, schema_version, payload, published_at)
                VALUES (?, ?, 0, clock_timestamp(), clock_timestamp(), 'test', 'test', ?, ?, ?, ?, NULL)
                """, publication.eventId(), publication.tenantId(), publication.aggregateId(),
                publication.eventType(), publication.schemaVersion(), publication.payload());
    }

    private static String outboxState() {
        return admin.queryForObject("SELECT state FROM app.outbox_event WHERE id=?",
                String.class, UUID.fromString(EVENT));
    }

    private static String payloadFor(String notificationId) {
        return "{\"notificationId\":\"" + notificationId
                + "\",\"recipientCount\":1,\"occurredAt\":\"2026-11-27T00:00:00Z\"}";
    }

    private static void waitForAssignment(AnnotationConfigApplicationContext context) {
        var registry = context.getBean(org.springframework.kafka.config.KafkaListenerEndpointRegistry.class);
        ContainerTestUtils.waitForAssignment(registry.getListenerContainer("outboxReceiptListener"), 1);
    }

    @SuppressWarnings("unchecked")
    private static KafkaTemplate<String, String> outboxTemplate(AnnotationConfigApplicationContext context) {
        return (KafkaTemplate<String, String>) context.getBean("outboxKafkaTemplate");
    }

    private static void createTopics(String sourceTopic, String quarantineTopic) throws Exception {
        try (var admin = adminClient()) {
            admin.createTopics(List.of(new NewTopic(sourceTopic, 1, (short) 1),
                    new NewTopic(quarantineTopic, 1, (short) 1))).all().get(10, TimeUnit.SECONDS);
        }
    }

    private static AdminClient adminClient() {
        return AdminClient.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers()));
    }

    private static long committedOffset(String groupId, String topic) throws Exception {
        try (var adminClient = adminClient()) {
            var offsets = adminClient.listConsumerGroupOffsets(groupId).partitionsToOffsetAndMetadata()
                    .get(5, TimeUnit.SECONDS);
            var offset = offsets.get(new TopicPartition(topic, 0));
            return offset == null ? -1 : offset.offset();
        }
    }

    private static ConsumerRecord<byte[], byte[]> readQuarantine(String topic) {
        var properties = new java.util.Properties();
        properties.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers());
        properties.put(ConsumerConfig.GROUP_ID_CONFIG, groupName());
        properties.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        properties.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        properties.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
        properties.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
        try (var consumer = new org.apache.kafka.clients.consumer.KafkaConsumer<byte[], byte[]>(properties)) {
            consumer.subscribe(List.of(topic));
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
            while (System.nanoTime() < deadline) {
                var records = consumer.poll(Duration.ofMillis(250));
                if (!records.isEmpty()) return records.iterator().next();
            }
        }
        throw new AssertionError("No quarantine record arrived before the deadline");
    }

    private static void publishRaw(String topic, byte[] key, byte[] value) throws Exception {
        var properties = new HashMap<String, Object>();
        properties.put(org.apache.kafka.clients.producer.ProducerConfig.BOOTSTRAP_SERVERS_CONFIG,
                KAFKA.getBootstrapServers());
        properties.put(org.apache.kafka.clients.producer.ProducerConfig.ACKS_CONFIG, "all");
        properties.put(org.apache.kafka.clients.producer.ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,
                org.apache.kafka.common.serialization.ByteArraySerializer.class);
        properties.put(org.apache.kafka.clients.producer.ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG,
                org.apache.kafka.common.serialization.ByteArraySerializer.class);
        var producerFactory = new org.springframework.kafka.core.DefaultKafkaProducerFactory<byte[], byte[]>(properties);
        try {
            new org.springframework.kafka.core.KafkaTemplate<>(producerFactory)
                    .send(new org.apache.kafka.clients.producer.ProducerRecord<>(topic, key, value))
                    .get(10, TimeUnit.SECONDS);
        } finally {
            producerFactory.destroy();
        }
    }

    private static String envelope(sattya.piseth.crudrestapis.outbox.publication.Publication event)
            throws Exception {
        var envelope = new HashMap<String, Object>();
        envelope.put("eventId", event.eventId());
        envelope.put("tenantId", event.tenantId());
        envelope.put("aggregateId", event.aggregateId());
        envelope.put("eventType", event.eventType());
        envelope.put("schemaVersion", event.schemaVersion());
        envelope.put("payload", event.payload());
        return new ObjectMapper().writeValueAsString(envelope);
    }

    private static KafkaConsumer<byte[], byte[]> consumer(String groupId) {
        return consumer(groupId, "receipt-probe-" + UUID.randomUUID());
    }

    private static KafkaConsumer<byte[], byte[]> consumer(String groupId, String clientId) {
        var properties = new java.util.Properties();
        properties.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers());
        properties.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        properties.put(ConsumerConfig.CLIENT_ID_CONFIG, clientId);
        properties.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        properties.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        properties.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
        properties.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
        return new KafkaConsumer<>(properties);
    }

    private static ConsumerGroupDescription consumerGroup(String groupId) throws Exception {
        try (var adminClient = adminClient()) {
            return adminClient.describeConsumerGroups(List.of(groupId)).describedGroups().get(groupId)
                    .get(5, TimeUnit.SECONDS);
        }
    }

    private static long blockedReceiptTransactions() {
        return admin.queryForObject("""
                SELECT count(*) FROM pg_stat_activity
                WHERE usename='crud_event_consumer' AND wait_event_type='Lock'
                  AND query ILIKE '%processed_event%'
                """, Long.class);
    }

    private static void installReceiptRebalanceTrigger() {
        admin.execute("""
                CREATE FUNCTION app.hold_receipt_for_rebalance_test() RETURNS trigger
                LANGUAGE plpgsql AS $$
                BEGIN
                    PERFORM set_config('lock_timeout', '0', true);
                    PERFORM pg_advisory_xact_lock(881235987);
                    RETURN NEW;
                END
                $$
                """);
        admin.execute("""
                CREATE TRIGGER hold_receipt_for_rebalance_test
                BEFORE INSERT ON app.processed_event FOR EACH ROW
                EXECUTE FUNCTION app.hold_receipt_for_rebalance_test()
                """);
    }

    private static void removeReceiptRebalanceTrigger() {
        admin.execute("DROP TRIGGER hold_receipt_for_rebalance_test ON app.processed_event");
        admin.execute("DROP FUNCTION app.hold_receipt_for_rebalance_test()");
    }

    private static ConsumerRecord<byte[], byte[]> pollRecord(KafkaConsumer<byte[], byte[]> consumer) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
        while (System.nanoTime() < deadline) {
            var records = consumer.poll(Duration.ofMillis(250));
            if (!records.isEmpty()) return records.iterator().next();
        }
        throw new AssertionError("No source record arrived before the deadline");
    }

    private static List<String> eventIds(String topic, int expectedCount) throws Exception {
        var eventIds = new java.util.ArrayList<String>();
        try (var consumer = consumer(groupName())) {
            consumer.subscribe(List.of(topic));
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
            while (System.nanoTime() < deadline && eventIds.size() < expectedCount) {
                for (var sourceRecord : consumer.poll(Duration.ofMillis(250))) {
                    var envelope = new ObjectMapper().readTree(new String(sourceRecord.value(), StandardCharsets.UTF_8));
                    eventIds.add(envelope.get("eventId").asString());
                }
            }
        }
        if (eventIds.size() < expectedCount)
            throw new AssertionError("Expected " + expectedCount + " records from " + topic + " but read " + eventIds.size());
        return List.copyOf(eventIds);
    }

    private static long receiptCount() {
        return admin.queryForObject("SELECT count(*) FROM app.processed_event WHERE event_id=?",
                Long.class, UUID.fromString(EVENT));
    }

    private static String topicName(String suffix) {
        return "notification-" + suffix + "-" + UUID.randomUUID().toString().replace("-", "");
    }

    private static String groupName() {
        return "receipt-" + UUID.randomUUID().toString().replace("-", "");
    }

    @Configuration(proxyBeanMethods = false)
    static class IntegrationBeans {
        @Bean
        static PropertySourcesPlaceholderConfigurer propertySourcesPlaceholderConfigurer() {
            return new PropertySourcesPlaceholderConfigurer();
        }

        @Bean
        ObjectMapper objectMapper() {
            return new ObjectMapper();
        }

        @Bean
        MeterRegistry meterRegistry() {
            return new SimpleMeterRegistry();
        }
    }
}
