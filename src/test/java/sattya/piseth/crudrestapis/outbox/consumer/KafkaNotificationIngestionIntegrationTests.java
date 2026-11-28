package sattya.piseth.crudrestapis.outbox.consumer;

import jakarta.persistence.EntityManager;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.TopicPartition;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.kafka.test.utils.ContainerTestUtils;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;
import io.micrometer.core.instrument.MeterRegistry;
import sattya.piseth.crudrestapis.notification.application.IngestNotification;
import sattya.piseth.crudrestapis.notification.application.IngestionResult;
import sattya.piseth.crudrestapis.notification.application.NotificationIngestionService;
import sattya.piseth.crudrestapis.notification.application.ProducerScope;
import sattya.piseth.crudrestapis.recipient.domain.Recipient;
import sattya.piseth.crudrestapis.shared.audit.BackgroundActor;
import sattya.piseth.crudrestapis.shared.persistence.TenantDatabaseContext;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

@SpringBootTest(properties = {
        "app.outbox.enabled=true",
        "app.outbox.kafka.enabled=true",
        "app.outbox.consumer.enabled=true",
        "spring.flyway.enabled=false",
        "spring.jpa.hibernate.ddl-auto=validate"
})
@Testcontainers
class KafkaNotificationIngestionIntegrationTests {
    private static final String API_PASSWORD = "ingestion-api-test-only";
    private static final String WORKER_PASSWORD = "ingestion-worker-test-only";
    private static final String CONSUMER_PASSWORD = "ingestion-consumer-test-only";
    private static final UUID ALLOWED_TENANT = UUID.fromString("b9000000-0000-4000-8000-000000000001");
    private static final UUID UNCONFIGURED_TENANT = UUID.fromString("b9000000-0000-4000-8000-000000000002");
    private static final String EVENTS_TOPIC = "notification-ingestion-" + UUID.randomUUID().toString().replace("-", "");
    private static final String QUARANTINE_TOPIC = "notification-ingestion-quarantine-"
            + UUID.randomUUID().toString().replace("-", "");
    private static final String GROUP_ID = "notification-ingestion-" + UUID.randomUUID().toString().replace("-", "");

    @Container
    static final KafkaContainer KAFKA = new KafkaContainer(DockerImageName.parse("apache/kafka-native:4.1.2"))
            .withEnv("KAFKA_AUTO_CREATE_TOPICS_ENABLE", "false");
    @Container
    static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer("postgres:18.7-trixie")
            .withDatabaseName("crud_rest_apis");

    private static JdbcTemplate admin;

    @Autowired NotificationIngestionService ingestion;
    @Autowired EntityManager entityManager;
    @Autowired PlatformTransactionManager transactionManager;
    @Autowired BackgroundActor actor;
    @Autowired TenantDatabaseContext tenantContext;
    @Autowired MeterRegistry metrics;
    @Autowired KafkaListenerEndpointRegistry listenerRegistry;

    @DynamicPropertySource
    static void configure(DynamicPropertyRegistry properties) {
        provisionDatabase();
        provisionTopics();

        properties.add("spring.datasource.url", POSTGRES::getJdbcUrl);
        properties.add("spring.datasource.username", () -> "crud_app");
        properties.add("spring.datasource.password", () -> API_PASSWORD);
        properties.add("app.outbox.jdbc-url", POSTGRES::getJdbcUrl);
        properties.add("app.outbox.password", () -> WORKER_PASSWORD);
        properties.add("app.outbox.tenants[0]", ALLOWED_TENANT::toString);
        properties.add("app.outbox.batch-size", () -> "1");
        properties.add("app.outbox.poll-interval", () -> "50ms");
        properties.add("app.outbox.publication-timeout", () -> "10s");
        properties.add("app.outbox.lease-duration", () -> "30s");
        properties.add("app.outbox.kafka.enabled", () -> "true");
        properties.add("app.outbox.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
        properties.add("app.outbox.kafka.security.protocol", () -> "PLAINTEXT");
        properties.add("app.outbox.kafka.routes[0].event-type", () -> "notification.created");
        properties.add("app.outbox.kafka.routes[0].schema-version", () -> "1");
        properties.add("app.outbox.kafka.routes[0].topic", () -> EVENTS_TOPIC);
        properties.add("app.outbox.kafka.max-record-bytes", () -> "262144");
        properties.add("app.outbox.consumer.tenants[0]", ALLOWED_TENANT::toString);
        properties.add("app.outbox.consumer.producer-id", () -> "notification-service");
        properties.add("app.outbox.consumer.consumer-name", () -> "notification-created-receipt-v1");
        properties.add("app.outbox.consumer.jdbc-url", POSTGRES::getJdbcUrl);
        properties.add("app.outbox.consumer.password", () -> CONSUMER_PASSWORD);
        properties.add("app.outbox.consumer.source-topic", () -> EVENTS_TOPIC);
        properties.add("app.outbox.consumer.group-id", () -> GROUP_ID);
        properties.add("app.outbox.consumer.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
        properties.add("app.outbox.consumer.kafka.security.protocol", () -> "PLAINTEXT");
        properties.add("app.outbox.consumer.quarantine.topic", () -> QUARANTINE_TOPIC);
        properties.add("app.outbox.consumer.quarantine.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
        properties.add("app.outbox.consumer.quarantine.kafka.security.protocol", () -> "PLAINTEXT");
    }

    @Test
    void ingestionPublishesAndConsumesOneReceiptWithoutCrossTenantOrDuplicateEffects() throws Exception {
        ContainerTestUtils.waitForAssignment(listenerRegistry.getListenerContainer("outboxReceiptListener"), 1);
        var source = new ProducerScope(ALLOWED_TENANT, "integration-producer");
        var recipient = createRecipient(ALLOWED_TENANT, "allowed-recipient");
        var command = command(recipient, "Accepted notification");

        installOutboxFailureTrigger();
        try {
            assertThatThrownBy(() -> ingest(source, "atomic-rollback", command))
                    .isInstanceOf(RuntimeException.class);
        } finally {
            removeOutboxFailureTrigger();
        }
        assertCounts(ALLOWED_TENANT, 0, 0, 0, 0);

        var accepted = ingest(source, "e2e-idempotency-key", command);
        assertThat(accepted.replayed()).isFalse();
        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
            assertThat(outboxState(ALLOWED_TENANT, accepted.notificationId())).isEqualTo("PUBLISHED");
            assertThat(receiptCount(ALLOWED_TENANT, accepted.notificationId())).isEqualTo(1);
            assertThat(committedOffset()).isEqualTo(1L);
        });
        var eventId = admin.queryForObject("SELECT id FROM app.outbox_event WHERE tenant_id=? AND aggregate_id=?",
                UUID.class, ALLOWED_TENANT, accepted.notificationId());
        assertThat(admin.queryForObject("SELECT event_id FROM app.processed_event WHERE tenant_id=? AND notification_id=?",
                UUID.class, ALLOWED_TENANT, accepted.notificationId())).isEqualTo(eventId);
        assertThat(admin.queryForMap("SELECT state, attempt_count, published_at, claim_token "
                + "FROM app.outbox_event WHERE id=?", eventId))
                .containsEntry("state", "PUBLISHED")
                .containsEntry("attempt_count", 1)
                .containsEntry("claim_token", null)
                .containsKey("published_at");

        var replay = ingest(source, "e2e-idempotency-key", command);
        assertThat(replay).isEqualTo(new IngestionResult(accepted.notificationId(), true));
        assertCounts(ALLOWED_TENANT, 1, 1, 1, 1);
        assertThat(metrics.get("outbox.attempts").tag("outcome", "ACKNOWLEDGED").counter().count())
                .isEqualTo(1.0);
        assertThat(metrics.get("outbox.consumer.receipts").tag("result", "created").counter().count())
                .isEqualTo(1.0);

        var unconfiguredRecipient = createRecipient(UNCONFIGURED_TENANT, "unconfigured-recipient");
        var unconfigured = ingest(new ProducerScope(UNCONFIGURED_TENANT, "integration-producer"),
                "unconfigured-tenant-key", command(unconfiguredRecipient, "Unconfigured tenant event"));
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() ->
                assertThat(outboxState(UNCONFIGURED_TENANT, unconfigured.notificationId())).isEqualTo("PENDING"));
        assertCounts(UNCONFIGURED_TENANT, 1, 1, 1, 0);
        assertThat(admin.queryForObject("SELECT count(*) FROM app.processed_event WHERE tenant_id=?",
                Long.class, UNCONFIGURED_TENANT)).isZero();
    }

    private UUID createRecipient(UUID tenant, String subject) {
        var recipient = new Recipient(tenant, "https://identity.example", subject);
        return actor.callAs("integration-seed", () -> new TransactionTemplate(transactionManager).execute(status -> {
            tenantContext.setTenant(tenant);
            entityManager.persist(recipient);
            return recipient.getId();
        }));
    }

    private IngestionResult ingest(ProducerScope source, String idempotencyKey, IngestNotification command) {
        return actor.callAs("integration-producer", () -> ingestion.ingest(source, idempotencyKey, command));
    }

    private static IngestNotification command(UUID recipientId, String title) {
        return new IngestNotification("ORDER_SHIPPED", "ORDERS", title,
                "Your order has shipped.", null, List.of(recipientId));
    }

    private void assertCounts(UUID tenant, long notifications, long inbox, long outbox, long receipts) {
        assertThat(count("notification", tenant)).isEqualTo(notifications);
        assertThat(count("notification_recipient", tenant)).isEqualTo(inbox);
        assertThat(count("outbox_event", tenant)).isEqualTo(outbox);
        assertThat(count("processed_event", tenant)).isEqualTo(receipts);
    }

    private long count(String table, UUID tenant) {
        return admin.queryForObject("SELECT count(*) FROM app." + table + " WHERE tenant_id = ?",
                Long.class, tenant);
    }

    private String outboxState(UUID tenant, UUID notificationId) {
        return admin.queryForObject("SELECT state FROM app.outbox_event WHERE tenant_id=? AND aggregate_id=?",
                String.class, tenant, notificationId);
    }

    private long receiptCount(UUID tenant, UUID notificationId) {
        return admin.queryForObject("SELECT count(*) FROM app.processed_event WHERE tenant_id=? AND notification_id=?",
                Long.class, tenant, notificationId);
    }

    private long committedOffset() throws Exception {
        try (var client = adminClient()) {
            var offsets = client.listConsumerGroupOffsets(GROUP_ID).partitionsToOffsetAndMetadata()
                    .get(5, TimeUnit.SECONDS);
            var offset = offsets.get(new TopicPartition(EVENTS_TOPIC, 0));
            return offset == null ? -1 : offset.offset();
        }
    }

    private void installOutboxFailureTrigger() {
        admin.execute("""
                CREATE FUNCTION app.reject_outbox_insert_for_atomicity_test() RETURNS trigger
                LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'injected outbox failure'; END $$
                """);
        admin.execute("""
                CREATE TRIGGER reject_outbox_insert_for_atomicity_test
                BEFORE INSERT ON app.outbox_event FOR EACH ROW
                EXECUTE FUNCTION app.reject_outbox_insert_for_atomicity_test()
                """);
    }

    private void removeOutboxFailureTrigger() {
        admin.execute("DROP TRIGGER reject_outbox_insert_for_atomicity_test ON app.outbox_event");
        admin.execute("DROP FUNCTION app.reject_outbox_insert_for_atomicity_test()");
    }

    private static void provisionDatabase() {
        admin = new JdbcTemplate(new DriverManagerDataSource(
                POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword()));
        admin.execute("CREATE ROLE crud_owner NOLOGIN");
        admin.execute("CREATE ROLE crud_app LOGIN PASSWORD '" + API_PASSWORD
                + "' NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS");
        admin.execute("CREATE SCHEMA app AUTHORIZATION crud_owner");
        admin.execute("GRANT CONNECT ON DATABASE crud_rest_apis TO crud_app");
        admin.execute("GRANT USAGE ON SCHEMA app TO crud_app");
        admin.execute("ALTER DEFAULT PRIVILEGES FOR ROLE crud_owner IN SCHEMA app "
                + "GRANT SELECT,INSERT,UPDATE,DELETE ON TABLES TO crud_app");
        Flyway.configure().dataSource(POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword())
                .schemas("app").defaultSchema("app").createSchemas(false).initSql("SET ROLE crud_owner")
                .locations("classpath:db/migration").load().migrate();
        provisionRole("docker/postgres/provision-outbox-worker.sql", "OUTBOX_DB_PASSWORD", WORKER_PASSWORD);
        provisionRole("docker/postgres/provision-outbox-consumer.sql", "OUTBOX_CONSUMER_DB_PASSWORD",
                CONSUMER_PASSWORD);
    }

    private static void provisionRole(String hostPath, String passwordVariable, String password) {
        try {
            var containerPath = "/tmp/" + Path.of(hostPath).getFileName();
            POSTGRES.copyFileToContainer(org.testcontainers.utility.MountableFile.forHostPath(Path.of(hostPath)),
                    containerPath);
            var result = POSTGRES.execInContainer("env", passwordVariable + "=" + password,
                    "psql", "-U", POSTGRES.getUsername(), "-d", POSTGRES.getDatabaseName(), "-f", containerPath);
            assertThat(result.getExitCode()).as("restricted database role provisioning").isZero();
        } catch (Exception failure) {
            throw new IllegalStateException("Failed to provision isolated integration test role", failure);
        }
    }

    private static void provisionTopics() {
        try (var adminClient = adminClient()) {
            adminClient.createTopics(List.of(new NewTopic(EVENTS_TOPIC, 1, (short) 1),
                    new NewTopic(QUARANTINE_TOPIC, 1, (short) 1))).all().get(10, TimeUnit.SECONDS);
        } catch (Exception failure) {
            throw new IllegalStateException("Failed to provision isolated integration test topics", failure);
        }
    }

    private static AdminClient adminClient() {
        return AdminClient.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers()));
    }
}