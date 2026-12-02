package sattya.piseth.crudrestapis.outbox.consumer;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.support.JdbcTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.support.Acknowledgment;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;
import tools.jackson.databind.ObjectMapper;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

@Testcontainers
class OutboxReceiptStoreIntegrationTests {
    private static final String PASSWORD = "receipt-test-only";
    private static final ObjectMapper MAPPER = new ObjectMapper();
    @Container
    static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer("postgres:18.7-trixie")
            .withDatabaseName("crud_rest_apis");
    static JdbcTemplate admin;
    static HikariDataSource consumerPool;
    static HikariDataSource concurrentPool;
    static HikariDataSource auditorPool;
    UUID tenantA;
    UUID tenantB;
    UUID aggregateB;
    OutboxReceiptStore store;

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
                java.nio.file.Path.of("docker/postgres/provision-outbox-consumer.sql")),
                "/tmp/provision-outbox-consumer.sql");
        var provision = POSTGRES.execInContainer("env", "OUTBOX_CONSUMER_DB_PASSWORD=" + PASSWORD,
                "psql", "-U", POSTGRES.getUsername(), "-d", POSTGRES.getDatabaseName(),
                "-f", "/tmp/provision-outbox-consumer.sql");
        assertThat(provision.getExitCode()).as("consumer role provisioning script").isZero();

        var config = new HikariConfig();
        config.setJdbcUrl(POSTGRES.getJdbcUrl());
        config.setUsername("crud_event_consumer");
        config.setPassword(PASSWORD);
        config.setMaximumPoolSize(1);
        config.setMinimumIdle(0);
        consumerPool = new HikariDataSource(config);
        OutboxReceiptDatabaseConfiguration.verifyRole(new JdbcTemplate(consumerPool));
        var concurrentConfig = new HikariConfig();
        concurrentConfig.setJdbcUrl(POSTGRES.getJdbcUrl());
        concurrentConfig.setUsername("crud_event_consumer");
        concurrentConfig.setPassword(PASSWORD);
        concurrentConfig.setMaximumPoolSize(8);
        concurrentConfig.setMinimumIdle(0);
        concurrentPool = new HikariDataSource(concurrentConfig);
        admin.execute("CREATE ROLE crud_ops_auditor LOGIN PASSWORD 'ops-test-only' NOINHERIT NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS");
        admin.execute("GRANT CONNECT ON DATABASE crud_rest_apis TO crud_ops_auditor");
        admin.execute("GRANT USAGE ON SCHEMA app TO crud_ops_auditor");
        admin.execute("GRANT SELECT ON app.outbox_event TO crud_ops_auditor");
        var auditorConfig = new HikariConfig();
        auditorConfig.setJdbcUrl(POSTGRES.getJdbcUrl());
        auditorConfig.setUsername("crud_ops_auditor");
        auditorConfig.setPassword("ops-test-only");
        auditorConfig.setMaximumPoolSize(1);
        auditorConfig.setMinimumIdle(0);
        auditorPool = new HikariDataSource(auditorConfig);
    }

    @AfterAll
    static void closePool() {
        if (consumerPool != null) consumerPool.close();
        if (concurrentPool != null) concurrentPool.close();
        if (auditorPool != null) auditorPool.close();
    }

    @BeforeEach
    void prepare() {
        admin.execute("DELETE FROM app.processed_event");
        admin.execute("DELETE FROM app.notification");
        tenantA = UUID.randomUUID();
        tenantB = UUID.randomUUID();
        aggregateB = UUID.randomUUID();
        seedNotification(tenantA, aggregateId());
        seedNotification(tenantB, aggregateB);
        store = new OutboxReceiptStore(consumerPool, settings(List.of(tenantA, tenantB)));
    }

    @Test
    void createsOneTenantScopedReceiptAndMatchingRedeliveryIsNoOp() {
        var event = event(tenantA, aggregateId(), 1);

        assertThat(store.recordReceipt(event)).isEqualTo(OutboxReceiptStore.ReceiptResult.CREATED);
        assertThat(store.recordReceipt(event)).isEqualTo(OutboxReceiptStore.ReceiptResult.DUPLICATE);
        assertThat(admin.queryForObject("SELECT count(*) FROM app.processed_event", Long.class)).isEqualTo(1);
        assertThat(admin.queryForObject("SELECT request_hash FROM app.processed_event", String.class))
                .isEqualTo(OutboxReceiptFingerprint.of(event));
        assertThat(admin.queryForObject("SELECT notification_id FROM app.processed_event", UUID.class))
                .isEqualTo(event.aggregateId());
    }

    @Test
    void conflictingContentForSameReceiptIdentityIsRejected() {
        store.recordReceipt(event(tenantA, aggregateId(), 1));

        var conflictingEvent = event(tenantA, aggregateId(), 2);
        assertThatThrownBy(() -> store.recordReceipt(conflictingEvent))
                .isInstanceOf(OutboxReceiptConflictException.class);
        assertThat(admin.queryForObject("SELECT count(*) FROM app.processed_event", Long.class)).isEqualTo(1);
    }

    @Test
    void healthCheckSucceedsAgainstTheReceiptDatabase() {
        assertThatCode(store::healthCheck).doesNotThrowAnyException();
    }

    @Test
    void closeAcceptsADataSourceThatIsNotManagedByHikari() {
        var dataSource = new DriverManagerDataSource(POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword());
        var independentlyManagedStore = new OutboxReceiptStore(dataSource, settings(List.of(tenantA)));

        assertThatCode(independentlyManagedStore::close).doesNotThrowAnyException();
    }

    @Test
    void concurrentMatchingDeliveriesCreateExactlyOneReceipt() throws Exception {
        var event = event(tenantA, aggregateId(), 1);
        var outcomes = concurrently(List.of(event, event, event, event, event, event, event, event));

        assertThat(outcomes).containsExactlyInAnyOrder("CREATED", "DUPLICATE", "DUPLICATE", "DUPLICATE",
                "DUPLICATE", "DUPLICATE", "DUPLICATE", "DUPLICATE");
        assertThat(admin.queryForObject("SELECT count(*) FROM app.processed_event", Long.class)).isEqualTo(1);
    }

    @Test
    void concurrentConflictingContentNeverBecomesSuccessfulDuplicate() throws Exception {
        var first = event(tenantA, aggregateId(), 1);
        var conflicting = event(tenantA, aggregateId(), 2);
        var outcomes = concurrently(List.of(first, conflicting, first, conflicting, first, conflicting));

        assertThat(outcomes).contains("CREATED").contains("CONFLICT");
        assertThat(outcomes.stream().filter("DUPLICATE"::equals).count()).isLessThan(3);
        assertThat(admin.queryForObject("SELECT count(*) FROM app.processed_event", Long.class)).isEqualTo(1);
    }

    @Test
    void tenantOutsideTrustedAllowlistNeverReachesTheDatabase() {
        var unauthorized = event(UUID.randomUUID(), UUID.randomUUID(), 1);

        assertThatThrownBy(() -> store.recordReceipt(unauthorized))
                .isInstanceOf(UnauthorizedOutboxTenantException.class);
        assertThat(admin.queryForObject("SELECT count(*) FROM app.processed_event", Long.class)).isZero();
    }

    @Test
    void transactionLocalTenantContextDoesNotLeakWhenThePoolConnectionIsReused() {
        store.recordReceipt(event(tenantA, aggregateId(), 1));
        var context = new JdbcTemplate(consumerPool).queryForObject(
                "SELECT current_setting('app.tenant_id', true)", String.class);

        assertThat(context).isNullOrEmpty();
        assertThat(new JdbcTemplate(consumerPool).queryForObject(
                "SELECT count(*) FROM app.processed_event", Long.class)).isZero();
        assertThat(store.recordReceipt(event(tenantB, aggregateB, 1)))
                .isEqualTo(OutboxReceiptStore.ReceiptResult.CREATED);
    }

    @Test
    void replayAfterReceiptCommitAndFailedOffsetAckIsAnIdempotentDuplicate() {
        var event = event(tenantA, aggregateId(), 1);
        var sourceRecord = sourceRecord(event);
        var listener = listener();
        var failedAck = mock(Acknowledgment.class);
        doThrow(new IllegalStateException("simulated offset-commit failure")).when(failedAck).acknowledge();

        assertThatThrownBy(() -> listener.receive(sourceRecord, failedAck)).isInstanceOf(IllegalStateException.class);
        assertThat(admin.queryForObject("SELECT count(*) FROM app.processed_event", Long.class)).isEqualTo(1);

        var replayAck = mock(Acknowledgment.class);
        listener.receive(sourceRecord, replayAck);
        verify(replayAck).acknowledge();
        assertThat(admin.queryForObject("SELECT count(*) FROM app.processed_event", Long.class)).isEqualTo(1);
    }

    @Test
    void startupRoleVerificationRejectsReceiptMutationGrants() {
        admin.execute("GRANT UPDATE ON app.processed_event TO crud_event_consumer");
        try {
            var consumerJdbc = new JdbcTemplate(consumerPool);
            assertThatThrownBy(() -> OutboxReceiptDatabaseConfiguration.verifyRole(consumerJdbc))
                    .isInstanceOf(IllegalStateException.class).hasMessage("Receipt database role is not restricted");
        } finally {
            admin.execute("REVOKE UPDATE ON app.processed_event FROM crud_event_consumer");
        }
        OutboxReceiptDatabaseConfiguration.verifyRole(new JdbcTemplate(consumerPool));
    }

    @Test
    void receiptDatabaseInitializationRejectsUnrelatedAccessAndClosesItsPool() {
        admin.execute("GRANT SELECT ON app.notification TO crud_event_consumer");
        try {
            var configuration = new OutboxReceiptDatabaseConfiguration();
            var receiptSettings = settings(List.of(tenantA));
            assertThatThrownBy(() -> configuration.outboxReceiptStore(receiptSettings))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessage("Receipt database initialization failed; verify V2, restricted role, and connectivity");
        } finally {
            admin.execute("REVOKE SELECT ON app.notification FROM crud_event_consumer");
        }
        OutboxReceiptDatabaseConfiguration.verifyRole(new JdbcTemplate(consumerPool));
    }

    @Test
    void routeDrainQueryBlocksEveryUnresolvedLifecycleStateUntilResolved() {
        var unresolved = List.of("PENDING", "PROCESSING", "RETRY", "FAILED");
        for (var state : unresolved) insertOutboxEvent(tenantA, UUID.randomUUID(), state);
        insertOutboxEvent(tenantA, UUID.randomUUID(), "PUBLISHED");
        insertOutboxEvent(tenantA, UUID.randomUUID(), "PENDING", "notification.updated", 1);
        insertOutboxEvent(tenantA, UUID.randomUUID(), "PENDING", "notification.created", 2);

        assertThat(unresolvedOutboxCount(tenantA)).isEqualTo(4);
        admin.update("""
                UPDATE app.outbox_event SET state='PUBLISHED', published_at=clock_timestamp(),
                    next_attempt_at=NULL, claim_token=NULL, lease_until=NULL, failure_code=NULL
                WHERE tenant_id=? AND event_type='notification.created' AND schema_version=1
                    AND state IN ('PENDING','PROCESSING','RETRY','FAILED')
                """, tenantA);
        assertThat(unresolvedOutboxCount(tenantA)).isZero();
        assertThat(unresolvedOutboxCount(tenantB)).isZero();
    }

    private static OutboxReceiptSettings settings(List<UUID> tenants) {
        return new OutboxReceiptSettings(tenants, "notification-service", "notification-created-receipt-v1",
                POSTGRES.getJdbcUrl(), PASSWORD);
    }

    private void seedNotification(UUID tenant, UUID id) {
        admin.update("""
                INSERT INTO app.notification
                    (id, tenant_id, version, created_at, updated_at, created_by, updated_by,
                     type, category, title, body)
                VALUES (?, ?, 0, clock_timestamp(), clock_timestamp(), 'test', 'test',
                        'TYPE', 'CATEGORY', 'Title', 'Body')
                """, id, tenant);
    }

    private void insertOutboxEvent(UUID tenant, UUID eventId, String state) {
        insertOutboxEvent(tenant, eventId, state, "notification.created", 1);
    }

    private void insertOutboxEvent(UUID tenant, UUID eventId, String state, String eventType, int schemaVersion) {
        var processing = state.equals("PROCESSING");
        var retry = state.equals("RETRY");
        var published = state.equals("PUBLISHED");
        admin.update("""
                INSERT INTO app.outbox_event
                    (id, tenant_id, version, created_at, updated_at, created_by, updated_by,
                     aggregate_id, event_type, schema_version, payload, published_at, state,
                     attempt_count, next_attempt_at, claim_token, lease_until, failure_code)
                VALUES (?, ?, 0, clock_timestamp(), clock_timestamp(), 'test', 'test', ?, ?, ?, '{}',
                    CASE WHEN ? THEN clock_timestamp() ELSE NULL END, ?,
                    CASE WHEN ? OR ? OR ? THEN 1 ELSE 0 END,
                    CASE WHEN ? THEN clock_timestamp() ELSE NULL END,
                    CASE WHEN ? THEN ? ELSE NULL END,
                    CASE WHEN ? THEN clock_timestamp() + interval '30 seconds' ELSE NULL END,
                    CASE WHEN ? THEN 'EXHAUSTED' WHEN ? THEN 'RETRYABLE' ELSE NULL END)
                """, eventId, tenant, UUID.randomUUID(), eventType, schemaVersion, published, state,
                processing, retry, state.equals("FAILED"), retry, processing, UUID.randomUUID(),
                processing, state.equals("FAILED"), retry);
    }

    private long unresolvedOutboxCount(UUID tenant) {
        var jdbc = new JdbcTemplate(auditorPool);
        var transactions = new TransactionTemplate(new JdbcTransactionManager(auditorPool));
        transactions.setIsolationLevel(TransactionDefinition.ISOLATION_READ_COMMITTED);
        return transactions.execute(status -> {
            jdbc.queryForObject("SELECT set_config('app.tenant_id', ?, true)", String.class, tenant.toString());
            return jdbc.queryForObject("""
                    SELECT count(*) FROM app.outbox_event
                    WHERE tenant_id=? AND event_type='notification.created' AND schema_version=1
                        AND state IN ('PENDING','PROCESSING','RETRY','FAILED')
                    """, Long.class, tenant);
        });
    }

    private List<String> concurrently(List<OutboxEventEnvelope> events) throws Exception {
        var pool = Executors.newFixedThreadPool(events.size());
        var ready = new CountDownLatch(events.size());
        var start = new CountDownLatch(1);
        try {
            var results = events.stream().map(event -> pool.submit(() -> {
                ready.countDown();
                if (!start.await(5, TimeUnit.SECONDS)) throw new IllegalStateException("Concurrency test did not start");
                try {
                    return new OutboxReceiptStore(concurrentPool, settings(List.of(tenantA, tenantB))).recordReceipt(event).name();
                } catch (OutboxReceiptConflictException _) {
                    return "CONFLICT";
                }
            })).toList();
            assertThat(ready.await(5, TimeUnit.SECONDS)).isTrue();
            start.countDown();
            return results.stream().map(result -> {
                try {
                    return result.get(10, TimeUnit.SECONDS);
                } catch (Exception failure) {
                    throw new IllegalStateException("Concurrent receipt operation failed", failure);
                }
            }).toList();
        } finally {
            pool.shutdownNow();
        }
    }

    private KafkaOutboxReceiptListener listener() {
        var environment = new org.springframework.mock.env.MockEnvironment()
                .withProperty("app.outbox.consumer.kafka.bootstrap-servers", "localhost:9092")
                .withProperty("app.outbox.consumer.kafka.security.protocol", "PLAINTEXT")
                .withProperty("app.outbox.consumer.group-id", "notification-created-receipt-v1")
                .withProperty("app.outbox.consumer.source-topic", "notification-events-v1");
        return new KafkaOutboxReceiptListener(store, MAPPER, KafkaReceiptConsumerSettings.from(environment),
                mock(KafkaOutboxQuarantinePublisher.class), new OutboxConsumerMetrics(new SimpleMeterRegistry()));
    }

    private static ConsumerRecord<byte[], byte[]> sourceRecord(OutboxEventEnvelope event) {
        var json = "{\"eventId\":\"" + event.eventId() + "\",\"tenantId\":\"" + event.tenantId()
                + "\",\"aggregateId\":\"" + event.aggregateId()
                + "\",\"eventType\":\"" + event.eventType() + "\",\"schemaVersion\":"
                + event.schemaVersion() + ",\"payload\":" + MAPPER.writeValueAsString(event.payload()) + "}";
        return new ConsumerRecord<>("notification-events-v1", 0, 0L,
                event.aggregateId().toString().getBytes(java.nio.charset.StandardCharsets.UTF_8),
                json.getBytes(java.nio.charset.StandardCharsets.UTF_8));
    }

    private static OutboxEventEnvelope event(UUID tenant, UUID aggregate, int recipientCount) {
        var payload = "{\"notificationId\":\"" + aggregate
                + "\",\"recipientCount\":" + recipientCount
                + ",\"occurredAt\":\"2026-11-27T00:00:00Z\"}";
        var json = "{\"eventId\":\"b7000000-0000-4000-8000-000000000001\",\"tenantId\":\"" + tenant
                + "\",\"aggregateId\":\"" + aggregate
                + "\",\"eventType\":\"notification.created\",\"schemaVersion\":1,\"payload\":"
                + MAPPER.writeValueAsString(payload) + "}";
        return OutboxEventEnvelope.parse(json, MAPPER);
    }

    private static UUID aggregateId() {
        return UUID.fromString("b7000000-0000-4000-8000-000000000003");
    }
}