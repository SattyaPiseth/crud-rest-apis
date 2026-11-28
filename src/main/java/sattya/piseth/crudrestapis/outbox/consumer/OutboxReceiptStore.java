package sattya.piseth.crudrestapis.outbox.consumer;

import java.util.List;
import java.util.Set;
import javax.sql.DataSource;
import com.zaxxer.hikari.HikariDataSource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.support.JdbcTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

public final class OutboxReceiptStore implements AutoCloseable {
    private static final String ACTOR = "service:kafka-outbox-receipt";
    private static final String INSERT_SQL = """
            INSERT INTO app.processed_event
                (id, tenant_id, producer_id, request_hash, notification_id, version,
                 created_at, updated_at, created_by, updated_by, consumer_name, event_id)
            VALUES (?, ?, ?, ?, ?, 0, clock_timestamp(), clock_timestamp(), ?, ?, ?, ?)
            ON CONFLICT (tenant_id, producer_id, consumer_name, event_id) DO NOTHING
            """;
    private static final String EXISTING_SQL = """
            SELECT request_hash, notification_id FROM app.processed_event
            WHERE tenant_id = ? AND producer_id = ? AND consumer_name = ? AND event_id = ?
            """;

    private final DataSource dataSource;
    private final JdbcTemplate jdbc;
    private final TransactionTemplate transactions;
    private final Set<java.util.UUID> tenants;
    private final String producerId;
    private final String consumerName;

    OutboxReceiptStore(DataSource dataSource, OutboxReceiptSettings settings) {
        this.dataSource = dataSource;
        this.jdbc = new JdbcTemplate(dataSource);
        this.transactions = new TransactionTemplate(new JdbcTransactionManager(dataSource));
        this.transactions.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
        this.transactions.setIsolationLevel(TransactionDefinition.ISOLATION_READ_COMMITTED);
        this.transactions.setTimeout(5);
        this.tenants = Set.copyOf(settings.tenants());
        this.producerId = settings.producerId();
        this.consumerName = settings.consumerName();
    }

    public ReceiptResult record(OutboxEventEnvelope envelope) {
        if (!tenants.contains(envelope.tenantId())) throw new UnauthorizedOutboxTenantException();
        var fingerprint = OutboxReceiptFingerprint.of(envelope);
        return transactions.execute(status -> {
            jdbc.queryForObject("SELECT set_config('app.tenant_id', ?, true)", String.class,
                    envelope.tenantId().toString());
            int inserted = jdbc.update(INSERT_SQL, java.util.UUID.randomUUID(), envelope.tenantId(), producerId,
                    fingerprint, envelope.aggregateId(), ACTOR, ACTOR, consumerName, envelope.eventId());
            if (inserted == 1) return ReceiptResult.CREATED;

            var existing = jdbc.query(EXISTING_SQL, (result, row) -> new ExistingReceipt(
                    result.getString("request_hash"), result.getObject("notification_id", java.util.UUID.class)),
                    envelope.tenantId(), producerId, consumerName, envelope.eventId());
            if (existing.size() != 1 || !fingerprint.equals(existing.getFirst().fingerprint())
                    || !envelope.aggregateId().equals(existing.getFirst().notificationId()))
                throw new OutboxReceiptConflictException();
            return ReceiptResult.DUPLICATE;
        });
    }

    public void healthCheck() {
        jdbc.queryForObject("SELECT 1", Integer.class);
    }

    @Override
    public void close() {
        if (dataSource instanceof HikariDataSource pool) pool.close();
    }

    public enum ReceiptResult { CREATED, DUPLICATE }
    private record ExistingReceipt(String fingerprint, java.util.UUID notificationId) {}
}