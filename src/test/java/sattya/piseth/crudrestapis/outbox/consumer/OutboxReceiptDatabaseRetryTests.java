package sattya.piseth.crudrestapis.outbox.consumer;

import java.sql.SQLException;
import java.util.UUID;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.mock.env.MockEnvironment;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class OutboxReceiptDatabaseRetryTests {
    @Test
    void retriesOnlyKnownTransientDatabaseErrorsWithBoundedAttempts() {
        var store = mock(OutboxReceiptStore.class);
        var envelope = envelope();
        var metrics = new OutboxConsumerMetrics(new SimpleMeterRegistry());
        when(store.record(envelope)).thenThrow(new DataAccessResourceFailureException(
                        "connection interrupted", new SQLException("connection reset", "08006")))
                .thenReturn(OutboxReceiptStore.ReceiptResult.CREATED);

        assertThat(OutboxReceiptDatabaseRetry.record(store, envelope, settings(3), metrics))
                .isEqualTo(OutboxReceiptStore.ReceiptResult.CREATED);
        verify(store, times(2)).record(envelope);
    }

    @Test
    void exhaustedOrNonTransientDatabaseFailuresRemainUnacknowledged() {
        var store = mock(OutboxReceiptStore.class);
        var envelope = envelope();
        var metrics = new OutboxConsumerMetrics(new SimpleMeterRegistry());
        when(store.record(envelope)).thenThrow(new DataAccessResourceFailureException(
                "connection interrupted", new SQLException("connection reset", "08006")));

        assertThatThrownBy(() -> OutboxReceiptDatabaseRetry.record(store, envelope, settings(2), metrics))
                .isInstanceOf(ReceiptDatabaseUnavailableException.class);
        verify(store, times(2)).record(envelope);

        var integrityStore = mock(OutboxReceiptStore.class);
        when(integrityStore.record(envelope)).thenThrow(new DataIntegrityViolationException("constraint"));
        assertThatThrownBy(() -> OutboxReceiptDatabaseRetry.record(integrityStore, envelope, settings(3), metrics))
                .isInstanceOf(DataIntegrityViolationException.class);
        verify(integrityStore, times(1)).record(envelope);
    }

    private static KafkaReceiptConsumerSettings settings(int attempts) {
        var environment = new MockEnvironment()
                .withProperty("app.outbox.consumer.kafka.bootstrap-servers", "localhost:9092")
                .withProperty("app.outbox.consumer.kafka.security.protocol", "PLAINTEXT")
                .withProperty("app.outbox.consumer.group-id", "notification-created-receipt-v1")
                .withProperty("app.outbox.consumer.source-topic", "notification-events-v1")
                .withProperty("app.outbox.consumer.database-retry-attempts", Integer.toString(attempts));
        return KafkaReceiptConsumerSettings.from(environment);
    }

    private static OutboxEventEnvelope envelope() {
        var tenant = UUID.fromString("b7000000-0000-4000-8000-000000000002");
        var aggregate = UUID.fromString("b7000000-0000-4000-8000-000000000003");
        return new OutboxEventEnvelope(UUID.fromString("b7000000-0000-4000-8000-000000000001"), tenant,
                aggregate, "notification.created", 1,
                "{\"notificationId\":\"" + aggregate
                        + "\",\"recipientCount\":1,\"occurredAt\":\"2026-11-27T00:00:00Z\"}");
    }
}