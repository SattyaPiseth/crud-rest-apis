package sattya.piseth.crudrestapis.outbox.consumer;

import java.sql.SQLException;
import java.util.UUID;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.dao.TransientDataAccessResourceException;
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
        when(store.recordReceipt(envelope)).thenThrow(new DataAccessResourceFailureException(
                        "connection interrupted", new SQLException("connection reset", "08006")))
                .thenReturn(OutboxReceiptStore.ReceiptResult.CREATED);

        assertThat(OutboxReceiptDatabaseRetry.recordReceipt(store, envelope, settings(3), metrics))
                .isEqualTo(OutboxReceiptStore.ReceiptResult.CREATED);
        verify(store, times(2)).recordReceipt(envelope);
    }

    @Test
    void exhaustedOrNonTransientDatabaseFailuresRemainUnacknowledged() {
        var store = mock(OutboxReceiptStore.class);
        var envelope = envelope();
        var metrics = new OutboxConsumerMetrics(new SimpleMeterRegistry());
        when(store.recordReceipt(envelope)).thenThrow(new DataAccessResourceFailureException(
                "connection interrupted", new SQLException("connection reset", "08006")));

        var retrySettings = settings(2);
        assertThatThrownBy(() -> OutboxReceiptDatabaseRetry.recordReceipt(store, envelope, retrySettings, metrics))
                .isInstanceOf(ReceiptDatabaseUnavailableException.class);
        verify(store, times(2)).recordReceipt(envelope);

        var integrityStore = mock(OutboxReceiptStore.class);
        when(integrityStore.recordReceipt(envelope)).thenThrow(new DataIntegrityViolationException("constraint"));
        var retrySettings2 = settings(3);
        assertThatThrownBy(() -> OutboxReceiptDatabaseRetry.recordReceipt(integrityStore, envelope, retrySettings2, metrics))
                .isInstanceOf(DataIntegrityViolationException.class);
        verify(integrityStore, times(1)).recordReceipt(envelope);
    }

    @Test
    void retriesRecognizedSqlStatesAndSpringTransientExceptions() {
        for (var state : new String[]{"08006", "40001", "55P03", "57P01", "53300", "57014"}) {
            var store = mock(OutboxReceiptStore.class);
            var envelope = envelope();
            when(store.recordReceipt(envelope)).thenThrow(new DataAccessResourceFailureException("transient",
                            new SQLException("temporary", state)))
                    .thenReturn(OutboxReceiptStore.ReceiptResult.CREATED);

            assertThat(OutboxReceiptDatabaseRetry.recordReceipt(store, envelope, settings(2, "1ms", "2ms"),
                    new OutboxConsumerMetrics(new SimpleMeterRegistry())))
                    .isEqualTo(OutboxReceiptStore.ReceiptResult.CREATED);
            verify(store, times(2)).recordReceipt(envelope);
        }

        var transientStore = mock(OutboxReceiptStore.class);
        var envelope = envelope();
        when(transientStore.recordReceipt(envelope)).thenThrow(new TransientDataAccessResourceException("transient"))
                .thenReturn(OutboxReceiptStore.ReceiptResult.CREATED);
        assertThat(OutboxReceiptDatabaseRetry.recordReceipt(transientStore, envelope, settings(2, "1ms", "2ms"),
                new OutboxConsumerMetrics(new SimpleMeterRegistry())))
                .isEqualTo(OutboxReceiptStore.ReceiptResult.CREATED);
        verify(transientStore, times(2)).recordReceipt(envelope);
    }

    @Test
    void rejectsUnknownSqlStatesAndRestoresInterruptStatusDuringBackoff() {
        var envelope = envelope();
        var nonTransient = mock(OutboxReceiptStore.class);
        var databaseFailure = new DataAccessResourceFailureException("constraint",
                new SQLException("invalid data", "22000"));
        when(nonTransient.recordReceipt(envelope)).thenThrow(databaseFailure);
        var retrySettings = settings(3, "1ms", "2ms");
        var metrics = new OutboxConsumerMetrics(new SimpleMeterRegistry());
        assertThatThrownBy(() -> OutboxReceiptDatabaseRetry.recordReceipt(nonTransient, envelope, retrySettings, metrics))
                .isSameAs(databaseFailure);
        verify(nonTransient, times(1)).recordReceipt(envelope);

        var missingSqlState = mock(OutboxReceiptStore.class);
        when(missingSqlState.recordReceipt(envelope)).thenThrow(new DataAccessResourceFailureException(
                "connection failure", new SQLException("unknown state")));
        var retrySettings2 = settings(3, "1ms", "2ms");
        var metrics2 = new OutboxConsumerMetrics(new SimpleMeterRegistry());
        assertThatThrownBy(() -> OutboxReceiptDatabaseRetry.recordReceipt(missingSqlState, envelope, retrySettings2, metrics2))
                .isInstanceOf(DataAccessResourceFailureException.class);

        var noCause = mock(OutboxReceiptStore.class);
        when(noCause.recordReceipt(envelope)).thenThrow(new DataAccessResourceFailureException("no nested cause"));
        var retrySettings3 = settings(3, "1ms", "2ms");
        var metrics3 = new OutboxConsumerMetrics(new SimpleMeterRegistry());
        assertThatThrownBy(() -> OutboxReceiptDatabaseRetry.recordReceipt(noCause, envelope, retrySettings3, metrics3))
                .isInstanceOf(DataAccessResourceFailureException.class);

        Throwable deepCause = new SQLException("unknown after bounded traversal", "22000");
        for (int depth = 0; depth < 10; depth++) deepCause = new IllegalStateException("nested", deepCause);
        var deeplyNested = mock(OutboxReceiptStore.class);
        when(deeplyNested.recordReceipt(envelope)).thenThrow(new DataAccessResourceFailureException("wrapped", deepCause));
        var retrySettings4 = settings(3, "1ms", "2ms");
        var metrics4 = new OutboxConsumerMetrics(new SimpleMeterRegistry());
        assertThatThrownBy(() -> OutboxReceiptDatabaseRetry.recordReceipt(deeplyNested, envelope, retrySettings4, metrics4))
                .isInstanceOf(DataAccessResourceFailureException.class);

        var interrupted = mock(OutboxReceiptStore.class);
        when(interrupted.recordReceipt(envelope)).thenThrow(new DataAccessResourceFailureException(
                "connection interrupted", new SQLException("connection reset", "08006")));
        Thread.currentThread().interrupt();
        try {
            var retrySettings5 = settings(2, "1s", "2s");
            var metrics5 = new OutboxConsumerMetrics(new SimpleMeterRegistry());
            assertThatThrownBy(() -> OutboxReceiptDatabaseRetry.recordReceipt(interrupted, envelope, retrySettings5, metrics5))
                    .isInstanceOf(ReceiptDatabaseUnavailableException.class);
            assertThat(Thread.currentThread().isInterrupted()).isTrue();
        } finally {
            Thread.interrupted();
        }
        verify(interrupted, times(1)).recordReceipt(envelope);
    }

    private static KafkaReceiptConsumerSettings settings(int attempts) {
        return settings(attempts, "250ms", "2s");
    }

    private static KafkaReceiptConsumerSettings settings(int attempts, String initialBackoff, String maxBackoff) {
        var environment = new MockEnvironment()
                .withProperty("app.outbox.consumer.kafka.bootstrap-servers", "localhost:9092")
                .withProperty("app.outbox.consumer.kafka.security.protocol", "PLAINTEXT")
                .withProperty("app.outbox.consumer.group-id", "notification-created-receipt-v1")
                .withProperty("app.outbox.consumer.source-topic", "notification-events-v1")
                .withProperty("app.outbox.consumer.database-retry-attempts", Integer.toString(attempts))
                .withProperty("app.outbox.consumer.database-retry-initial-backoff", initialBackoff)
                .withProperty("app.outbox.consumer.database-retry-max-backoff", maxBackoff);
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