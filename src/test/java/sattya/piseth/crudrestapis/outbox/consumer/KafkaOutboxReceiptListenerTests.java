package sattya.piseth.crudrestapis.outbox.consumer;

import java.nio.charset.StandardCharsets;
import java.util.UUID;
import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.sql.SQLException;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.mockito.InOrder;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.mock.env.MockEnvironment;
import tools.jackson.databind.ObjectMapper;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class KafkaOutboxReceiptListenerTests {
    private static final String TOPIC = "notification-events-v1";
    private static final UUID AGGREGATE = UUID.fromString("b7000000-0000-4000-8000-000000000003");
    private static final String VALUE = """
            {"eventId":"b7000000-0000-4000-8000-000000000001","tenantId":"b7000000-0000-4000-8000-000000000002","aggregateId":"b7000000-0000-4000-8000-000000000003","eventType":"notification.created","schemaVersion":1,"payload":"{\\"notificationId\\":\\"b7000000-0000-4000-8000-000000000003\\",\\"recipientCount\\":1,\\"occurredAt\\":\\"2026-11-27T00:00:00Z\\"}"}
            """;

    @Test
    void commitsReceiptBeforeAcknowledgingTheOffset() {
        var store = mock(OutboxReceiptStore.class);
        var quarantine = mock(KafkaOutboxQuarantinePublisher.class);
        when(store.recordReceipt(org.mockito.ArgumentMatchers.any())).thenReturn(OutboxReceiptStore.ReceiptResult.CREATED);
        var acknowledgment = mock(Acknowledgment.class);
        var listener = listener(store, quarantine);

        listener.receive(sourceRecord(TOPIC, AGGREGATE.toString(), VALUE), acknowledgment);

        InOrder order = inOrder(store, acknowledgment);
        order.verify(store).recordReceipt(org.mockito.ArgumentMatchers.any());
        order.verify(acknowledgment).acknowledge();
    }

    @Test
    void invalidEnvelopeWrongTopicAndWrongKeyAreQuarantinedBeforeAcknowledgment() {
        var store = mock(OutboxReceiptStore.class);
        var quarantine = mock(KafkaOutboxQuarantinePublisher.class);
        var acknowledgment = mock(Acknowledgment.class);
        var listener = listener(store, quarantine);

        listener.receive(sourceRecord(TOPIC, AGGREGATE.toString(),
                VALUE.replace("\"schemaVersion\":1", "\"schemaVersion\":2")), acknowledgment);
        listener.receive(sourceRecord("unexpected-topic", AGGREGATE.toString(), VALUE), acknowledgment);
        listener.receive(sourceRecord(TOPIC, "wrong-key", VALUE), acknowledgment);
        verifyNoInteractions(store);
        verify(quarantine, times(3)).publish(org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.anyString());
        verify(acknowledgment, times(3)).acknowledge();
    }

    @Test
    void nullOversizedAndMalformedByteRecordsAreQuarantinedBeforeAcknowledgment() {
        var store = mock(OutboxReceiptStore.class);
        var quarantine = mock(KafkaOutboxQuarantinePublisher.class);
        var acknowledgment = mock(Acknowledgment.class);
        var listener = listener(store, quarantine);
        var validKey = AGGREGATE.toString().getBytes(StandardCharsets.UTF_8);
        var validValue = VALUE.getBytes(StandardCharsets.UTF_8);

        listener.receive(sourceRecord(TOPIC, validKey, null), acknowledgment);
        listener.receive(sourceRecord(TOPIC, null, validValue), acknowledgment);
        listener.receive(sourceRecord(TOPIC, new byte[]{(byte) 0xFF}, validValue), acknowledgment);
        listener.receive(sourceRecord(TOPIC, validKey, new byte[]{(byte) 0xFF}), acknowledgment);
        listener.receive(sourceRecord(TOPIC, validKey, new byte[262_145]), acknowledgment);

        verifyNoInteractions(store);
        verify(quarantine, times(5)).publish(org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.anyString());
        verify(acknowledgment, times(5)).acknowledge();
    }

    @Test
    void receiptConflictAndConstraintFailuresAreQuarantinedWithSpecificCodes() {
        var conflictStore = mock(OutboxReceiptStore.class);
        when(conflictStore.recordReceipt(org.mockito.ArgumentMatchers.any()))
                .thenThrow(new OutboxReceiptConflictException());
        var conflictQuarantine = mock(KafkaOutboxQuarantinePublisher.class);
        var conflictAck = mock(Acknowledgment.class);
        listener(conflictStore, conflictQuarantine).receive(
                sourceRecord(TOPIC, AGGREGATE.toString(), VALUE), conflictAck);
        verify(conflictQuarantine).publish(org.mockito.ArgumentMatchers.any(),
                org.mockito.ArgumentMatchers.eq("EVENT_ID_CONFLICT"));
        verify(conflictAck).acknowledge();

        var constraintStore = mock(OutboxReceiptStore.class);
        when(constraintStore.recordReceipt(org.mockito.ArgumentMatchers.any()))
                .thenThrow(new DataIntegrityViolationException("constraint"));
        var constraintQuarantine = mock(KafkaOutboxQuarantinePublisher.class);
        var constraintAck = mock(Acknowledgment.class);
        listener(constraintStore, constraintQuarantine).receive(
                sourceRecord(TOPIC, AGGREGATE.toString(), VALUE), constraintAck);
        verify(constraintQuarantine).publish(org.mockito.ArgumentMatchers.any(),
                org.mockito.ArgumentMatchers.eq("RECEIPT_CONSTRAINT"));
        verify(constraintAck).acknowledge();
    }

    @Test
    void quarantineFailureLeavesTheSourceOffsetUnacknowledged() {
        var store = mock(OutboxReceiptStore.class);
        var quarantine = mock(KafkaOutboxQuarantinePublisher.class);
        doThrow(new QuarantinePublicationException())
                .when(quarantine).publish(org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.anyString());
        var acknowledgment = mock(Acknowledgment.class);
        var listener = listener(store, quarantine);

        var source = sourceRecord("unexpected-topic", AGGREGATE.toString(), VALUE);
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> listener.receive(source, acknowledgment))
                .isInstanceOf(QuarantinePublicationException.class);
        verifyNoInteractions(store, acknowledgment);
    }

    @Test
    void exhaustedDatabaseFailureDoesNotQuarantineOrAcknowledge() {
        var store = mock(OutboxReceiptStore.class);
        when(store.recordReceipt(org.mockito.ArgumentMatchers.any())).thenThrow(new DataAccessResourceFailureException(
                "connection interrupted", new SQLException("connection reset", "08006")));
        var quarantine = mock(KafkaOutboxQuarantinePublisher.class);
        var acknowledgment = mock(Acknowledgment.class);
        var listener = listener(store, quarantine);

        var source = sourceRecord(TOPIC, AGGREGATE.toString(), VALUE);
        assertThatThrownBy(() -> listener.receive(source, acknowledgment))
                .isInstanceOf(ReceiptDatabaseUnavailableException.class);
        verify(store, times(3)).recordReceipt(org.mockito.ArgumentMatchers.any());
        verifyNoInteractions(quarantine, acknowledgment);
    }

    @Test
    void offsetCommitFailureIsObservableAndLeavesTheCommittedReceiptForReplay() {
        var store = mock(OutboxReceiptStore.class);
        when(store.recordReceipt(org.mockito.ArgumentMatchers.any())).thenReturn(OutboxReceiptStore.ReceiptResult.CREATED);
        var quarantine = mock(KafkaOutboxQuarantinePublisher.class);
        var acknowledgment = mock(Acknowledgment.class);
        doThrow(new org.apache.kafka.common.KafkaException("simulated ambiguous commit"))
                .when(acknowledgment).acknowledge();
        var metrics = new SimpleMeterRegistry();
        var listener = listener(store, quarantine, metrics);
        var logger = (Logger) LoggerFactory.getLogger(KafkaOutboxReceiptListener.class);
        var appender = new ListAppender<ILoggingEvent>();
        appender.start();
        logger.addAppender(appender);

        try {
            var source = sourceRecord(TOPIC, AGGREGATE.toString(), VALUE);
            assertThatThrownBy(() -> listener.receive(source, acknowledgment))
                    .isInstanceOf(org.apache.kafka.common.KafkaException.class);

            verify(store).recordReceipt(org.mockito.ArgumentMatchers.any());
            verifyNoInteractions(quarantine);
            assertThat(metrics.get("outbox.consumer.offset.commit.failed").counter().count()).isEqualTo(1.0);
            assertThat(appender.list).singleElement().satisfies(event -> {
                assertThat(event.getLevel()).isEqualTo(Level.WARN);
                assertThat(event.getFormattedMessage()).isEqualTo(
                        "Kafka offset commit failed or was uncertain after receipt persistence; redelivery is safe");
                assertThat(event.getThrowableProxy()).isNull();
                assertThat(event.getFormattedMessage()).doesNotContain(VALUE, AGGREGATE.toString(),
                        "simulated ambiguous commit");
            });
        } finally {
            logger.detachAppender(appender);
            appender.stop();
        }
    }

    private static KafkaOutboxReceiptListener listener(OutboxReceiptStore store,
                                                       KafkaOutboxQuarantinePublisher quarantine) {
        return listener(store, quarantine, new SimpleMeterRegistry());
    }

    private static KafkaOutboxReceiptListener listener(OutboxReceiptStore store,
                                                       KafkaOutboxQuarantinePublisher quarantine,
                                                       SimpleMeterRegistry metrics) {
        var environment = new MockEnvironment()
                .withProperty("app.outbox.consumer.kafka.bootstrap-servers", "localhost:9092")
                .withProperty("app.outbox.consumer.kafka.security.protocol", "PLAINTEXT")
                .withProperty("app.outbox.consumer.group-id", "notification-created-receipt-v1")
                .withProperty("app.outbox.consumer.source-topic", TOPIC);
        return new KafkaOutboxReceiptListener(store, new ObjectMapper(),
                KafkaReceiptConsumerSettings.from(environment), quarantine,
                new OutboxConsumerMetrics(metrics));
    }

    private static ConsumerRecord<byte[], byte[]> sourceRecord(String topic, String key, String value) {
        return sourceRecord(topic, key.getBytes(StandardCharsets.UTF_8), value.getBytes(StandardCharsets.UTF_8));
    }

    private static ConsumerRecord<byte[], byte[]> sourceRecord(String topic, byte[] key, byte[] value) {
        return new ConsumerRecord<>(topic, 0, 0L, key, value);
    }
}