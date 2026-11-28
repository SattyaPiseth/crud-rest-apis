package sattya.piseth.crudrestapis.outbox.consumer;

import java.nio.charset.StandardCharsets;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.LoggerFactory;
import sattya.piseth.crudrestapis.outbox.KafkaRecordSize;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;

@Component
@RequiredArgsConstructor
@ConditionalOnProperty(name = "app.outbox.consumer.enabled", havingValue = "true")
public class KafkaOutboxReceiptListener {
    private final OutboxReceiptStore receiptStore;
    private final ObjectMapper objectMapper;
    private final KafkaReceiptConsumerSettings settings;
    private final KafkaOutboxQuarantinePublisher quarantinePublisher;
    private final OutboxConsumerMetrics metrics;

    @KafkaListener(id = "outboxReceiptListener", topics = "${app.outbox.consumer.source-topic}",
            groupId = "${app.outbox.consumer.group-id}",
            containerFactory = "outboxReceiptKafkaListenerContainerFactory")
    public void receive(ConsumerRecord<byte[], byte[]> record, Acknowledgment acknowledgment) {
        try {
            if (!settings.sourceTopic().equals(record.topic()))
                throw new InvalidOutboxEnvelopeException("UNTRUSTED_SOURCE");
            if (record.value() == null || !KafkaRecordSize.withinLimit(record.key(), record.value(), settings.maxRecordBytes()))
                throw new InvalidOutboxEnvelopeException("INVALID_ENVELOPE");
            var value = decode(record.value(), "INVALID_ENVELOPE");
            var envelope = OutboxEventEnvelope.parse(value, objectMapper);
            var key = record.key() == null ? null : decode(record.key(), "INVALID_ENVELOPE");
            if (!envelope.aggregateId().toString().equals(key))
                throw new InvalidOutboxEnvelopeException("INVALID_ENVELOPE");
            var result = OutboxReceiptDatabaseRetry.record(receiptStore, envelope, settings, metrics);
            metrics.receipt(result);
        } catch (InvalidOutboxEnvelopeException invalid) {
            quarantineAndAcknowledge(record, acknowledgment, invalid.failureCode());
            return;
        } catch (UnauthorizedOutboxTenantException unauthorized) {
            quarantineAndAcknowledge(record, acknowledgment, "UNAUTHORIZED_TENANT");
            return;
        } catch (OutboxReceiptConflictException conflict) {
            quarantineAndAcknowledge(record, acknowledgment, "EVENT_ID_CONFLICT");
            return;
        } catch (DataIntegrityViolationException integrity) {
            quarantineAndAcknowledge(record, acknowledgment, "RECEIPT_CONSTRAINT");
            return;
        }
        acknowledge(acknowledgment);
    }

    private void quarantineAndAcknowledge(ConsumerRecord<byte[], byte[]> record, Acknowledgment acknowledgment,
                                          String failureCode) {
        quarantinePublisher.publish(record, failureCode);
        metrics.quarantined(failureCode);
        acknowledge(acknowledgment);
    }

    private void acknowledge(Acknowledgment acknowledgment) {
        try {
            acknowledgment.acknowledge();
        } catch (RuntimeException failure) {
            metrics.offsetCommitFailed();
            LoggerFactory.getLogger(KafkaOutboxReceiptListener.class)
                    .warn("Kafka offset commit failed or was uncertain after receipt persistence; redelivery is safe");
            throw failure;
        }
    }

    private static String decode(byte[] value, String failureCode) {
        try {
            return StandardCharsets.UTF_8.newDecoder().onMalformedInput(CodingErrorAction.REPORT)
                    .onUnmappableCharacter(CodingErrorAction.REPORT).decode(ByteBuffer.wrap(value)).toString();
        } catch (CharacterCodingException failure) {
            throw new InvalidOutboxEnvelopeException(failureCode);
        }
    }
}