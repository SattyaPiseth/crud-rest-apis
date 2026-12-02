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
    public void receive(ConsumerRecord<byte[], byte[]> sourceRecord, Acknowledgment acknowledgment) {
        try {
            if (!settings.sourceTopic().equals(sourceRecord.topic()))
                throw new InvalidOutboxEnvelopeException("UNTRUSTED_SOURCE");
            if (sourceRecord.value() == null || !KafkaRecordSize.withinLimit(sourceRecord.key(), sourceRecord.value(), settings.maxRecordBytes()))
                throw new InvalidOutboxEnvelopeException("INVALID_ENVELOPE");
            var value = decode(sourceRecord.value(), "INVALID_ENVELOPE");
            var envelope = OutboxEventEnvelope.parse(value, objectMapper);
            var key = sourceRecord.key() == null ? null : decode(sourceRecord.key(), "INVALID_ENVELOPE");
            if (!envelope.aggregateId().toString().equals(key))
                throw new InvalidOutboxEnvelopeException("INVALID_ENVELOPE");
            var result = OutboxReceiptDatabaseRetry.recordReceipt(receiptStore, envelope, settings, metrics);
            metrics.receipt(result);
        } catch (InvalidOutboxEnvelopeException invalid) {
            quarantineAndAcknowledge(sourceRecord, acknowledgment, invalid.failureCode());
            return;
        } catch (UnauthorizedOutboxTenantException _) {
            quarantineAndAcknowledge(sourceRecord, acknowledgment, "UNAUTHORIZED_TENANT");
            return;
        } catch (OutboxReceiptConflictException _) {
            quarantineAndAcknowledge(sourceRecord, acknowledgment, "EVENT_ID_CONFLICT");
            return;
        } catch (DataIntegrityViolationException _) {
            quarantineAndAcknowledge(sourceRecord, acknowledgment, "RECEIPT_CONSTRAINT");
            return;
        }
        acknowledge(acknowledgment);
    }

    private void quarantineAndAcknowledge(ConsumerRecord<byte[], byte[]> sourceRecord, Acknowledgment acknowledgment,
                                          String failureCode) {
        quarantinePublisher.publish(sourceRecord, failureCode);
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
        } catch (CharacterCodingException _) {
            throw new InvalidOutboxEnvelopeException(failureCode);
        }
    }
}