package sattya.piseth.crudrestapis.outbox.kafka;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.errors.InvalidTopicException;
import org.apache.kafka.common.errors.NotEnoughReplicasException;
import org.apache.kafka.common.errors.RecordTooLargeException;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import sattya.piseth.crudrestapis.outbox.KafkaRecordSize;
import sattya.piseth.crudrestapis.outbox.publication.OutboxPublisher;
import sattya.piseth.crudrestapis.outbox.publication.Publication;
import sattya.piseth.crudrestapis.outbox.publication.PublicationOutcome;
import tools.jackson.databind.ObjectMapper;

public final class KafkaOutboxPublisher implements OutboxPublisher {
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;
    private final KafkaOutboxSettings settings;

    KafkaOutboxPublisher(KafkaTemplate<String, String> kafkaTemplate, ObjectMapper objectMapper,
                         KafkaOutboxSettings settings) {
        this.kafkaTemplate = kafkaTemplate;
        this.objectMapper = objectMapper;
        this.settings = settings;
    }

    @Override
    public PublicationOutcome publish(Publication event, Duration timeout) throws InterruptedException {
        var topic = settings.topicFor(event.eventType(), event.schemaVersion());
        if (topic == null) return PublicationOutcome.PERMANENT;

        final String value;
        try {
            var envelope = new LinkedHashMap<String, Object>();
            envelope.put("eventId", event.eventId());
            envelope.put("tenantId", event.tenantId());
            envelope.put("aggregateId", event.aggregateId());
            envelope.put("eventType", event.eventType());
            envelope.put("schemaVersion", event.schemaVersion());
            envelope.put("payload", event.payload());
            value = objectMapper.writeValueAsString(envelope);
        } catch (RuntimeException _) {
            return PublicationOutcome.PERMANENT;
        }
        var key = event.aggregateId().toString();
        if (!KafkaRecordSize.withinLimit(key.getBytes(StandardCharsets.UTF_8),
                value.getBytes(StandardCharsets.UTF_8), settings.maxRecordBytes()))
            return PublicationOutcome.PERMANENT;

        var deadline = System.nanoTime() + timeout.toNanos();
        var sourceRecord = new ProducerRecord<>(topic, key, value);
        final java.util.concurrent.CompletableFuture<SendResult<String, String>> result;
        try {
            result = kafkaTemplate.send(sourceRecord);
        } catch (RuntimeException failure) {
            return classify(failure);
        }

        var remaining = deadline - System.nanoTime();
        if (remaining <= 0) {
            result.cancel(true);
            return PublicationOutcome.UNKNOWN;
        }
        try {
            var accepted = result.get(remaining, TimeUnit.NANOSECONDS);
            return accepted != null && accepted.getRecordMetadata().hasOffset()
                    ? PublicationOutcome.ACKNOWLEDGED : PublicationOutcome.UNKNOWN;
        } catch (TimeoutException | CancellationException _) {
            result.cancel(true);
            return PublicationOutcome.UNKNOWN;
        } catch (RuntimeException _) {
            result.cancel(true);
            return PublicationOutcome.UNKNOWN;
        } catch (ExecutionException failure) {
            return classify(failure.getCause());
        } catch (InterruptedException interrupted) {
            result.cancel(true);
            throw interrupted;
        }
    }

    private static PublicationOutcome classify(Throwable failure) {
        var current = failure;
        for (int depth = 0; depth < 8 && current.getCause() != null && current.getCause() != current; depth++)
            current = current.getCause();
        if (current instanceof SerializationException || current instanceof RecordTooLargeException
                || current instanceof InvalidTopicException)
            return PublicationOutcome.PERMANENT;
        if (current instanceof UnknownTopicOrPartitionException || current instanceof NotEnoughReplicasException)
            return PublicationOutcome.RETRYABLE;
        return PublicationOutcome.UNKNOWN;
    }
}
