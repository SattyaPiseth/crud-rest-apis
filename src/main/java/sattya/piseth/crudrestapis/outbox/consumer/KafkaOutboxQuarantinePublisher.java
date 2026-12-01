package sattya.piseth.crudrestapis.outbox.consumer;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Base64;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.locks.LockSupport;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import sattya.piseth.crudrestapis.outbox.KafkaRecordSize;
import tools.jackson.databind.ObjectMapper;

public final class KafkaOutboxQuarantinePublisher {
    private final KafkaTemplate<String, byte[]> kafkaTemplate;
    private final ObjectMapper objectMapper;
    private final KafkaReceiptConsumerSettings consumerSettings;
    private final KafkaQuarantineSettings quarantineSettings;
    private final OutboxConsumerMetrics metrics;

    KafkaOutboxQuarantinePublisher(KafkaTemplate<String, byte[]> kafkaTemplate, ObjectMapper objectMapper,
                                   KafkaReceiptConsumerSettings consumerSettings,
                                   KafkaQuarantineSettings quarantineSettings,
                                   OutboxConsumerMetrics metrics) {
        this.kafkaTemplate = kafkaTemplate;
        this.objectMapper = objectMapper;
        this.consumerSettings = consumerSettings;
        this.quarantineSettings = quarantineSettings;
        this.metrics = metrics;
    }

    public void publish(ConsumerRecord<byte[], byte[]> source, String failureCode) {
        if (!quarantineSettings.acceptsFailureCode(failureCode)) throw new IllegalArgumentException("Invalid quarantine failure code");
        var value = serializeEnvelope(source, failureCode);
        var key = identity(source);
        if (!KafkaRecordSize.withinLimit(key.getBytes(StandardCharsets.UTF_8), value,
                quarantineSettings.maxRecordBytes())) throw new QuarantinePublicationException();
        long backoffMs = quarantineSettings.initialBackoff().toMillis();
        for (int attempt = 1; attempt <= quarantineSettings.maxAttempts(); attempt++) {
            metrics.quarantineAttempt();
            if (sendAttempt(key, value)) return;
            if (attempt < quarantineSettings.maxAttempts()) {
                await(backoffMs);
                backoffMs = backoffMs >= quarantineSettings.maxBackoff().toMillis() / 2
                        ? quarantineSettings.maxBackoff().toMillis() : backoffMs * 2;
            }
        }
        metrics.quarantineFailed();
        throw new QuarantinePublicationException();
    }

    private byte[] serializeEnvelope(ConsumerRecord<byte[], byte[]> source, String failureCode) {
        try {
            var envelope = new LinkedHashMap<String, Object>();
            envelope.put("consumerGroup", consumerSettings.groupId());
            envelope.put("sourceTopic", source.topic());
            envelope.put("sourcePartition", source.partition());
            envelope.put("sourceOffset", source.offset());
            envelope.put("failureCode", failureCode);
            envelope.put("sourceKeyBase64", source.key() == null ? null : Base64.getEncoder().encodeToString(source.key()));
            envelope.put("sourceValueBase64", source.value() == null ? null : Base64.getEncoder().encodeToString(source.value()));
            return objectMapper.writeValueAsString(envelope).getBytes(StandardCharsets.UTF_8);
        } catch (RuntimeException _) {
            throw new QuarantinePublicationException();
        }
    }

    private boolean sendAttempt(String key, byte[] value) {
        var deadline = System.nanoTime() + quarantineSettings.sendTimeout().toNanos();
        java.util.concurrent.CompletableFuture<SendResult<String, byte[]>> sent = null;
        try {
            sent = kafkaTemplate.send(new ProducerRecord<>(quarantineSettings.topic(), key, value));
            var remaining = deadline - System.nanoTime();
            if (remaining <= 0) throw new TimeoutException();
            var result = sent.get(remaining, TimeUnit.NANOSECONDS);
            if (result != null && result.getRecordMetadata().hasOffset()) {
                metrics.quarantineAccepted();
                return true;
            }
        } catch (InterruptedException interrupted) {
            sent.cancel(true);
            Thread.currentThread().interrupt();
            throw new QuarantinePublicationException();
        } catch (ExecutionException | TimeoutException | RuntimeException failure) {
            if (sent != null) sent.cancel(true);
        }
        return false;
    }

    private String identity(ConsumerRecord<byte[], byte[]> source) {
        var stable = consumerSettings.groupId() + "\0" + source.topic() + "\0"
                + source.partition() + "\0" + source.offset();
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
                    .digest(stable.getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException("SHA-256 is unavailable", impossible);
        }
    }

    private static void await(long millis) {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(millis);
        while (true) {
            if (Thread.interrupted()) {
                Thread.currentThread().interrupt();
                throw new QuarantinePublicationException();
            }
            long remaining = deadline - System.nanoTime();
            if (remaining <= 0) return;
            LockSupport.parkNanos(remaining);
        }
    }
}
