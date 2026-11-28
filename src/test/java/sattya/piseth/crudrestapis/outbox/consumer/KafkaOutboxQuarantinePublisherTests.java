package sattya.piseth.crudrestapis.outbox.consumer;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.concurrent.CompletableFuture;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.mock.env.MockEnvironment;
import tools.jackson.databind.ObjectMapper;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class KafkaOutboxQuarantinePublisherTests {
    private static final String TOPIC = "notification-events-v1";
    private static final String FAILURE_CODE = "INVALID_ENVELOPE";

    @Test
    void confirmedQuarantinePreservesRawBytesAndStableSourceIdentity() throws Exception {
        var template = mockTemplate();
        var sentRecords = new ArrayList<ProducerRecord<String, byte[]>>();
        when(template.send(org.mockito.ArgumentMatchers.<ProducerRecord<String, byte[]>>any())).thenAnswer(invocation -> {
            sentRecords.add(invocation.getArgument(0));
            return completedSend();
        });
        var publisher = publisher(template, 3, 524_288);
        var source = sourceRecord();

        publisher.publish(source, FAILURE_CODE);
        publisher.publish(source, FAILURE_CODE);

        assertThat(sentRecords).hasSize(2);
        assertThat(sentRecords.get(0).topic()).isEqualTo("notification-events-quarantine");
        assertThat(sentRecords.get(0).key()).hasSize(64).isEqualTo(sentRecords.get(1).key());
        var envelope = new ObjectMapper().readTree(new String(sentRecords.get(0).value(), StandardCharsets.UTF_8));
        assertThat(envelope.get("consumerGroup").asString()).isEqualTo("notification-created-receipt-v1");
        assertThat(envelope.get("sourceTopic").asString()).isEqualTo(TOPIC);
        assertThat(envelope.get("sourcePartition").intValue()).isEqualTo(2);
        assertThat(envelope.get("sourceOffset").longValue()).isEqualTo(41L);
        assertThat(envelope.get("failureCode").asString()).isEqualTo(FAILURE_CODE);
        assertThat(Base64.getDecoder().decode(envelope.get("sourceKeyBase64").asString()))
                .containsExactly(source.key());
        assertThat(Base64.getDecoder().decode(envelope.get("sourceValueBase64").asString()))
                .containsExactly(source.value());
    }

    @Test
    void failedQuarantineSendRetriesOnlyToTheConfiguredBoundWithTheSameKey() {
        var template = mockTemplate();
        var sentRecords = new ArrayList<ProducerRecord<String, byte[]>>();
        when(template.send(org.mockito.ArgumentMatchers.<ProducerRecord<String, byte[]>>any())).thenAnswer(invocation -> {
            sentRecords.add(invocation.getArgument(0));
            var failure = new CompletableFuture<SendResult<String, byte[]>>();
            failure.completeExceptionally(new IllegalStateException("acknowledgment unavailable"));
            return failure;
        });

        assertThatThrownBy(() -> publisher(template, 2, 524_288).publish(sourceRecord(), FAILURE_CODE))
                .isInstanceOf(QuarantinePublicationException.class);

        assertThat(sentRecords).hasSize(2);
        assertThat(sentRecords.get(0).key()).isEqualTo(sentRecords.get(1).key());
        verify(template, times(2)).send(org.mockito.ArgumentMatchers.<ProducerRecord<String, byte[]>>any());
    }

    @Test
    void oversizedQuarantineRecordDoesNotAttemptPublication() {
        var template = mockTemplate();

        assertThatThrownBy(() -> publisher(template, 1, 1).publish(sourceRecord(), FAILURE_CODE))
                .isInstanceOf(QuarantinePublicationException.class);
        org.mockito.Mockito.verifyNoInteractions(template);
    }

    private static KafkaOutboxQuarantinePublisher publisher(KafkaTemplate<String, byte[]> template,
                                                             int attempts, int maxRecordBytes) {
        var environment = new MockEnvironment()
                .withProperty("app.outbox.consumer.kafka.bootstrap-servers", "localhost:9092")
                .withProperty("app.outbox.consumer.kafka.security.protocol", "PLAINTEXT")
                .withProperty("app.outbox.consumer.group-id", "notification-created-receipt-v1")
                .withProperty("app.outbox.consumer.source-topic", TOPIC)
                .withProperty("app.outbox.consumer.quarantine.kafka.bootstrap-servers", "localhost:9092")
                .withProperty("app.outbox.consumer.quarantine.kafka.security.protocol", "PLAINTEXT")
                .withProperty("app.outbox.consumer.quarantine.topic", "notification-events-quarantine")
                .withProperty("app.outbox.consumer.quarantine.retry-attempts", Integer.toString(attempts))
                .withProperty("app.outbox.consumer.quarantine.retry-initial-backoff", "1ms")
                .withProperty("app.outbox.consumer.quarantine.retry-max-backoff", "1ms")
                .withProperty("app.outbox.consumer.quarantine.max-record-bytes", Integer.toString(maxRecordBytes));
        return new KafkaOutboxQuarantinePublisher(template, new ObjectMapper(),
                KafkaReceiptConsumerSettings.from(environment), KafkaQuarantineSettings.from(environment),
                new OutboxConsumerMetrics(new SimpleMeterRegistry()));
    }

    private static ConsumerRecord<byte[], byte[]> sourceRecord() {
        return new ConsumerRecord<>(TOPIC, 2, 41L, "record-key".getBytes(StandardCharsets.UTF_8),
                new byte[]{(byte) 0x7B, (byte) 0xFF, (byte) 0x00});
    }

    @SuppressWarnings("unchecked")
    private static KafkaTemplate<String, byte[]> mockTemplate() {
        return (KafkaTemplate<String, byte[]>) mock(KafkaTemplate.class);
    }

    @SuppressWarnings("unchecked")
    private static CompletableFuture<SendResult<String, byte[]>> completedSend() {
        var future = new CompletableFuture<SendResult<String, byte[]>>();
        var result = (SendResult<String, byte[]>) mock(SendResult.class);
        when(result.getRecordMetadata()).thenReturn(mock(RecordMetadata.class));
        future.complete(result);
        return future;
    }
}