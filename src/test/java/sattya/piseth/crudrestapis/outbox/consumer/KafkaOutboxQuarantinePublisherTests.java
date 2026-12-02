package sattya.piseth.crudrestapis.outbox.consumer;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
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
    void unavailableIdentityDigestPreventsPublication() {
        var template = mockTemplate();
        var publisher = publisher(template, 1, 524_288);
        var source = sourceRecord();
        try (var digests = org.mockito.Mockito.mockStatic(java.security.MessageDigest.class)) {
            digests.when(() -> java.security.MessageDigest.getInstance("SHA-256"))
                    .thenThrow(new java.security.NoSuchAlgorithmException("unavailable"));
            assertThatThrownBy(() -> publisher.publish(source, FAILURE_CODE))
                    .isInstanceOf(IllegalStateException.class).hasMessage("SHA-256 is unavailable");
            org.mockito.Mockito.verifyNoInteractions(template);
        }
    }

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

        var publisherUnderTest = publisher(template, 2, 524_288);
        var source = sourceRecord();
        assertThatThrownBy(() -> publisherUnderTest.publish(source, FAILURE_CODE))
                .isInstanceOf(QuarantinePublicationException.class);

        assertThat(sentRecords).hasSize(2);
        assertThat(sentRecords.get(0).key()).isEqualTo(sentRecords.get(1).key());
        verify(template, times(2)).send(org.mockito.ArgumentMatchers.<ProducerRecord<String, byte[]>>any());
    }

    @Test
    void successfulRetryPreservesRecordAndStopsFurtherAttempts() {
        var template = mockTemplate();
        var sentRecords = new ArrayList<ProducerRecord<String, byte[]>>();
        var failed = new CompletableFuture<SendResult<String, byte[]>>();
        failed.completeExceptionally(new IllegalStateException("acknowledgment unavailable"));
        when(template.send(org.mockito.ArgumentMatchers.<ProducerRecord<String, byte[]>>any())).thenAnswer(invocation -> {
            sentRecords.add(invocation.getArgument(0));
            return sentRecords.size() == 1 ? failed : completedSend();
        });

        publisher(template, 3, 524_288).publish(sourceRecord(), FAILURE_CODE);

        assertThat(sentRecords).hasSize(2);
        assertThat(sentRecords.get(1).key()).isEqualTo(sentRecords.get(0).key());
        assertThat(sentRecords.get(1).value()).containsExactly(sentRecords.get(0).value());
        assertThat(failed.isCompletedExceptionally()).isTrue();
    }

    @Test
    void oversizedQuarantineRecordDoesNotAttemptPublication() {
        var template = mockTemplate();

        var publisherUnderTest = publisher(template, 1, 1);
        var source = sourceRecord();
        assertThatThrownBy(() -> publisherUnderTest.publish(source, FAILURE_CODE))
                .isInstanceOf(QuarantinePublicationException.class);
        org.mockito.Mockito.verifyNoInteractions(template);
    }

    @Test
    void rejectsUnsupportedFailureCodesBeforePublishing() {
        var template = mockTemplate();

        var publisherUnderTest = publisher(template, 1, 524_288);
        var source = sourceRecord();
        assertThatThrownBy(() -> publisherUnderTest.publish(source, "UNKNOWN_FAILURE"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Invalid quarantine failure code");
        org.mockito.Mockito.verifyNoInteractions(template);
    }

    @Test
    void nullableSourceKeyAndValueAreRepresentedAsNullInQuarantine() throws Exception {
        var template = mockTemplate();
        var sent = new java.util.concurrent.atomic.AtomicReference<ProducerRecord<String, byte[]>>();
        when(template.send(org.mockito.ArgumentMatchers.<ProducerRecord<String, byte[]>>any())).thenAnswer(invocation -> {
            sent.set(invocation.getArgument(0));
            return completedSend();
        });
        var source = new ConsumerRecord<byte[], byte[]>(TOPIC, 0, 9L, null, null);

        publisher(template, 1, 524_288).publish(source, FAILURE_CODE);

        var envelope = new ObjectMapper().readTree(new String(sent.get().value(), StandardCharsets.UTF_8));
        assertThat(envelope.get("sourceKeyBase64").isNull()).isTrue();
        assertThat(envelope.get("sourceValueBase64").isNull()).isTrue();
    }

    @Test
    void serializationFailureDoesNotPublishToQuarantine() throws Exception {
        var template = mockTemplate();
        var objectMapper = mock(ObjectMapper.class);
        when(objectMapper.writeValueAsString(org.mockito.ArgumentMatchers.any()))
                .thenThrow(new IllegalArgumentException("serialization failed"));

        var publisherUnderTest = publisher(template, 1, 524_288, objectMapper);
        var source = sourceRecord();
        assertThatThrownBy(() -> publisherUnderTest.publish(source, FAILURE_CODE)).isInstanceOf(QuarantinePublicationException.class);
        org.mockito.Mockito.verifyNoInteractions(template);
    }

    @Test
    void sendTimeoutRetriesOnlyWithinTheConfiguredAttemptLimit() {
        var template = mockTemplate();
        var sentRecords = new ArrayList<ProducerRecord<String, byte[]>>();
        when(template.send(org.mockito.ArgumentMatchers.<ProducerRecord<String, byte[]>>any())).thenAnswer(invocation -> {
            sentRecords.add(invocation.getArgument(0));
            return new CompletableFuture<SendResult<String, byte[]>>();
        });

        var publisherUnderTest = publisher(template, 2, 524_288, new ObjectMapper(), "10ms");
        var source = sourceRecord();
        assertThatThrownBy(() -> publisherUnderTest.publish(source, FAILURE_CODE)).isInstanceOf(QuarantinePublicationException.class);

        assertThat(sentRecords).hasSize(2);
        assertThat(sentRecords.get(0).key()).isEqualTo(sentRecords.get(1).key());
    }

    @Test
    void rejectsSendThatBlocksPastTheDeadlineBeforeWaitingForItsFuture() {
        var template = mockTemplate();
        when(template.send(org.mockito.ArgumentMatchers.<ProducerRecord<String, byte[]>>any())).thenAnswer(invocation -> {
            assertThat(new CountDownLatch(1).await(100, TimeUnit.MILLISECONDS)).isFalse();
            return completedSend();
        });

        var publisherUnderTest = publisher(template, 1, 524_288, new ObjectMapper(), "10ms");
        var source = sourceRecord();
        assertThatThrownBy(() -> publisherUnderTest.publish(source, FAILURE_CODE)).isInstanceOf(QuarantinePublicationException.class);

        verify(template).send(org.mockito.ArgumentMatchers.<ProducerRecord<String, byte[]>>any());
    }

    @Test
    void missingSendResultIsNeverTreatedAsQuarantineAcceptance() {
        var emptyResultTemplate = mockTemplate();
        var emptyResult = new CompletableFuture<SendResult<String, byte[]>>();
        emptyResult.complete(null);
        when(emptyResultTemplate.send(org.mockito.ArgumentMatchers.<ProducerRecord<String, byte[]>>any()))
                .thenReturn(emptyResult);
        var publisherUnderTest = publisher(emptyResultTemplate, 1, 524_288);
        var source = sourceRecord();
        assertThatThrownBy(() -> publisherUnderTest.publish(source, FAILURE_CODE)).isInstanceOf(QuarantinePublicationException.class);

        var nullFutureTemplate = mockTemplate();
        when(nullFutureTemplate.send(org.mockito.ArgumentMatchers.<ProducerRecord<String, byte[]>>any()))
                .thenReturn(null);
        var publisherUnderTest2 = publisher(nullFutureTemplate, 1, 524_288);
        var source2 = sourceRecord();
        assertThatThrownBy(() -> publisherUnderTest2.publish(source2, FAILURE_CODE)).isInstanceOf(QuarantinePublicationException.class);
    }

    @Test
    void missingBrokerOffsetExhaustsRetriesWithoutAcceptance() {
        var template = mockTemplate();
        var metrics = mock(OutboxConsumerMetrics.class);
        when(template.send(org.mockito.ArgumentMatchers.<ProducerRecord<String, byte[]>>any()))
                .thenReturn(completedSend(-1));

        var publisherUnderTest = publisher(template, 2, 524_288, new ObjectMapper(), "5s", metrics);
        var source = sourceRecord();
        assertThatThrownBy(() -> publisherUnderTest.publish(source, FAILURE_CODE)).isInstanceOf(QuarantinePublicationException.class);

        verify(template, times(2)).send(org.mockito.ArgumentMatchers.<ProducerRecord<String, byte[]>>any());
        verify(metrics, times(2)).quarantineAttempt();
        verify(metrics).quarantineFailed();
        org.mockito.Mockito.verifyNoMoreInteractions(metrics);
    }

    @Test
    void missingBrokerOffsetCanRetryToAnAcknowledgedOffsetZero() {
        var template = mockTemplate();
        var metrics = mock(OutboxConsumerMetrics.class);
        when(template.send(org.mockito.ArgumentMatchers.<ProducerRecord<String, byte[]>>any()))
                .thenReturn(completedSend(-1)).thenReturn(completedSend(0));

        publisher(template, 3, 524_288, new ObjectMapper(), "5s", metrics)
                .publish(sourceRecord(), FAILURE_CODE);

        verify(template, times(2)).send(org.mockito.ArgumentMatchers.<ProducerRecord<String, byte[]>>any());
        verify(metrics, times(2)).quarantineAttempt();
        verify(metrics).quarantineAccepted();
        org.mockito.Mockito.verifyNoMoreInteractions(metrics);
    }

    @Test
    void interruptedSendAndRetryWaitRestoreTheInterruptFlag() {
        var interruptedSend = new CompletableFuture<SendResult<String, byte[]>>() {
            @Override
            public SendResult<String, byte[]> get(long timeout, TimeUnit unit) throws InterruptedException {
                throw new InterruptedException("test interruption");
            }
        };
        var sendTemplate = mockTemplate();
        when(sendTemplate.send(org.mockito.ArgumentMatchers.<ProducerRecord<String, byte[]>>any()))
                .thenReturn(interruptedSend);
        try {
            var publisherUnderTest = publisher(sendTemplate, 1, 524_288);
            var source = sourceRecord();
            assertThatThrownBy(() -> publisherUnderTest.publish(source, FAILURE_CODE)).isInstanceOf(QuarantinePublicationException.class);
            assertThat(Thread.currentThread().isInterrupted()).isTrue();
            assertThat(interruptedSend.isCancelled()).isTrue();
        } finally {
            Thread.interrupted();
        }

        var interruptedWait = new CompletableFuture<SendResult<String, byte[]>>() {
            @Override
            public SendResult<String, byte[]> get(long timeout, TimeUnit unit)
                    throws InterruptedException, ExecutionException, TimeoutException {
                Thread.currentThread().interrupt();
                throw new ExecutionException(new IllegalStateException("send failed"));
            }
        };
        var waitTemplate = mockTemplate();
        when(waitTemplate.send(org.mockito.ArgumentMatchers.<ProducerRecord<String, byte[]>>any()))
                .thenReturn(interruptedWait);
        try {
            var publisherUnderTest2 = publisher(waitTemplate, 2, 524_288);
            var source2 = sourceRecord();
            assertThatThrownBy(() -> publisherUnderTest2.publish(source2, FAILURE_CODE)).isInstanceOf(QuarantinePublicationException.class);
            assertThat(Thread.currentThread().isInterrupted()).isTrue();
        } finally {
            Thread.interrupted();
        }
    }

    private static KafkaOutboxQuarantinePublisher publisher(KafkaTemplate<String, byte[]> template,
                                                             int attempts, int maxRecordBytes) {
        return publisher(template, attempts, maxRecordBytes, new ObjectMapper());
    }

    private static KafkaOutboxQuarantinePublisher publisher(KafkaTemplate<String, byte[]> template,
                                                             int attempts, int maxRecordBytes,
                                                             ObjectMapper objectMapper) {
        return publisher(template, attempts, maxRecordBytes, objectMapper, "5s");
    }

    private static KafkaOutboxQuarantinePublisher publisher(KafkaTemplate<String, byte[]> template,
                                                             int attempts, int maxRecordBytes,
                                                             ObjectMapper objectMapper, String sendTimeout) {
        return publisher(template, attempts, maxRecordBytes, objectMapper, sendTimeout,
                new OutboxConsumerMetrics(new SimpleMeterRegistry()));
    }

    private static KafkaOutboxQuarantinePublisher publisher(KafkaTemplate<String, byte[]> template,
                                                             int attempts, int maxRecordBytes,
                                                             ObjectMapper objectMapper, String sendTimeout,
                                                             OutboxConsumerMetrics metrics) {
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
                .withProperty("app.outbox.consumer.quarantine.request-timeout", sendTimeout.equals("5s") ? "2s" : "1ms")
                .withProperty("app.outbox.consumer.quarantine.delivery-timeout", sendTimeout.equals("5s") ? "4s" : "6ms")
                .withProperty("app.outbox.consumer.quarantine.max-block", sendTimeout.equals("5s") ? "1s" : "1ms")
                .withProperty("app.outbox.consumer.quarantine.send-timeout", sendTimeout)
                .withProperty("app.outbox.consumer.quarantine.max-record-bytes", Integer.toString(maxRecordBytes));
        return new KafkaOutboxQuarantinePublisher(template, objectMapper,
                KafkaReceiptConsumerSettings.from(environment), KafkaQuarantineSettings.from(environment),
                metrics);
    }

    private static ConsumerRecord<byte[], byte[]> sourceRecord() {
        return new ConsumerRecord<>(TOPIC, 2, 41L, "record-key".getBytes(StandardCharsets.UTF_8),
                new byte[]{(byte) 0x7B, (byte) 0xFF, (byte) 0x00});
    }

    @SuppressWarnings("unchecked")
    private static KafkaTemplate<String, byte[]> mockTemplate() {
        return (KafkaTemplate<String, byte[]>) mock(KafkaTemplate.class);
    }

    private static CompletableFuture<SendResult<String, byte[]>> completedSend() {
        return completedSend(0);
    }

    private static CompletableFuture<SendResult<String, byte[]>> completedSend(long offset) {
        var sourceRecord = new ProducerRecord<String, byte[]>("notification-events-quarantine", "key", new byte[0]);
        var metadata = new RecordMetadata(new TopicPartition(sourceRecord.topic(), 0), offset, 0, 0L, 3, 0);
        return CompletableFuture.completedFuture(new SendResult<>(sourceRecord, metadata));
    }
}
