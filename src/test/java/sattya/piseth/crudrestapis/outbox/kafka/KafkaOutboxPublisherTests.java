package sattya.piseth.crudrestapis.outbox.kafka;

import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.InvalidTopicException;
import org.apache.kafka.common.errors.NotEnoughReplicasException;
import org.apache.kafka.common.errors.RecordTooLargeException;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.mock.env.MockEnvironment;
import sattya.piseth.crudrestapis.outbox.publication.Publication;
import sattya.piseth.crudrestapis.outbox.publication.PublicationOutcome;
import tools.jackson.databind.ObjectMapper;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class KafkaOutboxPublisherTests {
    private static final UUID EVENT_ID = UUID.fromString("b7000000-0000-4000-8000-000000000001");
    private static final UUID TENANT_ID = UUID.fromString("b7000000-0000-4000-8000-000000000002");
    private static final UUID AGGREGATE_ID = UUID.fromString("b7000000-0000-4000-8000-000000000003");

    @Test
    void confirmedBrokerResultPublishesStableEnvelopeUsingAggregateKey() throws Exception {
        var future = new CompletableFuture<SendResult<String, String>>();
        var template = mockTemplate();
        var publisher = publisher(template, 262_144);
        var sent = new java.util.concurrent.atomic.AtomicReference<ProducerRecord<String, String>>();
        when(template.send(org.mockito.ArgumentMatchers.<ProducerRecord<String, String>>any())).thenAnswer(invocation -> {
            sent.set(invocation.getArgument(0));
            return future;
        });
        var result = mockSendResult();
        future.complete(result);

        assertThat(publisher.publish(event(), Duration.ofSeconds(2))).isEqualTo(PublicationOutcome.ACKNOWLEDGED);
        assertThat(sent.get().topic()).isEqualTo("notification-events-v1");
        assertThat(sent.get().key()).isEqualTo(AGGREGATE_ID.toString());
        var envelope = new ObjectMapper().readTree(sent.get().value());
        assertThat(envelope.properties().stream().map(java.util.Map.Entry::getKey).toList())
                .containsExactly("eventId", "tenantId", "aggregateId", "eventType", "schemaVersion", "payload");
        assertThat(envelope.get("eventId").asString()).isEqualTo(EVENT_ID.toString());
        assertThat(envelope.get("payload").asString()).isEqualTo("{\"notificationId\":\"b7000000-0000-4000-8000-000000000003\",\"recipientCount\":1,\"occurredAt\":\"2026-11-27T00:00:00Z\"}");
    }

    @Test
    void timeoutIsUnknownAndCancelsTheOutstandingSend() throws Exception {
        var future = new CompletableFuture<SendResult<String, String>>();
        var template = mockTemplate();
        when(template.send(org.mockito.ArgumentMatchers.<ProducerRecord<String, String>>any())).thenReturn(future);

        assertThat(publisher(template, 262_144).publish(event(), Duration.ofMillis(1)))
                .isEqualTo(PublicationOutcome.UNKNOWN);
        assertThat(future.isCancelled()).isTrue();
    }

    @Test
    void lateCompletionCannotChangeTheReturnedUnknownOutcome() throws Exception {
        var future = new CompletableFuture<SendResult<String, String>>() {
            @Override
            public boolean cancel(boolean mayInterruptIfRunning) {
                return false;
            }
        };
        var template = mockTemplate();
        when(template.send(org.mockito.ArgumentMatchers.<ProducerRecord<String, String>>any())).thenReturn(future);
        var publisher = publisher(template, 262_144);

        var outcome = publisher.publish(event(), Duration.ofMillis(1));
        future.complete(mockSendResult());

        assertThat(outcome).isEqualTo(PublicationOutcome.UNKNOWN);
        assertThat(future).isCompletedWithValueMatching(result -> result.getRecordMetadata().hasOffset());
    }

    @Test
    void zeroDeadlineCancelsTheSendBeforeWaitingForAcknowledgment() throws Exception {
        var future = new CompletableFuture<SendResult<String, String>>();
        var template = mockTemplate();
        when(template.send(org.mockito.ArgumentMatchers.<ProducerRecord<String, String>>any())).thenReturn(future);

        assertThat(publisher(template, 262_144).publish(event(), Duration.ZERO))
                .isEqualTo(PublicationOutcome.UNKNOWN);
        assertThat(future.isCancelled()).isTrue();
    }

    @Test
    void classifiesOnlyKnownNonAcceptanceFailures() throws Exception {
        var retry = new CompletableFuture<SendResult<String, String>>();
        var retryTemplate = mockTemplate();
        when(retryTemplate.send(org.mockito.ArgumentMatchers.<ProducerRecord<String, String>>any())).thenReturn(retry);
        retry.completeExceptionally(new NotEnoughReplicasException("known pre-append rejection"));
        assertThat(publisher(retryTemplate, 262_144).publish(event(), Duration.ofSeconds(1)))
                .isEqualTo(PublicationOutcome.RETRYABLE);

        var permanent = new CompletableFuture<SendResult<String, String>>();
        var permanentTemplate = mockTemplate();
        when(permanentTemplate.send(org.mockito.ArgumentMatchers.<ProducerRecord<String, String>>any())).thenReturn(permanent);
        permanent.completeExceptionally(new RecordTooLargeException("record rejected"));
        assertThat(publisher(permanentTemplate, 262_144).publish(event(), Duration.ofSeconds(1)))
                .isEqualTo(PublicationOutcome.PERMANENT);

        var uncertain = new CompletableFuture<SendResult<String, String>>();
        var uncertainTemplate = mockTemplate();
        when(uncertainTemplate.send(org.mockito.ArgumentMatchers.<ProducerRecord<String, String>>any())).thenReturn(uncertain);
        uncertain.completeExceptionally(new IllegalStateException("response lost"));
        assertThat(publisher(uncertainTemplate, 262_144).publish(event(), Duration.ofSeconds(1)))
                .isEqualTo(PublicationOutcome.UNKNOWN);
    }

    @Test
    void classifiesSynchronousSendFailuresAndNestedAsynchronousCauses() throws Exception {
        assertThat(publishAfterSynchronousFailure(new SerializationException("invalid serialization")))
                .isEqualTo(PublicationOutcome.PERMANENT);
        assertThat(publishAfterSynchronousFailure(new InvalidTopicException("invalid topic")))
                .isEqualTo(PublicationOutcome.PERMANENT);
        assertThat(publishAfterSynchronousFailure(new UnknownTopicOrPartitionException("topic unavailable")))
                .isEqualTo(PublicationOutcome.RETRYABLE);

        var future = new CompletableFuture<SendResult<String, String>>();
        var template = mockTemplate();
        when(template.send(org.mockito.ArgumentMatchers.<ProducerRecord<String, String>>any())).thenReturn(future);
        future.completeExceptionally(new IllegalStateException("wrapper",
                new IllegalStateException("transport", new InvalidTopicException("invalid topic"))));
        assertThat(publisher(template, 262_144).publish(event(), Duration.ofSeconds(1)))
                .isEqualTo(PublicationOutcome.PERMANENT);

        Throwable selfCause = new IllegalStateException("self-cause") {
            @Override
            public synchronized Throwable getCause() {
                return this;
            }
        };
        assertThat(publishAfterFutureFailure(selfCause)).isEqualTo(PublicationOutcome.UNKNOWN);

        Throwable deepCause = new IllegalStateException("leaf");
        for (int depth = 0; depth < 9; depth++) deepCause = new IllegalStateException("wrapper", deepCause);
        assertThat(publishAfterFutureFailure(deepCause)).isEqualTo(PublicationOutcome.UNKNOWN);
    }

    @Test
    void missingBrokerOffsetIsUnknownEvenWhenSendCompletesNormally() throws Exception {
        var template = mockTemplate();
        var producerRecord = new ProducerRecord<>("notification-events-v1", "key", "value");
        var metadata = new RecordMetadata(new TopicPartition(producerRecord.topic(), 0), -1, 0, 0L, 0, 0);
        when(template.send(org.mockito.ArgumentMatchers.<ProducerRecord<String, String>>any()))
                .thenReturn(CompletableFuture.completedFuture(new SendResult<>(producerRecord, metadata)));

        assertThat(publisher(template, 262_144).publish(event(), Duration.ofSeconds(1)))
                .isEqualTo(PublicationOutcome.UNKNOWN);
    }

    @Test
    void returnsUnknownForMissingBrokerMetadataAndCancelsInterruptedWait() throws Exception {
        var emptyResult = new CompletableFuture<SendResult<String, String>>();
        emptyResult.complete(null);
        var emptyTemplate = mockTemplate();
        when(emptyTemplate.send(org.mockito.ArgumentMatchers.<ProducerRecord<String, String>>any()))
                .thenReturn(emptyResult);
        assertThat(publisher(emptyTemplate, 262_144).publish(event(), Duration.ofSeconds(1)))
                .isEqualTo(PublicationOutcome.UNKNOWN);

        var metadataMissing = new CompletableFuture<SendResult<String, String>>();
        var sendResult = mockSendResult();
        when(sendResult.getRecordMetadata()).thenReturn(null);
        metadataMissing.complete(sendResult);
        var metadataTemplate = mockTemplate();
        when(metadataTemplate.send(org.mockito.ArgumentMatchers.<ProducerRecord<String, String>>any()))
                .thenReturn(metadataMissing);
        assertThat(publisher(metadataTemplate, 262_144).publish(event(), Duration.ofSeconds(1)))
                .isEqualTo(PublicationOutcome.UNKNOWN);

        var interrupted = new CompletableFuture<SendResult<String, String>>() {
            @Override
            public SendResult<String, String> get(long timeout, TimeUnit unit) throws InterruptedException {
                throw new InterruptedException("test interruption");
            }
        };
        var interruptedTemplate = mockTemplate();
        when(interruptedTemplate.send(org.mockito.ArgumentMatchers.<ProducerRecord<String, String>>any()))
                .thenReturn(interrupted);
        org.assertj.core.api.Assertions.assertThatThrownBy(() ->
                        publisher(interruptedTemplate, 262_144).publish(event(), Duration.ofSeconds(1)))
                .isInstanceOf(InterruptedException.class);
        assertThat(interrupted.isCancelled()).isTrue();
    }

    @Test
    void serializationFailureIsPermanentAndDoesNotSend() throws Exception {
        var template = mockTemplate();
        var objectMapper = mock(ObjectMapper.class);
        when(objectMapper.writeValueAsString(org.mockito.ArgumentMatchers.any()))
                .thenThrow(new IllegalArgumentException("serialization failed"));
        var publisher = new KafkaOutboxPublisher(template, objectMapper,
                KafkaOutboxSettings.from(environment(262_144)));

        assertThat(publisher.publish(event(), Duration.ofSeconds(1))).isEqualTo(PublicationOutcome.PERMANENT);
        org.mockito.Mockito.verifyNoInteractions(template);
    }

    @Test
    void unmappedAndOversizedEventsArePermanentWithoutSending() throws Exception {
        var template = mockTemplate();
        var publisher = publisher(template, 32);
        assertThat(publisher.publish(event(), Duration.ofSeconds(1))).isEqualTo(PublicationOutcome.PERMANENT);
        assertThat(publisher.publish(new Publication(EVENT_ID, TENANT_ID, AGGREGATE_ID,
                "unmapped.event", 1, "{}"), Duration.ofSeconds(1))).isEqualTo(PublicationOutcome.PERMANENT);
        org.mockito.Mockito.verifyNoInteractions(template);
    }

    @Test
    void repeatedPublicationRetainsEventIdentityAndRoute() throws Exception {
        var template = mockTemplate();
        var records = new java.util.concurrent.CopyOnWriteArrayList<ProducerRecord<String, String>>();
        when(template.send(org.mockito.ArgumentMatchers.<ProducerRecord<String, String>>any())).thenAnswer(invocation -> {
            records.add(invocation.getArgument(0));
            var future = new CompletableFuture<SendResult<String, String>>();
            future.complete(mockSendResult());
            return future;
        });
        var publisher = publisher(template, 262_144);

        assertThat(publisher.publish(event(), Duration.ofSeconds(1))).isEqualTo(PublicationOutcome.ACKNOWLEDGED);
        assertThat(publisher.publish(event(), Duration.ofSeconds(1))).isEqualTo(PublicationOutcome.ACKNOWLEDGED);

        assertThat(records).hasSize(2).allSatisfy(sourceRecord -> {
            assertThat(sourceRecord.topic()).isEqualTo("notification-events-v1");
            assertThat(sourceRecord.key()).isEqualTo(AGGREGATE_ID.toString());
            assertThat(new ObjectMapper().readTree(sourceRecord.value()).get("eventId").asString())
                    .isEqualTo(EVENT_ID.toString());
        });
    }

    private static KafkaOutboxPublisher publisher(KafkaTemplate<String, String> template, int maxRecordBytes) {
        return new KafkaOutboxPublisher(template, new ObjectMapper(), KafkaOutboxSettings.from(environment(maxRecordBytes)));
    }

    private static PublicationOutcome publishAfterSynchronousFailure(RuntimeException failure) throws Exception {
        var template = mockTemplate();
        when(template.send(org.mockito.ArgumentMatchers.<ProducerRecord<String, String>>any())).thenThrow(failure);
        return publisher(template, 262_144).publish(event(), Duration.ofSeconds(1));
    }

    private static PublicationOutcome publishAfterFutureFailure(Throwable failure) throws Exception {
        var future = new CompletableFuture<SendResult<String, String>>();
        future.completeExceptionally(failure);
        var template = mockTemplate();
        when(template.send(org.mockito.ArgumentMatchers.<ProducerRecord<String, String>>any())).thenReturn(future);
        return publisher(template, 262_144).publish(event(), Duration.ofSeconds(1));
    }

    private static MockEnvironment environment(int maxRecordBytes) {
        return new MockEnvironment()
                .withProperty("app.outbox.kafka.bootstrap-servers", "localhost:9092")
                .withProperty("app.outbox.kafka.security.protocol", "PLAINTEXT")
                .withProperty("app.outbox.kafka.routes[0].event-type", "notification.created")
                .withProperty("app.outbox.kafka.routes[0].schema-version", "1")
                .withProperty("app.outbox.kafka.routes[0].topic", "notification-events-v1")
                .withProperty("app.outbox.kafka.max-record-bytes", Integer.toString(maxRecordBytes));
    }

    @SuppressWarnings("unchecked")
    private static KafkaTemplate<String, String> mockTemplate() {
        return (KafkaTemplate<String, String>) mock(KafkaTemplate.class);
    }

    @SuppressWarnings("unchecked")
    private static SendResult<String, String> mockSendResult() {
        var result = (SendResult<String, String>) mock(SendResult.class);
        when(result.getRecordMetadata()).thenReturn(new RecordMetadata(
                new TopicPartition("notification-events-v1", 0), 0, 0, 0L, 0, 0));
        return result;
    }

    private static Publication event() {
        return new Publication(EVENT_ID, TENANT_ID, AGGREGATE_ID, "notification.created", 1,
                "{\"notificationId\":\"b7000000-0000-4000-8000-000000000003\",\"recipientCount\":1,\"occurredAt\":\"2026-11-27T00:00:00Z\"}");
    }
}
