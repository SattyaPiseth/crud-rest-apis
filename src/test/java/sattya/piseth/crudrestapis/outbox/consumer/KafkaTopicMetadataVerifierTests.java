package sattya.piseth.crudrestapis.outbox.consumer;

import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.DescribeTopicsResult;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.TopicPartitionInfo;
import org.apache.kafka.common.config.ConfigException;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.springframework.mock.env.MockEnvironment;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class KafkaTopicMetadataVerifierTests {
    private static final String SOURCE_TOPIC = "notification-events-v1";
    private static final String QUARANTINE_TOPIC = "notification-events-quarantine";

    @Test
    void verifiesAndClosesBothTopicAdmins() {
        var source = admin(SOURCE_TOPIC, metadata(SOURCE_TOPIC, List.of(mock(TopicPartitionInfo.class))));
        var quarantine = admin(QUARANTINE_TOPIC,
                metadata(QUARANTINE_TOPIC, List.of(mock(TopicPartitionInfo.class))));
        try (var _ = adminFactory(source, quarantine)) {
            var verifier = new KafkaTopicMetadataVerifier(sourceSettings(), quarantineSettings());
            verifier.close();
        }
        verify(source).close(java.time.Duration.ofSeconds(1));
        verify(quarantine).close(java.time.Duration.ofSeconds(1));
    }

    @Test
    void rejectsMissingOrPartitionlessSourceTopicsAndClosesResources() {
        assertTopicFailure(metadata(Map.of()), "source", "IllegalStateException");
        assertTopicFailure(metadata(SOURCE_TOPIC, List.of()), "source", "IllegalStateException");
    }

    @Test
    void reportsQuarantineMetadataErrorsWithSanitizedConfigurationName() {
        var source = admin(SOURCE_TOPIC, metadata(SOURCE_TOPIC, List.of(mock(TopicPartitionInfo.class))));
        var failure = new ConfigException("invalid setting for configuration sasl.jaas.config");
        var quarantine = admin(QUARANTINE_TOPIC, failedMetadata(new ExecutionException(
                new IllegalStateException("admin failure", failure))));
        try (var _ = adminFactory(source, quarantine)) {
            var consumerSettings = sourceSettings();
            var quarantineSettings = quarantineSettings();
            assertThatThrownBy(() -> new KafkaTopicMetadataVerifier(consumerSettings, quarantineSettings))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("Required Kafka quarantine topic metadata is unavailable")
                    .hasMessageContaining("ConfigException: sasl.jaas.config");
        }
        verify(source).close(java.time.Duration.ofSeconds(1));
        verify(quarantine).close(java.time.Duration.ofSeconds(1));
    }

    @Test
    void boundsCauseTraversalWhenReportingMetadataFailures() {
        Throwable cause = new IllegalArgumentException("deepest cause");
        for (int depth = 0; depth < 10; depth++) cause = new IllegalStateException("nested", cause);
        var source = admin(SOURCE_TOPIC, failedMetadata(new ExecutionException(cause)));
        var quarantine = mock(AdminClient.class);
        try (var _ = adminFactory(source, quarantine)) {
            var consumerSettings = sourceSettings();
            var quarantineSettings = quarantineSettings();
            assertThatThrownBy(() -> new KafkaTopicMetadataVerifier(consumerSettings, quarantineSettings))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("Required Kafka source topic metadata is unavailable")
                    .hasMessageContaining("IllegalStateException");
        }

        Throwable selfCause = new SelfReferentialException("self cause");
        var selfCauseSource = admin(SOURCE_TOPIC, failedMetadata(new ExecutionException(selfCause)));
        var selfCauseQuarantine = mock(AdminClient.class);
        try (var _ = adminFactory(selfCauseSource, selfCauseQuarantine)) {
            var consumerSettings2 = sourceSettings();
            var quarantineSettings2 = quarantineSettings();
            assertThatThrownBy(() -> new KafkaTopicMetadataVerifier(consumerSettings2, quarantineSettings2))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("Required Kafka source topic metadata is unavailable")
                    .hasMessageContaining("SelfReferentialException");
        }
    }

    @Test
    void wrapsMetadataTimeoutAndRestoresInterruptStatus() {
        var timeoutSource = admin(SOURCE_TOPIC, failedMetadata(new TimeoutException("timeout")));
        var timeoutQuarantine = mock(AdminClient.class);
        try (var _ = adminFactory(timeoutSource, timeoutQuarantine)) {
            var consumerSettings = sourceSettings();
            var quarantineSettings = quarantineSettings();
            assertThatThrownBy(() -> new KafkaTopicMetadataVerifier(consumerSettings, quarantineSettings))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("TimeoutException");
        }

        var interruptedSource = admin(SOURCE_TOPIC, failedMetadata(new InterruptedException("interrupted")));
        var interruptedQuarantine = mock(AdminClient.class);
        try (var _ = adminFactory(interruptedSource, interruptedQuarantine)) {
            var consumerSettings2 = sourceSettings();
            var quarantineSettings2 = quarantineSettings();
            assertThatThrownBy(() -> new KafkaTopicMetadataVerifier(consumerSettings2, quarantineSettings2))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("InterruptedException");
            assertThat(Thread.currentThread().isInterrupted()).isTrue();
        } finally {
            Thread.interrupted();
        }
        verify(interruptedSource).close(java.time.Duration.ofSeconds(1));
        verify(interruptedQuarantine).close(java.time.Duration.ofSeconds(1));
    }

    @Test
    void closesPartiallyCreatedAdminsWhenAdminConfigurationFails() {
        var source = mock(AdminClient.class);
        try (MockedStatic<AdminClient> factory = mockStatic(AdminClient.class)) {
            factory.when(() -> AdminClient.create(anyMap())).thenReturn(source)
                    .thenThrow(new IllegalArgumentException("invalid broker setting"));

            var consumerSettings = sourceSettings();
            var quarantineSettings = quarantineSettings();
            assertThatThrownBy(() -> new KafkaTopicMetadataVerifier(consumerSettings, quarantineSettings))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("Required Kafka quarantine topic metadata is unavailable")
                    .hasMessageContaining("IllegalArgumentException");
        }
        verify(source).close(java.time.Duration.ofSeconds(1));
    }

    @Test
    void closesNoAdminsWhenInitialCreationFails() {
        try (MockedStatic<AdminClient> factory = mockStatic(AdminClient.class)) {
            factory.when(() -> AdminClient.create(anyMap())).thenThrow(new ConfigException("invalid configuration"));
            var consumerSettings = sourceSettings();
            var quarantineSettings = quarantineSettings();
            assertThatThrownBy(() -> new KafkaTopicMetadataVerifier(consumerSettings, quarantineSettings))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("Required Kafka source topic metadata is unavailable")
                    .hasMessageContaining("ConfigException");
        }
    }

    private static void assertTopicFailure(KafkaFuture<Map<String, TopicDescription>> metadata,
                                           String purpose, String causeName) {
        var source = admin(SOURCE_TOPIC, metadata);
        var quarantine = mock(AdminClient.class);
        try (var _ = adminFactory(source, quarantine)) {
            var consumerSettings = sourceSettings();
            var quarantineSettings = quarantineSettings();
            assertThatThrownBy(() -> new KafkaTopicMetadataVerifier(consumerSettings, quarantineSettings))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("Required Kafka " + purpose + " topic metadata is unavailable")
                    .hasMessageContaining(causeName);
        }
        verify(source).close(java.time.Duration.ofSeconds(1));
        verify(quarantine).close(java.time.Duration.ofSeconds(1));
    }

    private static AdminClient admin(String topic, KafkaFuture<Map<String, TopicDescription>> metadata) {
        var admin = mock(AdminClient.class);
        var descriptions = mock(DescribeTopicsResult.class);
        when(admin.describeTopics(List.of(topic))).thenReturn(descriptions);
        when(descriptions.allTopicNames()).thenReturn(metadata);
        return admin;
    }

    private static KafkaFuture<Map<String, TopicDescription>> metadata(String topic,
                                                                         List<TopicPartitionInfo> partitions) {
        var description = mock(TopicDescription.class);
        when(description.partitions()).thenReturn(partitions);
        return metadata(Map.of(topic, description));
    }

    private static KafkaFuture<Map<String, TopicDescription>> metadata(Map<String, TopicDescription> descriptions) {
        return KafkaFuture.completedFuture(descriptions);
    }

    @SuppressWarnings("unchecked")
    private static KafkaFuture<Map<String, TopicDescription>> failedMetadata(Exception failure) {
        var metadata = (KafkaFuture<Map<String, TopicDescription>>) mock(KafkaFuture.class);
        try {
            when(metadata.get(5L, TimeUnit.SECONDS)).thenThrow(failure);
        } catch (InterruptedException | ExecutionException | TimeoutException impossible) {
            throw new IllegalStateException(impossible);
        }
        return metadata;
    }

    private static MockedStatic<AdminClient> adminFactory(AdminClient source, AdminClient quarantine) {
        var factory = mockStatic(AdminClient.class);
        factory.when(() -> AdminClient.create(anyMap())).thenReturn(source, quarantine);
        return factory;
    }

    private static KafkaReceiptConsumerSettings sourceSettings() {
        var environment = new MockEnvironment()
                .withProperty("app.outbox.consumer.kafka.bootstrap-servers", "localhost:9092")
                .withProperty("app.outbox.consumer.kafka.security.protocol", "PLAINTEXT")
                .withProperty("app.outbox.consumer.group-id", "receipt-group")
                .withProperty("app.outbox.consumer.source-topic", SOURCE_TOPIC);
        return KafkaReceiptConsumerSettings.from(environment);
    }

    private static KafkaQuarantineSettings quarantineSettings() {
        var environment = new MockEnvironment()
                .withProperty("app.outbox.consumer.kafka.bootstrap-servers", "localhost:9092")
                .withProperty("app.outbox.consumer.kafka.security.protocol", "PLAINTEXT")
                .withProperty("app.outbox.consumer.group-id", "receipt-group")
                .withProperty("app.outbox.consumer.source-topic", SOURCE_TOPIC)
                .withProperty("app.outbox.consumer.quarantine.kafka.bootstrap-servers", "localhost:9092")
                .withProperty("app.outbox.consumer.quarantine.kafka.security.protocol", "PLAINTEXT")
                .withProperty("app.outbox.consumer.quarantine.topic", QUARANTINE_TOPIC);
        return KafkaQuarantineSettings.from(environment);
    }

    private static final class SelfReferentialException extends IllegalStateException {
        private static final long serialVersionUID = 1L;

        private SelfReferentialException(String message) {
            super(message);
        }

        @Override
        public synchronized Throwable getCause() {
            return this;
        }
    }
}