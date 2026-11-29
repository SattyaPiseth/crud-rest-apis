package sattya.piseth.crudrestapis.outbox.consumer;

import java.time.Duration;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.listener.ContainerProperties;
import sattya.piseth.crudrestapis.outbox.kafka.KafkaOutboxConfiguration;
import tools.jackson.databind.ObjectMapper;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

class KafkaReceiptConsumerConfigurationTests {
    private final ApplicationContextRunner context = new ApplicationContextRunner()
            .withUserConfiguration(KafkaReceiptConsumerConfiguration.class)
            .withBean(MeterRegistry.class, SimpleMeterRegistry::new)
            .withBean(ObjectMapper.class, ObjectMapper::new)
            .withBean(KafkaTopicMetadataVerifier.class, () -> mock(KafkaTopicMetadataVerifier.class));

    @Test
    void consumerConfigurationIsAbsentUnlessExplicitlyEnabled() {
        context.run(application -> assertThat(application)
                .doesNotHaveBean("outboxReceiptKafkaListenerContainerFactory"));
    }

    @Test
    void enabledConsumerUsesManualImmediateSynchronousOrderedCommits() {
        context.withPropertyValues("app.outbox.consumer.enabled=true",
                        "app.outbox.consumer.kafka.bootstrap-servers=localhost:9092",
                        "app.outbox.consumer.kafka.security.protocol=PLAINTEXT",
                        "app.outbox.consumer.group-id=notification-created-receipt-v1",
                        "app.outbox.consumer.source-topic=notification-events-v1",
                        "app.outbox.consumer.quarantine.kafka.bootstrap-servers=localhost:9092",
                        "app.outbox.consumer.quarantine.kafka.security.protocol=SASL_SSL",
                        "app.outbox.consumer.quarantine.kafka.security-properties.sasl.mechanism=PLAIN",
                        "app.outbox.consumer.quarantine.kafka.security-properties.sasl.jaas.config=test-login",
                        "app.outbox.consumer.quarantine.request-timeout=2100ms",
                        "app.outbox.consumer.quarantine.delivery-timeout=4200ms",
                        "app.outbox.consumer.quarantine.max-block=1100ms",
                        "app.outbox.consumer.quarantine.producer-max-request-bytes=524288",
                        "app.outbox.consumer.quarantine.topic=notification-events-quarantine")
                .run(application -> {
                    assertThat(application).hasNotFailed();
                    var producerFactory = (DefaultKafkaProducerFactory<?, ?>)
                            application.getBean("outboxQuarantineProducerFactory");
                    var producerProperties = producerFactory.getConfigurationProperties();
                    assertThat(producerProperties.get(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG)).isEqualTo(2_100);
                    assertThat(producerProperties.get(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG)).isEqualTo(4_200);
                    assertThat(producerProperties.get(ProducerConfig.MAX_BLOCK_MS_CONFIG)).isEqualTo(1_100);
                    assertThat(producerProperties.get(ProducerConfig.MAX_REQUEST_SIZE_CONFIG)).isEqualTo(524_288);
                    assertThat(producerProperties.get("security.protocol")).isEqualTo("SASL_SSL");
                    assertThat(producerProperties.get("sasl.mechanism")).isEqualTo("PLAIN");
                    assertThat(producerProperties.get("sasl.jaas.config")).isEqualTo("test-login");
                    var factory = (ConcurrentKafkaListenerContainerFactory<?, ?>)
                            application.getBean("outboxReceiptKafkaListenerContainerFactory");
                    var properties = factory.getContainerProperties();
                    assertThat(properties.getAckMode()).isEqualTo(ContainerProperties.AckMode.MANUAL_IMMEDIATE);
                    assertThat(properties.isAsyncAcks()).isFalse();
                    assertThat(properties.isSyncCommits()).isTrue();
                    assertThat(properties.getSyncCommitTimeout()).isEqualTo(Duration.ofSeconds(5));
                });
    }

    @Test
    void rejectsQuarantineTopicThatMatchesTheSourceTopic() {
        context.withPropertyValues("app.outbox.consumer.enabled=true",
                        "app.outbox.consumer.kafka.bootstrap-servers=localhost:9092",
                        "app.outbox.consumer.kafka.security.protocol=PLAINTEXT",
                        "app.outbox.consumer.group-id=notification-created-receipt-v1",
                        "app.outbox.consumer.source-topic=notification-events-v1",
                        "app.outbox.consumer.quarantine.kafka.bootstrap-servers=localhost:9092",
                        "app.outbox.consumer.quarantine.kafka.security.protocol=PLAINTEXT",
                        "app.outbox.consumer.quarantine.topic=notification-events-v1")
                .run(application -> assertThat(application.getStartupFailure())
                        .hasRootCauseMessage("Quarantine timing exceeds the consumer max-poll interval"));
    }

    @Test
    void rejectsQuarantineRetryBudgetAtTheConsumerMaxPollIntervalBoundary() {
        context.withPropertyValues("app.outbox.consumer.enabled=true",
                        "app.outbox.consumer.kafka.bootstrap-servers=localhost:9092",
                        "app.outbox.consumer.kafka.security.protocol=PLAINTEXT",
                        "app.outbox.consumer.group-id=notification-created-receipt-v1",
                        "app.outbox.consumer.source-topic=notification-events-v1",
                        "app.outbox.consumer.max-poll-interval=26750ms",
                        "app.outbox.consumer.quarantine.kafka.bootstrap-servers=localhost:9092",
                        "app.outbox.consumer.quarantine.kafka.security.protocol=PLAINTEXT",
                        "app.outbox.consumer.quarantine.topic=notification-events-quarantine")
                .run(application -> assertThat(application.getStartupFailure())
                        .hasRootCauseMessage("Quarantine timing exceeds the consumer max-poll interval"));
    }

    @Test
    void producerAndConsumerCannotConfigureDifferentV1SourceTopics() {
        new ApplicationContextRunner()
                .withUserConfiguration(KafkaReceiptConsumerConfiguration.class, KafkaOutboxConfiguration.class)
                .withBean(MeterRegistry.class, SimpleMeterRegistry::new)
                .withBean(ObjectMapper.class, ObjectMapper::new)
                .withBean(KafkaTopicMetadataVerifier.class, () -> mock(KafkaTopicMetadataVerifier.class))
                .withPropertyValues("app.outbox.enabled=true", "app.outbox.kafka.enabled=true",
                        "app.outbox.kafka.bootstrap-servers=localhost:9092",
                        "app.outbox.kafka.security.protocol=PLAINTEXT",
                        "app.outbox.kafka.routes[0].event-type=notification.created",
                        "app.outbox.kafka.routes[0].schema-version=1",
                        "app.outbox.kafka.routes[0].topic=producer-topic",
                        "app.outbox.consumer.enabled=true",
                        "app.outbox.consumer.kafka.bootstrap-servers=localhost:9092",
                        "app.outbox.consumer.kafka.security.protocol=PLAINTEXT",
                        "app.outbox.consumer.group-id=notification-created-receipt-v1",
                        "app.outbox.consumer.source-topic=consumer-topic",
                        "app.outbox.consumer.quarantine.kafka.bootstrap-servers=localhost:9092",
                        "app.outbox.consumer.quarantine.kafka.security.protocol=PLAINTEXT",
                        "app.outbox.consumer.quarantine.topic=quarantine-topic")
                .run(application -> assertThat(application.getStartupFailure())
                        .hasRootCauseMessage("Receipt source topic does not match the configured notification.created v1 producer route"));
    }
}