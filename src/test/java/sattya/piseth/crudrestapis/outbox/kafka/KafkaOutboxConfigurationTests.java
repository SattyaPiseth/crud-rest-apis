package sattya.piseth.crudrestapis.outbox.kafka;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import sattya.piseth.crudrestapis.outbox.publication.OutboxPublisher;
import tools.jackson.databind.ObjectMapper;
import static org.assertj.core.api.Assertions.assertThat;

class KafkaOutboxConfigurationTests {
    private final ApplicationContextRunner context = new ApplicationContextRunner()
            .withUserConfiguration(KafkaOutboxConfiguration.class)
            .withBean(ObjectMapper.class, ObjectMapper::new);

    @Test
    void publisherIsNotActivatedByDefault() {
        context.run(application -> assertThat(application).doesNotHaveBean(OutboxPublisher.class));
        context.withPropertyValues("app.outbox.enabled=true", "app.outbox.kafka.enabled=false")
                .run(application -> assertThat(application).doesNotHaveBean(OutboxPublisher.class));
    }

    @Test
    void enabledKafkaConfigurationCreatesExactlyOnePublisher() {
        context.withPropertyValues("app.outbox.enabled=true", "app.outbox.kafka.enabled=true",
                        "app.outbox.kafka.bootstrap-servers=localhost:9092",
                        "app.outbox.kafka.security.protocol=PLAINTEXT",
                        "app.outbox.kafka.routes[0].event-type=notification.created",
                        "app.outbox.kafka.routes[0].schema-version=1",
                        "app.outbox.kafka.routes[0].topic=notification-events-v1")
                .run(application -> {
                    assertThat(application).hasNotFailed().hasSingleBean(OutboxPublisher.class);
                    assertThat(application).hasSingleBean(KafkaOutboxSettings.class);
                });
    }

    @Test
    void invalidKafkaConfigurationFailsClosed() {
        context.withPropertyValues("app.outbox.enabled=true", "app.outbox.kafka.enabled=true",
                        "app.outbox.kafka.bootstrap-servers=localhost:9092",
                        "app.outbox.kafka.security.protocol=PLAINTEXT")
                .run(application -> assertThat(application.getStartupFailure())
                        .hasRootCauseMessage("Invalid app.outbox.kafka configuration; check broker, security, routes, and bounded limits"));
    }

    @Test
    void duplicateRoutesAndIncompatibleRecordLimitsFailClosed() {
        var validRoute = new String[]{"app.outbox.enabled=true", "app.outbox.kafka.enabled=true",
                "app.outbox.kafka.bootstrap-servers=localhost:9092", "app.outbox.kafka.security.protocol=PLAINTEXT",
                "app.outbox.kafka.routes[0].event-type=notification.created",
                "app.outbox.kafka.routes[0].schema-version=1",
                "app.outbox.kafka.routes[0].topic=notification-events-v1"};
        context.withPropertyValues(validRoute)
                .withPropertyValues("app.outbox.kafka.routes[1].event-type=notification.created",
                        "app.outbox.kafka.routes[1].schema-version=1",
                        "app.outbox.kafka.routes[1].topic=notification-events-v2")
                .run(application -> assertThat(application.getStartupFailure())
                        .hasRootCauseMessage("Invalid app.outbox.kafka configuration; check broker, security, routes, and bounded limits"));
        context.withPropertyValues(validRoute)
                .withPropertyValues("app.outbox.kafka.max-record-bytes=1048577")
                .run(application -> assertThat(application.getStartupFailure())
                        .hasRootCauseMessage("Invalid app.outbox.kafka configuration; check broker, security, routes, and bounded limits"));
    }
}