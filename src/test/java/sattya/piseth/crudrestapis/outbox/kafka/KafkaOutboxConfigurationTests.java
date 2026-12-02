package sattya.piseth.crudrestapis.outbox.kafka;

import org.apache.kafka.clients.producer.ProducerConfig;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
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
    void settingsDiagnosticRedactsSecurityProperties() {
        var settings = new KafkaOutboxSettings(java.util.List.of("localhost:9092"), "SASL_SSL",
                java.util.Map.of("sasl.jaas.config", "jaas-sentinel", "ssl.truststore.password", "tls-sentinel"),
                java.util.Map.of(new KafkaOutboxSettings.RouteKey("notification.created", 1), "events-v1"),
                1024, 2048, 2048, 2048, 1000, 2000, 500);

        assertThat(settings.toString())
                .contains("securityProtocol=SASL_SSL", "securityProperties=<redacted>", "events-v1")
                .doesNotContain("jaas-sentinel", "tls-sentinel");
    }

    @Test
    void enabledKafkaConfigurationCreatesExactlyOnePublisher() {
        context.withPropertyValues("app.outbox.enabled=true", "app.outbox.kafka.enabled=true",
                        "app.outbox.kafka.bootstrap-servers=localhost:9092",
                        "app.outbox.kafka.security.protocol=SASL_SSL",
                        "app.outbox.kafka.security-properties.sasl.mechanism=PLAIN",
                        "app.outbox.kafka.security-properties.sasl.jaas.config=test-login",
                        "app.outbox.kafka.request-timeout=2100ms",
                        "app.outbox.kafka.delivery-timeout=4200ms",
                        "app.outbox.kafka.max-block=1100ms",
                        "app.outbox.kafka.producer-max-request-bytes=524288",
                        "app.outbox.kafka.routes[0].event-type=notification.created",
                        "app.outbox.kafka.routes[0].schema-version=1",
                        "app.outbox.kafka.routes[0].topic=notification-events-v1")
                .run(application -> {
                    assertThat(application).hasNotFailed().hasSingleBean(OutboxPublisher.class);
                    assertThat(application).hasSingleBean(KafkaOutboxSettings.class);
                    assertThat(application.getBean(KafkaOutboxSettings.class).producerTuning())
                            .isEqualTo(new KafkaConfigurationSupport.ProducerTuning(2_100, 4_200, 1_100, 524_288));
                    var producerFactory = (DefaultKafkaProducerFactory<?, ?>)
                            application.getBean("outboxKafkaProducerFactory");
                    var producerProperties = producerFactory.getConfigurationProperties();
                    assertThat(producerProperties).containsEntry(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 2_100);
                    assertThat(producerProperties).containsEntry(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 4_200);
                    assertThat(producerProperties).containsEntry(ProducerConfig.MAX_BLOCK_MS_CONFIG, 1_100);
                    assertThat(producerProperties).containsEntry(ProducerConfig.MAX_REQUEST_SIZE_CONFIG, 524_288);
                    assertThat(producerProperties).containsEntry("security.protocol", "SASL_SSL");
                    assertThat(producerProperties).containsEntry("sasl.mechanism", "PLAIN");
                    assertThat(producerProperties).containsEntry("sasl.jaas.config", "test-login");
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

    @Test
    void validatesEventTypeLengthAndGrammarWithoutRegexBacktracking() {
        var baseRoute = new String[]{"app.outbox.enabled=true", "app.outbox.kafka.enabled=true",
                "app.outbox.kafka.bootstrap-servers=localhost:9092", "app.outbox.kafka.security.protocol=PLAINTEXT",
                "app.outbox.kafka.routes[0].event-type=notification.created",
                "app.outbox.kafka.routes[0].schema-version=1",
                "app.outbox.kafka.routes[0].topic=notification-events-v1"};

        context.withPropertyValues(baseRoute)
                .withPropertyValues("app.outbox.kafka.routes[1].event-type=" + "a".repeat(100),
                        "app.outbox.kafka.routes[1].schema-version=1",
                        "app.outbox.kafka.routes[1].topic=other-events")
                .run(application -> assertThat(application).hasNotFailed());

        assertInvalidEventType(baseRoute, "a".repeat(101));
        assertInvalidEventType(baseRoute, "notification..created");
        assertInvalidEventType(baseRoute, "notification.created.");
        assertInvalidEventType(baseRoute, "notification--created");
        assertInvalidEventType(baseRoute, "a" + ".a".repeat(5_000));
    }

    @Test
    void validatesBrokerSecurityRoutesAndTimeoutBoundaries() {
        var baseRoute = baseRoute();
        context.withPropertyValues(baseRoute)
                .withPropertyValues("app.outbox.kafka.bootstrap-servers= localhost:9092, broker:9092 ",
                        "app.outbox.kafka.security.protocol=ssl",
                        "app.outbox.kafka.security-properties.ssl.truststore.location=truststore.jks",
                        "app.outbox.kafka.routes[1].event-type=notification.v2",
                        "app.outbox.kafka.routes[1].schema-version=2",
                        "app.outbox.kafka.routes[1].topic=notification-events-v2")
                .run(application -> assertThat(application).hasNotFailed());
        context.withPropertyValues(baseRoute)
                .withPropertyValues("app.outbox.kafka.security.protocol=SASL_SSL",
                        "app.outbox.kafka.security-properties.sasl.mechanism=PLAIN",
                        "app.outbox.kafka.security-properties.sasl.jaas.config=login")
                .run(application -> assertThat(application).hasNotFailed());
        context.withPropertyValues(baseRoute)
                .withPropertyValues("app.outbox.kafka.security.protocol=SASL_PLAINTEXT",
                        "app.outbox.kafka.security-properties.sasl.mechanism=PLAIN",
                        "app.outbox.kafka.security-properties.sasl.login.callback.handler.class=example.LoginHandler")
                .run(application -> assertThat(application).hasNotFailed());

        assertInvalidKafkaSetting(baseRoute, "app.outbox.kafka.bootstrap-servers=localhost:9092,");
        assertInvalidKafkaSetting(baseRoute, "app.outbox.kafka.security.protocol=UNKNOWN");
        assertInvalidKafkaSetting(baseRoute, "app.outbox.kafka.security-properties.client.id=unexpected");
        assertInvalidKafkaSetting(baseRoute, "app.outbox.kafka.security-properties.ssl.truststore.location= ");
        assertInvalidKafkaSetting(baseRoute, "app.outbox.kafka.security.protocol=SASL_SSL");
        assertInvalidKafkaSetting(baseRoute, "app.outbox.kafka.security.protocol=SASL_SSL",
                "app.outbox.kafka.security-properties.sasl.jaas.config=login");
        assertInvalidKafkaSetting(baseRoute, "app.outbox.kafka.security.protocol=SASL_SSL",
                "app.outbox.kafka.security-properties.sasl.mechanism=PLAIN");

        assertInvalidKafkaSetting(baseRoute, "app.outbox.kafka.max-record-bytes=0");
        assertInvalidKafkaSetting(baseRoute, "app.outbox.kafka.request-timeout=1us");
        assertInvalidKafkaSetting(baseRoute, "app.outbox.kafka.delivery-timeout=3s");
        assertInvalidKafkaSetting(baseRoute, "app.outbox.kafka.delivery-timeout=11s");
        assertInvalidKafkaSetting(baseRoute, "app.outbox.kafka.max-block=1us");
        assertInvalidKafkaSetting(baseRoute, "app.outbox.kafka.max-block=11s");
        assertInvalidKafkaSetting(baseRoute, "app.outbox.kafka.request-timeout=not-a-duration");
        assertInvalidKafkaSetting(baseRoute, "app.outbox.kafka.request-timeout=0s");
        assertInvalidKafkaSetting(baseRoute, "app.outbox.kafka.request-timeout=-1ms");
        assertInvalidKafkaSetting(baseRoute, "app.outbox.kafka.request-timeout=2d");
        assertInvalidKafkaSetting(baseRoute, "app.outbox.kafka.bootstrap-servers= ");
        assertInvalidKafkaSetting(baseRoute, "app.outbox.kafka.security.protocol= ");
    }

    @Test
    void validatesEventTypeStartingCharactersTopicGrammarAndRouteVersion() {
        var baseRoute = baseRoute();

        context.withPropertyValues(baseRoute)
                .withPropertyValues("app.outbox.kafka.routes[1].event-type=a1",
                        "app.outbox.kafka.routes[1].schema-version=2",
                        "app.outbox.kafka.routes[1].topic=events-v2")
                .run(application -> assertThat(application).hasNotFailed());
        assertInvalidEventType(baseRoute, "");
        assertInvalidEventType(baseRoute, "Aevent");
        assertInvalidEventType(baseRoute, "1event");
        assertInvalidEventType(baseRoute, "a_b");
        assertInvalidEventType(baseRoute, String.valueOf((char) 0x00e9) + "vent");

        assertInvalidKafkaSetting(baseRoute, "app.outbox.kafka.routes[1].schema-version=2",
                "app.outbox.kafka.routes[1].topic=other-events");
        assertInvalidKafkaSetting(baseRoute, "app.outbox.kafka.routes[1].event-type=other.event",
                "app.outbox.kafka.routes[1].schema-version=2");
        for (var topic : new String[]{".", "..", "__internal", "invalid topic"})
            assertInvalidKafkaSetting(baseRoute, "app.outbox.kafka.routes[1].event-type=other.event",
                    "app.outbox.kafka.routes[1].schema-version=2",
                    "app.outbox.kafka.routes[1].topic=" + topic);
        assertInvalidKafkaSetting(baseRoute, "app.outbox.kafka.routes[1].event-type=other.event",
                "app.outbox.kafka.routes[1].schema-version=0",
                "app.outbox.kafka.routes[1].topic=other-events");

        context.withPropertyValues("app.outbox.enabled=true", "app.outbox.kafka.enabled=true",
                        "app.outbox.kafka.security.protocol=PLAINTEXT",
                        "app.outbox.kafka.routes[0].event-type=notification.created",
                        "app.outbox.kafka.routes[0].schema-version=1",
                        "app.outbox.kafka.routes[0].topic=notification-events-v1")
                .run(application -> assertThat(application.getStartupFailure())
                        .hasRootCauseMessage("Invalid app.outbox.kafka configuration; check broker, security, routes, and bounded limits"));
    }

    private static String[] baseRoute() {
        return new String[]{"app.outbox.enabled=true", "app.outbox.kafka.enabled=true",
                "app.outbox.kafka.bootstrap-servers=localhost:9092", "app.outbox.kafka.security.protocol=PLAINTEXT",
                "app.outbox.kafka.routes[0].event-type=notification.created",
                "app.outbox.kafka.routes[0].schema-version=1",
                "app.outbox.kafka.routes[0].topic=notification-events-v1"};
    }

    private void assertInvalidKafkaSetting(String[] baseRoute, String... properties) {
        context.withPropertyValues(baseRoute).withPropertyValues(properties)
                .run(application -> assertThat(application.getStartupFailure())
                        .hasRootCauseMessage("Invalid app.outbox.kafka configuration; check broker, security, routes, and bounded limits"));
    }

    private void assertInvalidEventType(String[] baseRoute, String eventType) {
        context.withPropertyValues(baseRoute)
                .withPropertyValues("app.outbox.kafka.routes[1].event-type=" + eventType,
                        "app.outbox.kafka.routes[1].schema-version=1",
                        "app.outbox.kafka.routes[1].topic=other-events")
                .run(application -> assertThat(application.getStartupFailure())
                        .hasRootCauseMessage("Invalid app.outbox.kafka configuration; check broker, security, routes, and bounded limits"));
    }
}