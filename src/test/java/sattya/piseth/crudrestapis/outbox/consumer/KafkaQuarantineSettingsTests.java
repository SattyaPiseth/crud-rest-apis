package sattya.piseth.crudrestapis.outbox.consumer;

import org.junit.jupiter.api.Test;
import org.springframework.mock.env.MockEnvironment;
import sattya.piseth.crudrestapis.outbox.kafka.KafkaConfigurationSupport;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class KafkaQuarantineSettingsTests {
    @Test
    void acceptsBoundedDefaultsAndValidFailureCodes() {
        var settings = KafkaQuarantineSettings.from(environment());
        assertThat(settings.bootstrapServers()).containsExactly("localhost:9092");
        assertThat(settings.securityProperties()).isEmpty();
        assertThat(settings.producerTuning())
                .isEqualTo(new KafkaConfigurationSupport.ProducerTuning(2_000, 4_000, 1_000, 1_048_576));
        assertThat(settings.acceptsFailureCode("INVALID_ENVELOPE")).isTrue();
        assertThat(settings.acceptsFailureCode("UNAUTHORIZED_TENANT")).isTrue();
        assertThat(settings.acceptsFailureCode("UNKNOWN_FAILURE")).isFalse();
        assertThat(settings.acceptsFailureCode(null)).isFalse();
        assertThat(settings.retryBudgetMs()).isEqualTo(750L);
    }

    @Test
    void settingsDiagnosticRedactsSecurityProperties() {
        var secured = environment()
                .withProperty("app.outbox.consumer.quarantine.kafka.security.protocol", "SASL_SSL")
                .withProperty("app.outbox.consumer.quarantine.kafka.security-properties.sasl.mechanism", "SCRAM-SHA-512")
                .withProperty("app.outbox.consumer.quarantine.kafka.security-properties.sasl.jaas.config", "jaas-sentinel")
                .withProperty("app.outbox.consumer.quarantine.kafka.security-properties.ssl.truststore.password", "tls-sentinel");

        assertThat(KafkaQuarantineSettings.from(secured).toString())
                .contains("topic=notification-events-quarantine", "securityProperties=<redacted>")
                .doesNotContain("jaas-sentinel", "tls-sentinel");
    }

    @Test
    void acceptsSaslSettingsAndRetryBudgetSaturatesAtMaximumBackoff() {
        var environment = environment()
                .withProperty("app.outbox.consumer.quarantine.kafka.security.protocol", "SASL_PLAINTEXT")
                .withProperty("app.outbox.consumer.quarantine.kafka.security-properties.sasl.mechanism", "PLAIN")
                .withProperty("app.outbox.consumer.quarantine.kafka.security-properties.sasl.login.callback.handler.class", "example.LoginHandler")
                .withProperty("app.outbox.consumer.quarantine.retry-attempts", "4")
                .withProperty("app.outbox.consumer.quarantine.retry-initial-backoff", "2s")
                .withProperty("app.outbox.consumer.quarantine.retry-max-backoff", "2s");

        var settings = KafkaQuarantineSettings.from(environment);
        assertThat(settings.securityProtocol()).isEqualTo("SASL_PLAINTEXT");
        assertThat(settings.retryBudgetMs()).isEqualTo(6000L);

        var jaasAuthentication = environment()
                .withProperty("app.outbox.consumer.quarantine.kafka.security.protocol", "SASL_SSL")
                .withProperty("app.outbox.consumer.quarantine.kafka.security-properties.sasl.mechanism", "PLAIN")
                .withProperty("app.outbox.consumer.quarantine.kafka.security-properties.sasl.jaas.config", "test login config");
        assertThat(KafkaQuarantineSettings.from(jaasAuthentication).securityProtocol()).isEqualTo("SASL_SSL");
    }

    @Test
    void rejectsInvalidServersProtocolSecurityAndTopic() {
        assertInvalid("app.outbox.consumer.quarantine.kafka.bootstrap-servers", "localhost:9092,");
        assertInvalid("app.outbox.consumer.quarantine.kafka.security.protocol", "INVALID");
        assertInvalid("app.outbox.consumer.quarantine.kafka.security-properties.client.id", "unexpected");
        assertInvalid("app.outbox.consumer.quarantine.kafka.security-properties.ssl.truststore.location", " ");
        assertInvalid("app.outbox.consumer.quarantine.kafka.security.protocol", "SASL_SSL");
        assertInvalid("app.outbox.consumer.quarantine.topic", "..");
        assertInvalid("app.outbox.consumer.quarantine.topic", ".");
        assertInvalid("app.outbox.consumer.quarantine.topic", "__internal");
        assertInvalid("app.outbox.consumer.quarantine.topic", "invalid topic");

        var missingMechanism = environment()
                .withProperty("app.outbox.consumer.quarantine.kafka.security.protocol", "SASL_SSL")
                .withProperty("app.outbox.consumer.quarantine.kafka.security-properties.sasl.jaas.config", "test login config");
        assertInvalid(missingMechanism);
        var missingAuthentication = environment()
                .withProperty("app.outbox.consumer.quarantine.kafka.security.protocol", "SASL_SSL")
                .withProperty("app.outbox.consumer.quarantine.kafka.security-properties.sasl.mechanism", "PLAIN");
        assertInvalid(missingAuthentication);
    }

    @Test
    void rejectsInvalidMessageAndRetryBounds() {
        assertInvalid("app.outbox.consumer.quarantine.max-record-bytes", "0");
        assertInvalid("app.outbox.consumer.quarantine.max-record-bytes", "1048589");
        assertInvalid("app.outbox.consumer.quarantine.retry-attempts", "6");
        assertInvalid("app.outbox.consumer.quarantine.request-timeout", "not-a-duration");
        assertInvalid("app.outbox.consumer.quarantine.request-timeout", "0ms");
        assertInvalid("app.outbox.consumer.quarantine.request-timeout", "-1s");
        assertInvalid("app.outbox.consumer.quarantine.request-timeout", "2d");
        assertInvalid("app.outbox.consumer.quarantine.request-timeout", "1ns");
        assertInvalid("app.outbox.consumer.quarantine.request-timeout", "5s");
        assertInvalid("app.outbox.consumer.quarantine.max-block", "6s");
        assertInvalid("app.outbox.consumer.quarantine.delivery-timeout", "6s");
        assertInvalid("app.outbox.consumer.quarantine.retry-initial-backoff", "3s");
    }

    @Test
    void rejectsMissingRequiredPropertiesAndMismatchedTransportSizes() {
        assertInvalid(new MockEnvironment());
        assertInvalid(environment().withProperty("app.outbox.consumer.quarantine.kafka.bootstrap-servers", " "));
        assertInvalid(environment().withProperty("app.outbox.consumer.quarantine.producer-max-request-bytes", "100"));
        assertInvalid(environment().withProperty("app.outbox.consumer.quarantine.broker-max-message-bytes", "100"));
        assertInvalid(environment().withProperty("app.outbox.consumer.quarantine.consumer-max-fetch-bytes", "100"));
        assertInvalid(environment().withProperty("app.outbox.consumer.quarantine.delivery-timeout", "2s"));
    }

    private static MockEnvironment environment() {
        return new MockEnvironment()
                .withProperty("app.outbox.consumer.kafka.bootstrap-servers", "localhost:9092")
                .withProperty("app.outbox.consumer.kafka.security.protocol", "PLAINTEXT")
                .withProperty("app.outbox.consumer.group-id", "notification-created-receipt-v1")
                .withProperty("app.outbox.consumer.source-topic", "notification-events-v1")
                .withProperty("app.outbox.consumer.quarantine.kafka.bootstrap-servers", "localhost:9092")
                .withProperty("app.outbox.consumer.quarantine.kafka.security.protocol", "PLAINTEXT")
                .withProperty("app.outbox.consumer.quarantine.topic", "notification-events-quarantine");
    }

    private static void assertInvalid(String property, String value) {
        assertInvalid(environment().withProperty(property, value));
    }

    private static void assertInvalid(MockEnvironment environment) {
        assertThatThrownBy(() -> KafkaQuarantineSettings.from(environment))
                .isInstanceOf(IllegalArgumentException.class);
    }
}