package sattya.piseth.crudrestapis.outbox.consumer;

import org.junit.jupiter.api.Test;
import org.springframework.mock.env.MockEnvironment;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class KafkaReceiptConsumerSettingsTests {
    @Test
    void acceptsBoundedDefaultsAndSaslConfiguration() {
        var defaults = KafkaReceiptConsumerSettings.from(environment());
        assertThat(defaults.bootstrapServers()).containsExactly("localhost:9092");
        assertThat(defaults.concurrency()).isEqualTo(1);
        assertThat(defaults.databaseMaxAttempts()).isEqualTo(3);

        var secured = environment()
                .withProperty("app.outbox.consumer.kafka.bootstrap-servers", " localhost:9092, broker:9092 ")
                .withProperty("app.outbox.consumer.kafka.security.protocol", "sasl_ssl")
                .withProperty("app.outbox.consumer.kafka.security-properties.sasl.mechanism", "PLAIN")
                .withProperty("app.outbox.consumer.kafka.security-properties.sasl.jaas.config", "test login config")
                .withProperty("app.outbox.consumer.kafka.security-properties.ssl.truststore.location", "truststore.jks");
        var settings = KafkaReceiptConsumerSettings.from(secured);
        assertThat(settings.bootstrapServers()).containsExactly("localhost:9092", "broker:9092");
        assertThat(settings.securityProtocol()).isEqualTo("SASL_SSL");
        assertThat(settings.securityProperties()).containsEntry("sasl.mechanism", "PLAIN");

        var callbackAuthentication = environment()
                .withProperty("app.outbox.consumer.kafka.security.protocol", "SASL_SSL")
                .withProperty("app.outbox.consumer.kafka.security-properties.sasl.mechanism", "PLAIN")
                .withProperty("app.outbox.consumer.kafka.security-properties.sasl.login.callback.handler.class", "example.LoginHandler");
        assertThat(KafkaReceiptConsumerSettings.from(callbackAuthentication).securityProtocol()).isEqualTo("SASL_SSL");
    }

    @Test
    void settingsDiagnosticRedactsSecurityProperties() {
        var secured = environment()
                .withProperty("app.outbox.consumer.kafka.security.protocol", "SASL_SSL")
                .withProperty("app.outbox.consumer.kafka.security-properties.sasl.mechanism", "SCRAM-SHA-512")
                .withProperty("app.outbox.consumer.kafka.security-properties.sasl.jaas.config", "jaas-sentinel")
                .withProperty("app.outbox.consumer.kafka.security-properties.ssl.truststore.password", "tls-sentinel");

        assertThat(KafkaReceiptConsumerSettings.from(secured).toString())
                .contains("groupId=notification-created-receipt-v1", "securityProperties=<redacted>")
                .doesNotContain("jaas-sentinel", "tls-sentinel");
    }

    @Test
    void rejectsEmptyServersUnsupportedProtocolsAndInvalidSecurityProperties() {
        assertInvalid("app.outbox.consumer.kafka.bootstrap-servers", "localhost:9092,");
        assertInvalid("app.outbox.consumer.kafka.security.protocol", "BROKER_AUTH");
        assertInvalid("app.outbox.consumer.kafka.security-properties.client.id", "unexpected");
        assertInvalid("app.outbox.consumer.kafka.security-properties.ssl.truststore.location", " ");
        assertInvalid("app.outbox.consumer.kafka.security.protocol", "SASL_SSL");

        var missingMechanism = environment()
                .withProperty("app.outbox.consumer.kafka.security.protocol", "SASL_SSL")
                .withProperty("app.outbox.consumer.kafka.security-properties.sasl.jaas.config", "test login config");
        assertInvalid(missingMechanism);
        var missingAuthentication = environment()
                .withProperty("app.outbox.consumer.kafka.security.protocol", "SASL_SSL")
                .withProperty("app.outbox.consumer.kafka.security-properties.sasl.mechanism", "PLAIN");
        assertInvalid(missingAuthentication);
    }

    @Test
    void rejectsInvalidGroupTopicAndSizeOrConcurrencyLimits() {
        assertInvalid("app.outbox.consumer.group-id", "invalid group");
        assertInvalid("app.outbox.consumer.source-topic", "..");
        assertInvalid("app.outbox.consumer.source-topic", ".");
        assertInvalid("app.outbox.consumer.source-topic", "__internal");
        assertInvalid("app.outbox.consumer.source-topic", "invalid topic");
        assertInvalid("app.outbox.consumer.max-record-bytes", "0");
        assertInvalid("app.outbox.consumer.max-record-bytes", "1048577");
        assertInvalid("app.outbox.consumer.concurrency", "17");
        assertInvalid("app.outbox.consumer.database-retry-attempts", "6");
    }

    @Test
    void rejectsInvalidDurationsBackoffOrderingAndInsufficientPollBudget() {
        assertInvalid("app.outbox.consumer.poll-timeout", "not-a-duration");
        assertInvalid("app.outbox.consumer.poll-timeout", "0ms");
        assertInvalid("app.outbox.consumer.poll-timeout", "-1s");
        assertInvalid("app.outbox.consumer.poll-timeout", "2d");
        assertInvalid("app.outbox.consumer.poll-timeout", "1ns");
        assertInvalid("app.outbox.consumer.commit-timeout", "1ns");
        assertInvalid("app.outbox.consumer.shutdown-timeout", "1ns");
        assertInvalid("app.outbox.consumer.database-retry-initial-backoff", "3s");
        assertInvalid("app.outbox.consumer.max-poll-interval", "20s");
        assertInvalid("app.outbox.consumer.group-id", " ");
    }

    @Test
    void computesRetryBudgetWithBackoffCapAndRejectsMissingRequiredProperties() {
        var settings = KafkaReceiptConsumerSettings.from(environment()
                .withProperty("app.outbox.consumer.database-retry-attempts", "5")
                .withProperty("app.outbox.consumer.database-retry-initial-backoff", "2s")
                .withProperty("app.outbox.consumer.database-retry-max-backoff", "2s"));
        assertThat(settings.databaseMaxAttempts()).isEqualTo(5);

        assertInvalid(new MockEnvironment()
                .withProperty("app.outbox.consumer.kafka.bootstrap-servers", "localhost:9092")
                .withProperty("app.outbox.consumer.kafka.security.protocol", "PLAINTEXT")
                .withProperty("app.outbox.consumer.group-id", "group"));
        assertInvalid("app.outbox.consumer.kafka.bootstrap-servers", " ");
    }

    private static MockEnvironment environment() {
        return new MockEnvironment()
                .withProperty("app.outbox.consumer.kafka.bootstrap-servers", "localhost:9092")
                .withProperty("app.outbox.consumer.kafka.security.protocol", "PLAINTEXT")
                .withProperty("app.outbox.consumer.group-id", "notification-created-receipt-v1")
                .withProperty("app.outbox.consumer.source-topic", "notification-events-v1");
    }

    private static void assertInvalid(String property, String value) {
        assertInvalid(environment().withProperty(property, value));
    }

    private static void assertInvalid(MockEnvironment environment) {
        assertThatThrownBy(() -> KafkaReceiptConsumerSettings.from(environment))
                .isInstanceOf(IllegalArgumentException.class);
    }
}