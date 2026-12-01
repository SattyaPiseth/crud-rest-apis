package sattya.piseth.crudrestapis.outbox.consumer;

import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.mock.env.MockEnvironment;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class OutboxReceiptSettingsTests {
    private static final UUID TENANT = UUID.fromString("b7000000-0000-4000-8000-000000000001");

    @Test
    void rejectsCredentialsInJdbcUrlQueryParametersCaseInsensitively() {
        assertThatThrownBy(() -> settings("jdbc:postgresql://localhost:5432/notifications?user=consumer"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> settings("jdbc:postgresql://localhost:5432/notifications?PASSWORD=secret"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> settings("jdbc:postgresql://localhost:5432/notifications?sslmode=require&PaSsWoRd=secret"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> settings("jdbc:postgresql://localhost:5432/notifications?sslmode=require&USER=consumer"))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void acceptsJdbcUrlWithOrdinaryQueryParameters() {
        assertThatCode(() -> settings("jdbc:postgresql://localhost:5432/notifications?sslmode=require&application_name=consumer"))
                .doesNotThrowAnyException();
    }

    @Test
    void validatesConstructorInputsAndDeduplicatesTenants() {
        assertThatThrownBy(() -> new OutboxReceiptSettings(null, "producer", "consumer",
                "jdbc:postgresql://localhost/notifications", "password"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new OutboxReceiptSettings(List.of(), "producer", "consumer",
                "jdbc:postgresql://localhost/notifications", "password"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new OutboxReceiptSettings(java.util.Collections.nCopies(1001, TENANT),
                "producer", "consumer", "jdbc:postgresql://localhost/notifications", "password"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new OutboxReceiptSettings(java.util.Arrays.asList(TENANT, null), "producer",
                "consumer", "jdbc:postgresql://localhost/notifications", "password"))
                .isInstanceOf(IllegalArgumentException.class);

        var settings = new OutboxReceiptSettings(List.of(TENANT, TENANT), "producer", "consumer",
                "jdbc:postgresql://localhost/notifications", "password");
        assertThat(settings.tenants()).containsExactly(TENANT);
    }

    @Test
    void settingsDiagnosticRedactsDatabaseCredentialsAndTenantIdentifiers() {
        var settings = new OutboxReceiptSettings(List.of(TENANT), "receipt-producer", "receipt-consumer",
                "jdbc:postgresql://db.internal/notifications", "database-password-sentinel");

        assertThat(settings.toString())
                .contains("tenantCount=1", "producerId=receipt-producer", "jdbcUrl=<redacted>", "password=<redacted>")
                .doesNotContain("database-password-sentinel", "db.internal", TENANT.toString());
    }

    @Test
    void rejectsInvalidIdentityDatabaseUrlAndPasswordValues() {
        assertInvalid("-producer", "consumer", "jdbc:postgresql://localhost/notifications", "password");
        assertInvalid("producer", "c".repeat(101), "jdbc:postgresql://localhost/notifications", "password");
        assertInvalid("producer", "consumer", "jdbc:mysql://localhost/notifications", "password");
        assertInvalid("producer", "consumer", "jdbc:postgresql://user@localhost/notifications", "password");
        assertInvalid("producer", "consumer", "jdbc:postgresql://[::1", "password");
        assertInvalid("producer", "consumer", "jdbc:postgresql://localhost/notifications", " ");
        assertThatThrownBy(() -> new OutboxReceiptSettings(List.of(TENANT), null, "consumer",
                "jdbc:postgresql://localhost/notifications", "password"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new OutboxReceiptSettings(List.of(TENANT), "producer", null,
                "jdbc:postgresql://localhost/notifications", "password"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new OutboxReceiptSettings(List.of(TENANT), "producer", "consumer",
                null, "password")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new OutboxReceiptSettings(List.of(TENANT), "producer", "consumer",
                "jdbc:postgresql://localhost/notifications", null))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void bindsReceiptSettingsAndFailsClosedOnMissingOrMalformedProperties() {
        var environment = new MockEnvironment()
                .withProperty("app.outbox.consumer.tenants[0]", TENANT.toString())
                .withProperty("app.outbox.consumer.producer-id", " producer ")
                .withProperty("app.outbox.consumer.consumer-name", " receipt-consumer ")
                .withProperty("app.outbox.consumer.jdbc-url", "jdbc:postgresql://localhost/notifications")
                .withProperty("app.outbox.consumer.password", " password ");
        var settings = OutboxReceiptSettings.from(environment);
        assertThat(settings.producerId()).isEqualTo("producer");
        assertThat(settings.consumerName()).isEqualTo("receipt-consumer");
        assertThat(settings.password()).isEqualTo(" password ");

        assertThatThrownBy(() -> OutboxReceiptSettings.from(new MockEnvironment()))
                .isInstanceOf(IllegalArgumentException.class);
        environment.withProperty("app.outbox.consumer.tenants[0]", "not-a-uuid");
        assertThatThrownBy(() -> OutboxReceiptSettings.from(environment))
                .isInstanceOf(IllegalArgumentException.class);
        environment.withProperty("app.outbox.consumer.tenants[0]", TENANT.toString())
                .withProperty("app.outbox.consumer.password", " ");
        assertThatThrownBy(() -> OutboxReceiptSettings.from(environment))
                .isInstanceOf(IllegalArgumentException.class);
        var missingPassword = new MockEnvironment()
                .withProperty("app.outbox.consumer.tenants[0]", TENANT.toString())
                .withProperty("app.outbox.consumer.producer-id", "producer")
                .withProperty("app.outbox.consumer.consumer-name", "receipt-consumer")
                .withProperty("app.outbox.consumer.jdbc-url", "jdbc:postgresql://localhost/notifications");
        assertThatThrownBy(() -> OutboxReceiptSettings.from(missingPassword))
                .isInstanceOf(IllegalArgumentException.class);
        environment.withProperty("app.outbox.consumer.password", "secret")
                .withProperty("app.outbox.consumer.producer-id", " ");
        assertThatThrownBy(() -> OutboxReceiptSettings.from(environment))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private static OutboxReceiptSettings settings(String jdbcUrl) {
        return new OutboxReceiptSettings(List.of(TENANT), "notification-service",
                "notification-created-receipt-v1", jdbcUrl, "test-password");
    }

    private static void assertInvalid(String producerId, String consumerName, String jdbcUrl, String password) {
        assertThatThrownBy(() -> new OutboxReceiptSettings(List.of(TENANT), producerId, consumerName,
                jdbcUrl, password)).isInstanceOf(IllegalArgumentException.class);
    }
}