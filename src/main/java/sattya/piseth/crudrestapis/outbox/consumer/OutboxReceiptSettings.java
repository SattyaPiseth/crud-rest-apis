package sattya.piseth.crudrestapis.outbox.consumer;

import java.net.URI;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.UUID;
import java.util.regex.Pattern;
import org.springframework.boot.context.properties.bind.Bindable;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.core.env.Environment;

record OutboxReceiptSettings(List<UUID> tenants, String producerId, String consumerName,
                            String jdbcUrl, String password) {
    private static final Pattern IDENTITY = Pattern.compile("[A-Za-z0-9][A-Za-z0-9._:-]{0,99}");

    OutboxReceiptSettings {
        if (tenants == null || tenants.isEmpty() || tenants.size() > 1000
                || tenants.stream().anyMatch(java.util.Objects::isNull)) throw invalid();
        tenants = List.copyOf(new LinkedHashSet<>(tenants));
        if (producerId == null || !IDENTITY.matcher(producerId).matches()
                || consumerName == null || !IDENTITY.matcher(consumerName).matches()
                || jdbcUrl == null || !jdbcUrl.startsWith("jdbc:postgresql://")
                || password == null || password.isBlank()) throw invalid();
        validateJdbcUrl(jdbcUrl);
    }

    @Override
    public String toString() {
        return "OutboxReceiptSettings[tenantCount=" + tenants.size() + ", producerId=" + producerId
                + ", consumerName=" + consumerName + ", jdbcUrl=<redacted>, password=<redacted>]";
    }

    static OutboxReceiptSettings from(Environment environment) {
        var binder = Binder.get(environment);
        try {
            var tenants = binder.bind("app.outbox.consumer.tenants", Bindable.listOf(UUID.class)).orElse(List.of());
            return new OutboxReceiptSettings(tenants, required(environment, "app.outbox.consumer.producer-id"),
                    required(environment, "app.outbox.consumer.consumer-name"),
                    required(environment, "app.outbox.consumer.jdbc-url"),
                    secret(environment, "app.outbox.consumer.password"));
        } catch (RuntimeException _) {
            throw invalid();
        }
    }

    private static void validateJdbcUrl(String jdbcUrl) {
        try {
            var uri = URI.create(jdbcUrl.substring("jdbc:".length()));
            var lower = jdbcUrl.toLowerCase(Locale.ROOT);
            if (uri.getUserInfo() != null || containsCredentialQueryParameter(lower)) throw invalid();
        } catch (RuntimeException _) {
            throw invalid();
        }
    }

    private static boolean containsCredentialQueryParameter(String lowerJdbcUrl) {
        return lowerJdbcUrl.contains("?user=") || lowerJdbcUrl.contains("&user=")
                || lowerJdbcUrl.contains("?password=") || lowerJdbcUrl.contains("&password=");
    }

    private static String required(Environment environment, String name) {
        var value = environment.getProperty(name);
        if (value == null || value.isBlank()) throw invalid();
        return value.trim();
    }

    private static String secret(Environment environment, String name) {
        var value = environment.getProperty(name);
        if (value == null || value.isBlank()) throw invalid();
        return value;
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("Invalid app.outbox.consumer configuration; check tenant, role, and database settings");
    }
}