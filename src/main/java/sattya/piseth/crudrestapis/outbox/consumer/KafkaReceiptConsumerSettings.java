package sattya.piseth.crudrestapis.outbox.consumer;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;
import org.springframework.boot.context.properties.bind.Bindable;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.convert.DurationStyle;
import org.springframework.core.env.Environment;

record KafkaReceiptConsumerSettings(List<String> bootstrapServers, String securityProtocol,
                                   Map<String, String> securityProperties, String groupId,
                                   String sourceTopic, int maxRecordBytes, int maxPartitionFetchBytes,
                                   int concurrency, int databaseMaxAttempts, Duration databaseInitialBackoff,
                                   Duration databaseMaxBackoff, int maxPollIntervalMs, Duration pollTimeout,
                                   Duration commitTimeout, Duration shutdownTimeout) {
    private static final Pattern TOPIC = Pattern.compile("[a-zA-Z0-9._-]{1,249}");
    private static final Pattern GROUP = Pattern.compile("[a-zA-Z0-9._-]{1,255}");
    private static final Set<String> SECURITY_PROTOCOLS = Set.of("PLAINTEXT", "SSL", "SASL_PLAINTEXT", "SASL_SSL");

    KafkaReceiptConsumerSettings {
        bootstrapServers = List.copyOf(bootstrapServers);
        securityProperties = Map.copyOf(securityProperties);
    }

    static KafkaReceiptConsumerSettings from(Environment environment) {
        var servers = new ArrayList<String>();
        for (var server : required(environment, "app.outbox.consumer.kafka.bootstrap-servers").split(",", -1)) {
            var value = server.trim();
            if (value.isEmpty()) throw invalid();
            servers.add(value);
        }
        var protocol = required(environment, "app.outbox.consumer.kafka.security.protocol")
                .toUpperCase(Locale.ROOT);
        if (!SECURITY_PROTOCOLS.contains(protocol)) throw invalid();
        var properties = Binder.get(environment)
                .bind("app.outbox.consumer.kafka.security-properties", Bindable.mapOf(String.class, String.class))
                .orElse(Map.of());
        for (var property : properties.entrySet()) {
            if (!(property.getKey().startsWith("sasl.") || property.getKey().startsWith("ssl."))
                    || property.getValue() == null || property.getValue().isBlank()) throw invalid();
        }
        if (protocol.startsWith("SASL_") && (!properties.containsKey("sasl.mechanism")
                || !(properties.containsKey("sasl.jaas.config")
                || properties.containsKey("sasl.login.callback.handler.class")))) throw invalid();

        var groupId = required(environment, "app.outbox.consumer.group-id");
        var sourceTopic = required(environment, "app.outbox.consumer.source-topic");
        if (!GROUP.matcher(groupId).matches() || !TOPIC.matcher(sourceTopic).matches()
                || sourceTopic.equals(".") || sourceTopic.equals("..") || sourceTopic.startsWith("__"))
            throw invalid();
        int maxRecordBytes = positiveInt(environment, "app.outbox.consumer.max-record-bytes", 262_144);
        int maxFetchBytes = positiveInt(environment, "app.outbox.consumer.max-partition-fetch-bytes", 1_048_576);
        int concurrency = positiveInt(environment, "app.outbox.consumer.concurrency", 1);
        int databaseMaxAttempts = positiveInt(environment, "app.outbox.consumer.database-retry-attempts", 3);
        if (maxRecordBytes > maxFetchBytes || concurrency > 16 || databaseMaxAttempts > 5) throw invalid();

        var pollTimeout = duration(environment, "app.outbox.consumer.poll-timeout", "1s");
        var commitTimeout = duration(environment, "app.outbox.consumer.commit-timeout", "5s");
        var shutdownTimeout = duration(environment, "app.outbox.consumer.shutdown-timeout", "15s");
        var databaseInitialBackoff = duration(environment, "app.outbox.consumer.database-retry-initial-backoff", "250ms");
        var databaseMaxBackoff = duration(environment, "app.outbox.consumer.database-retry-max-backoff", "2s");
        var maxPollInterval = duration(environment, "app.outbox.consumer.max-poll-interval", "60s");
        long databaseRetryBudgetMs = databaseRetryBudget(databaseMaxAttempts, databaseInitialBackoff, databaseMaxBackoff);
        if (pollTimeout.toMillis() < 1 || commitTimeout.toMillis() < 1 || shutdownTimeout.toMillis() < 1
                || databaseInitialBackoff.compareTo(databaseMaxBackoff) > 0
                || maxPollInterval.toMillis() < databaseMaxAttempts * 5_000L + databaseRetryBudgetMs
                + pollTimeout.toMillis() + commitTimeout.toMillis() + 5_000L) throw invalid();

        return new KafkaReceiptConsumerSettings(servers, protocol, properties, groupId, sourceTopic,
                maxRecordBytes, maxFetchBytes, concurrency, databaseMaxAttempts, databaseInitialBackoff,
                databaseMaxBackoff, Math.toIntExact(maxPollInterval.toMillis()), pollTimeout, commitTimeout,
                shutdownTimeout);
    }

    private static long databaseRetryBudget(int attempts, Duration initial, Duration maximum) {
        long delay = initial.toMillis();
        long total = 0;
        for (int retry = 1; retry < attempts; retry++) {
            total += delay;
            delay = delay >= maximum.toMillis() / 2 ? maximum.toMillis() : delay * 2;
        }
        return total;
    }

    private static int positiveInt(Environment environment, String name, int fallback) {
        int value = environment.getProperty(name, Integer.class, fallback);
        if (value < 1) throw invalid();
        return value;
    }

    private static Duration duration(Environment environment, String name, String fallback) {
        try {
            var value = DurationStyle.detectAndParse(environment.getProperty(name, fallback));
            if (value.isNegative() || value.isZero() || value.compareTo(Duration.ofDays(1)) > 0) throw invalid();
            return value;
        } catch (RuntimeException _) {
            throw invalid();
        }
    }

    private static String required(Environment environment, String name) {
        var value = environment.getProperty(name);
        if (value == null || value.isBlank()) throw invalid();
        return value.trim();
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("Invalid app.outbox.consumer Kafka configuration; check broker, topic, group, and bounded settings");
    }
}