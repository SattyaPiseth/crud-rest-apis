package sattya.piseth.crudrestapis.outbox.consumer;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;
import org.springframework.core.env.Environment;
import sattya.piseth.crudrestapis.outbox.kafka.KafkaConfigurationSupport;

record KafkaReceiptConsumerSettings(List<String> bootstrapServers, String securityProtocol,
                                   Map<String, String> securityProperties, String groupId,
                                   String sourceTopic, int maxRecordBytes, int maxPartitionFetchBytes,
                                   int concurrency, int databaseMaxAttempts, Duration databaseInitialBackoff,
                                   Duration databaseMaxBackoff, int maxPollIntervalMs, Duration pollTimeout,
                                   Duration commitTimeout, Duration shutdownTimeout) {
    private static final Pattern GROUP = Pattern.compile("[a-zA-Z0-9._-]{1,255}");
    private static final String INVALID_CONFIGURATION_MESSAGE =
            "Invalid app.outbox.consumer Kafka configuration; check broker, topic, group, and bounded settings";

    KafkaReceiptConsumerSettings {
        bootstrapServers = List.copyOf(bootstrapServers);
        securityProperties = Map.copyOf(securityProperties);
    }

    @Override
    public String toString() {
        return "KafkaReceiptConsumerSettings[bootstrapServers=" + bootstrapServers + ", securityProtocol="
                + securityProtocol + ", securityProperties=<redacted>, groupId=" + groupId + ", sourceTopic="
                + sourceTopic + ", maxRecordBytes=" + maxRecordBytes + ", maxPartitionFetchBytes="
                + maxPartitionFetchBytes + ", concurrency=" + concurrency + ", databaseMaxAttempts="
                + databaseMaxAttempts + ", databaseInitialBackoff=" + databaseInitialBackoff
                + ", databaseMaxBackoff=" + databaseMaxBackoff + ", maxPollIntervalMs=" + maxPollIntervalMs
                + ", pollTimeout=" + pollTimeout + ", commitTimeout=" + commitTimeout
                + ", shutdownTimeout=" + shutdownTimeout + "]";
    }

    static KafkaReceiptConsumerSettings from(Environment environment) {
        var servers = KafkaConfigurationSupport.bootstrapServers(environment,
                "app.outbox.consumer.kafka.bootstrap-servers", INVALID_CONFIGURATION_MESSAGE);
        var security = KafkaConfigurationSupport.securitySettings(environment,
                "app.outbox.consumer.kafka.security.protocol",
                "app.outbox.consumer.kafka.security-properties", INVALID_CONFIGURATION_MESSAGE);
        var protocol = security.protocol();
        var properties = security.properties();

        var groupId = KafkaConfigurationSupport.required(environment,
                "app.outbox.consumer.group-id", INVALID_CONFIGURATION_MESSAGE);
        var sourceTopic = KafkaConfigurationSupport.required(environment,
                "app.outbox.consumer.source-topic", INVALID_CONFIGURATION_MESSAGE);
        if (!GROUP.matcher(groupId).matches() || !KafkaConfigurationSupport.validTopicName(sourceTopic))
            throw invalid();
        int maxRecordBytes = KafkaConfigurationSupport.positiveInt(environment,
                "app.outbox.consumer.max-record-bytes", 262_144, INVALID_CONFIGURATION_MESSAGE);
        int maxFetchBytes = KafkaConfigurationSupport.positiveInt(environment,
                "app.outbox.consumer.max-partition-fetch-bytes", 1_048_576, INVALID_CONFIGURATION_MESSAGE);
        int concurrency = KafkaConfigurationSupport.positiveInt(environment,
                "app.outbox.consumer.concurrency", 1, INVALID_CONFIGURATION_MESSAGE);
        int databaseMaxAttempts = KafkaConfigurationSupport.positiveInt(environment,
                "app.outbox.consumer.database-retry-attempts", 3, INVALID_CONFIGURATION_MESSAGE);
        if (maxRecordBytes > maxFetchBytes || concurrency > 16 || databaseMaxAttempts > 5) throw invalid();

        var pollTimeout = duration(environment, "app.outbox.consumer.poll-timeout", "1s");
        var commitTimeout = duration(environment, "app.outbox.consumer.commit-timeout", "5s");
        var shutdownTimeout = duration(environment, "app.outbox.consumer.shutdown-timeout", "15s");
        var databaseInitialBackoff = duration(environment,
                "app.outbox.consumer.database-retry-initial-backoff", "250ms");
        var databaseMaxBackoff = duration(environment,
                "app.outbox.consumer.database-retry-max-backoff", "2s");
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

    private static Duration duration(Environment environment, String name, String fallback) {
        return KafkaConfigurationSupport.duration(environment, name, fallback, false,
                INVALID_CONFIGURATION_MESSAGE);
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException(INVALID_CONFIGURATION_MESSAGE);
    }
}