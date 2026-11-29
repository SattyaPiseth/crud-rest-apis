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

record KafkaQuarantineSettings(List<String> bootstrapServers, String securityProtocol,
                               Map<String, String> securityProperties, String topic,
                               int maxRecordBytes, int producerMaxRequestBytes,
                               int brokerMaxMessageBytes, int consumerMaxFetchBytes,
                               int requestTimeoutMs, int deliveryTimeoutMs, int maxBlockMs,
                               int maxAttempts, Duration sendTimeout, Duration initialBackoff,
                               Duration maxBackoff) {
    private static final Pattern TOPIC_PATTERN = Pattern.compile("[a-zA-Z0-9._-]{1,249}");
    private static final Set<String> SECURITY_PROTOCOLS = Set.of("PLAINTEXT", "SSL", "SASL_PLAINTEXT", "SASL_SSL");
    private static final Set<String> FAILURE_CODES = Set.of("INVALID_ENVELOPE", "INVALID_PAYLOAD",
            "UNSUPPORTED_SCHEMA", "UNTRUSTED_SOURCE", "UNAUTHORIZED_TENANT", "EVENT_ID_CONFLICT",
            "RECEIPT_CONSTRAINT");

    KafkaQuarantineSettings {
        bootstrapServers = List.copyOf(bootstrapServers);
        securityProperties = Map.copyOf(securityProperties);
    }

    static KafkaQuarantineSettings from(Environment environment) {
        var servers = bootstrapServers(environment);
        var protocol = securityProtocol(environment);
        var properties = securityProperties(environment, protocol);
        var topic = topic(environment);
        int maxRecordBytes = positiveInt(environment, "app.outbox.consumer.quarantine.max-record-bytes", 524_288);
        int producerMaxRequestBytes = positiveInt(environment,
                "app.outbox.consumer.quarantine.producer-max-request-bytes", 1_048_576);
        int brokerMaxMessageBytes = positiveInt(environment,
                "app.outbox.consumer.quarantine.broker-max-message-bytes", 1_048_588);
        int consumerMaxFetchBytes = positiveInt(environment,
                "app.outbox.consumer.quarantine.consumer-max-fetch-bytes", 1_048_576);
        validateRecordSizes(maxRecordBytes, producerMaxRequestBytes, brokerMaxMessageBytes, consumerMaxFetchBytes);
        int maxAttempts = positiveInt(environment, "app.outbox.consumer.quarantine.retry-attempts", 3);
        validateMaxAttempts(maxAttempts);
        var requestTimeout = duration(environment, "app.outbox.consumer.quarantine.request-timeout", "2s");
        var deliveryTimeout = duration(environment, "app.outbox.consumer.quarantine.delivery-timeout", "4s");
        var maxBlock = duration(environment, "app.outbox.consumer.quarantine.max-block", "1s");
        var sendTimeout = duration(environment, "app.outbox.consumer.quarantine.send-timeout", "5s");
        var initialBackoff = duration(environment, "app.outbox.consumer.quarantine.retry-initial-backoff", "250ms");
        var maxBackoff = duration(environment, "app.outbox.consumer.quarantine.retry-max-backoff", "2s");
        validateTiming(requestTimeout, deliveryTimeout, maxBlock, sendTimeout, initialBackoff, maxBackoff);
        return new KafkaQuarantineSettings(servers, protocol, properties, topic, maxRecordBytes,
                producerMaxRequestBytes, brokerMaxMessageBytes, consumerMaxFetchBytes,
                Math.toIntExact(requestTimeout.toMillis()), Math.toIntExact(deliveryTimeout.toMillis()),
                Math.toIntExact(maxBlock.toMillis()), maxAttempts, sendTimeout, initialBackoff, maxBackoff);
    }

    private static List<String> bootstrapServers(Environment environment) {
        var servers = new ArrayList<String>();
        for (var server : required(environment, "app.outbox.consumer.quarantine.kafka.bootstrap-servers").split(",", -1)) {
            var value = server.trim();
            if (value.isEmpty()) throw invalid();
            servers.add(value);
        }
        return servers;
    }

    private static String securityProtocol(Environment environment) {
        var protocol = required(environment, "app.outbox.consumer.quarantine.kafka.security.protocol")
                .toUpperCase(Locale.ROOT);
        if (!SECURITY_PROTOCOLS.contains(protocol)) throw invalid();
        return protocol;
    }

    private static Map<String, String> securityProperties(Environment environment, String protocol) {
        var boundProperties = Binder.get(environment).bind("app.outbox.consumer.quarantine.kafka.security-properties",
                Bindable.mapOf(String.class, String.class)).orElse(Map.of());
        Map<String, String> properties = boundProperties == null ? Map.of() : boundProperties;
        for (var property : properties.entrySet()) {
            if (!validSecurityProperty(property)) throw invalid();
        }
        if (protocol.startsWith("SASL_")) validateSaslAuthentication(properties);
        return properties;
    }

    private static boolean validSecurityProperty(Map.Entry<String, String> property) {
        return (property.getKey().startsWith("sasl.") || property.getKey().startsWith("ssl."))
                && property.getValue() != null && !property.getValue().isBlank();
    }

    private static void validateSaslAuthentication(Map<String, String> properties) {
        if (!properties.containsKey("sasl.mechanism") || !hasSaslCredentials(properties)) throw invalid();
    }

    private static boolean hasSaslCredentials(Map<String, String> properties) {
        return properties.containsKey("sasl.jaas.config")
                || properties.containsKey("sasl.login.callback.handler.class");
    }

    private static String topic(Environment environment) {
        var topic = required(environment, "app.outbox.consumer.quarantine.topic");
        if (!TOPIC_PATTERN.matcher(topic).matches() || topic.equals(".") || topic.equals("..")
                || topic.startsWith("__")) throw invalid();
        return topic;
    }

    private static void validateRecordSizes(int maxRecordBytes, int producerMaxRequestBytes,
                                            int brokerMaxMessageBytes, int consumerMaxFetchBytes) {
        if (maxRecordBytes > Math.min(producerMaxRequestBytes,
                Math.min(brokerMaxMessageBytes, consumerMaxFetchBytes))) throw invalid();
    }

    private static void validateMaxAttempts(int maxAttempts) {
        if (maxAttempts > 5) throw invalid();
    }

    private static void validateTiming(Duration requestTimeout, Duration deliveryTimeout, Duration maxBlock,
                                       Duration sendTimeout, Duration initialBackoff, Duration maxBackoff) {
        if (deliveryTimeout.toMillis() < requestTimeout.toMillis() + 5
                || maxBlock.compareTo(sendTimeout) > 0 || deliveryTimeout.compareTo(sendTimeout) > 0
                || initialBackoff.compareTo(maxBackoff) > 0) throw invalid();
    }

    long retryBudgetMs() {
        long delay = initialBackoff.toMillis();
        long total = 0;
        for (int retry = 1; retry < maxAttempts; retry++) {
            total += delay;
            delay = delay >= maxBackoff.toMillis() / 2 ? maxBackoff.toMillis() : delay * 2;
        }
        return total;
    }

    boolean acceptsFailureCode(String code) {
        return code != null && FAILURE_CODES.contains(code);
    }

    private static int positiveInt(Environment environment, String name, int fallback) {
        int value = environment.getProperty(name, Integer.class, fallback);
        if (value < 1) throw invalid();
        return value;
    }

    private static Duration duration(Environment environment, String name, String fallback) {
        try {
            var value = DurationStyle.detectAndParse(environment.getProperty(name, fallback));
            if (value.isNegative() || value.isZero() || value.toMillis() < 1
                    || value.compareTo(Duration.ofDays(1)) > 0) throw invalid();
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
        return new IllegalArgumentException("Invalid app.outbox.consumer quarantine configuration; check broker, topic, security, and bounded settings");
    }
}