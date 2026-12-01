package sattya.piseth.crudrestapis.outbox.consumer;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.springframework.core.env.Environment;
import sattya.piseth.crudrestapis.outbox.kafka.KafkaConfigurationSupport;

record KafkaQuarantineSettings(List<String> bootstrapServers, String securityProtocol,
                               Map<String, String> securityProperties, String topic,
                               int maxRecordBytes, int producerMaxRequestBytes,
                               int brokerMaxMessageBytes, int consumerMaxFetchBytes,
                               int requestTimeoutMs, int deliveryTimeoutMs, int maxBlockMs,
                               int maxAttempts, Duration sendTimeout, Duration initialBackoff,
                               Duration maxBackoff) {
    private static final Set<String> FAILURE_CODES = Set.of("INVALID_ENVELOPE", "INVALID_PAYLOAD",
            "UNSUPPORTED_SCHEMA", "UNTRUSTED_SOURCE", "UNAUTHORIZED_TENANT", "EVENT_ID_CONFLICT",
            "RECEIPT_CONSTRAINT");
    private static final String INVALID_CONFIGURATION_MESSAGE =
            "Invalid app.outbox.consumer quarantine configuration; check broker, topic, security, and bounded settings";

    KafkaQuarantineSettings {
        bootstrapServers = List.copyOf(bootstrapServers);
        securityProperties = Map.copyOf(securityProperties);
    }

    @Override
    public String toString() {
        return "KafkaQuarantineSettings[bootstrapServers=" + bootstrapServers + ", securityProtocol="
                + securityProtocol + ", securityProperties=<redacted>, topic=" + topic + ", maxRecordBytes="
                + maxRecordBytes + ", producerMaxRequestBytes=" + producerMaxRequestBytes
                + ", brokerMaxMessageBytes=" + brokerMaxMessageBytes + ", consumerMaxFetchBytes="
                + consumerMaxFetchBytes + ", requestTimeoutMs=" + requestTimeoutMs + ", deliveryTimeoutMs="
                + deliveryTimeoutMs + ", maxBlockMs=" + maxBlockMs + ", maxAttempts=" + maxAttempts
                + ", sendTimeout=" + sendTimeout + ", initialBackoff=" + initialBackoff
                + ", maxBackoff=" + maxBackoff + "]";
    }

    static KafkaQuarantineSettings from(Environment environment) {
        var servers = KafkaConfigurationSupport.bootstrapServers(environment,
                "app.outbox.consumer.quarantine.kafka.bootstrap-servers", INVALID_CONFIGURATION_MESSAGE);
        var security = KafkaConfigurationSupport.securitySettings(environment,
                "app.outbox.consumer.quarantine.kafka.security.protocol",
                "app.outbox.consumer.quarantine.kafka.security-properties", INVALID_CONFIGURATION_MESSAGE);
        var protocol = security.protocol();
        var properties = security.properties();
        var topic = KafkaConfigurationSupport.required(environment,
                "app.outbox.consumer.quarantine.topic", INVALID_CONFIGURATION_MESSAGE);
        if (!KafkaConfigurationSupport.validTopicName(topic)) throw invalid();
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

    KafkaConfigurationSupport.ProducerTuning producerTuning() {
        return new KafkaConfigurationSupport.ProducerTuning(requestTimeoutMs, deliveryTimeoutMs, maxBlockMs,
                producerMaxRequestBytes);
    }

    private static Duration duration(Environment environment, String name, String fallback) {
        return KafkaConfigurationSupport.duration(environment, name, fallback, true,
                INVALID_CONFIGURATION_MESSAGE);
    }

    private static int positiveInt(Environment environment, String name, int fallback) {
        return KafkaConfigurationSupport.positiveInt(environment, name, fallback,
                INVALID_CONFIGURATION_MESSAGE);
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException(INVALID_CONFIGURATION_MESSAGE);
    }
}