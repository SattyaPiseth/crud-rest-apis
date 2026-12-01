package sattya.piseth.crudrestapis.outbox.kafka;

import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;
import org.springframework.boot.context.properties.bind.Bindable;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.convert.DurationStyle;
import org.springframework.core.env.Environment;

public record KafkaOutboxSettings(List<String> bootstrapServers, String securityProtocol,
                                  Map<String, String> securityProperties,
                                  Map<RouteKey, String> routes, int maxRecordBytes,
                                  int producerMaxRequestBytes, int brokerMaxMessageBytes,
                                  int consumerMaxFetchBytes, int requestTimeoutMs,
                                  int deliveryTimeoutMs, int maxBlockMs) {
    private static final int MAX_EVENT_TYPE_LENGTH = 100;
    private static final Pattern TOPIC = Pattern.compile("[a-zA-Z0-9._-]{1,249}");
    private static final Set<String> SECURITY_PROTOCOLS = Set.of("PLAINTEXT", "SSL", "SASL_PLAINTEXT", "SASL_SSL");
    private static final RouteKey NOTIFICATION_CREATED_V1 = new RouteKey("notification.created", 1);

    public KafkaOutboxSettings {
        bootstrapServers = List.copyOf(bootstrapServers);
        securityProperties = Map.copyOf(securityProperties);
        routes = Map.copyOf(routes);
    }

    @Override
    public String toString() {
        return "KafkaOutboxSettings[bootstrapServers=" + bootstrapServers + ", securityProtocol=" + securityProtocol
                + ", securityProperties=<redacted>, routes=" + routes + ", maxRecordBytes=" + maxRecordBytes
                + ", producerMaxRequestBytes=" + producerMaxRequestBytes + ", brokerMaxMessageBytes="
                + brokerMaxMessageBytes + ", consumerMaxFetchBytes=" + consumerMaxFetchBytes
                + ", requestTimeoutMs=" + requestTimeoutMs + ", deliveryTimeoutMs=" + deliveryTimeoutMs
                + ", maxBlockMs=" + maxBlockMs + "]";
    }

    public static KafkaOutboxSettings from(Environment environment) {
        var servers = bootstrapServers(environment);
        var protocol = securityProtocol(environment);
        var securityProperties = securityProperties(environment, protocol);
        var routes = routes(environment);
        int maxRecordBytes = positiveInt(environment, "app.outbox.kafka.max-record-bytes", 262_144);
        int producerMaxRequestBytes = positiveInt(environment, "app.outbox.kafka.producer-max-request-bytes", 1_048_576);
        int brokerMaxMessageBytes = positiveInt(environment, "app.outbox.kafka.broker-max-message-bytes", 1_048_588);
        int consumerMaxFetchBytes = positiveInt(environment, "app.outbox.kafka.consumer-max-fetch-bytes", 1_048_576);
        validateRecordLimits(maxRecordBytes, producerMaxRequestBytes, brokerMaxMessageBytes, consumerMaxFetchBytes);

        var requestTimeout = duration(environment, "app.outbox.kafka.request-timeout", "3s");
        var deliveryTimeout = duration(environment, "app.outbox.kafka.delivery-timeout", "8s");
        var maxBlock = duration(environment, "app.outbox.kafka.max-block", "3s");
        var workerTimeout = duration(environment, "app.outbox.publication-timeout", "10s");
        validateTimeouts(requestTimeout, deliveryTimeout, maxBlock, workerTimeout);

        return new KafkaOutboxSettings(servers, protocol, securityProperties, routes,
                maxRecordBytes, producerMaxRequestBytes, brokerMaxMessageBytes, consumerMaxFetchBytes,
                Math.toIntExact(requestTimeout.toMillis()), Math.toIntExact(deliveryTimeout.toMillis()),
                Math.toIntExact(maxBlock.toMillis()));
    }

    private static List<String> bootstrapServers(Environment environment) {
        var servers = new ArrayList<String>();
        for (var server : required(environment, "app.outbox.kafka.bootstrap-servers").split(",", -1)) {
            var value = server.trim();
            if (value.isEmpty()) throw invalid();
            servers.add(value);
        }
        return servers;
    }

    private static String securityProtocol(Environment environment) {
        var protocol = required(environment, "app.outbox.kafka.security.protocol")
                .toUpperCase(java.util.Locale.ROOT);
        if (!SECURITY_PROTOCOLS.contains(protocol)) throw invalid();
        return protocol;
    }

    private static Map<String, String> securityProperties(Environment environment, String protocol) {
        var boundProperties = Binder.get(environment)
                .bind("app.outbox.kafka.security-properties", Bindable.mapOf(String.class, String.class))
                .orElse(Map.of());
        Map<String, String> properties = boundProperties == null ? Map.of() : boundProperties;
        if (properties.entrySet().stream().anyMatch(property -> !validSecurityProperty(property))) throw invalid();
        if (protocol.startsWith("SASL_") && !hasSaslAuthentication(properties)) throw invalid();
        return properties;
    }

    private static boolean validSecurityProperty(Map.Entry<String, String> property) {
        var key = property.getKey();
        return (key.startsWith("sasl.") || key.startsWith("ssl."))
                && property.getValue() != null && !property.getValue().isBlank();
    }

    private static boolean hasSaslAuthentication(Map<String, String> properties) {
        return properties.containsKey("sasl.mechanism")
                && (properties.containsKey("sasl.jaas.config")
                || properties.containsKey("sasl.login.callback.handler.class"));
    }

    private static Map<RouteKey, String> routes(Environment environment) {
        var configuredRoutes = Binder.get(environment)
                .bind("app.outbox.kafka.routes", Bindable.listOf(Route.class)).orElse(List.of());
        var routes = new LinkedHashMap<RouteKey, String>();
        for (var route : configuredRoutes) {
            if (!validRoute(route)) throw invalid();
            if (routes.putIfAbsent(new RouteKey(route.eventType(), route.schemaVersion()), route.topic()) != null)
                throw invalid();
        }
        if (!routes.containsKey(NOTIFICATION_CREATED_V1)) throw invalid();
        return routes;
    }

    private static boolean validRoute(Route route) {
        return route != null && validEventType(route.eventType()) && route.schemaVersion() >= 1
                && validTopic(route.topic());
    }

    private static boolean validEventType(String eventType) {
        if (eventType == null || eventType.isEmpty() || eventType.length() > MAX_EVENT_TYPE_LENGTH
                || !isLowercaseLetter(eventType.charAt(0))) return false;
        boolean afterSeparator = false;
        for (int index = 1; index < eventType.length(); index++) {
            char character = eventType.charAt(index);
            if (isLowercaseLetter(character) || isDigit(character)) {
                afterSeparator = false;
            } else if ((character == '.' || character == '-') && !afterSeparator) {
                afterSeparator = true;
            } else {
                return false;
            }
        }
        return !afterSeparator;
    }

    private static boolean isLowercaseLetter(char character) {
        return character >= 'a' && character <= 'z';
    }

    private static boolean isDigit(char character) {
        return character >= '0' && character <= '9';
    }

    private static boolean validTopic(String topic) {
        return topic != null && TOPIC.matcher(topic).matches() && !topic.equals(".") && !topic.equals("..")
                && !topic.startsWith("__");
    }

    private static void validateRecordLimits(int maxRecordBytes, int producerMaxRequestBytes,
                                             int brokerMaxMessageBytes, int consumerMaxFetchBytes) {
        if (maxRecordBytes > Math.min(producerMaxRequestBytes, Math.min(brokerMaxMessageBytes, consumerMaxFetchBytes)))
            throw invalid();
    }

    private static void validateTimeouts(Duration requestTimeout, Duration deliveryTimeout,
                                         Duration maxBlock, Duration workerTimeout) {
        if (requestTimeout.toMillis() < 1 || deliveryTimeout.toMillis() < requestTimeout.toMillis() + 5
                || maxBlock.toMillis() < 1 || maxBlock.compareTo(workerTimeout) > 0
                || deliveryTimeout.compareTo(workerTimeout) > 0) throw invalid();
    }

    public String topicFor(String eventType, int schemaVersion) {
        return routes.get(new RouteKey(eventType, schemaVersion));
    }

    KafkaConfigurationSupport.ProducerTuning producerTuning() {
        return new KafkaConfigurationSupport.ProducerTuning(requestTimeoutMs, deliveryTimeoutMs, maxBlockMs,
                producerMaxRequestBytes);
    }

    private static int positiveInt(Environment environment, String name, int fallback) {
        int value = environment.getProperty(name, Integer.class, fallback);
        if (value < 1) throw invalid();
        return value;
    }

    private static Duration duration(Environment environment, String name, String fallback) {
        var value = environment.getProperty(name, fallback);
        try {
            var duration = DurationStyle.detectAndParse(value);
            if (duration.isNegative() || duration.isZero() || duration.compareTo(Duration.ofDays(1)) > 0)
                throw invalid();
            return duration;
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
        return new IllegalArgumentException("Invalid app.outbox.kafka configuration; check broker, security, routes, and bounded limits");
    }

    public record Route(String eventType, int schemaVersion, String topic) {}
    public record RouteKey(String eventType, int schemaVersion) {}
}