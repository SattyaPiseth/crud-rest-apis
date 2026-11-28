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
    private static final Pattern EVENT_TYPE = Pattern.compile("[a-z][a-z0-9]*(?:[.-][a-z0-9]+)*");
    private static final Pattern TOPIC = Pattern.compile("[a-zA-Z0-9._-]{1,249}");
    private static final Set<String> SECURITY_PROTOCOLS = Set.of("PLAINTEXT", "SSL", "SASL_PLAINTEXT", "SASL_SSL");
    private static final RouteKey NOTIFICATION_CREATED_V1 = new RouteKey("notification.created", 1);

    public KafkaOutboxSettings {
        bootstrapServers = List.copyOf(bootstrapServers);
        securityProperties = Map.copyOf(securityProperties);
        routes = Map.copyOf(routes);
    }

    public static KafkaOutboxSettings from(Environment environment) {
        var serversValue = required(environment, "app.outbox.kafka.bootstrap-servers");
        var servers = new ArrayList<String>();
        for (var server : serversValue.split(",", -1)) {
            var value = server.trim();
            if (value.isEmpty()) throw invalid();
            servers.add(value);
        }

        var protocol = required(environment, "app.outbox.kafka.security.protocol").toUpperCase(java.util.Locale.ROOT);
        if (!SECURITY_PROTOCOLS.contains(protocol)) throw invalid();
        var securityProperties = Binder.get(environment)
                .bind("app.outbox.kafka.security-properties", Bindable.mapOf(String.class, String.class))
                .orElse(Map.of());
        for (var property : securityProperties.entrySet()) {
            if (!(property.getKey().startsWith("sasl.") || property.getKey().startsWith("ssl."))
                    || property.getValue() == null || property.getValue().isBlank()) throw invalid();
        }
        if (protocol.startsWith("SASL_") && (!securityProperties.containsKey("sasl.mechanism")
                || !(securityProperties.containsKey("sasl.jaas.config")
                || securityProperties.containsKey("sasl.login.callback.handler.class")))) throw invalid();

        var configuredRoutes = Binder.get(environment)
                .bind("app.outbox.kafka.routes", Bindable.listOf(Route.class)).orElse(List.of());
        var routes = new LinkedHashMap<RouteKey, String>();
        for (var route : configuredRoutes) {
            if (route == null || route.eventType() == null || !EVENT_TYPE.matcher(route.eventType()).matches()
                    || route.schemaVersion() < 1 || route.topic() == null || !TOPIC.matcher(route.topic()).matches()
                    || route.topic().equals(".") || route.topic().equals("..") || route.topic().startsWith("__"))
                throw invalid();
            if (routes.putIfAbsent(new RouteKey(route.eventType(), route.schemaVersion()), route.topic()) != null)
                throw invalid();
        }
        if (!routes.containsKey(NOTIFICATION_CREATED_V1)) throw invalid();

        int maxRecordBytes = positiveInt(environment, "app.outbox.kafka.max-record-bytes", 262_144);
        int producerMaxRequestBytes = positiveInt(environment, "app.outbox.kafka.producer-max-request-bytes", 1_048_576);
        int brokerMaxMessageBytes = positiveInt(environment, "app.outbox.kafka.broker-max-message-bytes", 1_048_588);
        int consumerMaxFetchBytes = positiveInt(environment, "app.outbox.kafka.consumer-max-fetch-bytes", 1_048_576);
        if (maxRecordBytes > Math.min(producerMaxRequestBytes, Math.min(brokerMaxMessageBytes, consumerMaxFetchBytes)))
            throw invalid();

        var requestTimeout = duration(environment, "app.outbox.kafka.request-timeout", "3s");
        var deliveryTimeout = duration(environment, "app.outbox.kafka.delivery-timeout", "8s");
        var maxBlock = duration(environment, "app.outbox.kafka.max-block", "3s");
        var workerTimeout = duration(environment, "app.outbox.publication-timeout", "10s");
        if (requestTimeout.toMillis() < 1 || deliveryTimeout.toMillis() < requestTimeout.toMillis() + 5
                || maxBlock.toMillis() < 1 || maxBlock.compareTo(workerTimeout) > 0
                || deliveryTimeout.compareTo(workerTimeout) > 0) throw invalid();

        return new KafkaOutboxSettings(servers, protocol, securityProperties, routes,
                maxRecordBytes, producerMaxRequestBytes, brokerMaxMessageBytes, consumerMaxFetchBytes,
                Math.toIntExact(requestTimeout.toMillis()), Math.toIntExact(deliveryTimeout.toMillis()),
                Math.toIntExact(maxBlock.toMillis()));
    }

    public String topicFor(String eventType, int schemaVersion) {
        return routes.get(new RouteKey(eventType, schemaVersion));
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