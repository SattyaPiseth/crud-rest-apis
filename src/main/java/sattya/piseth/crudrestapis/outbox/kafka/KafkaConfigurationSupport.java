package sattya.piseth.crudrestapis.outbox.kafka;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.boot.context.properties.bind.Bindable;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.convert.DurationStyle;
import org.springframework.core.env.Environment;

public final class KafkaConfigurationSupport {
    private static final Pattern TOPIC_PATTERN = Pattern.compile("[a-zA-Z0-9._-]{1,249}");
    private static final Set<String> SECURITY_PROTOCOLS =
            Set.of("PLAINTEXT", "SSL", "SASL_PLAINTEXT", "SASL_SSL");

    private KafkaConfigurationSupport() {}

    public static List<String> bootstrapServers(Environment environment, String propertyName,
                                                 String errorMessage) {
        var servers = new ArrayList<String>();
        for (var server : required(environment, propertyName, errorMessage).split(",", -1)) {
            var value = server.trim();
            if (value.isEmpty()) throw invalid(errorMessage);
            servers.add(value);
        }
        return List.copyOf(servers);
    }

    public static SecuritySettings securitySettings(Environment environment, String protocolProperty,
                                                    String propertiesPrefix, String errorMessage) {
        var protocol = required(environment, protocolProperty, errorMessage).toUpperCase(Locale.ROOT);
        if (!SECURITY_PROTOCOLS.contains(protocol)) throw invalid(errorMessage);

        var boundProperties = Binder.get(environment)
                .bind(propertiesPrefix, Bindable.mapOf(String.class, String.class)).orElse(Map.of());
        Map<String, String> properties = boundProperties == null ? Map.of() : boundProperties;
        for (var property : properties.entrySet()) {
            if (!validSecurityProperty(property)) throw invalid(errorMessage);
        }
        if (protocol.startsWith("SASL_") && !hasSaslAuthentication(properties)) throw invalid(errorMessage);
        return new SecuritySettings(protocol, properties);
    }

    public static boolean validTopicName(String topic) {
        return topic != null && TOPIC_PATTERN.matcher(topic).matches() && !topic.equals(".")
                && !topic.equals("..") && !topic.startsWith("__");
    }

    public static int positiveInt(Environment environment, String name, int fallback, String errorMessage) {
        int value = environment.getProperty(name, Integer.class, fallback);
        if (value < 1) throw invalid(errorMessage);
        return value;
    }

    public static Duration duration(Environment environment, String name, String fallback,
                                    boolean requireMillisecondPrecision, String errorMessage) {
        try {
            var value = DurationStyle.detectAndParse(environment.getProperty(name, fallback));
            if (value.isNegative() || value.isZero()
                    || (requireMillisecondPrecision && value.toMillis() < 1)
                    || value.compareTo(Duration.ofDays(1)) > 0) throw invalid(errorMessage);
            return value;
        } catch (RuntimeException _) {
            throw invalid(errorMessage);
        }
    }

    public static String required(Environment environment, String name, String errorMessage) {
        var value = environment.getProperty(name);
        if (value == null || value.isBlank()) throw invalid(errorMessage);
        return value.trim();
    }

    public static Map<String, Object> producerProperties(List<String> bootstrapServers, Class<?> valueSerializer,
                                                         ProducerTuning tuning, String securityProtocol,
                                                         Map<String, String> securityProperties) {
        var properties = new HashMap<String, Object>();
        properties.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, String.join(",", bootstrapServers));
        properties.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        properties.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, valueSerializer);
        properties.put(ProducerConfig.ACKS_CONFIG, "all");
        properties.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        properties.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 5);
        properties.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, tuning.requestTimeoutMs());
        properties.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, tuning.deliveryTimeoutMs());
        properties.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, tuning.maxBlockMs());
        properties.put(ProducerConfig.MAX_REQUEST_SIZE_CONFIG, tuning.maxRequestSize());
        properties.put("security.protocol", securityProtocol);
        properties.putAll(securityProperties);
        return properties;
    }

    private static boolean validSecurityProperty(Map.Entry<String, String> property) {
        var key = property.getKey();
        return key != null && (key.startsWith("sasl.") || key.startsWith("ssl."))
                && property.getValue() != null && !property.getValue().isBlank();
    }

    private static boolean hasSaslAuthentication(Map<String, String> properties) {
        return properties.containsKey("sasl.mechanism")
                && (properties.containsKey("sasl.jaas.config")
                || properties.containsKey("sasl.login.callback.handler.class"));
    }

    private static IllegalArgumentException invalid(String errorMessage) {
        return new IllegalArgumentException(errorMessage);
    }

    public record ProducerTuning(int requestTimeoutMs, int deliveryTimeoutMs, int maxBlockMs, int maxRequestSize) {}

    public record SecuritySettings(String protocol, Map<String, String> properties) {
        public SecuritySettings {
            properties = Map.copyOf(properties);
        }

        @Override
        public String toString() {
            return "SecuritySettings[protocol=" + protocol + ", properties=<redacted>]";
        }
    }
}