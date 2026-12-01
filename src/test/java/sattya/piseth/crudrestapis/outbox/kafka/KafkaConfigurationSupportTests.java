package sattya.piseth.crudrestapis.outbox.kafka;

import java.util.List;
import java.util.Map;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class KafkaConfigurationSupportTests {
    @Test
    void producerPropertiesShareDurabilityPolicyAndPreserveValueSerializer() {
        var stringProperties = producerProperties(StringSerializer.class);
        var byteProperties = producerProperties(ByteArraySerializer.class);

        for (var properties : List.of(stringProperties, byteProperties)) {
            assertThat(properties)
                    .containsEntry(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092,broker:9092")
                    .containsEntry(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class)
                    .containsEntry(ProducerConfig.ACKS_CONFIG, "all")
                    .containsEntry(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true)
                    .containsEntry(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 5)
                    .containsEntry(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 2_000)
                    .containsEntry(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 4_000)
                    .containsEntry(ProducerConfig.MAX_BLOCK_MS_CONFIG, 1_000)
                    .containsEntry(ProducerConfig.MAX_REQUEST_SIZE_CONFIG, 524_288)
                    .containsEntry("security.protocol", "SASL_SSL")
                    .containsEntry("ssl.truststore.location", "truststore.jks")
                    .containsEntry("sasl.mechanism", "PLAIN")
                    .containsEntry("sasl.jaas.config", "test login config");
        }
        assertThat(stringProperties).containsEntry(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        assertThat(byteProperties).containsEntry(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class);
    }

    @Test
    void securitySettingsDiagnosticRedactsProperties() {
        var settings = new KafkaConfigurationSupport.SecuritySettings("SASL_SSL",
                Map.of("sasl.jaas.config", "jaas-sentinel", "ssl.truststore.password", "tls-sentinel"));

        assertThat(settings.toString()).contains("protocol=SASL_SSL", "properties=<redacted>")
                .doesNotContain("jaas-sentinel", "tls-sentinel");
    }

    private static Map<String, Object> producerProperties(Class<?> valueSerializer) {
        return KafkaConfigurationSupport.producerProperties(List.of("localhost:9092", "broker:9092"),
                valueSerializer, new KafkaConfigurationSupport.ProducerTuning(2_000, 4_000, 1_000, 524_288),
                "SASL_SSL", Map.of("ssl.truststore.location", "truststore.jks",
                        "sasl.mechanism", "PLAIN", "sasl.jaas.config", "test login config"));
    }
}