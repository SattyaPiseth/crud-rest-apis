package sattya.piseth.crudrestapis.outbox.kafka;

import java.util.HashMap;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.Environment;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import sattya.piseth.crudrestapis.outbox.publication.OutboxPublisher;
import tools.jackson.databind.ObjectMapper;

@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(name = {"app.outbox.enabled", "app.outbox.kafka.enabled"}, havingValue = "true")
public class KafkaOutboxConfiguration {
    @Bean
    KafkaOutboxSettings kafkaOutboxSettings(Environment environment) {
        return KafkaOutboxSettings.from(environment);
    }

    @Bean(name = "outboxKafkaProducerFactory", destroyMethod = "destroy")
    ProducerFactory<String, String> outboxKafkaProducerFactory(KafkaOutboxSettings settings) {
        var properties = new HashMap<String, Object>();
        properties.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, String.join(",", settings.bootstrapServers()));
        properties.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        properties.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        properties.put(ProducerConfig.ACKS_CONFIG, "all");
        properties.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        properties.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 5);
        properties.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, settings.requestTimeoutMs());
        properties.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, settings.deliveryTimeoutMs());
        properties.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, settings.maxBlockMs());
        properties.put(ProducerConfig.MAX_REQUEST_SIZE_CONFIG, settings.producerMaxRequestBytes());
        properties.put("security.protocol", settings.securityProtocol());
        properties.putAll(settings.securityProperties());
        return new DefaultKafkaProducerFactory<>(properties);
    }

    @Bean(name = "outboxKafkaTemplate")
    KafkaTemplate<String, String> outboxKafkaTemplate(
            @Qualifier("outboxKafkaProducerFactory") ProducerFactory<String, String> producerFactory) {
        return new KafkaTemplate<>(producerFactory);
    }

    @Bean
    OutboxPublisher kafkaOutboxPublisher(@Qualifier("outboxKafkaTemplate") KafkaTemplate<String, String> kafkaTemplate,
                                        ObjectMapper objectMapper, KafkaOutboxSettings settings) {
        return new KafkaOutboxPublisher(kafkaTemplate, objectMapper, settings);
    }
}