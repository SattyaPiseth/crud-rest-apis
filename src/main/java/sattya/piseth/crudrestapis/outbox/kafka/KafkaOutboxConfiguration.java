package sattya.piseth.crudrestapis.outbox.kafka;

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
        var properties = KafkaConfigurationSupport.producerProperties(settings.bootstrapServers(),
                StringSerializer.class, settings.requestTimeoutMs(), settings.deliveryTimeoutMs(),
                settings.maxBlockMs(), settings.producerMaxRequestBytes(), settings.securityProtocol(),
                settings.securityProperties());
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