package sattya.piseth.crudrestapis.outbox.consumer;

import java.util.HashMap;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.Environment;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.listener.CommonContainerStoppingErrorHandler;
import org.springframework.kafka.listener.ConsumerAwareRebalanceListener;
import org.springframework.kafka.listener.ContainerProperties;
import sattya.piseth.crudrestapis.outbox.kafka.KafkaOutboxSettings;

@Configuration(proxyBeanMethods = false)
@EnableKafka
@ConditionalOnProperty(name = "app.outbox.consumer.enabled", havingValue = "true")
public class KafkaReceiptConsumerConfiguration {
    @Bean
    KafkaReceiptConsumerSettings kafkaReceiptConsumerSettings(Environment environment,
                                                               ObjectProvider<KafkaOutboxSettings> producerSettings) {
        var settings = KafkaReceiptConsumerSettings.from(environment);
        var producer = producerSettings.getIfAvailable();
        if (producer != null && !settings.sourceTopic().equals(producer.topicFor("notification.created", 1)))
            throw new IllegalStateException("Receipt source topic does not match the configured notification.created v1 producer route");
        return settings;
    }

    @Bean
    OutboxConsumerMetrics outboxConsumerMetrics(MeterRegistry meterRegistry) {
        return new OutboxConsumerMetrics(meterRegistry);
    }

    @Bean
    KafkaQuarantineSettings kafkaQuarantineSettings(Environment environment,
                                                     KafkaReceiptConsumerSettings consumerSettings) {
        var settings = KafkaQuarantineSettings.from(environment);
        if (settings.topic().equals(consumerSettings.sourceTopic())
                || settings.maxAttempts() * settings.sendTimeout().toMillis() + settings.retryBudgetMs()
                + consumerSettings.pollTimeout().toMillis() + consumerSettings.commitTimeout().toMillis()
                + 5_000L >= consumerSettings.maxPollIntervalMs())
            throw new IllegalArgumentException("Quarantine timing exceeds the consumer max-poll interval");
        return settings;
    }

    @Bean(destroyMethod = "close")
    @ConditionalOnMissingBean(KafkaTopicMetadataVerifier.class)
    KafkaTopicMetadataVerifier kafkaTopicMetadataVerifier(KafkaReceiptConsumerSettings consumerSettings,
                                                           KafkaQuarantineSettings quarantineSettings) {
        return new KafkaTopicMetadataVerifier(consumerSettings, quarantineSettings);
    }

    @Bean(name = "outboxReceiptConsumerFactory")
    ConsumerFactory<byte[], byte[]> outboxReceiptConsumerFactory(KafkaReceiptConsumerSettings settings) {
        var properties = new HashMap<String, Object>();
        properties.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, String.join(",", settings.bootstrapServers()));
        properties.put(ConsumerConfig.GROUP_ID_CONFIG, settings.groupId());
        properties.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        properties.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        properties.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 1);
        properties.put(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, settings.maxPollIntervalMs());
        properties.put(ConsumerConfig.MAX_PARTITION_FETCH_BYTES_CONFIG, settings.maxPartitionFetchBytes());
        properties.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
        properties.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
        properties.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
        properties.put("security.protocol", settings.securityProtocol());
        properties.putAll(settings.securityProperties());
        return new DefaultKafkaConsumerFactory<>(properties);
    }

    @Bean(name = "outboxQuarantineProducerFactory", destroyMethod = "destroy")
    ProducerFactory<String, byte[]> outboxQuarantineProducerFactory(KafkaQuarantineSettings settings) {
        var properties = new HashMap<String, Object>();
        properties.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, String.join(",", settings.bootstrapServers()));
        properties.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        properties.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class);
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

    @Bean(name = "outboxQuarantineKafkaTemplate")
    KafkaTemplate<String, byte[]> outboxQuarantineKafkaTemplate(
            @org.springframework.beans.factory.annotation.Qualifier("outboxQuarantineProducerFactory")
            ProducerFactory<String, byte[]> producerFactory) {
        return new KafkaTemplate<>(producerFactory);
    }

    @Bean
    KafkaOutboxQuarantinePublisher kafkaOutboxQuarantinePublisher(
            @org.springframework.beans.factory.annotation.Qualifier("outboxQuarantineKafkaTemplate")
            KafkaTemplate<String, byte[]> kafkaTemplate, tools.jackson.databind.ObjectMapper objectMapper,
            KafkaReceiptConsumerSettings consumerSettings, KafkaQuarantineSettings quarantineSettings,
            OutboxConsumerMetrics metrics) {
        return new KafkaOutboxQuarantinePublisher(kafkaTemplate, objectMapper, consumerSettings,
                quarantineSettings, metrics);
    }

    @Bean(name = "outboxReceiptKafkaListenerContainerFactory")
    ConcurrentKafkaListenerContainerFactory<byte[], byte[]> outboxReceiptKafkaListenerContainerFactory(
            ConsumerFactory<byte[], byte[]> outboxReceiptConsumerFactory,
            KafkaReceiptConsumerSettings settings, OutboxConsumerMetrics metrics) {
        var factory = new ConcurrentKafkaListenerContainerFactory<byte[], byte[]>();
        factory.setConsumerFactory(outboxReceiptConsumerFactory);
        factory.setConcurrency(settings.concurrency());
        factory.setMissingTopicsFatal(true);
        factory.setCommonErrorHandler(new CommonContainerStoppingErrorHandler());
        var properties = factory.getContainerProperties();
        properties.setAckMode(ContainerProperties.AckMode.MANUAL_IMMEDIATE);
        properties.setAsyncAcks(false);
        properties.setSyncCommits(true);
        properties.setSyncCommitTimeout(settings.commitTimeout());
        properties.setShutdownTimeout(settings.shutdownTimeout().toMillis());
        properties.setPollTimeout(settings.pollTimeout().toMillis());
        properties.setConsumerRebalanceListener(new ConsumerAwareRebalanceListener() {
            @Override
            public void onPartitionsRevokedBeforeCommit(Consumer<?, ?> consumer,
                                                        java.util.Collection<TopicPartition> partitions) {
                metrics.partitionsRevoked(partitions.size());
            }
        });
        return factory;
    }
}