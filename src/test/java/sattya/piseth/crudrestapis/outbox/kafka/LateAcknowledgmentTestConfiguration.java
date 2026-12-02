package sattya.piseth.crudrestapis.outbox.kafka;

import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerInterceptor;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.context.annotation.Bean;
import org.springframework.core.env.Environment;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import sattya.piseth.crudrestapis.outbox.publication.OutboxPublisher;
import tools.jackson.databind.ObjectMapper;

@TestConfiguration(proxyBeanMethods = false)
public class LateAcknowledgmentTestConfiguration {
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
        properties.put(ProducerConfig.INTERCEPTOR_CLASSES_CONFIG, LateAcknowledgmentInterceptor.class.getName());
        properties.put("security.protocol", settings.securityProtocol());
        properties.putAll(settings.securityProperties());
        return new DefaultKafkaProducerFactory<>(properties);
    }

    @Bean(name = "outboxKafkaTemplate")
    KafkaTemplate<String, String> outboxKafkaTemplate(
            @org.springframework.beans.factory.annotation.Qualifier("outboxKafkaProducerFactory")
            ProducerFactory<String, String> producerFactory) {
        return new KafkaTemplate<>(producerFactory);
    }

    @Bean
    OutboxPublisher kafkaOutboxPublisher(
            @org.springframework.beans.factory.annotation.Qualifier("outboxKafkaTemplate")
            KafkaTemplate<String, String> kafkaTemplate, ObjectMapper objectMapper, KafkaOutboxSettings settings) {
        return new KafkaOutboxPublisher(kafkaTemplate, objectMapper, settings);
    }

    public static final class LateAcknowledgmentGate {
        private static volatile CountDownLatch acknowledged = new CountDownLatch(0);
        private static volatile CountDownLatch release = new CountDownLatch(0);
        private static final AtomicBoolean armed = new AtomicBoolean();
        private static final AtomicReference<RecordMetadata> metadata = new AtomicReference<>();
        private static final AtomicReference<Exception> failure = new AtomicReference<>();

        public static void arm() {
            acknowledged = new CountDownLatch(1);
            release = new CountDownLatch(1);
            metadata.set(null);
            failure.set(null);
            armed.set(true);
        }

        public static RecordMetadata awaitAcknowledgment(Duration timeout) throws InterruptedException {
            if (!acknowledged.await(timeout.toMillis(), TimeUnit.MILLISECONDS))
                throw new AssertionError("Kafka broker acknowledgment did not reach the producer interceptor");
            if (failure.get() != null) throw new AssertionError("Kafka broker rejected the test record", failure.get());
            return metadata.get();
        }

        public static void release() {
            armed.set(false);
            release.countDown();
        }

        private static void blockFirstAcknowledgment(RecordMetadata recordMetadata, Exception exception) {
            if (!armed.compareAndSet(true, false)) return;
            metadata.set(recordMetadata);
            failure.set(exception);
            acknowledged.countDown();
            try {
                release.await();
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            }
        }
    }

    public static final class LateAcknowledgmentInterceptor implements ProducerInterceptor<String, String> {
        @Override
        public ProducerRecord<String, String> onSend(ProducerRecord<String, String> sourceRecord) {
            return sourceRecord;
        }

        @Override
        public void onAcknowledgement(RecordMetadata metadata, Exception exception) {
            LateAcknowledgmentGate.blockFirstAcknowledgment(metadata, exception);
        }

        @Override
        public void close() {
            // No instance resources to close; the test releases the shared acknowledgment gate in its cleanup.
        }

        @Override
        public void configure(Map<String, ?> configs) {
            // The test controls the shared acknowledgment gate directly; no producer configuration is needed.
        }
    }
}
