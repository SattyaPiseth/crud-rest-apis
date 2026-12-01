package sattya.piseth.crudrestapis.outbox.consumer;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.health.contributor.Health;
import org.springframework.boot.health.contributor.HealthIndicator;
import org.springframework.dao.DataAccessException;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(name = "app.outbox.consumer.enabled", havingValue = "true")
public class OutboxConsumerHealthIndicator implements HealthIndicator {
    private static final String COMPONENT_DETAIL = "component";
    private final KafkaListenerEndpointRegistry registry;
    private final OutboxReceiptStore receiptStore;

    OutboxConsumerHealthIndicator(KafkaListenerEndpointRegistry registry, OutboxReceiptStore receiptStore) {
        this.registry = registry;
        this.receiptStore = receiptStore;
    }

    @Override
    public Health health() {
        var container = registry.getListenerContainer("outboxReceiptListener");
        if (container == null || !container.isRunning())
            return Health.outOfService().withDetail(COMPONENT_DETAIL, "outbox-receipt-consumer").build();
        try {
            receiptStore.healthCheck();
            return Health.up().withDetail(COMPONENT_DETAIL, "outbox-receipt-consumer").build();
        } catch (DataAccessException failure) {
            return Health.down().withDetail(COMPONENT_DETAIL, "outbox-receipt-database").build();
        }
    }
}
