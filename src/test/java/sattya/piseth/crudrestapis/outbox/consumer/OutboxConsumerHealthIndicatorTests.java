package sattya.piseth.crudrestapis.outbox.consumer;

import org.junit.jupiter.api.Test;
import org.springframework.boot.health.contributor.Status;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.MessageListenerContainer;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class OutboxConsumerHealthIndicatorTests {
    @Test
    void reportsOutOfServiceWhenListenerContainerIsMissing() {
        var registry = mock(KafkaListenerEndpointRegistry.class);
        var store = mock(OutboxReceiptStore.class);
        when(registry.getListenerContainer("outboxReceiptListener")).thenReturn(null);

        assertThat(new OutboxConsumerHealthIndicator(registry, store).health().getStatus())
                .isEqualTo(Status.OUT_OF_SERVICE);
    }

    @Test
    void reportsUpOnlyWhenListenerAndReceiptDatabaseAreAvailable() {
        var registry = mock(KafkaListenerEndpointRegistry.class);
        var container = mock(MessageListenerContainer.class);
        var store = mock(OutboxReceiptStore.class);
        when(registry.getListenerContainer("outboxReceiptListener")).thenReturn(container);
        when(container.isRunning()).thenReturn(true);

        var health = new OutboxConsumerHealthIndicator(registry, store).health();

        assertThat(health.getStatus()).isEqualTo(Status.UP);
        verify(store).healthCheck();
    }

    @Test
    void reportsStoppedListenerAndDatabaseFailureWithoutExposingExceptionDetails() {
        var registry = mock(KafkaListenerEndpointRegistry.class);
        var container = mock(MessageListenerContainer.class);
        var store = mock(OutboxReceiptStore.class);
        when(registry.getListenerContainer("outboxReceiptListener")).thenReturn(container);
        when(container.isRunning()).thenReturn(false);
        assertThat(new OutboxConsumerHealthIndicator(registry, store).health().getStatus())
                .isEqualTo(Status.OUT_OF_SERVICE);

        when(container.isRunning()).thenReturn(true);
        doThrow(new DataAccessResourceFailureException("private database details")).when(store).healthCheck();
        var health = new OutboxConsumerHealthIndicator(registry, store).health();
        assertThat(health.getStatus()).isEqualTo(Status.DOWN);
        assertThat(health.getDetails()).doesNotContainValue("private database details");
    }
}