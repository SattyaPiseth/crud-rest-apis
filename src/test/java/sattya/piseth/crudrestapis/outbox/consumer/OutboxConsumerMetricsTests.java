package sattya.piseth.crudrestapis.outbox.consumer;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class OutboxConsumerMetricsTests {
    @Test
    void zeroRevocationsDoNotCreateACounterAndPositiveCountsAreRecorded() {
        var registry = new SimpleMeterRegistry();
        var metrics = new OutboxConsumerMetrics(registry);

        metrics.partitionsRevoked(0);
        assertThat(registry.find("outbox.consumer.partitions.revoked").counter()).isNull();

        metrics.partitionsRevoked(3);
        assertThat(registry.find("outbox.consumer.partitions.revoked").counter().count()).isEqualTo(3.0);
    }
}