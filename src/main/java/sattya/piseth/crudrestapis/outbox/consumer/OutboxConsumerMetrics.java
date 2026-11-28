package sattya.piseth.crudrestapis.outbox.consumer;

import io.micrometer.core.instrument.MeterRegistry;

public final class OutboxConsumerMetrics {
    private final MeterRegistry registry;

    OutboxConsumerMetrics(MeterRegistry registry) {
        this.registry = registry;
    }

    public void receipt(OutboxReceiptStore.ReceiptResult result) {
        registry.counter("outbox.consumer.receipts", "result", result.name().toLowerCase(java.util.Locale.ROOT))
                .increment();
    }

    public void databaseRetry() {
        registry.counter("outbox.consumer.database.retries").increment();
    }

    public void databaseRetryExhausted() {
        registry.counter("outbox.consumer.database.retry.exhausted").increment();
    }

    public void offsetCommitFailed() {
        registry.counter("outbox.consumer.offset.commit.failed").increment();
    }

    public void partitionsRevoked(int count) {
        if (count > 0) registry.counter("outbox.consumer.partitions.revoked").increment(count);
    }

    public void quarantineAttempt() {
        registry.counter("outbox.consumer.quarantine.attempts").increment();
    }

    public void quarantineAccepted() {
        registry.counter("outbox.consumer.quarantine.accepted").increment();
    }

    public void quarantineFailed() {
        registry.counter("outbox.consumer.quarantine.failed").increment();
    }

    public void quarantined(String failureCode) {
        registry.counter("outbox.consumer.records.quarantined", "failure_code", failureCode).increment();
    }
}