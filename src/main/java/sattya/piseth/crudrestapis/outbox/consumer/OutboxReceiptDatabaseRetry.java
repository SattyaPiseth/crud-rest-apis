package sattya.piseth.crudrestapis.outbox.consumer;

import java.sql.SQLException;
import java.util.concurrent.locks.LockSupport;
import org.springframework.dao.DataAccessException;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.dao.TransientDataAccessException;

final class OutboxReceiptDatabaseRetry {
    private OutboxReceiptDatabaseRetry() {}

    static OutboxReceiptStore.ReceiptResult record(OutboxReceiptStore store, OutboxEventEnvelope envelope,
                                                    KafkaReceiptConsumerSettings settings,
                                                    OutboxConsumerMetrics metrics) {
        long backoffMs = settings.databaseInitialBackoff().toMillis();
        for (int attempt = 1; ; attempt++) {
            try {
                return store.record(envelope);
            } catch (DataIntegrityViolationException integrityFailure) {
                throw integrityFailure;
            } catch (DataAccessException failure) {
                if (!transientFailure(failure)) throw failure;
                if (attempt >= settings.databaseMaxAttempts()) {
                    metrics.databaseRetryExhausted();
                    throw new ReceiptDatabaseUnavailableException();
                }
                metrics.databaseRetry();
                await(backoffMs);
                backoffMs = backoffMs >= settings.databaseMaxBackoff().toMillis() / 2
                        ? settings.databaseMaxBackoff().toMillis() : backoffMs * 2;
            }
        }
    }

    private static boolean transientFailure(Throwable failure) {
        var current = failure;
        for (int depth = 0; current != null && depth < 8; depth++, current = current.getCause()) {
            if (current instanceof SQLException sqlFailure) {
                var state = sqlFailure.getSQLState();
                return state != null && (state.startsWith("08") || state.startsWith("40")
                        || state.equals("55P03") || state.equals("57P01")
                        || state.equals("53300") || state.equals("57014"));
            }
            if (current instanceof TransientDataAccessException) return true;
        }
        return false;
    }

    private static void await(long millis) {
        long deadline = System.nanoTime() + java.util.concurrent.TimeUnit.MILLISECONDS.toNanos(millis);
        long remaining;
        while ((remaining = deadline - System.nanoTime()) > 0) {
            if (Thread.interrupted()) {
                Thread.currentThread().interrupt();
                throw new ReceiptDatabaseUnavailableException();
            }
            LockSupport.parkNanos(remaining);
        }
        if (Thread.interrupted()) {
            Thread.currentThread().interrupt();
            throw new ReceiptDatabaseUnavailableException();
        }
    }
}