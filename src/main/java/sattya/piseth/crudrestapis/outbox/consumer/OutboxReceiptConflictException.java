package sattya.piseth.crudrestapis.outbox.consumer;

public final class OutboxReceiptConflictException extends RuntimeException {
    public OutboxReceiptConflictException() {
        super("Outbound event identity conflicts with an existing receipt");
    }
}