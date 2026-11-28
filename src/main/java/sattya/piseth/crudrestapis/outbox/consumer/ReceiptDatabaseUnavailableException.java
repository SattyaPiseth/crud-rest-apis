package sattya.piseth.crudrestapis.outbox.consumer;

public final class ReceiptDatabaseUnavailableException extends RuntimeException {
    public ReceiptDatabaseUnavailableException() {
        super("Receipt database did not complete within the bounded retry policy");
    }
}