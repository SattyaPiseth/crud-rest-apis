package sattya.piseth.crudrestapis.outbox.consumer;

public final class QuarantinePublicationException extends RuntimeException {
    public QuarantinePublicationException() {
        super("Quarantine destination did not confirm acceptance within the bounded retry policy");
    }
}