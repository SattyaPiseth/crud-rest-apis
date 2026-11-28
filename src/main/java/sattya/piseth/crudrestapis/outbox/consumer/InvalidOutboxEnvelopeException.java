package sattya.piseth.crudrestapis.outbox.consumer;

public final class InvalidOutboxEnvelopeException extends RuntimeException {
    private final String failureCode;

    InvalidOutboxEnvelopeException(String failureCode) {
        super("Outbound event envelope is invalid");
        this.failureCode = failureCode;
    }

    public String failureCode() {
        return failureCode;
    }
}