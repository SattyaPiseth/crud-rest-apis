package sattya.piseth.crudrestapis.outbox.consumer;

public final class UnauthorizedOutboxTenantException extends RuntimeException {
    public UnauthorizedOutboxTenantException() {
        super("Outbound event tenant is not authorized");
    }
}