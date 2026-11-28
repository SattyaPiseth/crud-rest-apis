package sattya.piseth.crudrestapis.outbox;

public final class KafkaRecordSize {
    private static final long PROTOCOL_OVERHEAD_BUDGET = 512;

    private KafkaRecordSize() {}

    public static boolean withinLimit(byte[] key, byte[] value, int maximumBytes) {
        long encodedBytes = PROTOCOL_OVERHEAD_BUDGET + (key == null ? 0 : key.length)
                + (value == null ? 0 : value.length);
        return encodedBytes <= maximumBytes;
    }
}