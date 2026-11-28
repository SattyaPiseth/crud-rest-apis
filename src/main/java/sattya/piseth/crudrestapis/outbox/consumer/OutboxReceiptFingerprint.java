package sattya.piseth.crudrestapis.outbox.consumer;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.UUID;

public final class OutboxReceiptFingerprint {
    private static final byte[] DOMAIN = "outbox-receipt-fingerprint-v1".getBytes(StandardCharsets.US_ASCII);

    private OutboxReceiptFingerprint() {}

    public static String of(OutboxEventEnvelope envelope) {
        try {
            var digest = MessageDigest.getInstance("SHA-256");
            digest.update(DOMAIN);
            digest.update((byte) 0);
            updateUuid(digest, envelope.eventId());
            updateUuid(digest, envelope.tenantId());
            updateUuid(digest, envelope.aggregateId());
            digest.update(ByteBuffer.allocate(Integer.BYTES).putInt(envelope.schemaVersion()).array());
            updateString(digest, envelope.eventType());
            updateString(digest, envelope.payload());
            return HexFormat.of().formatHex(digest.digest());
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException("SHA-256 is unavailable", impossible);
        }
    }

    private static void updateUuid(MessageDigest digest, UUID value) {
        digest.update(ByteBuffer.allocate(16).putLong(value.getMostSignificantBits())
                .putLong(value.getLeastSignificantBits()).array());
    }

    private static void updateString(MessageDigest digest, String value) {
        var bytes = value.getBytes(StandardCharsets.UTF_8);
        digest.update(ByteBuffer.allocate(Integer.BYTES).putInt(bytes.length).array());
        digest.update(bytes);
    }
}