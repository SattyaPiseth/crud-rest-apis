package sattya.piseth.crudrestapis.outbox.consumer;

import org.junit.jupiter.api.Test;
import tools.jackson.databind.ObjectMapper;
import static org.assertj.core.api.Assertions.assertThat;

class OutboxReceiptFingerprintTests {
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final String ENVELOPE = """
            {"eventId":"b7000000-0000-4000-8000-000000000001","tenantId":"b7000000-0000-4000-8000-000000000002","aggregateId":"b7000000-0000-4000-8000-000000000003","eventType":"notification.created","schemaVersion":1,"payload":"{\\"notificationId\\":\\"b7000000-0000-4000-8000-000000000003\\",\\"recipientCount\\":1,\\"occurredAt\\":\\"2026-11-27T00:00:00Z\\"}"}
            """;

    @Test
    void unavailableDigestFailsClosed() {
        var envelope = OutboxEventEnvelope.parse(ENVELOPE, MAPPER);
        try (var digests = org.mockito.Mockito.mockStatic(java.security.MessageDigest.class)) {
            digests.when(() -> java.security.MessageDigest.getInstance("SHA-256"))
                    .thenThrow(new java.security.NoSuchAlgorithmException("unavailable"));
            org.assertj.core.api.Assertions.assertThatThrownBy(() -> OutboxReceiptFingerprint.of(envelope))
                    .isInstanceOf(IllegalStateException.class).hasMessage("SHA-256 is unavailable");
        }
    }

    @Test
    void canonicalV1FingerprintMatchesTheFixedDigestVector() {
        assertThat(OutboxReceiptFingerprint.of(OutboxEventEnvelope.parse(ENVELOPE, MAPPER)))
                .isEqualTo("4c44bc5aea445fd99d5441c2a6d486c35060e3b58e1948c115848cd383a4a911");
    }

    @Test
    void immutableEnvelopeChangesProduceDifferentFingerprints() {
        var original = OutboxEventEnvelope.parse(ENVELOPE, MAPPER);
        var changed = OutboxEventEnvelope.parse(ENVELOPE.replace("recipientCount\\\":1", "recipientCount\\\":2"), MAPPER);

        assertThat(OutboxReceiptFingerprint.of(changed)).isNotEqualTo(OutboxReceiptFingerprint.of(original));
    }
}
