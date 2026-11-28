package sattya.piseth.crudrestapis.outbox.consumer;

import org.junit.jupiter.api.Test;
import tools.jackson.databind.ObjectMapper;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class OutboxEventEnvelopeTests {
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final String VALID = """
            {"eventId":"b7000000-0000-4000-8000-000000000001","tenantId":"b7000000-0000-4000-8000-000000000002","aggregateId":"b7000000-0000-4000-8000-000000000003","eventType":"notification.created","schemaVersion":1,"payload":"{\\"notificationId\\":\\"b7000000-0000-4000-8000-000000000003\\",\\"recipientCount\\":1,\\"occurredAt\\":\\"2026-11-27T00:00:00Z\\"}"}
            """;

    @Test
    void parsesTheExactSupportedV1Contract() {
        var envelope = OutboxEventEnvelope.parse(VALID, MAPPER);

        assertThat(envelope.eventType()).isEqualTo("notification.created");
        assertThat(envelope.schemaVersion()).isEqualTo(1);
        assertThat(envelope.aggregateId()).isEqualTo(java.util.UUID.fromString("b7000000-0000-4000-8000-000000000003"));
    }

    @Test
    void rejectsDuplicateUnknownAndUnsupportedEnvelopeFields() {
        assertInvalid(VALID.replace("\"tenantId\":", "\"eventId\":\"b7000000-0000-4000-8000-000000000001\",\"tenantId\":"), "INVALID_ENVELOPE");
        assertInvalid(VALID.replace("\"payload\":", "\"extra\":true,\"payload\":"), "INVALID_ENVELOPE");
        assertInvalid(VALID.replace("\"schemaVersion\":1", "\"schemaVersion\":2"), "UNSUPPORTED_SCHEMA");
    }

    @Test
    void rejectsInvalidPayloadAndAggregateMismatch() {
        assertInvalid(VALID.replace("recipientCount\\\":1", "recipientCount\\\":0"), "INVALID_PAYLOAD");
        assertInvalid(VALID.replace("b7000000-0000-4000-8000-000000000003\\\",\\\"recipientCount",
                "b7000000-0000-4000-8000-000000000004\\\",\\\"recipientCount"), "INVALID_PAYLOAD");
    }

    private static void assertInvalid(String value, String code) {
        assertThatThrownBy(() -> OutboxEventEnvelope.parse(value, MAPPER))
                .isInstanceOf(InvalidOutboxEnvelopeException.class)
                .extracting(failure -> ((InvalidOutboxEnvelopeException) failure).failureCode()).isEqualTo(code);
    }
}