package sattya.piseth.crudrestapis.outbox.consumer;

import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import tools.jackson.core.JsonParser;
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
        assertInvalid(VALID.replace("\"schemaVersion\":1", "\"schemaVersion\":1.5"), "INVALID_ENVELOPE");
        assertInvalid(VALID.replace("\"schemaVersion\":1", "\"schemaVersion\":2147483648"), "INVALID_ENVELOPE");
        assertInvalid(VALID + "{}", "INVALID_ENVELOPE");
        assertInvalid("{", "INVALID_ENVELOPE");
        assertInvalid(null, "INVALID_ENVELOPE");
        assertInvalid("null", "INVALID_ENVELOPE");
        assertInvalid("[]", "INVALID_ENVELOPE");
        assertInvalid("", "INVALID_ENVELOPE");
        assertInvalid(VALID.replace("\"tenantId\":", "\"tenant\":"), "INVALID_ENVELOPE");
        assertThatThrownBy(() -> OutboxEventEnvelope.parse(VALID, null))
                .isInstanceOf(InvalidOutboxEnvelopeException.class);
    }

    @Test
    void rejectsTokensLeftAfterEnvelopeAndPayloadTreesAreRead() throws Exception {
        var envelopeMapper = org.mockito.Mockito.mock(ObjectMapper.class);
        org.mockito.Mockito.when(envelopeMapper.readTree(org.mockito.ArgumentMatchers.any(JsonParser.class)))
                .thenReturn(MAPPER.readTree(VALID));
        assertThatThrownBy(() -> OutboxEventEnvelope.parse(VALID, envelopeMapper))
                .isInstanceOf(InvalidOutboxEnvelopeException.class)
                .extracting(failure -> ((InvalidOutboxEnvelopeException) failure).failureCode())
                .isEqualTo("INVALID_ENVELOPE");

        var payloadMapper = org.mockito.Mockito.mock(ObjectMapper.class);
        var reads = new AtomicInteger();
        var payloadNode = MAPPER.readTree("""
                {"notificationId":"b7000000-0000-4000-8000-000000000003",
                 "recipientCount":1,"occurredAt":"2026-11-27T00:00:00Z"}
                """);
        org.mockito.Mockito.when(payloadMapper.readTree(org.mockito.ArgumentMatchers.any(JsonParser.class)))
                .thenAnswer(invocation -> reads.getAndIncrement() == 0
                        ? MAPPER.readTree((JsonParser) invocation.getArgument(0)) : payloadNode);
        assertThatThrownBy(() -> OutboxEventEnvelope.parse(VALID, payloadMapper))
                .isInstanceOf(InvalidOutboxEnvelopeException.class)
                .extracting(failure -> ((InvalidOutboxEnvelopeException) failure).failureCode())
                .isEqualTo("INVALID_PAYLOAD");
    }

    @Test
    void rejectsInvalidPayloadAndAggregateMismatch() {
        assertInvalid(VALID.replace("recipientCount\\\":1", "recipientCount\\\":0"), "INVALID_PAYLOAD");
        assertInvalid(VALID.replace("b7000000-0000-4000-8000-000000000003\\\",\\\"recipientCount",
                "b7000000-0000-4000-8000-000000000004\\\",\\\"recipientCount"), "INVALID_PAYLOAD");
        assertInvalid(VALID.replace("recipientCount\\\":1", "recipientCount\\\":\\\"one\\\""), "INVALID_PAYLOAD");
        assertInvalid(VALID.replace("recipientCount\\\":1", "recipientCount\\\":2147483648"), "INVALID_PAYLOAD");
        assertInvalid(VALID.replace("2026-11-27T00:00:00Z", "not-an-instant"), "INVALID_PAYLOAD");
        assertInvalid(VALID.replace("notification.created", "Notification.Created"), "UNSUPPORTED_SCHEMA");
        assertInvalid(VALID.replace("\"eventType\":\"notification.created\"", "\"eventType\":null"), "INVALID_ENVELOPE");
        assertInvalid(VALID.replace("\"eventType\":\"notification.created\"", "\"eventType\":7"), "INVALID_ENVELOPE");
        assertInvalid(VALID.replace("\"eventId\":\"b7000000-0000-4000-8000-000000000001\"",
                "\"eventId\":7"), "INVALID_ENVELOPE");
        assertInvalid(VALID.replace("b7000000-0000-4000-8000-000000000001", "not-a-uuid"), "INVALID_ENVELOPE");
        assertInvalid(VALID.replace("b7000000-0000-4000-8000-000000000001", "1-1-1-1-1"), "INVALID_ENVELOPE");
        assertInvalid(withPayload("{\"notificationId\":\"b7000000-0000-4000-8000-000000000003\","
                + "\"recipientCount\":1,\"occurredAt\":\"2026-11-27T00:00:00Z\"} {}"), "INVALID_PAYLOAD");
    }

    @Test
    void constructorRejectsMissingIdentityAndUnsupportedContract() {
        var eventId = java.util.UUID.fromString("b7000000-0000-4000-8000-000000000001");
        var tenantId = java.util.UUID.fromString("b7000000-0000-4000-8000-000000000002");
        var aggregateId = java.util.UUID.fromString("b7000000-0000-4000-8000-000000000003");
        var payload = "{}";

        assertThatThrownBy(() -> new OutboxEventEnvelope(null, tenantId, aggregateId, "notification.created", 1, payload))
                .isInstanceOf(InvalidOutboxEnvelopeException.class);
        assertThatThrownBy(() -> new OutboxEventEnvelope(eventId, null, aggregateId, "notification.created", 1, payload))
                .isInstanceOf(InvalidOutboxEnvelopeException.class);
        assertThatThrownBy(() -> new OutboxEventEnvelope(eventId, tenantId, null, "notification.created", 1, payload))
                .isInstanceOf(InvalidOutboxEnvelopeException.class);
        assertThatThrownBy(() -> new OutboxEventEnvelope(eventId, tenantId, aggregateId, null, 1, payload))
                .isInstanceOf(InvalidOutboxEnvelopeException.class);
        assertThatThrownBy(() -> new OutboxEventEnvelope(eventId, tenantId, aggregateId, "notification.created", 1, null))
                .isInstanceOf(InvalidOutboxEnvelopeException.class);
        assertThatThrownBy(() -> new OutboxEventEnvelope(eventId, tenantId, aggregateId, "notification.created", 2, payload))
                .isInstanceOf(InvalidOutboxEnvelopeException.class);
        assertThatThrownBy(() -> new OutboxEventEnvelope(eventId, tenantId, aggregateId, "other.event", 1, payload))
                .isInstanceOf(InvalidOutboxEnvelopeException.class);
    }

    private static void assertInvalid(String value, String code) {
        assertThatThrownBy(() -> OutboxEventEnvelope.parse(value, MAPPER))
                .isInstanceOf(InvalidOutboxEnvelopeException.class)
                .extracting(failure -> ((InvalidOutboxEnvelopeException) failure).failureCode()).isEqualTo(code);
    }

    private static String withPayload(String payload) {
        return VALID.replace("{\\\"notificationId\\\":\\\"b7000000-0000-4000-8000-000000000003\\\","
                        + "\\\"recipientCount\\\":1,\\\"occurredAt\\\":\\\"2026-11-27T00:00:00Z\\\"}",
                payload.replace("\"", "\\\""));
    }
}