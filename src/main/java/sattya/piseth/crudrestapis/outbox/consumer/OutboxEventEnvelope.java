package sattya.piseth.crudrestapis.outbox.consumer;

import java.time.Instant;
import java.util.Set;
import java.util.UUID;
import tools.jackson.core.ObjectReadContext;
import tools.jackson.core.StreamReadFeature;
import tools.jackson.core.json.JsonFactory;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

public record OutboxEventEnvelope(UUID eventId, UUID tenantId, UUID aggregateId,
                                  String eventType, int schemaVersion, String payload) {
    private static final String INVALID_ENVELOPE = "INVALID_ENVELOPE";
    private static final String INVALID_PAYLOAD = "INVALID_PAYLOAD";
    private static final Set<String> ENVELOPE_FIELDS = Set.of(
            "eventId", "tenantId", "aggregateId", "eventType", "schemaVersion", "payload");
    private static final Set<String> PAYLOAD_FIELDS = Set.of("notificationId", "recipientCount", "occurredAt");
    private static final JsonFactory STRICT_JSON = JsonFactory.builder()
            .enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION).build();

    public OutboxEventEnvelope {
        if (eventId == null || tenantId == null || aggregateId == null || eventType == null || payload == null)
            throw invalid(INVALID_ENVELOPE);
        if (!eventType.equals("notification.created") || schemaVersion != 1)
            throw invalid("UNSUPPORTED_SCHEMA");
    }

    public static OutboxEventEnvelope parse(String json, ObjectMapper objectMapper) {
        if (json == null || objectMapper == null) throw invalid(INVALID_ENVELOPE);
        try (var parser = STRICT_JSON.createParser(ObjectReadContext.empty(), json)) {
            var root = objectMapper.readTree(parser);
            if (parser.nextToken() != null) throw invalid(INVALID_ENVELOPE);
            requireExactFields(root, ENVELOPE_FIELDS, INVALID_ENVELOPE);
            var eventType = string(root.get("eventType"), INVALID_ENVELOPE);
            var schemaNode = root.get("schemaVersion");
            if (!schemaNode.isIntegralNumber() || !schemaNode.canConvertToInt())
                throw invalid(INVALID_ENVELOPE);
            var envelope = new OutboxEventEnvelope(uuid(root.get("eventId"), INVALID_ENVELOPE),
                    uuid(root.get("tenantId"), INVALID_ENVELOPE), uuid(root.get("aggregateId"), INVALID_ENVELOPE),
                    eventType, schemaNode.intValue(), string(root.get("payload"), INVALID_ENVELOPE));
            validatePayload(envelope, objectMapper);
            return envelope;
        } catch (InvalidOutboxEnvelopeException invalid) {
            throw invalid;
        } catch (RuntimeException failure) {
            throw invalid(INVALID_ENVELOPE);
        }
    }

    private static void validatePayload(OutboxEventEnvelope envelope, ObjectMapper objectMapper) {
        try (var parser = STRICT_JSON.createParser(ObjectReadContext.empty(), envelope.payload())) {
            var payloadNode = objectMapper.readTree(parser);
            if (parser.nextToken() != null) throw invalid(INVALID_PAYLOAD);
            requireExactFields(payloadNode, PAYLOAD_FIELDS, INVALID_PAYLOAD);
            var notificationId = uuid(payloadNode.get("notificationId"), INVALID_PAYLOAD);
            var recipientCount = payloadNode.get("recipientCount");
            if (!recipientCount.isIntegralNumber() || !recipientCount.canConvertToInt()
                    || recipientCount.intValue() < 1 || !notificationId.equals(envelope.aggregateId()))
                throw invalid(INVALID_PAYLOAD);
            Instant.parse(string(payloadNode.get("occurredAt"), INVALID_PAYLOAD));
        } catch (InvalidOutboxEnvelopeException invalid) {
            throw invalid;
        } catch (RuntimeException failure) {
            throw invalid(INVALID_PAYLOAD);
        }
    }

    private static void requireExactFields(JsonNode node, Set<String> expected, String failureCode) {
        if (node == null || !node.isObject() || node.size() != expected.size()
                || !node.properties().stream().map(java.util.Map.Entry::getKey).collect(java.util.stream.Collectors.toSet())
                .equals(expected)) throw invalid(failureCode);
    }

    private static UUID uuid(JsonNode node, String failureCode) {
        var value = string(node, failureCode);
        try {
            var uuid = UUID.fromString(value);
            if (!uuid.toString().equalsIgnoreCase(value)) throw invalid(failureCode);
            return uuid;
        } catch (RuntimeException failure) {
            throw invalid(failureCode);
        }
    }

    private static String string(JsonNode node, String failureCode) {
        if (node == null || !node.isString()) throw invalid(failureCode);
        return node.stringValue();
    }

    private static InvalidOutboxEnvelopeException invalid(String code) {
        return new InvalidOutboxEnvelopeException(code);
    }
}