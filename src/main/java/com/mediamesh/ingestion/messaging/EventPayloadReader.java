package com.mediamesh.ingestion.messaging;

import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.UUID;
import org.springframework.amqp.AmqpRejectAndDontRequeueException;
import tools.jackson.databind.JsonNode;

/**
 * Strict JSON field extractors for RabbitMQ event envelopes and payloads.
 * Throws {@link AmqpRejectAndDontRequeueException} on missing or malformed fields
 * so invalid messages route directly to the dead-letter queue.
 */
public final class EventPayloadReader {

    private EventPayloadReader() {}

    public static UUID requireUuid(JsonNode node, String field) {
        String text = requireText(node, field);
        try {
            return UUID.fromString(text);
        } catch (IllegalArgumentException ex) {
            throw new AmqpRejectAndDontRequeueException("Invalid UUID for field '" + field + "': " + text, ex);
        }
    }

    public static String requireText(JsonNode node, String field) {
        JsonNode child = node.get(field);
        if (child == null || !child.isString() || child.asString().isBlank()) {
            throw new AmqpRejectAndDontRequeueException("Missing or blank string field '" + field + "'");
        }
        return child.asString().trim();
    }

    public static String optionalNonBlankText(JsonNode node, String field) {
        JsonNode child = node.get(field);
        if (child == null || child.isNull()) {
            return null;
        }
        if (!child.isString()) {
            throw new AmqpRejectAndDontRequeueException("Invalid string type for field '" + field + "'");
        }
        String text = child.asString().trim();
        return text.isEmpty() ? null : text;
    }

    public static JsonNode requireObject(JsonNode node, String field) {
        JsonNode child = node.get(field);
        if (child == null || !child.isObject()) {
            throw new AmqpRejectAndDontRequeueException("Missing or non-object field '" + field + "'");
        }
        return child;
    }

    public static int requirePositiveInt(JsonNode node, String field) {
        JsonNode child = node.get(field);
        if (child == null || !child.isIntegralNumber() || !child.canConvertToInt()) {
            throw new AmqpRejectAndDontRequeueException("Missing or invalid integer field '" + field + "'");
        }
        int value = child.asInt();
        if (value < 1) {
            throw new AmqpRejectAndDontRequeueException("Field '" + field + "' must be >= 1, got " + value);
        }
        return value;
    }

    public static long optionalNonNegativeLong(JsonNode node, String field, long defaultValue) {
        JsonNode child = node.get(field);
        if (child == null || child.isNull()) {
            return defaultValue;
        }
        if (!child.isIntegralNumber() || !child.canConvertToLong()) {
            throw new AmqpRejectAndDontRequeueException("Invalid long field '" + field + "'");
        }
        long value = child.asLong();
        if (value < 0) {
            throw new AmqpRejectAndDontRequeueException("Field '" + field + "' must be >= 0, got " + value);
        }
        return value;
    }

    public static Instant requireInstant(JsonNode node, String field) {
        String text = requireText(node, field);
        try {
            return Instant.parse(text);
        } catch (DateTimeParseException ex) {
            throw new AmqpRejectAndDontRequeueException("Invalid timestamp for field '" + field + "': " + text, ex);
        }
    }
}
