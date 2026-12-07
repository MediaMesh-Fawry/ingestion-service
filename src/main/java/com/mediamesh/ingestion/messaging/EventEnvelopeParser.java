package com.mediamesh.ingestion.messaging;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.UUID;
import lombok.RequiredArgsConstructor;
import org.springframework.amqp.AmqpRejectAndDontRequeueException;
import org.springframework.amqp.core.Message;
import org.springframework.stereotype.Component;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

/**
 * Parses raw RabbitMQ {@link Message} JSON bodies into validated {@link ParsedEvent} envelopes.
 * Throws {@link AmqpRejectAndDontRequeueException} on malformed payloads so invalid messages
 * route directly to the dead-letter queue.
 */
@Component
@RequiredArgsConstructor
public class EventEnvelopeParser {

    private final ObjectMapper objectMapper;

    public ParsedEvent parse(Message message) {
        if (message == null || message.getBody() == null || message.getBody().length == 0) {
            throw new AmqpRejectAndDontRequeueException("Empty RabbitMQ message body");
        }
        JsonNode root;
        try {
            root = objectMapper.readTree(new String(message.getBody(), StandardCharsets.UTF_8));
        } catch (JacksonException ex) {
            throw new AmqpRejectAndDontRequeueException("Failed to parse JSON event envelope", ex);
        }
        if (root == null || !root.isObject()) {
            throw new AmqpRejectAndDontRequeueException("Event envelope must be a JSON object");
        }

        UUID eventId = EventPayloadReader.requireUuid(root, "eventId");
        String eventType = EventPayloadReader.requireText(root, "eventType");
        Instant occurredAt = EventPayloadReader.requireInstant(root, "occurredAt");
        JsonNode payload = EventPayloadReader.requireObject(root, "payload");
        return new ParsedEvent(eventId, eventType, occurredAt, payload);
    }

    public record ParsedEvent(UUID eventId, String eventType, Instant occurredAt, JsonNode payload) {}
}
