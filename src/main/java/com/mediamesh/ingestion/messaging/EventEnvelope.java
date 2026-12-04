package com.mediamesh.ingestion.messaging;

import java.time.Instant;
import java.util.UUID;
import tools.jackson.databind.JsonNode;

/**
 * Standard RabbitMQ event envelope wrapping domain payloads without type headers.
 */
public record EventEnvelope(
        UUID eventId,
        String eventType,
        int schemaVersion,
        Instant occurredAt,
        String correlationId,
        String producer,
        JsonNode payload) {

    public static final String PRODUCER = "ingestion-service";
}
