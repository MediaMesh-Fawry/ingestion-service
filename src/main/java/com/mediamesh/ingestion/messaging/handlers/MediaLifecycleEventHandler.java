package com.mediamesh.ingestion.messaging.handlers;

import tools.jackson.databind.JsonNode;

/**
 * Strategy interface for handling a single {@code media.lifecycle} event type
 * inside {@link com.mediamesh.ingestion.messaging.MediaLifecycleConsumer}'s transaction.
 */
public interface MediaLifecycleEventHandler {

    /** The {@code eventType} value this handler processes (e.g. {@code MEDIA_DELETED}). */
    String eventType();

    /** Processes the event {@code payload} within the consumer's active DB transaction. */
    void handle(JsonNode payload);
}
