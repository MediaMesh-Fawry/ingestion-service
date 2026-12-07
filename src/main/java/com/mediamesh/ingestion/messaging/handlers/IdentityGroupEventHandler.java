package com.mediamesh.ingestion.messaging.handlers;

import com.mediamesh.ingestion.messaging.EventEnvelopeParser.ParsedEvent;
import java.time.Instant;

/**
 * Strategy interface for handling a single {@code identity.group.events} event type
 * inside {@link com.mediamesh.ingestion.messaging.IdentityGroupEventConsumer}'s transaction.
 */
public interface IdentityGroupEventHandler {

    /** The {@code eventType} value this handler processes (e.g. {@code MEMBER_ADDED}). */
    String eventType();

    /** Processes the {@code event} within the consumer's active DB transaction. */
    void handle(ParsedEvent event, Instant now);
}
