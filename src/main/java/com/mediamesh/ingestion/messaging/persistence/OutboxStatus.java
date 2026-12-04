package com.mediamesh.ingestion.messaging.persistence;

/**
 * Delivery lifecycle states for {@link OutboxEventEntity}.
 */
public enum OutboxStatus {
    PENDING,
    PUBLISHED,
    DEAD
}
