package com.mediamesh.ingestion.messaging;

import java.time.Instant;
import java.util.UUID;

/**
 * Extension point for publishing domain events inside storage transactions.
 */
public interface EventPublisher {

    void mediaUploaded(MediaUploadedEvent event);

    void mediaDeleted(MediaDeletedEvent event);

    record MediaUploadedEvent(
            UUID mediaId,
            UUID groupId,
            UUID libraryId,
            UUID uploadedByUserId,
            String title,
            String fileName,
            String mimeType,
            long fileSizeBytes,
            String rawBucket,
            String rawObjectKey,
            String correlationId) {}

    record MediaDeletedEvent(UUID mediaId, UUID groupId, Instant deletedAt) {}
}
