package com.mediamesh.ingestion.messaging;

import java.util.UUID;

/**
 * Extension point for publishing domain events inside storage transactions.
 */
public interface EventPublisher {

    void mediaUploaded(MediaUploadedEvent event);

    record MediaUploadedEvent(
            UUID mediaId,
            UUID groupId,
            UUID libraryId,
            UUID uploadedByUserId,
            String title,
            String originalFileName,
            String mimeType,
            long fileSizeBytes,
            String rawBucket,
            String rawObjectKey,
            String etag,
            String correlationId) {
    }
}
