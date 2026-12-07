package com.mediamesh.ingestion.features.uploads.list;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

/**
 * Response payload for {@code GET /api/v1/uploads}.
 */
public record ListUploadsResponse(List<UploadSummaryDto> uploads) {

    public record UploadSummaryDto(
            UUID uploadId,
            UUID mediaId,
            UUID groupId,
            UUID libraryId,
            String fileName,
            String status,
            long declaredSizeBytes,
            Instant expiresAt) {}
}
