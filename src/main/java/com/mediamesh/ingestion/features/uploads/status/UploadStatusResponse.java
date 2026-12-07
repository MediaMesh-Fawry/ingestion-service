package com.mediamesh.ingestion.features.uploads.status;

import com.mediamesh.ingestion.features.uploads.parts.PartsBatchResponse;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

/**
 * Response payload for {@code GET /api/v1/uploads/{uploadId}/status}.
 */
public record UploadStatusResponse(
        UUID uploadId,
        UUID mediaId,
        String status,
        long partSizeBytes,
        int totalParts,
        Instant expiresAt,
        List<PartsBatchResponse.UploadedPartDto> uploadedParts,
        List<Integer> missingPartNumbers) {}
