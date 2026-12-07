package com.mediamesh.ingestion.features.storage.usage;

import java.util.List;
import java.util.UUID;

/**
 * Response payload for {@code GET /api/v1/storage/groups/{groupId}/usage}.
 */
public record GroupUsageResponse(
        UUID groupId,
        long quotaBytes,
        long rawUsedBytes,
        long processedUsedBytes,
        long reservedBytes,
        long remainingBytes,
        List<UploaderUsage> uploaders) {

    /**
     * Aggregated committed storage usage for a single uploader within the group.
     */
    public record UploaderUsage(
            UUID userId,
            long rawBytes,
            long processedBytes,
            long objectCount) {}
}
