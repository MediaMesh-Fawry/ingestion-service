package com.mediamesh.ingestion.features.uploads.status;

import com.mediamesh.ingestion.common.exception.ApiException;
import com.mediamesh.ingestion.features.uploads.parts.PartsBatchResponse.UploadedPartDto;
import com.mediamesh.ingestion.storage.lifecycle.UploadLifecycleService;
import com.mediamesh.ingestion.storage.persistence.StorageObjectEntity;
import com.mediamesh.ingestion.storage.persistence.StorageObjectStatus;
import com.mediamesh.ingestion.storage.policy.AccessChecker;
import com.mediamesh.ingestion.storage.provider.ObjectStorageProvider;
import com.mediamesh.ingestion.storage.provider.ObjectStorageProvider.UploadedPart;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;

/**
 * Returns resumable upload status, querying S3 {@code ListParts} only when {@code includeParts=true} and actively uploading.
 */
@Service
@RequiredArgsConstructor
public class GetUploadStatusHandler {

    private final UploadLifecycleService uploadLifecycleService;
    private final AccessChecker accessChecker;
    private final ObjectStorageProvider objectStorageProvider;

    public UploadStatusResponse handle(UUID uploadId, UUID userId, boolean includeParts) {
        StorageObjectEntity entity = uploadLifecycleService.requireOwnedUpload(uploadId, userId);

        if (!accessChecker.isActiveGroupMember(userId, entity.getGroupId())) {
            throw ApiException.forbidden("User is no longer an active member of the target group");
        }

        Instant now = Instant.now();
        StorageObjectStatus dbStatus = entity.getStatus();

        if (dbStatus == StorageObjectStatus.PENDING && !entity.getExpiresAt().isAfter(now)) {
            return buildEmptyPartsResponse(entity, StorageObjectStatus.EXPIRED.toOpenApiStatus());
        }

        if (!includeParts || dbStatus != StorageObjectStatus.PENDING || entity.getProviderUploadId() == null) {
            return buildEmptyPartsResponse(entity, dbStatus.toOpenApiStatus());
        }

        List<UploadedPart> s3Parts = objectStorageProvider.listParts(
                entity.getBucket(), entity.getObjectKey(), entity.getProviderUploadId());

        List<UploadedPartDto> uploadedParts = s3Parts.stream()
                .sorted(Comparator.comparingInt(UploadedPart::partNumber))
                .map(part -> new UploadedPartDto(part.partNumber(), part.sizeBytes(), part.checksumCrc32c()))
                .toList();

        Set<Integer> presentPartNumbers = new HashSet<>(uploadedParts.size());
        for (UploadedPartDto part : uploadedParts) {
            presentPartNumbers.add(part.partNumber());
        }

        int totalParts = entity.getTotalParts();
        List<Integer> missingPartNumbers = new ArrayList<>();
        for (int partNumber = 1; partNumber <= totalParts; partNumber++) {
            if (!presentPartNumbers.contains(partNumber)) {
                missingPartNumbers.add(partNumber);
            }
        }

        return new UploadStatusResponse(
                entity.getUploadId(),
                entity.getMediaId(),
                dbStatus.toOpenApiStatus(),
                entity.getPartSize(),
                totalParts,
                entity.getExpiresAt(),
                uploadedParts,
                List.copyOf(missingPartNumbers));
    }

    private static UploadStatusResponse buildEmptyPartsResponse(StorageObjectEntity entity, String effectiveStatus) {
        return new UploadStatusResponse(
                entity.getUploadId(),
                entity.getMediaId(),
                effectiveStatus,
                entity.getPartSize(),
                entity.getTotalParts(),
                entity.getExpiresAt(),
                List.of(),
                List.of());
    }
}
