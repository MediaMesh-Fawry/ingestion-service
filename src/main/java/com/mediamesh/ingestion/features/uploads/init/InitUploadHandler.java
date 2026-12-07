package com.mediamesh.ingestion.features.uploads.init;

import com.mediamesh.ingestion.common.config.S3Properties;
import com.mediamesh.ingestion.common.exception.ApiException;
import com.mediamesh.ingestion.storage.PartGeometry;
import com.mediamesh.ingestion.storage.lifecycle.TombstoneChecker;
import com.mediamesh.ingestion.storage.lifecycle.UploadLifecycleService;
import com.mediamesh.ingestion.storage.persistence.StorageObjectEntity;
import com.mediamesh.ingestion.storage.persistence.StorageObjectStatus;
import com.mediamesh.ingestion.storage.policy.AccessChecker;
import com.mediamesh.ingestion.storage.provider.ObjectStorageProvider;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

/**
 * Handles upload session allocation using {@code TX1 / S3 / TX2} boundaries.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class InitUploadHandler {

    private static final Duration ALLOCATING_CLEANUP_GRACE = Duration.ofMinutes(10);
    private static final String CHECKSUM_ALGORITHM_CRC32C = "CRC32C";

    private final UploadLifecycleService uploadLifecycleService;
    private final TombstoneChecker tombstoneChecker;
    private final ObjectStorageProvider objectStorageProvider;
    private final S3Properties s3Properties;
    private final AccessChecker accessChecker;

    public InitUploadResponse handle(UUID userId, InitUploadRequest request) {
        if (!accessChecker.canUpload(userId, request.groupId(), request.libraryId())) {
            throw ApiException.forbidden("User is not permitted to upload to this group or library");
        }

        if (tombstoneChecker.isLibraryOrGroupDeleted(request.libraryId(), request.groupId())) {
            throw ApiException.gone("Library or group has been deleted");
        }

        PartGeometry.validateUploadRequest(
                request.fileSizeBytes(),
                s3Properties.maxObjectSizeBytes(),
                request.contentType());
        PartGeometry.PartPlan plan = PartGeometry.compute(request.fileSizeBytes());

        UUID uploadId = UUID.randomUUID();
        UUID mediaId = UUID.randomUUID(); // media service
        String bucket = s3Properties.rawBucket();
        String objectKey = PartGeometry.rawObjectKey(request.groupId(), mediaId);
        Instant now = Instant.now();
        Instant expiresAt = now.plus(s3Properties.uploadTtl());

        StorageObjectEntity session = StorageObjectEntity.builder()
                .uploadId(uploadId)
                .mediaId(mediaId)
                .groupId(request.groupId())
                .libraryId(request.libraryId())
                .userId(userId)
                .fileName(request.fileName())
                .title(request.title())
                .bucket(bucket)
                .objectKey(objectKey)
                .status(StorageObjectStatus.ALLOCATING)
                .declaredSize(request.fileSizeBytes())
                .partSize(plan.partSizeBytes())
                .totalParts(plan.totalParts())
                .contentType(request.contentType())
                .checksumAlgorithm(s3Properties.fullObjectChecksumEnabled() ? CHECKSUM_ALGORITHM_CRC32C : null)
                .expiresAt(expiresAt)
                .createdAt(now)
                .updatedAt(now)
                .build();

        uploadLifecycleService.allocateSession(session, now.plus(ALLOCATING_CLEANUP_GRACE));

        String providerUploadId;
        try {
            providerUploadId = objectStorageProvider.createMultipart(bucket, objectKey, request.contentType());
        } catch (RuntimeException ex) {
            uploadLifecycleService.markAllocationFailed(uploadId);
            throw ex;
        }

        if (!uploadLifecycleService.markPending(uploadId, providerUploadId, bucket, objectKey)) {
            uploadLifecycleService.markAllocationFailed(uploadId);
            try {
                objectStorageProvider.abortMultipart(bucket, objectKey, providerUploadId);
            } catch (RuntimeException ignored) {
                // Best-effort abort; placeholder ABORT_MP cleanup handles retries if needed
            }
            throw ApiException.gone("Library or group has been deleted");
        }

        int recommendedConcurrency = PartGeometry.recommendedConcurrency(plan.partSizeBytes());

        log.info(
                "Allocated uploadId={} mediaId={} totalParts={} partSizeBytes={} recommendedConcurrency={}",
                uploadId,
                mediaId,
                plan.totalParts(),
                plan.partSizeBytes(),
                recommendedConcurrency);

        return new InitUploadResponse(
                uploadId,
                mediaId,
                StorageObjectStatus.PENDING.toOpenApiStatus(),
                plan.partSizeBytes(),
                plan.totalParts(),
                recommendedConcurrency,
                expiresAt);
    }
}
