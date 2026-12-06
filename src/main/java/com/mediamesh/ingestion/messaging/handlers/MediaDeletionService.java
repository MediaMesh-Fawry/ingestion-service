package com.mediamesh.ingestion.messaging.handlers;

import com.mediamesh.ingestion.common.config.S3Properties;
import com.mediamesh.ingestion.storage.PartGeometry;
import com.mediamesh.ingestion.storage.persistence.CleanupKind;
import com.mediamesh.ingestion.storage.persistence.DeletedMediaTombstoneRepository;
import com.mediamesh.ingestion.storage.persistence.StorageCleanupEntity;
import com.mediamesh.ingestion.storage.persistence.StorageCleanupRepository;
import com.mediamesh.ingestion.storage.persistence.StorageObjectEntity;
import com.mediamesh.ingestion.storage.persistence.StorageObjectRepository;
import com.mediamesh.ingestion.storage.persistence.StorageObjectStatus;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

/**
 * Shared deletion cascade and cleanup-enqueueing helpers used across
 * lifecycle event handlers.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class MediaDeletionService {

    private final DeletedMediaTombstoneRepository deletedMediaTombstoneRepository;
    private final StorageObjectRepository storageObjectRepository;
    private final StorageCleanupRepository storageCleanupRepository;
    private final S3Properties s3Properties;

    /**
     * Records a media tombstone and cascades deletion or upload abortion for {@code entity}.
     */
    public void deleteMediaEntity(
            StorageObjectEntity entity, Instant now, boolean enqueuePerMediaObjectDeletes) {
        UUID mediaId = entity.getMediaId();
        deletedMediaTombstoneRepository.insertIgnore(mediaId, entity.getGroupId());

        StorageObjectStatus status = entity.getStatus();
        if (status == StorageObjectStatus.COMMITTED) {
            if (storageObjectRepository.markDeletedByMediaId(mediaId, now, now) == 1
                    && enqueuePerMediaObjectDeletes) {
                storageCleanupRepository.save(StorageCleanupEntity.builder()
                        .kind(CleanupKind.DELETE_OBJECT)
                        .bucket(entity.getBucket())
                        .objectKey(entity.getObjectKey())
                        .attempts(0)
                        .runAfter(now)
                        .build());
                enqueueDeletePrefix(
                        s3Properties.processedBucket(),
                        PartGeometry.processedPrefix(entity.getGroupId(), mediaId),
                        now);
            }
        } else if (status == StorageObjectStatus.ALLOCATING || status == StorageObjectStatus.PENDING) {
            int aborted = storageObjectRepository.transitionStatus(
                    entity.getUploadId(),
                    List.of(StorageObjectStatus.ALLOCATING, StorageObjectStatus.PENDING),
                    StorageObjectStatus.ABORTED,
                    now);
            if (aborted == 1) {
                storageCleanupRepository.save(StorageCleanupEntity.builder()
                        .kind(CleanupKind.ABORT_MP)
                        .bucket(entity.getBucket())
                        .objectKey(entity.getObjectKey())
                        .providerUploadId(entity.getProviderUploadId())
                        .attempts(0)
                        .runAfter(now)
                        .build());
            }
        } else if (status == StorageObjectStatus.COMMITTING) {
            // Tombstone catches late commit in TX2 or stuck-commit recovery.
            log.info(
                    "Deletion received while uploadId={} mediaId={} is COMMITTING; tombstone recorded",
                    entity.getUploadId(),
                    mediaId);
        }
    }

    /** Enqueues a {@link CleanupKind#DELETE_PREFIX} task in {@code storage_cleanup}. */
    public void enqueueDeletePrefix(String bucket, String prefix, Instant runAfter) {
        storageCleanupRepository.save(StorageCleanupEntity.builder()
                .kind(CleanupKind.DELETE_PREFIX)
                .bucket(bucket)
                .objectKey(prefix)
                .attempts(0)
                .runAfter(runAfter)
                .build());
    }
}
