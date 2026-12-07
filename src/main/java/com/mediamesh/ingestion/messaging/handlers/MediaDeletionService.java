package com.mediamesh.ingestion.messaging.handlers;

import com.mediamesh.ingestion.common.config.S3Properties;
import com.mediamesh.ingestion.storage.PartGeometry;
import com.mediamesh.ingestion.storage.persistence.DeletedMediaTombstoneRepository;
import com.mediamesh.ingestion.storage.persistence.StorageCleanupEntity;
import com.mediamesh.ingestion.storage.persistence.StorageCleanupRepository;
import com.mediamesh.ingestion.storage.persistence.StorageObjectEntity;
import com.mediamesh.ingestion.storage.persistence.StorageObjectRepository;
import com.mediamesh.ingestion.storage.persistence.StorageObjectStatus;
import com.mediamesh.ingestion.storage.quota.QuotaLedgerReason;
import com.mediamesh.ingestion.storage.quota.QuotaService;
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
    private final QuotaService quotaService;
    private final S3Properties s3Properties;

    /**
     * Records a media tombstone and cascades deletion or upload abortion for {@code entity}.
     */
    public void deleteMediaEntity(
            StorageObjectEntity entity, Instant now, boolean enqueuePerMediaObjectDeletes) {
        deleteMediaEntity(entity, now, enqueuePerMediaObjectDeletes, QuotaLedgerReason.MEDIA_DELETE);
    }

    /**
     * Records a media tombstone and cascades deletion or upload abortion for {@code entity},
     * reclaiming or releasing quota under {@code reclaimReason}.
     */
    public void deleteMediaEntity(
            StorageObjectEntity entity,
            Instant now,
            boolean enqueuePerMediaObjectDeletes,
            QuotaLedgerReason reclaimReason) {
        UUID mediaId = entity.getMediaId();
        deletedMediaTombstoneRepository.insertIgnore(mediaId, entity.getGroupId());

        StorageObjectStatus status = entity.getStatus();
        if (status == StorageObjectStatus.COMMITTED) {
            if (storageObjectRepository.markDeletedByMediaId(mediaId) == 1
                    && enqueuePerMediaObjectDeletes) {
                long rawBytes = entity.getActualSize() != null ? entity.getActualSize() : 0L;
                quotaService.reclaimOnMediaDelete(
                        entity.getGroupId(),
                        mediaId,
                        entity.getUploadId(),
                        rawBytes,
                        entity.getProcessedSizeBytes(),
                        reclaimReason,
                        now);
                storageCleanupRepository.save(StorageCleanupEntity.deleteObject(entity, now));
                enqueueDeletePrefix(
                        s3Properties.processedBucket(),
                        PartGeometry.processedPrefix(entity.getGroupId(), mediaId),
                        now);
            }
        } else if (status == StorageObjectStatus.ALLOCATING || status == StorageObjectStatus.PENDING) {
            int aborted = storageObjectRepository.transitionStatus(
                    entity.getUploadId(),
                    List.of(StorageObjectStatus.ALLOCATING, StorageObjectStatus.PENDING),
                    StorageObjectStatus.ABORTED);
            if (aborted == 1) {
                if (enqueuePerMediaObjectDeletes) {
                    quotaService.releaseReserved(
                            entity.getGroupId(), entity.getUploadId(), entity.getDeclaredSize(), now);
                }
                storageCleanupRepository.save(StorageCleanupEntity.abortMultipart(entity, now));
            }
        } else if (status == StorageObjectStatus.COMMITTING) {
            // Tombstone catches late commit in TX2 or stuck-commit recovery.
            log.info(
                    "Deletion received while uploadId={} mediaId={} is COMMITTING; tombstone recorded",
                    entity.getUploadId(),
                    mediaId);
        }
    }

    /** Enqueues a {@code DELETE_PREFIX} task in {@code storage_cleanup}. */
    public void enqueueDeletePrefix(String bucket, String prefix, Instant runAfter) {
        storageCleanupRepository.save(StorageCleanupEntity.deletePrefix(bucket, prefix, runAfter));
    }
}
