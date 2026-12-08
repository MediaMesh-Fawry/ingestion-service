package com.mediamesh.ingestion.messaging.handlers;

import com.mediamesh.ingestion.common.config.S3Properties;
import com.mediamesh.ingestion.storage.PartGeometry;
import com.mediamesh.ingestion.storage.lifecycle.TombstoneChecker;
import com.mediamesh.ingestion.storage.persistence.StorageCleanupEntity;
import com.mediamesh.ingestion.storage.persistence.StorageCleanupRepository;
import com.mediamesh.ingestion.storage.persistence.StorageObjectEntity;
import com.mediamesh.ingestion.storage.persistence.StorageObjectRepository;
import com.mediamesh.ingestion.storage.persistence.StorageObjectStatus;
import com.mediamesh.ingestion.storage.quota.QuotaService;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/**
 * Shared deletion cascade and cleanup-enqueueing helpers used across
 * lifecycle event handlers.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class MediaDeletionService {

    private final TombstoneChecker tombstoneChecker;
    private final StorageObjectRepository storageObjectRepository;
    private final StorageCleanupRepository storageCleanupRepository;
    private final QuotaService quotaService;
    private final S3Properties s3Properties;

    /**
     * Records a media tombstone and cascades per-media deletion, quota
     * reclamation, and object cleanup for {@code entity}.
     */
    @Transactional
    public void deleteMedia(StorageObjectEntity entity, Instant now) {
        deleteMediaInternal(entity, now, DeletionScope.MEDIA);
    }

    /**
     * Cascades deletion across all storage objects in {@code groupId}, reclaims
     * group-level quota, and enqueues group-wide {@code DELETE_PREFIX} sweeps.
     *
     * @return number of storage objects processed
     */
    @Transactional
    public int deleteGroupStorage(UUID groupId, Instant now) {
        List<StorageObjectEntity> objects = storageObjectRepository.findByGroupId(groupId);
        for (StorageObjectEntity entity : objects) {
            deleteMediaInternal(entity, now, DeletionScope.GROUP);
        }
        quotaService.reclaimOnGroupDelete(groupId, now);
        enqueueDeletePrefix(s3Properties.rawBucket(), PartGeometry.rawGroupPrefix(groupId), now);
        enqueueDeletePrefix(
                s3Properties.processedBucket(), PartGeometry.processedGroupPrefix(groupId), now);
        return objects.size();
    }

    /**
     * Records a media tombstone and cascades deletion or upload abortion for
     * {@code entity}
     * within a {@code LIBRARY_DELETED} event, attributing quota ledger entries to
     * {@code entity.getLibraryId()}.
     */
    @Transactional
    public void deleteMediaForLibrary(StorageObjectEntity entity, Instant now) {
        deleteMediaInternal(entity, now, DeletionScope.LIBRARY);
    }

    private void deleteMediaInternal(
            StorageObjectEntity entity,
            Instant now,
            DeletionScope scope) {
        UUID mediaId = entity.getMediaId();
        tombstoneChecker.recordMediaTombstone(mediaId, entity.getGroupId());

        StorageObjectStatus status = entity.getStatus();
        if (status == StorageObjectStatus.COMMITTED) {
            if (storageObjectRepository.markDeletedByMediaId(mediaId) == 1
                    && scope != DeletionScope.GROUP) {
                long rawBytes = entity.getActualSize() != null ? entity.getActualSize() : 0L;
                reclaimQuota(scope, entity, 0L, rawBytes, entity.getProcessedSizeBytes(), now);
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
                if (scope != DeletionScope.GROUP) {
                    reclaimQuota(scope, entity, entity.getDeclaredSize(), 0L, 0L, now);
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

    private void reclaimQuota(
            DeletionScope scope,
            StorageObjectEntity entity,
            long reservedBytes,
            long rawBytes,
            long processedBytes,
            Instant now) {
        switch (scope) {
            case MEDIA -> quotaService.reclaimOnMediaDelete(
                    entity.getGroupId(),
                    entity.getMediaId(),
                    entity.getUploadId(),
                    reservedBytes,
                    rawBytes,
                    processedBytes,
                    now);
            case LIBRARY -> quotaService.reclaimOnLibraryDelete(
                    entity.getGroupId(),
                    entity.getLibraryId(),
                    entity.getUploadId(),
                    reservedBytes,
                    rawBytes,
                    processedBytes,
                    now);
            case GROUP -> {
                // Group deletion reclaims all counters in one group-level operation.
            }
        }
    }

    /** Enqueues a {@code DELETE_PREFIX} task in {@code storage_cleanup}. */
    public void enqueueDeletePrefix(String bucket, String prefix, Instant runAfter) {
        storageCleanupRepository.save(StorageCleanupEntity.deletePrefix(bucket, prefix, runAfter));
    }

    private enum DeletionScope {
        MEDIA,
        LIBRARY,
        GROUP
    }
}
