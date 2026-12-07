package com.mediamesh.ingestion.storage.lifecycle;

import com.mediamesh.ingestion.common.config.S3Properties;
import com.mediamesh.ingestion.common.exception.ApiException;
import com.mediamesh.ingestion.messaging.EventPublisher;
import com.mediamesh.ingestion.messaging.EventPublisher.MediaUploadedEvent;
import com.mediamesh.ingestion.storage.persistence.CleanupKind;
import com.mediamesh.ingestion.storage.persistence.StorageCleanupEntity;
import com.mediamesh.ingestion.storage.persistence.StorageCleanupRepository;
import com.mediamesh.ingestion.storage.persistence.StorageObjectEntity;
import com.mediamesh.ingestion.storage.persistence.StorageObjectRepository;
import com.mediamesh.ingestion.storage.persistence.StorageObjectStatus;
import com.mediamesh.ingestion.storage.policy.AccessChecker;
import com.mediamesh.ingestion.storage.quota.QuotaService;
import com.mediamesh.ingestion.storage.verification.ObjectIntegrityVerifier.VerifiedObject;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Encapsulates atomic DB state transitions, cleanup outbox scheduling,
 * ownership/state guards, and commit event publishing for upload sessions.
 */
@Service
@RequiredArgsConstructor
public class UploadLifecycleService {

    private final StorageObjectRepository storageObjectRepository;
    private final StorageCleanupRepository storageCleanupRepository;
    private final TombstoneChecker tombstoneChecker;
    private final AccessChecker accessChecker;
    private final QuotaService quotaService;
    private final EventPublisher eventPublisher;
    private final S3Properties s3Properties;
    private final TransactionTemplate transactionTemplate;

    /**
     * Loads an upload session by ID or throws {@code 404}.
     */
    public StorageObjectEntity requireUpload(UUID uploadId) {
        return storageObjectRepository.findById(uploadId)
                .orElseThrow(() -> ApiException.uploadNotFound(uploadId));
    }

    /**
     * Loads an upload session by ID and ensures the requesting user owns it, failing closed with {@code 403}.
     */
    public StorageObjectEntity requireOwnedUpload(UUID uploadId, UUID userId) {
        StorageObjectEntity entity = requireUpload(uploadId);
        if (!entity.getUserId().equals(userId)) {
            throw ApiException.forbidden("Upload does not belong to the requesting user");
        }
        return entity;
    }

    /**
     * Loads an upload session by ID, ensures the requesting user owns it, and verifies
     * the user is still an active member of the target group, failing closed with {@code 403}.
     */
    public StorageObjectEntity requireOwnedActiveMemberUpload(UUID uploadId, UUID userId) {
        StorageObjectEntity entity = requireOwnedUpload(uploadId, userId);
        if (!accessChecker.isActiveGroupMember(userId, entity.getGroupId())) {
            throw ApiException.forbidden("User is no longer an active member of this group");
        }
        return entity;
    }

    /**
     * Validates that the upload session is still {@code PENDING} and not expired.
     */
    public void requireUploadAcceptingParts(StorageObjectEntity entity, Instant now) {
        if (entity.getStatus() == StorageObjectStatus.EXPIRED
                || entity.getStatus() == StorageObjectStatus.ABORTED
                || (entity.getStatus() == StorageObjectStatus.PENDING && !entity.getExpiresAt().isAfter(now))) {
            throw ApiException.gone("Upload session is no longer active");
        }
        if (entity.getStatus() != StorageObjectStatus.PENDING) {
            throw ApiException.conflict("Upload is not accepting parts in state: " + entity.getStatus());
        }
    }

    /**
     * Slides {@code expires_at} forward by {@code uploadTtl}, capped at {@code createdAt + maxUploadLifetime}.
     */
    public void slideExpiration(StorageObjectEntity entity, Instant now) {
        Instant maxExpiresAt = entity.getCreatedAt().plus(s3Properties.maxUploadLifetime());
        Instant candidateExpiresAt = now.plus(s3Properties.uploadTtl());
        Instant newExpiresAt = candidateExpiresAt.isAfter(maxExpiresAt) ? maxExpiresAt : candidateExpiresAt;
        storageObjectRepository.slideExpiresAt(entity.getUploadId(), newExpiresAt);
    }

    /**
     * Persists the initial {@code ALLOCATING} session alongside a placeholder {@code ABORT_MP} cleanup task.
     */
    public void allocateSession(StorageObjectEntity entity, Instant cleanupRunAfter) {
        transactionTemplate.executeWithoutResult(status -> {
            quotaService.reserveAtomicQuota(
                    entity.getGroupId(), entity.getDeclaredSize(), entity.getCreatedAt());
            if (tombstoneChecker.isLibraryOrGroupDeleted(entity.getLibraryId(), entity.getGroupId())) {
                throw ApiException.gone("Library or group has been deleted");
            }
            storageObjectRepository.saveAndFlush(entity);
            quotaService.recordReserveLedger(
                    entity.getGroupId(), entity.getUploadId(), entity.getDeclaredSize(), entity.getCreatedAt());
            storageCleanupRepository.save(StorageCleanupEntity.placeholderAbort(
                    entity.getBucket(), entity.getObjectKey(), cleanupRunAfter));
        });
    }

    /**
     * Marks an {@code ALLOCATING} upload session as {@code FAILED} when multipart creation fails
     * and releases its reserved quota.
     */
    public void markAllocationFailed(UUID uploadId) {
        transactionTemplate.executeWithoutResult(status -> {
            int updated = storageObjectRepository.transitionStatus(
                    uploadId,
                    List.of(StorageObjectStatus.ALLOCATING),
                    StorageObjectStatus.FAILED);
            if (updated == 1) {
                storageObjectRepository.findById(uploadId).ifPresent(entity ->
                        quotaService.releaseReserved(
                                entity.getGroupId(), uploadId, entity.getDeclaredSize(), Instant.now()));
            }
        });
    }

    /**
     * Transitions an {@code ALLOCATING} session to {@code PENDING} with its provider upload ID
     * and removes the placeholder abort cleanup task.
     *
     * @return {@code true} if the session transitioned to {@code PENDING}, {@code false} if it was
     *         aborted or tombstoned concurrently
     */
    public boolean markPending(UUID uploadId, String providerUploadId, String bucket, String objectKey) {
        return Boolean.TRUE.equals(transactionTemplate.execute(status -> {
            StorageObjectEntity entity = storageObjectRepository.findById(uploadId).orElse(null);
            if (entity == null
                    || tombstoneChecker.isLibraryOrGroupDeleted(entity.getLibraryId(), entity.getGroupId())) {
                return false;
            }
            int updated = storageObjectRepository.markPendingWithProviderUploadId(
                    uploadId, providerUploadId);
            if (updated == 1) {
                storageCleanupRepository.deletePlaceholderAbort(bucket, objectKey);
                return true;
            }
            return false;
        }));
    }

    /**
     * Atomically transitions {@code entity} from {@code allowedFrom} to {@code target} and enqueues
     * a {@link StorageCleanupEntity} task if the transition succeeded.
     */
    public boolean transitionWithCleanup(
            StorageObjectEntity entity,
            List<StorageObjectStatus> allowedFrom,
            StorageObjectStatus target,
            CleanupKind cleanupKind,
            Instant now) {
        return Boolean.TRUE.equals(transactionTemplate.execute(status -> {
            int updated = storageObjectRepository.transitionStatus(entity.getUploadId(), allowedFrom, target);
            if (updated == 1) {
                if (target == StorageObjectStatus.ABORTED
                        || target == StorageObjectStatus.EXPIRED
                        || target == StorageObjectStatus.FAILED) {
                    quotaService.releaseReserved(
                            entity.getGroupId(), entity.getUploadId(), entity.getDeclaredSize(), now);
                }
                StorageCleanupEntity cleanup = switch (cleanupKind) {
                    case ABORT_MP -> StorageCleanupEntity.abortMultipart(entity, now);
                    case DELETE_OBJECT -> StorageCleanupEntity.deleteObject(entity, now);
                    case DELETE_PREFIX -> throw new IllegalArgumentException(
                            "Unsupported cleanup kind for single upload transition: " + cleanupKind);
                };
                storageCleanupRepository.save(cleanup);
                return true;
            }
            return false;
        }));
    }

    /**
     * Atomically checks tombstones and claims a {@code PENDING} upload for commit ({@code COMMITTING}).
     * If tombstoned, transitions the upload to {@code ABORTED} and enqueues {@code ABORT_MP}.
     */
    public ClaimOutcome claimForCommit(StorageObjectEntity entity, String expectedChecksum, Instant now) {
        ClaimOutcome outcome = transactionTemplate.execute(status -> {
            if (tombstoneChecker.isAnyDeleted(entity.getMediaId(), entity.getLibraryId(), entity.getGroupId())) {
                int aborted = storageObjectRepository.transitionStatus(
                        entity.getUploadId(),
                        List.of(StorageObjectStatus.ALLOCATING, StorageObjectStatus.PENDING),
                        StorageObjectStatus.ABORTED);
                if (aborted == 1) {
                    quotaService.releaseReserved(
                            entity.getGroupId(), entity.getUploadId(), entity.getDeclaredSize(), now);
                    storageCleanupRepository.save(StorageCleanupEntity.abortMultipart(entity, now));
                }
                return ClaimOutcome.TOMBSTONED;
            }
            return storageObjectRepository.claimForCommit(entity.getUploadId(), expectedChecksum, now) == 1
                    ? ClaimOutcome.CLAIMED
                    : ClaimOutcome.NOT_CLAIMED;
        });
        return outcome != null ? outcome : ClaimOutcome.NOT_CLAIMED;
    }

    /**
     * Rolls back a {@code COMMITTING} upload to {@code PENDING}.
     */
    public void rollbackCommitToPending(UUID uploadId) {
        storageObjectRepository.rollbackCommitToPending(uploadId);
    }

    /**
     * Records a part checksum/size mismatch: rolls back to {@code PENDING} while under {@code maxRetries},
     * or transitions to {@code FAILED} and enqueues {@code ABORT_MP} once {@code maxRetries} is reached.
     */
    public void recordChecksumMismatch(StorageObjectEntity entity, int maxRetries) {
        Instant now = Instant.now();
        boolean exhausted = entity.getChecksumMismatchCount() + 1 >= maxRetries;
        StorageObjectStatus targetStatus = exhausted ? StorageObjectStatus.FAILED : StorageObjectStatus.PENDING;
        transactionTemplate.executeWithoutResult(status -> {
            int updated = storageObjectRepository.recordChecksumMismatch(entity.getUploadId(), targetStatus);
            if (exhausted && updated == 1) {
                quotaService.releaseReserved(
                        entity.getGroupId(), entity.getUploadId(), entity.getDeclaredSize(), now);
                storageCleanupRepository.save(StorageCleanupEntity.abortMultipart(entity, now));
            }
        });
    }

    /**
     * Atomically checks tombstones, marks a {@code COMMITTING} upload as {@code COMMITTED},
     * and publishes {@link MediaUploadedEvent} via the transactional outbox.
     */
    public CommitOutcome finalizeCommit(
            StorageObjectEntity entity, VerifiedObject verified, String correlationId, Instant committedAt) {
        CommitOutcome outcome = transactionTemplate.execute(status -> {
            if (tombstoneChecker.isAnyDeleted(entity.getMediaId(), entity.getLibraryId(), entity.getGroupId())) {
                int failed = storageObjectRepository.transitionStatus(
                        entity.getUploadId(),
                        List.of(StorageObjectStatus.COMMITTING),
                        StorageObjectStatus.FAILED);
                if (failed == 1) {
                    quotaService.releaseReserved(
                            entity.getGroupId(), entity.getUploadId(), entity.getDeclaredSize(), committedAt);
                    storageCleanupRepository.save(StorageCleanupEntity.deleteObject(entity, committedAt));
                }
                return CommitOutcome.TOMBSTONED;
            }
            int updated = storageObjectRepository.markCommittedWithActualSize(
                    entity.getUploadId(),
                    verified.sizeBytes(),
                    verified.etag(),
                    verified.checksum(),
                    verified.checksumAlgorithm(),
                    verified.checksumType());
            if (updated != 1) {
                return CommitOutcome.CONCURRENT_CONFLICT;
            }
            if (!quotaService.tryCommitUpload(
                    entity.getGroupId(),
                    entity.getUploadId(),
                    entity.getDeclaredSize(),
                    verified.sizeBytes(),
                    committedAt)) {
                status.setRollbackOnly();
                return CommitOutcome.QUOTA_EXCEEDED;
            }
            eventPublisher.mediaUploaded(new MediaUploadedEvent(
                    entity.getMediaId(),
                    entity.getGroupId(),
                    entity.getLibraryId(),
                    entity.getUserId(),
                    entity.getTitle(),
                    entity.getFileName(),
                    entity.getContentType(),
                    verified.sizeBytes(),
                    entity.getBucket(),
                    entity.getObjectKey(),
                    verified.etag(),
                    correlationId));
            return CommitOutcome.COMMITTED;
        });
        if (outcome == CommitOutcome.QUOTA_EXCEEDED) {
            transitionWithCleanup(
                    entity,
                    List.of(StorageObjectStatus.COMMITTING),
                    StorageObjectStatus.FAILED,
                    CleanupKind.DELETE_OBJECT,
                    committedAt);
            return CommitOutcome.QUOTA_EXCEEDED;
        }
        return outcome != null ? outcome : CommitOutcome.CONCURRENT_CONFLICT;
    }

    public enum ClaimOutcome {
        CLAIMED,
        NOT_CLAIMED,
        TOMBSTONED
    }

    public enum CommitOutcome {
        COMMITTED,
        CONCURRENT_CONFLICT,
        TOMBSTONED,
        QUOTA_EXCEEDED
    }
}
