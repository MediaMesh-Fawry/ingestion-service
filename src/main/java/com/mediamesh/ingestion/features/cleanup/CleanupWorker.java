package com.mediamesh.ingestion.features.cleanup;

import com.mediamesh.ingestion.common.config.CleanupProperties;
import com.mediamesh.ingestion.common.exception.ApiException;
import com.mediamesh.ingestion.common.exception.ErrorCode;
import com.mediamesh.ingestion.storage.lifecycle.UploadLifecycleService;
import com.mediamesh.ingestion.storage.lifecycle.UploadLifecycleService.CommitOutcome;
import com.mediamesh.ingestion.storage.persistence.CleanupKind;
import com.mediamesh.ingestion.storage.persistence.StorageCleanupEntity;
import com.mediamesh.ingestion.storage.persistence.StorageCleanupRepository;
import com.mediamesh.ingestion.storage.persistence.StorageObjectEntity;
import com.mediamesh.ingestion.storage.persistence.StorageObjectRepository;
import com.mediamesh.ingestion.storage.persistence.StorageObjectStatus;
import com.mediamesh.ingestion.storage.provider.ObjectStorageProvider;
import com.mediamesh.ingestion.storage.provider.ObjectStorageProvider.DeletePrefixBatchResult;
import com.mediamesh.ingestion.storage.provider.ObjectStorageProvider.ObjectMetadata;
import com.mediamesh.ingestion.storage.verification.ObjectIntegrityVerifier;
import com.mediamesh.ingestion.storage.verification.ObjectIntegrityVerifier.VerifiedObject;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.data.domain.PageRequest;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/**
 * Background reconciliation worker draining deferred S3 cleanup tasks,
 * expiring abandoned uploads, and recovering stuck {@code COMMITTING} rows.
 */
@Slf4j
@Component
@RequiredArgsConstructor
@EnableConfigurationProperties(CleanupProperties.class)
public class CleanupWorker {

    private static final Duration BASE_BACKOFF = Duration.ofSeconds(30);
    private static final int DELETE_PREFIX_BATCH_SIZE = 1000;
    private static final int MAX_ERROR_LENGTH = 1000;

    private final StorageCleanupRepository storageCleanupRepository;
    private final StorageObjectRepository storageObjectRepository;
    private final UploadLifecycleService uploadLifecycleService;
    private final ObjectStorageProvider objectStorageProvider;
    private final ObjectIntegrityVerifier objectIntegrityVerifier;
    private final CleanupProperties properties;

    @Scheduled(fixedDelayString = "${storage.cleanup.poll-interval:30s}")
    public void runAll() {
        drainCleanupQueue();
        expireStaleUploads();
        recoverStuckCommits();
    }

    /**
     * Claims due {@code storage_cleanup} rows with a lease, executes S3 cleanup
     * outside DB transactions, and deletes succeeded rows or reschedules failures with exponential backoff.
     */
    public int drainCleanupQueue() {
        Instant now = Instant.now();
        Instant leaseUntil = now.plus(properties.leaseDuration());

        List<StorageCleanupEntity> claimed = storageCleanupRepository.claimDueTasksWithLease(
                now, leaseUntil, properties.batchSize());

        if (claimed == null || claimed.isEmpty()) { // null is defensive no actual claim, empty is no due tasks
            return 0;
        }

        int succeeded = 0;
        for (StorageCleanupEntity task : claimed) {
            int[] attemptsHolder = { task.getAttempts() };
            try {
                executeCleanupTask(task, attemptsHolder);
                storageCleanupRepository.deleteById(task.getId());
                succeeded++;
            } catch (RuntimeException ex) {
                int nextAttempts = attemptsHolder[0] + 1;
                int maxAttempts = Math.max(1, properties.maxAttempts());
                String lastError = formatError(ex);
                Duration backoff = computeBackoff(nextAttempts);
                Instant nextRunAfter = Instant.now().plus(backoff);
                storageCleanupRepository.recordFailure(task.getId(), lastError, nextRunAfter, maxAttempts);
                if (nextAttempts >= maxAttempts) {
                    log.error(
                            "Cleanup task id={} kind={} bucket={} key={} exhausted maxAttempts={} -> DEAD (lastError={})",
                            task.getId(),
                            task.getKind(),
                            task.getBucket(),
                            task.getObjectKey(),
                            maxAttempts,
                            lastError,
                            ex);
                } else {
                    log.warn(
                            "Cleanup task id={} kind={} bucket={} key={} failed (attempt={}/{}), rescheduling for {}",
                            task.getId(),
                            task.getKind(),
                            task.getBucket(),
                            task.getObjectKey(),
                            nextAttempts,
                            maxAttempts,
                            nextRunAfter,
                            ex);
                }
            }
        }
        return succeeded;
    }

    /**
     * Transitions expired {@code PENDING} uploads to {@code EXPIRED} and enqueues {@code ABORT_MP}.
     */
    public int expireStaleUploads() {
        Instant now = Instant.now();
        List<StorageObjectEntity> expiredRows = storageObjectRepository.findExpiredPending(
                now, PageRequest.of(0, properties.batchSize()));

        int expiredCount = 0;
        for (StorageObjectEntity entity : expiredRows) {
            boolean updated = uploadLifecycleService.transitionWithCleanup(
                    entity,
                    List.of(StorageObjectStatus.PENDING),
                    StorageObjectStatus.EXPIRED,
                    CleanupKind.ABORT_MP,
                    now);
            if (updated) {
                expiredCount++;
                log.info("Expired stale uploadId={} mediaId={}", entity.getUploadId(), entity.getMediaId());
            }
        }
        return expiredCount;
    }

    /**
     * Reconciles {@code COMMITTING} rows that exceeded {@code stuckCommitAfter} against S3 {@code headObject}.
     */
    public int recoverStuckCommits() {
        Instant now = Instant.now();
        Instant cutoff = now.minus(properties.stuckCommitAfter());
        List<StorageObjectEntity> stuckRows = storageObjectRepository.findStuckCommitting(
                cutoff, PageRequest.of(0, properties.batchSize()));

        int recovered = 0;
        for (StorageObjectEntity entity : stuckRows) {
            Optional<ObjectMetadata> metadata = objectStorageProvider.headObject(
                    entity.getBucket(), entity.getObjectKey());

            VerifiedObject verified = null;
            if (metadata.isPresent()) {
                try {
                    verified = objectIntegrityVerifier.verifyCommittedObject(
                            entity, entity.getExpectedChecksum(), metadata.get());
                } catch (ApiException ex) {
                    if (ex.getErrorCode() == ErrorCode.STORAGE_UNAVAILABLE) {
                        log.warn(
                                "Skipping stuck commit recovery uploadId={} due to storage unavailability",
                                entity.getUploadId(),
                                ex);
                        continue;
                    }
                    log.warn(
                            "Stuck commit uploadId={} failed integrity verification ({})",
                            entity.getUploadId(),
                            ex.getErrorCode());
                }
            }

            if (verified != null) {
                CommitOutcome outcome = uploadLifecycleService.finalizeCommit(
                        entity, verified, UUID.randomUUID().toString(), Instant.now());
                if (outcome == CommitOutcome.COMMITTED) {
                    recovered++;
                    log.info("Recovered stuck commit uploadId={} -> COMMITTED", entity.getUploadId());
                } else if (outcome == CommitOutcome.TOMBSTONED) {
                    recovered++;
                    log.info(
                            "Recovered tombstoned stuck commit uploadId={} -> FAILED (cleanup=DELETE_OBJECT)",
                            entity.getUploadId());
                } else if (outcome == CommitOutcome.QUOTA_EXCEEDED) {
                    recovered++;
                    log.warn(
                            "Stuck commit uploadId={} exceeded group quota -> FAILED (cleanup=DELETE_OBJECT)",
                            entity.getUploadId());
                }
            } else {
                CleanupKind kind = metadata.isPresent() ? CleanupKind.DELETE_OBJECT : CleanupKind.ABORT_MP;
                boolean failed = uploadLifecycleService.transitionWithCleanup(
                        entity,
                        List.of(StorageObjectStatus.COMMITTING),
                        StorageObjectStatus.FAILED,
                        kind,
                        Instant.now());
                if (failed) {
                    recovered++;
                    log.warn(
                            "Recovered stuck commit uploadId={} -> FAILED (cleanup={})",
                            entity.getUploadId(),
                            kind);
                }
            }
        }
        return recovered;
    }

    private void executeCleanupTask(StorageCleanupEntity task, int[] attemptsHolder) {
        switch (task.getKind()) {
            case ABORT_MP -> {
                if (task.getProviderUploadId() != null && !task.getProviderUploadId().isBlank()) {
                    objectStorageProvider.abortMultipart(
                            task.getBucket(), task.getObjectKey(), task.getProviderUploadId());
                } else {
                    List<String> uploadIds = objectStorageProvider.listMultipartUploads(
                            task.getBucket(), task.getObjectKey());
                    for (String uploadId : uploadIds) {
                        objectStorageProvider.abortMultipart(task.getBucket(), task.getObjectKey(), uploadId);
                    }
                }
            }
            case DELETE_OBJECT -> objectStorageProvider.deleteObject(task.getBucket(), task.getObjectKey());
            case DELETE_PREFIX -> executeDeletePrefix(task, attemptsHolder);
        }
    }

    private void executeDeletePrefix(StorageCleanupEntity task, int[] attemptsHolder) {
        String cursor = task.getCursor();
        while (true) {
            DeletePrefixBatchResult batch = objectStorageProvider.deletePrefixBatch(
                    task.getBucket(), task.getObjectKey(), cursor, DELETE_PREFIX_BATCH_SIZE);
            if (!batch.truncated()) {
                return;
            }
            cursor = batch.nextContinuationToken();
            Instant extendedLease = Instant.now().plus(properties.leaseDuration());
            storageCleanupRepository.checkpointCursorAndExtendLease(task.getId(), cursor, extendedLease);
            attemptsHolder[0] = 0;
        }
    }

    private static String formatError(Throwable ex) {
        String raw = ex.getMessage() != null && !ex.getMessage().isBlank()
                ? ex.getClass().getSimpleName() + ": " + ex.getMessage()
                : ex.getClass().getName();
        return raw.length() <= MAX_ERROR_LENGTH ? raw : raw.substring(0, MAX_ERROR_LENGTH);
    }

    private Duration computeBackoff(int attempts) {
        long multiplier = 1L << Math.min(attempts - 1, 10);
        Duration candidate = BASE_BACKOFF.multipliedBy(multiplier);
        return candidate.compareTo(properties.maxBackoff()) > 0 ? properties.maxBackoff() : candidate;
    }
}
