package com.mediamesh.ingestion.features.uploads.complete;

import com.mediamesh.ingestion.common.exception.ApiException;
import com.mediamesh.ingestion.common.exception.ErrorCode;
import com.mediamesh.ingestion.security.CorrelationIdFilter;
import com.mediamesh.ingestion.storage.lifecycle.UploadLifecycleService;
import com.mediamesh.ingestion.storage.lifecycle.UploadLifecycleService.ClaimOutcome;
import com.mediamesh.ingestion.storage.lifecycle.UploadLifecycleService.CommitOutcome;
import com.mediamesh.ingestion.storage.persistence.CleanupKind;
import com.mediamesh.ingestion.storage.persistence.StorageObjectEntity;
import com.mediamesh.ingestion.storage.persistence.StorageObjectStatus;
import com.mediamesh.ingestion.storage.provider.ObjectStorageProvider;
import com.mediamesh.ingestion.storage.provider.ObjectStorageProvider.CompletedPartSpec;
import com.mediamesh.ingestion.storage.provider.ObjectStorageProvider.UploadedPart;
import com.mediamesh.ingestion.storage.verification.Crc32cCombiner;
import com.mediamesh.ingestion.storage.verification.ObjectIntegrityVerifier;
import com.mediamesh.ingestion.storage.verification.ObjectIntegrityVerifier.VerifiedObject;
import com.mediamesh.ingestion.storage.verification.UploadedPartsVerifier;
import com.mediamesh.ingestion.storage.verification.UploadedPartsVerifier.PartsVerificationResult;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

/**
 * Handles upload verification and atomic commit using {@code TX1 / S3 / TX2} boundaries.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class CompleteUploadHandler {

    private static final int COMMIT_RETRY_AFTER_SECONDS = 2;
    private static final int MAX_CHECKSUM_MISMATCH_RETRIES = 3;

    private final UploadLifecycleService uploadLifecycleService;
    private final ObjectStorageProvider objectStorageProvider;
    private final UploadedPartsVerifier uploadedPartsVerifier;
    private final ObjectIntegrityVerifier objectIntegrityVerifier;

    public CompleteUploadResponse handle(UUID uploadId, UUID userId, CompleteUploadRequest request) {
        String expectedChecksum = Crc32cCombiner.requireValidBase64(
                request.expectedChecksum(), "expectedChecksum");
        StorageObjectEntity entity = uploadLifecycleService.requireOwnedActiveMemberUpload(uploadId, userId);

        Instant now = Instant.now();
        ClaimOutcome claimOutcome = uploadLifecycleService.claimForCommit(entity, expectedChecksum, now);
        if (claimOutcome != ClaimOutcome.CLAIMED) {
            return resolveUnclaimed(uploadId, expectedChecksum, claimOutcome, now);
        }

        List<UploadedPart> s3Parts;
        try {
            s3Parts = objectStorageProvider.listParts(
                    entity.getBucket(), entity.getObjectKey(), entity.getProviderUploadId());
        } catch (RuntimeException ex) {
            uploadLifecycleService.rollbackCommitToPending(uploadId);
            throw ex;
        }

        List<CompletedPartSpec> specs = verifyPartsOrFail(entity, s3Parts, expectedChecksum);

        try {
            objectStorageProvider.completeMultipart(
                    entity.getBucket(),
                    entity.getObjectKey(),
                    entity.getProviderUploadId(),
                    specs,
                    expectedChecksum);
        } catch (ApiException ex) {
            if (ex.getErrorCode() == ErrorCode.CHECKSUM_MISMATCH) {
                uploadLifecycleService.recordChecksumMismatch(entity, MAX_CHECKSUM_MISMATCH_RETRIES);
            }
            throw ex;
        }

        // Post-assembly: CompleteMultipartUpload has succeeded, so we can no longer roll back to PENDING.
        VerifiedObject verified;
        try {
            verified = objectIntegrityVerifier.verifyCommittedObject(entity, expectedChecksum);
        } catch (ApiException ex) {
            if (ex.getErrorCode() != ErrorCode.STORAGE_UNAVAILABLE) {
                uploadLifecycleService.transitionWithCleanup(
                        entity,
                        List.of(StorageObjectStatus.COMMITTING),
                        StorageObjectStatus.FAILED,
                        CleanupKind.DELETE_OBJECT,
                        Instant.now());
            }
            throw ex;
        }

        String correlationId = CorrelationIdFilter.getCurrentCorrelationId();
        CommitOutcome commitOutcome = uploadLifecycleService.finalizeCommit(
                entity, verified, correlationId, Instant.now());

        if (commitOutcome == CommitOutcome.TOMBSTONED) {
            throw ApiException.gone("Media, library, or group has been deleted");
        }
        if (commitOutcome == CommitOutcome.QUOTA_EXCEEDED) {
            throw ApiException.quotaExceeded(
                    "Uploaded object size (" + verified.sizeBytes() + " bytes) exceeds group storage quota");
        }
        if (commitOutcome != CommitOutcome.COMMITTED) {
            throw ApiException.conflict("Upload state changed concurrently during commit");
        }

        log.info(
                "Committed uploadId={} mediaId={} verifiedSizeBytes={} checksumAlgorithm={}",
                uploadId,
                entity.getMediaId(),
                verified.sizeBytes(),
                verified.checksumAlgorithm());

        return new CompleteUploadResponse(
                uploadId,
                entity.getMediaId(),
                StorageObjectStatus.COMMITTED.toOpenApiStatus(),
                verified.sizeBytes(),
                verified.checksum(),
                verified.etag());
    }

    /**
     * Resolves a complete request that could not claim the upload. Completion is idempotent at
     * the resource level: if the upload is already {@code COMMITTED} with the same expected
     * checksum (e.g. a retry after another request or key won the commit), the original
     * committed result is returned instead of a conflict.
     */
    private CompleteUploadResponse resolveUnclaimed(
            UUID uploadId, String expectedChecksum, ClaimOutcome claimOutcome, Instant now) {
        if (claimOutcome == ClaimOutcome.TOMBSTONED) {
            throw ApiException.gone("Media, library, or group has been deleted");
        }
        StorageObjectEntity current = uploadLifecycleService.requireUpload(uploadId);
        if (current.getStatus() == StorageObjectStatus.COMMITTED
                && expectedChecksum.equals(current.getExpectedChecksum())) {
            log.info("Replaying committed result for uploadId={} mediaId={}", uploadId, current.getMediaId());
            return new CompleteUploadResponse(
                    uploadId,
                    current.getMediaId(),
                    StorageObjectStatus.COMMITTED.toOpenApiStatus(),
                    current.getActualSize(),
                    current.getChecksum(),
                    current.getEtag());
        }
        if (current.getStatus() == StorageObjectStatus.PENDING && !current.getExpiresAt().isAfter(now)) {
            throw ApiException.gone("Upload session has expired");
        }
        switch (current.getStatus()) {
            case COMMITTING -> throw ApiException.commitInProgress(COMMIT_RETRY_AFTER_SECONDS);
            case EXPIRED, ABORTED -> throw ApiException.gone(
                    "Upload cannot be committed in state: " + current.getStatus());
            default -> throw ApiException.conflict(
                    "Upload cannot be committed in state: " + current.getStatus());
        }
    }

    private List<CompletedPartSpec> verifyPartsOrFail(
            StorageObjectEntity entity,
            List<UploadedPart> s3Parts,
            String expectedChecksum) {
        PartsVerificationResult result = uploadedPartsVerifier.verify(entity, s3Parts, expectedChecksum);
        return switch (result) {
            case PartsVerificationResult.Verified verified -> verified.specs();
            case PartsVerificationResult.DuplicatePart dup -> {
                failCommitAbortMp(entity);
                throw ApiException.conflict("Duplicate part number reported by storage: " + dup.partNumber());
            }
            case PartsVerificationResult.MissingParts missing -> {
                uploadLifecycleService.rollbackCommitToPending(entity.getUploadId());
                throw ApiException.partsMissing(
                        "Missing uploaded parts " + missing.missingPartNumbers() + " of " + entity.getTotalParts(),
                        missing.missingPartNumbers());
            }
            case PartsVerificationResult.UnexpectedPartCount ignored -> {
                failCommitAbortMp(entity);
                throw ApiException.sizeMismatch(entity.getDeclaredSize(), -1L);
            }
            case PartsVerificationResult.BadParts bad -> {
                uploadLifecycleService.recordChecksumMismatch(entity, MAX_CHECKSUM_MISMATCH_RETRIES);
                throw ApiException.checksumMismatch(
                        "Part checksum or size mismatch for parts " + bad.badPartNumbers(),
                        bad.badPartNumbers());
            }
            case PartsVerificationResult.CompositeChecksumMismatch mismatch -> {
                uploadLifecycleService.rollbackCommitToPending(entity.getUploadId());
                throw ApiException.compositeChecksumInvalid(
                        "Combined part CRC32C (" + mismatch.computedComposite()
                                + ") does not match expectedChecksum (" + mismatch.expectedChecksum()
                                + "); re-uploading parts will not fix a composite calculation mismatch");
            }
        };
    }

    private void failCommitAbortMp(StorageObjectEntity entity) {
        uploadLifecycleService.transitionWithCleanup(
                entity,
                List.of(StorageObjectStatus.COMMITTING),
                StorageObjectStatus.FAILED,
                CleanupKind.ABORT_MP,
                Instant.now());
    }
}
