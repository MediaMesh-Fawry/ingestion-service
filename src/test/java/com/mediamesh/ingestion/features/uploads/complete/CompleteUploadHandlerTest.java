package com.mediamesh.ingestion.features.uploads.complete;

import com.mediamesh.ingestion.storage.verification.Crc32cTestHelper;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.mediamesh.ingestion.common.exception.ApiException;
import com.mediamesh.ingestion.common.exception.ErrorCode;
import com.mediamesh.ingestion.common.config.S3Properties;
import com.mediamesh.ingestion.messaging.EventPublisher;
import com.mediamesh.ingestion.storage.lifecycle.TombstoneChecker;
import com.mediamesh.ingestion.storage.lifecycle.UploadLifecycleService;
import com.mediamesh.ingestion.storage.policy.AccessChecker;
import com.mediamesh.ingestion.storage.policy.AllowAllAccessChecker;
import com.mediamesh.ingestion.storage.quota.QuotaService;
import com.mediamesh.ingestion.storage.persistence.CleanupKind;
import com.mediamesh.ingestion.storage.persistence.DeletedGroupTombstoneRepository;
import com.mediamesh.ingestion.storage.persistence.DeletedLibraryTombstoneRepository;
import com.mediamesh.ingestion.storage.persistence.DeletedMediaTombstoneRepository;
import com.mediamesh.ingestion.storage.persistence.StorageCleanupEntity;
import com.mediamesh.ingestion.storage.persistence.StorageCleanupRepository;
import com.mediamesh.ingestion.storage.persistence.StorageObjectEntity;
import com.mediamesh.ingestion.storage.persistence.StorageObjectRepository;
import com.mediamesh.ingestion.storage.persistence.StorageObjectStatus;
import com.mediamesh.ingestion.storage.provider.ObjectStorageProvider;
import com.mediamesh.ingestion.storage.provider.ObjectStorageProvider.UploadedPart;
import com.mediamesh.ingestion.storage.verification.ObjectIntegrityVerifier;
import com.mediamesh.ingestion.storage.verification.UploadedPartsVerifier;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.SimpleTransactionStatus;
import org.springframework.transaction.support.TransactionTemplate;

class CompleteUploadHandlerTest {

    private static final long MIB = 1024L * 1024L;

    private final StorageObjectRepository objectRepo = mock(StorageObjectRepository.class);
    private final StorageCleanupRepository cleanupRepo = mock(StorageCleanupRepository.class);
    private final DeletedMediaTombstoneRepository mediaTombstoneRepo = mock(DeletedMediaTombstoneRepository.class);
    private final DeletedLibraryTombstoneRepository libraryTombstoneRepo = mock(
            DeletedLibraryTombstoneRepository.class);
    private final DeletedGroupTombstoneRepository groupTombstoneRepo = mock(DeletedGroupTombstoneRepository.class);
    private final ObjectStorageProvider storageProvider = mock(ObjectStorageProvider.class);
    private final ObjectIntegrityVerifier integrityVerifier = mock(ObjectIntegrityVerifier.class);
    private final EventPublisher eventPublisher = mock(EventPublisher.class);
    private final S3Properties s3Properties = new S3Properties(
            "http://localhost:9000", null, "us-east-1", "a", "s",
            "mediamesh-raw", "mediamesh-processed", true, true,
            Duration.ofMinutes(20), Duration.ofSeconds(30), Duration.ofHours(24), Duration.ofDays(7),
            5_497_558_138_880L, 65_536);
    private final TransactionTemplate txTemplate = new TransactionTemplate(new PlatformTransactionManager() {
        @Override
        public org.springframework.transaction.TransactionStatus getTransaction(
                org.springframework.transaction.TransactionDefinition definition) {
            return new SimpleTransactionStatus();
        }

        @Override
        public void commit(org.springframework.transaction.TransactionStatus status) {
        }

        @Override
        public void rollback(org.springframework.transaction.TransactionStatus status) {
        }
    });

    private final TombstoneChecker tombstoneChecker = new TombstoneChecker(
            mediaTombstoneRepo, libraryTombstoneRepo, groupTombstoneRepo);
    private final AccessChecker accessChecker = new AllowAllAccessChecker();
    private final QuotaService quotaService = mock(QuotaService.class);
    private final UploadLifecycleService lifecycleService = new UploadLifecycleService(
            objectRepo, cleanupRepo, tombstoneChecker, accessChecker, quotaService, eventPublisher, s3Properties,
            txTemplate);

    private final CompleteUploadHandler handler = new CompleteUploadHandler(
            lifecycleService,
            storageProvider,
            new UploadedPartsVerifier(s3Properties),
            integrityVerifier);

    @Test
    void partSizeMismatchRollsBackOnFirstTwoAndAbortsOnThird() {
        UUID uploadId = UUID.randomUUID();
        UUID userId = UUID.randomUUID();
        String s3Crc = Crc32cTestHelper.computeBase64(new byte[] { 1, 2, 3 });

        StorageObjectEntity entity = sampleEntity(uploadId, userId, 0);
        when(objectRepo.findById(uploadId)).thenReturn(Optional.of(entity));
        when(objectRepo.claimForCommit(eq(uploadId), eq(s3Crc), any())).thenReturn(1);
        when(storageProvider.listParts("mediamesh-raw", entity.getObjectKey(), "mp-1"))
                .thenReturn(List.of(new UploadedPart(1, 4 * MIB, "e1", s3Crc)));

        CompleteUploadRequest req = new CompleteUploadRequest(s3Crc);

        // Attempt 1 (DB returns PENDING): rolls back, does not fail/abort
        when(objectRepo.recordChecksumMismatch(uploadId, 3)).thenReturn(Optional.of("PENDING"));
        assertThatThrownBy(() -> handler.handle(uploadId, userId, req))
                .isInstanceOf(ApiException.class)
                .satisfies(e -> {
                    ApiException ex = (ApiException) e;
                    assertThat(ex.getErrorCode()).isEqualTo(ErrorCode.CHECKSUM_MISMATCH);
                    assertThat(ex.getProperties()).containsEntry("badParts", List.of(1));
                });
        verify(objectRepo).recordChecksumMismatch(uploadId, 3);
        verify(cleanupRepo, never()).save(any());

        // Attempt 3 (stale in-memory count=0, DB atomically returns FAILED): fails and enqueues ABORT_MP
        StorageObjectEntity staleEntity = sampleEntity(uploadId, userId, 0);
        when(objectRepo.findById(uploadId)).thenReturn(Optional.of(staleEntity));
        when(storageProvider.listParts("mediamesh-raw", staleEntity.getObjectKey(), "mp-1"))
                .thenReturn(List.of(new UploadedPart(1, 4 * MIB, "e1", s3Crc)));
        when(objectRepo.recordChecksumMismatch(uploadId, 3)).thenReturn(Optional.of("FAILED"));

        assertThatThrownBy(() -> handler.handle(uploadId, userId, req))
                .isInstanceOf(ApiException.class)
                .extracting(e -> ((ApiException) e).getErrorCode())
                .isEqualTo(ErrorCode.CHECKSUM_MISMATCH);

        verify(objectRepo, org.mockito.Mockito.times(2)).recordChecksumMismatch(uploadId, 3);
        ArgumentCaptor<StorageCleanupEntity> captor = ArgumentCaptor.forClass(StorageCleanupEntity.class);
        verify(cleanupRepo).save(captor.capture());
        assertThat(captor.getValue().getKind()).isEqualTo(CleanupKind.ABORT_MP);
        assertThat(captor.getValue().getProviderUploadId()).isEqualTo("mp-1");
    }

    @Test
    void postAssemblyFailureDeletesObjectAndCannotRollBack() {
        UUID uploadId = UUID.randomUUID();
        UUID userId = UUID.randomUUID();
        String crc = Crc32cTestHelper.computeBase64(new byte[] { 1, 2, 3 });

        StorageObjectEntity entity = sampleEntity(uploadId, userId, 0);
        when(objectRepo.findById(uploadId)).thenReturn(Optional.of(entity));
        when(objectRepo.claimForCommit(eq(uploadId), eq(crc), any())).thenReturn(1);
        when(storageProvider.listParts("mediamesh-raw", entity.getObjectKey(), "mp-1"))
                .thenReturn(List.of(new UploadedPart(1, 8 * MIB, "e1", crc)));
        when(integrityVerifier.verifyCommittedObject(entity, crc))
                .thenThrow(ApiException.checksumMismatch("post-assembly mismatch"));
        when(objectRepo.transitionStatus(
                uploadId,
                List.of(StorageObjectStatus.COMMITTING),
                StorageObjectStatus.FAILED)).thenReturn(1);

        CompleteUploadRequest req = new CompleteUploadRequest(crc);

        assertThatThrownBy(() -> handler.handle(uploadId, userId, req))
                .isInstanceOf(ApiException.class)
                .extracting(e -> ((ApiException) e).getErrorCode())
                .isEqualTo(ErrorCode.CHECKSUM_MISMATCH);

        verify(objectRepo, never()).rollbackCommitToPending(any());
        ArgumentCaptor<StorageCleanupEntity> captor = ArgumentCaptor.forClass(StorageCleanupEntity.class);
        verify(cleanupRepo).save(captor.capture());
        assertThat(captor.getValue().getKind()).isEqualTo(CleanupKind.DELETE_OBJECT);
    }

    @Test
    void fullObjectChecksumEnabledAllowsOmittingClientPartsAndUsesStorageChecksums() {
        UUID uploadId = UUID.randomUUID();
        UUID userId = UUID.randomUUID();
        String crc = Crc32cTestHelper.computeBase64(new byte[] { 1, 2, 3 });

        StorageObjectEntity entity = sampleEntity(uploadId, userId, 0);
        when(objectRepo.findById(uploadId)).thenReturn(Optional.of(entity));
        when(objectRepo.claimForCommit(eq(uploadId), eq(crc), any())).thenReturn(1);
        when(storageProvider.listParts("mediamesh-raw", entity.getObjectKey(), "mp-1"))
                .thenReturn(List.of(new UploadedPart(1, 8 * MIB, "e1", crc)));
        when(integrityVerifier.verifyCommittedObject(entity, crc))
                .thenReturn(new ObjectIntegrityVerifier.VerifiedObject(8 * MIB, "e1-1", crc, "CRC32C", "FULL_OBJECT"));
        when(objectRepo.markCommittedWithActualSize(
                uploadId, 8 * MIB, "e1-1", crc, "CRC32C", "FULL_OBJECT"))
                .thenReturn(1);
        when(quotaService.tryCommitUpload(eq(entity.getGroupId()), eq(uploadId), eq(8 * MIB), eq(8 * MIB), any()))
                .thenReturn(true);

        CompleteUploadResponse response = handler.handle(uploadId, userId, new CompleteUploadRequest(crc));

        assertThat(response.checksum()).isEqualTo(crc);
        assertThat(response.verifiedSizeBytes()).isEqualTo(8 * MIB);
    }

    @Test
    void fullObjectChecksumDisabledCompletesWithoutClientPartsAndOmitsPartCrc() {
        S3Properties flagOff = new S3Properties(
                "http://localhost:9000", null, "us-east-1", "a", "s",
                "mediamesh-raw", "mediamesh-processed", true, false,
                Duration.ofMinutes(20), Duration.ofSeconds(30), Duration.ofHours(24), Duration.ofDays(7),
                5_497_558_138_880L, 65_536);
        UploadLifecycleService flagOffLifecycle = new UploadLifecycleService(
                objectRepo, cleanupRepo, tombstoneChecker, accessChecker, quotaService, eventPublisher, flagOff,
                txTemplate);
        CompleteUploadHandler flagOffHandler = new CompleteUploadHandler(
                flagOffLifecycle,
                storageProvider,
                new UploadedPartsVerifier(flagOff),
                integrityVerifier);

        UUID uploadId = UUID.randomUUID();
        UUID userId = UUID.randomUUID();
        String crc = Crc32cTestHelper.computeBase64(new byte[] { 1, 2, 3 });

        // Storage returns no part CRC (flag off): completes with null spec CRC, sizes
        // verified only
        StorageObjectEntity entity = sampleEntity(uploadId, userId, 0);
        when(objectRepo.findById(uploadId)).thenReturn(Optional.of(entity));
        when(objectRepo.claimForCommit(eq(uploadId), eq(crc), any())).thenReturn(1);
        when(storageProvider.listParts("mediamesh-raw", entity.getObjectKey(), "mp-1"))
                .thenReturn(List.of(new UploadedPart(1, 8 * MIB, "e1", null)));
        when(integrityVerifier.verifyCommittedObject(entity, crc))
                .thenReturn(new ObjectIntegrityVerifier.VerifiedObject(8 * MIB, "e1-1", null, null, null));
        when(objectRepo.markCommittedWithActualSize(
                uploadId, 8 * MIB, "e1-1", null, null, null))
                .thenReturn(1);
        when(quotaService.tryCommitUpload(eq(entity.getGroupId()), eq(uploadId), eq(8 * MIB), eq(8 * MIB), any()))
                .thenReturn(true);

        CompleteUploadResponse response = flagOffHandler.handle(
                uploadId, userId, new CompleteUploadRequest(crc));

        assertThat(response.checksum()).isNull();
        @SuppressWarnings("unchecked")
        ArgumentCaptor<List<ObjectStorageProvider.CompletedPartSpec>> specsCaptor = ArgumentCaptor.forClass(List.class);
        verify(storageProvider).completeMultipart(
                eq("mediamesh-raw"), eq(entity.getObjectKey()), eq("mp-1"), specsCaptor.capture(), eq(crc));
        assertThat(specsCaptor.getValue().get(0).checksumCrc32c()).isNull();
    }

    @Test
    void tombstonedMediaInTx1AbortsUploadAndReturns410() {
        UUID uploadId = UUID.randomUUID();
        UUID userId = UUID.randomUUID();
        String crc = Crc32cTestHelper.computeBase64(new byte[] { 1, 2, 3 });
        StorageObjectEntity entity = sampleEntity(uploadId, userId, 0);

        when(objectRepo.findById(uploadId)).thenReturn(Optional.of(entity));
        when(mediaTombstoneRepo.existsById(entity.getMediaId())).thenReturn(true);
        when(objectRepo.transitionStatus(eq(uploadId), any(), eq(StorageObjectStatus.ABORTED)))
                .thenReturn(1);

        assertThatThrownBy(() -> handler.handle(uploadId, userId, new CompleteUploadRequest(crc)))
                .isInstanceOf(ApiException.class)
                .extracting(ex -> ((ApiException) ex).getErrorCode())
                .isEqualTo(ErrorCode.GONE);

        verify(cleanupRepo).save(argThat(task -> task.getKind() == CleanupKind.ABORT_MP));
        verify(storageProvider, never()).completeMultipart(any(), any(), any(), any(), any());
        verify(eventPublisher, never()).mediaUploaded(any());
    }

    @Test
    void tombstonedMediaInTx2FailsUploadEnqueuesDeleteAndEmitsNoEvent() {
        UUID uploadId = UUID.randomUUID();
        UUID userId = UUID.randomUUID();
        String crc = Crc32cTestHelper.computeBase64(new byte[] { 1, 2, 3 });
        StorageObjectEntity entity = sampleEntity(uploadId, userId, 0);

        when(objectRepo.findById(uploadId)).thenReturn(Optional.of(entity));
        when(mediaTombstoneRepo.existsById(entity.getMediaId())).thenReturn(false, true);
        when(groupTombstoneRepo.existsById(entity.getGroupId())).thenReturn(false);
        when(objectRepo.claimForCommit(eq(uploadId), eq(crc), any())).thenReturn(1);
        when(storageProvider.listParts("mediamesh-raw", entity.getObjectKey(), "mp-1"))
                .thenReturn(List.of(new UploadedPart(1, 8 * MIB, "e1", crc)));
        when(integrityVerifier.verifyCommittedObject(entity, crc))
                .thenReturn(new ObjectIntegrityVerifier.VerifiedObject(8 * MIB, "e1-1", crc, "CRC32C", "FULL_OBJECT"));
        when(objectRepo.transitionStatus(eq(uploadId), any(), eq(StorageObjectStatus.FAILED)))
                .thenReturn(1);

        assertThatThrownBy(() -> handler.handle(uploadId, userId, new CompleteUploadRequest(crc)))
                .isInstanceOf(ApiException.class)
                .extracting(ex -> ((ApiException) ex).getErrorCode())
                .isEqualTo(ErrorCode.GONE);

        verify(cleanupRepo).save(argThat(task -> task.getKind() == CleanupKind.DELETE_OBJECT));
        verify(objectRepo, never()).markCommittedWithActualSize(any(), anyLong(), any(), any(), any(), any());
        verify(eventPublisher, never()).mediaUploaded(any());
    }

    @Test
    void libraryTombstoneRejectsCompleteAndAbortsWithoutEmittingEvent() {
        UUID uploadId = UUID.randomUUID();
        UUID userId = UUID.randomUUID();
        String crc = Crc32cTestHelper.computeBase64(new byte[] { 1, 2, 3 });
        StorageObjectEntity entity = sampleEntity(uploadId, userId, 0);

        when(objectRepo.findById(uploadId)).thenReturn(Optional.of(entity));
        when(mediaTombstoneRepo.existsById(entity.getMediaId())).thenReturn(false);
        when(libraryTombstoneRepo.existsById(entity.getLibraryId())).thenReturn(true);
        when(objectRepo.transitionStatus(eq(uploadId), any(), eq(StorageObjectStatus.ABORTED)))
                .thenReturn(1);

        assertThatThrownBy(() -> handler.handle(uploadId, userId, new CompleteUploadRequest(crc)))
                .isInstanceOf(ApiException.class)
                .extracting(ex -> ((ApiException) ex).getErrorCode())
                .isEqualTo(ErrorCode.GONE);

        verify(cleanupRepo).save(argThat(task -> task.getKind() == CleanupKind.ABORT_MP));
        verify(objectRepo, never()).claimForCommit(any(), any(), any());
        verify(eventPublisher, never()).mediaUploaded(any());
    }

    @Test
    void commitQuotaOverrunRejectsWith413MarksFailedEnqueuesDeleteAndReleasesReserved() {
        UUID uploadId = UUID.randomUUID();
        UUID userId = UUID.randomUUID();
        String crc = Crc32cTestHelper.computeBase64(new byte[] { 1, 2, 3 });
        StorageObjectEntity entity = sampleEntity(uploadId, userId, 0);

        when(objectRepo.findById(uploadId)).thenReturn(Optional.of(entity));
        when(objectRepo.claimForCommit(eq(uploadId), eq(crc), any())).thenReturn(1);
        when(storageProvider.listParts("mediamesh-raw", entity.getObjectKey(), "mp-1"))
                .thenReturn(List.of(new UploadedPart(1, 8 * MIB, "e1", crc)));
        when(integrityVerifier.verifyCommittedObject(entity, crc))
                .thenReturn(new ObjectIntegrityVerifier.VerifiedObject(8 * MIB, "e1-1", crc, "CRC32C", "FULL_OBJECT"));
        when(objectRepo.markCommittedWithActualSize(
                uploadId, 8 * MIB, "e1-1", crc, "CRC32C", "FULL_OBJECT"))
                .thenReturn(1);
        when(quotaService.tryCommitUpload(eq(entity.getGroupId()), eq(uploadId), eq(8 * MIB), eq(8 * MIB), any()))
                .thenReturn(false);
        when(objectRepo.transitionStatus(
                uploadId, List.of(StorageObjectStatus.COMMITTING), StorageObjectStatus.FAILED))
                .thenReturn(1);

        assertThatThrownBy(() -> handler.handle(uploadId, userId, new CompleteUploadRequest(crc)))
                .isInstanceOf(ApiException.class)
                .satisfies(e -> {
                    ApiException ex = (ApiException) e;
                    assertThat(ex.getErrorCode()).isEqualTo(ErrorCode.QUOTA_EXCEEDED);
                    assertThat(ex.getStatus().value()).isEqualTo(413);
                });

        verify(quotaService).releaseReserved(eq(entity.getGroupId()), eq(uploadId), eq(8 * MIB), any());
        verify(cleanupRepo).save(argThat(task -> task.getKind() == CleanupKind.DELETE_OBJECT));
        verify(eventPublisher, never()).mediaUploaded(any());
    }

    @Test
    void retryAfterCommitWithSameChecksumReplaysCommittedResult() {
        UUID uploadId = UUID.randomUUID();
        UUID userId = UUID.randomUUID();
        String crc = Crc32cTestHelper.computeBase64(new byte[] { 1, 2, 3 });
        StorageObjectEntity committed = committedEntity(uploadId, userId, crc);

        when(objectRepo.findById(uploadId)).thenReturn(Optional.of(committed));
        when(objectRepo.claimForCommit(eq(uploadId), eq(crc), any())).thenReturn(0);

        CompleteUploadResponse response = handler.handle(uploadId, userId, new CompleteUploadRequest(crc));

        assertThat(response.uploadId()).isEqualTo(uploadId);
        assertThat(response.mediaId()).isEqualTo(committed.getMediaId());
        assertThat(response.status()).isEqualTo(StorageObjectStatus.COMMITTED.toOpenApiStatus());
        assertThat(response.verifiedSizeBytes()).isEqualTo(8 * MIB);
        assertThat(response.etag()).isEqualTo("etag-1");
        verify(storageProvider, never()).listParts(any(), any(), any());
        verify(storageProvider, never()).completeMultipart(any(), any(), any(), any(), any());
        verify(eventPublisher, never()).mediaUploaded(any());
    }

    @Test
    void retryAfterCommitWithDifferentChecksumIsConflict() {
        UUID uploadId = UUID.randomUUID();
        UUID userId = UUID.randomUUID();
        StorageObjectEntity committed = committedEntity(
                uploadId, userId, Crc32cTestHelper.computeBase64(new byte[] { 1, 2, 3 }));
        String otherCrc = Crc32cTestHelper.computeBase64(new byte[] { 9, 9, 9 });

        when(objectRepo.findById(uploadId)).thenReturn(Optional.of(committed));
        when(objectRepo.claimForCommit(eq(uploadId), eq(otherCrc), any())).thenReturn(0);

        assertThatThrownBy(() -> handler.handle(uploadId, userId, new CompleteUploadRequest(otherCrc)))
                .isInstanceOf(ApiException.class)
                .extracting(ex -> ((ApiException) ex).getErrorCode())
                .isEqualTo(ErrorCode.CONFLICT);
    }

    private static StorageObjectEntity committedEntity(UUID uploadId, UUID userId, String expectedChecksum) {
        return StorageObjectEntity.builder()
                .uploadId(uploadId)
                .mediaId(UUID.randomUUID())
                .groupId(UUID.randomUUID())
                .libraryId(UUID.randomUUID())
                .userId(userId)
                .fileName("test.mp4")
                .bucket("mediamesh-raw")
                .objectKey("raw/g/" + UUID.randomUUID())
                .providerUploadId("mp-1")
                .status(StorageObjectStatus.COMMITTED)
                .declaredSize(8 * MIB)
                .actualSize(8 * MIB)
                .etag("etag-1")
                .expectedChecksum(expectedChecksum)
                .partSize(8 * MIB)
                .totalParts(1)
                .contentType("video/mp4")
                .expiresAt(Instant.now().plusSeconds(3600))
                .build();
    }

    private static StorageObjectEntity sampleEntity(UUID uploadId, UUID userId, int mismatchCount) {
        return StorageObjectEntity.builder()
                .uploadId(uploadId)
                .mediaId(UUID.randomUUID())
                .groupId(UUID.randomUUID())
                .libraryId(UUID.randomUUID())
                .userId(userId)
                .fileName("test.mp4")
                .bucket("mediamesh-raw")
                .objectKey("raw/g/" + UUID.randomUUID())
                .providerUploadId("mp-1")
                .status(StorageObjectStatus.PENDING)
                .declaredSize(8 * MIB)
                .partSize(8 * MIB)
                .totalParts(1)
                .contentType("video/mp4")
                .checksumMismatchCount(mismatchCount)
                .expiresAt(Instant.now().plusSeconds(3600))
                .build();
    }
}
