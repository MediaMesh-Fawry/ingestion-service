package com.mediamesh.ingestion.features.cleanup;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.mediamesh.ingestion.common.config.CleanupProperties;
import com.mediamesh.ingestion.common.exception.ApiException;
import com.mediamesh.ingestion.storage.lifecycle.UploadLifecycleService;
import com.mediamesh.ingestion.storage.persistence.CleanupKind;
import com.mediamesh.ingestion.storage.persistence.CleanupStatus;
import com.mediamesh.ingestion.storage.persistence.StorageCleanupEntity;
import com.mediamesh.ingestion.storage.persistence.StorageCleanupRepository;
import com.mediamesh.ingestion.storage.persistence.StorageObjectEntity;
import com.mediamesh.ingestion.storage.persistence.StorageObjectRepository;
import com.mediamesh.ingestion.storage.persistence.StorageObjectStatus;
import com.mediamesh.ingestion.storage.provider.ObjectStorageProvider;
import com.mediamesh.ingestion.storage.provider.ObjectStorageProvider.DeletePrefixBatchResult;
import com.mediamesh.ingestion.storage.verification.ObjectIntegrityVerifier;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

class CleanupWorkerTest {

    private final StorageCleanupRepository cleanupRepository = mock(StorageCleanupRepository.class);
    private final StorageObjectRepository storageObjectRepository = mock(StorageObjectRepository.class);
    private final UploadLifecycleService uploadLifecycleService = mock(UploadLifecycleService.class);
    private final ObjectStorageProvider objectStorageProvider = mock(ObjectStorageProvider.class);
    private final ObjectIntegrityVerifier objectIntegrityVerifier = mock(ObjectIntegrityVerifier.class);
    private final CleanupProperties properties = new CleanupProperties(
            true,
            Duration.ofSeconds(30),
            50,
            Duration.ofMinutes(2),
            Duration.ofMinutes(5),
            Duration.ofHours(1),
            3);

    private final CleanupWorker worker = new CleanupWorker(
            cleanupRepository,
            storageObjectRepository,
            uploadLifecycleService,
            objectStorageProvider,
            objectIntegrityVerifier,
            properties);

    @Test
    void pagedDeletePrefixCheckpointsCursorResetsAttemptsAndResumesFromCursorAfterFailure() {
        StorageCleanupEntity initialTask = StorageCleanupEntity.builder()
                .id(42L)
                .kind(CleanupKind.DELETE_PREFIX)
                .bucket("mediamesh-processed")
                .objectKey("processed/g1/m1/")
                .attempts(2)
                .status(CleanupStatus.PENDING)
                .cursor(null)
                .runAfter(Instant.now().minusSeconds(10))
                .build();

        when(cleanupRepository.claimDueTasksWithLease(any(), any(), eq(50)))
                .thenReturn(List.of(initialTask));
        when(objectStorageProvider.deletePrefixBatch("mediamesh-processed", "processed/g1/m1/", null, 1000))
                .thenReturn(new DeletePrefixBatchResult(1000, "cursor-page-2", true));
        when(objectStorageProvider.deletePrefixBatch("mediamesh-processed", "processed/g1/m1/", "cursor-page-2", 1000))
                .thenThrow(ApiException.storageUnavailable("transient S3 error", null));

        int firstRunSucceeded = worker.drainCleanupQueue();
        assertThat(firstRunSucceeded).isZero();

        var order = inOrder(objectStorageProvider, cleanupRepository);
        order.verify(objectStorageProvider)
                .deletePrefixBatch("mediamesh-processed", "processed/g1/m1/", null, 1000);
        order.verify(cleanupRepository)
                .checkpointCursorAndExtendLease(eq(42L), eq("cursor-page-2"), any(Instant.class));
        order.verify(objectStorageProvider)
                .deletePrefixBatch("mediamesh-processed", "processed/g1/m1/", "cursor-page-2", 1000);

        // Because page 1 succeeded and reset attempts to 0, the failure on page 2 is attempt 1 (< maxAttempts=3)
        ArgumentCaptor<String> errorCaptor = ArgumentCaptor.forClass(String.class);
        order.verify(cleanupRepository)
                .recordFailure(eq(42L), errorCaptor.capture(), any(Instant.class), eq(3));
        assertThat(errorCaptor.getValue()).contains("transient S3 error");
        verify(cleanupRepository, never()).deleteById(42L);

        // Second run claims the task with persisted cursor="cursor-page-2" and finishes without re-deleting page 1
        StorageCleanupEntity resumedTask = StorageCleanupEntity.builder()
                .id(42L)
                .kind(CleanupKind.DELETE_PREFIX)
                .bucket("mediamesh-processed")
                .objectKey("processed/g1/m1/")
                .attempts(1)
                .status(CleanupStatus.PENDING)
                .cursor("cursor-page-2")
                .runAfter(Instant.now().minusSeconds(1))
                .build();
        when(cleanupRepository.claimDueTasksWithLease(any(), any(), eq(50)))
                .thenReturn(List.of(resumedTask));
        doReturn(new DeletePrefixBatchResult(250, null, false))
                .when(objectStorageProvider)
                .deletePrefixBatch("mediamesh-processed", "processed/g1/m1/", "cursor-page-2", 1000);

        int secondRunSucceeded = worker.drainCleanupQueue();
        assertThat(secondRunSucceeded).isEqualTo(1);
        verify(cleanupRepository).deleteById(42L);
    }

    @Test
    void failurePassesMaxAttemptsToRecordFailureAndTruncatesLongError() {
        StorageCleanupEntity task = StorageCleanupEntity.builder()
                .id(99L)
                .kind(CleanupKind.DELETE_OBJECT)
                .bucket("mediamesh-raw")
                .objectKey("raw/g/m")
                .attempts(2)
                .status(CleanupStatus.PENDING)
                .runAfter(Instant.now().minusSeconds(5))
                .build();

        when(cleanupRepository.claimDueTasksWithLease(any(), any(), anyInt()))
                .thenReturn(List.of(task));
        String veryLongMessage = "x".repeat(1500);
        doThrow(new RuntimeException(veryLongMessage))
                .when(objectStorageProvider)
                .deleteObject("mediamesh-raw", "raw/g/m");

        int succeeded = worker.drainCleanupQueue();

        assertThat(succeeded).isZero();
        ArgumentCaptor<String> errorCaptor = ArgumentCaptor.forClass(String.class);
        verify(cleanupRepository).recordFailure(eq(99L), errorCaptor.capture(), any(Instant.class), eq(3));
        assertThat(errorCaptor.getValue()).hasSize(1000);
        verify(cleanupRepository, never()).deleteById(99L);
    }

    @Test
    void recoverStuckCommitsSkipsHeadObjectStorageUnavailableAndProcessesRemainingBatch() {
        StorageObjectEntity failing = sampleCommitting("raw/g/1");
        StorageObjectEntity recoverable = sampleCommitting("raw/g/2");

        when(storageObjectRepository.findStuckCommitting(any(), any())).thenReturn(List.of(failing, recoverable));
        when(objectStorageProvider.headObject("mediamesh-raw", failing.getObjectKey()))
                .thenThrow(ApiException.storageUnavailable("transient S3 error", null));
        when(objectStorageProvider.headObject("mediamesh-raw", recoverable.getObjectKey()))
                .thenReturn(Optional.empty());
        when(uploadLifecycleService.transitionWithCleanup(
                        eq(recoverable),
                        eq(List.of(StorageObjectStatus.COMMITTING)),
                        eq(StorageObjectStatus.FAILED),
                        eq(CleanupKind.ABORT_MP),
                        any()))
                .thenReturn(true);

        int recovered = worker.recoverStuckCommits();

        assertThat(recovered).isEqualTo(1);
        verify(objectStorageProvider).headObject("mediamesh-raw", failing.getObjectKey());
        verify(objectStorageProvider).headObject("mediamesh-raw", recoverable.getObjectKey());
    }

    private static StorageObjectEntity sampleCommitting(String key) {
        return StorageObjectEntity.builder()
                .uploadId(UUID.randomUUID())
                .mediaId(UUID.randomUUID())
                .groupId(UUID.randomUUID())
                .libraryId(UUID.randomUUID())
                .userId(UUID.randomUUID())
                .fileName("clip.mp4")
                .bucket("mediamesh-raw")
                .objectKey(key)
                .status(StorageObjectStatus.COMMITTING)
                .declaredSize(1024L)
                .partSize(1024L)
                .totalParts(1)
                .contentType("video/mp4")
                .expiresAt(Instant.now().plusSeconds(3600))
                .build();
    }
}
