package com.mediamesh.ingestion.features.uploads.status;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.mediamesh.ingestion.common.exception.ApiException;
import com.mediamesh.ingestion.common.exception.ErrorCode;
import com.mediamesh.ingestion.features.uploads.parts.PartsBatchResponse.UploadedPartDto;
import com.mediamesh.ingestion.storage.lifecycle.UploadLifecycleService;
import com.mediamesh.ingestion.storage.persistence.StorageObjectEntity;
import com.mediamesh.ingestion.storage.persistence.StorageObjectStatus;
import com.mediamesh.ingestion.storage.policy.AccessChecker;
import com.mediamesh.ingestion.storage.provider.ObjectStorageProvider;
import com.mediamesh.ingestion.storage.provider.ObjectStorageProvider.UploadedPart;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

class GetUploadStatusHandlerTest {

    private final UploadLifecycleService uploadLifecycleService = mock(UploadLifecycleService.class);
    private final AccessChecker accessChecker = mock(AccessChecker.class);
    private final ObjectStorageProvider objectStorageProvider = mock(ObjectStorageProvider.class);

    private final GetUploadStatusHandler handler =
            new GetUploadStatusHandler(uploadLifecycleService, accessChecker, objectStorageProvider);

    @Test
    void throwsForbiddenWhenRequesterDoesNotOwnUpload() {
        UUID uploadId = UUID.randomUUID();
        UUID otherUserId = UUID.randomUUID();

        when(uploadLifecycleService.requireOwnedUpload(uploadId, otherUserId))
                .thenThrow(ApiException.forbidden("Upload does not belong to the requesting user"));

        assertThatThrownBy(() -> handler.handle(uploadId, otherUserId, false))
                .isInstanceOf(ApiException.class)
                .extracting("errorCode")
                .isEqualTo(ErrorCode.FORBIDDEN);

        verify(objectStorageProvider, never()).listParts(anyString(), anyString(), anyString());
    }

    @Test
    void throwsForbiddenWhenUploaderIsNoLongerActiveGroupMember() {
        UUID uploadId = UUID.randomUUID();
        UUID userId = UUID.randomUUID();
        StorageObjectEntity entity = entityWithStatus(
                uploadId, userId, StorageObjectStatus.PENDING, "provider-1", Instant.now().plus(1, ChronoUnit.HOURS));

        when(uploadLifecycleService.requireOwnedUpload(uploadId, userId)).thenReturn(entity);
        when(accessChecker.isActiveGroupMember(userId, entity.getGroupId())).thenReturn(false);

        assertThatThrownBy(() -> handler.handle(uploadId, userId, false))
                .isInstanceOf(ApiException.class)
                .extracting("errorCode")
                .isEqualTo(ErrorCode.FORBIDDEN);

        verify(objectStorageProvider, never()).listParts(anyString(), anyString(), anyString());
    }

    @Test
    void skipsS3ListPartsByDefaultWhenIncludePartsIsFalse() {
        UUID uploadId = UUID.randomUUID();
        UUID userId = UUID.randomUUID();
        Instant expiresAt = Instant.now().plus(1, ChronoUnit.HOURS);
        StorageObjectEntity entity = entityWithStatus(
                uploadId, userId, StorageObjectStatus.PENDING, "provider-1", expiresAt);

        when(uploadLifecycleService.requireOwnedUpload(uploadId, userId)).thenReturn(entity);
        when(accessChecker.isActiveGroupMember(userId, entity.getGroupId())).thenReturn(true);

        UploadStatusResponse response = handler.handle(uploadId, userId, false);

        assertThat(response.uploadId()).isEqualTo(uploadId);
        assertThat(response.mediaId()).isEqualTo(entity.getMediaId());
        assertThat(response.status()).isEqualTo("UPLOADING");
        assertThat(response.partSizeBytes()).isEqualTo(8_388_608L);
        assertThat(response.totalParts()).isEqualTo(4);
        assertThat(response.expiresAt()).isEqualTo(expiresAt);
        assertThat(response.uploadedParts()).isEmpty();
        assertThat(response.missingPartNumbers()).isEmpty();
        verify(objectStorageProvider, never()).listParts(anyString(), anyString(), anyString());
    }

    @Test
    void returnsSortedUploadedPartsAndMissingPartNumbersWhenIncludePartsIsTrue() {
        UUID uploadId = UUID.randomUUID();
        UUID userId = UUID.randomUUID();
        Instant expiresAt = Instant.now().plus(1, ChronoUnit.HOURS);
        StorageObjectEntity entity = entityWithStatus(
                uploadId, userId, StorageObjectStatus.PENDING, "provider-1", expiresAt);

        when(uploadLifecycleService.requireOwnedUpload(uploadId, userId)).thenReturn(entity);
        when(accessChecker.isActiveGroupMember(userId, entity.getGroupId())).thenReturn(true);
        when(objectStorageProvider.listParts("raw-bucket", entity.getObjectKey(), "provider-1"))
                .thenReturn(List.of(
                        new UploadedPart(3, 4_194_304L, "etag-3", "crc3"),
                        new UploadedPart(1, 8_388_608L, "etag-1", "crc1")));

        UploadStatusResponse response = handler.handle(uploadId, userId, true);

        assertThat(response.uploadId()).isEqualTo(uploadId);
        assertThat(response.mediaId()).isEqualTo(entity.getMediaId());
        assertThat(response.status()).isEqualTo("UPLOADING");
        assertThat(response.partSizeBytes()).isEqualTo(8_388_608L);
        assertThat(response.totalParts()).isEqualTo(4);
        assertThat(response.expiresAt()).isEqualTo(expiresAt);
        assertThat(response.uploadedParts()).containsExactly(
                new UploadedPartDto(1, 8_388_608L, "crc1"),
                new UploadedPartDto(3, 4_194_304L, "crc3"));
        assertThat(response.missingPartNumbers()).containsExactly(2, 4);
    }

    @Test
    void returnsExpiredWithoutQueryingS3WhenPendingUploadIsPastExpiresAt() {
        UUID uploadId = UUID.randomUUID();
        UUID userId = UUID.randomUUID();
        StorageObjectEntity entity = entityWithStatus(
                uploadId, userId, StorageObjectStatus.PENDING, "provider-1", Instant.now().minus(1, ChronoUnit.MINUTES));

        when(uploadLifecycleService.requireOwnedUpload(uploadId, userId)).thenReturn(entity);
        when(accessChecker.isActiveGroupMember(userId, entity.getGroupId())).thenReturn(true);

        UploadStatusResponse response = handler.handle(uploadId, userId, true);

        assertThat(response.status()).isEqualTo("EXPIRED");
        assertThat(response.uploadedParts()).isEmpty();
        assertThat(response.missingPartNumbers()).isEmpty();
        verify(objectStorageProvider, never()).listParts(anyString(), anyString(), anyString());
    }

    @Test
    void returnsEmptyPartsWithoutQueryingS3WhenAllocatingWithoutProviderUploadId() {
        UUID uploadId = UUID.randomUUID();
        UUID userId = UUID.randomUUID();
        StorageObjectEntity entity = entityWithStatus(
                uploadId, userId, StorageObjectStatus.ALLOCATING, null, Instant.now().plus(1, ChronoUnit.HOURS));

        when(uploadLifecycleService.requireOwnedUpload(uploadId, userId)).thenReturn(entity);
        when(accessChecker.isActiveGroupMember(userId, entity.getGroupId())).thenReturn(true);

        UploadStatusResponse response = handler.handle(uploadId, userId, true);

        assertThat(response.status()).isEqualTo("UPLOADING");
        assertThat(response.uploadedParts()).isEmpty();
        assertThat(response.missingPartNumbers()).isEmpty();
        verify(objectStorageProvider, never()).listParts(anyString(), anyString(), anyString());
    }

    @ParameterizedTest
    @EnumSource(
            value = StorageObjectStatus.class,
            names = {"COMMITTING", "COMMITTED", "ABORTED", "EXPIRED", "FAILED", "DELETED"})
    void returnsEmptyPartsWithoutQueryingS3ForNonUploadingStates(StorageObjectStatus status) {
        UUID uploadId = UUID.randomUUID();
        UUID userId = UUID.randomUUID();
        StorageObjectEntity entity = entityWithStatus(
                uploadId, userId, status, "provider-1", Instant.now().plus(1, ChronoUnit.HOURS));

        when(uploadLifecycleService.requireOwnedUpload(uploadId, userId)).thenReturn(entity);
        when(accessChecker.isActiveGroupMember(userId, entity.getGroupId())).thenReturn(true);

        UploadStatusResponse response = handler.handle(uploadId, userId, true);

        assertThat(response.status()).isEqualTo(status.toOpenApiStatus());
        assertThat(response.uploadedParts()).isEmpty();
        assertThat(response.missingPartNumbers()).isEmpty();
        verify(objectStorageProvider, never()).listParts(anyString(), anyString(), anyString());
    }

    private static StorageObjectEntity entityWithStatus(
            UUID uploadId,
            UUID userId,
            StorageObjectStatus status,
            String providerUploadId,
            Instant expiresAt) {
        UUID groupId = UUID.randomUUID();
        UUID mediaId = UUID.randomUUID();
        return StorageObjectEntity.builder()
                .uploadId(uploadId)
                .mediaId(mediaId)
                .groupId(groupId)
                .libraryId(UUID.randomUUID())
                .userId(userId)
                .fileName("video.mp4")
                .bucket("raw-bucket")
                .objectKey("raw/" + groupId + "/" + mediaId)
                .providerUploadId(providerUploadId)
                .status(status)
                .declaredSize(29_360_128L)
                .partSize(8_388_608L)
                .totalParts(4)
                .contentType("video/mp4")
                .expiresAt(expiresAt)
                .createdAt(Instant.now().minus(5, ChronoUnit.MINUTES))
                .updatedAt(Instant.now().minus(5, ChronoUnit.MINUTES))
                .build();
    }
}
