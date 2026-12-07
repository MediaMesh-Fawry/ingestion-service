package com.mediamesh.ingestion.features.uploads.list;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.mediamesh.ingestion.common.exception.ApiException;
import com.mediamesh.ingestion.common.exception.ErrorCode;
import com.mediamesh.ingestion.features.uploads.list.ListUploadsResponse.UploadSummaryDto;
import com.mediamesh.ingestion.storage.persistence.StorageObjectEntity;
import com.mediamesh.ingestion.storage.persistence.StorageObjectRepository;
import com.mediamesh.ingestion.storage.persistence.StorageObjectStatus;
import com.mediamesh.ingestion.storage.policy.AccessChecker;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.data.domain.PageRequest;

class ListUploadsHandlerTest {

    private final StorageObjectRepository storageObjectRepository = mock(StorageObjectRepository.class);
    private final AccessChecker accessChecker = mock(AccessChecker.class);

    private final ListUploadsHandler handler = new ListUploadsHandler(storageObjectRepository, accessChecker);

    @Test
    void listsActiveUploadsAndFiltersOutGroupsWhereCallerLostMembership() {
        UUID userId = UUID.randomUUID();
        UUID activeGroupId = UUID.randomUUID();
        UUID revokedGroupId = UUID.randomUUID();
        Instant expiresAt = Instant.now().plus(2, ChronoUnit.HOURS);

        StorageObjectEntity activePending = entity(userId, activeGroupId, StorageObjectStatus.PENDING, "a.mp4", expiresAt);
        StorageObjectEntity activeCommitting = entity(userId, activeGroupId, StorageObjectStatus.COMMITTING, "b.mp4", expiresAt);
        StorageObjectEntity revokedPending = entity(userId, revokedGroupId, StorageObjectStatus.PENDING, "c.mp4", expiresAt);

        when(storageObjectRepository.findResumableUploadsByUser(
                eq(userId), any(Instant.class), eq(PageRequest.of(0, ListUploadsHandler.MAX_RESULTS))))
                .thenReturn(List.of(activePending, activeCommitting, revokedPending));
        when(accessChecker.isActiveGroupMember(userId, activeGroupId)).thenReturn(true);
        when(accessChecker.isActiveGroupMember(userId, revokedGroupId)).thenReturn(false);

        ListUploadsResponse response = handler.handle(userId, null);

        assertThat(response.uploads()).containsExactly(
                new UploadSummaryDto(
                        activePending.getUploadId(),
                        activePending.getMediaId(),
                        activeGroupId,
                        activePending.getLibraryId(),
                        "a.mp4",
                        "UPLOADING",
                        activePending.getDeclaredSize(),
                        expiresAt),
                new UploadSummaryDto(
                        activeCommitting.getUploadId(),
                        activeCommitting.getMediaId(),
                        activeGroupId,
                        activeCommitting.getLibraryId(),
                        "b.mp4",
                        "PROCESSING",
                        activeCommitting.getDeclaredSize(),
                        expiresAt));
        verify(accessChecker, times(1)).isActiveGroupMember(userId, activeGroupId);
        verify(accessChecker, times(1)).isActiveGroupMember(userId, revokedGroupId);
    }

    @Test
    void listsUploadsFilteredByGroupIdWhenCallerIsActiveMember() {
        UUID userId = UUID.randomUUID();
        UUID groupId = UUID.randomUUID();
        Instant expiresAt = Instant.now().plus(2, ChronoUnit.HOURS);
        StorageObjectEntity activePending = entity(userId, groupId, StorageObjectStatus.PENDING, "clip.mp4", expiresAt);

        when(accessChecker.isActiveGroupMember(userId, groupId)).thenReturn(true);
        when(storageObjectRepository.findResumableUploadsByUserAndGroup(
                eq(userId), eq(groupId), any(Instant.class), eq(PageRequest.of(0, ListUploadsHandler.MAX_RESULTS))))
                .thenReturn(List.of(activePending));

        ListUploadsResponse response = handler.handle(userId, groupId);

        assertThat(response.uploads()).hasSize(1);
        assertThat(response.uploads().getFirst().uploadId()).isEqualTo(activePending.getUploadId());
        assertThat(response.uploads().getFirst().groupId()).isEqualTo(groupId);
        verify(storageObjectRepository, never()).findResumableUploadsByUser(any(), any(), any());
    }

    @Test
    void throwsForbiddenWhenFilteringByGroupWhereCallerIsNotActiveMember() {
        UUID userId = UUID.randomUUID();
        UUID groupId = UUID.randomUUID();

        when(accessChecker.isActiveGroupMember(userId, groupId)).thenReturn(false);

        assertThatThrownBy(() -> handler.handle(userId, groupId))
                .isInstanceOf(ApiException.class)
                .extracting("errorCode")
                .isEqualTo(ErrorCode.FORBIDDEN);

        verify(storageObjectRepository, never()).findResumableUploadsByUserAndGroup(any(), any(), any(), any());
        verify(storageObjectRepository, never()).findResumableUploadsByUser(any(), any(), any());
    }

    private static StorageObjectEntity entity(
            UUID userId, UUID groupId, StorageObjectStatus status, String fileName, Instant expiresAt) {
        UUID uploadId = UUID.randomUUID();
        UUID mediaId = UUID.randomUUID();
        return StorageObjectEntity.builder()
                .uploadId(uploadId)
                .mediaId(mediaId)
                .groupId(groupId)
                .libraryId(UUID.randomUUID())
                .userId(userId)
                .fileName(fileName)
                .bucket("raw-bucket")
                .objectKey("raw/" + groupId + "/" + mediaId)
                .providerUploadId("provider-" + uploadId)
                .status(status)
                .declaredSize(12_582_912L)
                .partSize(8_388_608L)
                .totalParts(2)
                .contentType("video/mp4")
                .expiresAt(expiresAt)
                .createdAt(Instant.now())
                .updatedAt(Instant.now())
                .build();
    }
}
