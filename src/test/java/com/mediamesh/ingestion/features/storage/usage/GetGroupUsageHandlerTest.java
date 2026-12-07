package com.mediamesh.ingestion.features.storage.usage;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.mediamesh.ingestion.common.config.QuotaProperties;
import com.mediamesh.ingestion.common.exception.ApiException;
import com.mediamesh.ingestion.common.exception.ErrorCode;
import com.mediamesh.ingestion.storage.persistence.StorageObjectRepository;
import com.mediamesh.ingestion.storage.persistence.StorageObjectRepository.UploaderUsageProjection;
import com.mediamesh.ingestion.storage.policy.AccessChecker;
import com.mediamesh.ingestion.storage.quota.GroupStorageQuotaEntity;
import com.mediamesh.ingestion.storage.quota.GroupStorageQuotaRepository;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class GetGroupUsageHandlerTest {

    private final AccessChecker accessChecker = mock(AccessChecker.class);
    private final GroupStorageQuotaRepository quotaRepository = mock(GroupStorageQuotaRepository.class);
    private final StorageObjectRepository storageObjectRepository = mock(StorageObjectRepository.class);
    private final QuotaProperties quotaProperties = new QuotaProperties(10_737_418_240L);

    private final GetGroupUsageHandler handler = new GetGroupUsageHandler(
            accessChecker, quotaRepository, storageObjectRepository, quotaProperties);

    @Test
    void rejectsNonMemberWith403() {
        UUID groupId = UUID.randomUUID();
        UUID userId = UUID.randomUUID();
        when(accessChecker.isActiveGroupMember(userId, groupId)).thenReturn(false);

        assertThatThrownBy(() -> handler.handle(groupId, userId))
                .isInstanceOf(ApiException.class)
                .extracting(e -> ((ApiException) e).getErrorCode())
                .isEqualTo(ErrorCode.FORBIDDEN);
    }

    @Test
    void returnsDefaultSnapshotWhenQuotaRowIsAbsent() {
        UUID groupId = UUID.randomUUID();
        UUID userId = UUID.randomUUID();
        when(accessChecker.isActiveGroupMember(userId, groupId)).thenReturn(true);
        when(quotaRepository.findById(groupId)).thenReturn(Optional.empty());
        when(storageObjectRepository.aggregateCommittedUsageByUploader(groupId)).thenReturn(List.of());

        GroupUsageResponse response = handler.handle(groupId, userId);

        assertThat(response.groupId()).isEqualTo(groupId);
        assertThat(response.quotaBytes()).isEqualTo(10_737_418_240L);
        assertThat(response.rawUsedBytes()).isZero();
        assertThat(response.processedUsedBytes()).isZero();
        assertThat(response.reservedBytes()).isZero();
        assertThat(response.remainingBytes()).isEqualTo(10_737_418_240L);
        assertThat(response.uploaders()).isEmpty();
    }

    @Test
    void returnsQuotaCountersAndPerUploaderBreakdown() {
        UUID groupId = UUID.randomUUID();
        UUID userId = UUID.randomUUID();
        UUID uploader2 = UUID.randomUUID();
        when(accessChecker.isActiveGroupMember(userId, groupId)).thenReturn(true);
        when(quotaRepository.findById(groupId)).thenReturn(Optional.of(GroupStorageQuotaEntity.builder()
                .groupId(groupId)
                .quotaBytes(1000L)
                .rawUsedBytes(300L)
                .processedUsedBytes(120L)
                .reservedBytes(200L)
                .updatedAt(Instant.now())
                .build()));

        UploaderUsageProjection p1 = projection(userId, 200L, 80L, 2L);
        UploaderUsageProjection p2 = projection(uploader2, 100L, 40L, 1L);
        when(storageObjectRepository.aggregateCommittedUsageByUploader(groupId)).thenReturn(List.of(p1, p2));

        GroupUsageResponse response = handler.handle(groupId, userId);

        assertThat(response.quotaBytes()).isEqualTo(1000L);
        assertThat(response.rawUsedBytes()).isEqualTo(300L);
        assertThat(response.processedUsedBytes()).isEqualTo(120L);
        assertThat(response.reservedBytes()).isEqualTo(200L);
        assertThat(response.remainingBytes()).isEqualTo(500L);
        assertThat(response.uploaders()).hasSize(2);
        assertThat(response.uploaders().get(0).userId()).isEqualTo(userId);
        assertThat(response.uploaders().get(0).rawBytes()).isEqualTo(200L);
        assertThat(response.uploaders().get(0).processedBytes()).isEqualTo(80L);
        assertThat(response.uploaders().get(0).objectCount()).isEqualTo(2L);
    }

    private static UploaderUsageProjection projection(
            UUID userId, long rawBytes, long processedBytes, long objectCount) {
        return new UploaderUsageProjection() {
            @Override
            public UUID getUserId() {
                return userId;
            }

            @Override
            public long getRawBytes() {
                return rawBytes;
            }

            @Override
            public long getProcessedBytes() {
                return processedBytes;
            }

            @Override
            public long getObjectCount() {
                return objectCount;
            }
        };
    }
}
