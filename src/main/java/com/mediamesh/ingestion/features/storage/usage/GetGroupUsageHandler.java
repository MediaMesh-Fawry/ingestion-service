package com.mediamesh.ingestion.features.storage.usage;

import com.mediamesh.ingestion.common.config.QuotaProperties;
import com.mediamesh.ingestion.common.exception.ApiException;
import com.mediamesh.ingestion.features.storage.usage.GroupUsageResponse.UploaderUsage;
import com.mediamesh.ingestion.storage.persistence.StorageObjectRepository;
import com.mediamesh.ingestion.storage.policy.AccessChecker;
import com.mediamesh.ingestion.storage.quota.GroupStorageQuotaEntity;
import com.mediamesh.ingestion.storage.quota.GroupStorageQuotaRepository;
import java.util.List;
import java.util.UUID;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;

/**
 * Authorizes active group membership and returns group storage quota usage
 * with a per-uploader breakdown of {@code COMMITTED} objects.
 */
@Service
@RequiredArgsConstructor
public class GetGroupUsageHandler {

    private final AccessChecker accessChecker;
    private final GroupStorageQuotaRepository groupStorageQuotaRepository;
    private final StorageObjectRepository storageObjectRepository;
    private final QuotaProperties quotaProperties;

    public GroupUsageResponse handle(UUID groupId, UUID userId) {
        if (!accessChecker.isActiveGroupMember(userId, groupId)) {
            throw ApiException.forbidden("User is not an active member of this group");
        }

        GroupStorageQuotaEntity quota = groupStorageQuotaRepository.findById(groupId).orElse(null);
        // return default quota values if no quota record exists for this group, which
        // is expected for new groups
        // i do not do side effects here because
        // this is a read-only operation and we don't want to create a quota record
        // unnecessarily.
        long quotaBytes = quota != null ? quota.getQuotaBytes() : quotaProperties.defaultBytes();
        long rawUsedBytes = quota != null ? quota.getRawUsedBytes() : 0L;
        long processedUsedBytes = quota != null ? quota.getProcessedUsedBytes() : 0L;
        long reservedBytes = quota != null ? quota.getReservedBytes() : 0L;
        long remainingBytes = Math.max(0L, quotaBytes - rawUsedBytes - reservedBytes);

        List<UploaderUsage> uploaders = storageObjectRepository.aggregateCommittedUsageByUploader(groupId)
                .stream()
                .map(row -> new UploaderUsage(
                        row.getUserId(),
                        row.getRawBytes(),
                        row.getProcessedBytes(),
                        row.getObjectCount()))
                .toList();

        return new GroupUsageResponse(
                groupId,
                quotaBytes,
                rawUsedBytes,
                processedUsedBytes,
                reservedBytes,
                remainingBytes,
                uploaders);
    }
}
