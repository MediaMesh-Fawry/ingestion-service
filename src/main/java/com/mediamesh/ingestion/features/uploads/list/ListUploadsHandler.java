package com.mediamesh.ingestion.features.uploads.list;

import com.mediamesh.ingestion.common.exception.ApiException;
import com.mediamesh.ingestion.features.uploads.list.ListUploadsResponse.UploadSummaryDto;
import com.mediamesh.ingestion.storage.persistence.StorageObjectEntity;
import com.mediamesh.ingestion.storage.persistence.StorageObjectRepository;
import com.mediamesh.ingestion.storage.policy.AccessChecker;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import lombok.RequiredArgsConstructor;
import org.springframework.data.domain.PageRequest;
import org.springframework.stereotype.Service;

/**
 * Lists the caller's resumable in-progress uploads ({@code PENDING} non-expired or {@code COMMITTING}).
 */
@Service
@RequiredArgsConstructor
public class ListUploadsHandler {

    static final int MAX_RESULTS = 100;

    private final StorageObjectRepository storageObjectRepository;
    private final AccessChecker accessChecker;

    public ListUploadsResponse handle(UUID userId, UUID groupId) {
        Instant now = Instant.now();
        PageRequest pageRequest = PageRequest.of(0, MAX_RESULTS);

        List<StorageObjectEntity> entities;
        if (groupId != null) {
            if (!accessChecker.isActiveGroupMember(userId, groupId)) {
                throw ApiException.forbidden("User is not an active member of the target group");
            }
            entities = storageObjectRepository.findResumableUploadsByUserAndGroup(userId, groupId, now, pageRequest);
        } else {
            List<StorageObjectEntity> raw = storageObjectRepository.findResumableUploadsByUser(userId, now, pageRequest);
            Map<UUID, Boolean> membershipCache = new HashMap<>();
            entities = raw.stream()
                    .filter(entity -> membershipCache.computeIfAbsent(
                            entity.getGroupId(), gid -> accessChecker.isActiveGroupMember(userId, gid)))
                    .toList();
        }

        List<UploadSummaryDto> uploads = entities.stream()
                .map(entity -> new UploadSummaryDto(
                        entity.getUploadId(),
                        entity.getMediaId(),
                        entity.getGroupId(),
                        entity.getLibraryId(),
                        entity.getFileName(),
                        entity.getStatus().toOpenApiStatus(),
                        entity.getDeclaredSize(),
                        entity.getExpiresAt()))
                .toList();

        return new ListUploadsResponse(uploads);
    }
}
