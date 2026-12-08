package com.mediamesh.ingestion.storage.policy;

import com.mediamesh.ingestion.storage.lifecycle.TombstoneChecker;
import com.mediamesh.ingestion.storage.readmodel.LocalGroupMembershipRepository;
import com.mediamesh.ingestion.storage.readmodel.LocalLibraryRepository;
import java.util.UUID;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;

/**
 * Fail-closed {@link AccessChecker} backed by local read-models and group tombstones.
 */
@Component
@RequiredArgsConstructor
public class DatabaseAccessChecker implements AccessChecker {

    private final TombstoneChecker tombstoneChecker;
    private final LocalGroupMembershipRepository membershipRepository;
    private final LocalLibraryRepository libraryRepository;

    @Override
    public boolean canUpload(UUID userId, UUID groupId, UUID libraryId) {
        if (userId == null || groupId == null || libraryId == null) {
            return false;
        }
        return isActiveGroupMember(userId, groupId)
                && libraryRepository.existsByLibraryIdAndGroupIdAndDeletedFalse(libraryId, groupId);
    }

    @Override
    public boolean isActiveGroupMember(UUID userId, UUID groupId) {
        if (userId == null || groupId == null) {
            return false;
        }
        return !tombstoneChecker.isGroupDeleted(groupId)
                && membershipRepository.existsByGroupIdAndUserIdAndRemovedFalse(groupId, userId);
    }
}
