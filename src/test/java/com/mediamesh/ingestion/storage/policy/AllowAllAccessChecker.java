package com.mediamesh.ingestion.storage.policy;

import java.util.UUID;

/**
 * Permissive {@link AccessChecker} test double for unit tests that do not exercise authorization.
 */
public class AllowAllAccessChecker implements AccessChecker {

    @Override
    public boolean canUpload(UUID userId, UUID groupId, UUID libraryId) {
        return true;
    }

    @Override
    public boolean isActiveGroupMember(UUID userId, UUID groupId) {
        return true;
    }
}
