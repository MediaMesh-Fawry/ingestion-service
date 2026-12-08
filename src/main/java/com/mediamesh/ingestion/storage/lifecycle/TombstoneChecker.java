package com.mediamesh.ingestion.storage.lifecycle;

import com.mediamesh.ingestion.storage.persistence.DeletedGroupTombstoneRepository;
import com.mediamesh.ingestion.storage.persistence.DeletedLibraryTombstoneRepository;
import com.mediamesh.ingestion.storage.persistence.DeletedMediaTombstoneRepository;
import java.util.UUID;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;

/**
 * Checks whether a media item, library, or group has been tombstoned by a lifecycle deletion event.
 */
@Component
@RequiredArgsConstructor
public class TombstoneChecker {

    private final DeletedMediaTombstoneRepository deletedMediaTombstoneRepository;
    private final DeletedLibraryTombstoneRepository deletedLibraryTombstoneRepository;
    private final DeletedGroupTombstoneRepository deletedGroupTombstoneRepository;

    /**
     * Returns {@code true} if the group has been deleted.
     */
    public boolean isGroupDeleted(UUID groupId) {
        return deletedGroupTombstoneRepository.existsById(groupId);
    }

    /**
     * Returns {@code true} if the target library or group has been deleted.
     */
    public boolean isLibraryOrGroupDeleted(UUID libraryId, UUID groupId) {
        return deletedLibraryTombstoneRepository.existsById(libraryId)
                || deletedGroupTombstoneRepository.existsById(groupId);
    }

    /**
     * Returns {@code true} if the media item or its group has been deleted.
     */
    public boolean isMediaOrGroupDeleted(UUID mediaId, UUID groupId) {
        return deletedMediaTombstoneRepository.existsById(mediaId)
                || deletedGroupTombstoneRepository.existsById(groupId);
    }

    /**
     * Returns {@code true} if any of the media, library, or group has been deleted.
     */
    public boolean isAnyDeleted(UUID mediaId, UUID libraryId, UUID groupId) {
        return isMediaOrGroupDeleted(mediaId, groupId)
                || deletedLibraryTombstoneRepository.existsById(libraryId);
    }

    /**
     * Records a media tombstone idempotently.
     */
    public void recordMediaTombstone(UUID mediaId, UUID groupId) {
        deletedMediaTombstoneRepository.insertIgnore(mediaId, groupId);
    }

    /**
     * Records a library tombstone idempotently.
     */
    public void recordLibraryTombstone(UUID libraryId, UUID groupId) {
        deletedLibraryTombstoneRepository.insertIgnore(libraryId, groupId);
    }

    /**
     * Records a group tombstone idempotently.
     */
    public void recordGroupTombstone(UUID groupId) {
        deletedGroupTombstoneRepository.insertIgnore(groupId);
    }
}
