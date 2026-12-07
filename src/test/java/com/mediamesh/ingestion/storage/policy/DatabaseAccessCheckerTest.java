package com.mediamesh.ingestion.storage.policy;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.mediamesh.ingestion.storage.persistence.DeletedGroupTombstoneRepository;
import com.mediamesh.ingestion.storage.readmodel.LocalGroupMembershipRepository;
import com.mediamesh.ingestion.storage.readmodel.LocalLibraryRepository;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class DatabaseAccessCheckerTest {

    private final DeletedGroupTombstoneRepository deletedGroupTombstoneRepository =
            mock(DeletedGroupTombstoneRepository.class);
    private final LocalGroupMembershipRepository membershipRepository =
            mock(LocalGroupMembershipRepository.class);
    private final LocalLibraryRepository libraryRepository =
            mock(LocalLibraryRepository.class);

    private final DatabaseAccessChecker checker = new DatabaseAccessChecker(
            deletedGroupTombstoneRepository, membershipRepository, libraryRepository);

    @Test
    void canUploadReturnsTrueWhenGroupActiveMemberActiveAndLibraryMatchesGroup() {
        UUID userId = UUID.randomUUID();
        UUID groupId = UUID.randomUUID();
        UUID libraryId = UUID.randomUUID();

        when(deletedGroupTombstoneRepository.existsById(groupId)).thenReturn(false);
        when(membershipRepository.existsByGroupIdAndUserIdAndRemovedFalse(groupId, userId)).thenReturn(true);
        when(libraryRepository.existsByLibraryIdAndGroupIdAndDeletedFalse(libraryId, groupId)).thenReturn(true);

        assertThat(checker.canUpload(userId, groupId, libraryId)).isTrue();
    }

    @Test
    void canUploadReturnsFalseWhenGroupIsTombstoned() {
        UUID userId = UUID.randomUUID();
        UUID groupId = UUID.randomUUID();
        UUID libraryId = UUID.randomUUID();

        when(deletedGroupTombstoneRepository.existsById(groupId)).thenReturn(true);

        assertThat(checker.canUpload(userId, groupId, libraryId)).isFalse();
        assertThat(checker.isActiveGroupMember(userId, groupId)).isFalse();
    }

    @Test
    void canUploadReturnsFalseWhenUserIsNotActiveMember() {
        UUID userId = UUID.randomUUID();
        UUID groupId = UUID.randomUUID();
        UUID libraryId = UUID.randomUUID();

        when(deletedGroupTombstoneRepository.existsById(groupId)).thenReturn(false);
        when(membershipRepository.existsByGroupIdAndUserIdAndRemovedFalse(groupId, userId)).thenReturn(false);

        assertThat(checker.canUpload(userId, groupId, libraryId)).isFalse();
        assertThat(checker.isActiveGroupMember(userId, groupId)).isFalse();
    }

    @Test
    void canUploadReturnsFalseWhenLibraryDoesNotBelongToGroupOrIsDeleted() {
        UUID userId = UUID.randomUUID();
        UUID groupId = UUID.randomUUID();
        UUID libraryId = UUID.randomUUID();

        when(deletedGroupTombstoneRepository.existsById(groupId)).thenReturn(false);
        when(membershipRepository.existsByGroupIdAndUserIdAndRemovedFalse(groupId, userId)).thenReturn(true);
        when(libraryRepository.existsByLibraryIdAndGroupIdAndDeletedFalse(libraryId, groupId)).thenReturn(false);

        assertThat(checker.canUpload(userId, groupId, libraryId)).isFalse();
    }

    @Test
    void nullInputsFailClosed() {
        UUID id = UUID.randomUUID();
        assertThat(checker.canUpload(null, id, id)).isFalse();
        assertThat(checker.canUpload(id, null, id)).isFalse();
        assertThat(checker.canUpload(id, id, null)).isFalse();
        assertThat(checker.isActiveGroupMember(null, id)).isFalse();
        assertThat(checker.isActiveGroupMember(id, null)).isFalse();
    }
}
