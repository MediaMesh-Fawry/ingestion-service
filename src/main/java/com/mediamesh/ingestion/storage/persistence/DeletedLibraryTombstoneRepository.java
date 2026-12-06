package com.mediamesh.ingestion.storage.persistence;

import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.transaction.annotation.Transactional;

/**
 * Repository for {@link DeletedLibraryTombstoneEntity} with atomic idempotent insertion.
 */
public interface DeletedLibraryTombstoneRepository extends JpaRepository<DeletedLibraryTombstoneEntity, UUID> {

    @Transactional
    @Modifying(flushAutomatically = true)
    @Query(
            value = """
                    INSERT INTO deleted_library_tombstones (library_id, group_id, deleted_at)
                    VALUES (:libraryId, :groupId, now())
                    ON CONFLICT (library_id) DO NOTHING
                    """,
            nativeQuery = true)
    int insertIgnore(@Param("libraryId") UUID libraryId, @Param("groupId") UUID groupId);
}
