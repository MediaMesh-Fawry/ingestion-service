package com.mediamesh.ingestion.storage.persistence;

import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.transaction.annotation.Transactional;

/**
 * Repository for {@link DeletedGroupTombstoneEntity} with atomic idempotent insertion.
 */
public interface DeletedGroupTombstoneRepository extends JpaRepository<DeletedGroupTombstoneEntity, UUID> {

    @Transactional
    @Modifying(flushAutomatically = true)
    @Query(
            value = """
                    INSERT INTO deleted_group_tombstones (group_id, deleted_at)
                    VALUES (:groupId, now())
                    ON CONFLICT (group_id) DO NOTHING
                    """,
            nativeQuery = true)
    int insertIgnore(@Param("groupId") UUID groupId);
}
