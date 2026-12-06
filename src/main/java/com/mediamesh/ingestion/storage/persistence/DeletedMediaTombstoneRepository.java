package com.mediamesh.ingestion.storage.persistence;

import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.transaction.annotation.Transactional;

/**
 * Repository for {@link DeletedMediaTombstoneEntity} with atomic idempotent insertion.
 */
public interface DeletedMediaTombstoneRepository extends JpaRepository<DeletedMediaTombstoneEntity, UUID> {

    @Transactional
    @Modifying(flushAutomatically = true)
    @Query(
            value = """
                    INSERT INTO deleted_media_tombstones (media_id, group_id, deleted_at)
                    VALUES (:mediaId, :groupId, now())
                    ON CONFLICT (media_id) DO NOTHING
                    """,
            nativeQuery = true)
    int insertIgnore(@Param("mediaId") UUID mediaId, @Param("groupId") UUID groupId);
}
