package com.mediamesh.ingestion.storage.readmodel;

import java.time.Instant;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.transaction.annotation.Transactional;

/**
 * Repository for {@link LocalLibraryEntity} with out-of-order-safe upserts.
 */
public interface LocalLibraryRepository extends JpaRepository<LocalLibraryEntity, UUID> {

    boolean existsByLibraryIdAndGroupIdAndDeletedFalse(UUID libraryId, UUID groupId);

    @Transactional
    @Modifying(flushAutomatically = true, clearAutomatically = true)
    @Query(
            value = """
                    INSERT INTO local_libraries (
                        library_id, group_id, is_deleted, source_occurred_at, updated_at
                    ) VALUES (:libraryId, :groupId, FALSE, :occurredAt, :now)
                    ON CONFLICT (library_id) DO UPDATE
                        SET group_id           = EXCLUDED.group_id,
                            is_deleted         = FALSE,
                            source_occurred_at = EXCLUDED.source_occurred_at,
                            updated_at         = EXCLUDED.updated_at
                    WHERE local_libraries.source_occurred_at <= EXCLUDED.source_occurred_at
                    """,
            nativeQuery = true)
    int upsertActive(
            @Param("libraryId") UUID libraryId,
            @Param("groupId") UUID groupId,
            @Param("occurredAt") Instant occurredAt,
            @Param("now") Instant now);

    @Transactional
    @Modifying(flushAutomatically = true, clearAutomatically = true)
    @Query(
            value = """
                    INSERT INTO local_libraries (
                        library_id, group_id, is_deleted, source_occurred_at, updated_at
                    ) VALUES (:libraryId, :groupId, TRUE, :occurredAt, :now)
                    ON CONFLICT (library_id) DO UPDATE
                        SET is_deleted         = TRUE,
                            source_occurred_at = EXCLUDED.source_occurred_at,
                            updated_at         = EXCLUDED.updated_at
                    WHERE local_libraries.source_occurred_at <= EXCLUDED.source_occurred_at
                    """,
            nativeQuery = true)
    int upsertDeleted(
            @Param("libraryId") UUID libraryId,
            @Param("groupId") UUID groupId,
            @Param("occurredAt") Instant occurredAt,
            @Param("now") Instant now);

    @Transactional
    @Modifying(flushAutomatically = true, clearAutomatically = true)
    @Query(
            value = """
                    UPDATE local_libraries
                    SET is_deleted         = TRUE,
                        source_occurred_at = GREATEST(source_occurred_at, :occurredAt),
                        updated_at         = :now
                    WHERE group_id = :groupId
                      AND NOT is_deleted
                    """,
            nativeQuery = true)
    int softDeleteAllByGroupId(
            @Param("groupId") UUID groupId,
            @Param("occurredAt") Instant occurredAt,
            @Param("now") Instant now);
}
