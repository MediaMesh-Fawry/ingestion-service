package com.mediamesh.ingestion.storage.readmodel;

import java.time.Instant;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.transaction.annotation.Transactional;

/**
 * Repository for {@link LocalGroupMembershipEntity} with out-of-order-safe upserts.
 */
public interface LocalGroupMembershipRepository
        extends JpaRepository<LocalGroupMembershipEntity, LocalGroupMembershipId> {

    boolean existsByGroupIdAndUserIdAndRemovedFalse(UUID groupId, UUID userId);

    @Transactional
    @Modifying(flushAutomatically = true, clearAutomatically = true)
    @Query(
            value = """
                    INSERT INTO local_group_memberships (
                        group_id, user_id, is_removed, removed_at, source_occurred_at, updated_at
                    ) VALUES (:groupId, :userId, FALSE, NULL, :occurredAt, :now)
                    ON CONFLICT (group_id, user_id) DO UPDATE
                        SET is_removed         = FALSE,
                            removed_at         = NULL,
                            source_occurred_at = EXCLUDED.source_occurred_at,
                            updated_at         = EXCLUDED.updated_at
                    WHERE local_group_memberships.source_occurred_at <= EXCLUDED.source_occurred_at
                    """,
            nativeQuery = true)
    int upsertActive(
            @Param("groupId") UUID groupId,
            @Param("userId") UUID userId,
            @Param("occurredAt") Instant occurredAt,
            @Param("now") Instant now);

    @Transactional
    @Modifying(flushAutomatically = true, clearAutomatically = true)
    @Query(
            value = """
                    INSERT INTO local_group_memberships (
                        group_id, user_id, is_removed, removed_at, source_occurred_at, updated_at
                    ) VALUES (:groupId, :userId, TRUE, :occurredAt, :occurredAt, :now)
                    ON CONFLICT (group_id, user_id) DO UPDATE
                        SET is_removed         = TRUE,
                            removed_at         = EXCLUDED.removed_at,
                            source_occurred_at = EXCLUDED.source_occurred_at,
                            updated_at         = EXCLUDED.updated_at
                    WHERE local_group_memberships.source_occurred_at <= EXCLUDED.source_occurred_at
                    """,
            nativeQuery = true)
    int upsertRemoved(
            @Param("groupId") UUID groupId,
            @Param("userId") UUID userId,
            @Param("occurredAt") Instant occurredAt,
            @Param("now") Instant now);

    @Transactional
    @Modifying(flushAutomatically = true, clearAutomatically = true)
    @Query(
            value = """
                    UPDATE local_group_memberships
                    SET is_removed         = TRUE,
                        removed_at         = COALESCE(removed_at, :occurredAt),
                        source_occurred_at = GREATEST(source_occurred_at, :occurredAt),
                        updated_at         = :now
                    WHERE group_id = :groupId
                      AND NOT is_removed
                    """,
            nativeQuery = true)
    int softDeleteAllByGroupId(
            @Param("groupId") UUID groupId,
            @Param("occurredAt") Instant occurredAt,
            @Param("now") Instant now);
}
