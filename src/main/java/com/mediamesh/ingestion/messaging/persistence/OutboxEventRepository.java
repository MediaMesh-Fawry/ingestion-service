package com.mediamesh.ingestion.messaging.persistence;

import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

/**
 * Repository for {@link OutboxEventEntity} supporting
 * {@code FOR UPDATE SKIP LOCKED} batch claiming.
 */
public interface OutboxEventRepository extends JpaRepository<OutboxEventEntity, UUID> {

    @Transactional(propagation = Propagation.MANDATORY) // to ensure that the caller has an active transaction (for db
                                                        // lock)
    @Query(value = """
            SELECT * FROM outbox_events
            WHERE status = 'PENDING'
              AND next_retry_at <= :now
            ORDER BY created_at ASC
            LIMIT :limit
            FOR UPDATE SKIP LOCKED
            """, nativeQuery = true)
    List<OutboxEventEntity> claimDueEvents(@Param("now") Instant now, @Param("limit") int limit);

    @Transactional
    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query("""
            UPDATE OutboxEventEntity o
            SET o.status = PUBLISHED,
                o.publishedAt = CURRENT_TIMESTAMP
            WHERE o.eventId = :eventId
              AND o.status = PENDING
            """)
    int markPublished(@Param("eventId") UUID eventId);

    @Transactional
    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query("""
            UPDATE OutboxEventEntity o
            SET o.attempts = o.attempts + 1,
                o.lastError = :lastError,
                o.nextRetryAt = :nextRetryAt,
                o.status = CASE
                    WHEN o.attempts + 1 >= :maxAttempts THEN :deadStatus
                    ELSE :pendingStatus
                END
            WHERE o.eventId = :eventId
              AND o.status = PENDING
            """)
    int recordFailure(
            @Param("eventId") UUID eventId,
            @Param("lastError") String lastError,
            @Param("nextRetryAt") Instant nextRetryAt,
            @Param("maxAttempts") int maxAttempts,
            @Param("deadStatus") OutboxStatus deadStatus,
            @Param("pendingStatus") OutboxStatus pendingStatus);

    default int recordFailure(UUID eventId, String lastError, Instant nextRetryAt, int maxAttempts) {
        return recordFailure(
                eventId, lastError, nextRetryAt, maxAttempts, OutboxStatus.DEAD, OutboxStatus.PENDING);
    }
}
