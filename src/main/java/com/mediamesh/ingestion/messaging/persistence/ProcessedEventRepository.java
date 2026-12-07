package com.mediamesh.ingestion.messaging.persistence;

import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.transaction.annotation.Transactional;

/**
 * Repository for {@link ProcessedEventEntity} providing atomic idempotent event insertion.
 */
public interface ProcessedEventRepository extends JpaRepository<ProcessedEventEntity, UUID> {

    @Transactional
    @Modifying(flushAutomatically = true)
    @Query(
            value = """
                    INSERT INTO processed_events (event_id, event_type, processed_at)
                    VALUES (:eventId, :eventType, now())
                    ON CONFLICT (event_id) DO NOTHING
                    """,
            nativeQuery = true)
    int insertIgnore(@Param("eventId") UUID eventId, @Param("eventType") String eventType);
}
