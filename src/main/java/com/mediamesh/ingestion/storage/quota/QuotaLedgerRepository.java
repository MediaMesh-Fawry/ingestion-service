package com.mediamesh.ingestion.storage.quota;

import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.transaction.annotation.Transactional;

/**
 * Repository for {@link QuotaLedgerEntity} providing idempotent ledger insertion.
 */
public interface QuotaLedgerRepository extends JpaRepository<QuotaLedgerEntity, UUID> {

    List<QuotaLedgerEntity> findByGroupIdOrderByCreatedAtAsc(UUID groupId);

    @Transactional
    @Modifying(flushAutomatically = true, clearAutomatically = true)
    @Query(
            value = """
                    INSERT INTO quota_ledger (
                        idempotency_key, group_id, upload_id,
                        delta_reserved_bytes, delta_raw_used_bytes, delta_processed_bytes,
                        reason, created_at
                    ) VALUES (
                        :idempotencyKey, :groupId, :uploadId,
                        :deltaReservedBytes, :deltaRawUsedBytes, :deltaProcessedBytes,
                        :reason, :createdAt
                    )
                    ON CONFLICT (idempotency_key) DO NOTHING
                    """,
            nativeQuery = true)
    int insertIgnore(
            @Param("idempotencyKey") String idempotencyKey,
            @Param("groupId") UUID groupId,
            @Param("uploadId") UUID uploadId,
            @Param("deltaReservedBytes") long deltaReservedBytes,
            @Param("deltaRawUsedBytes") long deltaRawUsedBytes,
            @Param("deltaProcessedBytes") long deltaProcessedBytes,
            @Param("reason") String reason,
            @Param("createdAt") Instant createdAt);
}
