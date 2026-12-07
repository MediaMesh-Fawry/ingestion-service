package com.mediamesh.ingestion.storage.quota;

import jakarta.persistence.LockModeType;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.transaction.annotation.Transactional;

/**
 * Repository for {@link GroupStorageQuotaEntity} supporting idempotent provisioning and
 * pessimistic row-level locking ({@code FOR UPDATE}).
 */
public interface GroupStorageQuotaRepository extends JpaRepository<GroupStorageQuotaEntity, UUID> {

    @Transactional
    @Modifying(flushAutomatically = true, clearAutomatically = true)
    @Query(
            value = """
                    INSERT INTO group_storage_quota (
                        group_id, quota_bytes, reserved_bytes, raw_used_bytes, processed_used_bytes, updated_at
                    ) VALUES (:groupId, :quotaBytes, 0, 0, 0, :now)
                    ON CONFLICT (group_id) DO NOTHING
                    """,
            nativeQuery = true)
    int insertDefaultIfAbsent(
            @Param("groupId") UUID groupId,
            @Param("quotaBytes") long quotaBytes,
            @Param("now") Instant now);

    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @Query("SELECT q FROM GroupStorageQuotaEntity q WHERE q.groupId = :groupId")
    Optional<GroupStorageQuotaEntity> findByGroupIdForUpdate(@Param("groupId") UUID groupId);

    @Transactional
    @Modifying(flushAutomatically = true, clearAutomatically = true)
    @Query(
            value = """
                    UPDATE group_storage_quota
                    SET reserved_bytes = reserved_bytes + :declaredBytes,
                        updated_at = :now
                    WHERE group_id = :groupId
                      AND raw_used_bytes + reserved_bytes + :declaredBytes <= quota_bytes
                    """,
            nativeQuery = true)
    int reserveIfWithinQuota(
            @Param("groupId") UUID groupId,
            @Param("declaredBytes") long declaredBytes,
            @Param("now") Instant now);

    @Transactional
    @Modifying(flushAutomatically = true, clearAutomatically = true)
    @Query(
            value = """
                    UPDATE group_storage_quota
                    SET reserved_bytes = GREATEST(0, reserved_bytes - :declaredBytes),
                        raw_used_bytes = raw_used_bytes + :actualBytes,
                        updated_at = :now
                    WHERE group_id = :groupId
                      AND raw_used_bytes + GREATEST(0, reserved_bytes - :declaredBytes) + :actualBytes <= quota_bytes
                    """,
            nativeQuery = true)
    int commitIfWithinQuota(
            @Param("groupId") UUID groupId,
            @Param("declaredBytes") long declaredBytes,
            @Param("actualBytes") long actualBytes,
            @Param("now") Instant now);

    @Transactional
    @Modifying(flushAutomatically = true, clearAutomatically = true)
    @Query(
            value = """
                    UPDATE group_storage_quota
                    SET reserved_bytes = GREATEST(0, reserved_bytes - :declaredBytes),
                        updated_at = :now
                    WHERE group_id = :groupId
                    """,
            nativeQuery = true)
    int releaseReserved(
            @Param("groupId") UUID groupId,
            @Param("declaredBytes") long declaredBytes,
            @Param("now") Instant now);

    @Transactional
    @Modifying(flushAutomatically = true, clearAutomatically = true)
    @Query(
            value = """
                    UPDATE group_storage_quota
                    SET processed_used_bytes = GREATEST(0, processed_used_bytes + :deltaBytes),
                        updated_at = :now
                    WHERE group_id = :groupId
                    """,
            nativeQuery = true)
    int adjustProcessed(
            @Param("groupId") UUID groupId,
            @Param("deltaBytes") long deltaBytes,
            @Param("now") Instant now);

    @Transactional
    @Modifying(flushAutomatically = true, clearAutomatically = true)
    @Query(
            value = """
                    UPDATE group_storage_quota
                    SET reserved_bytes = GREATEST(0, reserved_bytes - :reservedBytes),
                        raw_used_bytes = GREATEST(0, raw_used_bytes - :rawBytes),
                        processed_used_bytes = GREATEST(0, processed_used_bytes - :processedBytes),
                        updated_at = :now
                    WHERE group_id = :groupId
                    """,
            nativeQuery = true)
    int reclaimObjectUsage(
            @Param("groupId") UUID groupId,
            @Param("reservedBytes") long reservedBytes,
            @Param("rawBytes") long rawBytes,
            @Param("processedBytes") long processedBytes,
            @Param("now") Instant now);
}
