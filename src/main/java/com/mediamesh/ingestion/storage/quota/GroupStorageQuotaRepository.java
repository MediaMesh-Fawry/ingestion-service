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
}
