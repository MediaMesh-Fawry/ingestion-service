package com.mediamesh.ingestion.storage.quota;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import java.time.Instant;
import java.util.UUID;
import lombok.AccessLevel;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Getter;
import lombok.NoArgsConstructor;

/**
 * Per-group storage quota and live usage counters backed by DB check constraints.
 */
@Entity
@Table(name = "group_storage_quota")
@Getter
@Builder
@NoArgsConstructor(access = AccessLevel.PROTECTED)
@AllArgsConstructor(access = AccessLevel.PRIVATE)
public class GroupStorageQuotaEntity {

    @Id
    @Column(name = "group_id", nullable = false, updatable = false)
    private UUID groupId;

    @Column(name = "quota_bytes", nullable = false)
    private long quotaBytes;

    @Column(name = "reserved_bytes", nullable = false)
    private long reservedBytes;

    @Column(name = "raw_used_bytes", nullable = false)
    private long rawUsedBytes;

    @Column(name = "processed_used_bytes", nullable = false)
    private long processedUsedBytes;

    @Column(name = "updated_at", nullable = false)
    private Instant updatedAt;

    public void zeroUsage(Instant now) {
        this.reservedBytes = 0L;
        this.rawUsedBytes = 0L;
        this.processedUsedBytes = 0L;
        this.updatedAt = now;
    }
}
