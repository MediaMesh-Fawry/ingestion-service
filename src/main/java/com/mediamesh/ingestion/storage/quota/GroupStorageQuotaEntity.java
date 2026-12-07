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

    public boolean hasCapacityFor(long additionalBytes) {
        return additionalBytes >= 0 && additionalBytes <= (quotaBytes - rawUsedBytes - reservedBytes);
    }

    public void reserve(long bytes, Instant now) {
        this.reservedBytes += bytes;
        this.updatedAt = now;
    }

    public void commit(long reservedToRelease, long actualRawBytes, Instant now) {
        this.reservedBytes = Math.max(0L, this.reservedBytes - reservedToRelease);
        this.rawUsedBytes += Math.max(0L, actualRawBytes);
        this.updatedAt = now;
    }

    public void release(long bytes, Instant now) {
        this.reservedBytes = Math.max(0L, this.reservedBytes - bytes);
        this.updatedAt = now;
    }

    public void adjustProcessed(long deltaBytes, Instant now) {
        this.processedUsedBytes = Math.max(0L, this.processedUsedBytes + deltaBytes);
        this.updatedAt = now;
    }

    public void reclaimMedia(long rawBytes, long processedBytes, Instant now) {
        this.rawUsedBytes = Math.max(0L, this.rawUsedBytes - Math.max(0L, rawBytes));
        this.processedUsedBytes = Math.max(0L, this.processedUsedBytes - Math.max(0L, processedBytes));
        this.updatedAt = now;
    }

    public void zeroUsage(Instant now) {
        this.reservedBytes = 0L;
        this.rawUsedBytes = 0L;
        this.processedUsedBytes = 0L;
        this.updatedAt = now;
    }
}
