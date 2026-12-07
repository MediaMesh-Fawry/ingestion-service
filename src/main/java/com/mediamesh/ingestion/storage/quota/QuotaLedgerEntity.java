package com.mediamesh.ingestion.storage.quota;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import java.time.Instant;
import java.util.UUID;
import lombok.AccessLevel;
import lombok.Getter;
import lombok.NoArgsConstructor;

/**
 * Immutable audit ledger entry for every per-group quota delta.
 */
@Entity
@Table(name = "quota_ledger")
@Getter
@NoArgsConstructor(access = AccessLevel.PROTECTED)
public class QuotaLedgerEntity {

    @Id
    @Column(name = "ledger_id", nullable = false, updatable = false)
    private UUID ledgerId;

    @Column(name = "idempotency_key", nullable = false, updatable = false, length = 160)
    private String idempotencyKey;

    @Column(name = "group_id", nullable = false, updatable = false)
    private UUID groupId;

    @Column(name = "upload_id", updatable = false)
    private UUID uploadId;

    @Column(name = "delta_reserved_bytes", nullable = false, updatable = false)
    private long deltaReservedBytes;

    @Column(name = "delta_raw_used_bytes", nullable = false, updatable = false)
    private long deltaRawUsedBytes;

    @Column(name = "delta_processed_bytes", nullable = false, updatable = false)
    private long deltaProcessedBytes;

    @Enumerated(EnumType.STRING)
    @Column(name = "reason", nullable = false, updatable = false, length = 32)
    private QuotaLedgerReason reason;

    @Column(name = "created_at", nullable = false, updatable = false)
    private Instant createdAt;
}
