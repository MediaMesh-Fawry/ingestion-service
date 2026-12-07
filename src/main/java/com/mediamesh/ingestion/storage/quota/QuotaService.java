package com.mediamesh.ingestion.storage.quota;

import com.mediamesh.ingestion.common.config.QuotaProperties;
import com.mediamesh.ingestion.common.exception.ApiException;
import java.time.Instant;
import java.util.UUID;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/**
 * Atomic per-group storage quota operations backed by pessimistic row locking
 * ({@code SELECT ... FOR UPDATE}) and an idempotent {@code quota_ledger}.
 */
@Slf4j
@Service
@RequiredArgsConstructor
@EnableConfigurationProperties(QuotaProperties.class)
public class QuotaService {

    private final GroupStorageQuotaRepository groupStorageQuotaRepository;
    private final QuotaLedgerRepository quotaLedgerRepository;
    private final QuotaProperties quotaProperties;

    /**
     * Provisions a default {@code group_storage_quota} row if one does not already exist.
     */
    @Transactional
    public void provisionDefaultQuota(UUID groupId, Instant now) {
        groupStorageQuotaRepository.insertDefaultIfAbsent(groupId, quotaProperties.defaultBytes(), now);
    }

    /**
     * Atomically reserves {@code declaredBytes} for a new upload session, throwing
     * {@code 507 QUOTA_EXCEEDED} if {@code raw_used_bytes + reserved_bytes + declaredBytes > quota_bytes}.
     */
    @Transactional
    public void reserveForUpload(UUID groupId, UUID uploadId, long declaredBytes, Instant now) {
        groupStorageQuotaRepository.insertDefaultIfAbsent(groupId, quotaProperties.defaultBytes(), now);
        GroupStorageQuotaEntity quota = groupStorageQuotaRepository.findByGroupIdForUpdate(groupId)
                .orElseThrow(() -> ApiException.quotaExceeded("No quota record found for group " + groupId));

        if (!quota.hasCapacityFor(declaredBytes)) {
            throw ApiException.quotaExceeded(
                    "Group storage quota exceeded for group " + groupId);
        }

        int inserted = quotaLedgerRepository.insertIgnore(
                "UPLOAD_RESERVE:" + uploadId,
                groupId,
                uploadId,
                declaredBytes,
                0L,
                0L,
                QuotaLedgerReason.UPLOAD_RESERVE.name(),
                now);
        if (inserted == 1) {
            quota.reserve(declaredBytes, now);
            groupStorageQuotaRepository.save(quota);
        }
    }

    /**
     * Releases {@code declaredBytes} from {@code reserved_bytes} and adds {@code verifiedBytes}
     * to {@code raw_used_bytes} upon verified upload commit.
     */
    @Transactional
    public void commitUpload(
            UUID groupId, UUID uploadId, long declaredBytes, long verifiedBytes, Instant now) {
        GroupStorageQuotaEntity quota = groupStorageQuotaRepository.findByGroupIdForUpdate(groupId).orElse(null);
        if (quota == null) {
            return;
        }

        int inserted = quotaLedgerRepository.insertIgnore(
                "UPLOAD_COMMIT:" + uploadId,
                groupId,
                uploadId,
                -declaredBytes,
                verifiedBytes,
                0L,
                QuotaLedgerReason.UPLOAD_COMMIT.name(),
                now);
        if (inserted == 1) {
            quota.commit(declaredBytes, verifiedBytes, now);
            groupStorageQuotaRepository.save(quota);
        }
    }

    /**
     * Releases {@code declaredBytes} from {@code reserved_bytes} when an un-committed upload
     * fails, aborts, expires, or is tombstoned.
     */
    @Transactional
    public void releaseReserved(UUID groupId, UUID uploadId, long declaredBytes, Instant now) {
        GroupStorageQuotaEntity quota = groupStorageQuotaRepository.findByGroupIdForUpdate(groupId).orElse(null);
        if (quota == null) {
            return;
        }

        int inserted = quotaLedgerRepository.insertIgnore(
                "UPLOAD_RELEASE:" + uploadId,
                groupId,
                uploadId,
                -declaredBytes,
                0L,
                0L,
                QuotaLedgerReason.UPLOAD_RELEASE.name(),
                now);
        if (inserted == 1) {
            quota.release(declaredBytes, now);
            groupStorageQuotaRepository.save(quota);
        }
    }

    /**
     * Adjusts {@code processed_used_bytes} monotonically on {@code TRANSCODING_COMPLETED}.
     */
    @Transactional
    public void adjustDerivedBytes(
            UUID groupId, UUID mediaId, UUID uploadId, int attempt, long deltaBytes, Instant now) {
        if (deltaBytes == 0L) {
            return;
        }
        GroupStorageQuotaEntity quota = groupStorageQuotaRepository.findByGroupIdForUpdate(groupId).orElse(null);
        if (quota == null) {
            return;
        }

        int inserted = quotaLedgerRepository.insertIgnore(
                "DERIVED_SET:" + mediaId + ":" + attempt,
                groupId,
                uploadId,
                0L,
                0L,
                deltaBytes,
                QuotaLedgerReason.DERIVED_SET.name(),
                now);
        if (inserted == 1) {
            quota.adjustProcessed(deltaBytes, now);
            groupStorageQuotaRepository.save(quota);
        }
    }

    /**
     * Reclaims {@code rawBytes} and {@code processedBytes} when a committed media item is deleted
     * via {@code MEDIA_DELETED} or {@code LIBRARY_DELETED}.
     */
    @Transactional
    public void reclaimOnMediaDelete(
            UUID groupId,
            UUID mediaId,
            UUID uploadId,
            long rawBytes,
            long processedBytes,
            QuotaLedgerReason reason,
            Instant now) {
        if (rawBytes <= 0L && processedBytes <= 0L) {
            return;
        }
        GroupStorageQuotaEntity quota = groupStorageQuotaRepository.findByGroupIdForUpdate(groupId).orElse(null);
        if (quota == null) {
            return;
        }

        int inserted = quotaLedgerRepository.insertIgnore(
                reason.name() + ":" + mediaId,
                groupId,
                uploadId,
                0L,
                -Math.max(0L, rawBytes),
                -Math.max(0L, processedBytes),
                reason.name(),
                now);
        if (inserted == 1) {
            quota.reclaimMedia(rawBytes, processedBytes, now);
            groupStorageQuotaRepository.save(quota);
        }
    }

    /**
     * Zeroes all usage counters for {@code groupId} on {@code GROUP_DELETED}.
     */
    @Transactional
    public void reclaimOnGroupDelete(UUID groupId, Instant now) {
        GroupStorageQuotaEntity quota = groupStorageQuotaRepository.findByGroupIdForUpdate(groupId).orElse(null);
        if (quota == null) {
            return;
        }
        if (quota.getReservedBytes() == 0L
                && quota.getRawUsedBytes() == 0L
                && quota.getProcessedUsedBytes() == 0L) {
            return;
        }

        int inserted = quotaLedgerRepository.insertIgnore(
                "GROUP_DELETE:" + groupId,
                groupId,
                null,
                -quota.getReservedBytes(),
                -quota.getRawUsedBytes(),
                -quota.getProcessedUsedBytes(),
                QuotaLedgerReason.GROUP_DELETE.name(),
                now);
        if (inserted == 1) {
            quota.zeroUsage(now);
            groupStorageQuotaRepository.save(quota);
        }
    }
}
