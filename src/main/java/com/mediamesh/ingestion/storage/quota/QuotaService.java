package com.mediamesh.ingestion.storage.quota;

import com.mediamesh.ingestion.common.config.QuotaProperties;
import com.mediamesh.ingestion.common.exception.ApiException;
import com.mediamesh.ingestion.storage.persistence.DeletedGroupTombstoneRepository;
import java.time.Instant;
import java.util.UUID;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/**
 * Atomic per-group storage quota operations backed by single-statement conditional updates
 * and an idempotent {@code quota_ledger}.
 */
@Slf4j
@Service
@RequiredArgsConstructor
@EnableConfigurationProperties(QuotaProperties.class)
public class QuotaService {

    private final GroupStorageQuotaRepository groupStorageQuotaRepository;
    private final QuotaLedgerRepository quotaLedgerRepository;
    private final DeletedGroupTombstoneRepository deletedGroupTombstoneRepository;
    private final QuotaProperties quotaProperties;

    /**
     * Provisions a default {@code group_storage_quota} row if one does not already exist.
     */
    @Transactional
    public void provisionDefaultQuota(UUID groupId, Instant now) {
        groupStorageQuotaRepository.insertDefaultIfAbsent(groupId, quotaProperties.defaultBytes(), now);
    }

    /**
     * Lazy-provisions {@code group_storage_quota} if absent and atomically reserves
     * {@code declaredBytes}, throwing {@code 413 QUOTA_EXCEEDED} if the invariant
     * {@code raw_used_bytes + reserved_bytes + declaredBytes <= quota_bytes} fails.
     */
    @Transactional
    public void reserveAtomicQuota(UUID groupId, long declaredBytes, Instant now) {
        groupStorageQuotaRepository.insertDefaultIfAbsent(groupId, quotaProperties.defaultBytes(), now);
        groupStorageQuotaRepository.findByGroupIdForUpdate(groupId);
        if (deletedGroupTombstoneRepository.existsById(groupId)) {
            throw ApiException.gone("Group has been deleted");
        }
        int updated = groupStorageQuotaRepository.reserveIfWithinQuota(groupId, declaredBytes, now);
        if (updated == 0) {
            throw ApiException.quotaExceeded("Group storage quota exceeded for group " + groupId);
        }
    }

    /**
     * Records the idempotent {@code reserve:{uploadId}} ledger entry after {@code storage_objects}
     * has been inserted and flushed.
     */
    @Transactional
    public void recordReserveLedger(UUID groupId, UUID uploadId, long declaredBytes, Instant now) {
        quotaLedgerRepository.insertIgnore(
                "reserve:" + uploadId,
                groupId,
                uploadId,
                declaredBytes,
                0L,
                0L,
                QuotaLedgerReason.UPLOAD_RESERVE.name(),
                now);
    }

    /**
     * Releases {@code declaredBytes} from {@code reserved_bytes} and adds {@code actualBytes}
     * to {@code raw_used_bytes} upon verified upload commit if within {@code quota_bytes}.
     *
     * @return {@code true} if committed (or already recorded in ledger / quota row absent);
     *         {@code false} if {@code actualBytes} would exceed {@code quota_bytes}
     */
    @Transactional
    public boolean tryCommitUpload(
            UUID groupId, UUID uploadId, long declaredBytes, long actualBytes, Instant now) {
        int inserted = quotaLedgerRepository.insertIgnore(
                "commit:" + uploadId,
                groupId,
                uploadId,
                -declaredBytes,
                actualBytes,
                0L,
                QuotaLedgerReason.UPLOAD_COMMIT.name(),
                now);
        if (inserted == 0) {
            return true;
        }
        int updated = groupStorageQuotaRepository.commitIfWithinQuota(
                groupId, declaredBytes, actualBytes, now);
        if (updated == 1) {
            return true;
        }
        return !groupStorageQuotaRepository.existsById(groupId);
    }

    /**
     * Releases {@code declaredBytes} from {@code reserved_bytes} when an uncommitted upload
     * fails, aborts, expires, or is tombstoned.
     */
    @Transactional
    public void releaseReserved(UUID groupId, UUID uploadId, long declaredBytes, Instant now) {
        if (declaredBytes <= 0L) {
            return;
        }
        // Serialize with GROUP_DELETED (reclaimOnGroupDelete) via the quota row lock
        // so we never write a duplicate UPLOAD_RELEASE ledger entry after group_delete.
        groupStorageQuotaRepository.findByGroupIdForUpdate(groupId);
        if (deletedGroupTombstoneRepository.existsById(groupId)) {
            return;
        }
        int inserted = quotaLedgerRepository.insertIgnore(
                "release:" + uploadId,
                groupId,
                uploadId,
                -declaredBytes,
                0L,
                0L,
                QuotaLedgerReason.UPLOAD_RELEASE.name(),
                now);
        if (inserted == 1) {
            groupStorageQuotaRepository.releaseReserved(groupId, declaredBytes, now);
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
        int inserted = quotaLedgerRepository.insertIgnore(
                "derived:" + mediaId + ":a" + attempt,
                groupId,
                uploadId,
                0L,
                0L,
                deltaBytes,
                QuotaLedgerReason.DERIVED_SET.name(),
                now);
        if (inserted == 1) {
            groupStorageQuotaRepository.adjustProcessed(groupId, deltaBytes, now);
        }
    }

    /**
     * Reclaims reserved, raw, and processed bytes on {@code MEDIA_DELETED}.
     */
    @Transactional
    public void reclaimOnMediaDelete(
            UUID groupId,
            UUID mediaId,
            UUID uploadId,
            long reservedBytes,
            long rawBytes,
            long processedBytes,
            Instant now) {
        reclaimObject(
                "delete:" + mediaId,
                QuotaLedgerReason.MEDIA_DELETE,
                groupId,
                uploadId,
                reservedBytes,
                rawBytes,
                processedBytes,
                now);
    }

    /**
     * Reclaims reserved, raw, and processed bytes on {@code LIBRARY_DELETED}.
     */
    @Transactional
    public void reclaimOnLibraryDelete(
            UUID groupId,
            UUID libraryId,
            UUID uploadId,
            long reservedBytes,
            long rawBytes,
            long processedBytes,
            Instant now) {
        reclaimObject(
                "library_delete:" + libraryId + ":" + uploadId,
                QuotaLedgerReason.LIBRARY_DELETE,
                groupId,
                uploadId,
                reservedBytes,
                rawBytes,
                processedBytes,
                now);
    }

    private void reclaimObject(
            String idempotencyKey,
            QuotaLedgerReason reason,
            UUID groupId,
            UUID uploadId,
            long reservedBytes,
            long rawBytes,
            long processedBytes,
            Instant now) {
        long safeReserved = Math.max(0L, reservedBytes);
        long safeRaw = Math.max(0L, rawBytes);
        long safeProcessed = Math.max(0L, processedBytes);
        if (safeReserved == 0L && safeRaw == 0L && safeProcessed == 0L) {
            return;
        }

        int inserted = quotaLedgerRepository.insertIgnore(
                idempotencyKey,
                groupId,
                uploadId,
                -safeReserved,
                -safeRaw,
                -safeProcessed,
                reason.name(),
                now);
        if (inserted == 1) {
            groupStorageQuotaRepository.reclaimObjectUsage(
                    groupId, safeReserved, safeRaw, safeProcessed, now);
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
                "group_delete:" + groupId,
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
