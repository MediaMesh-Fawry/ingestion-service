package com.mediamesh.ingestion.storage.persistence;

import jakarta.persistence.LockModeType;
import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.transaction.annotation.Transactional;

/**
 * Repository for {@link StorageObjectEntity} providing guarded atomic state
 * transitions
 * and sweep queries for expired or stuck uploads.
 */
public interface StorageObjectRepository extends JpaRepository<StorageObjectEntity, UUID> {

    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @Query("SELECT s FROM StorageObjectEntity s WHERE s.mediaId = :mediaId")
    Optional<StorageObjectEntity> findByMediaIdForUpdate(@Param("mediaId") UUID mediaId);

    @Query("""
            SELECT s.userId AS userId,
                   COALESCE(SUM(s.actualSize), 0L) AS rawBytes,
                   COALESCE(SUM(s.processedSizeBytes), 0L) AS processedBytes,
                   COUNT(s) AS objectCount
            FROM StorageObjectEntity s
            WHERE s.groupId = :groupId
              AND s.status = COMMITTED
            GROUP BY s.userId
            ORDER BY COALESCE(SUM(s.actualSize), 0L) DESC, s.userId ASC
            """)
    List<UploaderUsageProjection> aggregateCommittedUsageByUploader(@Param("groupId") UUID groupId);

    public interface UploaderUsageProjection {
        UUID getUserId();
        long getRawBytes();
        long getProcessedBytes();
        long getObjectCount();
    }

    List<StorageObjectEntity> findByLibraryId(UUID libraryId);

    List<StorageObjectEntity> findByGroupId(UUID groupId);

    @Query("""
            SELECT s FROM StorageObjectEntity s
            WHERE s.userId = :userId
              AND (
                  (s.status = PENDING AND s.expiresAt > :now)
                  OR s.status = COMMITTING
              )
            ORDER BY s.createdAt DESC
            """)
    List<StorageObjectEntity> findResumableUploadsByUser(
            @Param("userId") UUID userId,
            @Param("now") Instant now,
            Pageable pageable);

    @Query("""
            SELECT s FROM StorageObjectEntity s
            WHERE s.userId = :userId
              AND s.groupId = :groupId
              AND (
                  (s.status = PENDING AND s.expiresAt > :now)
                  OR s.status = COMMITTING
              )
            ORDER BY s.createdAt DESC
            """)
    List<StorageObjectEntity> findResumableUploadsByUserAndGroup(
            @Param("userId") UUID userId,
            @Param("groupId") UUID groupId,
            @Param("now") Instant now,
            Pageable pageable);

    List<StorageObjectEntity> findByStatusAndExpiresAtBeforeOrderByExpiresAtAsc(
            StorageObjectStatus status, Instant cutoff, Pageable pageable);

    List<StorageObjectEntity> findByStatusAndUpdatedAtBeforeOrderByUpdatedAtAsc(
            StorageObjectStatus status, Instant cutoff, Pageable pageable);

    default List<StorageObjectEntity> findExpiredPending(Instant now, Pageable pageable) {
        return findByStatusAndExpiresAtBeforeOrderByExpiresAtAsc(StorageObjectStatus.PENDING, now, pageable);
    }

    default List<StorageObjectEntity> findStuckCommitting(Instant cutoff, Pageable pageable) {
        return findByStatusAndUpdatedAtBeforeOrderByUpdatedAtAsc(StorageObjectStatus.COMMITTING, cutoff, pageable);
    }

    @Transactional
    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query("""
            UPDATE StorageObjectEntity s
            SET s.status = PENDING,
                s.providerUploadId = :providerUploadId,
                s.updatedAt = CURRENT_TIMESTAMP
            WHERE s.uploadId = :uploadId
              AND s.status = ALLOCATING
            """)
    int markPendingWithProviderUploadId(
            @Param("uploadId") UUID uploadId,
            @Param("providerUploadId") String providerUploadId);

    @Transactional
    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query("""
            UPDATE StorageObjectEntity s
            SET s.status = :target,
                s.updatedAt = CURRENT_TIMESTAMP
            WHERE s.uploadId = :uploadId
              AND s.status IN :allowedFrom
            """)
    int transitionStatus(
            @Param("uploadId") UUID uploadId,
            @Param("allowedFrom") Collection<StorageObjectStatus> allowedFrom,
            @Param("target") StorageObjectStatus target);

    @Transactional
    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query("""
            UPDATE StorageObjectEntity s
            SET s.status = COMMITTING,
                s.expectedChecksum = :expectedChecksum,
                s.updatedAt = CURRENT_TIMESTAMP
            WHERE s.uploadId = :uploadId
              AND s.status = PENDING
              AND s.expiresAt > :now
            """)
    int claimForCommit(
            @Param("uploadId") UUID uploadId,
            @Param("expectedChecksum") String expectedChecksum,
            @Param("now") Instant now);

    @Transactional
    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query("""
            UPDATE StorageObjectEntity s
            SET s.status = PENDING,
                s.expectedChecksum = null,
                s.updatedAt = CURRENT_TIMESTAMP
            WHERE s.uploadId = :uploadId
              AND s.status = COMMITTING
            """)
    int rollbackCommitToPending(@Param("uploadId") UUID uploadId);

    @Transactional
    @Query(
            value = """
                    UPDATE storage_objects
                    SET status = CASE
                            WHEN checksum_mismatch_count + 1 >= :maxRetries THEN 'FAILED'
                            ELSE 'PENDING'
                        END,
                        checksum_mismatch_count = checksum_mismatch_count + 1,
                        expected_checksum = NULL,
                        updated_at = CURRENT_TIMESTAMP
                    WHERE upload_id = :uploadId
                      AND status = 'COMMITTING'
                    RETURNING status
                    """,
            nativeQuery = true)
    Optional<String> recordChecksumMismatch(
            @Param("uploadId") UUID uploadId,
            @Param("maxRetries") int maxRetries);

    @Transactional
    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query("""
            UPDATE StorageObjectEntity s
            SET s.status = COMMITTED,
                s.actualSize = :actualSize,
                s.etag = :etag,
                s.checksum = :checksum,
                s.checksumAlgorithm = :checksumAlgorithm,
                s.checksumType = :checksumType,
                s.updatedAt = CURRENT_TIMESTAMP
            WHERE s.uploadId = :uploadId
              AND s.status = COMMITTING
            """)
    int markCommittedWithActualSize(
            @Param("uploadId") UUID uploadId,
            @Param("actualSize") long actualSize,
            @Param("etag") String etag,
            @Param("checksum") String checksum,
            @Param("checksumAlgorithm") String checksumAlgorithm,
            @Param("checksumType") String checksumType);

    @Transactional
    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query("""
            UPDATE StorageObjectEntity s
            SET s.status = DELETED,
                s.deletedAt = CURRENT_TIMESTAMP,
                s.updatedAt = CURRENT_TIMESTAMP
            WHERE s.mediaId = :mediaId
              AND s.status = COMMITTED
              AND s.deletedAt IS NULL
            """)
    int markDeletedByMediaId(@Param("mediaId") UUID mediaId);

    @Transactional
    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query("""
            UPDATE StorageObjectEntity s
            SET s.lastTranscodeAttempt = :attempt,
                s.processedSizeBytes = :processedSizeBytes,
                s.updatedAt = CURRENT_TIMESTAMP
            WHERE s.mediaId = :mediaId
              AND s.status = COMMITTED
              AND s.lastTranscodeAttempt < :attempt
            """)
    int updateTranscodeAttemptIfNewer(
            @Param("mediaId") UUID mediaId,
            @Param("attempt") int attempt,
            @Param("processedSizeBytes") long processedSizeBytes);

    @Transactional
    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query("""
            UPDATE StorageObjectEntity s
            SET s.expiresAt = :newExpiresAt,
                s.updatedAt = CURRENT_TIMESTAMP
            WHERE s.uploadId = :uploadId
              AND s.status = PENDING
              AND s.expiresAt < :newExpiresAt
            """)
    int slideExpiresAt(
            @Param("uploadId") UUID uploadId,
            @Param("newExpiresAt") Instant newExpiresAt);
}
