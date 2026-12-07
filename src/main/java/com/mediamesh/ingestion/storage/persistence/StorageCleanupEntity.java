package com.mediamesh.ingestion.storage.persistence;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.PrePersist;
import jakarta.persistence.Table;
import java.time.Instant;
import lombok.AccessLevel;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Getter;
import lombok.NoArgsConstructor;

/**
 * JPA entity for {@code storage_cleanup}, holding outbox-style deferred S3 cleanup tasks.
 */
@Entity
@Table(name = "storage_cleanup")
@Getter
@Builder
@NoArgsConstructor(access = AccessLevel.PROTECTED)
@AllArgsConstructor
public class StorageCleanupEntity {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Enumerated(EnumType.STRING)
    @Column(name = "kind", nullable = false, length = 16)
    private CleanupKind kind;

    @Column(name = "bucket", nullable = false, length = 128)
    private String bucket;

    @Column(name = "object_key", nullable = false, length = 512)
    private String objectKey;

    @Column(name = "provider_upload_id", length = 512)
    private String providerUploadId;

    @Column(name = "attempts", nullable = false)
    private int attempts;

    @Builder.Default
    @Enumerated(EnumType.STRING)
    @Column(name = "status", nullable = false, length = 12)
    private CleanupStatus status = CleanupStatus.PENDING;

    @Column(name = "last_error")
    private String lastError;

    @Column(name = "cursor")
    private String cursor;

    @Column(name = "run_after", nullable = false)
    private Instant runAfter;

    @PrePersist
    void onCreate() {
        if (status == null) {
            status = CleanupStatus.PENDING;
        }
        if (runAfter == null) {
            runAfter = Instant.now();
        }
    }

    /**
     * Creates a placeholder {@code ABORT_MP} cleanup task used during session allocation
     * before a provider upload ID has been issued.
     */
    public static StorageCleanupEntity placeholderAbort(String bucket, String objectKey, Instant runAfter) {
        return StorageCleanupEntity.builder()
                .kind(CleanupKind.ABORT_MP)
                .bucket(bucket)
                .objectKey(objectKey)
                .providerUploadId(null)
                .attempts(0)
                .runAfter(runAfter)
                .build();
    }

    /**
     * Creates an {@code ABORT_MP} cleanup task for an existing upload session.
     */
    public static StorageCleanupEntity abortMultipart(StorageObjectEntity entity, Instant runAfter) {
        return StorageCleanupEntity.builder()
                .kind(CleanupKind.ABORT_MP)
                .bucket(entity.getBucket())
                .objectKey(entity.getObjectKey())
                .providerUploadId(entity.getProviderUploadId())
                .attempts(0)
                .runAfter(runAfter)
                .build();
    }

    /**
     * Creates a {@code DELETE_OBJECT} cleanup task for an existing upload session.
     */
    public static StorageCleanupEntity deleteObject(StorageObjectEntity entity, Instant runAfter) {
        return StorageCleanupEntity.builder()
                .kind(CleanupKind.DELETE_OBJECT)
                .bucket(entity.getBucket())
                .objectKey(entity.getObjectKey())
                .attempts(0)
                .runAfter(runAfter)
                .build();
    }

    /**
     * Creates a {@code DELETE_PREFIX} cleanup task for a bucket prefix.
     */
    public static StorageCleanupEntity deletePrefix(String bucket, String prefix, Instant runAfter) {
        return StorageCleanupEntity.builder()
                .kind(CleanupKind.DELETE_PREFIX)
                .bucket(bucket)
                .objectKey(prefix)
                .attempts(0)
                .runAfter(runAfter)
                .build();
    }
}
