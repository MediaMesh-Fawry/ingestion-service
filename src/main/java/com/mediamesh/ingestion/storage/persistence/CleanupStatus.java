package com.mediamesh.ingestion.storage.persistence;

/**
 * Lifecycle status of a {@link StorageCleanupEntity} task.
 */
public enum CleanupStatus {
    PENDING,
    DEAD
}
