package com.mediamesh.ingestion.storage.persistence;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import java.time.Instant;
import java.util.UUID;
import lombok.AccessLevel;
import lombok.Getter;
import lombok.NoArgsConstructor;

/**
 * JPA entity for {@code deleted_library_tombstones} blocking new uploads,
 * late commits, or stuck-commit recoveries belonging to deleted libraries.
 */
@Entity
@Table(name = "deleted_library_tombstones")
@Getter
@NoArgsConstructor(access = AccessLevel.PROTECTED)
public class DeletedLibraryTombstoneEntity {

    @Id
    @Column(name = "library_id", nullable = false, updatable = false)
    private UUID libraryId;

    @Column(name = "group_id", nullable = false, updatable = false)
    private UUID groupId;

    @Column(name = "deleted_at", nullable = false, updatable = false)
    private Instant deletedAt;
}
