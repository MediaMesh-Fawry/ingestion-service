package com.mediamesh.ingestion.storage.persistence;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.PrePersist;
import jakarta.persistence.Table;
import java.time.Instant;
import java.util.UUID;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

/**
 * JPA entity for {@code deleted_library_tombstones} blocking new uploads,
 * late commits, or stuck-commit recoveries belonging to deleted libraries.
 */
@Entity
@Table(name = "deleted_library_tombstones")
@Getter
@Setter
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class DeletedLibraryTombstoneEntity {

    @Id
    @Column(name = "library_id", nullable = false, updatable = false)
    private UUID libraryId;

    @Column(name = "group_id", nullable = false, updatable = false)
    private UUID groupId;

    @Column(name = "deleted_at", nullable = false, updatable = false)
    private Instant deletedAt;

    @PrePersist
    void onCreate() {
        if (deletedAt == null) {
            deletedAt = Instant.now();
        }
    }
}
