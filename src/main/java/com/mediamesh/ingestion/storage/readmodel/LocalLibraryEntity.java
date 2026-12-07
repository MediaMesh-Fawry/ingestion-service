package com.mediamesh.ingestion.storage.readmodel;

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
 * Local read-model projection of library state synchronized from {@code library.events}.
 */
@Entity
@Table(name = "local_libraries")
@Getter
@Builder
@NoArgsConstructor(access = AccessLevel.PROTECTED)
@AllArgsConstructor(access = AccessLevel.PRIVATE)
public class LocalLibraryEntity {

    @Id
    @Column(name = "library_id", nullable = false, updatable = false)
    private UUID libraryId;

    @Column(name = "group_id", nullable = false)
    private UUID groupId;

    @Column(name = "is_deleted", nullable = false)
    private boolean deleted;

    @Column(name = "source_occurred_at", nullable = false)
    private Instant sourceOccurredAt;

    @Column(name = "updated_at", nullable = false)
    private Instant updatedAt;
}
