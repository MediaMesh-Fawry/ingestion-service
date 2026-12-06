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
 * JPA entity for {@code deleted_media_tombstones} preventing late commits or transcodes
 * from resurrecting deleted media.
 */
@Entity
@Table(name = "deleted_media_tombstones")
@Getter
@NoArgsConstructor(access = AccessLevel.PROTECTED)
public class DeletedMediaTombstoneEntity {

    @Id
    @Column(name = "media_id", nullable = false, updatable = false)
    private UUID mediaId;

    @Column(name = "group_id", nullable = false, updatable = false)
    private UUID groupId;

    @Column(name = "deleted_at", nullable = false, updatable = false)
    private Instant deletedAt;
}
