package com.mediamesh.ingestion.messaging.handlers;

import com.mediamesh.ingestion.messaging.EventPayloadReader;
import com.mediamesh.ingestion.storage.persistence.DeletedMediaTombstoneRepository;
import com.mediamesh.ingestion.storage.persistence.StorageObjectRepository;
import java.time.Instant;
import java.util.UUID;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.databind.JsonNode;

/**
 * Handles {@code MEDIA_DELETED} events by recording a media tombstone and cascading
 * deletion or abort for the single media item.
 */
@Component
@RequiredArgsConstructor
public class MediaDeletedEventHandler implements MediaLifecycleEventHandler {

    private final DeletedMediaTombstoneRepository deletedMediaTombstoneRepository;
    private final StorageObjectRepository storageObjectRepository;
    private final MediaDeletionService mediaDeletionService;

    @Override
    public String eventType() {
        return "MEDIA_DELETED";
    }

    @Override
    @Transactional
    public void handle(JsonNode payload) {
        UUID mediaId = EventPayloadReader.requireUuid(payload, "mediaId");
        UUID groupId = EventPayloadReader.requireUuid(payload, "groupId");
        Instant now = Instant.now();

        deletedMediaTombstoneRepository.insertIgnore(mediaId, groupId);
        storageObjectRepository.findByMediaIdForUpdate(mediaId)
                .ifPresent(entity -> mediaDeletionService.deleteMediaEntity(entity, now, true));
    }
}
