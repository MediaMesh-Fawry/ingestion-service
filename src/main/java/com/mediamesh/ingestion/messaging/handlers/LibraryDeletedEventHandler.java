package com.mediamesh.ingestion.messaging.handlers;

import com.mediamesh.ingestion.messaging.EventPayloadReader;
import com.mediamesh.ingestion.storage.persistence.DeletedLibraryTombstoneRepository;
import com.mediamesh.ingestion.storage.persistence.StorageObjectEntity;
import com.mediamesh.ingestion.storage.persistence.StorageObjectRepository;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;
import tools.jackson.databind.JsonNode;

/**
 * Handles {@code LIBRARY_DELETED} events by recording a library tombstone and cascading
 * per-media deletion across all media belonging to the library.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class LibraryDeletedEventHandler implements MediaLifecycleEventHandler {

    private final DeletedLibraryTombstoneRepository deletedLibraryTombstoneRepository;
    private final StorageObjectRepository storageObjectRepository;
    private final MediaDeletionService mediaDeletionService;

    @Override
    public String eventType() {
        return "LIBRARY_DELETED";
    }

    @Override
    public void handle(JsonNode payload) {
        UUID libraryId = EventPayloadReader.requireUuid(payload, "libraryId");
        UUID groupId = EventPayloadReader.requireUuid(payload, "groupId");
        Instant now = Instant.now();

        deletedLibraryTombstoneRepository.insertIgnore(libraryId, groupId);

        List<StorageObjectEntity> objects = storageObjectRepository.findByLibraryId(libraryId);
        for (StorageObjectEntity entity : objects) {
            mediaDeletionService.deleteMediaEntity(entity, now, true);
        }
        log.info(
                "LIBRARY_DELETED cascaded libraryId={} groupId={} mediaCount={}",
                libraryId,
                groupId,
                objects.size());
    }
}
