package com.mediamesh.ingestion.messaging.handlers;

import com.mediamesh.ingestion.messaging.EventEnvelopeParser.ParsedEvent;
import com.mediamesh.ingestion.messaging.EventPayloadReader;
import com.mediamesh.ingestion.storage.persistence.DeletedLibraryTombstoneRepository;
import com.mediamesh.ingestion.storage.persistence.StorageObjectEntity;
import com.mediamesh.ingestion.storage.persistence.StorageObjectRepository;
import com.mediamesh.ingestion.storage.quota.QuotaLedgerReason;
import com.mediamesh.ingestion.storage.readmodel.LocalLibraryRepository;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

/**
 * Handles {@code LIBRARY_DELETED} events by marking {@code local_libraries} deleted,
 * recording a library tombstone, and cascading per-media deletion across all media
 * belonging to the library.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class LibraryDeletedEventHandler implements LibraryEventHandler {

    private final LocalLibraryRepository libraryRepository;
    private final DeletedLibraryTombstoneRepository deletedLibraryTombstoneRepository;
    private final StorageObjectRepository storageObjectRepository;
    private final MediaDeletionService mediaDeletionService;

    @Override
    public String eventType() {
        return "LIBRARY_DELETED";
    }

    @Override
    public void handle(ParsedEvent event, Instant now) {
        UUID libraryId = EventPayloadReader.requireUuid(event.payload(), "libraryId");
        UUID groupId = EventPayloadReader.requireUuid(event.payload(), "groupId");

        libraryRepository.upsertDeleted(libraryId, groupId, event.occurredAt(), now);
        deletedLibraryTombstoneRepository.insertIgnore(libraryId, groupId);

        List<StorageObjectEntity> objects = storageObjectRepository.findByLibraryId(libraryId);
        for (StorageObjectEntity entity : objects) {
            mediaDeletionService.deleteMediaEntity(entity, now, true, QuotaLedgerReason.LIBRARY_DELETE);
        }
        log.info(
                "LIBRARY_DELETED cascaded libraryId={} groupId={} mediaCount={}",
                libraryId,
                groupId,
                objects.size());
    }
}
