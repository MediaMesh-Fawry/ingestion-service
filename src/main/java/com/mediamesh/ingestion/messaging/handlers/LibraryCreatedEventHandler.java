package com.mediamesh.ingestion.messaging.handlers;

import com.mediamesh.ingestion.messaging.EventEnvelopeParser.ParsedEvent;
import com.mediamesh.ingestion.messaging.EventPayloadReader;
import com.mediamesh.ingestion.storage.readmodel.LocalLibraryRepository;
import java.time.Instant;
import java.util.UUID;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

/**
 * Handles {@code LIBRARY_CREATED} events by upserting an active {@code local_libraries} row.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class LibraryCreatedEventHandler implements LibraryEventHandler {

    private final LocalLibraryRepository libraryRepository;

    @Override
    public String eventType() {
        return "LIBRARY_CREATED";
    }

    @Override
    public void handle(ParsedEvent event, Instant now) {
        upsertActiveLibrary(libraryRepository, event, now);
    }

    static void upsertActiveLibrary(LocalLibraryRepository libraryRepository, ParsedEvent event, Instant now) {
        UUID libraryId = EventPayloadReader.requireUuid(event.payload(), "libraryId");
        UUID groupId = EventPayloadReader.requireUuid(event.payload(), "groupId");
        int updated = libraryRepository.upsertActive(libraryId, groupId, event.occurredAt(), now);
        if (updated == 0) {
            log.debug(
                    "Ignoring out-of-order {} eventId={} libraryId={} occurredAt={}",
                    event.eventType(),
                    event.eventId(),
                    libraryId,
                    event.occurredAt());
        }
    }
}
