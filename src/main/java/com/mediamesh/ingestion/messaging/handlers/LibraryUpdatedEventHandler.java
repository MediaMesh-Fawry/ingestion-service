package com.mediamesh.ingestion.messaging.handlers;

import com.mediamesh.ingestion.messaging.EventEnvelopeParser.ParsedEvent;
import com.mediamesh.ingestion.storage.readmodel.LocalLibraryRepository;
import java.time.Instant;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;

/**
 * Handles {@code LIBRARY_UPDATED} events by upserting an active {@code local_libraries} row.
 */
@Component
@RequiredArgsConstructor
public class LibraryUpdatedEventHandler implements LibraryEventHandler {

    private final LocalLibraryRepository libraryRepository;

    @Override
    public String eventType() {
        return "LIBRARY_UPDATED";
    }

    @Override
    public void handle(ParsedEvent event, Instant now) {
        LibraryCreatedEventHandler.upsertActiveLibrary(libraryRepository, event, now);
    }
}
