package com.mediamesh.ingestion.messaging.handlers;

import com.mediamesh.ingestion.messaging.EventEnvelopeParser.ParsedEvent;
import com.mediamesh.ingestion.messaging.EventPayloadReader;
import com.mediamesh.ingestion.storage.lifecycle.TombstoneChecker;
import com.mediamesh.ingestion.storage.readmodel.LocalGroupMembershipRepository;
import com.mediamesh.ingestion.storage.readmodel.LocalLibraryRepository;
import java.time.Instant;
import java.util.UUID;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

/**
 * Handles {@code GROUP_DELETED} events by soft-deleting local read-models,
 * recording a group tombstone, and delegating group storage/quota cascade
 * cleanup.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class GroupDeletedEventHandler implements IdentityGroupEventHandler {

    private final LocalGroupMembershipRepository membershipRepository;
    private final LocalLibraryRepository libraryRepository;
    private final TombstoneChecker tombstoneChecker;
    private final MediaDeletionService mediaDeletionService;

    @Override
    public String eventType() {
        return "GROUP_DELETED";
    }

    @Override
    public void handle(ParsedEvent event, Instant now) {
        UUID groupId = EventPayloadReader.requireUuid(event.payload(), "groupId");

        membershipRepository.softDeleteAllByGroupId(groupId, event.occurredAt(), now);
        libraryRepository.softDeleteAllByGroupId(groupId, event.occurredAt(), now);
        tombstoneChecker.recordGroupTombstone(groupId);

        int mediaCount = mediaDeletionService.deleteGroupStorage(groupId, now);

        log.info("GROUP_DELETED cascaded groupId={} mediaCount={}", groupId, mediaCount);
    }
}
