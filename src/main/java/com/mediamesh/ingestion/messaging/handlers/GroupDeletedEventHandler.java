package com.mediamesh.ingestion.messaging.handlers;

import com.mediamesh.ingestion.common.config.S3Properties;
import com.mediamesh.ingestion.messaging.EventEnvelopeParser.ParsedEvent;
import com.mediamesh.ingestion.messaging.EventPayloadReader;
import com.mediamesh.ingestion.storage.PartGeometry;
import com.mediamesh.ingestion.storage.persistence.DeletedGroupTombstoneRepository;
import com.mediamesh.ingestion.storage.persistence.StorageObjectEntity;
import com.mediamesh.ingestion.storage.persistence.StorageObjectRepository;
import com.mediamesh.ingestion.storage.quota.QuotaService;
import com.mediamesh.ingestion.storage.readmodel.LocalGroupMembershipRepository;
import com.mediamesh.ingestion.storage.readmodel.LocalLibraryRepository;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

/**
 * Handles {@code GROUP_DELETED} events by soft-deleting local read-models, recording a group
 * tombstone, cascading per-media tombstones/DB transitions/multipart aborts, and enqueueing
 * group-wide {@code DELETE_PREFIX} sweeps.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class GroupDeletedEventHandler implements IdentityGroupEventHandler {

    private final LocalGroupMembershipRepository membershipRepository;
    private final LocalLibraryRepository libraryRepository;
    private final DeletedGroupTombstoneRepository deletedGroupTombstoneRepository;
    private final StorageObjectRepository storageObjectRepository;
    private final MediaDeletionService mediaDeletionService;
    private final QuotaService quotaService;
    private final S3Properties s3Properties;

    @Override
    public String eventType() {
        return "GROUP_DELETED";
    }

    @Override
    public void handle(ParsedEvent event, Instant now) {
        UUID groupId = EventPayloadReader.requireUuid(event.payload(), "groupId");

        membershipRepository.softDeleteAllByGroupId(groupId, event.occurredAt(), now);
        libraryRepository.softDeleteAllByGroupId(groupId, event.occurredAt(), now);
        deletedGroupTombstoneRepository.insertIgnore(groupId);

        List<StorageObjectEntity> objects = storageObjectRepository.findByGroupId(groupId);
        for (StorageObjectEntity entity : objects) {
            mediaDeletionService.deleteMediaEntity(entity, now, false);
        }

        quotaService.reclaimOnGroupDelete(groupId, now);

        mediaDeletionService.enqueueDeletePrefix(
                s3Properties.rawBucket(), PartGeometry.rawGroupPrefix(groupId), now);
        mediaDeletionService.enqueueDeletePrefix(
                s3Properties.processedBucket(), PartGeometry.processedGroupPrefix(groupId), now);

        log.info("GROUP_DELETED cascaded groupId={} mediaCount={}", groupId, objects.size());
    }
}
