package com.mediamesh.ingestion.messaging.handlers;

import com.mediamesh.ingestion.common.config.S3Properties;
import com.mediamesh.ingestion.messaging.EventPayloadReader;
import com.mediamesh.ingestion.storage.PartGeometry;
import com.mediamesh.ingestion.storage.persistence.DeletedGroupTombstoneRepository;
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
 * Handles {@code GROUP_DELETED} events by recording a group tombstone, cascading
 * per-media tombstones/DB transitions/multipart aborts, and enqueueing group-wide
 * {@code DELETE_PREFIX} sweeps.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class GroupDeletedEventHandler implements MediaLifecycleEventHandler {

    private final DeletedGroupTombstoneRepository deletedGroupTombstoneRepository;
    private final StorageObjectRepository storageObjectRepository;
    private final MediaDeletionService mediaDeletionService;
    private final S3Properties s3Properties;

    @Override
    public String eventType() {
        return "GROUP_DELETED";
    }

    @Override
    public void handle(JsonNode payload) {
        UUID groupId = EventPayloadReader.requireUuid(payload, "groupId");
        Instant now = Instant.now();

        deletedGroupTombstoneRepository.insertIgnore(groupId);

        List<StorageObjectEntity> objects = storageObjectRepository.findByGroupId(groupId);
        for (StorageObjectEntity entity : objects) {
            mediaDeletionService.deleteMediaEntity(entity, now, false);
        }

        mediaDeletionService.enqueueDeletePrefix(
                s3Properties.rawBucket(), PartGeometry.rawGroupPrefix(groupId), now);
        mediaDeletionService.enqueueDeletePrefix(
                s3Properties.processedBucket(), PartGeometry.processedGroupPrefix(groupId), now);

        log.info("GROUP_DELETED cascaded groupId={} mediaCount={}", groupId, objects.size());
    }
}
