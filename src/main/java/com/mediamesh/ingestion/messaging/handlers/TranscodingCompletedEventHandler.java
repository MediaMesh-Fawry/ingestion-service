package com.mediamesh.ingestion.messaging.handlers;

import com.mediamesh.ingestion.common.config.S3Properties;
import com.mediamesh.ingestion.messaging.EventPayloadReader;
import com.mediamesh.ingestion.storage.PartGeometry;
import com.mediamesh.ingestion.storage.persistence.DeletedGroupTombstoneRepository;
import com.mediamesh.ingestion.storage.persistence.DeletedMediaTombstoneRepository;
import com.mediamesh.ingestion.storage.persistence.StorageObjectEntity;
import com.mediamesh.ingestion.storage.persistence.StorageObjectRepository;
import com.mediamesh.ingestion.storage.quota.QuotaService;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;
import tools.jackson.databind.JsonNode;

/**
 * Handles {@code TRANSCODING_COMPLETED} events with monotonic attempt tracking
 * and cleanup of superseded or tombstoned transcoding outputs.
 */
@Component
@RequiredArgsConstructor
public class TranscodingCompletedEventHandler implements MediaLifecycleEventHandler {

    private final DeletedMediaTombstoneRepository deletedMediaTombstoneRepository;
    private final DeletedGroupTombstoneRepository deletedGroupTombstoneRepository;
    private final StorageObjectRepository storageObjectRepository;
    private final MediaDeletionService mediaDeletionService;
    private final QuotaService quotaService;
    private final S3Properties s3Properties;

    @Override
    public String eventType() {
        return "TRANSCODING_COMPLETED";
    }

    @Override
    public void handle(JsonNode payload) {
        UUID mediaId = EventPayloadReader.requireUuid(payload, "mediaId");
        UUID groupId = EventPayloadReader.requireUuid(payload, "groupId");
        int attempt = EventPayloadReader.requirePositiveInt(payload, "attempt");

        String processedBucket = EventPayloadReader.optionalNonBlankText(payload, "processedBucket");
        if (processedBucket == null) {
            processedBucket = s3Properties.processedBucket();
        }
        String processedPrefix = EventPayloadReader.optionalNonBlankText(payload, "processedPrefix");
        if (processedPrefix == null) {
            processedPrefix = PartGeometry.processedHlsAttemptPrefix(groupId, mediaId, attempt);
        }
        long totalOutputBytes = EventPayloadReader.optionalNonNegativeLong(payload, "totalOutputBytes", 0L);

        Instant now = Instant.now();

        if (deletedMediaTombstoneRepository.existsById(mediaId)
                || deletedGroupTombstoneRepository.existsById(groupId)) {
            mediaDeletionService.enqueueDeletePrefix(processedBucket, processedPrefix, now);
            mediaDeletionService.enqueueDeletePrefix(
                    processedBucket,
                    PartGeometry.processedThumbnailsAttemptPrefix(groupId, mediaId, attempt),
                    now);
            return;
        }

        Optional<StorageObjectEntity> existingOpt = storageObjectRepository.findByMediaId(mediaId);
        long previousProcessedBytes = existingOpt.map(StorageObjectEntity::getProcessedSizeBytes).orElse(0L);
        UUID uploadId = existingOpt.map(StorageObjectEntity::getUploadId).orElse(null);

        int updated = storageObjectRepository.updateTranscodeAttemptIfNewer(
                mediaId, attempt, totalOutputBytes);
        if (updated == 1) {
            quotaService.adjustDerivedBytes(
                    groupId,
                    mediaId,
                    uploadId,
                    attempt,
                    totalOutputBytes - previousProcessedBytes,
                    now);
            if (attempt > 1) {
                for (int k = 1; k < attempt; k++) {
                    mediaDeletionService.enqueueDeletePrefix(
                            processedBucket,
                            PartGeometry.processedHlsAttemptPrefix(groupId, mediaId, k),
                            now);
                    mediaDeletionService.enqueueDeletePrefix(
                            processedBucket,
                            PartGeometry.processedThumbnailsAttemptPrefix(groupId, mediaId, k),
                            now);
                }
            }
        }
    }
}
