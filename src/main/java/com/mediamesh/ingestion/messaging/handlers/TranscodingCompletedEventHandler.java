package com.mediamesh.ingestion.messaging.handlers;

import com.mediamesh.ingestion.common.config.S3Properties;
import com.mediamesh.ingestion.messaging.EventPayloadReader;
import com.mediamesh.ingestion.storage.PartGeometry;
import com.mediamesh.ingestion.storage.lifecycle.TombstoneChecker;
import com.mediamesh.ingestion.storage.persistence.StorageObjectEntity;
import com.mediamesh.ingestion.storage.persistence.StorageObjectRepository;
import com.mediamesh.ingestion.storage.quota.QuotaService;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.databind.JsonNode;

/**
 * Handles {@code TRANSCODING_COMPLETED} events with monotonic attempt tracking
 * and cleanup of superseded or tombstoned transcoding outputs.
 */
@Component
@RequiredArgsConstructor
public class TranscodingCompletedEventHandler implements MediaLifecycleEventHandler {

    private final TombstoneChecker tombstoneChecker;
    private final StorageObjectRepository storageObjectRepository;
    private final MediaDeletionService mediaDeletionService;
    private final QuotaService quotaService;
    private final S3Properties s3Properties;

    @Override
    public String eventType() {
        return "TRANSCODING_COMPLETED";
    }

    @Override
    @Transactional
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

        if (tombstoneChecker.isMediaOrGroupDeleted(mediaId, groupId)) {
            enqueueAttemptCleanup(processedBucket, processedPrefix, groupId, mediaId, attempt, now);
            return;
        }

        Optional<StorageObjectEntity> existingOpt = storageObjectRepository.findByMediaIdForUpdate(mediaId);
        if (tombstoneChecker.isMediaOrGroupDeleted(mediaId, groupId)) {
            enqueueAttemptCleanup(processedBucket, processedPrefix, groupId, mediaId, attempt, now);
            return;
        }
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
            for (int k = 1; k < attempt; k++) {
                enqueueAttemptCleanup(
                        processedBucket,
                        PartGeometry.processedHlsAttemptPrefix(groupId, mediaId, k),
                        groupId,
                        mediaId,
                        k,
                        now);
            }
        }
    }

    private void enqueueAttemptCleanup(
            String processedBucket,
            String hlsPrefix,
            UUID groupId,
            UUID mediaId,
            int attempt,
            Instant now) {
        mediaDeletionService.enqueueDeletePrefix(processedBucket, hlsPrefix, now);
        mediaDeletionService.enqueueDeletePrefix(
                processedBucket,
                PartGeometry.processedThumbnailsAttemptPrefix(groupId, mediaId, attempt),
                now);
    }
}
