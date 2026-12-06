package com.mediamesh.ingestion.messaging;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.reset;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

import com.mediamesh.ingestion.TestcontainersConfiguration;
import com.mediamesh.ingestion.common.config.RabbitTopologyConfig;
import com.mediamesh.ingestion.messaging.persistence.ProcessedEventRepository;
import com.mediamesh.ingestion.storage.PartGeometry;
import com.mediamesh.ingestion.storage.persistence.CleanupKind;
import com.mediamesh.ingestion.storage.persistence.DeletedGroupTombstoneRepository;
import com.mediamesh.ingestion.storage.persistence.DeletedLibraryTombstoneRepository;
import com.mediamesh.ingestion.storage.persistence.DeletedMediaTombstoneRepository;
import com.mediamesh.ingestion.storage.persistence.StorageCleanupEntity;
import com.mediamesh.ingestion.storage.persistence.StorageCleanupRepository;
import com.mediamesh.ingestion.storage.persistence.StorageObjectEntity;
import com.mediamesh.ingestion.storage.persistence.StorageObjectRepository;
import com.mediamesh.ingestion.storage.persistence.StorageObjectStatus;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.amqp.core.AmqpAdmin;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;

@SpringBootTest(properties = "storage.cleanup.enabled=false")
@ActiveProfiles("test")
@Import(TestcontainersConfiguration.class)
class MediaLifecycleConsumerIntegrationTest {

    @Autowired
    private RabbitTemplate rabbitTemplate;

    @Autowired
    private AmqpAdmin amqpAdmin;

    @Autowired
    private StorageObjectRepository storageObjectRepository;

    @Autowired
    private StorageCleanupRepository storageCleanupRepository;

    @Autowired
    private DeletedMediaTombstoneRepository deletedMediaTombstoneRepository;

    @Autowired
    private DeletedLibraryTombstoneRepository deletedLibraryTombstoneRepository;

    @Autowired
    private DeletedGroupTombstoneRepository deletedGroupTombstoneRepository;

    @MockitoSpyBean
    private ProcessedEventRepository processedEventRepository;

    @BeforeEach
    void setUp() {
        storageCleanupRepository.deleteAll();
        storageObjectRepository.deleteAll();
        deletedMediaTombstoneRepository.deleteAll();
        deletedLibraryTombstoneRepository.deleteAll();
        deletedGroupTombstoneRepository.deleteAll();
        processedEventRepository.deleteAll();
        amqpAdmin.purgeQueue(RabbitTopologyConfig.MEDIA_LIFECYCLE_QUEUE, false);
        amqpAdmin.purgeQueue(RabbitTopologyConfig.MEDIA_LIFECYCLE_DLQ, false);
    }

    @AfterEach
    void tearDown() {
        reset(processedEventRepository);
    }

    @Test
    void deduplicatesDuplicateEventIdViaProcessedEvents() {
        UUID eventId = UUID.randomUUID();
        String json = """
                {
                  "eventId": "%s",
                  "eventType": "MEDIA_DELETED",
                  "schemaVersion": 1,
                  "occurredAt": "2026-12-04T12:00:00Z",
                  "correlationId": "%s",
                  "producer": "library-service",
                  "payload": {
                    "mediaId": "%s",
                    "groupId": "%s"
                  }
                }
                """.formatted(eventId, UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID());

        sendJson(RabbitTopologyConfig.MEDIA_DELETED_ROUTING_KEY, json);
        sendJson(RabbitTopologyConfig.MEDIA_DELETED_ROUTING_KEY, json);

        Awaitility.await().atMost(5, TimeUnit.SECONDS).untilAsserted(() -> {
            assertThat(processedEventRepository.findById(eventId)).isPresent();
            verify(processedEventRepository, times(2)).insertIgnore(eq(eventId), eq("MEDIA_DELETED"));
        });

        assertThat(rabbitTemplate.receive(RabbitTopologyConfig.MEDIA_LIFECYCLE_DLQ, 500)).isNull();
    }

    @Test
    void malformedJsonRoutesToDlq() {
        sendJson(RabbitTopologyConfig.MEDIA_DELETED_ROUTING_KEY, "{not-valid-json");

        Message dlqMessage = rabbitTemplate.receive(RabbitTopologyConfig.MEDIA_LIFECYCLE_DLQ, 10000);
        assertThat(dlqMessage).isNotNull();
        assertThat(new String(dlqMessage.getBody(), StandardCharsets.UTF_8)).isEqualTo("{not-valid-json");
    }

    @Test
    void transientFailureRetriesThreeTimesThenRoutesToDlq() {
        UUID eventId = UUID.randomUUID();
        doThrow(new RuntimeException("transient db outage"))
                .when(processedEventRepository)
                .insertIgnore(eq(eventId), any());

        String json = """
                {
                  "eventId": "%s",
                  "eventType": "TRANSCODING_COMPLETED",
                  "schemaVersion": 1,
                  "occurredAt": "2026-12-04T12:00:00Z",
                  "correlationId": "%s",
                  "producer": "transcoding-service",
                  "payload": {
                    "mediaId": "%s",
                    "groupId": "%s",
                    "attempt": 1
                  }
                }
                """.formatted(eventId, UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID());

        sendJson(RabbitTopologyConfig.TRANSCODING_COMPLETED_ROUTING_KEY, json);

        Message dlqMessage = rabbitTemplate.receive(RabbitTopologyConfig.MEDIA_LIFECYCLE_DLQ, 10000);
        assertThat(dlqMessage).isNotNull();
        verify(processedEventRepository, times(3)).insertIgnore(eq(eventId), eq("TRANSCODING_COMPLETED"));
    }

    @Test
    void mediaDeletedCascadesCommittedAndPendingUploads() {
        UUID committedMediaId = UUID.randomUUID();
        UUID committedGroupId = UUID.randomUUID();
        StorageObjectEntity committed = saveStorageObject(
                committedMediaId, committedGroupId, StorageObjectStatus.COMMITTED);

        UUID pendingMediaId = UUID.randomUUID();
        UUID pendingGroupId = UUID.randomUUID();
        StorageObjectEntity pending = saveStorageObject(
                pendingMediaId, pendingGroupId, StorageObjectStatus.PENDING);

        sendJson(RabbitTopologyConfig.MEDIA_DELETED_ROUTING_KEY, """
                {
                  "eventId": "%s",
                  "eventType": "MEDIA_DELETED",
                  "schemaVersion": 1,
                  "occurredAt": "2026-12-04T12:00:00Z",
                  "correlationId": "%s",
                  "producer": "library-service",
                  "payload": { "mediaId": "%s", "groupId": "%s" }
                }
                """.formatted(UUID.randomUUID(), UUID.randomUUID(), committedMediaId, committedGroupId));

        sendJson(RabbitTopologyConfig.MEDIA_DELETED_ROUTING_KEY, """
                {
                  "eventId": "%s",
                  "eventType": "MEDIA_DELETED",
                  "schemaVersion": 1,
                  "occurredAt": "2026-12-04T12:00:00Z",
                  "correlationId": "%s",
                  "producer": "library-service",
                  "payload": { "mediaId": "%s", "groupId": "%s" }
                }
                """.formatted(UUID.randomUUID(), UUID.randomUUID(), pendingMediaId, pendingGroupId));

        Awaitility.await().atMost(5, TimeUnit.SECONDS).untilAsserted(() -> {
            assertThat(deletedMediaTombstoneRepository.existsById(committedMediaId)).isTrue();
            assertThat(deletedMediaTombstoneRepository.existsById(pendingMediaId)).isTrue();

            assertThat(storageObjectRepository.findById(committed.getUploadId()).orElseThrow().getStatus())
                    .isEqualTo(StorageObjectStatus.DELETED);
            assertThat(storageObjectRepository.findById(pending.getUploadId()).orElseThrow().getStatus())
                    .isEqualTo(StorageObjectStatus.ABORTED);

            List<StorageCleanupEntity> tasks = storageCleanupRepository.findAll();
            assertThat(tasks).anyMatch(t -> t.getKind() == CleanupKind.DELETE_OBJECT
                    && t.getObjectKey().equals(committed.getObjectKey()));
            assertThat(tasks).anyMatch(t -> t.getKind() == CleanupKind.DELETE_PREFIX
                    && t.getObjectKey().equals(PartGeometry.processedPrefix(committedGroupId, committedMediaId)));
            assertThat(tasks).anyMatch(t -> t.getKind() == CleanupKind.ABORT_MP
                    && t.getObjectKey().equals(pending.getObjectKey()));
        });
    }

    @Test
    void transcodingCompletedUpdatesMonotonicallyAndPurgesSupersededOrTombstonedOutputs() {
        UUID mediaId = UUID.randomUUID();
        UUID groupId = UUID.randomUUID();
        StorageObjectEntity entity = saveStorageObject(mediaId, groupId, StorageObjectStatus.COMMITTED);

        // Attempt 1
        sendJson(RabbitTopologyConfig.TRANSCODING_COMPLETED_ROUTING_KEY, transcodeJson(mediaId, groupId, 1, 5000L));
        Awaitility.await().atMost(5, TimeUnit.SECONDS).untilAsserted(() -> {
            StorageObjectEntity updated = storageObjectRepository.findById(entity.getUploadId()).orElseThrow();
            assertThat(updated.getLastTranscodeAttempt()).isEqualTo(1);
            assertThat(updated.getProcessedSizeBytes()).isEqualTo(5000L);
        });

        // Attempt 2 supersedes attempt 1 -> purges a1 HLS & thumbnails
        sendJson(RabbitTopologyConfig.TRANSCODING_COMPLETED_ROUTING_KEY, transcodeJson(mediaId, groupId, 2, 7500L));
        Awaitility.await().atMost(5, TimeUnit.SECONDS).untilAsserted(() -> {
            StorageObjectEntity updated = storageObjectRepository.findById(entity.getUploadId()).orElseThrow();
            assertThat(updated.getLastTranscodeAttempt()).isEqualTo(2);
            assertThat(updated.getProcessedSizeBytes()).isEqualTo(7500L);
            List<StorageCleanupEntity> tasks = storageCleanupRepository.findAll();
            assertThat(tasks).anyMatch(t -> t.getKind() == CleanupKind.DELETE_PREFIX
                    && t.getObjectKey().equals(PartGeometry.processedHlsAttemptPrefix(groupId, mediaId, 1)));
            assertThat(tasks).anyMatch(t -> t.getKind() == CleanupKind.DELETE_PREFIX
                    && t.getObjectKey().equals(PartGeometry.processedThumbnailsAttemptPrefix(groupId, mediaId, 1)));
        });

        // Stale attempt 1 arriving late -> ignored
        sendJson(RabbitTopologyConfig.TRANSCODING_COMPLETED_ROUTING_KEY, transcodeJson(mediaId, groupId, 1, 1111L));
        Awaitility.await().during(500, TimeUnit.MILLISECONDS).atMost(2, TimeUnit.SECONDS).untilAsserted(() -> {
            StorageObjectEntity updated = storageObjectRepository.findById(entity.getUploadId()).orElseThrow();
            assertThat(updated.getLastTranscodeAttempt()).isEqualTo(2);
            assertThat(updated.getProcessedSizeBytes()).isEqualTo(7500L);
        });

        // Tombstoned media -> late transcoding output purged without touching storage_objects
        UUID deletedMediaId = UUID.randomUUID();
        UUID deletedGroupId = UUID.randomUUID();
        deletedMediaTombstoneRepository.insertIgnore(deletedMediaId, deletedGroupId);

        sendJson(RabbitTopologyConfig.TRANSCODING_COMPLETED_ROUTING_KEY,
                transcodeJson(deletedMediaId, deletedGroupId, 1, 9000L));
        Awaitility.await().atMost(5, TimeUnit.SECONDS).untilAsserted(() -> {
            List<StorageCleanupEntity> tasks = storageCleanupRepository.findAll();
            assertThat(tasks).anyMatch(t -> t.getKind() == CleanupKind.DELETE_PREFIX
                    && t.getObjectKey().equals(PartGeometry.processedHlsAttemptPrefix(deletedGroupId, deletedMediaId, 1)));
            assertThat(tasks).anyMatch(t -> t.getKind() == CleanupKind.DELETE_PREFIX
                    && t.getObjectKey().equals(
                            PartGeometry.processedThumbnailsAttemptPrefix(deletedGroupId, deletedMediaId, 1)));
        });
    }

    @Test
    void libraryDeletedCascadesAllMediaInLibraryWithoutAffectingOtherLibraries() {
        UUID groupId = UUID.randomUUID();
        UUID libraryA = UUID.randomUUID();
        UUID libraryB = UUID.randomUUID();

        UUID committedMediaId = UUID.randomUUID();
        UUID pendingMediaId = UUID.randomUUID();
        UUID otherLibMediaId = UUID.randomUUID();

        StorageObjectEntity committed = saveStorageObject(committedMediaId, groupId, libraryA, StorageObjectStatus.COMMITTED);
        StorageObjectEntity pending = saveStorageObject(pendingMediaId, groupId, libraryA, StorageObjectStatus.PENDING);
        StorageObjectEntity otherLib = saveStorageObject(otherLibMediaId, groupId, libraryB, StorageObjectStatus.COMMITTED);

        sendJson(RabbitTopologyConfig.LIBRARY_DELETED_ROUTING_KEY, """
                {
                  "eventId": "%s",
                  "eventType": "LIBRARY_DELETED",
                  "schemaVersion": 1,
                  "occurredAt": "2026-12-06T10:00:00Z",
                  "correlationId": "%s",
                  "producer": "library-service",
                  "payload": { "libraryId": "%s", "groupId": "%s" }
                }
                """.formatted(UUID.randomUUID(), UUID.randomUUID(), libraryA, groupId));

        Awaitility.await().atMost(5, TimeUnit.SECONDS).untilAsserted(() -> {
            assertThat(deletedLibraryTombstoneRepository.existsById(libraryA)).isTrue();
            assertThat(deletedMediaTombstoneRepository.existsById(committedMediaId)).isTrue();
            assertThat(deletedMediaTombstoneRepository.existsById(pendingMediaId)).isTrue();
            assertThat(deletedMediaTombstoneRepository.existsById(otherLibMediaId)).isFalse();

            assertThat(storageObjectRepository.findById(committed.getUploadId()).orElseThrow().getStatus())
                    .isEqualTo(StorageObjectStatus.DELETED);
            assertThat(storageObjectRepository.findById(pending.getUploadId()).orElseThrow().getStatus())
                    .isEqualTo(StorageObjectStatus.ABORTED);
            assertThat(storageObjectRepository.findById(otherLib.getUploadId()).orElseThrow().getStatus())
                    .isEqualTo(StorageObjectStatus.COMMITTED);

            List<StorageCleanupEntity> tasks = storageCleanupRepository.findAll();
            assertThat(tasks).anyMatch(t -> t.getKind() == CleanupKind.DELETE_OBJECT
                    && t.getObjectKey().equals(committed.getObjectKey()));
            assertThat(tasks).anyMatch(t -> t.getKind() == CleanupKind.DELETE_PREFIX
                    && t.getObjectKey().equals(PartGeometry.processedPrefix(groupId, committedMediaId)));
            assertThat(tasks).anyMatch(t -> t.getKind() == CleanupKind.ABORT_MP
                    && t.getObjectKey().equals(pending.getObjectKey()));
            assertThat(tasks).noneMatch(t -> t.getObjectKey().equals(otherLib.getObjectKey()));
        });
    }

    @Test
    void groupDeletedCascadesTombstonesAbortsInFlightAndEnqueuesGroupPrefixDeletes() {
        UUID groupA = UUID.randomUUID();
        UUID groupB = UUID.randomUUID();
        UUID libraryA = UUID.randomUUID();
        UUID libraryB = UUID.randomUUID();

        UUID committedMediaId = UUID.randomUUID();
        UUID pendingMediaId = UUID.randomUUID();
        UUID otherGroupMediaId = UUID.randomUUID();

        StorageObjectEntity committed = saveStorageObject(committedMediaId, groupA, libraryA, StorageObjectStatus.COMMITTED);
        StorageObjectEntity pending = saveStorageObject(pendingMediaId, groupA, libraryA, StorageObjectStatus.PENDING);
        StorageObjectEntity otherGroup = saveStorageObject(otherGroupMediaId, groupB, libraryB, StorageObjectStatus.COMMITTED);

        sendJson(RabbitTopologyConfig.GROUP_DELETED_ROUTING_KEY, """
                {
                  "eventId": "%s",
                  "eventType": "GROUP_DELETED",
                  "schemaVersion": 1,
                  "occurredAt": "2026-12-06T10:00:00Z",
                  "correlationId": "%s",
                  "producer": "group-service",
                  "payload": { "groupId": "%s" }
                }
                """.formatted(UUID.randomUUID(), UUID.randomUUID(), groupA));

        Awaitility.await().atMost(5, TimeUnit.SECONDS).untilAsserted(() -> {
            assertThat(deletedGroupTombstoneRepository.existsById(groupA)).isTrue();
            assertThat(deletedMediaTombstoneRepository.existsById(committedMediaId)).isTrue();
            assertThat(deletedMediaTombstoneRepository.existsById(pendingMediaId)).isTrue();
            assertThat(deletedMediaTombstoneRepository.existsById(otherGroupMediaId)).isFalse();

            assertThat(storageObjectRepository.findById(committed.getUploadId()).orElseThrow().getStatus())
                    .isEqualTo(StorageObjectStatus.DELETED);
            assertThat(storageObjectRepository.findById(pending.getUploadId()).orElseThrow().getStatus())
                    .isEqualTo(StorageObjectStatus.ABORTED);
            assertThat(storageObjectRepository.findById(otherGroup.getUploadId()).orElseThrow().getStatus())
                    .isEqualTo(StorageObjectStatus.COMMITTED);

            List<StorageCleanupEntity> tasks = storageCleanupRepository.findAll();
            assertThat(tasks).anyMatch(t -> t.getKind() == CleanupKind.ABORT_MP
                    && t.getObjectKey().equals(pending.getObjectKey()));
            assertThat(tasks).anyMatch(t -> t.getKind() == CleanupKind.DELETE_PREFIX
                    && t.getBucket().equals("mediamesh-raw")
                    && t.getObjectKey().equals(PartGeometry.rawGroupPrefix(groupA)));
            assertThat(tasks).anyMatch(t -> t.getKind() == CleanupKind.DELETE_PREFIX
                    && t.getBucket().equals("mediamesh-processed")
                    && t.getObjectKey().equals(PartGeometry.processedGroupPrefix(groupA)));
            assertThat(tasks).noneMatch(t -> t.getKind() == CleanupKind.DELETE_OBJECT
                    && t.getObjectKey().equals(committed.getObjectKey()));
        });
    }

    private StorageObjectEntity saveStorageObject(UUID mediaId, UUID groupId, StorageObjectStatus status) {
        return saveStorageObject(mediaId, groupId, UUID.randomUUID(), status);
    }

    private StorageObjectEntity saveStorageObject(
            UUID mediaId, UUID groupId, UUID libraryId, StorageObjectStatus status) {
        UUID uploadId = UUID.randomUUID();
        return storageObjectRepository.save(StorageObjectEntity.builder()
                .uploadId(uploadId)
                .mediaId(mediaId)
                .groupId(groupId)
                .libraryId(libraryId)
                .userId(UUID.randomUUID())
                .fileName("video.mp4")
                .bucket("mediamesh-raw")
                .objectKey(PartGeometry.rawObjectKey(groupId, mediaId))
                .providerUploadId("mp-" + uploadId)
                .status(status)
                .declaredSize(8L * 1024 * 1024)
                .partSize(8L * 1024 * 1024)
                .totalParts(1)
                .contentType("video/mp4")
                .expiresAt(Instant.now().plusSeconds(3600))
                .build());
    }

    private static String transcodeJson(UUID mediaId, UUID groupId, int attempt, long totalOutputBytes) {
        return """
                {
                  "eventId": "%s",
                  "eventType": "TRANSCODING_COMPLETED",
                  "schemaVersion": 1,
                  "occurredAt": "2026-12-04T12:00:00Z",
                  "correlationId": "%s",
                  "producer": "transcoding-service",
                  "payload": {
                    "mediaId": "%s",
                    "groupId": "%s",
                    "attempt": %d,
                    "totalOutputBytes": %d
                  }
                }
                """.formatted(UUID.randomUUID(), UUID.randomUUID(), mediaId, groupId, attempt, totalOutputBytes);
    }

    private void sendJson(String routingKey, String body) {
        MessageProperties props = new MessageProperties();
        props.setContentType(MessageProperties.CONTENT_TYPE_JSON);
        props.setContentEncoding(StandardCharsets.UTF_8.name());
        rabbitTemplate.send(
                RabbitTopologyConfig.MEDIA_LIFECYCLE_EXCHANGE,
                routingKey,
                new Message(body.getBytes(StandardCharsets.UTF_8), props));
    }
}
