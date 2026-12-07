package com.mediamesh.ingestion.messaging;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.reset;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

import com.mediamesh.ingestion.TestcontainersConfiguration;
import com.mediamesh.ingestion.common.config.RabbitTopologyConfig;
import com.mediamesh.ingestion.messaging.persistence.ProcessedEventRepository;
import com.mediamesh.ingestion.storage.PartGeometry;
import com.mediamesh.ingestion.storage.persistence.CleanupKind;
import com.mediamesh.ingestion.storage.persistence.DeletedLibraryTombstoneRepository;
import com.mediamesh.ingestion.storage.persistence.DeletedMediaTombstoneRepository;
import com.mediamesh.ingestion.storage.persistence.StorageCleanupEntity;
import com.mediamesh.ingestion.storage.persistence.StorageCleanupRepository;
import com.mediamesh.ingestion.storage.persistence.StorageObjectEntity;
import com.mediamesh.ingestion.storage.persistence.StorageObjectRepository;
import com.mediamesh.ingestion.storage.quota.GroupStorageQuotaRepository;
import com.mediamesh.ingestion.storage.quota.QuotaLedgerRepository;
import com.mediamesh.ingestion.storage.persistence.StorageObjectStatus;
import com.mediamesh.ingestion.storage.readmodel.LocalLibraryRepository;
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
class LibraryEventConsumerIntegrationTest {

    @Autowired
    private RabbitTemplate rabbitTemplate;

    @Autowired
    private AmqpAdmin amqpAdmin;

    @Autowired
    private LocalLibraryRepository libraryRepository;

    @Autowired
    private StorageObjectRepository storageObjectRepository;

    @Autowired
    private StorageCleanupRepository storageCleanupRepository;

    @Autowired
    private DeletedMediaTombstoneRepository deletedMediaTombstoneRepository;

    @Autowired
    private DeletedLibraryTombstoneRepository deletedLibraryTombstoneRepository;

    @Autowired
    private QuotaLedgerRepository quotaLedgerRepository;

    @Autowired
    private GroupStorageQuotaRepository groupStorageQuotaRepository;

    @MockitoSpyBean
    private ProcessedEventRepository processedEventRepository;

    @BeforeEach
    void setUp() {
        storageCleanupRepository.deleteAll();
        quotaLedgerRepository.deleteAll();
        groupStorageQuotaRepository.deleteAll();
        storageObjectRepository.deleteAll();
        deletedMediaTombstoneRepository.deleteAll();
        deletedLibraryTombstoneRepository.deleteAll();
        libraryRepository.deleteAll();
        processedEventRepository.deleteAll();
        amqpAdmin.purgeQueue(RabbitTopologyConfig.LIBRARY_EVENTS_QUEUE, false);
        amqpAdmin.purgeQueue(RabbitTopologyConfig.LIBRARY_EVENTS_DLQ, false);
    }

    @AfterEach
    void tearDown() {
        reset(processedEventRepository);
    }

    @Test
    void libraryCreatedUpdatedAndDeletedRespectOutOfOrderAndDeduplication() {
        UUID groupId = UUID.randomUUID();
        UUID libraryId = UUID.randomUUID();
        UUID createdEventId = UUID.randomUUID();

        String createdJson = libraryEventJson(
                createdEventId, "LIBRARY_CREATED", "2026-12-06T10:00:00Z", libraryId, groupId);
        sendJson("library.created", createdJson);
        sendJson("library.created", createdJson);

        Awaitility.await().atMost(5, TimeUnit.SECONDS).untilAsserted(() -> {
            assertThat(processedEventRepository.findById(createdEventId)).isPresent();
            verify(processedEventRepository, times(2)).insertIgnore(eq(createdEventId), eq("LIBRARY_CREATED"));
            assertThat(libraryRepository.existsByLibraryIdAndGroupIdAndDeletedFalse(libraryId, groupId)).isTrue();
        });

        UUID newGroupId = UUID.randomUUID();
        sendJson(
                "library.updated",
                libraryEventJson(UUID.randomUUID(), "LIBRARY_UPDATED", "2026-12-06T11:00:00Z", libraryId, newGroupId));

        Awaitility.await().atMost(5, TimeUnit.SECONDS).untilAsserted(
                () -> assertThat(libraryRepository.existsByLibraryIdAndGroupIdAndDeletedFalse(libraryId, newGroupId))
                        .isTrue());

        // Stale LIBRARY_UPDATED with older timestamp -> ignored
        UUID staleUpdateId = UUID.randomUUID();
        sendJson(
                "library.updated",
                libraryEventJson(staleUpdateId, "LIBRARY_UPDATED", "2026-12-06T10:30:00Z", libraryId, groupId));

        Awaitility.await().atMost(5, TimeUnit.SECONDS)
                .untilAsserted(() -> assertThat(processedEventRepository.findById(staleUpdateId)).isPresent());

        assertThat(libraryRepository.existsByLibraryIdAndGroupIdAndDeletedFalse(libraryId, newGroupId)).isTrue();
        assertThat(rabbitTemplate.receive(RabbitTopologyConfig.LIBRARY_EVENTS_DLQ, 500)).isNull();
    }

    @Test
    void libraryDeletedMarksReadModelAndCascadesWithoutAffectingOtherLibraries() {
        UUID groupId = UUID.randomUUID();
        UUID libraryA = UUID.randomUUID();
        UUID libraryB = UUID.randomUUID();

        Instant now = Instant.parse("2026-12-06T10:00:00Z");
        libraryRepository.upsertActive(libraryA, groupId, now, now);
        libraryRepository.upsertActive(libraryB, groupId, now, now);

        UUID committedMediaId = UUID.randomUUID();
        UUID pendingMediaId = UUID.randomUUID();
        UUID otherLibMediaId = UUID.randomUUID();

        StorageObjectEntity committed = saveStorageObject(committedMediaId, groupId, libraryA,
                StorageObjectStatus.COMMITTED);
        StorageObjectEntity pending = saveStorageObject(pendingMediaId, groupId, libraryA, StorageObjectStatus.PENDING);
        StorageObjectEntity otherLib = saveStorageObject(otherLibMediaId, groupId, libraryB,
                StorageObjectStatus.COMMITTED);

        sendJson(
                "library.deleted",
                libraryEventJson(UUID.randomUUID(), "LIBRARY_DELETED", "2026-12-06T12:00:00Z", libraryA, groupId));

        Awaitility.await().atMost(5, TimeUnit.SECONDS).untilAsserted(() -> {
            assertThat(libraryRepository.existsByLibraryIdAndGroupIdAndDeletedFalse(libraryA, groupId)).isFalse();
            assertThat(libraryRepository.existsByLibraryIdAndGroupIdAndDeletedFalse(libraryB, groupId)).isTrue();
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
    void malformedJsonRoutesToLibraryDlq() {
        sendJson("library.created", "{not-valid-json");

        Message dlqMessage = rabbitTemplate.receive(RabbitTopologyConfig.LIBRARY_EVENTS_DLQ, 10000);
        assertThat(dlqMessage).isNotNull();
        assertThat(new String(dlqMessage.getBody(), StandardCharsets.UTF_8)).isEqualTo("{not-valid-json");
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

    private static String libraryEventJson(
            UUID eventId, String eventType, String occurredAt, UUID libraryId, UUID groupId) {
        return """
                {
                  "eventId": "%s",
                  "eventType": "%s",
                  "schemaVersion": 1,
                  "occurredAt": "%s",
                  "correlationId": "%s",
                  "producer": "library-service",
                  "payload": { "libraryId": "%s", "groupId": "%s" }
                }
                """.formatted(eventId, eventType, occurredAt, UUID.randomUUID(), libraryId, groupId);
    }

    private void sendJson(String routingKey, String body) {
        MessageProperties props = new MessageProperties();
        props.setContentType(MessageProperties.CONTENT_TYPE_JSON);
        props.setContentEncoding(StandardCharsets.UTF_8.name());
        rabbitTemplate.send(
                RabbitTopologyConfig.LIBRARY_EVENTS_EXCHANGE,
                routingKey,
                new Message(body.getBytes(StandardCharsets.UTF_8), props));
    }
}
