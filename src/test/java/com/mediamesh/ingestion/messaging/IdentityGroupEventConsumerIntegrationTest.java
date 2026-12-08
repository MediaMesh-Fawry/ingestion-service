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
import com.mediamesh.ingestion.storage.persistence.DeletedGroupTombstoneRepository;
import com.mediamesh.ingestion.storage.persistence.DeletedMediaTombstoneRepository;
import com.mediamesh.ingestion.storage.persistence.StorageCleanupEntity;
import com.mediamesh.ingestion.storage.persistence.StorageCleanupRepository;
import com.mediamesh.ingestion.storage.persistence.StorageObjectEntity;
import com.mediamesh.ingestion.storage.persistence.StorageObjectRepository;
import com.mediamesh.ingestion.storage.persistence.StorageObjectStatus;
import com.mediamesh.ingestion.storage.quota.GroupStorageQuotaEntity;
import com.mediamesh.ingestion.storage.quota.GroupStorageQuotaRepository;
import com.mediamesh.ingestion.storage.quota.QuotaLedgerReason;
import com.mediamesh.ingestion.storage.quota.QuotaLedgerRepository;
import com.mediamesh.ingestion.storage.readmodel.LocalGroupMembershipEntity;
import com.mediamesh.ingestion.storage.readmodel.LocalGroupMembershipId;
import com.mediamesh.ingestion.storage.readmodel.LocalGroupMembershipRepository;
import com.mediamesh.ingestion.storage.readmodel.LocalLibraryEntity;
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
class IdentityGroupEventConsumerIntegrationTest {

    @Autowired
    private RabbitTemplate rabbitTemplate;

    @Autowired
    private AmqpAdmin amqpAdmin;

    @Autowired
    private LocalGroupMembershipRepository membershipRepository;

    @Autowired
    private LocalLibraryRepository libraryRepository;

    @Autowired
    private StorageObjectRepository storageObjectRepository;

    @Autowired
    private StorageCleanupRepository storageCleanupRepository;

    @Autowired
    private DeletedMediaTombstoneRepository deletedMediaTombstoneRepository;

    @Autowired
    private DeletedGroupTombstoneRepository deletedGroupTombstoneRepository;

    @Autowired
    private GroupStorageQuotaRepository groupStorageQuotaRepository;

    @Autowired
    private QuotaLedgerRepository quotaLedgerRepository;

    @MockitoSpyBean
    private ProcessedEventRepository processedEventRepository;

    @BeforeEach
    void setUp() {
        storageCleanupRepository.deleteAll();
        quotaLedgerRepository.deleteAll();
        groupStorageQuotaRepository.deleteAll();
        storageObjectRepository.deleteAll();
        deletedMediaTombstoneRepository.deleteAll();
        deletedGroupTombstoneRepository.deleteAll();
        membershipRepository.deleteAll();
        libraryRepository.deleteAll();
        processedEventRepository.deleteAll();
        amqpAdmin.purgeQueue(RabbitTopologyConfig.IDENTITY_GROUP_QUEUE, false);
        amqpAdmin.purgeQueue(RabbitTopologyConfig.IDENTITY_GROUP_DLQ, false);
    }

    @AfterEach
    void tearDown() {
        reset(processedEventRepository);
    }

    @Test
    void groupCreatedProvisionsDefaultQuotaIdempotently() {
        UUID groupId = UUID.randomUUID();
        String json = """
                {
                  "eventId": "%s",
                  "eventType": "GROUP_CREATED",
                  "schemaVersion": 1,
                  "occurredAt": "2026-12-06T09:00:00Z",
                  "correlationId": "%s",
                  "producer": "identity-service",
                  "payload": { "groupId": "%s" }
                }
                """.formatted(UUID.randomUUID(), UUID.randomUUID(), groupId);

        sendJson("identity.group.created", json);

        Awaitility.await().atMost(5, TimeUnit.SECONDS).untilAsserted(() -> {
            GroupStorageQuotaEntity quota = groupStorageQuotaRepository.findById(groupId).orElseThrow();
            assertThat(quota.getQuotaBytes()).isEqualTo(10_737_418_240L);
            assertThat(quota.getReservedBytes()).isZero();
            assertThat(quota.getRawUsedBytes()).isZero();
            assertThat(quota.getProcessedUsedBytes()).isZero();
        });
    }

    @Test
    void memberAddedAndRemovedRespectsOutOfOrderProtectionAndDeduplication() {
        UUID groupId = UUID.randomUUID();
        UUID userId = UUID.randomUUID();
        UUID duplicateEventId = UUID.randomUUID();

        String addedJson = memberEventJson(duplicateEventId, "MEMBER_ADDED", "2026-12-06T10:00:00Z", groupId, userId);
        sendJson("identity.group.member_added", addedJson);
        sendJson("identity.group.member_added", addedJson);

        Awaitility.await().atMost(5, TimeUnit.SECONDS).untilAsserted(() -> {
            assertThat(processedEventRepository.findById(duplicateEventId)).isPresent();
            verify(processedEventRepository, times(2)).insertIgnore(eq(duplicateEventId), eq("MEMBER_ADDED"));
            assertThat(membershipRepository.existsByGroupIdAndUserIdAndRemovedFalse(groupId, userId)).isTrue();
        });

        // Remove at T2 = 11:00
        sendJson(
                "identity.group.member_removed",
                memberEventJson(UUID.randomUUID(), "MEMBER_REMOVED", "2026-12-06T11:00:00Z", groupId, userId));

        Awaitility.await().atMost(5, TimeUnit.SECONDS).untilAsserted(() -> {
            LocalGroupMembershipEntity removed = membershipRepository
                    .findById(new LocalGroupMembershipId(groupId, userId))
                    .orElseThrow();
            assertThat(removed.isRemoved()).isTrue();
            assertThat(removed.getRemovedAt()).isEqualTo(Instant.parse("2026-12-06T11:00:00Z"));
        });

        // Stale MEMBER_ADDED from T1 = 10:30 arriving late -> ignored
        UUID staleAddId = UUID.randomUUID();
        sendJson(
                "identity.group.member_added",
                memberEventJson(staleAddId, "MEMBER_ADDED", "2026-12-06T10:30:00Z", groupId, userId));

        Awaitility.await().atMost(5, TimeUnit.SECONDS)
                .untilAsserted(() -> assertThat(processedEventRepository.findById(staleAddId)).isPresent());

        assertThat(membershipRepository.existsByGroupIdAndUserIdAndRemovedFalse(groupId, userId)).isFalse();
        assertThat(rabbitTemplate.receive(RabbitTopologyConfig.IDENTITY_GROUP_DLQ, 500)).isNull();
    }

    @Test
    void malformedJsonRoutesToIdentityGroupDlq() {
        sendJson("identity.group.member_added", "{not-valid-json");

        Message dlqMessage = rabbitTemplate.receive(RabbitTopologyConfig.IDENTITY_GROUP_DLQ, 10000);
        assertThat(dlqMessage).isNotNull();
        assertThat(new String(dlqMessage.getBody(), StandardCharsets.UTF_8)).isEqualTo("{not-valid-json");
    }

    @Test
    void groupDeletedSoftDeletesReadModelsCascadesMediaAndEnqueuesPrefixDeletes() {
        UUID groupA = UUID.randomUUID();
        UUID groupB = UUID.randomUUID();
        UUID userId = UUID.randomUUID();
        UUID libraryA = UUID.randomUUID();
        UUID libraryB = UUID.randomUUID();

        Instant now = Instant.now();
        membershipRepository.upsertActive(groupA, userId, now, now);
        membershipRepository.upsertActive(groupB, userId, now, now);
        libraryRepository.upsertActive(libraryA, groupA, now, now);
        libraryRepository.upsertActive(libraryB, groupB, now, now);

        UUID committedMediaId = UUID.randomUUID();
        UUID pendingMediaId = UUID.randomUUID();
        UUID otherGroupMediaId = UUID.randomUUID();

        StorageObjectEntity committed = saveStorageObject(committedMediaId, groupA, libraryA,
                StorageObjectStatus.COMMITTED);
        StorageObjectEntity pending = saveStorageObject(pendingMediaId, groupA, libraryA, StorageObjectStatus.PENDING);
        StorageObjectEntity otherGroup = saveStorageObject(otherGroupMediaId, groupB, libraryB,
                StorageObjectStatus.COMMITTED);

        groupStorageQuotaRepository.save(GroupStorageQuotaEntity.builder()
                .groupId(groupA)
                .quotaBytes(100_000_000L)
                .reservedBytes(8L * 1024 * 1024)
                .rawUsedBytes(8L * 1024 * 1024)
                .processedUsedBytes(5_000L)
                .updatedAt(now)
                .build());

        sendJson("identity.group.deleted", """
                {
                  "eventId": "%s",
                  "eventType": "GROUP_DELETED",
                  "schemaVersion": 1,
                  "occurredAt": "2026-12-06T12:00:00Z",
                  "correlationId": "%s",
                  "producer": "identity-service",
                  "payload": { "groupId": "%s" }
                }
                """.formatted(UUID.randomUUID(), UUID.randomUUID(), groupA));

        Awaitility.await().atMost(5, TimeUnit.SECONDS).untilAsserted(() -> {
            assertThat(deletedGroupTombstoneRepository.existsById(groupA)).isTrue();
            assertThat(membershipRepository.existsByGroupIdAndUserIdAndRemovedFalse(groupA, userId)).isFalse();
            assertThat(membershipRepository.existsByGroupIdAndUserIdAndRemovedFalse(groupB, userId)).isTrue();

            LocalLibraryEntity libA = libraryRepository.findById(libraryA).orElseThrow();
            assertThat(libA.isDeleted()).isTrue();
            assertThat(libraryRepository.findById(libraryB).orElseThrow().isDeleted()).isFalse();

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

            GroupStorageQuotaEntity zeroedQuota = groupStorageQuotaRepository.findById(groupA).orElseThrow();
            assertThat(zeroedQuota.getReservedBytes()).isZero();
            assertThat(zeroedQuota.getRawUsedBytes()).isZero();
            assertThat(zeroedQuota.getProcessedUsedBytes()).isZero();
            assertThat(quotaLedgerRepository.findAll().stream()
                    .filter(l -> l.getGroupId().equals(groupA)))
                    .anyMatch(l -> l.getReason() == QuotaLedgerReason.GROUP_DELETE);
        });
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

    private static String memberEventJson(
            UUID eventId, String eventType, String occurredAt, UUID groupId, UUID userId) {
        return """
                {
                  "eventId": "%s",
                  "eventType": "%s",
                  "schemaVersion": 1,
                  "occurredAt": "%s",
                  "correlationId": "%s",
                  "producer": "identity-service",
                  "payload": { "groupId": "%s", "userId": "%s" }
                }
                """.formatted(eventId, eventType, occurredAt, UUID.randomUUID(), groupId, userId);
    }

    private void sendJson(String routingKey, String body) {
        MessageProperties props = new MessageProperties();
        props.setContentType(MessageProperties.CONTENT_TYPE_JSON);
        props.setContentEncoding(StandardCharsets.UTF_8.name());
        rabbitTemplate.send(
                RabbitTopologyConfig.IDENTITY_GROUP_EXCHANGE,
                routingKey,
                new Message(body.getBytes(StandardCharsets.UTF_8), props));
    }
}
