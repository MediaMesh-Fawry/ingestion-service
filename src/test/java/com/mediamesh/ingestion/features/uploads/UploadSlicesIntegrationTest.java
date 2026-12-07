package com.mediamesh.ingestion.features.uploads;

import com.mediamesh.ingestion.features.uploads.presign.PresignedPartDto;
import com.mediamesh.ingestion.storage.verification.Crc32cTestHelper;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.mediamesh.ingestion.TestcontainersConfiguration;
import com.mediamesh.ingestion.common.config.RabbitTopologyConfig;
import com.mediamesh.ingestion.common.exception.ApiException;
import com.mediamesh.ingestion.common.exception.ErrorCode;
import com.mediamesh.ingestion.features.uploads.abort.AbortUploadHandler;
import com.mediamesh.ingestion.features.uploads.complete.CompleteUploadHandler;
import com.mediamesh.ingestion.features.uploads.complete.CompleteUploadRequest;
import com.mediamesh.ingestion.features.uploads.complete.CompleteUploadResponse;
import com.mediamesh.ingestion.features.uploads.init.InitUploadHandler;
import com.mediamesh.ingestion.features.uploads.init.InitUploadRequest;
import com.mediamesh.ingestion.features.uploads.init.InitUploadResponse;
import com.mediamesh.ingestion.features.uploads.parts.GetUploadPartsHandler;
import com.mediamesh.ingestion.features.uploads.parts.PartsBatchResponse;
import com.mediamesh.ingestion.features.uploads.presign.PresignPartsHandler;
import com.mediamesh.ingestion.features.uploads.presign.PresignPartsRequest;
import com.mediamesh.ingestion.features.uploads.presign.PresignPartsRequest.PartPresignSpec;
import com.mediamesh.ingestion.features.uploads.presign.PresignPartsResponse;
import com.mediamesh.ingestion.storage.PartGeometry;
import com.mediamesh.ingestion.storage.persistence.CleanupKind;
import com.mediamesh.ingestion.storage.persistence.DeletedGroupTombstoneRepository;
import com.mediamesh.ingestion.storage.persistence.DeletedLibraryTombstoneRepository;
import com.mediamesh.ingestion.storage.persistence.StorageCleanupEntity;
import com.mediamesh.ingestion.storage.persistence.StorageCleanupRepository;
import com.mediamesh.ingestion.storage.persistence.StorageObjectEntity;
import com.mediamesh.ingestion.storage.persistence.StorageObjectRepository;
import com.mediamesh.ingestion.storage.persistence.StorageObjectStatus;
import com.mediamesh.ingestion.storage.provider.ObjectStorageProvider;
import com.mediamesh.ingestion.storage.readmodel.LocalGroupMembershipRepository;
import com.mediamesh.ingestion.storage.readmodel.LocalLibraryRepository;
import com.mediamesh.ingestion.storage.verification.Crc32cCombiner;
import com.mediamesh.ingestion.storage.verification.Crc32cCombiner.PartChecksum;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.Test;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.ActiveProfiles;

@SpringBootTest
@ActiveProfiles("test")
@Import(TestcontainersConfiguration.class)
class UploadSlicesIntegrationTest {

    private static final int MIB = 1024 * 1024;

    @Autowired
    private InitUploadHandler initHandler;

    @Autowired
    private PresignPartsHandler presignPartsHandler;

    @Autowired
    private GetUploadPartsHandler partsHandler;

    @Autowired
    private CompleteUploadHandler completeHandler;

    @Autowired
    private AbortUploadHandler abortHandler;

    @Autowired
    private RabbitTemplate rabbitTemplate;

    @Autowired
    private StorageObjectRepository storageObjectRepository;

    @Autowired
    private StorageCleanupRepository storageCleanupRepository;

    @Autowired
    private DeletedLibraryTombstoneRepository deletedLibraryTombstoneRepository;

    @Autowired
    private DeletedGroupTombstoneRepository deletedGroupTombstoneRepository;

    @Autowired
    private ObjectStorageProvider objectStorageProvider;

    @Autowired
    private LocalGroupMembershipRepository membershipRepository;

    @Autowired
    private LocalLibraryRepository libraryRepository;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    private final HttpClient httpClient = HttpClient.newHttpClient();

    @Test
    void fullHappyPathAcrossUploadAndDeleteSlices() throws Exception {
        UUID userId = UUID.randomUUID();
        UUID groupId = UUID.randomUUID();
        UUID libraryId = UUID.randomUUID();
        grantUploadAccess(userId, groupId, libraryId);

        byte[] part1 = mp4Bytes(8 * MIB, (byte) 0x1A);
        byte[] part2 = filledBytes(4 * MIB, (byte) 0x2B);
        String crc1 = Crc32cTestHelper.computeBase64(part1);
        String crc2 = Crc32cTestHelper.computeBase64(part2);
        String fullCrc32c = Crc32cCombiner.combineBase64(List.of(
                new PartChecksum(crc1, part1.length),
                new PartChecksum(crc2, part2.length)));

        InitUploadResponse allocated = initHandler.handle(userId, new InitUploadRequest(
                groupId, libraryId, "vacation.mp4", "Vacation", "video/mp4", 12L * MIB));

        assertThat(allocated.totalParts()).isEqualTo(2);
        assertThat(allocated.partSizeBytes()).isEqualTo(8L * MIB);
        assertThat(allocated.recommendedConcurrency()).isEqualTo(4);

        PresignPartsResponse presign1 = presignPartsHandler.handle(
                allocated.uploadId(), userId, new PresignPartsRequest(List.of(new PartPresignSpec(1, crc1))));
        putPresigned(presign1.parts().get(0), part1);

        PartsBatchResponse batch = partsHandler.handle(
                allocated.uploadId(), userId, null, PartGeometry.MAX_LIST_PARTS_PAGE);
        assertThat(batch.uploadedParts()).hasSize(1);
        assertThat(batch.uploadedParts().get(0).partNumber()).isEqualTo(1);
        assertThat(batch.uploadedParts().get(0).size()).isEqualTo(8L * MIB);

        PresignPartsResponse presign2 = presignPartsHandler.handle(
                allocated.uploadId(), userId, new PresignPartsRequest(List.of(new PartPresignSpec(2, crc2))));
        putPresigned(presign2.parts().get(0), part2);

        CompleteUploadResponse committed = completeHandler.handle(
                allocated.uploadId(),
                userId,
                new CompleteUploadRequest(fullCrc32c));
        assertThat(committed.verifiedSizeBytes()).isEqualTo(12L * MIB);
        assertThat(committed.etag()).isNotBlank();
        assertThat(committed.checksum()).isNull();

        StorageObjectEntity persisted = storageObjectRepository.findById(allocated.uploadId()).orElseThrow();
        assertThat(persisted.getStatus()).isEqualTo(StorageObjectStatus.COMMITTED);
        assertThat(persisted.getActualSize()).isEqualTo(12L * MIB);
        assertThat(objectStorageProvider.headObject(persisted.getBucket(), persisted.getObjectKey())).isPresent();

        MessageProperties props = new MessageProperties();
        props.setContentType(MessageProperties.CONTENT_TYPE_JSON);
        props.setContentEncoding(StandardCharsets.UTF_8.name());
        String deleteEventJson = """
                {
                  "eventId": "%s",
                  "eventType": "MEDIA_DELETED",
                  "schemaVersion": 1,
                  "occurredAt": "2026-12-04T12:00:00Z",
                  "correlationId": "%s",
                  "producer": "library-service",
                  "payload": { "mediaId": "%s", "groupId": "%s" }
                }
                """.formatted(UUID.randomUUID(), UUID.randomUUID(), allocated.mediaId(), groupId);
        rabbitTemplate.send(
                RabbitTopologyConfig.MEDIA_LIFECYCLE_EXCHANGE,
                RabbitTopologyConfig.MEDIA_DELETED_ROUTING_KEY,
                new Message(deleteEventJson.getBytes(StandardCharsets.UTF_8), props));

        Awaitility.await().atMost(5, TimeUnit.SECONDS).untilAsserted(() -> {
            StorageObjectEntity deleted = storageObjectRepository.findById(allocated.uploadId()).orElseThrow();
            assertThat(deleted.getStatus()).isEqualTo(StorageObjectStatus.DELETED);
            assertThat(deleted.getDeletedAt()).isNotNull();

            List<StorageCleanupEntity> cleanups = storageCleanupRepository.findAll().stream()
                    .filter(c -> c.getObjectKey().equals(persisted.getObjectKey())
                            || c.getObjectKey().equals(PartGeometry.processedPrefix(groupId, allocated.mediaId())))
                    .toList();
            assertThat(cleanups).extracting(StorageCleanupEntity::getKind)
                    .containsExactlyInAnyOrder(CleanupKind.DELETE_OBJECT, CleanupKind.DELETE_PREFIX);
        });
    }

    @Test
    void completeWithMissingPartIsNonDestructiveAndAllowsResume() throws Exception {
        UUID userId = UUID.randomUUID();
        UUID groupId = UUID.randomUUID();
        UUID libraryId = UUID.randomUUID();
        grantUploadAccess(userId, groupId, libraryId);
        InitUploadResponse allocated = initHandler.handle(userId, new InitUploadRequest(
                groupId, libraryId, "resumable.mp4", null, "video/mp4", 12L * MIB));

        byte[] part1 = mp4Bytes(8 * MIB, (byte) 0x55);
        byte[] part2 = filledBytes(4 * MIB, (byte) 0x66);
        String crc1 = Crc32cTestHelper.computeBase64(part1);
        String crc2 = Crc32cTestHelper.computeBase64(part2);
        String fullCrc = Crc32cCombiner.combineBase64(List.of(
                new PartChecksum(crc1, part1.length),
                new PartChecksum(crc2, part2.length)));

        PresignPartsResponse presign1 = presignPartsHandler.handle(
                allocated.uploadId(), userId, new PresignPartsRequest(List.of(new PartPresignSpec(1, crc1))));
        putPresigned(presign1.parts().get(0).url(), part1, crc1);

        CompleteUploadRequest completeReq = new CompleteUploadRequest(fullCrc);

        assertThatThrownBy(() -> completeHandler.handle(allocated.uploadId(), userId, completeReq))
                .isInstanceOf(ApiException.class)
                .satisfies(e -> {
                    ApiException ex = (ApiException) e;
                    assertThat(ex.getErrorCode()).isEqualTo(ErrorCode.PARTS_MISSING);
                    assertThat(ex.getProperties()).containsEntry("missingParts", List.of(2));
                });

        StorageObjectEntity stillPending = storageObjectRepository.findById(allocated.uploadId()).orElseThrow();
        assertThat(stillPending.getStatus()).isEqualTo(StorageObjectStatus.PENDING);
        assertThat(stillPending.getChecksumMismatchCount()).isZero();

        PresignPartsResponse presign2 = presignPartsHandler.handle(
                allocated.uploadId(), userId, new PresignPartsRequest(List.of(new PartPresignSpec(2, crc2))));
        putPresigned(presign2.parts().get(0).url(), part2, crc2);

        CompleteUploadResponse committed = completeHandler.handle(allocated.uploadId(), userId, completeReq);
        assertThat(committed.verifiedSizeBytes()).isEqualTo(12L * MIB);
    }

    @Test
    void completeWithSpoofedMediaHeaderFailsAndEnqueuesDeleteObject() throws Exception {
        UUID userId = UUID.randomUUID();
        UUID groupId = UUID.randomUUID();
        UUID libraryId = UUID.randomUUID();
        grantUploadAccess(userId, groupId, libraryId);
        InitUploadResponse allocated = initHandler.handle(userId, new InitUploadRequest(
                groupId, libraryId, "spoofed.mp4", null, "video/mp4", 8L * MIB));

        byte[] htmlPayload = filledBytes(8 * MIB, (byte) ' ');
        byte[] htmlHeader = "<html><body>not a video</body></html>".getBytes(StandardCharsets.UTF_8);
        System.arraycopy(htmlHeader, 0, htmlPayload, 0, htmlHeader.length);
        String crc = Crc32cTestHelper.computeBase64(htmlPayload);

        PresignPartsResponse presign = presignPartsHandler.handle(
                allocated.uploadId(), userId, new PresignPartsRequest(List.of(new PartPresignSpec(1, crc))));
        putPresigned(presign.parts().get(0).url(), htmlPayload, crc);

        assertThatThrownBy(() -> completeHandler.handle(
                allocated.uploadId(),
                userId,
                new CompleteUploadRequest(crc)))
                .isInstanceOf(ApiException.class)
                .extracting(e -> ((ApiException) e).getErrorCode())
                .isEqualTo(ErrorCode.INVALID_MEDIA_CONTAINER);

        StorageObjectEntity failed = storageObjectRepository.findById(allocated.uploadId()).orElseThrow();
        assertThat(failed.getStatus()).isEqualTo(StorageObjectStatus.FAILED);
        assertThat(storageCleanupRepository.findAll().stream()
                .anyMatch(c -> c.getObjectKey().equals(failed.getObjectKey())
                        && c.getKind() == CleanupKind.DELETE_OBJECT))
                .isTrue();
    }

    @Test
    void completeExpiredUploadReturnsGone() {
        UUID userId = UUID.randomUUID();
        UUID groupId = UUID.randomUUID();
        UUID libraryId = UUID.randomUUID();
        grantUploadAccess(userId, groupId, libraryId);
        InitUploadResponse allocated = initHandler.handle(userId, new InitUploadRequest(
                groupId, libraryId, "expired.mp4", null, "video/mp4", 8L * MIB));

        jdbcTemplate.update(
                "UPDATE storage_objects SET expires_at = ? WHERE upload_id = ?",
                Timestamp.from(Instant.now().minus(5, ChronoUnit.MINUTES)),
                allocated.uploadId());

        String dummyCrc = Crc32cTestHelper.computeBase64(new byte[] { 1 });
        assertThatThrownBy(() -> completeHandler.handle(
                allocated.uploadId(),
                userId,
                new CompleteUploadRequest(dummyCrc)))
                .isInstanceOf(ApiException.class)
                .extracting(e -> ((ApiException) e).getErrorCode())
                .isEqualTo(ErrorCode.GONE);
    }

    @Test
    void doubleAbortIsIdempotentWithSingleCleanupRow() {
        UUID userId = UUID.randomUUID();
        UUID groupId = UUID.randomUUID();
        UUID libraryId = UUID.randomUUID();
        grantUploadAccess(userId, groupId, libraryId);
        InitUploadResponse allocated = initHandler.handle(userId, new InitUploadRequest(
                groupId, libraryId, "abort.mp4", null, "video/mp4", 8L * MIB));

        StorageObjectEntity entity = storageObjectRepository.findById(allocated.uploadId()).orElseThrow();
        abortHandler.handle(allocated.uploadId(), userId);
        abortHandler.handle(allocated.uploadId(), userId);

        long cleanupCount = storageCleanupRepository.findAll().stream()
                .filter(c -> c.getObjectKey().equals(entity.getObjectKey())
                        && c.getKind() == CleanupKind.ABORT_MP)
                .count();
        assertThat(cleanupCount).isEqualTo(1);
    }

    @Test
    void concurrentCompleteAllowsOnlyOneWinner() throws Exception {
        UUID userId = UUID.randomUUID();
        UUID groupId = UUID.randomUUID();
        UUID libraryId = UUID.randomUUID();
        grantUploadAccess(userId, groupId, libraryId);
        InitUploadResponse allocated = initHandler.handle(userId, new InitUploadRequest(
                groupId, libraryId, "race.mp4", null, "video/mp4", 8L * MIB));

        byte[] bytes = mp4Bytes(8 * MIB, (byte) 0x77);
        String crc = Crc32cTestHelper.computeBase64(bytes);
        PresignPartsResponse presign = presignPartsHandler.handle(
                allocated.uploadId(), userId, new PresignPartsRequest(List.of(new PartPresignSpec(1, crc))));
        putPresigned(presign.parts().get(0).url(), bytes, crc);

        CompleteUploadRequest completeReq = new CompleteUploadRequest(
                crc);

        CountDownLatch ready = new CountDownLatch(2);
        CountDownLatch start = new CountDownLatch(1);
        ExecutorService pool = Executors.newFixedThreadPool(2);
        List<Future<Object>> futures = new ArrayList<>();

        for (int i = 0; i < 2; i++) {
            futures.add(pool.submit(() -> {
                ready.countDown();
                start.await();
                try {
                    return completeHandler.handle(allocated.uploadId(), userId, completeReq);
                } catch (ApiException ex) {
                    return ex.getErrorCode();
                }
            }));
        }

        ready.await();
        start.countDown();

        Object r1 = futures.get(0).get();
        Object r2 = futures.get(1).get();
        pool.shutdown();

        List<Object> results = List.of(r1, r2);
        assertThat(results.stream().filter(CompleteUploadResponse.class::isInstance).count()).isEqualTo(1);
        assertThat(results.stream().filter(ErrorCode.class::isInstance).findFirst())
                .hasValueSatisfying(code -> assertThat(code)
                        .isIn(ErrorCode.COMMIT_IN_PROGRESS, ErrorCode.CONFLICT));
    }

    @Test
    void initRejectsTombstonedLibraryAndGroupAndCompleteRejectsTombstonedLibrary() {
        UUID userId = UUID.randomUUID();
        UUID deletedGroupId = UUID.randomUUID();
        UUID deletedLibraryId = UUID.randomUUID();
        UUID activeGroupId = UUID.randomUUID();
        UUID doomedLibraryId = UUID.randomUUID();

        grantUploadAccess(userId, activeGroupId, doomedLibraryId);
        deletedGroupTombstoneRepository.insertIgnore(deletedGroupId);
        deletedLibraryTombstoneRepository.insertIgnore(deletedLibraryId, activeGroupId);

        assertThatThrownBy(() -> initHandler.handle(userId, new InitUploadRequest(
                deletedGroupId, UUID.randomUUID(), "a.mp4", null, "video/mp4", 8L * MIB)))
                .isInstanceOf(ApiException.class)
                .extracting(e -> ((ApiException) e).getErrorCode())
                .isEqualTo(ErrorCode.FORBIDDEN);

        assertThatThrownBy(() -> initHandler.handle(userId, new InitUploadRequest(
                activeGroupId, deletedLibraryId, "b.mp4", null, "video/mp4", 8L * MIB)))
                .isInstanceOf(ApiException.class)
                .extracting(e -> ((ApiException) e).getErrorCode())
                .isEqualTo(ErrorCode.FORBIDDEN);

        // Start upload in an active library, then tombstone the library before complete
        InitUploadResponse allocated = initHandler.handle(userId, new InitUploadRequest(
                activeGroupId, doomedLibraryId, "c.mp4", null, "video/mp4", 8L * MIB));
        deletedLibraryTombstoneRepository.insertIgnore(doomedLibraryId, activeGroupId);

        String crc = Crc32cTestHelper.computeBase64(new byte[] { 1, 2, 3 });
        assertThatThrownBy(() -> completeHandler.handle(
                allocated.uploadId(), userId, new CompleteUploadRequest(crc)))
                .isInstanceOf(ApiException.class)
                .extracting(e -> ((ApiException) e).getErrorCode())
                .isEqualTo(ErrorCode.GONE);

        assertThat(storageObjectRepository.findById(allocated.uploadId()).orElseThrow().getStatus())
                .isEqualTo(StorageObjectStatus.ABORTED);
    }

    private void grantUploadAccess(UUID userId, UUID groupId, UUID libraryId) {
        Instant now = Instant.now();
        membershipRepository.upsertActive(groupId, userId, now, now);
        libraryRepository.upsertActive(libraryId, groupId, now, now);
    }

    private void putPresigned(PresignedPartDto part, byte[] bytes) throws Exception {
        HttpRequest.Builder builder = HttpRequest.newBuilder()
                .uri(URI.create(part.url()))
                .PUT(HttpRequest.BodyPublishers.ofByteArray(bytes));
        part.headers().forEach(builder::header);
        HttpResponse<Void> response = httpClient.send(builder.build(), HttpResponse.BodyHandlers.discarding());
        assertThat(response.statusCode()).isBetween(200, 299);
    }

    private void putPresigned(String url, byte[] bytes, String crc32c) throws Exception {
        HttpRequest request = HttpRequest.newBuilder()
                .uri(URI.create(url))
                .header("x-amz-checksum-crc32c", crc32c)
                .PUT(HttpRequest.BodyPublishers.ofByteArray(bytes))
                .build();
        HttpResponse<Void> response = httpClient.send(request, HttpResponse.BodyHandlers.discarding());
        assertThat(response.statusCode()).isBetween(200, 299);
    }

    private static byte[] mp4Bytes(int length, byte fill) {
        byte[] data = filledBytes(length, fill);
        byte[] header = new byte[] { 0, 0, 0, 0x18, 'f', 't', 'y', 'p', 'i', 's', 'o', 'm' };
        System.arraycopy(header, 0, data, 0, header.length);
        return data;
    }

    private static byte[] filledBytes(int length, byte value) {
        byte[] data = new byte[length];
        Arrays.fill(data, value);
        return data;
    }
}
