package com.mediamesh.ingestion.storage.quota;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.mediamesh.ingestion.TestcontainersConfiguration;
import com.mediamesh.ingestion.common.exception.ApiException;
import com.mediamesh.ingestion.common.exception.ErrorCode;
import com.mediamesh.ingestion.features.cleanup.CleanupWorker;
import com.mediamesh.ingestion.features.uploads.abort.AbortUploadHandler;
import com.mediamesh.ingestion.features.uploads.complete.CompleteUploadHandler;
import com.mediamesh.ingestion.features.uploads.complete.CompleteUploadRequest;
import com.mediamesh.ingestion.features.uploads.init.InitUploadHandler;
import com.mediamesh.ingestion.features.uploads.init.InitUploadRequest;
import com.mediamesh.ingestion.features.uploads.init.InitUploadResponse;
import com.mediamesh.ingestion.features.uploads.presign.PresignPartsHandler;
import com.mediamesh.ingestion.features.uploads.presign.PresignPartsRequest;
import com.mediamesh.ingestion.features.uploads.presign.PresignPartsRequest.PartPresignSpec;
import com.mediamesh.ingestion.features.uploads.presign.PresignPartsResponse;
import com.mediamesh.ingestion.messaging.handlers.MediaDeletedEventHandler;
import com.mediamesh.ingestion.messaging.handlers.TranscodingCompletedEventHandler;
import com.mediamesh.ingestion.storage.readmodel.LocalGroupMembershipRepository;
import com.mediamesh.ingestion.storage.readmodel.LocalLibraryRepository;
import com.mediamesh.ingestion.storage.verification.Crc32cTestHelper;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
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
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.ActiveProfiles;
import tools.jackson.databind.ObjectMapper;

@SpringBootTest(properties = "storage.cleanup.enabled=false")
@ActiveProfiles("test")
@Import(TestcontainersConfiguration.class)
class QuotaServiceIntegrationTest {

    private static final int MIB = 1024 * 1024;

    @Autowired
    private InitUploadHandler initHandler;

    @Autowired
    private PresignPartsHandler presignPartsHandler;

    @Autowired
    private CompleteUploadHandler completeHandler;

    @Autowired
    private AbortUploadHandler abortHandler;

    @Autowired
    private CleanupWorker cleanupWorker;

    @Autowired
    private TranscodingCompletedEventHandler transcodingHandler;

    @Autowired
    private MediaDeletedEventHandler mediaDeletedHandler;

    @Autowired
    private GroupStorageQuotaRepository quotaRepository;

    @Autowired
    private QuotaLedgerRepository ledgerRepository;

    @Autowired
    private LocalGroupMembershipRepository membershipRepository;

    @Autowired
    private LocalLibraryRepository libraryRepository;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Autowired
    private ObjectMapper objectMapper;

    private final HttpClient httpClient = HttpClient.newHttpClient();

    @Test
    void databaseEnforcesQuotaCheckConstraintsAndLedgerReasonConstraint() {
        UUID groupId = UUID.randomUUID();
        Instant now = Instant.now();

        assertThatThrownBy(() -> quotaRepository.saveAndFlush(GroupStorageQuotaEntity.builder()
                .groupId(groupId)
                .quotaBytes(100L)
                .reservedBytes(60L)
                .rawUsedBytes(50L)
                .processedUsedBytes(0L)
                .updatedAt(now)
                .build()))
                .isInstanceOf(DataIntegrityViolationException.class);

        assertThatThrownBy(() -> jdbcTemplate.update(
                "INSERT INTO quota_ledger (idempotency_key, group_id, reason) VALUES (?, ?, ?)",
                "bad-" + UUID.randomUUID(),
                groupId,
                "INVALID_REASON"))
                .isInstanceOf(DataIntegrityViolationException.class);
    }

    @Test
    void concurrentInitRespectsGroupQuotaAndOnlyOneSucceeds() throws Exception {
        UUID userId = UUID.randomUUID();
        UUID groupId = UUID.randomUUID();
        UUID libraryId = UUID.randomUUID();
        Instant now = Instant.now();

        membershipRepository.upsertActive(groupId, userId, now, now);
        libraryRepository.upsertActive(libraryId, groupId, now, now);
        quotaRepository.save(GroupStorageQuotaEntity.builder()
                .groupId(groupId)
                .quotaBytes(10L * MIB)
                .reservedBytes(0L)
                .rawUsedBytes(0L)
                .processedUsedBytes(0L)
                .updatedAt(now)
                .build());

        CountDownLatch ready = new CountDownLatch(2);
        CountDownLatch start = new CountDownLatch(1);
        ExecutorService pool = Executors.newFixedThreadPool(2);
        List<Future<Object>> futures = new ArrayList<>();

        for (int i = 0; i < 2; i++) {
            final int idx = i;
            futures.add(pool.submit(() -> {
                ready.countDown();
                start.await();
                try {
                    return initHandler.handle(userId, new InitUploadRequest(
                            groupId, libraryId, "video-" + idx + ".mp4", null, "video/mp4", 6L * MIB));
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
        assertThat(results.stream().filter(InitUploadResponse.class::isInstance).count()).isEqualTo(1);
        assertThat(results.stream().filter(ErrorCode.class::isInstance).findFirst())
                .contains(ErrorCode.QUOTA_EXCEEDED);

        GroupStorageQuotaEntity quota = quotaRepository.findById(groupId).orElseThrow();
        assertThat(quota.getReservedBytes()).isEqualTo(6L * MIB);
        assertThat(quota.getRawUsedBytes()).isZero();
    }

    @Test
    void fullQuotaLifecycleReserveCommitTranscodeReclaimAndAbortExpireRelease() throws Exception {
        UUID userId = UUID.randomUUID();
        UUID groupId = UUID.randomUUID();
        UUID libraryId = UUID.randomUUID();
        Instant now = Instant.now();

        membershipRepository.upsertActive(groupId, userId, now, now);
        libraryRepository.upsertActive(libraryId, groupId, now, now);
        quotaRepository.save(GroupStorageQuotaEntity.builder()
                .groupId(groupId)
                .quotaBytes(50L * MIB)
                .reservedBytes(0L)
                .rawUsedBytes(0L)
                .processedUsedBytes(0L)
                .updatedAt(now)
                .build());

        // 1. Init + Complete -> reserved moves to raw_used
        InitUploadResponse upload1 = initHandler.handle(userId, new InitUploadRequest(
                groupId, libraryId, "committed.mp4", null, "video/mp4", 8L * MIB));
        assertThat(quotaRepository.findById(groupId).orElseThrow().getReservedBytes()).isEqualTo(8L * MIB);

        byte[] mp4 = mp4Bytes(8 * MIB, (byte) 0x22);
        String crc = Crc32cTestHelper.computeBase64(mp4);
        PresignPartsResponse presign = presignPartsHandler.handle(
                upload1.uploadId(), userId, new PresignPartsRequest(List.of(new PartPresignSpec(1, crc))));
        putPresigned(presign.parts().getFirst().url(), mp4, crc);
        completeHandler.handle(upload1.uploadId(), userId, new CompleteUploadRequest(crc));

        GroupStorageQuotaEntity afterCommit = quotaRepository.findById(groupId).orElseThrow();
        assertThat(afterCommit.getReservedBytes()).isZero();
        assertThat(afterCommit.getRawUsedBytes()).isEqualTo(8L * MIB);

        // 2. Transcoding completed -> processed_used_bytes updated monotonically
        transcodingHandler.handle(objectMapper.readTree("""
                {
                  "mediaId": "%s",
                  "groupId": "%s",
                  "attempt": 1,
                  "totalOutputBytes": 2000
                }
                """.formatted(upload1.mediaId(), groupId)));
        assertThat(quotaRepository.findById(groupId).orElseThrow().getProcessedUsedBytes()).isEqualTo(2000L);

        transcodingHandler.handle(objectMapper.readTree("""
                {
                  "mediaId": "%s",
                  "groupId": "%s",
                  "attempt": 2,
                  "totalOutputBytes": 3500
                }
                """.formatted(upload1.mediaId(), groupId)));
        assertThat(quotaRepository.findById(groupId).orElseThrow().getProcessedUsedBytes()).isEqualTo(3500L);

        // 3. Media deleted -> raw_used + processed_used reclaimed
        mediaDeletedHandler.handle(objectMapper.readTree("""
                {
                  "mediaId": "%s",
                  "groupId": "%s"
                }
                """.formatted(upload1.mediaId(), groupId)));
        GroupStorageQuotaEntity afterDelete = quotaRepository.findById(groupId).orElseThrow();
        assertThat(afterDelete.getRawUsedBytes()).isZero();
        assertThat(afterDelete.getProcessedUsedBytes()).isZero();

        // 4. Abort releases reserved quota
        InitUploadResponse upload2 = initHandler.handle(userId, new InitUploadRequest(
                groupId, libraryId, "aborted.mp4", null, "video/mp4", 4L * MIB));
        assertThat(quotaRepository.findById(groupId).orElseThrow().getReservedBytes()).isEqualTo(4L * MIB);
        abortHandler.handle(upload2.uploadId(), userId);
        assertThat(quotaRepository.findById(groupId).orElseThrow().getReservedBytes()).isZero();

        // 5. Expire releases reserved quota
        InitUploadResponse upload3 = initHandler.handle(userId, new InitUploadRequest(
                groupId, libraryId, "expired.mp4", null, "video/mp4", 5L * MIB));
        assertThat(quotaRepository.findById(groupId).orElseThrow().getReservedBytes()).isEqualTo(5L * MIB);
        jdbcTemplate.update(
                "UPDATE storage_objects SET expires_at = ? WHERE upload_id = ?",
                Timestamp.from(Instant.now().minus(5, ChronoUnit.MINUTES)),
                upload3.uploadId());
        cleanupWorker.expireStaleUploads();
        assertThat(quotaRepository.findById(groupId).orElseThrow().getReservedBytes()).isZero();

        List<QuotaLedgerEntity> ledger = ledgerRepository.findByGroupIdOrderByCreatedAtAsc(groupId);
        assertThat(ledger).extracting(QuotaLedgerEntity::getReason).contains(
                QuotaLedgerReason.UPLOAD_RESERVE,
                QuotaLedgerReason.UPLOAD_COMMIT,
                QuotaLedgerReason.DERIVED_SET,
                QuotaLedgerReason.MEDIA_DELETE,
                QuotaLedgerReason.UPLOAD_RELEASE);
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
        byte[] data = new byte[length];
        Arrays.fill(data, fill);
        byte[] header = new byte[] { 0, 0, 0, 0x18, 'f', 't', 'y', 'p', 'i', 's', 'o', 'm' };
        System.arraycopy(header, 0, data, 0, header.length);
        return data;
    }
}
