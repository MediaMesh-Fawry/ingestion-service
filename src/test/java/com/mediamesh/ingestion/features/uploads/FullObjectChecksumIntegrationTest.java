package com.mediamesh.ingestion.features.uploads;

import com.mediamesh.ingestion.storage.verification.Crc32cTestHelper;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.when;

import com.mediamesh.ingestion.TestcontainersConfiguration;
import com.mediamesh.ingestion.common.exception.ApiException;
import com.mediamesh.ingestion.common.exception.ErrorCode;
import com.mediamesh.ingestion.features.uploads.complete.CompleteUploadHandler;
import com.mediamesh.ingestion.features.uploads.complete.CompleteUploadRequest;
import com.mediamesh.ingestion.features.uploads.complete.CompleteUploadResponse;
import com.mediamesh.ingestion.features.uploads.init.InitUploadHandler;
import com.mediamesh.ingestion.features.uploads.init.InitUploadRequest;
import com.mediamesh.ingestion.features.uploads.init.InitUploadResponse;
import com.mediamesh.ingestion.features.uploads.presign.PresignInflightLimiter;
import com.mediamesh.ingestion.features.uploads.presign.PresignPartsHandler;
import com.mediamesh.ingestion.features.uploads.presign.PresignPartsRequest;
import com.mediamesh.ingestion.features.uploads.presign.PresignPartsRequest.PartPresignSpec;
import com.mediamesh.ingestion.storage.persistence.StorageObjectEntity;
import com.mediamesh.ingestion.storage.persistence.StorageObjectRepository;
import com.mediamesh.ingestion.storage.persistence.StorageObjectStatus;
import com.mediamesh.ingestion.storage.provider.ObjectStorageProvider;
import com.mediamesh.ingestion.storage.provider.ObjectStorageProvider.ObjectMetadata;
import com.mediamesh.ingestion.storage.provider.ObjectStorageProvider.PresignedPartUrl;
import com.mediamesh.ingestion.storage.provider.ObjectStorageProvider.UploadedPart;
import com.mediamesh.ingestion.storage.readmodel.LocalGroupMembershipRepository;
import com.mediamesh.ingestion.storage.readmodel.LocalLibraryRepository;
import com.mediamesh.ingestion.storage.verification.Crc32cCombiner;
import com.mediamesh.ingestion.storage.verification.Crc32cCombiner.PartChecksum;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoBean;

/**
 * Exercises the {@code storage.s3.full-object-checksum-enabled=true} production path
 * and the real Redis-backed {@link PresignInflightLimiter} against Testcontainers PostgreSQL and Redis.
 */
@SpringBootTest
@ActiveProfiles("test")
@Import(TestcontainersConfiguration.class)
@TestPropertySource(properties = "storage.s3.full-object-checksum-enabled=true")
class FullObjectChecksumIntegrationTest {

    private static final int MIB = 1024 * 1024;
    private static final byte[] MP4_HEADER = {0, 0, 0, 0x18, 'f', 't', 'y', 'p', 'i', 's', 'o', 'm'};

    @Autowired
    private InitUploadHandler initHandler;

    @Autowired
    private PresignPartsHandler presignPartsHandler;

    @Autowired
    private CompleteUploadHandler completeHandler;

    @Autowired
    private StorageObjectRepository storageObjectRepository;

    @Autowired
    private PresignInflightLimiter presignInflightLimiter;

    @Autowired
    private StringRedisTemplate redisTemplate;

    @Autowired
    private LocalGroupMembershipRepository membershipRepository;

    @Autowired
    private LocalLibraryRepository libraryRepository;

    @MockitoBean
    private ObjectStorageProvider objectStorageProvider;

    @Test
    void fullObjectChecksumEnabledCommitsWithOmittedPartsListAndPersistsVerifiedChecksum() {
        UUID userId = UUID.randomUUID();
        UUID groupId = UUID.randomUUID();
        UUID libraryId = UUID.randomUUID();
        grantUploadAccess(userId, groupId, libraryId);
        byte[] p1 = filledBytes(8 * MIB, (byte) 0x11);
        byte[] p2 = filledBytes(4 * MIB, (byte) 0x22);
        String crc1 = Crc32cTestHelper.computeBase64(p1);
        String crc2 = Crc32cTestHelper.computeBase64(p2);
        String fullCrc = Crc32cCombiner.combineBase64(List.of(
                new PartChecksum(crc1, p1.length),
                new PartChecksum(crc2, p2.length)));

        when(objectStorageProvider.createMultipart(anyString(), anyString(), anyString())).thenReturn("mp-full-1");
        when(objectStorageProvider.presignPart(anyString(), anyString(), eq("mp-full-1"), anyInt(), anyLong(), anyString(), any()))
                .thenReturn(new PresignedPartUrl(
                        "http://s3.local/put",
                        Map.of("x-amz-checksum-crc32c", crc1),
                        Instant.now().plusSeconds(600)));

        InitUploadResponse init = initHandler.handle(userId, new InitUploadRequest(
                groupId, libraryId, "movie.mp4", "Movie", "video/mp4", 12L * MIB));

        presignPartsHandler.handle(init.uploadId(), userId, new PresignPartsRequest(List.of(
                new PartPresignSpec(1, crc1),
                new PartPresignSpec(2, crc2))));

        StorageObjectEntity entity = storageObjectRepository.findById(init.uploadId()).orElseThrow();
        when(objectStorageProvider.listParts(entity.getBucket(), entity.getObjectKey(), "mp-full-1"))
                .thenReturn(List.of(
                        new UploadedPart(1, 8L * MIB, "etag1", crc1),
                        new UploadedPart(2, 4L * MIB, "etag2", crc2)));
        when(objectStorageProvider.headObject(entity.getBucket(), entity.getObjectKey()))
                .thenReturn(Optional.of(new ObjectMetadata(12L * MIB, "etag-full-2", fullCrc, "FULL_OBJECT")));
        when(objectStorageProvider.readByteRange(eq(entity.getBucket()), eq(entity.getObjectKey()), eq(0L), anyLong()))
                .thenReturn(MP4_HEADER);

        // Omit parts[] — server derives part CRCs from S3 listParts and validates composite against fullCrc
        CompleteUploadResponse committed = completeHandler.handle(
                init.uploadId(), userId, new CompleteUploadRequest(fullCrc));

        assertThat(committed.checksum()).isEqualTo(fullCrc);
        assertThat(committed.verifiedSizeBytes()).isEqualTo(12L * MIB);

        StorageObjectEntity persisted = storageObjectRepository.findById(init.uploadId()).orElseThrow();
        assertThat(persisted.getStatus()).isEqualTo(StorageObjectStatus.COMMITTED);
        assertThat(persisted.getChecksum()).isEqualTo(fullCrc);
        assertThat(persisted.getChecksumAlgorithm()).isEqualTo("CRC32C");
    }

    @Test
    void fullObjectChecksumEnabledRejectsWrongComposite() {
        UUID userId = UUID.randomUUID();
        UUID groupId = UUID.randomUUID();
        UUID libraryId = UUID.randomUUID();
        grantUploadAccess(userId, groupId, libraryId);
        byte[] p1 = filledBytes(8 * MIB, (byte) 0x33);
        String crc1 = Crc32cTestHelper.computeBase64(p1);
        String wrongCrc = Crc32cTestHelper.computeBase64(new byte[] {9, 8, 7, 6});

        when(objectStorageProvider.createMultipart(anyString(), anyString(), anyString())).thenReturn("mp-full-2");

        InitUploadResponse init = initHandler.handle(userId, new InitUploadRequest(
                groupId, libraryId, "clip.mp4", "Clip", "video/mp4", 8L * MIB));
        StorageObjectEntity entity = storageObjectRepository.findById(init.uploadId()).orElseThrow();

        when(objectStorageProvider.listParts(entity.getBucket(), entity.getObjectKey(), "mp-full-2"))
                .thenReturn(List.of(new UploadedPart(1, 8L * MIB, "etag1", crc1)));

        // Wrong composite -> COMPOSITE_CHECKSUM_INVALID, mismatch count stays 0
        assertThatThrownBy(() -> completeHandler.handle(
                init.uploadId(), userId, new CompleteUploadRequest(wrongCrc)))
                .isInstanceOf(ApiException.class)
                .extracting(e -> ((ApiException) e).getErrorCode())
                .isEqualTo(ErrorCode.COMPOSITE_CHECKSUM_INVALID);

        assertThat(storageObjectRepository.findById(init.uploadId()).orElseThrow().getChecksumMismatchCount())
                .isZero();
    }

    @Test
    void redisPresignInflightLimiterEnforcesLimitAndCleansUpKey() {
        UUID uploadId = UUID.randomUUID();
        String key = "ingestion:presign:inflight:" + uploadId;

        assertThat(presignInflightLimiter.acquire(uploadId, 2)).isTrue();
        assertThat(presignInflightLimiter.acquire(uploadId, 2)).isTrue();
        assertThat(presignInflightLimiter.acquire(uploadId, 2)).isFalse();
        assertThat(redisTemplate.opsForValue().get(key)).isEqualTo("2");
        assertThat(redisTemplate.getExpire(key)).isPositive();

        presignInflightLimiter.release(uploadId);
        assertThat(redisTemplate.opsForValue().get(key)).isEqualTo("1");
        assertThat(presignInflightLimiter.acquire(uploadId, 2)).isTrue();

        presignInflightLimiter.release(uploadId);
        presignInflightLimiter.release(uploadId);
        assertThat(redisTemplate.hasKey(key)).isFalse();
    }

    private void grantUploadAccess(UUID userId, UUID groupId, UUID libraryId) {
        Instant now = Instant.now();
        membershipRepository.upsertActive(groupId, userId, now, now);
        libraryRepository.upsertActive(libraryId, groupId, now, now);
    }

    private static byte[] filledBytes(int length, byte value) {
        byte[] data = new byte[length];
        Arrays.fill(data, value);
        return data;
    }
}
