package com.mediamesh.ingestion.storage.verification;

import static org.assertj.core.api.Assertions.assertThat;

import com.mediamesh.ingestion.common.config.S3Properties;
import com.mediamesh.ingestion.storage.persistence.StorageObjectEntity;
import com.mediamesh.ingestion.storage.persistence.StorageObjectStatus;
import com.mediamesh.ingestion.storage.provider.ObjectStorageProvider.UploadedPart;
import com.mediamesh.ingestion.storage.verification.UploadedPartsVerifier.PartsVerificationResult;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class UploadedPartsVerifierTest {

    private static final long MIB = 1024L * 1024L;

    private final S3Properties fullChecksumProps = new S3Properties(
            "http://localhost:9000", null, "us-east-1", "a", "s",
            "mediamesh-raw", "mediamesh-processed", true, true,
            Duration.ofMinutes(20), Duration.ofSeconds(30), Duration.ofHours(24), Duration.ofDays(7),
            5_497_558_138_880L, 65_536);

    private final UploadedPartsVerifier verifier = new UploadedPartsVerifier(fullChecksumProps);

    @Test
    void returnsDuplicatePartWhenStorageReportsDuplicate() {
        String crc = Crc32cTestHelper.computeBase64(new byte[] { 1, 2, 3 });
        StorageObjectEntity entity = sampleEntity(1, 8 * MIB);

        PartsVerificationResult result = verifier.verify(
                entity,
                List.of(new UploadedPart(1, 8 * MIB, "e1", crc), new UploadedPart(1, 8 * MIB, "e1", crc)),
                crc);

        assertThat(result).isEqualTo(new PartsVerificationResult.DuplicatePart(1));
    }

    @Test
    void returnsMissingPartsWhenAnyPartIsAbsent() {
        String crc = Crc32cTestHelper.computeBase64(new byte[] { 1, 2, 3 });
        StorageObjectEntity entity = sampleEntity(2, 12 * MIB);

        PartsVerificationResult result = verifier.verify(
                entity,
                List.of(new UploadedPart(1, 8 * MIB, "e1", crc)),
                crc);

        assertThat(result).isEqualTo(new PartsVerificationResult.MissingParts(List.of(2)));
    }

    @Test
    void returnsUnexpectedPartCountWhenExtraPartsExist() {
        String crc = Crc32cTestHelper.computeBase64(new byte[] { 1, 2, 3 });
        StorageObjectEntity entity = sampleEntity(1, 8 * MIB);

        PartsVerificationResult result = verifier.verify(
                entity,
                List.of(new UploadedPart(1, 8 * MIB, "e1", crc), new UploadedPart(2, 8 * MIB, "e2", crc)),
                crc);

        assertThat(result).isEqualTo(new PartsVerificationResult.UnexpectedPartCount());
    }

    @Test
    void returnsBadPartsWhenSizeOrChecksumMissing() {
        String crc = Crc32cTestHelper.computeBase64(new byte[] { 1, 2, 3 });
        StorageObjectEntity entity = sampleEntity(2, 12 * MIB);

        PartsVerificationResult result = verifier.verify(
                entity,
                List.of(new UploadedPart(1, 4 * MIB, "e1", crc), new UploadedPart(2, 4 * MIB, "e2", null)),
                crc);

        assertThat(result).isEqualTo(new PartsVerificationResult.BadParts(List.of(1, 2)));
    }

    @Test
    void returnsCompositeChecksumMismatchWhenCombinedCrcDiffers() {
        String crc = Crc32cTestHelper.computeBase64(new byte[] { 1, 2, 3 });
        String wrongExpected = Crc32cTestHelper.computeBase64(new byte[] { 9, 9, 9 });
        StorageObjectEntity entity = sampleEntity(1, 8 * MIB);

        PartsVerificationResult result = verifier.verify(
                entity,
                List.of(new UploadedPart(1, 8 * MIB, "e1", crc)),
                wrongExpected);

        assertThat(result).isInstanceOf(PartsVerificationResult.CompositeChecksumMismatch.class);
        PartsVerificationResult.CompositeChecksumMismatch mismatch =
                (PartsVerificationResult.CompositeChecksumMismatch) result;
        assertThat(mismatch.expectedChecksum()).isEqualTo(wrongExpected);
    }

    private static StorageObjectEntity sampleEntity(int totalParts, long declaredSize) {
        return StorageObjectEntity.builder()
                .uploadId(UUID.randomUUID())
                .mediaId(UUID.randomUUID())
                .groupId(UUID.randomUUID())
                .libraryId(UUID.randomUUID())
                .userId(UUID.randomUUID())
                .fileName("test.mp4")
                .bucket("mediamesh-raw")
                .objectKey("raw/g/" + UUID.randomUUID())
                .providerUploadId("mp-1")
                .status(StorageObjectStatus.PENDING)
                .declaredSize(declaredSize)
                .partSize(8 * MIB)
                .totalParts(totalParts)
                .contentType("video/mp4")
                .expiresAt(Instant.now().plusSeconds(3600))
                .build();
    }
}
