package com.mediamesh.ingestion.common.config;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import software.amazon.awssdk.core.checksums.RequestChecksumCalculation;
import software.amazon.awssdk.core.checksums.ResponseChecksumValidation;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.UploadPartRequest;
import software.amazon.awssdk.services.s3.presigner.S3Presigner;
import software.amazon.awssdk.services.s3.presigner.model.PresignedUploadPartRequest;
import software.amazon.awssdk.services.s3.presigner.model.UploadPartPresignRequest;

class S3ConfigTest {

    private final S3Config config = new S3Config();

    private static S3Properties props() {
        return new S3Properties(
                "http://localhost:9000",
                null,
                "us-east-1",
                "test-access",
                "test-secret",
                "mediamesh-raw",
                "mediamesh-processed",
                true,
                false,
                Duration.ofMinutes(20),
                Duration.ofSeconds(30),
                Duration.ofHours(24),
                Duration.ofDays(7),
                5_497_558_138_880L,
                65_536);
    }

    @Test
    void s3ClientConfiguresWhenRequiredChecksumPolicies() {
        try (S3Client client = config.s3Client(props())) {
            var serviceConfig = client.serviceClientConfiguration();
            assertThat(serviceConfig.requestChecksumCalculation())
                    .isEqualTo(RequestChecksumCalculation.WHEN_REQUIRED);
            assertThat(serviceConfig.responseChecksumValidation())
                    .isEqualTo(ResponseChecksumValidation.WHEN_REQUIRED);
        }
    }

    @Test
    void s3PresignerSignsExplicitCrc32cWithoutImplicitSdkChecksums() {
        try (S3Presigner presigner = config.s3Presigner(props())) {
            PresignedUploadPartRequest presigned = presigner.presignUploadPart(
                    UploadPartPresignRequest.builder()
                            .signatureDuration(Duration.ofMinutes(5))
                            .uploadPartRequest(UploadPartRequest.builder()
                                    .bucket("mediamesh-raw")
                                    .key("raw/g/m")
                                    .uploadId("upload-1")
                                    .partNumber(1)
                                    .contentLength(1024L)
                                    .checksumCRC32C("4Lug0Q==")
                                    .build())
                            .build());

            Map<String, List<String>> signedHeaders = presigned.signedHeaders();
            assertThat(signedHeaders).containsKey("x-amz-checksum-crc32c");
            assertThat(signedHeaders).doesNotContainKey("x-amz-checksum-crc32");
        }
    }
}
