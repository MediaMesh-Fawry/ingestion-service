package com.mediamesh.ingestion.storage.provider;

import com.mediamesh.ingestion.common.exception.ApiException;
import com.mediamesh.ingestion.common.config.S3Properties;
import java.time.Duration;
import java.time.Instant;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;
import software.amazon.awssdk.core.exception.SdkException;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.AbortMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.ChecksumAlgorithm;
import software.amazon.awssdk.services.s3.model.ChecksumMode;
import software.amazon.awssdk.services.s3.model.ChecksumType;
import software.amazon.awssdk.services.s3.model.CompleteMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.CompletedMultipartUpload;
import software.amazon.awssdk.services.s3.model.CompletedPart;
import software.amazon.awssdk.services.s3.model.CreateMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.Delete;
import software.amazon.awssdk.services.s3.model.DeleteObjectRequest;
import software.amazon.awssdk.services.s3.model.DeleteObjectsRequest;
import software.amazon.awssdk.services.s3.model.DeleteObjectsResponse;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.HeadObjectRequest;
import software.amazon.awssdk.services.s3.model.HeadObjectResponse;
import software.amazon.awssdk.services.s3.model.ListMultipartUploadsRequest;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Request;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Response;
import software.amazon.awssdk.services.s3.model.ListPartsRequest;
import software.amazon.awssdk.services.s3.model.MultipartUpload;
import software.amazon.awssdk.services.s3.model.NoSuchKeyException;
import software.amazon.awssdk.services.s3.model.ObjectIdentifier;
import software.amazon.awssdk.services.s3.model.S3Error;
import software.amazon.awssdk.services.s3.model.S3Exception;
import software.amazon.awssdk.services.s3.model.UploadPartRequest;
import software.amazon.awssdk.services.s3.presigner.S3Presigner;
import software.amazon.awssdk.services.s3.presigner.model.PresignedUploadPartRequest;
import software.amazon.awssdk.services.s3.presigner.model.UploadPartPresignRequest;

/**
 * S3-compatible {@link ObjectStorageProvider} backed by AWS SDK v2
 * {@link S3Client} and {@link S3Presigner}.
 * Translates SDK exceptions into safe {@link ApiException} errors without
 * leaking credentials or raw details.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class S3ObjectStorageProvider implements ObjectStorageProvider {

    private final S3Client s3Client;
    private final S3Presigner s3Presigner;
    private final S3Properties s3Properties;

    @Override
    public String createMultipart(String bucket, String objectKey, String contentType) {
        try {
            var builder = CreateMultipartUploadRequest.builder()
                    .bucket(bucket)
                    .key(objectKey)
                    .contentType(contentType);
            if (s3Properties.fullObjectChecksumEnabled()) {
                builder.checksumAlgorithm(ChecksumAlgorithm.CRC32_C)
                        .checksumType(ChecksumType.FULL_OBJECT);
            }
            var response = s3Client.createMultipartUpload(builder.build());
            return response.uploadId();
        } catch (SdkException ex) {
            log.error("Failed to create multipart upload bucket={} key={}", bucket, objectKey, ex);
            throw ApiException.storageUnavailable("Object storage is temporarily unavailable", ex);
        }
    }

    @Override
    public PresignedPartUrl presignPart(
            String bucket,
            String objectKey,
            String providerUploadId,
            int partNumber,
            long expectedSizeBytes,
            String crc32c,
            Duration ttl) {
        if (crc32c == null || crc32c.isBlank()) {
            throw ApiException.checksumRequired("crc32c is required to presign part " + partNumber);
        }
        try {
            Instant expiresAt = Instant.now().plus(ttl);
            var uploadPartRequest = UploadPartRequest.builder()
                    .bucket(bucket)
                    .key(objectKey)
                    .uploadId(providerUploadId)
                    .partNumber(partNumber)
                    .contentLength(expectedSizeBytes)
                    .checksumCRC32C(crc32c)
                    .build();
            var presignRequest = UploadPartPresignRequest.builder()
                    .signatureDuration(ttl)
                    .uploadPartRequest(uploadPartRequest)
                    .build();
            PresignedUploadPartRequest presigned = s3Presigner.presignUploadPart(presignRequest);
            Map<String, String> requiredHeaders = presigned.signedHeaders().entrySet().stream()
                    .filter(e -> !e.getKey().equalsIgnoreCase("host")
                            && !e.getKey().equalsIgnoreCase("content-length"))
                    .collect(Collectors.toUnmodifiableMap(
                            e -> e.getKey().toLowerCase(Locale.ROOT),
                            e -> String.join(",", e.getValue())));
            return new PresignedPartUrl(presigned.url().toString(), requiredHeaders, expiresAt);
        } catch (SdkException ex) {
            log.error(
                    "Failed to presign part bucket={} key={} partNumber={}",
                    bucket,
                    objectKey,
                    partNumber,
                    ex);
            throw ApiException.storageUnavailable("Object storage is temporarily unavailable", ex);
        }
    }

    @Override
    public UploadedPartsPage listPartsPage(
            String bucket,
            String objectKey,
            String providerUploadId,
            Integer partNumberMarker,
            int maxParts) {
        try {
            var builder = ListPartsRequest.builder()
                    .bucket(bucket)
                    .key(objectKey)
                    .uploadId(providerUploadId)
                    .maxParts(maxParts);
            if (partNumberMarker != null) {
                builder.partNumberMarker(partNumberMarker);
            }
            var response = s3Client.listParts(builder.build());
            List<UploadedPart> parts = response.parts().stream()
                    .map(part -> new UploadedPart(
                            part.partNumber(),
                            part.size(),
                            stripQuotes(part.eTag()),
                            part.checksumCRC32C()))
                    .toList();
            return new UploadedPartsPage(
                    parts,
                    response.nextPartNumberMarker(),
                    Boolean.TRUE.equals(response.isTruncated()));
        } catch (SdkException ex) {
            log.error(
                    "Failed to list multipart parts page bucket={} key={} uploadId={}",
                    bucket,
                    objectKey,
                    providerUploadId,
                    ex);
            throw ApiException.storageUnavailable("Object storage is temporarily unavailable", ex);
        }
    }

    @Override
    public List<UploadedPart> listParts(String bucket, String objectKey, String providerUploadId) {
        try {
            var request = ListPartsRequest.builder()
                    .bucket(bucket)
                    .key(objectKey)
                    .uploadId(providerUploadId)
                    .build();
            return s3Client.listPartsPaginator(request).stream()
                    .flatMap(page -> page.parts().stream())
                    .map(part -> new UploadedPart(
                            part.partNumber(),
                            part.size(),
                            stripQuotes(part.eTag()),
                            part.checksumCRC32C()))
                    .toList();
        } catch (SdkException ex) {
            log.error(
                    "Failed to list multipart parts bucket={} key={} uploadId={}",
                    bucket,
                    objectKey,
                    providerUploadId,
                    ex);
            throw ApiException.storageUnavailable("Object storage is temporarily unavailable", ex);
        }
    }

    @Override
    public List<String> listMultipartUploads(String bucket, String objectKeyPrefix) {
        try {
            var request = ListMultipartUploadsRequest.builder()
                    .bucket(bucket)
                    .prefix(objectKeyPrefix)
                    .build();
            return s3Client.listMultipartUploadsPaginator(request).stream()
                    .flatMap(page -> page.uploads().stream())
                    .map(MultipartUpload::uploadId)
                    .toList();
        } catch (SdkException ex) {
            log.error(
                    "Failed to list multipart uploads bucket={} prefix={}",
                    bucket,
                    objectKeyPrefix,
                    ex);
            throw ApiException.storageUnavailable("Object storage is temporarily unavailable", ex);
        }
    }

    @Override
    public void completeMultipart(
            String bucket,
            String objectKey,
            String providerUploadId,
            List<CompletedPartSpec> parts,
            String expectedFullObjectCrc32c) {
        try {
            List<CompletedPart> completedParts = parts.stream()
                    .sorted(Comparator.comparingInt(CompletedPartSpec::partNumber))
                    .map(part -> {
                        var builder = CompletedPart.builder()
                                .partNumber(part.partNumber())
                                .eTag(stripQuotes(part.etag()));
                        if (s3Properties.fullObjectChecksumEnabled()
                                && part.checksumCrc32c() != null
                                && !part.checksumCrc32c().isBlank()) {
                            builder.checksumCRC32C(part.checksumCrc32c());
                        }
                        return builder.build();
                    })
                    .toList();

            var reqBuilder = CompleteMultipartUploadRequest.builder()
                    .bucket(bucket)
                    .key(objectKey)
                    .uploadId(providerUploadId)
                    .multipartUpload(CompletedMultipartUpload.builder()
                            .parts(completedParts)
                            .build());
            if (s3Properties.fullObjectChecksumEnabled()
                    && expectedFullObjectCrc32c != null
                    && !expectedFullObjectCrc32c.isBlank()) {
                reqBuilder.checksumType(ChecksumType.FULL_OBJECT)
                        .checksumCRC32C(expectedFullObjectCrc32c);
            }

            s3Client.completeMultipartUpload(reqBuilder.build());
        } catch (S3Exception ex) {
            if (isChecksumFailure(ex)) {
                log.warn(
                        "Object storage rejected multipart completion due to checksum mismatch bucket={} key={}",
                        bucket,
                        objectKey,
                        ex);
                throw ApiException.checksumMismatch(
                        "Object storage rejected multipart completion: full-object CRC32C mismatch");
            }
            log.error(
                    "Failed to complete multipart upload bucket={} key={} uploadId={}",
                    bucket,
                    objectKey,
                    providerUploadId,
                    ex);
            throw ApiException.storageUnavailable("Object storage is temporarily unavailable", ex);
        } catch (SdkException ex) {
            log.error(
                    "Failed to complete multipart upload bucket={} key={} uploadId={}",
                    bucket,
                    objectKey,
                    providerUploadId,
                    ex);
            throw ApiException.storageUnavailable("Object storage is temporarily unavailable", ex);
        }
    }

    @Override
    public void abortMultipart(String bucket, String objectKey, String providerUploadId) {
        try {
            var request = AbortMultipartUploadRequest.builder()
                    .bucket(bucket)
                    .key(objectKey)
                    .uploadId(providerUploadId)
                    .build();
            s3Client.abortMultipartUpload(request);
        } catch (S3Exception ex) {
            if (isNotFound(ex, "NoSuchUpload")) {
                log.debug(
                        "Multipart upload already absent during abort bucket={} key={} uploadId={}",
                        bucket,
                        objectKey,
                        providerUploadId);
                return;
            }
            log.error(
                    "Failed to abort multipart upload bucket={} key={} uploadId={}",
                    bucket,
                    objectKey,
                    providerUploadId,
                    ex);
            throw ApiException.storageUnavailable("Object storage is temporarily unavailable", ex);
        } catch (SdkException ex) {
            log.error(
                    "Failed to abort multipart upload bucket={} key={} uploadId={}",
                    bucket,
                    objectKey,
                    providerUploadId,
                    ex);
            throw ApiException.storageUnavailable("Object storage is temporarily unavailable", ex);
        }
    }

    @Override
    public Optional<ObjectMetadata> headObject(String bucket, String objectKey) {
        try {
            var request = HeadObjectRequest.builder()
                    .bucket(bucket)
                    .key(objectKey)
                    .checksumMode(ChecksumMode.ENABLED)
                    .build();
            HeadObjectResponse response = s3Client.headObject(request);
            return Optional.of(new ObjectMetadata(
                    response.contentLength(),
                    stripQuotes(response.eTag()),
                    response.checksumCRC32C(),
                    response.checksumTypeAsString()));
        } catch (NoSuchKeyException ex) {
            return Optional.empty();
        } catch (S3Exception ex) {
            if (isNotFound(ex, "NoSuchKey")) {
                return Optional.empty();
            }
            log.error("Failed to head object bucket={} key={}", bucket, objectKey, ex);
            throw ApiException.storageUnavailable("Object storage is temporarily unavailable", ex);
        } catch (SdkException ex) {
            log.error("Failed to head object bucket={} key={}", bucket, objectKey, ex);
            throw ApiException.storageUnavailable("Object storage is temporarily unavailable", ex);
        }
    }

    @Override
    public byte[] readByteRange(String bucket, String objectKey, long startInclusive, long endInclusive) {
        try {
            var request = GetObjectRequest.builder()
                    .bucket(bucket)
                    .key(objectKey)
                    .range("bytes=" + startInclusive + "-" + endInclusive)
                    .build();
            return s3Client.getObjectAsBytes(request).asByteArray();
        } catch (SdkException ex) {
            log.error(
                    "Failed to read byte range bucket={} key={} range={}-{}",
                    bucket,
                    objectKey,
                    startInclusive,
                    endInclusive,
                    ex);
            throw ApiException.storageUnavailable("Object storage is temporarily unavailable", ex);
        }
    }

    @Override
    public void deleteObject(String bucket, String objectKey) {
        try {
            var request = DeleteObjectRequest.builder()
                    .bucket(bucket)
                    .key(objectKey)
                    .build();
            s3Client.deleteObject(request);
        } catch (NoSuchKeyException ex) {
            log.debug("Object already absent during delete bucket={} key={}", bucket, objectKey);
        } catch (S3Exception ex) {
            if (isNotFound(ex, "NoSuchKey")) {
                log.debug("Object already absent during delete bucket={} key={}", bucket, objectKey);
                return;
            }
            log.error("Failed to delete object bucket={} key={}", bucket, objectKey, ex);
            throw ApiException.storageUnavailable("Object storage is temporarily unavailable", ex);
        } catch (SdkException ex) {
            log.error("Failed to delete object bucket={} key={}", bucket, objectKey, ex);
            throw ApiException.storageUnavailable("Object storage is temporarily unavailable", ex);
        }
    }

    private static final int MAX_DELETE_BATCH_KEYS = 1000;

    @Override
    public void deletePrefix(String bucket, String prefix) {
        String continuationToken = null;
        while (true) {
            DeletePrefixBatchResult batch = deletePrefixBatch(bucket, prefix, continuationToken, MAX_DELETE_BATCH_KEYS);
            if (!batch.truncated()) {
                return;
            }
            continuationToken = batch.nextContinuationToken();
        }
    }

    @Override
    public DeletePrefixBatchResult deletePrefixBatch(
            String bucket, String prefix, String continuationToken, int maxKeys) {
        int effectiveMaxKeys = Math.clamp(maxKeys, 1, MAX_DELETE_BATCH_KEYS);
        try {
            var listBuilder = ListObjectsV2Request.builder()
                    .bucket(bucket)
                    .prefix(prefix)
                    .maxKeys(effectiveMaxKeys);
            if (continuationToken != null && !continuationToken.isBlank()) {
                listBuilder.continuationToken(continuationToken);
            }
            ListObjectsV2Response page = s3Client.listObjectsV2(listBuilder.build());
            int deletedCount = 0;
            if (!page.contents().isEmpty()) {
                List<ObjectIdentifier> toDelete = page.contents().stream()
                        .map(obj -> ObjectIdentifier.builder().key(obj.key()).build())
                        .toList();
                var deleteRequest = DeleteObjectsRequest.builder()
                        .bucket(bucket)
                        .delete(Delete.builder().objects(toDelete).quiet(true).build())
                        .build();
                DeleteObjectsResponse deleteResponse = s3Client.deleteObjects(deleteRequest);
                if (deleteResponse.hasErrors() && !deleteResponse.errors().isEmpty()) {
                    S3Error firstError = deleteResponse.errors().getFirst();
                    log.error(
                            "DeleteObjects returned {} error(s) for bucket={} prefix={} firstKey={} code={} message={}",
                            deleteResponse.errors().size(),
                            bucket,
                            prefix,
                            firstError.key(),
                            firstError.code(),
                            firstError.message());
                    throw ApiException.storageUnavailable(
                            "Object storage failed to delete " + deleteResponse.errors().size()
                                    + " object(s) under prefix",
                            null);
                }
                deletedCount = toDelete.size();
            }
            boolean truncated = Boolean.TRUE.equals(page.isTruncated());
            String nextToken = truncated ? page.nextContinuationToken() : null;
            return new DeletePrefixBatchResult(deletedCount, nextToken, truncated);
        } catch (SdkException ex) {
            log.error("Failed to delete prefix batch bucket={} prefix={}", bucket, prefix, ex);
            throw ApiException.storageUnavailable("Object storage is temporarily unavailable", ex);
        }
    }

    private static boolean isNotFound(S3Exception ex, String expectedErrorCode) {
        if (ex.statusCode() == 404) {
            return true;
        }
        return ex.awsErrorDetails() != null
                && expectedErrorCode.equals(ex.awsErrorDetails().errorCode());
    }

    private static boolean isChecksumFailure(S3Exception ex) {
        if (ex.statusCode() != 400 || ex.awsErrorDetails() == null) {
            return false;
        }
        String code = ex.awsErrorDetails().errorCode();
        return "BadDigest".equalsIgnoreCase(code)
                || "InvalidDigest".equalsIgnoreCase(code)
                || "XAmzContentChecksumMismatch".equalsIgnoreCase(code);
    }

    private static String stripQuotes(String value) {
        if (value == null) {
            return null;
        }
        if (value.length() >= 2 && value.startsWith("\"") && value.endsWith("\"")) {
            return value.substring(1, value.length() - 1);
        }
        return value;
    }
}
