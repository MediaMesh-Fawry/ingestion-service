package com.mediamesh.ingestion.storage.verification;

import com.mediamesh.ingestion.common.config.S3Properties;
import com.mediamesh.ingestion.storage.PartGeometry;
import com.mediamesh.ingestion.storage.persistence.StorageObjectEntity;
import com.mediamesh.ingestion.storage.provider.ObjectStorageProvider.CompletedPartSpec;
import com.mediamesh.ingestion.storage.provider.ObjectStorageProvider.UploadedPart;
import com.mediamesh.ingestion.storage.verification.Crc32cCombiner.PartChecksum;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

/**
 * Pure verifier that checks S3-listed multipart parts against expected part geometry,
 * per-part CRC32C presence, and composite CRC32C checksums without performing DB side effects.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class UploadedPartsVerifier {

    private final S3Properties s3Properties;

    public PartsVerificationResult verify(
            StorageObjectEntity entity,
            List<UploadedPart> s3Parts,
            String expectedChecksum) {
        Map<Integer, UploadedPart> byPartNumber = new HashMap<>(s3Parts.size());
        for (UploadedPart part : s3Parts) {
            if (byPartNumber.putIfAbsent(part.partNumber(), part) != null) {
                return new PartsVerificationResult.DuplicatePart(part.partNumber());
            }
        }

        int totalParts = entity.getTotalParts();
        List<Integer> missingParts = new ArrayList<>();
        for (int partNumber = 1; partNumber <= totalParts; partNumber++) {
            if (!byPartNumber.containsKey(partNumber)) {
                missingParts.add(partNumber);
            }
        }
        if (!missingParts.isEmpty()) {
            return new PartsVerificationResult.MissingParts(missingParts);
        }

        if (byPartNumber.size() != totalParts) {
            return new PartsVerificationResult.UnexpectedPartCount();
        }

        List<Integer> badParts = new ArrayList<>();
        List<CompletedPartSpec> specs = new ArrayList<>(totalParts);
        List<PartChecksum> partChecksums = new ArrayList<>(totalParts);

        for (int partNumber = 1; partNumber <= totalParts; partNumber++) {
            UploadedPart s3Part = byPartNumber.get(partNumber);
            long expectedPartSize = PartGeometry.expectedPartSize(
                    entity.getDeclaredSize(), entity.getPartSize(), totalParts, partNumber);
            String storageCrc = s3Part.checksumCrc32c();
            boolean hasStorageCrc = storageCrc != null && !storageCrc.isBlank();
            boolean missingStorageChecksum = s3Properties.fullObjectChecksumEnabled() && !hasStorageCrc;

            if (s3Part.sizeBytes() != expectedPartSize || missingStorageChecksum) {
                badParts.add(partNumber);
            } else {
                if (hasStorageCrc) {
                    partChecksums.add(new PartChecksum(storageCrc, s3Part.sizeBytes()));
                }
                specs.add(new CompletedPartSpec(partNumber, s3Part.etag(), hasStorageCrc ? storageCrc : null));
            }
        }

        if (!badParts.isEmpty()) {
            return new PartsVerificationResult.BadParts(badParts);
        }

        if (!s3Properties.fullObjectChecksumEnabled()) {
            // Provider cannot return per-part CRCs: parts were validated at upload
            // via the CRC32C bound into the presigned PUT; only sizes and part count are
            // verified here.
            log.warn("Full-object CRC32C not verified by storage uploadId={}; verified part sizes/count only",
                    entity.getUploadId());
            return new PartsVerificationResult.Verified(specs);
        }

        String computedComposite = Crc32cCombiner.combineBase64(partChecksums);
        if (!expectedChecksum.equals(computedComposite)) {
            return new PartsVerificationResult.CompositeChecksumMismatch(computedComposite, expectedChecksum);
        }

        return new PartsVerificationResult.Verified(specs);
    }

    /**
     * Exhaustive verification outcome for uploaded multipart parts.
     */
    public sealed interface PartsVerificationResult {

        record Verified(List<CompletedPartSpec> specs) implements PartsVerificationResult {
        }

        record DuplicatePart(int partNumber) implements PartsVerificationResult {
        }

        record MissingParts(List<Integer> missingPartNumbers) implements PartsVerificationResult {
        }

        record UnexpectedPartCount() implements PartsVerificationResult {
        }

        record BadParts(List<Integer> badPartNumbers) implements PartsVerificationResult {
        }

        record CompositeChecksumMismatch(String computedComposite, String expectedChecksum)
                implements PartsVerificationResult {
        }
    }
}
