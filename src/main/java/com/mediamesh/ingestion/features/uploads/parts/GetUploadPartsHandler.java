package com.mediamesh.ingestion.features.uploads.parts;

import com.mediamesh.ingestion.features.uploads.parts.PartsBatchResponse.UploadedPartDto;
import com.mediamesh.ingestion.storage.lifecycle.UploadLifecycleService;
import com.mediamesh.ingestion.storage.persistence.StorageObjectEntity;
import com.mediamesh.ingestion.storage.provider.ObjectStorageProvider;
import com.mediamesh.ingestion.storage.provider.ObjectStorageProvider.UploadedPartsPage;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;

/**
 * Lists already-uploaded multipart parts with their stored sizes and CRC32C checksums for resume.
 */
@Service
@RequiredArgsConstructor
public class GetUploadPartsHandler {

    private final UploadLifecycleService uploadLifecycleService;
    private final ObjectStorageProvider objectStorageProvider;

    public PartsBatchResponse handle(
            UUID uploadId, UUID userId, Integer partNumberMarker, int maxParts) {
        StorageObjectEntity entity = uploadLifecycleService.requireOwnedActiveMemberUpload(uploadId, userId);

        Instant now = Instant.now();
        uploadLifecycleService.requireUploadAcceptingParts(entity, now);
        uploadLifecycleService.slideExpiration(entity, now);

        UploadedPartsPage page = objectStorageProvider.listPartsPage(
                entity.getBucket(),
                entity.getObjectKey(),
                entity.getProviderUploadId(),
                partNumberMarker,
                maxParts);

        List<UploadedPartDto> uploadedParts = page.parts().stream()
                .map(part -> new UploadedPartDto(part.partNumber(), part.sizeBytes(), part.checksumCrc32c()))
                .toList();

        return new PartsBatchResponse(
                uploadId,
                entity.getTotalParts(),
                entity.getPartSize(),
                uploadedParts,
                page.nextPartNumberMarker(),
                page.truncated());
    }
}
