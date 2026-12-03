package com.mediamesh.ingestion.features.uploads.complete;

import com.mediamesh.ingestion.storage.verification.Crc32c;
import jakarta.validation.constraints.Size;

/**
 * Request payload for {@code POST /api/v1/uploads/{uploadId}/complete}.
 * Requires the client-computed full-object CRC32C. Per-part CRC32Cs are sent
 * only at {@code /parts/presign}, where they are bound to the presigned PUT.
 */
public record CompleteUploadRequest(@Size(max = 128) @Crc32c String expectedChecksum) {
}
