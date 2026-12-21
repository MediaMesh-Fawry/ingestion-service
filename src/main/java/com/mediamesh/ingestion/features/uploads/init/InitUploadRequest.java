package com.mediamesh.ingestion.features.uploads.init;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Positive;
import jakarta.validation.constraints.Size;
import java.util.UUID;

/**
 * Request payload for {@code POST /api/v1/uploads/init}.
 * Free-text fields reject control characters (including NUL, CR and LF), which PostgreSQL
 * cannot store and which must never flow into downstream headers or logs.
 */
public record InitUploadRequest(
        @NotNull UUID groupId,
        @NotNull UUID libraryId,
        @NotBlank @Size(max = 255) @Pattern(regexp = NO_CONTROL_CHARS, message = NO_CONTROL_CHARS_MESSAGE)
        String fileName,
        @Size(max = 255) @Pattern(regexp = NO_CONTROL_CHARS, message = NO_CONTROL_CHARS_MESSAGE)
        String title,
        @NotBlank @Size(max = 128) @Pattern(regexp = NO_CONTROL_CHARS, message = NO_CONTROL_CHARS_MESSAGE)
        String contentType,
        @Positive long fileSizeBytes) {

    static final String NO_CONTROL_CHARS = "[^\\p{Cntrl}]*";
    static final String NO_CONTROL_CHARS_MESSAGE = "must not contain control characters";
}
