package com.mediamesh.ingestion.features.uploads.status;

import com.mediamesh.ingestion.security.IdentityHeaderResolver;
import java.util.UUID;
import lombok.RequiredArgsConstructor;
import org.springframework.http.CacheControl;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * Endpoint for querying resumable upload status and server-verified uploaded/missing parts.
 */
@RestController
@RequestMapping("/api/v1/uploads")
@RequiredArgsConstructor
public class GetUploadStatusController {

    private final GetUploadStatusHandler handler;

    @GetMapping("/{uploadId}/status")
    public ResponseEntity<UploadStatusResponse> getUploadStatus(
            @RequestHeader(IdentityHeaderResolver.USER_ID_HEADER) String userIdHeader,
            @PathVariable UUID uploadId) {
        UUID userId = IdentityHeaderResolver.parseUserId(userIdHeader);
        UploadStatusResponse response = handler.handle(uploadId, userId);

        return ResponseEntity.ok()
                .cacheControl(CacheControl.noStore())
                .body(response);
    }
}
