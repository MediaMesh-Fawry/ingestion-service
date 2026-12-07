package com.mediamesh.ingestion.features.uploads.list;

import com.mediamesh.ingestion.security.IdentityHeaderResolver;
import java.util.UUID;
import lombok.RequiredArgsConstructor;
import org.springframework.http.CacheControl;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/**
 * Endpoint for listing the caller's resumable in-progress uploads.
 */
@RestController
@RequestMapping("/api/v1/uploads")
@RequiredArgsConstructor
public class ListUploadsController {

    private final ListUploadsHandler handler;

    @GetMapping
    public ResponseEntity<ListUploadsResponse> listUploads(
            @RequestHeader(IdentityHeaderResolver.USER_ID_HEADER) String userIdHeader,
            @RequestParam(required = false) UUID groupId) {
        UUID userId = IdentityHeaderResolver.parseUserId(userIdHeader);
        ListUploadsResponse response = handler.handle(userId, groupId);

        return ResponseEntity.ok()
                .cacheControl(CacheControl.noStore())
                .body(response);
    }
}
