package com.mediamesh.ingestion.features.storage.usage;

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
 * Endpoint for querying per-group storage quota, live usage counters, and per-uploader breakdown.
 */
@RestController
@RequestMapping("/api/v1/storage/groups")
@RequiredArgsConstructor
public class GetGroupUsageController {

    private final GetGroupUsageHandler handler;

    @GetMapping("/{groupId}/usage")
    public ResponseEntity<GroupUsageResponse> getGroupUsage(
            @RequestHeader(IdentityHeaderResolver.USER_ID_HEADER) String userIdHeader,
            @PathVariable UUID groupId) {
        UUID userId = IdentityHeaderResolver.parseUserId(userIdHeader);
        GroupUsageResponse response = handler.handle(groupId, userId);

        return ResponseEntity.ok()
                .cacheControl(CacheControl.noStore())
                .body(response);
    }
}
