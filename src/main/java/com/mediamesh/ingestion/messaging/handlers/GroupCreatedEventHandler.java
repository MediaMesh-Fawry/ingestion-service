package com.mediamesh.ingestion.messaging.handlers;

import com.mediamesh.ingestion.messaging.EventEnvelopeParser.ParsedEvent;
import com.mediamesh.ingestion.messaging.EventPayloadReader;
import com.mediamesh.ingestion.storage.quota.QuotaService;
import java.time.Instant;
import java.util.UUID;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;

/**
 * Handles {@code GROUP_CREATED} events by provisioning a default {@code group_storage_quota} row.
 */
@Component
@RequiredArgsConstructor
public class GroupCreatedEventHandler implements IdentityGroupEventHandler {

    private final QuotaService quotaService;

    @Override
    public String eventType() {
        return "GROUP_CREATED";
    }

    @Override
    public void handle(ParsedEvent event, Instant now) {
        UUID groupId = EventPayloadReader.requireUuid(event.payload(), "groupId");
        quotaService.provisionDefaultQuota(groupId, now);
    }
}
