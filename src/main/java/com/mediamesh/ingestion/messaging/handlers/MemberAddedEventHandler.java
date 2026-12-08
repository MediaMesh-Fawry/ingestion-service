package com.mediamesh.ingestion.messaging.handlers;

import com.mediamesh.ingestion.messaging.EventEnvelopeParser.ParsedEvent;
import com.mediamesh.ingestion.messaging.EventPayloadReader;
import com.mediamesh.ingestion.storage.readmodel.LocalGroupMembershipRepository;
import java.time.Instant;
import java.util.UUID;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

/**
 * Handles {@code MEMBER_ADDED} events by upserting an active
 * {@code local_group_memberships} row
 * with out-of-order timestamp protection.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class MemberAddedEventHandler implements IdentityGroupEventHandler {

    private final LocalGroupMembershipRepository membershipRepository;

    @Override
    public String eventType() {
        return "MEMBER_ADDED";
    }

    @Override
    public void handle(ParsedEvent event, Instant now) {
        UUID groupId = EventPayloadReader.requireUuid(event.payload(), "groupId");
        UUID userId = EventPayloadReader.requireUuid(event.payload(), "userId");
        int updated = membershipRepository.upsertActive(groupId, userId, event.occurredAt(), now);
        if (updated == 0) {
            log.debug(
                    "Ignoring out-of-order MEMBER_ADDED eventId={} groupId={} userId={} occurredAt={}",
                    event.eventId(),
                    groupId,
                    userId,
                    event.occurredAt());
        }
    }
}
