package com.mediamesh.ingestion.messaging;

import com.mediamesh.ingestion.common.config.RabbitTopologyConfig;
import com.mediamesh.ingestion.messaging.persistence.OutboxEventEntity;
import com.mediamesh.ingestion.messaging.persistence.OutboxEventRepository;
import java.util.UUID;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.node.ObjectNode;

/**
 * Transactional outbox implementation of {@link EventPublisher}.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class OutboxEventPublisher implements EventPublisher {

    public static final String EVENT_TYPE_MEDIA_UPLOADED = "MEDIA_UPLOADED";
    public static final int SCHEMA_VERSION_V1 = 1;

    private final OutboxEventRepository outboxEventRepository;
    private final ObjectMapper objectMapper;

    @Override
    @Transactional(propagation = Propagation.MANDATORY)
    public void mediaUploaded(MediaUploadedEvent event) {
        ObjectNode payload = objectMapper.createObjectNode();
        payload.put("mediaId", uuidToString(event.mediaId()));
        payload.put("groupId", uuidToString(event.groupId()));
        payload.put("libraryId", uuidToString(event.libraryId()));
        payload.put("uploadedByUserId", uuidToString(event.uploadedByUserId()));
        payload.put("title", event.title());
        payload.put("fileName", event.fileName());
        payload.put("mimeType", event.mimeType());
        payload.put("fileSizeBytes", event.fileSizeBytes());
        payload.put("rawBucket", event.rawBucket());
        payload.put("rawObjectKey", event.rawObjectKey());

        String correlationId = (event.correlationId() != null && !event.correlationId().isBlank())
                ? event.correlationId()
                : UUID.randomUUID().toString();

        OutboxEventEntity outboxEvent = OutboxEventEntity.builder()
                .eventId(UUID.randomUUID())
                .exchangeName(RabbitTopologyConfig.MEDIA_LIFECYCLE_EXCHANGE)
                .routingKey(RabbitTopologyConfig.MEDIA_UPLOADED_ROUTING_KEY)
                .eventType(EVENT_TYPE_MEDIA_UPLOADED)
                .schemaVersion(SCHEMA_VERSION_V1)
                .aggregateId(event.mediaId())
                .correlationId(correlationId)
                .payload(payload)
                .build();

        outboxEventRepository.save(outboxEvent);
    }

    @Override
    public void mediaDeleted(MediaDeletedEvent event) {
        log.info(
                "Media deleted locally; no outbox event published because Library owns MEDIA_DELETED mediaId={} groupId={}",
                event.mediaId(),
                event.groupId());
    }

    private static String uuidToString(UUID value) {
        return value != null ? value.toString() : null;
    }
}
