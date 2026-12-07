package com.mediamesh.ingestion.messaging;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

import com.mediamesh.ingestion.common.config.RabbitTopologyConfig;
import com.mediamesh.ingestion.messaging.EventPublisher.MediaUploadedEvent;
import com.mediamesh.ingestion.messaging.persistence.OutboxEventEntity;
import com.mediamesh.ingestion.messaging.persistence.OutboxEventRepository;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

class OutboxEventPublisherTest {

    private final OutboxEventRepository outboxEventRepository = mock(OutboxEventRepository.class);
    private final ObjectMapper objectMapper = JsonMapper.builder().build();
    private final OutboxEventPublisher publisher = new OutboxEventPublisher(outboxEventRepository, objectMapper);

    @Test
    void mediaUploadedSerializesOriginalFileNameAndContractFields() {
        UUID mediaId = UUID.randomUUID();
        UUID groupId = UUID.randomUUID();
        UUID libraryId = UUID.randomUUID();
        UUID userId = UUID.randomUUID();

        publisher.mediaUploaded(new MediaUploadedEvent(
                mediaId,
                groupId,
                libraryId,
                userId,
                "My Clip",
                "clip.mp4",
                "video/mp4",
                123_456L,
                "mediamesh-raw",
                "raw/" + groupId + "/" + mediaId,
                "etag-1",
                "corr-123"));

        ArgumentCaptor<OutboxEventEntity> captor = ArgumentCaptor.forClass(OutboxEventEntity.class);
        verify(outboxEventRepository).save(captor.capture());

        OutboxEventEntity saved = captor.getValue();
        assertThat(saved.getEventType()).isEqualTo(OutboxEventPublisher.EVENT_TYPE_MEDIA_UPLOADED);
        assertThat(saved.getExchangeName()).isEqualTo(RabbitTopologyConfig.MEDIA_LIFECYCLE_EXCHANGE);
        assertThat(saved.getRoutingKey()).isEqualTo(RabbitTopologyConfig.MEDIA_UPLOADED_ROUTING_KEY);
        assertThat(saved.getAggregateId()).isEqualTo(mediaId);
        assertThat(saved.getCorrelationId()).isEqualTo("corr-123");

        JsonNode payload = saved.getPayload();
        assertThat(payload.get("mediaId").asString()).isEqualTo(mediaId.toString());
        assertThat(payload.get("groupId").asString()).isEqualTo(groupId.toString());
        assertThat(payload.get("libraryId").asString()).isEqualTo(libraryId.toString());
        assertThat(payload.get("uploadedByUserId").asString()).isEqualTo(userId.toString());
        assertThat(payload.get("title").asString()).isEqualTo("My Clip");
        assertThat(payload.get("originalFileName").asString()).isEqualTo("clip.mp4");
        assertThat(payload.has("fileName")).isFalse();
        assertThat(payload.get("mimeType").asString()).isEqualTo("video/mp4");
        assertThat(payload.get("fileSizeBytes").asLong()).isEqualTo(123_456L);
        assertThat(payload.get("rawBucket").asString()).isEqualTo("mediamesh-raw");
        assertThat(payload.get("rawObjectKey").asString()).isEqualTo("raw/" + groupId + "/" + mediaId);
        assertThat(payload.get("etag").asString()).isEqualTo("etag-1");
    }
}
