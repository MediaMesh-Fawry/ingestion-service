package com.mediamesh.ingestion.messaging;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.reset;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

import com.mediamesh.ingestion.TestcontainersConfiguration;
import com.mediamesh.ingestion.common.config.RabbitTopologyConfig;
import com.mediamesh.ingestion.messaging.persistence.ProcessedEventRepository;
import java.nio.charset.StandardCharsets;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.amqp.core.AmqpAdmin;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;

@SpringBootTest
@ActiveProfiles("test")
@Import(TestcontainersConfiguration.class)
class MediaLifecycleConsumerIntegrationTest {

    @Autowired
    private RabbitTemplate rabbitTemplate;

    @Autowired
    private AmqpAdmin amqpAdmin;

    @MockitoSpyBean
    private ProcessedEventRepository processedEventRepository;

    @BeforeEach
    void setUp() {
        processedEventRepository.deleteAll();
        amqpAdmin.purgeQueue(RabbitTopologyConfig.MEDIA_LIFECYCLE_QUEUE, false);
        amqpAdmin.purgeQueue(RabbitTopologyConfig.MEDIA_LIFECYCLE_DLQ, false);
    }

    @AfterEach
    void tearDown() {
        reset(processedEventRepository);
    }

    @Test
    void deduplicatesDuplicateEventIdViaProcessedEvents() {
        UUID eventId = UUID.randomUUID();
        String json = """
                {
                  "eventId": "%s",
                  "eventType": "MEDIA_DELETED",
                  "schemaVersion": 1,
                  "occurredAt": "2026-12-04T12:00:00Z",
                  "correlationId": "%s",
                  "producer": "library-service",
                  "payload": {
                    "mediaId": "%s",
                    "groupId": "%s"
                  }
                }
                """.formatted(eventId, UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID());

        sendJson(RabbitTopologyConfig.MEDIA_DELETED_ROUTING_KEY, json);
        sendJson(RabbitTopologyConfig.MEDIA_DELETED_ROUTING_KEY, json);

        Awaitility.await().atMost(5, TimeUnit.SECONDS).untilAsserted(() -> {
            assertThat(processedEventRepository.findById(eventId)).isPresent();
            verify(processedEventRepository, times(2)).insertIgnore(eq(eventId), eq("MEDIA_DELETED"));
        });

        assertThat(rabbitTemplate.receive(RabbitTopologyConfig.MEDIA_LIFECYCLE_DLQ, 500)).isNull();
    }

    @Test
    void malformedJsonRoutesToDlq() {
        sendJson(RabbitTopologyConfig.MEDIA_DELETED_ROUTING_KEY, "{not-valid-json");

        Message dlqMessage = rabbitTemplate.receive(RabbitTopologyConfig.MEDIA_LIFECYCLE_DLQ, 10000);
        assertThat(dlqMessage).isNotNull();
        assertThat(new String(dlqMessage.getBody(), StandardCharsets.UTF_8)).isEqualTo("{not-valid-json");
    }

    @Test
    void transientFailureRetriesThreeTimesThenRoutesToDlq() {
        UUID eventId = UUID.randomUUID();
        doThrow(new RuntimeException("transient db outage"))
                .when(processedEventRepository)
                .insertIgnore(eq(eventId), any());

        String json = """
                {
                  "eventId": "%s",
                  "eventType": "TRANSCODING_COMPLETED",
                  "schemaVersion": 1,
                  "occurredAt": "2026-12-04T12:00:00Z",
                  "correlationId": "%s",
                  "producer": "transcoding-service",
                  "payload": {
                    "mediaId": "%s",
                    "groupId": "%s",
                    "attempt": 1
                  }
                }
                """.formatted(eventId, UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID());

        sendJson(RabbitTopologyConfig.TRANSCODING_COMPLETED_ROUTING_KEY, json);

        Message dlqMessage = rabbitTemplate.receive(RabbitTopologyConfig.MEDIA_LIFECYCLE_DLQ, 10000);
        assertThat(dlqMessage).isNotNull();
        verify(processedEventRepository, times(3)).insertIgnore(eq(eventId), eq("TRANSCODING_COMPLETED"));
    }

    private void sendJson(String routingKey, String body) {
        MessageProperties props = new MessageProperties();
        props.setContentType(MessageProperties.CONTENT_TYPE_JSON);
        props.setContentEncoding(StandardCharsets.UTF_8.name());
        rabbitTemplate.send(
                RabbitTopologyConfig.MEDIA_LIFECYCLE_EXCHANGE,
                routingKey,
                new Message(body.getBytes(StandardCharsets.UTF_8), props));
    }
}
