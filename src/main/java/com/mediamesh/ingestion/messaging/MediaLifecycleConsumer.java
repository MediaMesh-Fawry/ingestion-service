package com.mediamesh.ingestion.messaging;

import com.mediamesh.ingestion.common.config.RabbitTopologyConfig;
import com.mediamesh.ingestion.messaging.persistence.ProcessedEventRepository;
import java.nio.charset.StandardCharsets;
import java.util.UUID;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.AmqpRejectAndDontRequeueException;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

/**
 * Idempotent RabbitMQ consumer for {@code media.lifecycle} events with strict
 * envelope
 * validation and {@code processed_events} deduplication.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class MediaLifecycleConsumer {

    private final ObjectMapper objectMapper;
    private final TransactionTemplate transactionTemplate;
    private final ProcessedEventRepository processedEventRepository;

    @RabbitListener(queues = RabbitTopologyConfig.MEDIA_LIFECYCLE_QUEUE)
    public void onMessage(Message message) {
        ParsedEnvelope envelope = parseEnvelope(message);

        transactionTemplate.executeWithoutResult(status -> {
            if (processedEventRepository.insertIgnore(envelope.eventId(), envelope.eventType()) == 0) { // insert
                                                                                                        // failed,
                                                                                                        // already
                                                                                                        // processed
                log.debug(
                        "Ignoring duplicate media lifecycle eventId={} eventType={}",
                        envelope.eventId(),
                        envelope.eventType());
                return;
            }

            switch (envelope.eventType()) {
                case "MEDIA_DELETED" -> handleMediaDeleted(envelope.eventId(), envelope.payload());
                case "TRANSCODING_COMPLETED" -> handleTranscodingCompleted(envelope.eventId(), envelope.payload());
                default -> log.warn(
                        "Ignoring unknown media lifecycle eventType={} eventId={}",
                        envelope.eventType(),
                        envelope.eventId());
            }
        });
    }

    private void handleMediaDeleted(UUID eventId, JsonNode payload) {
        UUID mediaId = requireUuid(payload, "mediaId");
        UUID groupId = requireUuid(payload, "groupId");
        // TODO: Implement media deletion tombstone + S3 cleanup cascade.
        log.info("Recorded MEDIA_DELETED eventId={} mediaId={} groupId={}", eventId, mediaId, groupId);
    }

    private void handleTranscodingCompleted(UUID eventId, JsonNode payload) {
        UUID mediaId = requireUuid(payload, "mediaId");
        UUID groupId = requireUuid(payload, "groupId");
        int attempt = requirePositiveInt(payload, "attempt");
        // TODO: Implement transcoding output accounting and superseded-attempt
        // cleanup.
        log.info(
                "Recorded TRANSCODING_COMPLETED eventId={} mediaId={} groupId={} attempt={}",
                eventId,
                mediaId,
                groupId,
                attempt);
    }

    private ParsedEnvelope parseEnvelope(Message message) {
        if (message == null || message.getBody() == null || message.getBody().length == 0) {
            throw new AmqpRejectAndDontRequeueException("Empty RabbitMQ message body");
        }
        JsonNode root;
        try {
            root = objectMapper.readTree(new String(message.getBody(), StandardCharsets.UTF_8));
        } catch (JacksonException ex) {
            throw new AmqpRejectAndDontRequeueException("Failed to parse JSON event envelope", ex);
        }
        if (root == null || !root.isObject()) {
            throw new AmqpRejectAndDontRequeueException("Event envelope must be a JSON object");
        }

        UUID eventId = requireUuid(root, "eventId");
        String eventType = requireText(root, "eventType");
        JsonNode payload = requireObject(root, "payload");
        return new ParsedEnvelope(eventId, eventType, payload);
    }

    private static UUID requireUuid(JsonNode node, String field) {
        String text = requireText(node, field);
        try {
            return UUID.fromString(text);
        } catch (IllegalArgumentException ex) {
            throw new AmqpRejectAndDontRequeueException("Invalid UUID for field '" + field + "': " + text, ex);
        }
    }

    private static String requireText(JsonNode node, String field) {
        JsonNode child = node.get(field);
        if (child == null || !child.isString() || child.asString().isBlank()) {
            throw new AmqpRejectAndDontRequeueException("Missing or blank string field '" + field + "'");
        }
        return child.asString().trim();
    }

    private static JsonNode requireObject(JsonNode node, String field) {
        JsonNode child = node.get(field);
        if (child == null || !child.isObject()) {
            throw new AmqpRejectAndDontRequeueException("Missing or non-object field '" + field + "'");
        }
        return child;
    }

    private static int requirePositiveInt(JsonNode node, String field) {
        JsonNode child = node.get(field);
        if (child == null || !child.isIntegralNumber() || !child.canConvertToInt()) {
            throw new AmqpRejectAndDontRequeueException("Missing or invalid integer field '" + field + "'");
        }
        int value = child.asInt();
        if (value < 1) {
            throw new AmqpRejectAndDontRequeueException("Field '" + field + "' must be >= 1, got " + value);
        }
        return value;
    }

    private record ParsedEnvelope(UUID eventId, String eventType, JsonNode payload) {
    }
}
