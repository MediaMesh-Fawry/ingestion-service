package com.mediamesh.ingestion.messaging;

import com.mediamesh.ingestion.common.config.RabbitTopologyConfig;
import com.mediamesh.ingestion.messaging.handlers.MediaLifecycleEventHandler;
import com.mediamesh.ingestion.messaging.persistence.ProcessedEventRepository;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.Function;
import java.util.stream.Collectors;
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
 * Idempotent RabbitMQ consumer for {@code media.lifecycle} events, dispatching
 * each event type to its {@link MediaLifecycleEventHandler} inside a single DB
 * 
 *
 *
 * transaction.
 */
@Slf4j
@Component
public class MediaLifecycleConsumer {

    private final ObjectMapper objectMapper;
    private final TransactionTemplate transactionTemplate;
    private final ProcessedEventRepository processedEventRepository;
    private final Map<String, MediaLifecycleEventHandler> handlers;

    public MediaLifecycleConsumer(
            ObjectMapper objectMapper,
            TransactionTemplate transactionTemplate,
            ProcessedEventRepository processedEventRepository,
            List<MediaLifecycleEventHandler> handlerList) {
        this.objectMapper = objectMapper;
        this.transactionTemplate = transactionTemplate;
        this.processedEventRepository = processedEventRepository;
        this.handlers = handlerList.stream()
                .collect(Collectors.toUnmodifiableMap(
                        MediaLifecycleEventHandler::eventType,
                        Function.identity()));
    }

    @RabbitListener(queues = RabbitTopologyConfig.MEDIA_LIFECYCLE_QUEUE)
    public void onMessage(Message message) {
        ParsedEnvelope envelope = parseEnvelope(message);

        transactionTemplate.executeWithoutResult(status -> {
            if (processedEventRepository.insertIgnore(envelope.eventId(), envelope.eventType()) == 0) {
                log.debug(
                        "Ignoring duplicate media lifecycle eventId={} eventType={}",
                        envelope.eventId(),
                        envelope.eventType());
                return;
            }

            MediaLifecycleEventHandler handler = handlers.get(envelope.eventType());
            if (handler == null) {
                log.warn(
                        "Ignoring unknown media lifecycle eventType={} eventId={}",
                        envelope.eventType(),
                        envelope.eventId());
                return;
            }

            handler.handle(envelope.payload());
        });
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

        UUID eventId = EventPayloadReader.requireUuid(root, "eventId");
        String eventType = EventPayloadReader.requireText(root, "eventType");
        JsonNode payload = EventPayloadReader.requireObject(root, "payload");
        return new ParsedEnvelope(eventId, eventType, payload);
    
    }



    private record ParsedEnvelope(UUID eventId, String eventType, JsonNode payload) {
    }
}
