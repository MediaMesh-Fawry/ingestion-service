package com.mediamesh.ingestion.messaging;

import com.mediamesh.ingestion.common.config.RabbitTopologyConfig;
import com.mediamesh.ingestion.messaging.EventEnvelopeParser.ParsedEvent;
import com.mediamesh.ingestion.messaging.handlers.MediaLifecycleEventHandler;
import com.mediamesh.ingestion.messaging.persistence.ProcessedEventRepository;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Collectors;
import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Idempotent RabbitMQ consumer for {@code media.lifecycle} events, dispatching
 * each event type to its {@link MediaLifecycleEventHandler} inside a single DB
 * transaction.
 */
@Slf4j
@Component
public class MediaLifecycleConsumer {

    private final EventEnvelopeParser envelopeParser;
    private final TransactionTemplate transactionTemplate;
    private final ProcessedEventRepository processedEventRepository;
    private final Map<String, MediaLifecycleEventHandler> handlers;

    public MediaLifecycleConsumer(
            EventEnvelopeParser envelopeParser,
            TransactionTemplate transactionTemplate,
            ProcessedEventRepository processedEventRepository,
            List<MediaLifecycleEventHandler> handlerList) {
        this.envelopeParser = envelopeParser;
        this.transactionTemplate = transactionTemplate;
        this.processedEventRepository = processedEventRepository;
        this.handlers = handlerList.stream()
                .collect(Collectors.toUnmodifiableMap(
                        MediaLifecycleEventHandler::eventType,
                        Function.identity()));
    }

    @RabbitListener(queues = RabbitTopologyConfig.MEDIA_LIFECYCLE_QUEUE)
    public void onMessage(Message message) {
        ParsedEvent event = envelopeParser.parse(message);

        transactionTemplate.executeWithoutResult(status -> {
            if (processedEventRepository.insertIgnore(event.eventId(), event.eventType()) == 0) {
                log.debug(
                        "Ignoring duplicate media lifecycle eventId={} eventType={}",
                        event.eventId(),
                        event.eventType());
                return;
            }

            MediaLifecycleEventHandler handler = handlers.get(event.eventType());
            if (handler == null) {
                log.warn(
                        "Ignoring unknown media lifecycle eventType={} eventId={}",
                        event.eventType(),
                        event.eventId());
                return;
            }

            handler.handle(event.payload());
        });
    }
}
