package com.mediamesh.ingestion.messaging;

import com.mediamesh.ingestion.common.config.RabbitTopologyConfig;
import com.mediamesh.ingestion.messaging.EventEnvelopeParser.ParsedEvent;
import com.mediamesh.ingestion.messaging.handlers.LibraryEventHandler;
import com.mediamesh.ingestion.messaging.persistence.ProcessedEventRepository;
import java.time.Instant;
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
 * Idempotent RabbitMQ consumer for {@code library.events}, dispatching each
 * event type to its {@link LibraryEventHandler} inside a single DB transaction.
 */
@Slf4j
@Component
public class LibraryEventConsumer {

    private final EventEnvelopeParser envelopeParser;
    private final TransactionTemplate transactionTemplate;
    private final ProcessedEventRepository processedEventRepository;
    private final Map<String, LibraryEventHandler> handlers;

    public LibraryEventConsumer(
            EventEnvelopeParser envelopeParser,
            TransactionTemplate transactionTemplate,
            ProcessedEventRepository processedEventRepository,
            List<LibraryEventHandler> handlerList) {
        this.envelopeParser = envelopeParser;
        this.transactionTemplate = transactionTemplate;
        this.processedEventRepository = processedEventRepository;
        this.handlers = handlerList.stream()
                .collect(Collectors.toUnmodifiableMap(
                        LibraryEventHandler::eventType,
                        Function.identity()));
    }

    @RabbitListener(queues = RabbitTopologyConfig.LIBRARY_EVENTS_QUEUE)
    public void onMessage(Message message) {
        ParsedEvent event = envelopeParser.parse(message);

        transactionTemplate.executeWithoutResult(status -> {
            Instant now = Instant.now();
            if (processedEventRepository.insertIgnore(event.eventId(), event.eventType()) == 0) {
                log.debug(
                        "Ignoring duplicate library eventId={} eventType={}",
                        event.eventId(),
                        event.eventType());
                return;
            }

            LibraryEventHandler handler = handlers.get(event.eventType());
            if (handler == null) {
                log.debug(
                        "Ignoring unhandled library eventType={} eventId={}",
                        event.eventType(),
                        event.eventId());
                return;
            }

            handler.handle(event, now);
        });
    }
}
