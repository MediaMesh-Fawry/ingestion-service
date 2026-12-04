package com.mediamesh.ingestion.messaging;

import com.mediamesh.ingestion.common.config.OutboxProperties;
import com.mediamesh.ingestion.messaging.persistence.OutboxEventEntity;
import com.mediamesh.ingestion.messaging.persistence.OutboxEventRepository;
import com.rabbitmq.client.AlreadyClosedException;
import java.net.ConnectException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.AmqpConnectException;
import org.springframework.amqp.AmqpIOException;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageDeliveryMode;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.core.ReturnedMessage;
import org.springframework.amqp.rabbit.connection.CorrelationData;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.databind.ObjectMapper;

/**
 * Polls {@code outbox_events} using {@code FOR UPDATE SKIP LOCKED} and
 * publishes raw JSON
 * {@link EventEnvelope} messages to RabbitMQ with publisher confirms and return
 * detection.
 */
@Slf4j
@Component
@RequiredArgsConstructor
@EnableConfigurationProperties(OutboxProperties.class)
public class OutboxRelayWorker {

    private static final int MAX_ERROR_LENGTH = 1000;

    private final OutboxEventRepository outboxEventRepository;
    private final RabbitTemplate rabbitTemplate;
    private final ObjectMapper objectMapper;
    private final TransactionTemplate transactionTemplate;
    private final OutboxProperties properties;

    @Scheduled(fixedDelayString = "${storage.outbox.poll-interval:1s}")
    public void relayScheduled() {
        if (!properties.enabled()) {
            return;
        }
        relayPendingBatch();
    }

    /**
     * Claims a batch of due outbox events under {@code FOR UPDATE SKIP LOCKED},
     * publishes each
     * message with correlated confirms, and marks success or records failure with
     * backoff.
     * Broker connectivity outages abort the batch without consuming attempt
     * budgets.
     *
     * @return number of events confirmed and marked published
     */
    public int relayPendingBatch() {
        return transactionTemplate.execute(status -> {
            Instant now = Instant.now();
            List<OutboxEventEntity> claimed = outboxEventRepository.claimDueEvents(
                    now, properties.batchSize());
            if (claimed == null || claimed.isEmpty()) {
                return 0;
            }

            int succeeded = 0;
            for (OutboxEventEntity event : claimed) {
                try {
                    if (publishEvent(event)) {
                        outboxEventRepository.markPublished(event.getEventId(), Instant.now());
                        succeeded++;
                    }
                } catch (InterruptedException ex) {
                    Thread.currentThread().interrupt();
                    log.warn("Outbox relay interrupted while publishing eventId={}", event.getEventId(), ex);
                    break;
                } catch (Exception ex) {
                    if (isBrokerUnavailable(ex)) {
                        log.warn(
                                "RabbitMQ broker unavailable; deferring remaining outbox batch without incrementing attempts (eventId={})",
                                event.getEventId(),
                                ex);
                        break;
                    }
                    recordFailure(event, ex);
                }
            }
            return succeeded;
        });
    }

    private boolean publishEvent(OutboxEventEntity event) throws Exception {
        EventEnvelope envelope = new EventEnvelope(
                event.getEventId(),
                event.getEventType(),
                event.getSchemaVersion(),
                event.getCreatedAt(),
                event.getCorrelationId(),
                EventEnvelope.PRODUCER,
                event.getPayload());

        byte[] body = objectMapper.writeValueAsBytes(envelope);

        MessageProperties messageProperties = new MessageProperties();
        messageProperties.setContentType(MessageProperties.CONTENT_TYPE_JSON);
        messageProperties.setContentEncoding(StandardCharsets.UTF_8.name());
        messageProperties.setDeliveryMode(MessageDeliveryMode.PERSISTENT);
        messageProperties.setMessageId(event.getEventId().toString());
        messageProperties.setCorrelationId(event.getCorrelationId());

        Message message = new Message(body, messageProperties);
        CorrelationData correlationData = new CorrelationData(event.getEventId().toString());

        rabbitTemplate.send(event.getExchangeName(), event.getRoutingKey(), message, correlationData);

        CorrelationData.Confirm confirm = correlationData
                .getFuture()
                .get(properties.confirmTimeout().toMillis(), TimeUnit.MILLISECONDS);

        ReturnedMessage returned = correlationData.getReturned();
        if (returned != null) {
            String reason = String.format(
                    "Message returned by broker: replyCode=%d replyText=%s exchange=%s routingKey=%s",
                    returned.getReplyCode(),
                    returned.getReplyText(),
                    returned.getExchange(),
                    returned.getRoutingKey());
            log.warn(
                    "Outbox publish returned eventId={} eventType={} reason={}",
                    event.getEventId(),
                    event.getEventType(),
                    reason);
            recordFailureMessage(event, reason);
            return false;
        }

        if (!confirm.ack()) {
            String reason = "Broker nack: " + confirm.reason();
            log.warn(
                    "Outbox publish nacked eventId={} eventType={} reason={}",
                    event.getEventId(),
                    event.getEventType(),
                    reason);
            recordFailureMessage(event, reason);
            return false;
        }

        return true;
    }

    private void recordFailure(OutboxEventEntity event, Exception ex) {
        log.warn(
                "Outbox publish failed eventId={} eventType={} exchange={} routingKey={} attempt={}",
                event.getEventId(),
                event.getEventType(),
                event.getExchangeName(),
                event.getRoutingKey(),
                event.getAttempts() + 1,
                ex);
        String error = ex.getMessage() != null && !ex.getMessage().isBlank()
                ? ex.getClass().getSimpleName() + ": " + ex.getMessage()
                : ex.getClass().getName();
        recordFailureMessage(event, error);
    }

    private void recordFailureMessage(OutboxEventEntity event, String error) {
        int nextAttempts = event.getAttempts() + 1;
        Instant nextRetryAt = Instant.now().plus(computeBackoff(nextAttempts));
        outboxEventRepository.recordFailure(
                event.getEventId(), truncateError(error), nextRetryAt, properties.maxAttempts());
    }

    private Duration computeBackoff(int attempts) {
        long multiplier = 1L << Math.min(Math.max(attempts - 1, 0), 10);
        Duration candidate = properties.baseBackoff().multipliedBy(multiplier);
        return candidate.compareTo(properties.maxBackoff()) > 0 ? properties.maxBackoff() : candidate;
    }

    private static boolean isBrokerUnavailable(Throwable ex) {
        Throwable current = ex;
        while (current != null) {
            if (current instanceof AmqpConnectException
                    || current instanceof AmqpIOException
                    || current instanceof ConnectException
                    || current instanceof AlreadyClosedException
                    || current instanceof TimeoutException) {
                return true;
            }
            current = current.getCause();
        }
        return false;
    }

    private static String truncateError(String error) {
        if (error == null) {
            return "Unknown error";
        }
        return error.length() <= MAX_ERROR_LENGTH ? error : error.substring(0, MAX_ERROR_LENGTH);
    }
}
