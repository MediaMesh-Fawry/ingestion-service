package com.mediamesh.ingestion.messaging;

import lombok.RequiredArgsConstructor;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.scheduling.annotation.Scheduled;

/**
 * Triggers {@link OutboxRelayWorker#relayPendingBatch()} when {@code storage.outbox.enabled=true}.
 */
@Configuration
@EnableScheduling
@RequiredArgsConstructor
@ConditionalOnProperty(name = "storage.outbox.enabled", havingValue = "true", matchIfMissing = true)
public class OutboxRelayScheduler {

    private final OutboxRelayWorker outboxRelayWorker;

    @Scheduled(fixedDelayString = "${storage.outbox.poll-interval:1s}")
    public void run() {
        outboxRelayWorker.relayPendingBatch();
    }
}
