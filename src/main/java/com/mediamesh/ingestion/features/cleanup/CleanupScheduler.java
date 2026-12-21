package com.mediamesh.ingestion.features.cleanup;

import lombok.RequiredArgsConstructor;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.scheduling.annotation.Scheduled;

/**
 * Triggers {@link CleanupWorker#runAll()} when {@code storage.cleanup.enabled=true}.
 */
@Configuration
@EnableScheduling
@RequiredArgsConstructor
@ConditionalOnProperty(name = "storage.cleanup.enabled", havingValue = "true", matchIfMissing = true)
public class CleanupScheduler {

    private final CleanupWorker cleanupWorker;

    @Scheduled(fixedDelayString = "${storage.cleanup.poll-interval:30s}")
    public void run() {
        cleanupWorker.runAll();
    }
}
