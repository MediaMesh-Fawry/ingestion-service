package com.mediamesh.ingestion.common.config;

import com.mediamesh.ingestion.messaging.OutboxRelayWorker;
import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * Configuration properties for {@link OutboxRelayWorker}.
 */
@ConfigurationProperties(prefix = "storage.outbox")
public record OutboxProperties(
        @DefaultValue("true") boolean enabled,
        @DefaultValue("1s") Duration pollInterval,
        @DefaultValue("50") int batchSize,
        @DefaultValue("10") int maxAttempts,
        @DefaultValue("5s") Duration confirmTimeout,
        @DefaultValue("2s") Duration baseBackoff,
        @DefaultValue("60s") Duration maxBackoff) {}
