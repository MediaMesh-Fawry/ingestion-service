package com.mediamesh.ingestion.common.config;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * Configuration properties for per-group storage quota defaults.
 */
@ConfigurationProperties(prefix = "storage.quota")
public record QuotaProperties(@DefaultValue("10737418240") long defaultBytes) {

    public QuotaProperties {
        if (defaultBytes < 0) {
            throw new IllegalArgumentException("storage.quota.default-bytes must be >= 0");
        }
    }
}
