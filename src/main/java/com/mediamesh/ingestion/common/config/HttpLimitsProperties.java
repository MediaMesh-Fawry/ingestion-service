package com.mediamesh.ingestion.common.config;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;
import org.springframework.util.unit.DataSize;

/**
 * Limits applied to inbound HTTP requests before they reach controllers.
 */
@ConfigurationProperties(prefix = "ingestion.http")
public record HttpLimitsProperties(@DefaultValue("64KB") DataSize maxRequestBodySize) {}
