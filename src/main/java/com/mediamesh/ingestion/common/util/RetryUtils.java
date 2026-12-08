package com.mediamesh.ingestion.common.util;

import java.time.Duration;

/**
 * Shared exponential backoff calculation and error-message formatting helpers
 * for background retry workers.
 */
public final class RetryUtils {

    public static final int MAX_ERROR_LENGTH = 1000;
    private static final int MAX_BACKOFF_SHIFT = 10;

    private RetryUtils() {
    }

    /**
     * Formats an exception as {@code SimpleName: message} (or class name when blank)
     * and truncates it to {@link #MAX_ERROR_LENGTH}.
     */
    public static String formatError(Throwable ex) {
        String raw = ex.getMessage() != null && !ex.getMessage().isBlank()
                ? ex.getClass().getSimpleName() + ": " + ex.getMessage()
                : ex.getClass().getName();
        return truncateError(raw);
    }

    /**
     * Truncates an error message to {@link #MAX_ERROR_LENGTH}.
     */
    public static String truncateError(String error) {
        return error.length() <= MAX_ERROR_LENGTH ? error : error.substring(0, MAX_ERROR_LENGTH);
    }

    /**
     * Computes exponential backoff {@code baseBackoff * 2^min(max(attempts - 1, 0), 10)}
     * capped at {@code maxBackoff}.
     */
    public static Duration computeExponentialBackoff(
            int attempts, Duration baseBackoff, Duration maxBackoff) {
        long multiplier = 1L << Math.min(Math.max(attempts - 1, 0), MAX_BACKOFF_SHIFT);
        Duration candidate = baseBackoff.multipliedBy(multiplier);
        return candidate.compareTo(maxBackoff) > 0 ? maxBackoff : candidate;
    }
}
