package com.mediamesh.ingestion.features.uploads.presign;

import com.mediamesh.ingestion.common.exception.ApiException;
import com.mediamesh.ingestion.common.config.S3Properties;
import java.util.Collections;
import java.util.UUID;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Component;

/**
 * Distributed Redis-backed in-flight concurrency limiter for presign requests
 * per upload.
 * Uses atomic Lua scripts to avoid increment/delete races and sets a safety TTL
 * on each acquire.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class PresignInflightLimiter {

    static final String KEY_PREFIX = "ingestion:presign:inflight:";

    static final DefaultRedisScript<Long> ACQUIRE_SCRIPT = new DefaultRedisScript<>(
            "local current = tonumber(redis.call('GET', KEYS[1]) or '0') "
                    + "if current >= tonumber(ARGV[1]) then return 0 end "
                    + "local nextVal = redis.call('INCR', KEYS[1]) "
                    + "redis.call('PEXPIRE', KEYS[1], tonumber(ARGV[2])) "
                    + "return nextVal",
            Long.class);

    static final DefaultRedisScript<Long> RELEASE_SCRIPT = new DefaultRedisScript<>(
            "local current = tonumber(redis.call('GET', KEYS[1]) or '0') "
                    + "if current <= 1 then "
                    + "redis.call('DEL', KEYS[1]) "
                    + "return 0 end "
                    + "return redis.call('DECR', KEYS[1])",
            Long.class);

    private final StringRedisTemplate redisTemplate;
    private final S3Properties s3Properties;

    /**
     * Atomically acquires an in-flight presign slot for {@code uploadId} if under
     * {@code maxInflight}.
     * Fails closed with 503 if Redis is unavailable.
     *
     * @return {@code true} if a slot was acquired, {@code false} if the limit was
     *         reached
     */
    public boolean acquire(UUID uploadId, int maxInflight) {
        String key = KEY_PREFIX + uploadId;
        long ttlMillis = Math.max(1L, s3Properties.presignInflightTtl().toMillis());
        try {
            Long result = redisTemplate.execute(
                    ACQUIRE_SCRIPT,
                    Collections.singletonList(key),
                    String.valueOf(maxInflight),
                    String.valueOf(ttlMillis));
            return result != null && result > 0L;
        } catch (DataAccessException ex) {
            log.error("Redis unavailable while acquiring presign inflight slot uploadId={}", uploadId, ex);
            throw ApiException.storageUnavailable("Presign concurrency limiter is temporarily unavailable", ex);
        }
    }

    /**
     * Atomically releases an in-flight presign slot for {@code uploadId}, deleting
     * the key at zero.
     * Suppresses Redis errors since the key TTL guarantees eventual cleanup.
     */
    public void release(UUID uploadId) {
        String key = KEY_PREFIX + uploadId;
        try {
            redisTemplate.execute(RELEASE_SCRIPT, Collections.singletonList(key));
        } catch (DataAccessException ex) {
            log.warn("Failed to release presign inflight slot uploadId={}; relying on TTL expiry", uploadId, ex);
        }
    }
}
