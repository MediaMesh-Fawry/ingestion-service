package com.mediamesh.ingestion.storage.idempotency;

import com.mediamesh.ingestion.common.exception.ApiException;
import com.mediamesh.ingestion.common.exception.ErrorCode;
import com.mediamesh.ingestion.common.config.IdempotencyProperties;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Collections;
import java.util.HexFormat;
import java.util.UUID;
import java.util.function.Predicate;
import java.util.function.Supplier;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Service;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.JavaType;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.SerializationFeature;

/**
 * Redis-backed deduplication engine for {@code Idempotency-Key} requests,
 * backing the {@link Idempotent} / {@link IdempotencyAspect} AOP layer.
 * Scopes keys by {@code (operation, userId, idempotencyKey)}, verifies request
 * payload fingerprints, guards concurrent duplicates with an owner-verified
 * in-flight lock, and fails closed with 503 if Redis is unavailable before
 * action execution when an idempotency key is supplied.
 */
@Slf4j
@Service
@RequiredArgsConstructor
@EnableConfigurationProperties(IdempotencyProperties.class)
public class IdempotencyService {

    private static final String KEY_PREFIX = "ingestion:idempotency:";
    private static final String STATE_IN_PROGRESS = "IN_PROGRESS";
    private static final String STATE_COMPLETED = "COMPLETED";

    private static final DefaultRedisScript<Long> RELEASE_LOCK_IF_OWNED_SCRIPT = new DefaultRedisScript<>(
            "if redis.call('GET', KEYS[1]) == ARGV[1] then return redis.call('DEL', KEYS[1]) end return 0",
            Long.class);

    private static final DefaultRedisScript<Long> COMPLETE_IF_OWNED_SCRIPT = new DefaultRedisScript<>(
            "if redis.call('GET', KEYS[1]) == ARGV[1] then "
                    + "redis.call('SET', KEYS[1], ARGV[2], 'PX', tonumber(ARGV[3])) "
                    + "return 1 end return 0",
            Long.class);

    private final StringRedisTemplate redisTemplate;
    private final ObjectMapper objectMapper;
    private final IdempotencyProperties properties;

    /**
     * Executes {@code action} with idempotency deduplication when
     * {@code idempotencyKey} is non-blank.
     */
    public <T> T execute(
            String operation,
            UUID userId,
            String idempotencyKey,
            Object requestPayload,
            Class<T> responseType,
            Supplier<T> action) {
        return execute(
                operation,
                userId,
                idempotencyKey,
                requestPayload,
                objectMapper.constructType(responseType),
                result -> true,
                action);
    }

    /**
     * Executes {@code action} with idempotency deduplication, supporting generic
     * {@link JavaType} response deserialization and conditional caching via
     * {@code shouldCache}.
     */
    public <T> T execute(
            String operation,
            UUID userId,
            String idempotencyKey,
            Object requestPayload,
            JavaType responseType,
            Predicate<T> shouldCache,
            Supplier<T> action) { // lazy execution of action.
        if (operation == null || operation.isBlank()) {
            throw new IllegalArgumentException("operation must not be blank");
        }

        if (idempotencyKey == null || idempotencyKey.isBlank()) {
            log.debug("No Idempotency-Key provided; executing action without deduplication");
            return action.get();
        }

        String normalizedKey = normalizeKey(idempotencyKey);
        String keyHash = sha256Hex(normalizedKey).substring(0, 12);
        String redisKey = KEY_PREFIX + operation + ":" + userId + ":" + normalizedKey;
        String fingerprint = computeFingerprint(operation, requestPayload);
        String lockToken = UUID.randomUUID().toString();
        String inProgressRecord = serializeRecord(
                new IdempotencyRecord(STATE_IN_PROGRESS, fingerprint, null, lockToken));

        if (!acquireLock(redisKey, inProgressRecord)) {
            return handleExistingRecord(redisKey, operation, userId, keyHash, fingerprint, responseType);
        }

        T result;
        try {
            result = action.get();
        } catch (RuntimeException | Error ex) {
            releaseLockIfOwned(redisKey, inProgressRecord, operation, userId, keyHash);
            throw ex;
        }

        if (!shouldCache.test(result)) {
            releaseLockIfOwned(redisKey, inProgressRecord, operation, userId, keyHash);
            return result;
        }

        try {
            String responseJson = objectMapper.writeValueAsString(result);
            String completedRecord = serializeRecord(
                    new IdempotencyRecord(STATE_COMPLETED, fingerprint, responseJson, null));
            Long updated = redisTemplate.execute(
                    COMPLETE_IF_OWNED_SCRIPT,
                    Collections.singletonList(redisKey),
                    inProgressRecord,
                    completedRecord,
                    String.valueOf(properties.ttl().toMillis()));
            if (!Long.valueOf(1L).equals(updated)) {
                log.warn(
                        "Idempotency lock expired or was superseded before completion; skipping cache write "
                                + "(operation={}, userId={}, keyHash={})",
                        operation,
                        userId,
                        keyHash);
            }
        } catch (DataAccessException | JacksonException ex) {
            log.error(
                    "Failed to persist completed idempotency response after action succeeded; returning result "
                            + "(operation={}, userId={}, keyHash={})",
                    operation,
                    userId,
                    keyHash,
                    ex);
        }

        return result;
    }

    /**
     * Normalizes the idempotency key by trimming whitespace and validating its
     * length.
     *
     * @param idempotencyKey the idempotency key to normalize
     * @return the normalized idempotency key
     */
    private String normalizeKey(String idempotencyKey) {
        String normalizedKey = idempotencyKey.trim();
        if (normalizedKey.length() > properties.maxKeyLength()) { // redis max key safety limit, including prefix and
                                                                  // userId
            throw new ApiException(
                    ErrorCode.VALIDATION_ERROR,
                    "Idempotency-Key exceeds maximum length of " + properties.maxKeyLength());
        }
        return normalizedKey;
    }

    private boolean acquireLock(String redisKey, String inProgressRecord) {
        try {
            return Boolean.TRUE.equals(
                    redisTemplate.opsForValue().setIfAbsent(redisKey, inProgressRecord, properties.lockTtl()));
        } catch (DataAccessException ex) {
            throw ApiException.storageUnavailable("Idempotency store is unavailable", ex);
        }
    }

    private <T> T handleExistingRecord(
            String redisKey,
            String operation,
            UUID userId,
            String keyHash,
            String fingerprint,
            JavaType responseType) {
        String existingRaw;
        try {
            existingRaw = redisTemplate.opsForValue().get(redisKey);
        } catch (DataAccessException ex) { // redis is unavailable; fail closed to avoid duplicate processing
            throw ApiException.storageUnavailable("Idempotency store is unavailable", ex);
        }

        if (existingRaw == null) {
            // Key expired between setIfAbsent and get; ask client to retry cleanly.
            throw ApiException.conflict("Request with this Idempotency-Key is currently transitioning; please retry");
        }

        IdempotencyRecord record = deserializeRecord(existingRaw);
        if (!fingerprint.equals(record.fingerprint())) {
            throw ApiException.idempotencyKeyReused(
                    "Idempotency-Key was already used with a different request payload");
        }

        if (STATE_IN_PROGRESS.equals(record.state())) {
            throw ApiException.conflict("A request with this Idempotency-Key is already in progress");
        }

        if (STATE_COMPLETED.equals(record.state()) && record.responseJson() != null) { // replay cached response
            try {
                log.debug(
                        "Replaying cached idempotent response (operation={}, userId={}, keyHash={})",
                        operation,
                        userId,
                        keyHash);
                return objectMapper.readValue(record.responseJson(), responseType);
            } catch (JacksonException ex) {
                throw new IllegalStateException("Failed to deserialize cached idempotency response", ex);
            }
        }

        throw ApiException.conflict("Invalid idempotency state for key");
    }

    private void releaseLockIfOwned(
            String redisKey, String expectedRecord, String operation, UUID userId, String keyHash) {
        try {
            redisTemplate.execute(
                    RELEASE_LOCK_IF_OWNED_SCRIPT,
                    Collections.singletonList(redisKey),
                    expectedRecord);
        } catch (DataAccessException ex) {
            log.warn(
                    "Failed to release in-flight idempotency lock (operation={}, userId={}, keyHash={})",
                    operation,
                    userId,
                    keyHash,
                    ex);
        }
    }

    private String computeFingerprint(String operation, Object requestPayload) {
        try {
            String payloadJson = requestPayload == null
                    ? ""
                    : objectMapper
                            .writer()
                            .with(SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS)
                            .writeValueAsString(requestPayload);
            return sha256Hex(operation + ":" + payloadJson);
        } catch (JacksonException ex) {
            throw new IllegalStateException("Failed to compute request fingerprint", ex);
        }
    }

    private static String sha256Hex(String value) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            byte[] hash = digest.digest(value.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(hash);
        } catch (NoSuchAlgorithmException ex) {
            throw new IllegalStateException("SHA-256 algorithm is unavailable", ex);
        }
    }

    private String serializeRecord(IdempotencyRecord record) {
        try {
            return objectMapper.writeValueAsString(record);
        } catch (JacksonException ex) {
            throw new IllegalStateException("Failed to serialize idempotency record", ex);
        }
    }

    private IdempotencyRecord deserializeRecord(String raw) {
        try {
            return objectMapper.readValue(raw, IdempotencyRecord.class);
        } catch (JacksonException ex) {
            throw new IllegalStateException("Failed to deserialize idempotency record", ex);
        }
    }

    private record IdempotencyRecord(String state, String fingerprint, String responseJson, String lockToken) {
    }
}
