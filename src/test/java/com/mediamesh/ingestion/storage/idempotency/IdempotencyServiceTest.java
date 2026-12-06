package com.mediamesh.ingestion.storage.idempotency;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.mediamesh.ingestion.common.exception.ApiException;
import com.mediamesh.ingestion.common.exception.ErrorCode;
import com.mediamesh.ingestion.common.config.IdempotencyProperties;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;
import org.springframework.data.redis.core.script.RedisScript;
import tools.jackson.databind.ObjectMapper;

@ExtendWith(MockitoExtension.class)
class IdempotencyServiceTest {

    @Mock
    private StringRedisTemplate redisTemplate;

    @Mock
    private ValueOperations<String, String> valueOperations;

    private ObjectMapper objectMapper;
    private IdempotencyService service;
    private Map<String, String> store;

    @BeforeEach
    void setUp() {
        objectMapper = new ObjectMapper();
        store = new ConcurrentHashMap<>();
        lenient().when(redisTemplate.opsForValue()).thenReturn(valueOperations);
        service = new IdempotencyService(
                redisTemplate,
                objectMapper,
                new IdempotencyProperties(Duration.ofHours(24), Duration.ofSeconds(60), 255));
    }

    @SuppressWarnings("unchecked")
    private void stubInMemoryRedis() {
        lenient()
                .when(valueOperations.setIfAbsent(anyString(), anyString(), any(Duration.class)))
                .thenAnswer(inv -> store.putIfAbsent(inv.getArgument(0), inv.getArgument(1)) == null);
        lenient()
                .when(valueOperations.get(anyString()))
                .thenAnswer(inv -> store.get(inv.getArgument(0)));
        lenient()
                .when(redisTemplate.execute(any(RedisScript.class), anyList(), any(Object[].class)))
                .thenAnswer(inv -> {
                    List<String> keys = inv.getArgument(1);
                    String key = keys.get(0);
                    Object[] args = inv.getArguments();
                    // Varargs in Mockito are expanded into inv.getArguments() starting at index 2
                    int argCount = args.length - 2;
                    if (argCount == 1) {
                        String expected = (String) args[2];
                        return store.remove(key, expected) ? 1L : 0L;
                    }
                    if (argCount == 3) {
                        String expected = (String) args[2];
                        String replacement = (String) args[3];
                        return store.replace(key, expected, replacement) ? 1L : 0L;
                    }
                    return 0L;
                });
    }

    @Test
    void bypassesRedisWhenKeyIsNullOrBlank() {
        AtomicInteger calls = new AtomicInteger();
        String result = execute("upload-init", UUID.randomUUID(), "   ", "req", String.class, () -> {
            calls.incrementAndGet();
            return "ok";
        });

        assertThat(result).isEqualTo("ok");
        assertThat(calls).hasValue(1);
        verify(redisTemplate, never()).opsForValue();
    }

    @Test
    void returns409ConflictWhenInFlightLockExistsWithSameFingerprint() {
        stubInMemoryRedis();
        UUID userId = UUID.randomUUID();

        // Simulate first request in-flight by invoking nested second request inside supplier
        assertThatThrownBy(() -> execute("upload-init", userId, "k1", "payload", String.class, () ->
                execute("upload-init", userId, "k1", "payload", String.class, () -> "should-not-run")))
                .isInstanceOf(ApiException.class)
                .satisfies(ex -> assertThat(((ApiException) ex).getErrorCode()).isEqualTo(ErrorCode.CONFLICT));
    }

    @Test
    void releasesInFlightLockWhenActionThrows() {
        stubInMemoryRedis();
        UUID userId = UUID.randomUUID();
        String redisKey = "ingestion:idempotency:upload-init:" + userId + ":k-fail";

        assertThatThrownBy(() -> execute("upload-init", userId, "k-fail", "payload", String.class, () -> {
            throw new IllegalStateException("boom");
        }))
                .isInstanceOf(IllegalStateException.class);

        assertThat(store).doesNotContainKey(redisKey);
    }

    @Test
    void doesNotDeleteOrOverwriteAnotherCallersLockAfterExpiry() {
        stubInMemoryRedis();
        UUID userId = UUID.randomUUID();
        String redisKey = "ingestion:idempotency:upload-init:" + userId + ":k-race";

        // Case 1: Request A's lock expires and Request B acquires the key; Request A then fails.
        assertThatThrownBy(() -> execute("upload-init", userId, "k-race", "payload", String.class, () -> {
            store.put(redisKey, "{\"state\":\"IN_PROGRESS\",\"fingerprint\":\"fp\",\"lockToken\":\"other-owner\"}");
            throw new IllegalStateException("late failure");
        }))
                .isInstanceOf(IllegalStateException.class);

        assertThat(store.get(redisKey)).contains("other-owner");

        // Case 2: Request A's lock expires and Request B completes; Request A then finishes.
        store.clear();
        String completedByB =
                "{\"state\":\"COMPLETED\",\"fingerprint\":\"fp\",\"responseJson\":\"\\\"from-B\\\"\",\"lockToken\":null}";
        String resultA = execute("upload-init", userId, "k-race", "payload", String.class, () -> {
            store.put(redisKey, completedByB);
            return "from-A";
        });

        assertThat(resultA).isEqualTo("from-A");
        assertThat(store.get(redisKey)).isEqualTo(completedByB);
    }

    @Test
    @SuppressWarnings("unchecked")
    void returnsResultWithoutDeletingLockWhenPostCommitRedisWriteFails() {
        UUID userId = UUID.randomUUID();
        String redisKey = "ingestion:idempotency:upload-init:" + userId + ":k-post-fail";
        when(valueOperations.setIfAbsent(anyString(), anyString(), any(Duration.class))).thenAnswer(inv -> {
            store.put(inv.getArgument(0), inv.getArgument(1));
            return true;
        });
        when(redisTemplate.execute(any(RedisScript.class), anyList(), any(Object[].class)))
                .thenThrow(new DataAccessResourceFailureException("Redis blip after commit"));

        String result = execute("upload-init", userId, "k-post-fail", "payload", String.class, () -> "committed");

        assertThat(result).isEqualTo("committed");
        assertThat(store).containsKey(redisKey);
        verify(redisTemplate, never()).delete(anyString());
    }

    @Test
    void releasesLockAndSkipsCacheWhenShouldCacheReturnsFalse() {
        stubInMemoryRedis();
        UUID userId = UUID.randomUUID();
        String redisKey = "ingestion:idempotency:upload-init:" + userId + ":k-nocache";
        AtomicInteger calls = new AtomicInteger();

        String first = service.execute(
                "upload-init",
                userId,
                "k-nocache",
                "payload",
                objectMapper.constructType(String.class),
                res -> false,
                () -> "attempt-" + calls.incrementAndGet());

        assertThat(first).isEqualTo("attempt-1");
        assertThat(store).doesNotContainKey(redisKey);

        String second = service.execute(
                "upload-init",
                userId,
                "k-nocache",
                "payload",
                objectMapper.constructType(String.class),
                res -> true,
                () -> "attempt-" + calls.incrementAndGet());

        assertThat(second).isEqualTo("attempt-2");
        assertThat(store).containsKey(redisKey);
    }

    @Test
    void computesCanonicalFingerprintRegardlessOfMapInsertionOrder() {
        stubInMemoryRedis();
        UUID userId = UUID.randomUUID();
        AtomicInteger calls = new AtomicInteger();

        Map<String, Object> map1 = new LinkedHashMap<>();
        map1.put("b", 2);
        map1.put("a", 1);

        Map<String, Object> map2 = new LinkedHashMap<>();
        map2.put("a", 1);
        map2.put("b", 2);

        String first = execute("upload-init", userId, "k-map", map1, String.class, () -> "val-" + calls.incrementAndGet());
        String replay = execute("upload-init", userId, "k-map", map2, String.class, () -> "val-" + calls.incrementAndGet());

        assertThat(replay).isEqualTo(first);
        assertThat(calls).hasValue(1);
    }

    @Test
    void rejectsBlankOperation() {
        assertThatThrownBy(() -> execute(" ", UUID.randomUUID(), "k1", "payload", String.class, () -> "ok"))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void failsClosedWith503WhenRedisIsUnavailable() {
        UUID userId = UUID.randomUUID();
        when(valueOperations.setIfAbsent(anyString(), anyString(), any(Duration.class)))
                .thenThrow(new DataAccessResourceFailureException("Redis down"));

        assertThatThrownBy(() -> execute("upload-init", userId, "k-down", "payload", String.class, () -> "ok"))
                .isInstanceOf(ApiException.class)
                .satisfies(ex -> assertThat(((ApiException) ex).getErrorCode())
                        .isEqualTo(ErrorCode.STORAGE_UNAVAILABLE));
    }

    private <T> T execute(
            String operation,
            UUID userId,
            String idempotencyKey,
            Object requestPayload,
            Class<T> responseType,
            Supplier<T> action) {
        return service.execute(
                operation,
                userId,
                idempotencyKey,
                requestPayload,
                objectMapper.constructType(responseType),
                result -> true,
                action);
    }
}
