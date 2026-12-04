package com.mediamesh.ingestion.features.uploads.presign;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.mediamesh.ingestion.common.exception.ApiException;
import com.mediamesh.ingestion.common.exception.ErrorCode;
import com.mediamesh.ingestion.common.config.S3Properties;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;

class PresignInflightLimiterTest {

    private final StringRedisTemplate redisTemplate = mock(StringRedisTemplate.class);
    private final S3Properties s3Properties = new S3Properties(
            "http://localhost:9000", null, "us-east-1", "a", "s",
            "mediamesh-raw", "mediamesh-processed", true, true,
            Duration.ofMinutes(20), Duration.ofSeconds(30), Duration.ofHours(24), Duration.ofDays(7),
            5_497_558_138_880L, 65_536);
    private final PresignInflightLimiter limiter = new PresignInflightLimiter(redisTemplate, s3Properties);

    @Test
    @SuppressWarnings("unchecked")
    void acquiresUpToLimitAndReleasesBackToZero() {
        Map<String, Long> store = new HashMap<>();
        when(redisTemplate.execute(any(RedisScript.class), anyList(), any(Object[].class)))
                .thenAnswer(inv -> {
                    RedisScript<Long> script = inv.getArgument(0);
                    List<String> keys = inv.getArgument(1);
                    String key = keys.get(0);
                    if (script == PresignInflightLimiter.ACQUIRE_SCRIPT) {
                        long limit = Long.parseLong((String) inv.getArgument(2));
                        long current = store.getOrDefault(key, 0L);
                        if (current >= limit) {
                            return 0L;
                        }
                        long next = current + 1;
                        store.put(key, next);
                        return next;
                    }
                    long current = store.getOrDefault(key, 0L);
                    if (current <= 1) {
                        store.remove(key);
                        return 0L;
                    }
                    long next = current - 1;
                    store.put(key, next);
                    return next;
                });

        UUID uploadId = UUID.randomUUID();
        assertThat(limiter.acquire(uploadId, 2)).isTrue();
        assertThat(limiter.acquire(uploadId, 2)).isTrue();
        assertThat(limiter.acquire(uploadId, 2)).isFalse();

        limiter.release(uploadId);
        assertThat(limiter.acquire(uploadId, 2)).isTrue();

        limiter.release(uploadId);
        limiter.release(uploadId);
        assertThat(store).isEmpty();
    }

    @Test
    @SuppressWarnings("unchecked")
    void failsClosedWith503WhenRedisIsUnavailableOnAcquire() {
        when(redisTemplate.execute(any(RedisScript.class), anyList(), any(Object[].class)))
                .thenThrow(new DataAccessResourceFailureException("Redis down"));

        assertThatThrownBy(() -> limiter.acquire(UUID.randomUUID(), 32))
                .isInstanceOf(ApiException.class)
                .extracting(ex -> ((ApiException) ex).getErrorCode())
                .isEqualTo(ErrorCode.STORAGE_UNAVAILABLE);
    }

    @Test
    @SuppressWarnings("unchecked")
    void suppressesRedisFailureOnRelease() {
        when(redisTemplate.execute(any(RedisScript.class), anyList()))
                .thenThrow(new DataAccessResourceFailureException("Redis down"));

        assertThatCode(() -> limiter.release(UUID.randomUUID())).doesNotThrowAnyException();
    }
}
