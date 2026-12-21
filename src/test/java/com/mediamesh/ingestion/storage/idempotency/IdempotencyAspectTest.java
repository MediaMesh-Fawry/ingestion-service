package com.mediamesh.ingestion.storage.idempotency;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

import com.mediamesh.ingestion.common.exception.ApiException;
import com.mediamesh.ingestion.common.exception.ErrorCode;
import com.mediamesh.ingestion.common.config.IdempotencyProperties;
import com.mediamesh.ingestion.security.IdentityHeaderResolver;
import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.aop.aspectj.annotation.AspectJProxyFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;
import org.springframework.data.redis.core.script.RedisScript;
import org.springframework.http.CacheControl;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.context.request.RequestContextHolder;
import org.springframework.web.context.request.ServletRequestAttributes;
import tools.jackson.databind.ObjectMapper;

@ExtendWith(MockitoExtension.class)
class IdempotencyAspectTest {

    @Mock
    private StringRedisTemplate redisTemplate;

    @Mock
    private ValueOperations<String, String> valueOperations;

    private IdempotencyAspect aspect;
    private TestController proxy;
    private AtomicInteger invocations;
    private Map<String, String> store;

    @BeforeEach
    void setUp() {
        store = new ConcurrentHashMap<>();
        lenient().when(redisTemplate.opsForValue()).thenReturn(valueOperations);
        ObjectMapper objectMapper = new ObjectMapper();
        IdempotencyService idempotencyService = new IdempotencyService(
                redisTemplate,
                objectMapper,
                new IdempotencyProperties(Duration.ofHours(24), Duration.ofSeconds(60), 255));
        aspect = new IdempotencyAspect(idempotencyService, objectMapper);

        invocations = new AtomicInteger();
        TestController target = new TestController(invocations);
        AspectJProxyFactory factory = new AspectJProxyFactory(target);
        factory.addAspect(aspect);
        proxy = factory.getProxy();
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

    @AfterEach
    void tearDown() {
        RequestContextHolder.resetRequestAttributes();
    }

    @Test
    void bypassesRedisWhenHeaderMissingAndNotRequired() {
        MockHttpServletRequest req = new MockHttpServletRequest();
        RequestContextHolder.setRequestAttributes(new ServletRequestAttributes(req));

        ResponseEntity<SampleResponse> res = proxy.optionalEndpoint(
                UUID.randomUUID().toString(), new SampleRequest("file.mp4", 10L));

        assertThat(res.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(invocations).hasValue(1);
        verify(redisTemplate, never()).opsForValue();
    }

    @Test
    void rejectsMissingHeaderWith400WhenRequiredAndAuthenticated() {
        MockHttpServletRequest req = new MockHttpServletRequest();
        req.addHeader(IdentityHeaderResolver.USER_ID_HEADER, UUID.randomUUID().toString());
        RequestContextHolder.setRequestAttributes(new ServletRequestAttributes(req));

        assertThatThrownBy(() -> proxy.requiredEndpoint(new SampleRequest("file.mp4", 10L)))
                .isInstanceOf(ApiException.class)
                .satisfies(ex -> assertThat(((ApiException) ex).getErrorCode())
                        .isEqualTo(ErrorCode.VALIDATION_ERROR));

        assertThat(invocations).hasValue(0);
    }

    @Test
    void rejectsUnauthenticatedRequestWith401BeforeRequiredIdempotencyKeyCheck() {
        MockHttpServletRequest req = new MockHttpServletRequest();
        req.addHeader(IdentityHeaderResolver.USER_ID_HEADER, "not-a-uuid");
        RequestContextHolder.setRequestAttributes(new ServletRequestAttributes(req));

        assertThatThrownBy(() -> proxy.requiredEndpoint(new SampleRequest("file.mp4", 10L)))
                .isInstanceOf(ApiException.class)
                .satisfies(ex -> assertThat(((ApiException) ex).getErrorCode())
                        .isEqualTo(ErrorCode.UNAUTHORIZED));

        assertThat(invocations).hasValue(0);
        verify(redisTemplate, never()).opsForValue();
    }

    @Test
    void failsClosedWith401WhenUserIdHeaderInvalidBeforeTouchingRedis() {
        MockHttpServletRequest req = new MockHttpServletRequest();
        req.addHeader(IdentityHeaderResolver.USER_ID_HEADER, "not-a-uuid");
        req.addHeader(IdentityHeaderResolver.IDEMPOTENCY_KEY_HEADER, "key-1");
        RequestContextHolder.setRequestAttributes(new ServletRequestAttributes(req));

        assertThatThrownBy(() -> proxy.optionalEndpoint("not-a-uuid", new SampleRequest("file.mp4", 10L)))
                .isInstanceOf(ApiException.class)
                .satisfies(ex -> assertThat(((ApiException) ex).getErrorCode())
                        .isEqualTo(ErrorCode.UNAUTHORIZED));

        assertThat(invocations).hasValue(0);
        verify(redisTemplate, never()).opsForValue();
    }

    @Test
    void cachesAndReplaysResponseEntityStatusHeadersAndTypedBody() {
        stubInMemoryRedis();
        String userId = UUID.randomUUID().toString();

        MockHttpServletRequest req = new MockHttpServletRequest();
        req.addHeader(IdentityHeaderResolver.USER_ID_HEADER, userId);
        req.addHeader(IdentityHeaderResolver.IDEMPOTENCY_KEY_HEADER, "key-replay");
        RequestContextHolder.setRequestAttributes(new ServletRequestAttributes(req));

        SampleRequest payload = new SampleRequest("movie.mp4", 1024L);
        ResponseEntity<SampleResponse> first = proxy.optionalEndpoint(userId, payload);
        ResponseEntity<SampleResponse> replay = proxy.optionalEndpoint(userId, payload);

        assertThat(invocations).hasValue(1);
        assertThat(replay.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(replay.getHeaders().getLocation()).isEqualTo(first.getHeaders().getLocation());
        assertThat(replay.getHeaders().getCacheControl()).isEqualTo(first.getHeaders().getCacheControl());
        assertThat(replay.getBody()).isEqualTo(first.getBody());
    }

    @Test
    void cachesAndReplaysGenericResponseEntityListWithTypedElements() {
        stubInMemoryRedis();
        String userId = UUID.randomUUID().toString();

        MockHttpServletRequest req = new MockHttpServletRequest();
        req.addHeader(IdentityHeaderResolver.USER_ID_HEADER, userId);
        req.addHeader(IdentityHeaderResolver.IDEMPOTENCY_KEY_HEADER, "key-generic");
        RequestContextHolder.setRequestAttributes(new ServletRequestAttributes(req));

        ResponseEntity<List<SampleResponse>> first = proxy.genericListEndpoint();
        ResponseEntity<List<SampleResponse>> replay = proxy.genericListEndpoint();

        assertThat(invocations).hasValue(1);
        assertThat(replay.getBody()).hasSize(1);
        assertThat(replay.getBody().get(0)).isInstanceOf(SampleResponse.class);
        assertThat(replay.getBody()).isEqualTo(first.getBody());
    }

    @Test
    void doesNotCacheNon2xxResponseEntityAndReleasesLock() {
        stubInMemoryRedis();
        String userId = UUID.randomUUID().toString();

        MockHttpServletRequest req = new MockHttpServletRequest();
        req.addHeader(IdentityHeaderResolver.USER_ID_HEADER, userId);
        req.addHeader(IdentityHeaderResolver.IDEMPOTENCY_KEY_HEADER, "key-503");
        RequestContextHolder.setRequestAttributes(new ServletRequestAttributes(req));

        ResponseEntity<SampleResponse> first = proxy.serviceUnavailableEndpoint();
        ResponseEntity<SampleResponse> second = proxy.serviceUnavailableEndpoint();

        assertThat(first.getStatusCode()).isEqualTo(HttpStatus.SERVICE_UNAVAILABLE);
        assertThat(second.getStatusCode()).isEqualTo(HttpStatus.SERVICE_UNAVAILABLE);
        assertThat(invocations).hasValue(2);
        assertThat(store).isEmpty();
    }

    @Test
    void handlesPrimitiveReturnTypeWithoutClassCastException() {
        stubInMemoryRedis();
        String userId = UUID.randomUUID().toString();

        MockHttpServletRequest req = new MockHttpServletRequest();
        req.addHeader(IdentityHeaderResolver.USER_ID_HEADER, userId);
        req.addHeader(IdentityHeaderResolver.IDEMPOTENCY_KEY_HEADER, "key-prim");
        RequestContextHolder.setRequestAttributes(new ServletRequestAttributes(req));

        int first = proxy.primitiveEndpoint();
        int replay = proxy.primitiveEndpoint();

        assertThat(first).isEqualTo(1);
        assertThat(replay).isEqualTo(1);
        assertThat(invocations).hasValue(1);
    }

    @Test
    void fingerprintsPathVariableAndOptionalBody() {
        stubInMemoryRedis();
        String userId = UUID.randomUUID().toString();
        UUID id1 = UUID.randomUUID();
        UUID id2 = UUID.randomUUID();

        MockHttpServletRequest req = new MockHttpServletRequest();
        req.addHeader(IdentityHeaderResolver.USER_ID_HEADER, userId);
        req.addHeader(IdentityHeaderResolver.IDEMPOTENCY_KEY_HEADER, "key-path");
        RequestContextHolder.setRequestAttributes(new ServletRequestAttributes(req));

        proxy.pathAndOptionalBodyEndpoint(id1, null);

        // Same key with different @PathVariable must reject with 422 IDEMPOTENCY_KEY_REUSED
        assertThatThrownBy(() -> proxy.pathAndOptionalBodyEndpoint(id2, null))
                .isInstanceOf(ApiException.class)
                .satisfies(ex -> assertThat(((ApiException) ex).getErrorCode())
                        .isEqualTo(ErrorCode.IDEMPOTENCY_KEY_REUSED));
    }

    @Test
    void fingerprintsParametersThroughJdkInterfaceProxy() {
        stubInMemoryRedis();
        String userId = UUID.randomUUID().toString();
        UUID id1 = UUID.randomUUID();
        UUID id2 = UUID.randomUUID();

        AspectJProxyFactory jdkFactory = new AspectJProxyFactory(new JdkProxiedControllerImpl(invocations));
        jdkFactory.setProxyTargetClass(false);
        jdkFactory.addAspect(aspect);
        JdkProxiedController jdkProxy = jdkFactory.getProxy();

        MockHttpServletRequest req = new MockHttpServletRequest();
        req.addHeader(IdentityHeaderResolver.USER_ID_HEADER, userId);
        req.addHeader(IdentityHeaderResolver.IDEMPOTENCY_KEY_HEADER, "key-jdk");
        RequestContextHolder.setRequestAttributes(new ServletRequestAttributes(req));

        jdkProxy.handle(id1);

        assertThatThrownBy(() -> jdkProxy.handle(id2))
                .isInstanceOf(ApiException.class)
                .satisfies(ex -> assertThat(((ApiException) ex).getErrorCode())
                        .isEqualTo(ErrorCode.IDEMPOTENCY_KEY_REUSED));
    }

    @Test
    void releasesRedisLockWhenControllerThrows() {
        stubInMemoryRedis();
        String userId = UUID.randomUUID().toString();

        MockHttpServletRequest req = new MockHttpServletRequest();
        req.addHeader(IdentityHeaderResolver.USER_ID_HEADER, userId);
        req.addHeader(IdentityHeaderResolver.IDEMPOTENCY_KEY_HEADER, "key-err");
        RequestContextHolder.setRequestAttributes(new ServletRequestAttributes(req));

        assertThatThrownBy(() -> proxy.failingEndpoint())
                .isInstanceOf(ApiException.class)
                .satisfies(ex -> assertThat(((ApiException) ex).getErrorCode())
                        .isEqualTo(ErrorCode.CONFLICT));

        assertThat(store).doesNotContainKey("idempotency:test-fail:" + userId + ":key-err");
    }

    interface JdkProxiedController {
        ResponseEntity<SampleResponse> handle(UUID uploadId);
    }

    static class JdkProxiedControllerImpl implements JdkProxiedController {
        private final AtomicInteger invocations;

        JdkProxiedControllerImpl(AtomicInteger invocations) {
            this.invocations = invocations;
        }

        @Override
        @Idempotent(operation = "test-jdk")
        public ResponseEntity<SampleResponse> handle(@PathVariable UUID uploadId) {
            invocations.incrementAndGet();
            return ResponseEntity.ok(new SampleResponse(uploadId.toString(), "ok"));
        }
    }

    static class TestController {
        private final AtomicInteger invocations;

        TestController(AtomicInteger invocations) {
            this.invocations = invocations;
        }

        @Idempotent(operation = "test-optional", required = false)
        public ResponseEntity<SampleResponse> optionalEndpoint(
                @RequestHeader(IdentityHeaderResolver.USER_ID_HEADER) String userId,
                @RequestBody SampleRequest request) {
            int count = invocations.incrementAndGet();
            return ResponseEntity.created(URI.create("/api/v1/uploads/" + count))
                    .cacheControl(CacheControl.noStore())
                    .body(new SampleResponse("id-" + count, request.name()));
        }

        @Idempotent(operation = "test-required", required = true)
        public ResponseEntity<SampleResponse> requiredEndpoint(@RequestBody SampleRequest request) {
            invocations.incrementAndGet();
            return ResponseEntity.ok(new SampleResponse("ok", request.name()));
        }

        @Idempotent(operation = "test-path")
        public ResponseEntity<SampleResponse> pathAndOptionalBodyEndpoint(
                @PathVariable UUID uploadId,
                @RequestBody(required = false) SampleRequest request) {
            invocations.incrementAndGet();
            return ResponseEntity.accepted().body(new SampleResponse(uploadId.toString(), "done"));
        }

        @Idempotent(operation = "test-generic-list")
        public ResponseEntity<List<SampleResponse>> genericListEndpoint() {
            int count = invocations.incrementAndGet();
            return ResponseEntity.ok(List.of(new SampleResponse("id-" + count, "item")));
        }

        @Idempotent(operation = "test-503")
        public ResponseEntity<SampleResponse> serviceUnavailableEndpoint() {
            invocations.incrementAndGet();
            return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE).build();
        }

        @Idempotent(operation = "test-primitive")
        public int primitiveEndpoint() {
            return invocations.incrementAndGet();
        }

        @Idempotent(operation = "test-fail")
        public ResponseEntity<SampleResponse> failingEndpoint() {
            throw ApiException.conflict("boom");
        }
    }

    record SampleRequest(String name, long size) {}

    record SampleResponse(String id, String name) {}
}
