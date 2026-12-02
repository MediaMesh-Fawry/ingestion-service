package com.mediamesh.ingestion.storage.idempotency;

import com.mediamesh.ingestion.common.exception.ApiException;
import com.mediamesh.ingestion.common.exception.ErrorCode;
import com.mediamesh.ingestion.security.IdentityHeaderResolver;
import jakarta.servlet.ServletRequest;
import jakarta.servlet.ServletResponse;
import jakarta.servlet.http.HttpServletRequest;
import java.lang.reflect.Method;
import java.lang.reflect.Parameter;
import java.lang.reflect.Type;
import java.lang.reflect.WildcardType;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;
import lombok.RequiredArgsConstructor;
import org.aspectj.lang.ProceedingJoinPoint;
import org.aspectj.lang.annotation.Around;
import org.aspectj.lang.annotation.Aspect;
import org.aspectj.lang.reflect.MethodSignature;
import org.springframework.aop.support.AopUtils;
import org.springframework.core.ResolvableType;
import org.springframework.http.HttpHeaders;
import org.springframework.http.ResponseEntity;
import org.springframework.stereotype.Component;
import org.springframework.util.ClassUtils;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.context.request.RequestContextHolder;
import org.springframework.web.context.request.ServletRequestAttributes;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.JavaType;
import tools.jackson.databind.ObjectMapper;

/**
 * Spring AOP aspect enforcing HTTP {@code Idempotency-Key} deduplication on
 * controller methods annotated with {@link Idempotent}.
 */
@Aspect
@Component
@RequiredArgsConstructor
public class IdempotencyAspect {

    private final IdempotencyService idempotencyService;
    private final ObjectMapper objectMapper;

    @Around("@annotation(idempotent)")
    public Object aroundIdempotent(ProceedingJoinPoint joinPoint, Idempotent idempotent) throws Throwable {
        HttpServletRequest request = currentHttpRequest();
        String idempotencyKey = request.getHeader(idempotent.headerName());

        if (idempotencyKey == null || idempotencyKey.isBlank()) {
            if (!idempotent.required()) {
                return joinPoint.proceed();
            }
            IdentityHeaderResolver.parseUserId(
                    request.getHeader(IdentityHeaderResolver.USER_ID_HEADER)); // enforce userId header presence for
                                                                               // required idempotency
            throw new ApiException(
                    ErrorCode.VALIDATION_ERROR,
                    "Missing required header: " + idempotent.headerName());
        }

        UUID userId = IdentityHeaderResolver.parseUserId(
                request.getHeader(IdentityHeaderResolver.USER_ID_HEADER));

        Method signatureMethod = ((MethodSignature) joinPoint.getSignature()).getMethod();
        Class<?> targetClass = joinPoint.getTarget() != null
                ? joinPoint.getTarget().getClass()
                : signatureMethod.getDeclaringClass();
        Method method = AopUtils.getMostSpecificMethod(signatureMethod, targetClass);
        Object fingerprintPayload = extractFingerprintPayload(method, joinPoint.getArgs());

        try {
            if (ResponseEntity.class.isAssignableFrom(method.getReturnType())) { // responseEntity<?> return type is
                                                                                 // special-cased to allow caching of
                                                                                 // non-2xx responses
                AtomicReference<ResponseEntity<?>> freshResponse = new AtomicReference<>();
                boolean[] executed = new boolean[1];
                CachedHttpResponse cached = idempotencyService.execute(
                        idempotent.operation(),
                        userId,
                        idempotencyKey,
                        fingerprintPayload,
                        objectMapper.constructType(CachedHttpResponse.class),
                        res -> res != null && res.statusCode() >= 200 && res.statusCode() < 300,
                        () -> {
                            ResponseEntity<?> response = (ResponseEntity<?>) proceedUnchecked(joinPoint);
                            freshResponse.set(response);
                            executed[0] = true;
                            return toCachedHttpResponse(response);
                        });
                if (executed[0]) {
                    return freshResponse.get();
                }
                return toResponseEntity(cached, method);
            }

            if (method.getReturnType() == void.class || method.getReturnType() == Void.class) { // void return type is
                                                                                                // special-cased to
                                                                                                // avoid unnecessary
                                                                                                // serialization of null
                                                                                                // payloads
                idempotencyService.execute(
                        idempotent.operation(),
                        userId,
                        idempotencyKey,
                        fingerprintPayload,
                        objectMapper.constructType(Void.class),
                        result -> true,
                        () -> {
                            proceedUnchecked(joinPoint);
                            return null;
                        });
                return null;
            }

            Class<?> rawReturnType = method.getReturnType();
            Class<?> boxedReturnType = ClassUtils.resolvePrimitiveIfNecessary(rawReturnType);
            JavaType returnJavaType = rawReturnType.isPrimitive()
                    ? objectMapper.constructType(boxedReturnType)
                    : objectMapper.constructType(method.getGenericReturnType());
            return idempotencyService.execute(
                    idempotent.operation(),
                    userId,
                    idempotencyKey,
                    fingerprintPayload,
                    returnJavaType,
                    result -> true,
                    () -> boxedReturnType.cast(proceedUnchecked(joinPoint)));
        } catch (UncheckedExecutionException ex) {
            throw ex.getCause();
        }
    }

    private HttpServletRequest currentHttpRequest() {
        if (RequestContextHolder.getRequestAttributes() instanceof ServletRequestAttributes attrs) {
            return attrs.getRequest();
        }
        throw new IllegalStateException("@Idempotent requires an active HTTP servlet request");
    }

    private Object proceedUnchecked(ProceedingJoinPoint joinPoint) {
        try {
            return joinPoint.proceed();
        } catch (Throwable ex) {
            if (ex instanceof RuntimeException runtimeEx) {
                throw runtimeEx;
            }
            if (ex instanceof Error error) {
                throw error;
            }
            throw new UncheckedExecutionException(ex);
        }
    }

    private Object extractFingerprintPayload(Method method, Object[] args) {
        Parameter[] parameters = method.getParameters();
        Map<String, Object> payload = new LinkedHashMap<>();

        for (int i = 0; i < parameters.length && i < args.length; i++) {
            Parameter param = parameters[i];
            Object arg = args[i];
            if (arg instanceof ServletRequest || arg instanceof ServletResponse) {
                continue;
            }

            PathVariable pathVariable = param.getAnnotation(PathVariable.class);
            if (pathVariable != null) {
                String name = resolveName(pathVariable.value(), pathVariable.name(), param, i);
                payload.put("path:" + name, arg);
                continue;
            }

            RequestParam requestParam = param.getAnnotation(RequestParam.class);
            if (requestParam != null) {
                String name = resolveName(requestParam.value(), requestParam.name(), param, i);
                payload.put("param:" + name, arg);
                continue;
            }

            if (param.isAnnotationPresent(RequestBody.class)) {
                payload.put("body", arg);
            }
        }

        return payload;
    }

    private static String resolveName(String value, String name, Parameter param, int index) {
        if (value != null && !value.isBlank()) {
            return value;
        }
        if (name != null && !name.isBlank()) {
            return name;
        }
        if (param.isNamePresent()) {
            return param.getName();
        }
        return "arg" + index;
    }

    private CachedHttpResponse toCachedHttpResponse(ResponseEntity<?> responseEntity) {
        if (responseEntity == null) {
            return null;
        }
        int statusCode = responseEntity.getStatusCode().value();
        if (statusCode < 200 || statusCode >= 300) {
            return new CachedHttpResponse(statusCode, Map.of(), null);
        }

        Map<String, List<String>> headers = new LinkedHashMap<>();
        responseEntity.getHeaders().forEach((name, values) -> headers.put(
                name, values == null ? List.of() : values.stream().filter(Objects::nonNull).toList()));

        String bodyJson = null;
        if (responseEntity.getBody() != null) {
            try {
                bodyJson = objectMapper.writeValueAsString(responseEntity.getBody());
            } catch (JacksonException ex) {
                throw new IllegalStateException("Failed to serialize idempotency response body", ex);
            }
        }

        return new CachedHttpResponse(statusCode, headers, bodyJson);
    }

    private ResponseEntity<Object> toResponseEntity(CachedHttpResponse cached, Method method) {
        if (cached == null) {
            return null;
        }
        HttpHeaders httpHeaders = new HttpHeaders();
        if (cached.headers() != null) {
            cached.headers().forEach(httpHeaders::addAll);
        }

        Object body = null;
        if (cached.bodyJson() != null) {
            JavaType bodyType = resolveResponseBodyJavaType(method);
            if (bodyType != null) {
                try {
                    body = objectMapper.readValue(cached.bodyJson(), bodyType);
                } catch (JacksonException ex) {
                    throw new IllegalStateException("Failed to deserialize cached idempotency response body", ex);
                }
            }
        }

        return ResponseEntity.status(cached.statusCode())
                .headers(httpHeaders)
                .body(body);
    }

    private JavaType resolveResponseBodyJavaType(Method method) {
        ResolvableType generic = ResolvableType.forMethodReturnType(method).getGeneric(0);
        Class<?> resolved = generic.resolve();
        if (resolved == Void.class || resolved == void.class) {
            return null;
        }
        Type type = generic.getType();
        if (type == null || type instanceof WildcardType) {
            return objectMapper.constructType(Object.class);
        }
        return objectMapper.constructType(type);
    }

    private record CachedHttpResponse(int statusCode, Map<String, List<String>> headers, String bodyJson) {
    }

    private static final class UncheckedExecutionException extends RuntimeException {
        private UncheckedExecutionException(Throwable cause) {
            super(cause);
        }
    }
}
