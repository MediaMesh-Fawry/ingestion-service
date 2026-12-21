package com.mediamesh.ingestion.common.web;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.mediamesh.ingestion.common.config.HttpLimitsProperties;
import com.mediamesh.ingestion.common.exception.GlobalExceptionHandler;
import java.nio.charset.StandardCharsets;
import java.util.List;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.context.support.StaticApplicationContext;
import org.springframework.http.MediaType;
import org.springframework.http.converter.json.JacksonJsonHttpMessageConverter;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.util.unit.DataSize;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.mvc.method.annotation.ExceptionHandlerExceptionResolver;

class RequestBodySizeLimitFilterTest {

    private static final int LIMIT = 1024;

    private MockMvc mockMvc;

    @BeforeEach
    void setUp() {
        StaticApplicationContext context = new StaticApplicationContext();
        context.registerSingleton("globalExceptionHandler", GlobalExceptionHandler.class);
        context.refresh();
        ExceptionHandlerExceptionResolver resolver = new ExceptionHandlerExceptionResolver();
        resolver.setApplicationContext(context);
        resolver.setMessageConverters(List.of(new JacksonJsonHttpMessageConverter()));
        resolver.afterPropertiesSet();

        RequestBodySizeLimitFilter filter = new RequestBodySizeLimitFilter(
                new HttpLimitsProperties(DataSize.ofBytes(LIMIT)), resolver);
        mockMvc = MockMvcBuilders.standaloneSetup(new EchoController())
                .setControllerAdvice(new GlobalExceptionHandler())
                .addFilters(filter)
                .build();
    }

    @Test
    void bodyWithinLimitIsAccepted() throws Exception {
        mockMvc.perform(post("/echo")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(jsonOfSize(LIMIT)))
                .andExpect(status().isOk());
    }

    @Test
    void declaredContentLengthOverLimitIsRejectedWith413() throws Exception {
        mockMvc.perform(post("/echo")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(jsonOfSize(LIMIT + 1)))
                .andExpect(status().isContentTooLarge())
                .andExpect(jsonPath("$.code").value("REQUEST_TOO_LARGE"));
    }

    @Test
    void bodyWithoutContentLengthIsCappedWhileReading() throws Exception {
        byte[] body = jsonOfSize(LIMIT * 4).getBytes(StandardCharsets.UTF_8);
        mockMvc.perform(post("/echo")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(body)
                        .with(request -> new UnknownLengthRequest(request, body)))
                .andExpect(status().isContentTooLarge())
                .andExpect(jsonPath("$.code").value("REQUEST_TOO_LARGE"));
    }

    /** Simulates a chunked request: the body is readable but no length is declared. */
    private static final class UnknownLengthRequest extends MockHttpServletRequest {

        UnknownLengthRequest(MockHttpServletRequest source, byte[] body) {
            super(source.getServletContext(), source.getMethod(), source.getRequestURI());
            setContentType(source.getContentType());
            setContent(body);
        }

        @Override
        public int getContentLength() {
            return -1;
        }

        @Override
        public long getContentLengthLong() {
            return -1L;
        }
    }

    private static String jsonOfSize(int size) {
        String prefix = "{\"v\":\"";
        String suffix = "\"}";
        return prefix + "a".repeat(size - prefix.length() - suffix.length()) + suffix;
    }

    @RestController
    static class EchoController {

        @PostMapping("/echo")
        String echo(@RequestBody java.util.Map<String, Object> body) {
            return "ok";
        }
    }
}
