package com.mediamesh.ingestion.features.uploads;

import static org.assertj.core.api.Assertions.assertThat;

import com.mediamesh.ingestion.features.uploads.init.InitUploadRequest;
import com.mediamesh.ingestion.features.uploads.presign.PresignPartsRequest;
import com.mediamesh.ingestion.features.uploads.presign.PresignPartsRequest.PartPresignSpec;
import jakarta.validation.ConstraintViolation;
import jakarta.validation.Validation;
import jakarta.validation.Validator;
import jakarta.validation.ValidatorFactory;
import java.util.Arrays;
import java.util.Set;
import java.util.UUID;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class UploadRequestValidationTest {

    private static ValidatorFactory factory;
    private static Validator validator;

    @BeforeAll
    static void setUp() {
        factory = Validation.buildDefaultValidatorFactory();
        validator = factory.getValidator();
    }

    @AfterAll
    static void tearDown() {
        factory.close();
    }

    @Test
    void validInitRequestPasses() {
        assertThat(validator.validate(init("clip.mp4", "Title", "video/mp4"))).isEmpty();
    }

    @ParameterizedTest
    @ValueSource(strings = { "a\u0000b.mp4", "a\r\nb.mp4", "tab\there.mp4", "del\u007F.mp4" })
    void fileNameWithControlCharactersIsRejected(String fileName) {
        assertThat(violatedFields(validator.validate(init(fileName, null, "video/mp4"))))
                .containsExactly("fileName");
    }

    @Test
    void titleWithNulIsRejected() {
        assertThat(violatedFields(validator.validate(init("clip.mp4", "bad\u0000title", "video/mp4"))))
                .containsExactly("title");
    }

    @Test
    void contentTypeWithCrlfInjectionIsRejected() {
        assertThat(violatedFields(validator.validate(init("clip.png", null, "image/png\r\nX-Evil: 1"))))
                .containsExactly("contentType");
    }

    @Test
    void unicodeFileNameIsAllowed() {
        assertThat(validator.validate(init("فيديو 映像 🎬.mp4", "عنوان", "video/mp4"))).isEmpty();
    }

    @Test
    void presignWithNullPartElementIsRejected() {
        PresignPartsRequest request = new PresignPartsRequest(
                Arrays.asList(new PartPresignSpec(1, "AAAAAA=="), null));
        assertThat(validator.validate(request)).isNotEmpty();
    }

    private static InitUploadRequest init(String fileName, String title, String contentType) {
        return new InitUploadRequest(UUID.randomUUID(), UUID.randomUUID(), fileName, title, contentType, 1024L);
    }

    private static <T> Set<String> violatedFields(Set<ConstraintViolation<T>> violations) {
        return violations.stream()
                .map(v -> v.getPropertyPath().toString())
                .collect(java.util.stream.Collectors.toSet());
    }
}
