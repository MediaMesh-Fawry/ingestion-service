package com.mediamesh.ingestion.storage.verification;

import static org.assertj.core.api.Assertions.assertThat;

import jakarta.validation.Validation;
import jakarta.validation.Validator;
import org.junit.jupiter.api.Test;

class Crc32cValidatorTest {

    private final Validator validator = Validation.buildDefaultValidatorFactory().getValidator();

    private record Sample(@Crc32c String checksum) {}

    @Test
    void acceptsValidFourByteBase64() {
        String valid = Crc32cTestHelper.computeBase64("hello".getBytes());
        assertThat(validator.validate(new Sample(valid))).isEmpty();
        assertThat(validator.validate(new Sample("  " + valid + "  "))).isEmpty();
    }

    @Test
    void acceptsNullAndBlankSoPresenceStaysDomainSpecific() {
        assertThat(validator.validate(new Sample(null))).isEmpty();
        assertThat(validator.validate(new Sample(""))).isEmpty();
        assertThat(validator.validate(new Sample("   "))).isEmpty();
    }

    @Test
    void rejectsInvalidBase64AndWrongByteLength() {
        assertThat(validator.validate(new Sample("not-base64!"))).hasSize(1);
        assertThat(validator.validate(new Sample("AQID"))).hasSize(1); // 3 bytes
        assertThat(validator.validate(new Sample("AQIDBAUG"))).hasSize(1); // 6 bytes
    }
}
