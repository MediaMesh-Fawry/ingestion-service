package com.mediamesh.ingestion.storage.verification;

import jakarta.validation.ConstraintValidator;
import jakarta.validation.ConstraintValidatorContext;
import java.util.Base64;

/**
 * Validator for {@link Crc32c}: checks that non-blank values decode to exactly 4 bytes of Base64.
 */
public class Crc32cValidator implements ConstraintValidator<Crc32c, String> {

    @Override
    public boolean isValid(String value, ConstraintValidatorContext context) {
        if (value == null || value.isBlank()) {
            return true;
        }
        try {
            return Base64.getDecoder().decode(value.trim()).length == 4;
        } catch (IllegalArgumentException ex) {
            return false;
        }
    }
}
