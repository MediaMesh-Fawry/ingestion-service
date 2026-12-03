package com.mediamesh.ingestion.storage.verification;

import static java.lang.annotation.ElementType.FIELD;
import static java.lang.annotation.ElementType.PARAMETER;
import static java.lang.annotation.ElementType.RECORD_COMPONENT;
import static java.lang.annotation.RetentionPolicy.RUNTIME;

import jakarta.validation.Constraint;
import jakarta.validation.Payload;
import java.lang.annotation.Documented;
import java.lang.annotation.Retention;
import java.lang.annotation.Target;

/**
 * Validates that a non-blank string is a valid Base64-encoded 4-byte CRC32C checksum.
 * Null or blank values are accepted so presence checks can remain domain-specific
 * (e.g., {@code CHECKSUM_REQUIRED}).
 */
@Documented
@Constraint(validatedBy = Crc32cValidator.class)
@Target({FIELD, PARAMETER, RECORD_COMPONENT})
@Retention(RUNTIME)
public @interface Crc32c {

    String message() default "must be a Base64-encoded 4-byte CRC32C value";

    Class<?>[] groups() default {};

    Class<? extends Payload>[] payload() default {};
}
