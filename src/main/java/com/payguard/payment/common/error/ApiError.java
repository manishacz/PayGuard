package com.payguard.payment.common.error;

import java.time.Instant;
import java.util.List;

/**
 * Uniform error body returned by every non-2xx response.
 */
public record ApiError(String code, String message, Instant timestamp, List<FieldViolation> details) {

    public record FieldViolation(String field, String message) {
    }

    public static ApiError of(String code, String message) {
        return new ApiError(code, message, Instant.now(), List.of());
    }

    public static ApiError of(String code, String message, List<FieldViolation> details) {
        return new ApiError(code, message, Instant.now(), List.copyOf(details));
    }
}
