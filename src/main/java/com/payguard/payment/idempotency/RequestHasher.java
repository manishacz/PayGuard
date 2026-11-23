package com.payguard.payment.idempotency;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;

import org.springframework.stereotype.Component;

/**
 * SHA-256 fingerprint of a request's canonical form. Two requests with the same canonical string
 * hash identically, so reusing an Idempotency-Key with a different body is detectable.
 */
@Component
public class RequestHasher {

    public String hash(String canonicalPayload) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            byte[] bytes = digest.digest(canonicalPayload.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(bytes);
        } catch (NoSuchAlgorithmException e) {
            // SHA-256 is required to exist on every Java platform.
            throw new IllegalStateException("SHA-256 is not available", e);
        }
    }
}
