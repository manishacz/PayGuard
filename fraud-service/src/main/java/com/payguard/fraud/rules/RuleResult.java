package com.payguard.fraud.rules;

/**
 * A rule hit.
 *
 * @param detailsJson rule-specific evidence as a JSON object (built from numbers, never from free text)
 */
public record RuleResult(RuleCode code, Severity severity, String detailsJson) {
}
