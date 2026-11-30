package com.payguard.fraud.alert;

import java.util.List;

/**
 * One page of alerts. A small explicit type is used instead of serialising Spring's {@code Page}.
 */
public record AlertPage(List<AlertResponse> items, int page, int size, long totalElements, int totalPages) {
}
