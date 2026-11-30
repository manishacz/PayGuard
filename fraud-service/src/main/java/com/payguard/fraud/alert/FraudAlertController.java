package com.payguard.fraud.alert;

import java.util.UUID;

import org.springframework.data.domain.Page;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Pageable;
import org.springframework.data.domain.Sort;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/**
 * Read-only view of alerts for reviewers (and for the Phase 3 case agent).
 */
@RestController
@RequestMapping("/api/v1/alerts")
public class FraudAlertController {

    static final int MAX_PAGE_SIZE = 100;

    private final FraudAlertRepository repository;

    public FraudAlertController(FraudAlertRepository repository) {
        this.repository = repository;
    }

    /**
     * Newest first. Optional filters: {@code status} (OPEN, APPROVED, REJECTED) and {@code accountId}.
     */
    @GetMapping
    public AlertPage list(@RequestParam(required = false) AlertStatus status,
                          @RequestParam(required = false) UUID accountId,
                          @RequestParam(defaultValue = "0") int page,
                          @RequestParam(defaultValue = "20") int size) {
        Pageable pageable = PageRequest.of(Math.max(page, 0), Math.min(Math.max(size, 1), MAX_PAGE_SIZE),
                Sort.by(Sort.Direction.DESC, "createdAt"));

        Page<FraudAlert> result;
        if (status != null && accountId != null) {
            result = repository.findByStatusAndAccountId(status, accountId, pageable);
        } else if (status != null) {
            result = repository.findByStatus(status, pageable);
        } else if (accountId != null) {
            result = repository.findByAccountId(accountId, pageable);
        } else {
            result = repository.findAll(pageable);
        }

        return new AlertPage(
                result.getContent().stream().map(AlertResponse::from).toList(),
                result.getNumber(), result.getSize(), result.getTotalElements(), result.getTotalPages());
    }
}
