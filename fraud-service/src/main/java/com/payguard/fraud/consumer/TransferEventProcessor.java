package com.payguard.fraud.consumer;

import java.util.List;
import java.util.UUID;

import com.payguard.fraud.alert.FraudAlert;
import com.payguard.fraud.alert.FraudAlertRepository;
import com.payguard.fraud.event.TransferCompletedEvent;
import com.payguard.fraud.idempotency.ProcessedEventRepository;
import com.payguard.fraud.rules.RuleEngine;
import com.payguard.fraud.rules.RuleResult;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/**
 * Handles one transfer event exactly once in effect, even though delivery is at-least-once.
 * <p>
 * One database transaction: record the event id, run the rules, persist any alerts. If anything fails the
 * whole transaction rolls back, the id is forgotten, and the redelivered event is processed from scratch.
 * Redis window updates are idempotent (members are event ids), so a retry never double counts.
 */
@Service
public class TransferEventProcessor {

    private static final Logger log = LoggerFactory.getLogger(TransferEventProcessor.class);

    public enum Outcome {
        PROCESSED,
        DUPLICATE
    }

    private final ProcessedEventRepository processedEventRepository;
    private final RuleEngine ruleEngine;
    private final FraudAlertRepository alertRepository;

    public TransferEventProcessor(ProcessedEventRepository processedEventRepository,
                                  RuleEngine ruleEngine,
                                  FraudAlertRepository alertRepository) {
        this.processedEventRepository = processedEventRepository;
        this.ruleEngine = ruleEngine;
        this.alertRepository = alertRepository;
    }

    @Transactional
    public Outcome process(UUID eventId, TransferCompletedEvent event) {
        if (processedEventRepository.insertIfAbsent(eventId) == 0) {
            log.info("event_duplicate_skipped eventId={}", eventId);
            return Outcome.DUPLICATE;
        }

        List<RuleResult> hits = ruleEngine.evaluate(eventId, event);
        for (RuleResult hit : hits) {
            alertRepository.save(new FraudAlert(eventId, event.transferId(), event.fromAccountId(),
                    hit.code(), hit.severity(), hit.detailsJson(), event.occurredAt()));
            log.info("alert_raised rule={} severity={} account={} eventId={}",
                    hit.code(), hit.severity(), event.fromAccountId(), eventId);
        }
        return Outcome.PROCESSED;
    }
}
