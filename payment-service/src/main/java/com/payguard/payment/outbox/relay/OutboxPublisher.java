package com.payguard.payment.outbox.relay;

import com.payguard.payment.outbox.OutboxEvent;

/**
 * Delivers one outbox event and returns only after the broker has acknowledged it.
 */
public interface OutboxPublisher {

    /**
     * @throws OutboxPublishException if the event was not acknowledged
     */
    void publish(OutboxEvent event);
}
