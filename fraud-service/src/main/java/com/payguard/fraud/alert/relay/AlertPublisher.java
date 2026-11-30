package com.payguard.fraud.alert.relay;

import com.payguard.fraud.alert.FraudAlert;

/**
 * Delivers one alert and returns only after the broker has acknowledged it.
 */
public interface AlertPublisher {

    /**
     * @throws AlertPublishException if the alert was not acknowledged
     */
    void publish(FraudAlert alert);
}
