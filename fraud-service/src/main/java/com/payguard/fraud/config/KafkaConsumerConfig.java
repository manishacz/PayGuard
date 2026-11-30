package com.payguard.fraud.config;

import com.payguard.fraud.alert.relay.AlertRelayProperties;
import com.payguard.fraud.event.MalformedEventException;
import com.payguard.fraud.event.Topics;

import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.TopicPartition;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.CommonErrorHandler;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;

/**
 * Consumer wiring: blocking, manually acknowledged listeners, a dead-letter recoverer, and the topics this
 * service owns (its alert topic and the dead-letter topic of the transfer stream).
 */
@Configuration
public class KafkaConsumerConfig {

    @Bean
    public NewTopic fraudAlertsRaisedTopic(AlertRelayProperties alertRelay) {
        return TopicBuilder.name(alertRelay.topic())
                .partitions(alertRelay.partitions())
                .replicas(alertRelay.replicas())
                .build();
    }

    /** Same partition count as the source topic, because dead letters keep their original partition number. */
    @Bean
    public NewTopic transfersCompletedDeadLetterTopic(AlertRelayProperties alertRelay) {
        return TopicBuilder.name(Topics.TRANSFERS_COMPLETED_DLT)
                .partitions(alertRelay.partitions())
                .replicas(alertRelay.replicas())
                .build();
    }

    @Bean
    public ConsumerErrorPolicy consumerErrorPolicy(ConsumerProperties properties) {
        return new ConsumerErrorPolicy(properties);
    }

    /**
     * Blocking retries (never non-blocking retry topics, which would reorder events for one account).
     * Malformed records are dead-lettered immediately; other failures follow {@link ConsumerErrorPolicy}.
     */
    @Bean
    public CommonErrorHandler kafkaErrorHandler(KafkaTemplate<String, String> kafkaTemplate,
                                                ConsumerErrorPolicy policy) {
        DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(kafkaTemplate,
                (record, exception) -> new TopicPartition(Topics.TRANSFERS_COMPLETED_DLT, record.partition()));

        // The constructor's back-off is only a fallback; the function below chooses one per failure.
        DefaultErrorHandler handler = new DefaultErrorHandler(recoverer, new FixedBackOff(0L, 0L));
        handler.setBackOffFunction((record, exception) -> policy.backOffFor(exception));
        handler.addNotRetryableExceptions(MalformedEventException.class);
        // Without this, a dead-lettered record's offset would only be committed when a later record is acknowledged.
        handler.setCommitRecovered(true);
        return handler;
    }

    /**
     * Declared explicitly (instead of relying on property-driven defaults) so the acknowledgement mode,
     * concurrency and error handler are visible in one place.
     */
    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, String> kafkaListenerContainerFactory(
            ConsumerFactory<String, String> consumerFactory,
            CommonErrorHandler kafkaErrorHandler,
            ConsumerProperties properties) {
        ConcurrentKafkaListenerContainerFactory<String, String> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(consumerFactory);
        factory.setCommonErrorHandler(kafkaErrorHandler);
        factory.setConcurrency(properties.concurrency());
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL);
        return factory;
    }
}
