package com.example.kafka_platform.consumer;

import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.kafka.retrytopic.DltStrategy;
import org.springframework.kafka.retrytopic.TopicSuffixingStrategy;
import org.springframework.retry.annotation.Backoff;
import org.springframework.stereotype.Component;

/**
 * @author Heshan Karunaratne
 */
@Slf4j
@Component
public class ManualAckConsumer {

    @RetryableTopic(
            attempts = "4",
            backoff = @Backoff(delay = 1000, multiplier = 1.0),
            autoCreateTopics = "true",
            dltStrategy = DltStrategy.FAIL_ON_ERROR,
            topicSuffixingStrategy = TopicSuffixingStrategy.SUFFIX_WITH_INDEX_VALUE,
            retryTopicSuffix = ".retry",
            dltTopicSuffix = ".DLT"
    )
    @KafkaListener(
            topics = "demo-topic-manual",
            groupId = "manual-ack-group",
            containerFactory = "retryTopicKafkaListenerContainerFactory"
    )
    public void listen(String message) {
        log.info("Received message: {}", message);

        if (message.contains("FAIL")) {
            log.error("Processing failed for message: {}", message);
            throw new RuntimeException("Processing failed");
        }

        log.info("Processing successful for message: {}", message);
    }
}