package com.example.kafka_platform.consumer;

import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * @author Heshan Karunaratne
 */
@Slf4j
@Component
public class AutoCommitConsumer {

    @KafkaListener(topics = "demo-topic-auto", groupId = "auto-ack-group")
    public void listen(String message) {

        log.info("Received message: {}", message);
        if (message.contains("FAIL")) {
            log.error("Simulating failure");
            throw new RuntimeException("Processing failed");
        }
        log.info("Processing successful");
    }
}