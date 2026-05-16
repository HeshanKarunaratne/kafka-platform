package com.example.kafka_platform.config;

import org.springframework.context.annotation.Bean;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.stereotype.Component;
import org.springframework.util.backoff.FixedBackOff;

/**
 * @author Heshan Karunaratne
 */
@Component
public class KafkaConfigs {
    @Bean
    public DefaultErrorHandler errorHandler() {

        DefaultErrorHandler handler =
                new DefaultErrorHandler(
                        new FixedBackOff(1000L, 3)
                );

        handler.setCommitRecovered(false);
        return handler;
    }
}
