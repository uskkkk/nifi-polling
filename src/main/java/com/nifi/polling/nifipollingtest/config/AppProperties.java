package com.nifi.polling.nifipollingtest.config;

import java.time.Duration;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "app")
public record AppProperties(
        String listenChannel,
        String doneChannel,
        Duration listenTimeout,
        Duration reconnectDelay) {
}
