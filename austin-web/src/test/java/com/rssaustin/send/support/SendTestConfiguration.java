package com.rssaustin.send.support;

import java.time.*;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;

@TestConfiguration
public class SendTestConfiguration {
    @Bean ControlledMessagePublisher publisher() { return new ControlledMessagePublisher(); }
    @Bean Clock clock() { return Clock.fixed(Instant.ofEpochMilli(1767225600000L),ZoneOffset.UTC); }
    @Bean Duration timeout() { return Duration.ofMillis(500); }
}
