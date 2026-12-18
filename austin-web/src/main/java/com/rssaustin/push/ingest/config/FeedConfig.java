package com.rssaustin.push.ingest.config;

import com.rssaustin.push.feed.FeedReader;
import com.rssaustin.push.feed.HttpFeedReader;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration(proxyBeanMethods = false)
@EnableConfigurationProperties(FeedSettings.class)
public class FeedConfig {
    @Bean public FeedReader feedReader() { return new HttpFeedReader(); }
}
