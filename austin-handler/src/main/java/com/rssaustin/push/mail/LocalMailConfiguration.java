package com.rssaustin.push.mail;

import java.util.List;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.*;

@Configuration(proxyBeanMethods = false)
@Profile("local-demo")
@ConditionalOnProperty(name = "rss.push.mail.mock.enabled", havingValue = "true")
public class LocalMailConfiguration {
    @Bean
    LocalMockTransport mockTransport(@Value("${rss.push.mail.mock.mode:SUCCESS}") String mode) {
        return new LocalMockTransport(LocalMockTransport.Mode.valueOf(mode));
    }

    @Bean
    EmailStrategy emailStrategy(MailTransport transport) {
        return new EmailStrategy(transport);
    }

    @Bean
    ChannelRouter channelRouter(List<ChannelStrategy> strategies) {
        return new ChannelRouter(strategies);
    }
}
