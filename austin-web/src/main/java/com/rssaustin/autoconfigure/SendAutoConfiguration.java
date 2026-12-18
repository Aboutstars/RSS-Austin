package com.rssaustin.autoconfigure;

import com.rssaustin.send.application.SendApplicationService;
import com.rssaustin.send.publish.MessagePublisher;
import com.rssaustin.send.web.*;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.context.annotation.Bean;
import org.springframework.beans.factory.ObjectProvider;
import com.rssaustin.push.trace.TraceSink;
import com.rssaustin.push.mail.SmtpDispatchGate;
import java.time.*;

@AutoConfiguration
@ConditionalOnBean(MessagePublisher.class)
public class SendAutoConfiguration {
    @Bean
    SendApplicationService sendApplicationService(MessagePublisher publisher, ObjectProvider<Clock> clock,
                                                   ObjectProvider<Duration> timeout, ObjectProvider<TraceSink> trace,
                                                   ObjectProvider<SmtpDispatchGate> smtpGate) {
        return new SendApplicationService(clock.getIfAvailable(Clock::systemUTC), new SendRequestParser(),
                publisher, timeout.getIfAvailable(() -> Duration.ofSeconds(3)), trace.getIfAvailable(() -> TraceSink.NONE),
                smtpGate.getIfAvailable());
    }

    @Bean
    SendController sendController(SendApplicationService service) {
        return new SendController(service);
    }
}
