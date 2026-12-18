package com.rssaustin.push.rule;

import com.rssaustin.common.enums.ChannelType;
import com.rssaustin.push.consumer.LocalListenerFactory;
import com.rssaustin.push.handler.*;
import com.rssaustin.push.mail.ChannelRouter;
import com.rssaustin.push.mail.SmtpDispatchGate;
import com.rssaustin.push.trace.TraceSink;
import java.util.function.Supplier;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Profile;
import org.springframework.core.env.Environment;
import redis.clients.jedis.Jedis;

/** Imported by exactly one assembly; not discovered by component scanning. */
public class DeliveryConfiguration {
    @Bean
    DeliveryStore deliveryStore(@Qualifier("deliveryRedisConnections") Supplier<Jedis> source, Environment env) {
        return new DeliveryStore(source, env.getProperty("rss.push.delivery.window-ms", Integer.class, 300000),
                env.getProperty("rss.push.delivery.limit", Integer.class, 3),
                env.getRequiredProperty("rss.push.delivery.daily", Integer.class),
                env.getProperty("rss.push.delivery.retention-ms", Long.class, 604800000L), null);
    }

    @Bean
    @Profile("!feishu-webhook")
    IdempotentDelivery idempotentDelivery(DeliveryStore store, ChannelRouter router) {
        return IdempotentDelivery.observed(store, router);
    }

    @Bean
    @Profile("!feishu-webhook")
    HandlerChain deliveryChain(IdempotentDelivery delivery, ObjectProvider<SmtpDispatchGate> gates) {
        var gate = gates.getIfAvailable();
        return HandlerChain.observedDelivery(context -> {
            if (gate != null && !gate.ready()) throw new IllegalStateException("QQ SMTP gate is closed");
            var message = context.message();
            if (message.schemaVersion() != 1 || message.channel() != ChannelType.EMAIL)
                throw new IllegalArgumentException("Expected v1 email");
            return HandlerNode.Continue.INSTANCE;
        }, delivery::process);
    }

    @Bean
    @Profile("!feishu-webhook")
    LocalListenerFactory localListenerFactory(HandlerChain chain, ObjectProvider<TraceSink> trace) {
        return new LocalListenerFactory(chain, trace.getIfAvailable(() -> TraceSink.NONE));
    }
}
