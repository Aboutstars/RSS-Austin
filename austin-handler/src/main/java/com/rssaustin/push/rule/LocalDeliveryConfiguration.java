package com.rssaustin.push.rule;

import org.springframework.boot.autoconfigure.condition.*;
import org.springframework.context.annotation.*;
import org.springframework.core.env.Environment;
import redis.clients.jedis.Jedis;
import java.util.function.Supplier;

@Configuration(proxyBeanMethods = false)
@Profile("local-demo")
@ConditionalOnProperty(prefix="rss.push",name={"mail.mock.enabled","delivery.enabled"},havingValue="true")
@Import(DeliveryConfiguration.class)
public class LocalDeliveryConfiguration {
    @Bean
    @ConditionalOnMissingBean(name="deliveryRedisConnections")
    Supplier<Jedis> deliveryRedisConnections(Environment env) {
        String host = env.getRequiredProperty("rss.push.delivery.host");
        int port = env.getRequiredProperty("rss.push.delivery.port",Integer.class);
        String run = env.getRequiredProperty("rss.push.delivery.run-id");
        String password = System.getenv("RSS_DELIVERY_REDIS_PASSWORD");
        if (!host.equals("127.0.0.1") || port < 1 || port > 65535 || port == 6379
                || !run.matches("[a-f0-9]{40}") || password == null || password.isBlank())
            throw new IllegalArgumentException("Invalid isolated Redis settings");
        Supplier<Jedis> source = () -> {
            var client = new Jedis(host,port,3000);
            try {
                client.auth(password);
                if (client.info("server").lines().noneMatch(("run_id:"+run)::equals))
                    throw new IllegalStateException();
                return client;
            } catch (RuntimeException error) {
                client.close();
                throw new IllegalStateException("Redis identity not verified");
            }
        };
        try (var check = source.get()) { check.ping(); }
        return source;
    }

}
